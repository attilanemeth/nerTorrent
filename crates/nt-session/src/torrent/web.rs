//! Web seeds (BEP 19) in the torrent actor: which seeds run, backoff after failures and
//! bans after corrupt data. The HTTP work is in [`crate::webseed`].
//!
//! A running web seed is registered with the picker like a peer that has every piece (it has
//! a key from the same key space as the peers), asks for blocks like a peer task does and
//! delivers them to [`Actor::on_blocks`], so the picker claim, in-memory and write-through
//! pieces, hashing, store-buffer accounting and abort handling are the peers' code.
//!
//! Blame works through the same machinery as for peers, with a synthetic sender address per
//! web seed ([`synthetic_addr`], in the discard-only `100::/64` range, which no peer can
//! have): the picker's hash attribution and parole name the seed's key, the smart ban names
//! its address, and both end in [`Actor::ban`], which turns a ban of that address into
//! [`Actor::web_ban`]: the seed is not used again in this session. A web seed ban is never
//! written to the resume record (it is not an IP address).

use std::collections::{HashMap, HashSet};
use std::net::{Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Instant;

use nt_core::Bitfield;
use nt_picker::PeerKey;
use nt_webseed::fetch::Seed as FetchSeed;
use nt_webseed::url::{SeedUrl, TorrentPaths};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use super::{Actor, TorrentState};
use crate::webseed::{self, MAX_WEB_URLS, WebCmd, WebCtx, WebEnd, WebEvent};

/// The address that stands for web seed number `idx` wherever a block's sender is recorded.
pub(super) fn synthetic_addr(idx: usize) -> SocketAddr {
    SocketAddr::new(
        Ipv6Addr::new(0x0100, 0, 0, 0, 0, 0, 0, (idx as u16).saturating_add(1)).into(),
        0,
    )
}

struct Seed {
    /// As listed in the torrent or magnet link.
    url: String,
    /// Persists across task restarts to retain permanent redirects. Absent for unusable URLs.
    handle: Option<Arc<FetchSeed>>,
    /// Commands to the running task.
    task: Option<mpsc::UnboundedSender<WebCmd>>,
    /// The task was told to close and its final event is still on its way.
    closing: bool,
    /// Failures in a row (reset by every successful response).
    fails: u32,
    retry_at: Option<Instant>,
    /// Served corrupt data: unused for the rest of the session.
    banned: bool,
}

/// The web seeds of one torrent.
pub(super) struct Web {
    seeds: Vec<Seed>,
    /// Built when the first seed starts.
    ctx: Option<Arc<WebCtx>>,
    /// What a web seed "has", for the picker.
    full: Option<Bitfield>,
    /// Running tasks by their picker key.
    by_key: HashMap<u32, usize>,
    /// No HTTP client or unusable metainfo: don't try again.
    unusable: bool,
}

impl Web {
    pub(super) fn new(urls: Vec<String>) -> Self {
        let mut seen = HashSet::new();
        let seeds = urls
            .into_iter()
            .filter(|u| seen.insert(u.clone()))
            .take(MAX_WEB_URLS)
            .map(|url| {
                let handle = SeedUrl::parse(&url).ok().map(FetchSeed::new).map(Arc::new);
                if handle.is_none() {
                    debug!(url = %display_url(&url), "ignoring an unusable web seed URL");
                }
                Seed {
                    url,
                    handle,
                    task: None,
                    closing: false,
                    fails: 0,
                    retry_at: None,
                    banned: false,
                }
            })
            .collect();
        Self {
            seeds,
            ctx: None,
            full: None,
            by_key: HashMap::new(),
            unusable: false,
        }
    }

    /// The synthetic sender address of the running seed with picker key `key`.
    pub(super) fn addr_of(&self, key: u32) -> Option<SocketAddr> {
        self.by_key.get(&key).map(|&i| synthetic_addr(i))
    }

    /// Whether `key` belongs to a running web seed.
    pub(super) fn is_running(&self, key: u32) -> bool {
        self.by_key.contains_key(&key)
    }

    /// The seed a synthetic address stands for.
    fn index_of(&self, addr: SocketAddr) -> Option<usize> {
        (0..self.seeds.len()).find(|&i| synthetic_addr(i) == addr)
    }

    /// Web seeds with a running download task.
    pub(super) fn active(&self) -> usize {
        self.by_key.len()
    }
}

/// The URL without query and fragment, which can carry credentials, for the log.
fn display_url(url: &str) -> &str {
    url.split(['?', '#']).next().unwrap_or(url)
}

impl Actor {
    /// Starts web seeds that are due, up to `max_webseeds`; stops them all when the torrent
    /// cannot use them (done, stopping, not downloading).
    pub(super) fn web_tick(&mut self, now: Instant) {
        if self.web.seeds.is_empty() {
            return;
        }
        let wanted = self
            .network
            .as_ref()
            .is_some_and(|n| !n.cancel.is_cancelled())
            && self.shared.cfg.enable_webseeds
            && !self.paused
            && self.state == TorrentState::Downloading
            && !self.picker.is_complete()
            && self.meta.is_some();
        if !wanted {
            self.web_close_all();
            return;
        }
        let max = self.shared.cfg.max_webseeds;
        if self.web.unusable || self.web.by_key.len() >= max {
            return;
        }
        let mut due: Vec<usize> = self
            .web
            .seeds
            .iter()
            .enumerate()
            .filter(|(_, s)| {
                s.task.is_none()
                    && !s.banned
                    && s.handle.is_some()
                    && s.retry_at.is_none_or(|t| t <= now)
            })
            .map(|(i, _)| i)
            .collect();
        // Seeds that failed least first, then in the order of the list.
        due.sort_by_key(|&i| (self.web.seeds[i].fails, i));
        for i in due {
            if self.web.by_key.len() >= max {
                break;
            }
            self.web_start(i);
        }
    }

    /// The shared per-torrent context, built on first use.
    fn web_ctx(&mut self) -> Option<Arc<WebCtx>> {
        if let Some(c) = &self.web.ctx {
            return Some(Arc::clone(c));
        }
        if self.web.unusable {
            return None;
        }
        let built = (|| {
            let meta = Arc::clone(self.meta.as_ref()?);
            let fetcher = self.network.as_ref()?.webseed_fetcher(&self.shared)?;
            match TorrentPaths::from_metainfo(&meta) {
                Ok(paths) => Some(Arc::new(WebCtx {
                    meta,
                    paths,
                    fetcher,
                })),
                Err(e) => {
                    warn!(error = %e, "web seeds not used: cannot map the torrent's files to URLs");
                    None
                }
            }
        })();
        if let Some(c) = &built {
            self.web.full = Some(Bitfield::full(self.ctx.num_pieces));
            self.web.ctx = Some(Arc::clone(c));
        } else {
            self.web.unusable = true;
        }
        built
    }

    fn web_start(&mut self, idx: usize) {
        let Some(network) = &self.network else {
            return;
        };
        let Ok(task) = network.admit_http() else {
            return;
        };
        let cancel = network.cancel.clone();
        let Some(wctx) = self.web_ctx() else {
            return;
        };
        let Some(seed) = self.web.seeds[idx].handle.clone() else {
            return;
        };
        let key = self.alloc_key();
        let (tx, rx) = mpsc::unbounded_channel();
        // A web seed has every piece.
        self.picker.add_web_seed();
        tokio::spawn(webseed::run(
            task,
            Arc::clone(&self.ctx),
            wctx,
            key,
            seed,
            rx,
            cancel,
        ));
        let seed = &mut self.web.seeds[idx];
        seed.task = Some(tx);
        seed.closing = false;
        self.web.by_key.insert(key, idx);
        info!(url = %display_url(&seed.url), "web seed started");
    }

    pub(super) fn on_web(&mut self, key: u32, ev: WebEvent) {
        let Some(&idx) = self.web.by_key.get(&key) else {
            return; // a late event of a task that has ended
        };
        match ev {
            WebEvent::WantBlocks(n) => {
                let mut out = Vec::new();
                // Not in the endgame: its duplicates would only repeat what the peers (or this
                // seed) already have in flight.
                if !self.web.seeds[idx].closing
                    && self.state == TorrentState::Downloading
                    && !self.picker.is_complete()
                    && !self.picker.is_endgame()
                    && let Some(full) = &self.web.full
                {
                    self.picker.pick(PeerKey(key), full, n.min(500), &mut out);
                }
                let refused = match &self.web.seeds[idx].task {
                    Some(tx) => tx.send(WebCmd::Blocks(out)).err().map(|e| e.0),
                    None => Some(WebCmd::Blocks(out)),
                };
                // The task is gone: give the reservations back at once.
                if let Some(WebCmd::Blocks(refused)) = refused {
                    for b in refused {
                        self.picker.abort_request(PeerKey(key), b);
                    }
                }
            }
            WebEvent::Blocks { blocks, permit } => {
                let seed = &mut self.web.seeds[idx];
                if seed.closing {
                    return; // banned or stopping: drop the data (and its permit)
                }
                seed.fails = 0;
                seed.retry_at = None;
                self.on_blocks(key, blocks, permit, None);
            }
            WebEvent::Ended(end) => self.on_web_ended(idx, key, end),
        }
    }

    fn on_web_ended(&mut self, idx: usize, key: u32, end: WebEnd) {
        // Whatever the seed still owes goes back to the picker; a parole retry it owned
        // restarts from scratch.
        self.abort_key(key);
        self.picker.remove_web_seed();
        self.web.by_key.remove(&key);
        let seed = &mut self.web.seeds[idx];
        seed.task = None;
        let was_closing = std::mem::take(&mut seed.closing);
        if let (false, WebEnd::Failed { why, permanent }) = (was_closing, end) {
            self.web_failed(idx, &why, permanent);
        }
    }

    /// Records a failure of the seed: it rests for an exponentially growing time (the longest
    /// rest at once after a permanent failure).
    fn web_failed(&mut self, idx: usize, why: &str, permanent: bool) {
        let cfg = &self.shared.cfg;
        let seed = &mut self.web.seeds[idx];
        seed.fails = seed.fails.saturating_add(1);
        let shift = (seed.fails - 1).min(16);
        let rest = if permanent {
            cfg.webseed_backoff_max
        } else {
            cfg.webseed_backoff
                .saturating_mul(1 << shift)
                .min(cfg.webseed_backoff_max)
        };
        seed.retry_at = Some(super::maintenance::now() + rest);
        warn!(url = %display_url(&seed.url), error = %why, fails = seed.fails, ?rest, "web seed failed; backing off");
    }

    fn web_close(&mut self, idx: usize) {
        let seed = &mut self.web.seeds[idx];
        if let Some(tx) = &seed.task {
            seed.closing = true;
            let _ = tx.send(WebCmd::Close);
        }
    }

    pub(super) fn web_network_changed(&mut self) {
        self.web_close_all();
        self.web.ctx = None;
    }

    pub(super) fn web_close_all(&mut self) {
        for idx in 0..self.web.seeds.len() {
            self.web_close(idx);
        }
    }

    /// If `addr` is the synthetic address of a web seed, bans that seed and returns true.
    pub(super) fn web_ban_addr(&mut self, addr: SocketAddr) -> bool {
        let Some(idx) = self.web.index_of(addr) else {
            return false;
        };
        let seed = &mut self.web.seeds[idx];
        seed.banned = true;
        warn!(url = %display_url(&seed.url), "banning web seed that served corrupt data");
        self.web_close(idx);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::addr::is_public;

    #[test]
    fn synthetic_addresses_are_distinct_and_never_a_real_peer() {
        let web = Web::new((0..5).map(|i| format!("http://seed{i}.example/")).collect());
        for i in 0..5 {
            let a = synthetic_addr(i);
            assert!(!is_public(a.ip()), "{a}");
            assert_eq!(a.port(), 0, "port 0 never passes the candidate filter");
            assert_eq!(web.index_of(a), Some(i));
            for j in 0..i {
                assert_ne!(a, synthetic_addr(j));
            }
        }
        assert_eq!(web.index_of("127.0.0.1:0".parse().unwrap()), None);
        assert_eq!(web.index_of(synthetic_addr(5)), None);
    }

    #[test]
    fn urls_are_deduplicated_capped_and_filtered() {
        let mut urls: Vec<String> = (0..40).map(|i| format!("http://s{i}.example/")).collect();
        urls.insert(1, "http://s0.example/".to_owned());
        urls.insert(0, "ftp://nope.example/".to_owned());
        let web = Web::new(urls);
        assert_eq!(web.seeds.len(), MAX_WEB_URLS);
        assert!(web.seeds[0].handle.is_none());
        assert!(web.seeds[1].handle.is_some());
        assert_ne!(web.seeds[1].url, web.seeds[2].url);
    }

    #[test]
    fn log_url_drops_credentials_in_the_query() {
        assert_eq!(display_url("http://h/p?token=1#f"), "http://h/p");
    }
}
