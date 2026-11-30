//! Peer candidates and the torrent's tracker, DHT and LAN registrations.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use nt_core::{Id20, InfoHash};

use super::addrbook::{Insert, TOTAL_BUDGET};
use super::{Actor, BanKey, Source};
use crate::addr::is_public;
use crate::trackers::Registration;
use crate::util::shuffle;

/// With fewer connected and queued peers, ask the DHT for more.
const DHT_ENOUGH_PEERS: usize = 5;
/// Minimum time between automatic requests for an early lookup.
const DHT_REFRESH_EVERY: Duration = Duration::from_secs(30);

impl Actor {
    /// Learns peer addresses. Those from a public source (`local` unset: a tracker on the
    /// internet, the DHT, a PEX peer on the internet) are dropped unless they are public
    /// addresses themselves; a local-only session takes everything.
    pub(super) fn add_candidates_from(
        &mut self,
        addrs: Vec<SocketAddr>,
        source: Source,
        local: bool,
        swarm_id: Id20,
    ) {
        let local = local || self.local_only();
        let manual_fallback = match (source, self.swarm_hash) {
            (Source::Manual, InfoHash::Hybrid { .. }) => self
                .swarm_hash
                .swarm_ids()
                .find_map(|(_, id)| (id != swarm_id).then_some(id)),
            _ => None,
        };
        let filter = self.shared.ip_filter.snapshot();
        let mut blocked = 0;
        let mut fresh = Vec::new();
        for a in addrs {
            let a = crate::addr::canonical(a);
            if a.port() == 0
                || a.ip().is_unspecified()
                || (!local && !is_public(a.ip()))
                || self.banned.contains(&BanKey::of(a))
            {
                continue;
            }
            // Every source is filtered, manual peers included (as libtorrent does).
            if filter.is_blocked(a.ip()) {
                blocked += 1;
                continue;
            }
            if self.known.insert(a, source, swarm_id) == Insert::New {
                fresh.push(a);
            }
            if let Some(v2) = manual_fallback
                && let Some(info) = self.known.get_mut(&a)
            {
                info.note_swarm(v2);
            }
        }
        self.shared.ip_filter.note_blocked(blocked);
        shuffle(&mut fresh);
        self.candidates.extend(fresh);
        // Evicted addresses leave stale items behind: keep the queue as small as the table
        // by forgetting the oldest waiting addresses.
        while self.candidates.len() > TOTAL_BUDGET {
            let Some(old) = self.candidates.pop_front() else {
                break;
            };
            if self.known.get(&old).is_some_and(|i| !i.active) {
                self.known.remove(&old);
            }
        }
    }

    /// Peer discovery that needs no tracker: the DHT and LSD (neither is used for private
    /// torrents, BEP 27).
    pub(super) fn start_discovery(&mut self) {
        if self.saved_metadata_pending || self.paused || self.state == crate::TorrentState::Error {
            return;
        }
        self.start_dht();
        self.start_lsd();
    }

    pub(super) fn stop_discovery(&mut self) {
        self.stop_dht();
        self.stop_lsd();
    }

    /// Announces the torrent on the LAN (never for private torrents).
    fn start_lsd(&mut self) {
        if self.private || self.lsd_tracked {
            return;
        }
        if let Some(lsd) = &self.shared.lsd {
            for (_, id) in self.swarm_hash.swarm_ids() {
                lsd.track(id, self.ctx.events.clone());
            }
            self.lsd_tracked = true;
        }
    }

    fn stop_lsd(&mut self) {
        if self.lsd_tracked
            && let Some(lsd) = &self.shared.lsd
        {
            for (_, id) in self.swarm_hash.swarm_ids() {
                lsd.untrack(id);
            }
            self.lsd_tracked = false;
        }
    }

    /// Registers the torrent with the DHT task (never for private torrents).
    fn start_dht(&mut self) {
        if self.private || self.dht_tracked {
            return;
        }
        for dht in self.shared.dhts() {
            dht.track(self.swarm_hash, self.ctx.events.clone());
            self.dht_tracked = true;
        }
    }

    fn stop_dht(&mut self) {
        if self.dht_tracked {
            for dht in self.shared.dhts() {
                dht.untrack(self.swarm_hash);
            }
            self.dht_tracked = false;
        }
    }

    /// Asks for an early lookup while we have nobody to talk to (the driver rate-limits it).
    pub(super) fn dht_refresh(&mut self, now: Instant) {
        if !self.dht_tracked
            || self.is_finished()
            || now.duration_since(self.last_dht_refresh) < DHT_REFRESH_EVERY
            || self.peers.len() + self.candidates.len() >= DHT_ENOUGH_PEERS
        {
            return;
        }
        self.refresh_dht(now);
    }

    pub(super) fn refresh_dht(&mut self, now: Instant) {
        self.last_dht_refresh = now;
        for dht in self.shared.dhts() {
            dht.refresh(self.swarm_hash);
        }
    }

    // ---- trackers -----------------------------------------------------------------------

    pub(super) fn join_hybrid_swarm(&mut self, info_hash: InfoHash) {
        // Manual peers of a single-topic magnet got no alternate at insertion: give them the
        // new swarm id, as insertion does for a hybrid.
        let old = self.swarm_hash.wire_id();
        if let Some((_, new)) = info_hash.swarm_ids().find(|&(_, id)| id != old) {
            self.known.add_manual_alternate(new);
        }
        self.swarm_hash = info_hash;
        self.ctl_tx.send_modify(|ctl| ctl.swarm_hash = info_hash);
        if self.trackers_started
            && let Some(trackers) = &self.shared.trackers
        {
            trackers.join_hybrid_swarm(self.ctx.info_hash);
        }
        // Re-registering either discovery hash preserves its current announce schedule.
        if self.dht_tracked {
            self.dht_tracked = false;
            self.start_dht();
        }
        if self.lsd_tracked {
            self.lsd_tracked = false;
            self.start_lsd();
        }
    }

    /// Registers with the session's tracker driver (once: a magnet link registers before the
    /// metadata is known and keeps its registration).
    pub(super) fn start_trackers(&mut self) {
        let (Some(client), Some(issues)) = (&self.shared.trackers, &self.tracker_issues) else {
            return;
        };
        if self.trackers_started {
            return;
        }
        self.trackers_started = true;
        let complete = self.meta.is_some() && self.picker.is_complete();
        self.tracker_completed = complete;
        client.add(Registration {
            info_hash: self.swarm_hash,
            tiers: self.trackers.clone(),
            peer_id: self.shared.cfg.peer_id,
            ctl: self.ctl_tx.subscribe(),
            events: self.ctx.events.clone(),
            issues: issues.clone(),
            complete,
        });
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use nt_bencode::OwnedValue;
    use nt_metainfo::Magnet;
    use tokio::{sync::mpsc::error::TryRecvError, time::timeout};

    use crate::{Session, SessionConfig, UtpPolicy, dht, lsd, resume};

    #[tokio::test]
    async fn magnet_checks_cached_privacy_before_using_dht_or_lsd() {
        let root = tempfile::tempdir().expect("state directory");
        let info = OwnedValue::dict()
            .with("name", "private.bin")
            .with("length", 1)
            .with("piece length", 16384)
            .with("pieces", nt_hash::sha1(b"x").0.to_vec())
            .with("private", 1)
            .to_bytes();
        let ih = nt_hash::sha1(&info);
        resume::save_info(&resume::dir(root.path()), ih, &info).expect("saved private info");
        let mut session = Session::new(SessionConfig {
            state_dir: Some(root.path().to_path_buf()),
            listen_addr: None,
            utp: UtpPolicy::Disabled,
            enable_dht: false,
            enable_lsd: false,
            enable_portmap: false,
            enable_trackers: false,
            ..SessionConfig::default()
        })
        .await
        .expect("offline session");
        let (dht, mut dht_commands) = dht::DhtHandle::test_channel();
        let (lsd, mut lsd_commands) = lsd::LsdHandle::test_channel();
        let shared = Arc::get_mut(&mut session.shared).expect("no socket tasks");
        shared.dht = Some(dht);
        shared.lsd = Some(lsd);

        let magnet = Magnet::parse(&format!("magnet:?xt=urn:btih:{ih}")).expect("private magnet");
        let mut torrent = session
            .add_magnet(magnet, root.path())
            .expect("add private magnet");
        let meta = timeout(Duration::from_secs(5), torrent.wait_metadata())
            .await
            .expect("cache read finished")
            .expect("private metadata adopted");
        assert!(meta.private);
        torrent.shutdown().await;
        assert!(matches!(dht_commands.try_recv(), Err(TryRecvError::Empty)));
        assert!(matches!(lsd_commands.try_recv(), Err(TryRecvError::Empty)));

        let uncached = nt_hash::sha1(b"uncached");
        let magnet =
            Magnet::parse(&format!("magnet:?xt=urn:btih:{uncached}")).expect("uncached magnet");
        let torrent = session
            .add_magnet(magnet, root.path())
            .expect("add uncached magnet");
        assert!(
            matches!(timeout(Duration::from_secs(5), dht_commands.recv()).await,
            Ok(Some(dht::Cmd::Track(hash, _))) if hash.wire_id() == uncached)
        );
        assert!(
            matches!(timeout(Duration::from_secs(5), lsd_commands.recv()).await,
            Ok(Some(lsd::Cmd::Track(hash, _))) if hash == uncached)
        );
        torrent.shutdown().await;
    }
}
