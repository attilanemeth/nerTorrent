//! `nt download-batch`: many torrents in one session, progress as JSON lines.
//!
//! One line per torrent goes to the output at startup, at least once a second while the
//! torrent is active, and once more at its terminal state (`complete` or `error`):
//!
//! ```text
//! {"id":"torrent-001","elapsed_ms":1720,"verified_bytes":8388608,"state":"complete","peers":10,"unchoked_by_remote":9,"requests_outstanding":0,"hash_failures":0,"wasted_bytes":0,"download_rate":2500000,"downloaded":8388608,"pieces_admitted_memory":6,"pieces_spilled":2,"spill_readback_bytes":2097152,"partials_memory":0,"partials_spill":0,"write_jobs":22,"write_bytes":8388608,"write_calls":40,"write_call_bytes":8388608}
//! ```
//!
//! `peers` counts established peers, `unchoked_by_remote` those of them that currently
//! unchoke us, and `requests_outstanding` is how many block requests await an answer.
//! `download_rate` is in bytes per second. `partials_memory` and `partials_spill` are live
//! gauges; the I/O totals accumulate over the run. For HDD measurements, pass
//! `--preallocation sparse|none|full` and `--disk-threads N` to control allocation and disk workers.

use std::fmt::Write as _;
use std::future::Future;
use std::io::Write;
use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, Instant};

use nt_metainfo::Metainfo;
use nt_session::{Session, TorrentHandle, TorrentState, TorrentStats};

/// A manifest entry with its metainfo loaded.
pub struct Job {
    /// Identifier echoed in the output.
    pub id: String,
    /// The parsed `.torrent`.
    pub meta: Metainfo,
    /// Explicit peers.
    pub peers: Vec<SocketAddr>,
}

/// How a batch ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Every torrent completed and was flushed.
    Complete,
    /// At least one torrent ended in an error (the rest ran to their own end).
    Failed,
    /// The cancel future fired first.
    Interrupted,
}

/// How often torrents are looked at.
const TICK: Duration = Duration::from_millis(250);
/// A torrent with no line for this long gets one. Lines are due on a tick, so with a 250 ms tick
/// the gap stays under 1 s (a 750 ms limit could slip to 1.0 s plus scheduling jitter).
const REPORT_EVERY: Duration = Duration::from_millis(500);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum St {
    Checking,
    Downloading,
    Complete,
    Error,
}

impl St {
    fn from_stats(st: &TorrentStats) -> Self {
        match st.state {
            // Seeding is reported before the final flush: wait until it is on disk.
            TorrentState::Seeding | TorrentState::Finished if st.durable => Self::Complete,
            TorrentState::Error if st.is_terminal_error() => Self::Error,
            TorrentState::Checking | TorrentState::FetchingMetadata | TorrentState::Error => {
                Self::Checking
            }
            TorrentState::Seeding
            | TorrentState::Finished
            | TorrentState::Downloading
            | TorrentState::Paused => Self::Downloading,
        }
    }

    fn is_terminal(self) -> bool {
        matches!(self, Self::Complete | Self::Error)
    }

    fn name(self) -> &'static str {
        match self {
            Self::Checking => "checking",
            Self::Downloading => "downloading",
            Self::Complete => "complete",
            Self::Error => "error",
        }
    }
}

struct Slot {
    id: String,
    handle: TorrentHandle,
    /// Payload size without pad files.
    content: u64,
    verified: u64,
    last: Option<Instant>,
    done: bool,
    waiting_for_storage: bool,
}

fn escape(s: &str, out: &mut String) {
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
}

fn emit<W: Write>(
    out: &mut W,
    id: &str,
    elapsed: Duration,
    verified: u64,
    state: St,
    stats: &TorrentStats,
) -> Result<(), String> {
    let mut line = String::with_capacity(512);
    line.push_str("{\"id\":\"");
    escape(id, &mut line);
    // A completion reports a positive time even when the data was already on disk.
    let ms = elapsed.as_millis().max(u128::from(state == St::Complete));
    writeln!(
        line,
        "\",\"elapsed_ms\":{ms},\"verified_bytes\":{verified},\"state\":\"{}\",\
         \"peers\":{},\"unchoked_by_remote\":{},\"requests_outstanding\":{},\
         \"hash_failures\":{},\"wasted_bytes\":{},\"download_rate\":{},\"downloaded\":{},\
         \"pieces_admitted_memory\":{},\"pieces_spilled\":{},\"spill_readback_bytes\":{},\
         \"partials_memory\":{},\"partials_spill\":{},\"write_jobs\":{},\"write_bytes\":{},\
         \"write_calls\":{},\"write_call_bytes\":{}}}",
        state.name(),
        stats.peers,
        stats.unchoked_by_remote,
        stats.requests_outstanding,
        stats.hash_failures,
        stats.wasted_bytes,
        stats.download_rate,
        stats.downloaded,
        stats.pieces_admitted_memory,
        stats.pieces_spilled,
        stats.spill_readback_bytes,
        stats.partials_memory,
        stats.partials_spill,
        stats.write_jobs,
        stats.write_bytes,
        stats.write_calls,
        stats.write_call_bytes,
    )
    .expect("format progress into a string");
    out.write_all(line.as_bytes())
        .and_then(|()| out.flush())
        .map_err(|e| format!("cannot write progress: {e}"))
}

/// Adds every job to `session`, then reports until all are complete (or one fails, or
/// `cancel` resolves). Torrents and the session are shut down (writes flushed) before it
/// returns.
///
/// # Errors
/// A torrent that cannot be added (for example a duplicate info hash) or an output write
/// failure; the session is left for the caller to shut down.
pub async fn run<W: Write>(
    session: &Session,
    jobs: Vec<Job>,
    output: &Path,
    out: &mut W,
    cancel: impl Future<Output = ()>,
) -> Result<Outcome, String> {
    let started = Instant::now();
    let mut slots: Vec<Slot> = Vec::with_capacity(jobs.len());
    for job in jobs {
        let content = job.meta.content_length();
        let warning = crate::content_warning::line(&job.meta);
        match session.add_torrent_async(job.meta, output).await {
            Ok(handle) => {
                if let Some(warning) = warning {
                    eprintln!("{warning}");
                }
                // A record that says "paused" (left by a GUI) must not stall a batch.
                let _ = handle.resume().await;
                if !job.peers.is_empty() {
                    handle.add_peers(job.peers).await;
                }
                slots.push(Slot {
                    id: job.id,
                    handle,
                    content,
                    verified: 0,
                    last: None,
                    done: false,
                    waiting_for_storage: false,
                });
            }
            Err(e) => {
                stop(&slots).await;
                return Err(format!("{}: {e}", job.id));
            }
        }
    }

    let result = report(&mut slots, started, out, cancel).await;
    stop(&slots).await;
    result
}

async fn report<W: Write>(
    slots: &mut [Slot],
    started: Instant,
    out: &mut W,
    cancel: impl Future<Output = ()>,
) -> Result<Outcome, String> {
    let mut cancel = std::pin::pin!(cancel);
    let mut tick = tokio::time::interval(TICK);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut failed = false;
    loop {
        for s in slots.iter_mut().filter(|s| !s.done) {
            let st = s.handle.stats();
            let state = St::from_stats(&st);
            if let Some(message) = crate::storage_wait_message(&st, &mut s.waiting_for_storage) {
                eprintln!("{}: {message}", crate::terminal_text(&s.id));
            }
            // Pad files are not payload; the count never goes backwards. It stays the measured
            // count at completion: a partial seed (some files skipped) is complete for the files
            // it wants but has not verified the rest.
            s.verified = s.verified.max(st.verified_bytes.min(s.content));
            let terminal = state.is_terminal();
            let due = s.last.is_none_or(|t| t.elapsed() >= REPORT_EVERY);
            if terminal || due {
                emit(out, &s.id, started.elapsed(), s.verified, state, &st)?;
                s.last = Some(Instant::now());
            }
            if terminal {
                s.done = true;
                if state == St::Error {
                    failed = true;
                    eprintln!(
                        "error: {}: {}",
                        s.id,
                        st.error.unwrap_or_else(|| "unknown".to_owned())
                    );
                }
            }
        }
        if slots.iter().all(|s| s.done) {
            return Ok(if failed {
                Outcome::Failed
            } else {
                Outcome::Complete
            });
        }
        tokio::select! {
            _ = tick.tick() => {}
            () = &mut cancel => return Ok(Outcome::Interrupted),
        }
    }
}

/// Shuts every torrent down concurrently (flushing its files).
async fn stop(slots: &[Slot]) {
    let tasks: Vec<_> = slots
        .iter()
        .map(|s| {
            let h = s.handle.clone();
            tokio::spawn(async move { h.shutdown().await })
        })
        .collect();
    for t in tasks {
        let _ = t.await;
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use std::collections::HashMap;

    use nt_bench::data::{self, Layout};
    use nt_session::SessionConfig;

    use super::*;

    fn config(listen: Option<SocketAddr>) -> SessionConfig {
        SessionConfig {
            listen_addr: listen,
            enable_trackers: false,
            enable_dht: false,
            enable_portmap: false,
            utp: nt_session::UtpPolicy::Disabled,
            encryption: nt_session::EncryptionPolicy::Disabled,
            queue: nt_session::queue::QueueConfig::unlimited(),
            ..SessionConfig::default()
        }
    }

    struct Seeder {
        session: Session,
        addr: SocketAddr,
    }

    async fn seeder(root: &Path, metas: &[Metainfo]) -> Seeder {
        let session = Session::new(config(Some(([127, 0, 0, 1], 0).into())))
            .await
            .unwrap();
        for m in metas {
            let mut h = session.add_torrent(m.clone(), root).unwrap();
            let st = tokio::time::timeout(Duration::from_secs(30), h.wait_complete())
                .await
                .unwrap();
            assert_eq!(st.state, TorrentState::Seeding);
        }
        let addr = session.local_addr().unwrap();
        Seeder { session, addr }
    }

    #[test]
    fn escapes_ids() {
        let mut s = String::new();
        escape("a\"b\\c\n", &mut s);
        assert_eq!(s, "a\\\"b\\\\c\\u000a");
    }

    #[tokio::test]
    async fn storage_wait_is_nonterminal_in_batch() {
        let mut st = crate::download_tests::stats(TorrentState::Error).await;
        st.pieces_have = st.pieces_total;
        st.waiting_for_storage = true;

        let state = St::from_stats(&st);
        assert_eq!(state, St::Checking);
        assert!(!state.is_terminal());
        let mut line = Vec::new();
        emit(&mut line, "test", Duration::ZERO, 16_384, state, &st).unwrap();
        assert!(
            String::from_utf8(line)
                .unwrap()
                .contains("\"state\":\"checking\"")
        );

        st.waiting_for_storage = false;
        assert_eq!(St::from_stats(&st), St::Error);
        assert!(St::from_stats(&st).is_terminal());

        st.state = TorrentState::Checking;
        assert!(!St::from_stats(&st).is_terminal());
        st.state = TorrentState::Seeding;
        assert!(!St::from_stats(&st).is_terminal());
        st.durable = true;
        assert_eq!(St::from_stats(&st), St::Complete);
        assert!(St::from_stats(&st).is_terminal());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn batch_downloads_from_loopback_seeders() {
        let src = tempfile::tempdir().unwrap();
        let dst = tempfile::tempdir().unwrap();
        let mut metas = Vec::new();
        let mut sizes = Vec::new();
        for (i, count) in [(0u64, 2usize), (1, 3), (2, 1)] {
            let layout = Layout::ranged(count, 20_000, 300_000, i);
            let name = format!("t{i}");
            let built = data::build(src.path(), &name, &layout, 16 * 1024, i + 100).unwrap();
            sizes.push(built.total_bytes);
            metas.push(Metainfo::from_bytes(&built.torrent).unwrap());
        }
        // Two seeders, each with every torrent; the torrents are told both.
        let s1 = seeder(src.path(), &metas).await;
        let s2 = seeder(src.path(), &metas).await;
        let jobs: Vec<Job> = metas
            .iter()
            .enumerate()
            .map(|(i, m)| Job {
                id: format!("torrent-{i:03}"),
                meta: m.clone(),
                peers: vec![s1.addr, s2.addr],
            })
            .collect();
        let leech = Session::new(config(Some(([127, 0, 0, 1], 0).into())))
            .await
            .unwrap();
        let mut buf: Vec<u8> = Vec::new();
        let outcome = tokio::time::timeout(
            Duration::from_secs(20),
            run(&leech, jobs, dst.path(), &mut buf, std::future::pending()),
        )
        .await;
        let Ok(outcome) = outcome else {
            panic!("timed out:\n{}", String::from_utf8_lossy(&buf));
        };
        let outcome = outcome.unwrap();
        assert_eq!(outcome, Outcome::Complete);
        leech.shutdown().await;
        s1.session.shutdown().await;
        s2.session.shutdown().await;

        let text = String::from_utf8(buf).unwrap();
        let mut seen: HashMap<String, Vec<(u64, u64, String)>> = HashMap::new();
        for line in text.lines() {
            // {"id":"..","elapsed_ms":N,"verified_bytes":N,"state":"..","peers":N}
            let field = |key: &str| -> String {
                let k = format!("\"{key}\":");
                let rest = &line[line.find(&k).unwrap() + k.len()..];
                let end = rest.find([',', '}']).unwrap();
                rest[..end].trim_matches('"').to_owned()
            };
            seen.entry(field("id")).or_default().push((
                field("elapsed_ms").parse().unwrap(),
                field("verified_bytes").parse().unwrap(),
                field("state"),
            ));
            let _peers: u64 = field("peers").parse().unwrap();
            let _unchoked: u64 = field("unchoked_by_remote").parse().unwrap();
            let _outstanding: u64 = field("requests_outstanding").parse().unwrap();
        }
        assert_eq!(seen.len(), 3);
        for (i, size) in sizes.iter().enumerate() {
            let ev = &seen[&format!("torrent-{i:03}")];
            assert!(ev.len() >= 2, "startup and terminal lines: {ev:?}");
            assert!(ev.windows(2).all(|w| w[0].0 <= w[1].0 && w[0].1 <= w[1].1));
            assert_ne!(ev[0].2, "complete", "first line is a startup line");
            let (last, others) = ev.split_last().unwrap();
            assert_eq!(last.2, "complete");
            assert_eq!(last.1, *size);
            assert!(last.0 > 0);
            assert!(others.iter().all(|e| e.2 != "complete"));
            // The payload is on disk and intact.
            let t = dst.path().join(format!("t{i}"));
            let orig = src.path().join(format!("t{i}"));
            for entry in std::fs::read_dir(&orig).unwrap() {
                let entry = entry.unwrap();
                for f in std::fs::read_dir(entry.path()).unwrap() {
                    let f = f.unwrap();
                    let rel = f.path().strip_prefix(&orig).unwrap().to_owned();
                    assert_eq!(
                        std::fs::read(f.path()).unwrap(),
                        std::fs::read(t.join(rel)).unwrap()
                    );
                }
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn duplicate_info_hash_is_an_error_and_cancel_interrupts() {
        let src = tempfile::tempdir().unwrap();
        let dst = tempfile::tempdir().unwrap();
        let built =
            data::build(src.path(), "d", &Layout::uniform(1, 50_000), 16 * 1024, 1).unwrap();
        let meta = Metainfo::from_bytes(&built.torrent).unwrap();
        let job = |id: &str| Job {
            id: id.to_owned(),
            meta: meta.clone(),
            peers: Vec::new(),
        };
        let s = Session::new(config(None)).await.unwrap();
        let mut buf = Vec::new();
        let r = run(
            &s,
            vec![job("a"), job("b")],
            dst.path(),
            &mut buf,
            std::future::pending(),
        )
        .await;
        assert!(r.is_err());
        s.shutdown().await;

        // No peers: never completes; cancel stops it.
        let s = Session::new(config(None)).await.unwrap();
        let r = run(
            &s,
            vec![job("a")],
            dst.path(),
            &mut buf,
            tokio::time::sleep(Duration::from_millis(700)),
        )
        .await
        .unwrap();
        assert_eq!(r, Outcome::Interrupted);
        s.shutdown().await;
        let text = String::from_utf8(buf).unwrap();
        assert!(text.contains("\"id\":\"a\""));
        for key in [
            "download_rate",
            "downloaded",
            "pieces_admitted_memory",
            "pieces_spilled",
            "spill_readback_bytes",
            "partials_memory",
            "partials_spill",
            "write_jobs",
            "write_bytes",
            "write_calls",
            "write_call_bytes",
        ] {
            let field = format!("\"{key}\":0");
            assert!(text.lines().all(|line| line.contains(&field)), "{text}");
        }
    }

    /// A torrent that finished with a file skipped is `complete` for what it wants, but its
    /// verified count is the real one, not the whole torrent's size.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_partial_seed_keeps_its_real_verified_count() {
        let src = tempfile::tempdir().unwrap();
        let dst = tempfile::tempdir().unwrap();
        let built =
            data::build(src.path(), "p", &Layout::uniform(2, 160_000), 16 * 1024, 5).unwrap();
        let meta = Metainfo::from_bytes(&built.torrent).unwrap();
        let s = seeder(src.path(), std::slice::from_ref(&meta)).await;
        let leech = Session::new(config(None)).await.unwrap();
        let h = leech.add_torrent(meta.clone(), dst.path()).unwrap();
        h.set_file_priorities(vec![
            nt_session::FilePriority::Normal,
            nt_session::FilePriority::Skip,
        ])
        .await
        .unwrap();
        h.add_peers(vec![s.addr]).await;
        let mut slots = vec![Slot {
            id: "p".to_owned(),
            handle: h.clone(),
            content: meta.content_length(),
            verified: 0,
            last: None,
            done: false,
            waiting_for_storage: false,
        }];
        let mut buf: Vec<u8> = Vec::new();
        let outcome = tokio::time::timeout(
            Duration::from_secs(20),
            report(&mut slots, Instant::now(), &mut buf, std::future::pending()),
        )
        .await
        .expect("timed out")
        .unwrap();
        assert_eq!(outcome, Outcome::Complete);
        let text = String::from_utf8(buf).unwrap();
        let last = text.lines().last().unwrap();
        assert!(last.contains("\"state\":\"complete\""), "{last}");
        let k = "\"verified_bytes\":";
        let rest = &last[last.find(k).unwrap() + k.len()..];
        let verified: u64 = rest[..rest.find(',').unwrap()].parse().unwrap();
        assert!(verified > 0 && verified < meta.content_length(), "{last}");
        leech.shutdown().await;
        s.session.shutdown().await;
    }
}
