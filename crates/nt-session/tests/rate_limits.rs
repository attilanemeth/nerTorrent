//! Rate limits on loopback: the measured transfer time follows size / limit, limits change at
//! runtime, and a global limit is shared by torrents.
//!
//! The tests that measure a rate against the wall clock are `#[ignore]`d: on a loaded machine
//! (`cargo test --workspace` runs many binaries at once) the 1 Hz stats jitter makes them fail
//! now and then, so they are not part of the required gate. `scripts/timing-tests.sh` runs them,
//! by hand or in the opt-in CI job. The limiter logic they exercise is covered deterministically
//! with a paused clock in `nt-net` (`bandwidth::tests`) and `nt-session` (`bandwidth::tests`).

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{Session, SessionConfig, TorrentHandle, TorrentState, TorrentStats, UtpPolicy};

const PIECE: usize = 32 * 1024;
const KIB: u64 = 1024;
const MIB: u64 = 1024 * 1024;
const WINDOW: Duration = Duration::from_secs(10);

fn data(len: usize, seed: u64) -> Vec<u8> {
    let mut x = seed | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

/// A single-file torrent named `name` with the given content.
fn torrent(name: &str, content: &[u8]) -> Vec<u8> {
    let pieces: Vec<u8> = content
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", content.len() as i64)
        .with("name", name)
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    OwnedValue::dict().with("info", info).to_bytes()
}

fn config(listen: Option<SocketAddr>) -> SessionConfig {
    SessionConfig {
        listen_addr: listen,
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

/// A seeding session with the given torrents (name, content); returns once all seed.
async fn seeder(
    items: &[(&str, &[u8])],
    cfg: SessionConfig,
) -> (Session, tempfile::TempDir, SocketAddr, Vec<TorrentHandle>) {
    let dir = tempfile::tempdir().unwrap();
    for (name, content) in items {
        std::fs::write(dir.path().join(name), content).unwrap();
    }
    let session = Session::new(cfg).await.unwrap();
    let addr = session.local_addr().unwrap();
    let mut handles = Vec::new();
    for (name, content) in items {
        let meta = Metainfo::from_bytes(&torrent(name, content)).unwrap();
        handles.push(session.add_torrent(meta, dir.path()).unwrap());
    }
    for h in &mut handles {
        let st = tokio::time::timeout(Duration::from_secs(30), h.wait_active_seeding())
            .await
            .unwrap();
        assert_eq!(st.state, TorrentState::Seeding);
    }
    (session, dir, addr, handles)
}

fn leech(session: &Session, dir: &std::path::Path, name: &str, content: &[u8]) -> TorrentHandle {
    let meta = Metainfo::from_bytes(&torrent(name, content)).unwrap();
    session.add_torrent(meta, dir).unwrap()
}

fn sample_bytes(h: &TorrentHandle, field: fn(&TorrentStats) -> u64) -> u64 {
    let stats = h.stats();
    assert_ne!(stats.state, TorrentState::Error, "{:?}", stats.error);
    let bytes = field(&stats);
    // A transfer that exhausts the fixture can look slow when its idle tail is averaged in.
    assert!(
        stats.total_bytes == 0 || bytes < stats.total_bytes,
        "transfer exhausted the fixture during the rate check ({bytes} B)"
    );
    bytes
}

/// Sample cumulative bytes across a common monotonic window after every transfer makes progress.
/// Each published counter can lag by a stats tick, so average across several ticks.
async fn measure<const N: usize>(sample: impl Fn() -> [u64; N]) -> [f64; N] {
    let baseline = sample();
    let mut poll = tokio::time::interval(Duration::from_millis(100));
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let first = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            poll.tick().await;
            let current = sample();
            if current
                .iter()
                .zip(baseline)
                .all(|(&now, before)| now > before)
            {
                break current;
            }
        }
    })
    .await
    .expect("each transfer must make progress before measuring its rate");
    let start = tokio::time::Instant::now();
    tokio::time::sleep_until(start + WINDOW).await;
    let last = sample();
    let elapsed = start.elapsed().as_secs_f64();
    std::array::from_fn(|i| (last[i] - first[i]) as f64 / elapsed)
}

fn assert_near(rate: f64, expected: u64) {
    let e = expected as f64;
    assert!(
        rate <= e * 1.35,
        "rate {rate:.0} B/s exceeded the {expected} B/s limit with 35% tolerance"
    );
    assert!(
        rate >= e * 0.60,
        "rate {rate:.0} B/s was below 60% of the {expected} B/s limit"
    );
}

async fn assert_download_rate(h: &TorrentHandle, expected: u64) {
    let [rate] = measure(|| [sample_bytes(h, |s| s.downloaded)]).await;
    assert_near(rate, expected);
}

#[tokio::test(start_paused = true)]
async fn rate_window_waits_for_the_later_transfer() {
    let start = tokio::time::Instant::now();
    let rate = 256 * KIB;
    let [a, b] = measure(|| {
        // Model 1 Hz publications from two peers, with the second starting late.
        let secs = start.elapsed().as_secs();
        [secs * rate, secs.saturating_sub(12) * rate]
    })
    .await;
    assert_near(a, rate);
    assert_near(b, rate);
}

fn listen() -> SessionConfig {
    config(Some("127.0.0.1:0".parse().unwrap()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "timing: wall-clock rate on loopback, flaky under load; run with scripts/timing-tests.sh"]
async fn download_limit_sets_the_pace() {
    let content = data(16 * MIB as usize, 1);
    let (_s, _d, addr, _h) = seeder(&[("f.bin", &content)], listen()).await;
    let dir = tempfile::tempdir().unwrap();
    let cfg = SessionConfig {
        download_limit: Some(MIB),
        ..config(None)
    };
    let session = Session::new(cfg).await.unwrap();
    let h = leech(&session, dir.path(), "f.bin", &content);
    h.add_peers(vec![addr]).await;
    assert_download_rate(&h, MIB).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "timing: wall-clock rate on loopback, flaky under load; run with scripts/timing-tests.sh"]
async fn torrent_upload_limit_sets_the_pace() {
    let content = data(16 * MIB as usize, 2);
    let (_seed, _d, addr, handles) = seeder(&[("f.bin", &content)], listen()).await;
    handles[0].set_limits(Some(MIB), None);
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config(None)).await.unwrap();
    let h = leech(&session, dir.path(), "f.bin", &content);
    h.add_peers(vec![addr]).await;
    let [rate] = measure(|| [sample_bytes(&handles[0], |s| s.uploaded)]).await;
    assert_near(rate, MIB);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "timing: wall-clock rate on loopback, flaky under load; run with scripts/timing-tests.sh"]
async fn limits_change_at_runtime() {
    // Leave headroom for scheduling delays and for the seeder and disk on a busy machine.
    const SLOW: u64 = 128 * KIB;
    const FAST: u64 = 512 * KIB;
    const LOW: u64 = 256 * KIB;
    const SETTLE: Duration = Duration::from_secs(2);

    let content = data(16 * MIB as usize, 3);
    let (_s, _d, addr, _h) = seeder(&[("f.bin", &content)], listen()).await;
    let dir = tempfile::tempdir().unwrap();
    let cfg = SessionConfig {
        download_limit: Some(SLOW),
        ..config(None)
    };
    let session = Session::new(cfg).await.unwrap();
    let h = leech(&session, dir.path(), "f.bin", &content);
    h.add_peers(vec![addr]).await;
    assert_download_rate(&h, SLOW).await;
    session.set_limits(None, Some(FAST));
    tokio::time::sleep(SETTLE).await;
    assert_download_rate(&h, FAST).await;
    session.set_limits(None, Some(LOW));
    tokio::time::sleep(SETTLE).await;
    assert_download_rate(&h, LOW).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "timing: wall-clock rate on loopback, flaky under load; run with scripts/timing-tests.sh"]
async fn torrents_share_a_global_limit() {
    // Two active torrents can sustain this aggregate cap with room for seeder stalls.
    assert_shared_download_rate(512 * KIB).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "timing: wall-clock rate on loopback, flaky under load; run with scripts/timing-tests.sh"]
async fn torrents_share_a_two_mib_global_limit() {
    assert_shared_download_rate(2 * MIB).await;
}

async fn assert_shared_download_rate(limit: u64) {
    // Either torrent can draw the whole cap while the other connects.
    let a = data(24 * MIB as usize, 4);
    let b = data(24 * MIB as usize, 5);
    let (_s, _d, addr, _h) = seeder(&[("a.bin", &a), ("b.bin", &b)], listen()).await;
    let dir = tempfile::tempdir().unwrap();
    let cfg = SessionConfig {
        download_limit: Some(limit),
        ..config(None)
    };
    let session = Session::new(cfg).await.unwrap();
    let ha = leech(&session, dir.path(), "a.bin", &a);
    let hb = leech(&session, dir.path(), "b.bin", &b);
    ha.add_peers(vec![addr]).await;
    hb.add_peers(vec![addr]).await;
    let [ra, rb] = measure(|| {
        [
            sample_bytes(&ha, |s| s.downloaded),
            sample_bytes(&hb, |s| s.downloaded),
        ]
    })
    .await;
    let total = ra + rb;
    eprintln!(
        "cap {limit} B/s: torrent A {ra:.0} B/s, torrent B {rb:.0} B/s, total {total:.0} B/s"
    );
    assert_near(total, limit);
    // Equal weights: each gets a substantial share of the actual aggregate throughput.
    assert!(
        ra.min(rb) >= total * 0.30,
        "uneven share of the global limit: {ra:.0} and {rb:.0} B/s"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "timing: wall-clock rate on loopback, flaky under load; run with scripts/timing-tests.sh"]
async fn download_limit_applies_to_utp() {
    let content = data(16 * MIB as usize, 6);
    let (_s, _d, addr, _h) = seeder(&[("f.bin", &content)], listen()).await;
    let dir = tempfile::tempdir().unwrap();
    let cfg = SessionConfig {
        download_limit: Some(MIB),
        utp: UtpPolicy::Prefer,
        ..config(None)
    };
    let session = Session::new(cfg).await.unwrap();
    let h = leech(&session, dir.path(), "f.bin", &content);
    h.add_peers(vec![addr]).await;
    assert_download_rate(&h, MIB).await;
    assert!(h.stats().peers_utp > 0, "the connection should be uTP");
}

/// `Some(0)` stops the direction; lifting the limit wakes the waiting peer at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zero_limit_stops_and_lifting_it_resumes() {
    let content = data(8 * MIB as usize, 5);
    let (_s, _d, addr, _h) = seeder(&[("f.bin", &content)], listen()).await;
    let dir = tempfile::tempdir().unwrap();
    let cfg = SessionConfig {
        download_limit: Some(0),
        ..config(None)
    };
    let session = Session::new(cfg).await.unwrap();
    let h = leech(&session, dir.path(), "f.bin", &content);
    h.add_peers(vec![addr]).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        h.stats().downloaded < MIB,
        "a zero download limit must stop the transfer, got {}",
        h.stats().downloaded
    );
    session.set_limits(None, None);
    let t0 = Instant::now();
    while h.stats().state != TorrentState::Seeding {
        assert!(
            t0.elapsed() < Duration::from_secs(20),
            "stuck after lifting the limit"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
