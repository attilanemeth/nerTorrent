//! Rate limits on loopback: the measured transfer time follows size / limit, limits change at
//! runtime, and a global limit is shared by torrents.

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{Session, SessionConfig, TorrentHandle, TorrentState, TorrentStats, UtpPolicy};

const PIECE: usize = 32 * 1024;
const MIB: u64 = 1024 * 1024;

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

/// Average rate (bytes/s) of the counter picked by `field` over `window`, starting once
/// `warmup` has passed. Stats are published about once a second, so the rate is computed
/// between two publications rather than from the wall clock around them.
async fn measure(
    h: &mut TorrentHandle,
    field: fn(&TorrentStats) -> u64,
    warmup: Duration,
    window: Duration,
) -> f64 {
    let t0 = Instant::now();
    let mut first: Option<(Instant, u64)> = None;
    loop {
        assert!(h.changed().await, "torrent stopped");
        let (now, v) = (Instant::now(), field(&h.stats()));
        match first {
            None if now.duration_since(t0) >= warmup => first = Some((now, v)),
            Some((t, v0)) if now.duration_since(t) >= window => {
                return (v - v0) as f64 / now.duration_since(t).as_secs_f64();
            }
            _ => {}
        }
    }
}

/// `rate` within 35 % of `expected` (bytes/s). Rates are sampled from the 1 Hz stats, so a
/// window is only as exact as the publish jitter allows on a loaded machine (`cargo test
/// --workspace` runs many binaries at once).
fn assert_near(rate: f64, expected: u64) {
    let e = expected as f64;
    assert!(
        (e * 0.65..=e * 1.35).contains(&rate),
        "rate {rate:.0} B/s, expected about {expected} B/s"
    );
}

const WARMUP: Duration = Duration::from_secs(3);
const WINDOW: Duration = Duration::from_secs(5);

fn listen() -> SessionConfig {
    config(Some("127.0.0.1:0".parse().unwrap()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn download_limit_sets_the_pace() {
    let content = data(16 * MIB as usize, 1);
    let (_s, _d, addr, _h) = seeder(&[("f.bin", &content)], listen()).await;
    let dir = tempfile::tempdir().unwrap();
    let cfg = SessionConfig {
        download_limit: Some(MIB),
        ..config(None)
    };
    let session = Session::new(cfg).await.unwrap();
    let mut h = leech(&session, dir.path(), "f.bin", &content);
    h.add_peers(vec![addr]).await;
    let rate = measure(&mut h, |s| s.downloaded, WARMUP, WINDOW).await;
    assert_near(rate, MIB);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn torrent_upload_limit_sets_the_pace() {
    let content = data(16 * MIB as usize, 2);
    let (_seed, _d, addr, mut handles) = seeder(&[("f.bin", &content)], listen()).await;
    handles[0].set_limits(Some(MIB), None);
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config(None)).await.unwrap();
    let h = leech(&session, dir.path(), "f.bin", &content);
    h.add_peers(vec![addr]).await;
    let rate = measure(&mut handles[0], |s| s.uploaded, WARMUP, WINDOW).await;
    assert_near(rate, MIB);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn limits_change_at_runtime() {
    let content = data(32 * MIB as usize, 3);
    let (_s, _d, addr, _h) = seeder(&[("f.bin", &content)], listen()).await;
    let dir = tempfile::tempdir().unwrap();
    let cfg = SessionConfig {
        download_limit: Some(256 * 1024),
        ..config(None)
    };
    let session = Session::new(cfg).await.unwrap();
    let mut h = leech(&session, dir.path(), "f.bin", &content);
    h.add_peers(vec![addr]).await;
    let slow = measure(
        &mut h,
        |s| s.downloaded,
        Duration::from_secs(2),
        Duration::from_secs(3),
    )
    .await;
    assert_near(slow, 256 * 1024);
    // Raise it: the rate must follow within about two stats ticks.
    session.set_limits(None, Some(2 * MIB));
    tokio::time::sleep(Duration::from_secs(2)).await;
    let fast = measure(
        &mut h,
        |s| s.downloaded,
        Duration::ZERO,
        Duration::from_secs(6),
    )
    .await;
    assert_near(fast, 2 * MIB);
    // And lower it again.
    session.set_limits(None, Some(512 * 1024));
    tokio::time::sleep(Duration::from_secs(2)).await;
    let low = measure(
        &mut h,
        |s| s.downloaded,
        Duration::ZERO,
        Duration::from_secs(3),
    )
    .await;
    assert_near(low, 512 * 1024);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn torrents_share_a_global_limit() {
    let a = data(24 * MIB as usize, 4);
    let b = data(24 * MIB as usize, 5);
    let (_s, _d, addr, _h) = seeder(&[("a.bin", &a), ("b.bin", &b)], listen()).await;
    let dir = tempfile::tempdir().unwrap();
    let cfg = SessionConfig {
        download_limit: Some(2 * MIB),
        ..config(None)
    };
    let session = Session::new(cfg).await.unwrap();
    let mut ha = leech(&session, dir.path(), "a.bin", &a);
    let mut hb = leech(&session, dir.path(), "b.bin", &b);
    ha.add_peers(vec![addr]).await;
    hb.add_peers(vec![addr]).await;
    let (ra, rb) = tokio::join!(
        measure(&mut ha, |s| s.downloaded, WARMUP, WINDOW),
        measure(&mut hb, |s| s.downloaded, WARMUP, WINDOW)
    );
    assert_near(ra + rb, 2 * MIB);
    // Equal weights: each gets a fair share.
    assert_near(ra, MIB);
    assert_near(rb, MIB);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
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
    let mut h = leech(&session, dir.path(), "f.bin", &content);
    h.add_peers(vec![addr]).await;
    let rate = measure(&mut h, |s| s.downloaded, WARMUP, WINDOW).await;
    assert!(h.stats().peers_utp > 0, "the connection should be uTP");
    assert_near(rate, MIB);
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
