//! Whole-piece reads for the initial check are charged to the store buffer until their hash
//! verdict, so a check of a torrent far bigger than the budget completes without holding
//! more than its share.

#![allow(clippy::unwrap_used)]

use std::time::Duration;

use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{Session, SessionConfig, TorrentState, TorrentStats};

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

async fn check(piece: usize, pieces: usize, store: usize) -> TorrentStats {
    let content = data(piece * pieces - 777, 9);
    let hashes: Vec<u8> = content
        .chunks(piece)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", content.len() as i64)
        .with("name", "budget.bin")
        .with("piece length", piece as i64)
        .with("pieces", hashes);
    let torrent = OwnedValue::dict().with("info", info).to_bytes();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("budget.bin"), &content).unwrap();
    let session = Session::new(SessionConfig {
        listen_addr: None,
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        store_buffer_bytes: store,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    })
    .await
    .unwrap();
    let h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    let start = std::time::Instant::now();
    loop {
        let s = h.stats();
        if s.state != TorrentState::Checking {
            return s;
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "check hung: {s:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn check_larger_than_the_budget_completes_within_it() {
    let store = 1024 * 1024;
    let s = check(256 * 1024, 64, store).await;
    assert_eq!(s.state, TorrentState::Seeding, "{s:?}");
    assert_eq!(s.pieces_have, 64);
    assert_eq!(s.pieces_rechecked, 64);
    // A check keeps at most max(half the store, four pieces), capped at three quarters of
    // the store (one piece at least): here four 256 KiB pieces = 1 MiB → ¾ MiB.
    assert!(s.read_bytes_peak >= 256 * 1024, "{s:?}");
    assert!(s.read_bytes_peak <= (store / 4 * 3) as u64, "{s:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pieces_larger_than_the_budget_are_read_one_at_a_time() {
    let store = 512 * 1024;
    let s = check(2 * 1024 * 1024, 6, store).await;
    assert_eq!(s.state, TorrentState::Seeding, "{s:?}");
    assert_eq!(s.pieces_have, 6);
    // The reservation is clamped to what incomplete pieces can never occupy.
    assert!(s.read_bytes_peak <= (store / 2) as u64, "{s:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zero_byte_store_still_checks_large_pieces() {
    // A zero-byte store grants empty permits; the check must still read in ranges
    // and finish rather than fail or wait for budget.
    let s = check(2 * 1024 * 1024, 3, 0).await;
    assert_eq!(s.state, TorrentState::Seeding, "{s:?}");
    assert_eq!(s.pieces_have, 3);
}
