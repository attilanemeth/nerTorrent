//! A completed download is reported durable (flushed) only after the completion flush, and
//! incremental syncs keep that flush small.

#![allow(clippy::unwrap_used)]

use std::time::Duration;

use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{Session, SessionConfig, TorrentState};

const PIECE: usize = 16 * 1024;

fn data(len: usize) -> Vec<u8> {
    let mut x = 0x9e37_79b9_7f4a_7c15_u64;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

fn config(listen: bool, sync_threshold_bytes: u64) -> SessionConfig {
    SessionConfig {
        listen_addr: listen.then(|| "127.0.0.1:0".parse().unwrap()),
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        store_buffer_bytes: 1024 * 1024,
        sync_threshold_bytes,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn complete_is_durable_after_wait_complete_with_incremental_syncs() {
    let file = data(PIECE * 64 + 5);
    let pieces: Vec<u8> = file
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", file.len() as i64)
        .with("name", "d.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    let torrent = OwnedValue::dict().with("info", info).to_bytes();

    let sdir = tempfile::tempdir().unwrap();
    std::fs::write(sdir.path().join("d.bin"), &file).unwrap();
    let seed = Session::new(config(true, 0)).await.unwrap();
    let addr = seed.local_addr().unwrap();
    let mut sh = seed
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), sdir.path())
        .unwrap();
    let st = tokio::time::timeout(Duration::from_secs(30), sh.wait_active_seeding())
        .await
        .unwrap();
    assert!(st.durable, "found complete on disk");

    // Syncs every 64 KiB: many incremental syncs, a small tail for the completion flush.
    let ldir = tempfile::tempdir().unwrap();
    let leech = Session::new(config(false, 64 * 1024)).await.unwrap();
    let mut lh = leech
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), ldir.path())
        .unwrap();
    lh.add_peers(vec![addr]).await;
    let st = tokio::time::timeout(Duration::from_secs(30), lh.wait_complete())
        .await
        .unwrap();
    assert_eq!(st.state, TorrentState::Seeding);
    assert!(st.is_durable_complete(), "{st:?}");
    assert_eq!(std::fs::read(ldir.path().join("d.bin")).unwrap(), file);
    lh.shutdown().await;
    sh.shutdown().await;
}
