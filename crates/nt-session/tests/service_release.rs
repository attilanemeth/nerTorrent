//! A session with the network services on (DHT, LSD, trackers) gives back every descriptor it
//! opened once it is shut down and dropped. Loopback only; unix (it counts this process's
//! descriptors). Portmap stays off: it needs a gateway. Peer TCP sockets belong to the peer
//! tasks, which shutdown does not join (they close a few turns later); the session here has
//! no peers.
#![cfg(unix)]
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{Session, SessionConfig, TorrentState};

const PIECE: usize = 32 * 1024;

/// The descriptor table is process-global: every test in this binary holds this lock for its
/// whole body, so the fd-count test never measures while a sibling holds sockets.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn torrent(content: &[u8]) -> Vec<u8> {
    let pieces: Vec<u8> = content
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", content.len() as i64)
        .with("name", "svc.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    OwnedValue::dict()
        .with("announce", "http://127.0.0.1:1/announce")
        .with(
            "announce-list",
            vec![
                OwnedValue::from(vec![OwnedValue::from("http://127.0.0.1:1/announce")]),
                OwnedValue::from(vec![OwnedValue::from("udp://127.0.0.1:1/announce")]),
            ],
        )
        .with("info", info)
        .to_bytes()
}

fn open_fds() -> usize {
    std::fs::read_dir("/dev/fd").unwrap().count()
}

async fn cycle(torrent: &[u8], dir: &std::path::Path) {
    let cfg = SessionConfig {
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        enable_dht: true,
        dht_bootstrap: Vec::new(),
        enable_lsd: true,
        lsd_bind_addr: Some("127.0.0.1:0".parse().unwrap()),
        lsd_extra_dests: vec!["127.0.0.1:9".parse().unwrap()],
        enable_trackers: true,
        allow_local_trackers: true,
        enable_portmap: false,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    };
    let session = Session::new(cfg).await.unwrap();
    let mut h = session
        .add_torrent(Metainfo::from_bytes(torrent).unwrap(), dir)
        .unwrap();
    let st = tokio::time::timeout(Duration::from_secs(30), h.wait_complete())
        .await
        .unwrap();
    assert_eq!(st.state, TorrentState::Seeding);
    session.shutdown().await;
    drop(h);
    drop(session);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shut_down_session_with_every_service_on_returns_its_descriptors() {
    let _serial = SERIAL.lock().await;
    let content = vec![7u8; PIECE * 4];
    let torrent = torrent(&content);
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("svc.bin"), &content).unwrap();

    // Warm-up: one-time process-wide descriptors (runtime, pools, resolvers) appear here.
    cycle(&torrent, dir.path()).await;
    let baseline = open_fds();
    let mut counts = Vec::new();
    for _ in 0..5 {
        cycle(&torrent, dir.path()).await;
        // Detached peer/service tasks close their sockets a few scheduler turns after
        // shutdown; under load that can take a while, so wait (bounded) for the count to
        // come back instead of sampling once.
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while open_fds() != baseline && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        counts.push(open_fds());
    }
    assert!(
        counts.iter().all(|&n| n == baseline),
        "descriptors after each cycle {counts:?}, baseline {baseline}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nothing_can_be_added_after_shutdown() {
    let _serial = SERIAL.lock().await;
    let content = vec![7u8; PIECE * 4];
    let torrent = torrent(&content);
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("svc.bin"), &content).unwrap();
    let session = Session::new(SessionConfig {
        listen_addr: None,
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        ..SessionConfig::default()
    })
    .await
    .unwrap();
    session.shutdown().await;
    // A second shutdown is harmless.
    session.shutdown().await;
    let added = session.add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path());
    assert!(added.is_err(), "a torrent was added to a shut down session");
}
