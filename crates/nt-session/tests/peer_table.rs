//! The table of dialable peer addresses: an incoming peer is called back at the listen port
//! it announced (BEP 10 `p`), not at the ephemeral port it connected from.

#![allow(clippy::unwrap_used)]

use std::time::Duration;

use nt_bencode::OwnedValue;
use nt_core::Id20;
use nt_metainfo::Metainfo;
use nt_session::{Session, SessionConfig, TorrentState};
use nt_wire::{Handshake, Reserved};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};

const PIECE: usize = 32 * 1024;

fn torrent(file: &[u8]) -> Vec<u8> {
    let pieces: Vec<u8> = file
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", file.len() as i64)
        .with("name", "table.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    OwnedValue::dict().with("info", info).to_bytes()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incoming_peer_is_dialled_back_at_its_listen_port() {
    let file = vec![0x5au8; PIECE * 2];
    let torrent = torrent(&file);
    let ih: Id20 = Metainfo::from_bytes(&torrent).unwrap().info_hash.wire_id();
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(SessionConfig {
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        store_buffer_bytes: 1024 * 1024,
        handshake_timeout: Duration::from_secs(2),
        reconnect_backoff: Duration::from_millis(100),
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    })
    .await
    .unwrap();
    // A leecher (only a torrent that downloads dials out); nothing to download from.
    let h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    // Peers that arrive during the initial check are dropped: wait for it to end.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while h.stats().state == TorrentState::Checking {
        assert!(std::time::Instant::now() < deadline, "check never ended");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_ne!(h.stats().state, TorrentState::Seeding);

    // Our own "listen port": the session must come here once we are gone.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listen_port = listener.local_addr().unwrap().port();

    let mut s = TcpStream::connect(session.local_addr().unwrap())
        .await
        .unwrap();
    let hs = Handshake {
        reserved: Reserved::NONE.with_extension_protocol(true),
        info_hash: ih,
        peer_id: Id20([7; 20]),
    };
    s.write_all(&hs.to_bytes()).await.unwrap();
    let payload = format!("d1:mde1:pi{listen_port}ee");
    let mut msg = ((payload.len() + 2) as u32).to_be_bytes().to_vec();
    msg.extend_from_slice(&[20, 0]);
    msg.extend_from_slice(payload.as_bytes());
    s.write_all(&msg).await.unwrap();
    // Let the session take the peer in, then leave.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while h.stats().peers == 0 {
        assert!(std::time::Instant::now() < deadline, "peer never connected");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The extended handshake follows the connection; give it a moment.
    tokio::time::sleep(Duration::from_millis(500)).await;
    drop(s);

    let (conn, _) = tokio::time::timeout(Duration::from_secs(10), listener.accept())
        .await
        .expect("the session never dialled the announced listen port")
        .unwrap();
    drop(conn);
}
