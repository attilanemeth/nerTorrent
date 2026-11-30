//! A peer that flaps its interest is disconnected; one that repeats its bitfield / have-all
//! is tolerated (the repeat is ignored).

#![allow(clippy::unwrap_used)]

use std::time::Duration;

use bytes::{Bytes, BytesMut};
use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{EncryptionPolicy, Session, SessionConfig, TorrentState};
use nt_wire::{Handshake, Message, Reserved, encode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const PIECE: usize = 32 * 1024;

async fn seeder() -> (Session, Metainfo, tempfile::TempDir) {
    let payload: Vec<u8> = (0..PIECE * 32).map(|i| (i * 31 % 251) as u8).collect();
    let pieces: Vec<u8> = payload
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", payload.len() as i64)
        .with("name", "pa.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    let bytes = OwnedValue::dict().with("info", info).to_bytes();
    let meta = Metainfo::from_bytes(&bytes).unwrap();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("pa.bin"), &payload).unwrap();
    let session = Session::new(SessionConfig {
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        enable_trackers: false,
        enable_dht: false,
        enable_pex: false,
        enable_portmap: false,
        encryption: EncryptionPolicy::Disabled,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    })
    .await
    .unwrap();
    let mut h = session.add_torrent(meta.clone(), dir.path()).unwrap();
    let st = tokio::time::timeout(Duration::from_secs(30), h.wait_active_seeding())
        .await
        .unwrap();
    assert_eq!(st.state, TorrentState::Seeding);
    (session, meta, dir)
}

/// Connects, handshakes and sends `msgs`. True if the seeder closed the connection within
/// `wait`.
async fn closed_after(
    session: &Session,
    meta: &Metainfo,
    msgs: &[Message],
    wait: Duration,
) -> bool {
    let mut s = TcpStream::connect(session.local_addr().unwrap())
        .await
        .unwrap();
    let hs = Handshake {
        reserved: Reserved::NONE,
        info_hash: meta.info_hash.wire_id(),
        peer_id: nt_session::generate_peer_id(),
    };
    let mut out = BytesMut::new();
    out.extend_from_slice(&hs.to_bytes());
    for m in msgs {
        encode(m, &mut out);
    }
    s.write_all(&out).await.unwrap();
    let deadline = tokio::time::Instant::now() + wait;
    let mut buf = BytesMut::new();
    loop {
        match tokio::time::timeout_at(deadline, s.read_buf(&mut buf)).await {
            Err(_) => return false,
            Ok(Ok(0) | Err(_)) => return true,
            Ok(Ok(_)) => buf.clear(),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repeated_base_is_ignored_and_interest_flapping_is_disconnected() {
    let (session, meta, _dir) = seeder().await;
    let wait = Duration::from_secs(5);
    let partial = || Message::Bitfield(Bytes::from_static(&[0b1010_0000, 0, 0, 0]));

    // Behaves: one bitfield, one interest change.
    assert!(
        !closed_after(
            &session,
            &meta,
            &[partial(), Message::Interested],
            Duration::from_secs(2)
        )
        .await
    );
    // Repeated bitfield / have-all: ignored, the connection stays.
    let short = Duration::from_secs(2);
    assert!(!closed_after(&session, &meta, &[partial(), partial()], short).await);
    assert!(!closed_after(&session, &meta, &[partial(), Message::HaveAll], short).await);
    // Interest flapping.
    let flaps: Vec<Message> = (0..60)
        .map(|i| {
            if i % 2 == 0 {
                Message::Interested
            } else {
                Message::NotInterested
            }
        })
        .collect();
    assert!(closed_after(&session, &meta, &flaps, wait).await);
    // Repeating the same interest is ignored, not a flap.
    let same: Vec<Message> = (0..60).map(|_| Message::Interested).collect();
    assert!(!closed_after(&session, &meta, &same, Duration::from_secs(2)).await);
    session.shutdown().await;
}
