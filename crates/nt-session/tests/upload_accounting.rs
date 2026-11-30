//! Upload accounting counts payload the transport accepted, not payload appended to the write
//! buffer (the ratio goal and the tracker's `uploaded` must not run ahead of the socket).

#![allow(clippy::unwrap_used)]

use std::time::Duration;

use bytes::BytesMut;
use nt_bencode::OwnedValue;
use nt_core::{BlockRef, PieceIndex};
use nt_metainfo::Metainfo;
use nt_session::{EncryptionPolicy, Session, SessionConfig, TorrentState};
use nt_wire::{Decoder, Handshake, Message, Reserved, encode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpSocket;

const PIECE: usize = 256 * 1024;
const BLOCK: u32 = 16 * 1024;
/// Small receive buffer so the writer stalls after a few hundred KiB.
const RCVBUF: u32 = 4096;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uploaded_counts_only_what_the_socket_accepted() {
    let payload: Vec<u8> = (0..PIECE * 64).map(|i| (i * 31 % 251) as u8).collect();
    let pieces: Vec<u8> = payload
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", payload.len() as i64)
        .with("name", "ua.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    let bytes = OwnedValue::dict().with("info", info).to_bytes();
    let meta = Metainfo::from_bytes(&bytes).unwrap();

    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("ua.bin"), &payload).unwrap();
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
    let addr = session.local_addr().unwrap();
    let mut h = session.add_torrent(meta.clone(), dir.path()).unwrap();
    let st = tokio::time::timeout(Duration::from_secs(30), h.wait_active_seeding())
        .await
        .unwrap();
    assert_eq!(st.state, TorrentState::Seeding);

    let sock = TcpSocket::new_v4().unwrap();
    sock.set_recv_buffer_size(RCVBUF).unwrap();
    let mut s = sock.connect(addr).await.unwrap();
    let hs = Handshake {
        reserved: Reserved::NONE,
        info_hash: meta.info_hash.wire_id(),
        peer_id: nt_session::generate_peer_id(),
    };
    let mut out = BytesMut::new();
    out.extend_from_slice(&hs.to_bytes());
    encode(&Message::Interested, &mut out);
    s.write_all(&out).await.unwrap();
    let mut buf = BytesMut::new();
    let dec = Decoder::default();
    let (mut got_hs, mut unchoked) = (false, false);
    while !unchoked {
        if !got_hs && Handshake::decode(&mut buf).unwrap().is_some() {
            got_hs = true;
        }
        while got_hs && let Some(m) = dec.decode(&mut buf).unwrap() {
            unchoked |= matches!(m, Message::Unchoke);
        }
        if !unchoked {
            let n = tokio::time::timeout(Duration::from_secs(10), s.read_buf(&mut buf))
                .await
                .unwrap()
                .unwrap();
            assert!(n > 0);
        }
    }

    // 480 requests (7.5 MiB), then never read again: the writer stalls on a full socket.
    let mut out = BytesMut::new();
    let mut asked = 0u64;
    for p in 0..30u32 {
        for k in 0..16u32 {
            encode(
                &Message::Request(BlockRef {
                    piece: PieceIndex(p),
                    offset: k * BLOCK,
                    len: BLOCK,
                }),
                &mut out,
            );
            asked += u64::from(BLOCK);
        }
    }
    s.write_all(&out).await.unwrap();

    // Wait for the (once-a-second) stats to settle while the peer stays silent.
    let mut last = u64::MAX;
    let mut stable = 0;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let up = h.stats().uploaded;
        if up == last {
            stable += 1;
            if stable >= 4 {
                break;
            }
        } else {
            stable = 0;
            last = up;
        }
    }
    let uploaded = h.stats().uploaded;

    // The kernel's buffer size is not a constant (it differs between runs and under load), so
    // it is measured on this very connection: stopping the torrent closes the stuck writer's
    // socket, and everything the kernel had accepted from it is still delivered before EOF.
    // Counting the piece payload of the messages that arrived whole gives exactly what the
    // transport took. The stuck write is incomplete, so a counter that ran ahead of the
    // socket would exceed it.
    tokio::time::timeout(Duration::from_secs(60), h.shutdown())
        .await
        .unwrap();
    let mut received = 0u64;
    loop {
        while let Some(m) = dec.decode(&mut buf).unwrap() {
            if let Message::Piece { data, .. } = m {
                received += data.len() as u64;
            }
        }
        let n = tokio::time::timeout(Duration::from_secs(30), s.read_buf(&mut buf))
            .await
            .unwrap()
            .unwrap();
        if n == 0 {
            break;
        }
    }
    assert!(
        received < asked,
        "the writer never stalled: the kernel took all {asked} bytes"
    );
    assert!(
        uploaded <= received,
        "counted {uploaded} payload bytes but the kernel took only {received}"
    );
}
