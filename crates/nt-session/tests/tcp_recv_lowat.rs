//! A fake loopback peer delivers fragmented full and short Piece bodies.

use std::net::Ipv4Addr;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use nt_bencode::OwnedValue;
use nt_core::{BLOCK_SIZE, Id20};
use nt_metainfo::Metainfo;
use nt_session::{EncryptionPolicy, Session, SessionConfig, TorrentState, UtpPolicy};
use nt_wire::{Decoder, Handshake, Message, Reserved, encode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};

const PIECE: usize = BLOCK_SIZE as usize;
const TAIL: usize = 707;
const TIMEOUT: Duration = Duration::from_secs(15);

#[tokio::test]
async fn fragmented_full_and_short_blocks_complete_with_a_download_limit() {
    download_fragmented(
        PIECE + TAIL,
        257,
        Duration::from_millis(2),
        SessionConfig {
            download_limit: Some(8 * 1024),
            ..SessionConfig::default()
        },
    )
    .await;
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[tokio::test]
async fn slowly_arriving_piece_survives_the_peer_inactivity_timeout() {
    // About 3.2 s of body fragments, with no other inbound messages. This exceeds the
    // inactivity timeout even with the one-second tick, and completes before snubbing.
    download_fragmented(
        PIECE,
        1024,
        Duration::from_millis(200),
        SessionConfig {
            peer_timeout: Duration::from_secs(1),
            request_timeout: Duration::from_secs(40),
            ..SessionConfig::default()
        },
    )
    .await;
}

async fn download_fragmented(
    data_len: usize,
    fragment_len: usize,
    fragment_delay: Duration,
    config: SessionConfig,
) {
    let data = Bytes::from(vec![0x5a; data_len]);
    let hashes: Vec<_> = data
        .chunks(PIECE)
        .flat_map(|p| nt_hash::sha1(p).0)
        .collect();
    let info = OwnedValue::dict()
        .with("name", "fragmented.bin")
        .with("length", data.len() as i64)
        .with("piece length", PIECE as i64)
        .with("pieces", hashes);
    let meta = Metainfo::from_bytes(&OwnedValue::dict().with("info", info).to_bytes())
        .expect("parse metainfo");
    let dir = tempfile::tempdir().expect("download directory");
    let session = Session::new(SessionConfig {
        listen_addr: Some((Ipv4Addr::LOCALHOST, 0).into()),
        encryption: EncryptionPolicy::Disabled,
        utp: UtpPolicy::Disabled,
        enable_dht: false,
        enable_trackers: false,
        enable_pex: false,
        enable_portmap: false,
        tcp_recv_lowat: true,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..config
    })
    .await
    .expect("bind session on TCP loopback");
    let mut torrent = session
        .add_torrent(meta.clone(), dir.path())
        .expect("add torrent");

    timeout(TIMEOUT, async {
        while torrent.stats().state == TorrentState::Checking {
            assert!(torrent.changed().await, "torrent stopped");
        }
        let addr = session.local_addr().expect("listener address");
        let mut peer = TcpStream::connect(addr).await.expect("connect fake peer");
        peer.set_nodelay(true).expect("disable Nagle");
        let hello = Handshake {
            reserved: Reserved::NONE.with_fast_extension(true),
            info_hash: meta.info_hash.wire_id(),
            peer_id: Id20(*b"-NTTEST-123456789012"),
        };
        peer.write_all(&hello.to_bytes()).await.expect("handshake");
        let mut buf = BytesMut::new();
        while Handshake::decode(&mut buf)
            .expect("valid handshake")
            .is_none()
        {
            assert!(peer.read_buf(&mut buf).await.expect("read handshake") > 0);
        }
        let mut send = BytesMut::new();
        encode(&Message::HaveAll, &mut send);
        encode(&Message::Unchoke, &mut send);
        peer.write_all(&send).await.expect("advertise pieces");

        let decoder = Decoder::for_pieces(meta.num_pieces());
        let mut sent = vec![false; meta.num_pieces() as usize];
        while !sent.iter().all(|&done| done) {
            let Some(message) = decoder.decode(&mut buf).expect("decode leecher message") else {
                assert!(peer.read_buf(&mut buf).await.expect("read leecher message") > 0);
                continue;
            };
            if let Message::Request(block) = message {
                let piece = block.piece.0 as usize;
                let start = piece * PIECE;
                let end = (start + PIECE).min(data.len());
                assert!(!sent[piece], "duplicate request");
                assert_eq!(block.len as usize, end - start);
                assert_eq!(block.offset, 0);
                send.clear();
                encode(
                    &Message::Piece {
                        piece: block.piece,
                        offset: 0,
                        data: data.slice(start..end),
                    },
                    &mut send,
                );
                for chunk in send.chunks(fragment_len) {
                    peer.write_all(chunk).await.expect("send Piece fragment");
                    sleep(fragment_delay).await;
                }
                sent[piece] = true;
            }
        }
        let stats = torrent.wait_complete().await;
        assert!(stats.is_durable_complete(), "{stats:?}");
        assert_eq!(stats.hash_failures, 0);
        assert_eq!(
            std::fs::read(dir.path().join("fragmented.bin")).expect("read downloaded file"),
            data.as_ref()
        );
    })
    .await
    .expect("fragmented download stalled");
    session.shutdown().await;
}
