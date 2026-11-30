//! Time the client itself spends not reading (download limit) must not count against the peer:
//! no inactivity disconnect, no snub, no request timeout.

#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use nt_bencode::OwnedValue;
use nt_core::Bitfield;
use nt_metainfo::Metainfo;
use nt_session::{EncryptionPolicy, Session, SessionConfig};
use nt_wire::{Decoder, Handshake, Message, Reserved, encode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const PIECE: usize = 32 * 1024;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_throttled_download_does_not_snub_or_drop_a_healthy_peer() {
    let payload: Vec<u8> = (0..PIECE * 32).map(|i| (i * 7 % 253) as u8).collect();
    let pieces: Vec<u8> = payload
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", payload.len() as i64)
        .with("name", "tc.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    let bytes = OwnedValue::dict().with("info", info).to_bytes();
    let meta = Metainfo::from_bytes(&bytes).unwrap();

    // A seeder that answers every request promptly.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cancels = Arc::new(AtomicU32::new(0));
    let closed = Arc::new(AtomicBool::new(false));
    let served = Arc::new(AtomicU32::new(0));
    {
        let (cancels, closed, served) = (cancels.clone(), closed.clone(), served.clone());
        let info_hash = meta.info_hash.wire_id();
        let num_pieces = meta.num_pieces();
        let payload = payload.clone();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::new();
            loop {
                if Handshake::decode(&mut buf).unwrap().is_some() {
                    break;
                }
                assert!(sock.read_buf(&mut buf).await.unwrap() > 0);
            }
            let hs = Handshake {
                reserved: Reserved::NONE,
                info_hash,
                peer_id: nt_session::generate_peer_id(),
            };
            let mut out = BytesMut::new();
            out.extend_from_slice(&hs.to_bytes());
            encode(&Message::bitfield(&Bitfield::full(num_pieces)), &mut out);
            encode(&Message::Unchoke, &mut out);
            sock.write_all(&out).await.unwrap();
            let dec = Decoder::default();
            loop {
                let mut out = BytesMut::new();
                while let Ok(Some(m)) = dec.decode(&mut buf) {
                    match m {
                        Message::Request(b) => {
                            let at = b.piece.0 as usize * PIECE + b.offset as usize;
                            encode(
                                &Message::Piece {
                                    piece: b.piece,
                                    offset: b.offset,
                                    data: Bytes::copy_from_slice(&payload[at..at + b.len as usize]),
                                },
                                &mut out,
                            );
                            served.fetch_add(1, Ordering::Relaxed);
                        }
                        Message::Cancel(_) => {
                            cancels.fetch_add(1, Ordering::Relaxed);
                        }
                        _ => {}
                    }
                }
                if !out.is_empty() && sock.write_all(&out).await.is_err() {
                    closed.store(true, Ordering::Relaxed);
                    return;
                }
                if !matches!(sock.read_buf(&mut buf).await, Ok(n) if n > 0) {
                    closed.store(true, Ordering::Relaxed);
                    return;
                }
            }
        });
    }

    let dir = tempfile::tempdir().unwrap();
    let leech = Session::new(SessionConfig {
        listen_addr: None,
        enable_trackers: false,
        enable_dht: false,
        enable_pex: false,
        enable_portmap: false,
        encryption: EncryptionPolicy::Disabled,
        // 4 KiB/s: one 16 KiB read owes the limiter about four seconds, longer than the
        // inactivity timeout and the snub threshold below.
        download_limit: Some(4 * 1024),
        peer_timeout: Duration::from_secs(3),
        request_timeout: Duration::from_secs(6),
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    })
    .await
    .unwrap();
    let h = leech.add_torrent(meta.clone(), dir.path()).unwrap();
    h.add_peers(vec![addr]).await;

    let t0 = Instant::now();
    while t0.elapsed() < Duration::from_secs(16) {
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(
            !closed.load(Ordering::Relaxed),
            "the peer was dropped while we throttled ourselves ({:?})",
            t0.elapsed()
        );
        assert_eq!(
            cancels.load(Ordering::Relaxed),
            0,
            "the peer was snubbed while we throttled ourselves ({:?})",
            t0.elapsed()
        );
    }
    assert!(served.load(Ordering::Relaxed) > 0);
    assert_eq!(h.stats().peers, 1);
    h.shutdown().await;
}
