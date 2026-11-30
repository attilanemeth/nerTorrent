//! BEP 54 `lt_donthave` reaches the streaming deadline scheduler: the peer's requests for the
//! withdrawn piece are released (cancelled on the wire) and never renewed.

#![allow(clippy::unwrap_used)]

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use nt_bencode::OwnedValue;
use nt_core::Bitfield;
use nt_metainfo::Metainfo;
use nt_session::{EncryptionPolicy, Session, SessionConfig};
use nt_wire::{Decoder, Handshake, Message, Reserved, encode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const PIECE: usize = 64 * 1024;
const PIECES: usize = 12;
const LOST: u32 = 1;

#[derive(Default)]
struct Seen {
    requests_before: HashSet<u32>,
    cancelled: HashSet<u32>,
    requested_after: bool,
    sent_donthave: bool,
}

/// `lt_donthave` id the client advertised in its extended handshake payload (bencoded text).
fn donthave_id(payload: &[u8]) -> Option<u8> {
    let key = b"11:lt_donthavei";
    let at = payload.windows(key.len()).position(|w| w == key)? + key.len();
    let end = payload[at..].iter().position(|&c| c == b'e')? + at;
    std::str::from_utf8(&payload[at..end]).ok()?.parse().ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn donthave_releases_streaming_requests() {
    let payload: Vec<u8> = (0..PIECE * PIECES).map(|i| (i % 249) as u8).collect();
    let pieces: Vec<u8> = payload
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", payload.len() as i64)
        .with("name", "dh.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    let meta = Metainfo::from_bytes(&OwnedValue::dict().with("info", info).to_bytes()).unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(Mutex::new(Seen::default()));
    {
        let seen = Arc::clone(&seen);
        let info_hash = meta.info_hash.wire_id();
        let num_pieces = meta.num_pieces();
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
                reserved: Reserved::NONE.with_extension_protocol(true),
                info_hash,
                peer_id: nt_session::generate_peer_id(),
            };
            let mut out = BytesMut::new();
            out.extend_from_slice(&hs.to_bytes());
            encode(&Message::bitfield(&Bitfield::full(num_pieces)), &mut out);
            encode(&Message::Unchoke, &mut out);
            sock.write_all(&out).await.unwrap();
            let dec = Decoder::default();
            let mut dh_id = None;
            loop {
                while let Some(m) = dec.decode(&mut buf).unwrap() {
                    match m {
                        Message::Extended { id: 0, payload } => {
                            dh_id = dh_id.or_else(|| donthave_id(&payload));
                        }
                        Message::Request(b) => {
                            let mut s = seen.lock().unwrap();
                            if s.cancelled.contains(&LOST) {
                                // Requests that crossed the withdrawal on the wire do not count.
                                s.requested_after |= b.piece.0 == LOST;
                            } else {
                                s.requests_before.insert(b.piece.0);
                            }
                        }
                        Message::Cancel(b) => {
                            let mut s = seen.lock().unwrap();
                            if s.sent_donthave {
                                s.cancelled.insert(b.piece.0);
                            }
                        }
                        _ => {}
                    }
                }
                let ready = !seen.lock().unwrap().sent_donthave
                    && seen.lock().unwrap().requests_before.contains(&LOST);
                if ready && let Some(id) = dh_id {
                    let mut out = BytesMut::new();
                    encode(
                        &Message::Extended {
                            id,
                            payload: Bytes::copy_from_slice(&LOST.to_be_bytes()),
                        },
                        &mut out,
                    );
                    seen.lock().unwrap().sent_donthave = true;
                    sock.write_all(&out).await.unwrap();
                }
                if !matches!(sock.read_buf(&mut buf).await, Ok(n) if n > 0) {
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
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    })
    .await
    .unwrap();
    let h = leech.add_torrent(meta, dir.path()).unwrap();
    let t0 = Instant::now();
    while h.stats().state != nt_session::TorrentState::Downloading {
        assert!(t0.elapsed() < Duration::from_secs(20));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // A window over the first four pieces; the peer never answers, so its requests stay out.
    h.set_streaming_range(0, 0, (4 * PIECE) as u64, 256 * 1024)
        .await
        .unwrap();
    h.add_peers(vec![addr]).await;

    let t0 = Instant::now();
    loop {
        {
            let s = seen.lock().unwrap();
            if s.sent_donthave && s.cancelled.contains(&LOST) {
                break;
            }
        }
        assert!(
            t0.elapsed() < Duration::from_secs(6),
            "no cancel for the withdrawn piece (requests before: {:?})",
            seen.lock().unwrap().requests_before
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(
        !seen.lock().unwrap().requested_after,
        "the withdrawn piece was requested again"
    );
}
