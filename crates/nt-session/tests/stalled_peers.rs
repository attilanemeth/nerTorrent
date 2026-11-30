//! Starvation regression (M2 50x100 load run): blocks requested from peers that accept
//! requests but never answer (congested seeders) must not wait for `request_timeout`.
//! Several such peers hold every block (endgame duplicates are capped), then a fast seeder
//! shows up and has to get the blocks back through snubbing.

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use nt_bencode::OwnedValue;
use nt_core::Bitfield;
use nt_metainfo::Metainfo;
use nt_session::{Session, SessionConfig, TorrentState};
use nt_wire::{Decoder, Handshake, Message, Reserved, encode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const PIECE: usize = 32 * 1024;
const STALLERS: usize = 4;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(20);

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

fn torrent(payload: &[u8]) -> Vec<u8> {
    let pieces: Vec<u8> = payload
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", payload.len() as i64)
        .with("name", "stall.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    OwnedValue::dict().with("info", info).to_bytes()
}

fn config(listen: Option<SocketAddr>) -> SessionConfig {
    SessionConfig {
        listen_addr: listen,
        enable_trackers: false,
        enable_dht: false,
        enable_pex: false,
        enable_portmap: false,
        request_timeout: REQUEST_TIMEOUT,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

/// A peer that has every piece, unchokes, reads requests and never answers them.
async fn staller(meta: &Metainfo) -> SocketAddr {
    let info_hash = meta.info_hash.wire_id();
    let num_pieces = meta.num_pieces();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = BytesMut::new();
                loop {
                    match Handshake::decode(&mut buf) {
                        Ok(Some(_)) => break,
                        Ok(None) => {}
                        Err(_) => return,
                    }
                    if !matches!(sock.read_buf(&mut buf).await, Ok(n) if n > 0) {
                        return;
                    }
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
                if sock.write_all(&out).await.is_err() {
                    return;
                }
                let dec = Decoder::default();
                loop {
                    while let Ok(Some(_)) = dec.decode(&mut buf) {}
                    if !matches!(sock.read_buf(&mut buf).await, Ok(n) if n > 0) {
                        return;
                    }
                }
            });
        }
    });
    addr
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_peers_do_not_hold_blocks_until_request_timeout() {
    let payload = data(PIECE * 32); // 1 MiB: 64 blocks
    let bytes = torrent(&payload);
    let meta = Metainfo::from_bytes(&bytes).unwrap();

    let seed_dir = tempfile::tempdir().unwrap();
    std::fs::write(seed_dir.path().join("stall.bin"), &payload).unwrap();
    let seed = Session::new(config(Some("127.0.0.1:0".parse().unwrap())))
        .await
        .unwrap();
    let seed_addr = seed.local_addr().unwrap();
    let mut sh = seed
        .add_torrent(Metainfo::from_bytes(&bytes).unwrap(), seed_dir.path())
        .unwrap();
    let st = tokio::time::timeout(Duration::from_secs(30), sh.wait_active_seeding())
        .await
        .unwrap();
    assert_eq!(st.state, TorrentState::Seeding);

    let leech_dir = tempfile::tempdir().unwrap();
    let leech = Session::new(config(None)).await.unwrap();
    let mut h = leech.add_torrent(meta.clone(), leech_dir.path()).unwrap();
    let mut stallers = Vec::new();
    for _ in 0..STALLERS {
        stallers.push(staller(&meta).await);
    }
    h.add_peers(stallers).await;
    // Let the stallers take every block (queues, then endgame duplicates up to the caps).
    let t0 = Instant::now();
    while h.stats().peers < STALLERS && t0.elapsed() < Duration::from_secs(10) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(h.stats().peers, STALLERS, "{:?}", h.stats());
    tokio::time::sleep(Duration::from_secs(2)).await;

    let start = Instant::now();
    h.add_peers(vec![seed_addr]).await;
    let st = tokio::time::timeout(REQUEST_TIMEOUT, h.wait_complete())
        .await
        .expect("blocks stayed with the stalled peers until request_timeout");
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    assert!(
        start.elapsed() < REQUEST_TIMEOUT * 3 / 4,
        "took {:?}",
        start.elapsed()
    );
    h.shutdown().await;
    assert_eq!(
        std::fs::read(leech_dir.path().join("stall.bin")).unwrap(),
        payload
    );
}
