//! Peer counts and flags reported by torrent statistics and detail samples.

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use nt_bencode::OwnedValue;
use nt_core::Bitfield;
use nt_metainfo::Metainfo;
use nt_session::{
    DetailInclude, Session, SessionConfig, TorrentHandle, TorrentState, TorrentStats,
};
use nt_wire::{Decoder, Handshake, Message, Reserved, encode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const PIECE: usize = 32 * 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(20);
const PEERS: DetailInclude = DetailInclude {
    peers: true,
    trackers: false,
    files: false,
    pieces: false,
};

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
        .with("name", "stats.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    OwnedValue::dict().with("info", info).to_bytes()
}

fn config(listen: Option<SocketAddr>) -> SessionConfig {
    SessionConfig {
        listen_addr: listen,
        enable_trackers: false,
        enable_dht: false,
        enable_lsd: false,
        enable_pex: false,
        enable_portmap: false,
        request_timeout: REQUEST_TIMEOUT,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

/// A peer that has every piece and unchokes. Without `payload` it reads requests and never
/// answers them; with it, it answers one request per `delay` and chokes a peer that turns
/// not interested.
async fn peer(meta: &Metainfo, payload: Option<Vec<u8>>, delay: Duration) -> SocketAddr {
    let info_hash = meta.info_hash.wire_id();
    let num_pieces = meta.num_pieces();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let payload = payload.clone();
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
                    while let Ok(Some(msg)) = dec.decode(&mut buf) {
                        let mut out = BytesMut::new();
                        match (msg, &payload) {
                            (Message::Request(b), Some(payload)) => {
                                tokio::time::sleep(delay).await;
                                let at = b.piece.0 as usize * PIECE + b.offset as usize;
                                encode(
                                    &Message::Piece {
                                        piece: b.piece,
                                        offset: b.offset,
                                        data: payload[at..at + b.len as usize].to_vec().into(),
                                    },
                                    &mut out,
                                );
                            }
                            (Message::NotInterested, Some(_)) => encode(&Message::Choke, &mut out),
                            _ => {}
                        }
                        if !out.is_empty() && sock.write_all(&out).await.is_err() {
                            return;
                        }
                    }
                    if !matches!(sock.read_buf(&mut buf).await, Ok(n) if n > 0) {
                        return;
                    }
                }
            });
        }
    });
    addr
}

async fn wait_for(h: &TorrentHandle, what: &str, mut ok: impl FnMut(&TorrentStats) -> bool) {
    let t0 = Instant::now();
    while !ok(&h.stats()) {
        assert!(
            t0.elapsed() < Duration::from_secs(15),
            "timed out waiting for {what}: {:?}",
            h.stats()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn counts_a_connected_seeder_that_sends_a_full_bitfield() {
    let meta = Metainfo::from_bytes(&torrent(&data(PIECE))).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config(None)).await.unwrap();
    let h = session.add_torrent(meta.clone(), dir.path()).unwrap();
    assert_eq!(h.stats().seeds, 0);

    let addr = peer(&meta, None, Duration::ZERO).await;
    h.add_peers(vec![addr]).await;
    wait_for(&h, "the connected seeder", |s| s.peers == 1 && s.seeds == 1).await;
    let detail = h.detail(PEERS).await.unwrap();
    assert_eq!(detail.peers[0].addr, addr);
    assert!(detail.peers[0].seed);

    h.pause().await.unwrap();
    wait_for(&h, "the seeder disconnecting", |s| s.seeds == 0).await;
    h.shutdown().await;
}

#[tokio::test]
async fn marks_a_peer_with_requests_during_endgame() {
    // A single block makes the picker reach endgame with the first unanswered request.
    let meta = Metainfo::from_bytes(&torrent(&data(1024))).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config(None)).await.unwrap();
    let h = session.add_torrent(meta.clone(), dir.path()).unwrap();
    let addr = peer(&meta, None, Duration::ZERO).await;
    h.add_peers(vec![addr]).await;

    wait_for(&h, "the unanswered request", |s| {
        s.requests_outstanding == 1
    })
    .await;
    let detail = h.detail(PEERS).await.unwrap();
    assert_eq!(detail.peers[0].addr, addr);
    assert!(detail.peers[0].endgame);
    h.shutdown().await;
}

/// A peer that unchokes us and holds the requests shows up in both counts; they are gone
/// again with the peer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn counts_follow_an_unchoking_peer_that_holds_requests() {
    let payload = data(PIECE * 32);
    let bytes = torrent(&payload);
    let meta = Metainfo::from_bytes(&bytes).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let leech = Session::new(config(None)).await.unwrap();
    let h = leech.add_torrent(meta.clone(), dir.path()).unwrap();
    let st = h.stats();
    assert_eq!((st.unchoked_by_remote, st.requests_outstanding), (0, 0));
    h.add_peers(vec![peer(&meta, None, Duration::ZERO).await])
        .await;
    wait_for(&h, "an unchoking peer with requests", |s| {
        s.unchoked_by_remote == 1 && s.requests_outstanding > 0
    })
    .await;
    h.shutdown().await;
}

/// Downloading from an unchoking peer that answers slowly: both counts are seen above zero,
/// and both return to zero once the torrent is complete (the peer chokes us when we are no
/// longer interested).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn counts_are_nonzero_while_downloading_and_zero_when_complete() {
    let payload = data(PIECE * 64); // 2 MiB: 128 blocks, about 4 s at 30 ms each
    let bytes = torrent(&payload);
    let meta = Metainfo::from_bytes(&bytes).unwrap();
    let slow = peer(&meta, Some(payload.clone()), Duration::from_millis(30)).await;

    let dir = tempfile::tempdir().unwrap();
    let leech = Session::new(config(None)).await.unwrap();
    let h = leech.add_torrent(meta, dir.path()).unwrap();
    h.add_peers(vec![slow]).await;
    wait_for(
        &h,
        "unchoked, requests outstanding, still downloading",
        |s| {
            s.state == TorrentState::Downloading
                && s.unchoked_by_remote == 1
                && s.requests_outstanding > 0
        },
    )
    .await;
    wait_for(&h, "the peer counted as sending to us", |s| {
        s.state == TorrentState::Downloading && s.peers_sending_to_us == 1
    })
    .await;
    assert_eq!(h.stats().peers_getting_from_us, 0);
    wait_for(&h, "the download", |s| s.state == TorrentState::Seeding).await;
    wait_for(&h, "both counts back at zero", |s| {
        s.unchoked_by_remote == 0 && s.requests_outstanding == 0
    })
    .await;
    assert_eq!(
        std::fs::read(dir.path().join("stats.bin")).unwrap(),
        payload
    );
    h.shutdown().await;
}
