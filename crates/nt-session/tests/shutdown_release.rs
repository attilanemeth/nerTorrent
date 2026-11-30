//! After `TorrentHandle::shutdown` returns promptly, the same torrent can be added again at
//! the same path: nothing long-lived (web seed tasks, peer tasks, handshakes, disk jobs) may
//! keep the storage guard alive. Loopback only.

#![allow(clippy::unwrap_used)]

mod common;
#[path = "common/wire.rs"]
mod wire;

use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use common::{IO_TIMEOUT, wait_for_stats};
use nt_bencode::OwnedValue;
use nt_core::{BlockRef, PieceIndex};
use nt_metainfo::Metainfo;
use nt_session::{
    EncryptionPolicy, Session, SessionConfig, TorrentHandle, TorrentState, UtpPolicy,
};
use nt_wire::{Decoder, Handshake, Message, Reserved, encode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket};

const PIECE: usize = 32 * 1024;
const NAME: &str = "rel.bin";

fn data(len: usize, seed: u64) -> Vec<u8> {
    let mut x = seed | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

fn make_torrent(content: &[u8], url_list: &[String]) -> Vec<u8> {
    let pieces: Vec<u8> = content
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", content.len() as i64)
        .with("name", NAME)
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    let urls: Vec<OwnedValue> = url_list
        .iter()
        .map(|u| OwnedValue::from(u.as_str()))
        .collect();
    OwnedValue::dict()
        .with("info", info)
        .with("url-list", urls)
        .to_bytes()
}

fn config() -> SessionConfig {
    SessionConfig {
        listen_addr: None,
        enable_trackers: false,
        enable_dht: false,
        store_buffer_bytes: 1024 * 1024,
        webseed_allow_local: true,
        webseed_request_timeout: Duration::from_secs(120),
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

/// Accepts connections and never answers; counts the ones that sent something (or any, when
/// `read_first` is false).
async fn black_hole(read_first: bool) -> (SocketAddr, tokio::sync::mpsc::UnboundedReceiver<()>) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = l.accept().await else {
                return;
            };
            let tx = tx.clone();
            tokio::spawn(async move {
                if read_first {
                    let mut b = [0u8; 1];
                    let _ = s.read(&mut b).await;
                }
                let _ = tx.send(());
                std::future::pending::<()>().await;
            });
        }
    });
    (addr, rx)
}

async fn shut_and_readd(
    session: &Session,
    h: TorrentHandle,
    torrent: &[u8],
    dir: &Path,
    timeout: Duration,
) {
    tokio::time::timeout(timeout, h.shutdown())
        .await
        .expect("shutdown did not release storage");
    let h2 = session
        .add_torrent(Metainfo::from_bytes(torrent).unwrap(), dir)
        .expect("re-add right after shutdown");
    tokio::time::timeout(timeout, h2.shutdown())
        .await
        .expect("re-added torrent did not shut down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_with_a_web_seed_request_in_flight() {
    let content = data(PIECE * 64, 7);
    // The server reads the request and never answers: a range request stays in flight.
    let (addr, mut hits) = black_hole(true).await;
    let torrent = make_torrent(&content, &[format!("http://{addr}/{NAME}")]);
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config()).await.unwrap();
    let h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), hits.recv())
        .await
        .expect("no web seed request arrived")
        .unwrap();
    shut_and_readd(&session, h, &torrent, dir.path(), Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_with_a_peer_stuck_in_the_handshake() {
    let content = data(PIECE * 64, 8);
    let (addr, mut hits) = black_hole(false).await;
    let torrent = make_torrent(&content, &[]);
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config()).await.unwrap();
    let h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    h.add_peers(vec![addr]).await;
    tokio::time::timeout(Duration::from_secs(20), hits.recv())
        .await
        .expect("the peer was never dialled")
        .unwrap();
    shut_and_readd(&session, h, &torrent, dir.path(), Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_with_peers_mid_download() {
    let content = Bytes::from(data(PIECE * 1024, 9));
    let torrent = make_torrent(&content, &[]);
    let meta = Metainfo::from_bytes(&torrent).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(SessionConfig {
        encryption: EncryptionPolicy::Disabled,
        utp: UtpPolicy::Disabled,
        // The peer must remain live and owe blocks throughout the shutdown allowance.
        request_timeout: 3 * IO_TIMEOUT,
        peer_timeout: 3 * IO_TIMEOUT,
        ..config()
    })
    .await
    .unwrap();
    let h = session.add_torrent(meta.clone(), dir.path()).unwrap();
    h.add_peers(vec![listener.local_addr().unwrap()]).await;
    let _peer = tokio::time::timeout(IO_TIMEOUT, async {
        let mut peer = wire::Seeder::accept(&listener, &meta, 1).await;
        let mut sent = HashSet::new();
        let mut sent_bytes = vec![0; meta.num_pieces() as usize];
        loop {
            let block = peer.request().await.expect("no block request");
            peer.send_block(block, &content, PIECE).await;
            let piece_bytes = &mut sent_bytes[block.piece.0 as usize];
            if sent.insert(block) {
                *piece_bytes += block.len as usize;
            }
            if *piece_bytes == PIECE {
                break;
            }
        }
        // The leecher has received a full piece and this later request stays unanswered.
        let pending = peer.request().await.expect("no follow-up block request");
        assert!(!sent.contains(&pending));
        peer
    })
    .await
    .expect("peer did not start the transfer");
    let st = wait_for_stats(&h, IO_TIMEOUT, "live, incomplete transfer", |s| {
        s.pieces_have > 0 && s.peers == 1
    })
    .await;
    assert_eq!(st.state, TorrentState::Downloading);
    assert!(st.downloaded > 0, "{st:?}");
    assert!(st.pieces_have < st.pieces_total, "{st:?}");
    shut_and_readd(&session, h, &torrent, dir.path(), IO_TIMEOUT).await;
}

/// A peer that asks for far more than the kernel buffers hold and then stops reading leaves
/// our writer stuck on a full socket. `Close` must still end the peer task at once instead of
/// waiting for the 30 s write timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stuck_write_does_not_delay_close() {
    const BLOCK: u32 = 16 * 1024;
    let content = data(PIECE * 256, 11); // 8 MiB
    let torrent = make_torrent(&content, &[]);
    let meta = Metainfo::from_bytes(&torrent).unwrap();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(NAME), &content).unwrap();
    let session = Session::new(SessionConfig {
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        encryption: EncryptionPolicy::Disabled,
        utp: UtpPolicy::Disabled,
        ..config()
    })
    .await
    .unwrap();
    let addr = session.local_addr().unwrap();
    let mut h = session.add_torrent(meta.clone(), dir.path()).unwrap();
    let st = tokio::time::timeout(IO_TIMEOUT, h.wait_active_seeding())
        .await
        .unwrap();
    assert_eq!(st.state, TorrentState::Seeding);

    let sock = TcpSocket::new_v4().unwrap();
    sock.set_recv_buffer_size(4096).unwrap();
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
            let n = tokio::time::timeout(IO_TIMEOUT, s.read_buf(&mut buf))
                .await
                .unwrap()
                .unwrap();
            assert!(n > 0);
        }
    }
    // 8 MiB of requests, then never read again: the writer blocks on a full socket.
    let mut out = BytesMut::new();
    for p in 0..256u32 {
        for k in 0..2u32 {
            encode(
                &Message::Request(BlockRef {
                    piece: PieceIndex(p),
                    offset: k * BLOCK,
                    len: BLOCK,
                }),
                &mut out,
            );
        }
    }
    s.write_all(&out).await.unwrap();

    // Stuck once the (once-a-second) upload counter stops moving for two updates in a row.
    let mut last = u64::MAX;
    let mut stable = 0;
    let mut w = h.clone();
    tokio::time::timeout(IO_TIMEOUT, async {
        while stable < 2 {
            assert!(w.changed().await);
            let up = w.stats().uploaded;
            if up > 0 && up == last {
                stable += 1;
            } else {
                stable = 0;
                last = up;
            }
        }
    })
    .await
    .expect("upload never stalled");

    // Well under the 30 s write timeout; before the fix this took 27 to 30 s.
    tokio::time::timeout(Duration::from_secs(5), h.shutdown())
        .await
        .expect("a stuck write delayed the peer's close");
    drop(s);
}
