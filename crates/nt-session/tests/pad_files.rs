//! BEP 47 padding: the engine hashes what storage holds (pad bytes are zeros), so a piece
//! whose v1 hash covers non-zero pad content is never verified, while an ordinary zero-pad
//! torrent downloads and matches byte for byte.

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{EncryptionPolicy, Session, SessionConfig, TorrentState};
use nt_wire::{Handshake, Reserved};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const PIECE: usize = 32 * 1024;
const A_LEN: usize = 20_000;
const PAD_LEN: usize = PIECE - A_LEN;
const B_LEN: usize = PIECE;

fn content(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}

/// Serves `wire` (the whole piece space, pad bytes included) as a seeder with both pieces.
async fn seeder(info_hash: nt_core::Id20, wire: Arc<Vec<u8>>) -> SocketAddr {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = l.accept().await else {
                return;
            };
            let wire = Arc::clone(&wire);
            tokio::spawn(async move {
                let mut hs = [0u8; Handshake::LEN];
                if s.read_exact(&mut hs).await.is_err() {
                    return;
                }
                let ours = Handshake {
                    reserved: Reserved::NONE,
                    info_hash,
                    peer_id: nt_session::generate_peer_id(),
                };
                let mut out = ours.to_bytes().to_vec();
                out.extend_from_slice(&[0, 0, 0, 2, 5, 0xC0]); // both pieces
                out.extend_from_slice(&[0, 0, 0, 1, 1]); // unchoke
                if s.write_all(&out).await.is_err() {
                    return;
                }
                loop {
                    let mut len = [0u8; 4];
                    if s.read_exact(&mut len).await.is_err() {
                        return;
                    }
                    let mut body = vec![0u8; u32::from_be_bytes(len) as usize];
                    if s.read_exact(&mut body).await.is_err() {
                        return;
                    }
                    if body.first() == Some(&6) && body.len() == 13 {
                        let index = u32::from_be_bytes(body[1..5].try_into().unwrap()) as usize;
                        let begin = u32::from_be_bytes(body[5..9].try_into().unwrap()) as usize;
                        let n = u32::from_be_bytes(body[9..13].try_into().unwrap()) as usize;
                        let at = index * PIECE + begin;
                        let mut f = Vec::new();
                        f.extend_from_slice(&(9 + n as u32).to_be_bytes());
                        f.push(7);
                        f.extend_from_slice(&body[1..9]);
                        f.extend_from_slice(&wire[at..at + n]);
                        if s.write_all(&f).await.is_err() {
                            return;
                        }
                    }
                }
            });
        }
    });
    addr
}

fn file(length: usize, path: &[&str], pad: bool) -> OwnedValue {
    let comps: Vec<OwnedValue> = path.iter().map(|p| OwnedValue::from(*p)).collect();
    let d = OwnedValue::dict()
        .with("length", length as i64)
        .with("path", comps);
    if pad { d.with("attr", "p") } else { d }
}

fn seeding(st: &nt_session::TorrentStats) -> bool {
    st.state == TorrentState::Seeding
}

/// `hashed` is the piece space the .torrent's v1 hashes were computed over; `wire` is what the
/// seeder sends. Returns the torrent's stats once `done` holds, or after `wait` at the latest.
async fn run(
    hashed: Vec<u8>,
    wire: Vec<u8>,
    wait: Duration,
    done: fn(&nt_session::TorrentStats) -> bool,
) -> (nt_session::TorrentStats, Vec<u8>, Vec<u8>) {
    let pieces: Vec<u8> = hashed
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let files: Vec<OwnedValue> = vec![
        file(A_LEN, &["a.bin"], false),
        file(PAD_LEN, &[".pad", "12768"], true),
        file(B_LEN, &["b.bin"], false),
    ];
    let info = OwnedValue::dict()
        .with("files", files)
        .with("name", "t")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    let torrent = OwnedValue::dict().with("info", info).to_bytes();
    let meta = Metainfo::from_bytes(&torrent).unwrap();
    let id = meta.info_hash.wire_id();
    let addr = seeder(id, Arc::new(wire)).await;

    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(SessionConfig {
        listen_addr: None,
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        encryption: EncryptionPolicy::Disabled,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    })
    .await
    .unwrap();
    let h = session.add_torrent(meta, dir.path()).unwrap();
    h.add_peers(vec![addr]).await;
    // Poll instead of a fixed sleep: slow machines (CI runners) need longer, fast ones stop
    // as soon as the expected state is reached.
    let deadline = tokio::time::Instant::now() + wait;
    while !done(&h.stats()) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let st = h.stats();
    h.shutdown().await;
    let a = std::fs::read(dir.path().join("t/a.bin")).unwrap_or_default();
    let b = std::fs::read(dir.path().join("t/b.bin")).unwrap_or_default();
    (st, a, b)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zero_padding_downloads_normally() {
    let a = content(A_LEN, 1);
    let b = content(B_LEN, 2);
    let mut space = a.clone();
    space.extend(std::iter::repeat_n(0u8, PAD_LEN));
    space.extend_from_slice(&b);
    let (st, got_a, got_b) = run(space.clone(), space, Duration::from_secs(20), seeding).await;
    assert_eq!(st.state, TorrentState::Seeding);
    assert_eq!(got_a, a);
    assert_eq!(got_b, b);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peer_garbage_in_the_pad_does_not_spoil_a_zero_pad_piece() {
    let a = content(A_LEN, 1);
    let b = content(B_LEN, 2);
    let mut space = a.clone();
    space.extend(std::iter::repeat_n(0u8, PAD_LEN));
    space.extend_from_slice(&b);
    let mut wire = space.clone();
    wire[A_LEN..PIECE].fill(0xAA);
    let (st, got_a, _) = run(space, wire, Duration::from_secs(20), seeding).await;
    assert_eq!(st.state, TorrentState::Seeding);
    assert_eq!(got_a, a);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_over_nonzero_pad_is_never_verified() {
    let a = content(A_LEN, 1);
    let b = content(B_LEN, 2);
    let mut space = a.clone();
    space.extend(std::iter::repeat_n(0xAAu8, PAD_LEN)); // the .torrent hashed non-zero padding
    space.extend_from_slice(&b);
    // Done once piece 0 has failed and either piece 1 verified or the sole peer is gone: as
    // the only sender of a failed piece, the seeder is banned, so depending on the order the
    // pieces finish, piece 1 may never complete. Either outcome is correct.
    let (st, _, got_b) = run(space.clone(), space, Duration::from_secs(20), |st| {
        st.hash_failures >= 1 && (st.pieces_have >= 1 || (st.peers == 0 && st.connecting == 0))
    })
    .await;
    assert_ne!(st.state, TorrentState::Seeding);
    assert!(st.hash_failures >= 1, "{st:?}");
    // Piece 0 (a + pad) can never match what storage holds; only piece 1 can verify.
    assert!(st.pieces_have <= 1, "{st:?}");
    if st.pieces_have == 1 {
        assert_eq!(got_b, b);
    }
}
