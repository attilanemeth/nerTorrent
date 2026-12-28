//! Partial-piece resume end to end on loopback. A scripted peer serves every block of a torrent
//! except the second half of one piece, so the leecher (with a store buffer too small to hold a
//! piece in memory, which forces write-through) is left with half of that piece on disk. The
//! runtime is then dropped without any shutdown (the in-process stand-in for `kill -9`) and a
//! second run with the same state dir must not fetch the saved blocks again.

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nt_bencode::OwnedValue;
use nt_core::PieceIndex;
use nt_metainfo::Metainfo;
use nt_resume::ResumeRecord;
use nt_session::{EncryptionPolicy, Session, SessionConfig, TorrentState};
use nt_wire::{Handshake, Reserved};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const PIECE: usize = 64 * 1024;
const BLOCK: usize = 16 * 1024;
const PIECES: usize = 8;
/// A short last piece, so geometry other than the full-size one is exercised too.
const TAIL: usize = 5000;
/// The piece that stays half-downloaded.
const HALF: u32 = 3;

fn payload() -> Vec<u8> {
    let mut x = 0x9E37_79B9_7F4A_7C15u64;
    (0..PIECE * PIECES + TAIL)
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
        .with("name", "partial.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    OwnedValue::dict().with("info", info).to_bytes()
}

type Served = Arc<Mutex<Vec<(u32, u32)>>>;

/// A seeder with every piece that answers each block request with `serve(piece, begin)` and
/// silently ignores it otherwise. Returns its address and the log of requests it answered.
async fn scripted_seeder(
    info_hash: nt_core::Id20,
    payload: Arc<Vec<u8>>,
    serve: fn(u32, u32) -> bool,
) -> (SocketAddr, Served) {
    let served: Served = Arc::default();
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let log = Arc::clone(&served);
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = l.accept().await else {
                return;
            };
            let payload = Arc::clone(&payload);
            let log = Arc::clone(&log);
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
                let n = payload.len().div_ceil(PIECE);
                let mut bits = vec![0xFFu8; n.div_ceil(8)];
                if !n.is_multiple_of(8) {
                    *bits.last_mut().unwrap() = 0xFFu8 << (8 - n % 8);
                }
                let mut out = ours.to_bytes().to_vec();
                out.extend_from_slice(&(1 + bits.len() as u32).to_be_bytes());
                out.push(5);
                out.extend_from_slice(&bits);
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
                    if body.first() != Some(&6) || body.len() != 13 {
                        continue;
                    }
                    let piece = u32::from_be_bytes(body[1..5].try_into().unwrap());
                    let begin = u32::from_be_bytes(body[5..9].try_into().unwrap());
                    let want = u32::from_be_bytes(body[9..13].try_into().unwrap()) as usize;
                    if !serve(piece, begin) {
                        continue;
                    }
                    let at = piece as usize * PIECE + begin as usize;
                    let Some(data) = payload.get(at..at + want) else {
                        continue;
                    };
                    log.lock().unwrap().push((piece, begin));
                    let mut f = Vec::with_capacity(13 + want);
                    f.extend_from_slice(&(9 + want as u32).to_be_bytes());
                    f.push(7);
                    f.extend_from_slice(&body[1..9]);
                    f.extend_from_slice(data);
                    if s.write_all(&f).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    (addr, served)
}

fn cfg(state: &Path) -> SessionConfig {
    SessionConfig {
        listen_addr: None,
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        encryption: EncryptionPolicy::Disabled,
        // Half of it (48 KiB) is less than a piece: every piece is written through.
        store_buffer_bytes: 96 * 1024,
        state_dir: Some(state.to_path_buf()),
        checkpoint_interval: Duration::from_millis(200),
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap()
}

/// Everything but the second half of piece `HALF`.
fn all_but_half(piece: u32, begin: u32) -> bool {
    !(piece == HALF && begin as usize >= PIECE / 2)
}

fn everything(_: u32, _: u32) -> bool {
    true
}

struct Fixture {
    payload: Arc<Vec<u8>>,
    meta: Metainfo,
    save: tempfile::TempDir,
    state: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let payload = payload();
        let meta = Metainfo::from_bytes(&torrent(&payload)).unwrap();
        Self {
            payload: Arc::new(payload),
            meta,
            save: tempfile::tempdir().unwrap(),
            state: tempfile::tempdir().unwrap(),
        }
    }

    fn file(&self) -> std::path::PathBuf {
        self.save.path().join("partial.bin")
    }

    fn partial_file(&self) -> std::path::PathBuf {
        self.save.path().join("partial.bin.part")
    }

    fn record(&self) -> Option<ResumeRecord> {
        nt_resume::load_record(&self.state.path().join("resume"), self.meta.info_hash)
            .ok()
            .flatten()
    }

    /// First run: everything but half a piece arrives, a checkpoint records the half piece,
    /// then the runtime is dropped.
    fn first_run(&self) {
        let rt = runtime();
        rt.block_on(async {
            let (addr, _) = scripted_seeder(
                self.meta.info_hash.wire_id(),
                Arc::clone(&self.payload),
                all_but_half,
            )
            .await;
            let session = Session::new(cfg(self.state.path())).await.unwrap();
            let h = session
                .add_torrent(self.meta.clone(), self.save.path())
                .unwrap();
            h.add_peers(vec![addr]).await;
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                if let Some(r) = self.record()
                    && r.data.have.count_ones() == PIECES as u32
                    && let Some(bits) = r.data.partial_pieces.get(&PieceIndex(HALF))
                {
                    assert_eq!(bits.len(), 4);
                    assert_eq!(bits.iter_ones().collect::<Vec<_>>(), vec![0, 1]);
                    assert_eq!(
                        r.data.partial_pieces.len(),
                        1,
                        "{:?}",
                        r.data.partial_pieces
                    );
                    assert!(!r.data.have.get(HALF));
                    return;
                }
                assert!(
                    Instant::now() < deadline,
                    "no record with the half piece: {:?} {:?}",
                    self.record().map(|r| (r.data.have, r.data.partial_pieces)),
                    h.stats()
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        });
        drop(rt); // no shutdown, no final record
    }
}

/// Second run with a full seeder; returns the final stats and the blocks the seeder served.
async fn second_run(fx: &Fixture) -> (nt_session::TorrentStats, Vec<(u32, u32)>) {
    let (addr, served) = scripted_seeder(
        fx.meta.info_hash.wire_id(),
        Arc::clone(&fx.payload),
        everything,
    )
    .await;
    let session = Session::new(cfg(fx.state.path())).await.unwrap();
    let mut h = session
        .add_torrent(fx.meta.clone(), fx.save.path())
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while h.stats().state == TorrentState::Checking {
        assert!(Instant::now() < deadline, "check timed out");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    h.add_peers(vec![addr]).await;
    let st = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
        .await
        .expect("download timed out");
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    let log = served.lock().unwrap().clone();
    h.shutdown().await;
    (st, log)
}

#[test]
fn killed_half_piece_is_not_fetched_again() {
    let fx = Fixture::new();
    fx.first_run();
    let rt = runtime();
    let (st, served) = rt.block_on(second_run(&fx));
    let half: Vec<u32> = served
        .iter()
        .filter(|(p, _)| *p == HALF)
        .map(|(_, b)| *b)
        .collect();
    // The two saved blocks (offsets 0 and 16 KiB) are not requested again.
    assert!(
        half.iter().all(|&b| b as usize >= PIECE / 2),
        "re-fetched saved blocks of piece {HALF}: {half:?}"
    );
    assert_eq!(half.len(), 2, "{half:?}");
    assert_eq!(st.hash_failures, 0, "{st:?}");
    // The data of the rest was resumed or re-checked, never downloaded.
    assert!(
        st.downloaded <= (PIECE / 2) as u64 + 2 * BLOCK as u64,
        "downloaded too much: {}",
        st.downloaded
    );
    assert_eq!(std::fs::read(fx.file()).unwrap(), *fx.payload);
}

#[test]
fn corrupt_saved_block_fails_the_hash_and_the_piece_is_fetched_again() {
    let fx = Fixture::new();
    fx.first_run();
    // Damage the second saved block of the half piece while nothing runs.
    let mut bytes = std::fs::read(fx.partial_file()).unwrap();
    bytes[HALF as usize * PIECE + BLOCK + 7] ^= 0xFF;
    std::fs::write(fx.partial_file(), &bytes).unwrap();

    let rt = runtime();
    let (st, served) = rt.block_on(second_run(&fx));
    let half: Vec<u32> = served
        .iter()
        .filter(|(p, _)| *p == HALF)
        .map(|(_, b)| *b)
        .collect();
    // First the two missing blocks, then (after the failed hash) the whole piece.
    assert_eq!(half.len(), 2 + 4, "{half:?}");
    assert_eq!(st.hash_failures, 1, "{st:?}");
    assert_eq!(std::fs::read(fx.file()).unwrap(), *fx.payload);
}

#[test]
fn a_saved_map_of_a_truncated_file_is_dropped() {
    let fx = Fixture::new();
    fx.first_run();
    // A file of the wrong length is not trusted: the map is ignored and the piece restarts.
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(fx.partial_file())
        .unwrap();
    f.set_len(fx.payload.len() as u64 - 1).unwrap();
    drop(f);
    let rt = runtime();
    let (st, served) = rt.block_on(second_run(&fx));
    let half = served.iter().filter(|(p, _)| *p == HALF).count();
    assert_eq!(half, 4, "{served:?}");
    assert_eq!(st.hash_failures, 0, "{st:?}");
    assert_eq!(std::fs::read(fx.file()).unwrap(), *fx.payload);
}

#[test]
fn a_recheck_with_an_idle_restored_partial_piece_is_not_stuck() {
    let fx = Fixture::new();
    fx.first_run();
    let rt = runtime();
    rt.block_on(async {
        // No peer: the restored write-through entry stays idle (no write, no hash).
        let session = Session::new(cfg(fx.state.path())).await.unwrap();
        let h = session
            .add_torrent(fx.meta.clone(), fx.save.path())
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        while h.stats().state == TorrentState::Checking {
            assert!(Instant::now() < deadline, "check timed out");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        h.recheck().await.unwrap();
        let total = h.stats().pieces_total;
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let st = h.stats();
            if st.state != TorrentState::Checking && st.pieces_rechecked == total {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the recheck never started: {st:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        h.shutdown().await;
    });
}
