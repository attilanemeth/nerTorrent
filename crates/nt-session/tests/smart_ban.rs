//! Smart ban: a peer that corrupts blocks only the first time it serves a piece (so its solo
//! retry after parole is clean and the picker never finds it guilty) is still banned once the
//! piece passes, because the block it sent differs from the verified data. The honest co-source
//! is never banned and the download completes byte-identical.

#![allow(clippy::unwrap_used)]

use std::collections::HashSet;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{EncryptionPolicy, Session, SessionConfig, TorrentState};
use nt_wire::{Handshake, Reserved};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

// 64 blocks per piece: a peer's 32-block request pipeline covers half a piece, so the two
// seeders end up sharing every piece.
const PIECE: usize = 1024 * 1024;
const PIECES: usize = 6;
const BLOCK: usize = 16 * 1024;

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl io::Write for Log {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Log {
    type Writer = Log;
    fn make_writer(&'a self) -> Log {
        self.clone()
    }
}

fn payload() -> Vec<u8> {
    let mut x = 0x9E37_79B9_7F4A_7C15u64;
    (0..PIECE * PIECES)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

/// A seeder with every piece. With `spoil`, it flips a byte in one block of each piece, only
/// the first time it serves that piece (across connections).
/// Replies are paced slightly so both seeders interleave inside the same pieces.
async fn seeder(
    info_hash: nt_core::Id20,
    data: Arc<Vec<u8>>,
    spoil: Option<Arc<Mutex<HashSet<usize>>>>,
) -> SocketAddr {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = l.accept().await else {
                return;
            };
            let data = Arc::clone(&data);
            let spoil = spoil.clone();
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
                let bits = PIECES.div_ceil(8);
                out.extend_from_slice(&(1 + bits as u32).to_be_bytes());
                out.push(5);
                out.extend(std::iter::repeat_n(0xFC, bits)); // 6 pieces; spare bits stay clear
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
                        let mut block = data[at..at + n].to_vec();
                        if (begin / BLOCK) % 8 == 3
                            && spoil
                                .as_ref()
                                .is_some_and(|s| s.lock().unwrap().insert(index))
                        {
                            block[0] ^= 0xFF;
                        }
                        tokio::time::sleep(Duration::from_micros(300)).await;
                        let mut f = Vec::new();
                        f.extend_from_slice(&(9 + n as u32).to_be_bytes());
                        f.push(7);
                        f.extend_from_slice(&body[1..9]);
                        f.extend_from_slice(&block);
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peer_that_corrupts_only_shared_pieces_is_banned_by_smart_ban() {
    let log = Log::default();
    tracing::subscriber::set_global_default(
        tracing_subscriber::fmt()
            .with_writer(log.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .finish(),
    )
    .unwrap();
    // In-memory pieces (default store buffer), then write-through pieces (a store buffer
    // too small to admit a piece: the read-back path).
    run(&log, nt_storage::DEFAULT_STORE_BUFFER_BYTES).await;
    run(&log, 1024 * 1024).await;
}

async fn run(log: &Log, store: usize) {
    let data = payload();
    let pieces: Vec<u8> = data
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", data.len() as i64)
        .with("name", "h.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    let torrent = OwnedValue::dict().with("info", info).to_bytes();
    let meta = Metainfo::from_bytes(&torrent).unwrap();
    let id = meta.info_hash.wire_id();
    let data = Arc::new(data);
    let attacker = seeder(id, Arc::clone(&data), Some(Arc::default())).await;
    let honest = seeder(id, Arc::clone(&data), None).await;

    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(SessionConfig {
        store_buffer_bytes: store,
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
    let mut h = session.add_torrent(meta, dir.path()).unwrap();
    h.add_peers(vec![attacker, honest]).await;

    let st = tokio::time::timeout(Duration::from_secs(20), h.wait_complete())
        .await
        .unwrap_or_else(|_| {
            panic!(
                "timeout {:?}; log:\n{}",
                h.stats(),
                String::from_utf8_lossy(&log.0.lock().unwrap())
            )
        });
    assert_eq!(st.state, TorrentState::Seeding);
    assert_eq!(std::fs::read(dir.path().join("h.bin")).unwrap(), *data);
    assert!(st.hash_failures > 0, "the attacker never spoiled a piece");

    let text = String::from_utf8_lossy(&log.0.lock().unwrap()).into_owned();
    let bans: Vec<&str> = text
        .lines()
        .filter(|l| l.contains("banning peer that sent corrupt data"))
        .collect();
    assert!(
        bans.iter().any(|l| l.contains(&attacker.to_string())),
        "attacker not banned:\n{text}"
    );
    assert!(
        !bans.iter().any(|l| l.contains(&honest.to_string())),
        "honest peer banned:\n{text}"
    );
    // The ban came from the comparison with the verified data, not from the picker.
    assert!(
        text.lines()
            .any(|l| l.contains("differs from the verified data")
                && l.contains(&attacker.to_string())),
        "no smart ban:\n{text}"
    );
    h.shutdown().await;
}
