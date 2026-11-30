//! A removed torrent keeps its output reservation until its last disk job is done (several
//! disk threads, writes still queued when the torrent is stopped), so a torrent added over
//! the same path never sees a stale write of the old one.

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{AddTorrentError, EncryptionPolicy, Session, SessionConfig};
use nt_wire::{Handshake, Reserved};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const PIECE: usize = 256 * 1024;
const PIECES: usize = 256;

fn payload(seed: u64) -> Vec<u8> {
    let mut x = seed | 1;
    (0..PIECE * PIECES)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

fn torrent(payload: &[u8]) -> Metainfo {
    let pieces: Vec<u8> = payload
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", payload.len() as i64)
        .with("name", "drain.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    Metainfo::from_bytes(&OwnedValue::dict().with("info", info).to_bytes()).unwrap()
}

/// A seeder with every piece that serves each request at once.
async fn seeder(info_hash: nt_core::Id20, payload: Arc<Vec<u8>>) -> SocketAddr {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = l.accept().await else {
                return;
            };
            let payload = Arc::clone(&payload);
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
                let bits = vec![0xFFu8; PIECES / 8];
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
                    let piece = u32::from_be_bytes(body[1..5].try_into().unwrap()) as usize;
                    let begin = u32::from_be_bytes(body[5..9].try_into().unwrap()) as usize;
                    let want = u32::from_be_bytes(body[9..13].try_into().unwrap()) as usize;
                    let at = piece * PIECE + begin;
                    let Some(data) = payload.get(at..at + want) else {
                        continue;
                    };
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
    addr
}

fn cfg() -> SessionConfig {
    SessionConfig {
        listen_addr: None,
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        encryption: EncryptionPolicy::Disabled,
        disk_threads: 4,
        // Plenty of room: block writes pile up in the disk queue.
        store_buffer_bytes: 32 * 1024 * 1024,
        sync_threshold_bytes: 1024 * 1024,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn output_paths_stay_reserved_until_the_old_torrents_disk_jobs_are_done() {
    let old_payload = Arc::new(payload(11));
    let old = torrent(&old_payload);
    // Same name and length (so the file is a valid home for it), different content.
    let new = torrent(&payload(22));
    assert_ne!(old.info_hash, new.info_hash);
    let save = tempfile::tempdir().unwrap();
    let file = save.path().join("drain.bin");
    let addr = seeder(old.info_hash.wire_id(), old_payload).await;
    let session = Arc::new(Session::new(cfg()).await.unwrap());

    let first = session.add_torrent(old, save.path()).unwrap();
    first.add_peers(vec![addr]).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    while first.stats().downloaded < 2 * 1024 * 1024 {
        assert!(Instant::now() < deadline, "no download progress");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Stop it with writes in flight and race an add of the new torrent against the stop.
    let stopping = {
        let first = first.clone();
        tokio::spawn(async move { first.shutdown().await })
    };
    let mut conflicts = 0u32;
    let second = loop {
        match session.add_torrent(new.clone(), save.path()) {
            Ok(h) => break h,
            Err(AddTorrentError::PathConflict { .. }) => {
                conflicts += 1;
                assert!(
                    Instant::now() < deadline,
                    "the reservation was never released"
                );
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            Err(e) => panic!("unexpected: {e:?}"),
        }
    };
    // The add only succeeds once the old torrent is fully stopped.
    tokio::time::timeout(Duration::from_secs(30), stopping)
        .await
        .expect("shutdown hung")
        .unwrap();
    eprintln!("add refused {conflicts} times while the old torrent drained");

    // Nothing of the old torrent may land in the file after the new one owns it.
    let before = std::fs::read(&file).unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let after = std::fs::read(&file).unwrap();
    assert!(
        before == after,
        "a stale write modified the new torrent's file"
    );
    second.shutdown().await;
}
