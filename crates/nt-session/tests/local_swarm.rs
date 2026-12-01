//! End-to-end: a seeding session and a leeching session on loopback.

#![allow(clippy::unwrap_used)]

mod common;
#[path = "common/wire.rs"]
mod wire;

use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use bytes::Bytes;
use common::{IO_TIMEOUT, wait_for_stats};
use nt_bencode::OwnedValue;
use nt_core::BLOCK_SIZE;
use nt_metainfo::Metainfo;
use nt_session::{EncryptionPolicy, Session, SessionConfig, TorrentHandle, TorrentState};
use tokio::net::TcpListener;

const PIECE: usize = 32 * 1024;

/// Deterministic pseudo-random bytes.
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

/// Builds a multi-file v1 torrent; pieces span file boundaries and the last one is short.
fn make_torrent(files: &[(&str, Vec<u8>)]) -> Vec<u8> {
    make_torrent_named(files, "swarm-test")
}

fn make_torrent_named(files: &[(&str, Vec<u8>)], name: &str) -> Vec<u8> {
    OwnedValue::dict()
        .with("info", make_info(files, name, PIECE))
        .to_bytes()
}

fn make_info(files: &[(&str, Vec<u8>)], name: &str, piece_len: usize) -> OwnedValue {
    let all: Vec<u8> = files.iter().flat_map(|(_, d)| d.iter().copied()).collect();
    let pieces: Vec<u8> = all
        .chunks(piece_len)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let list: Vec<OwnedValue> = files
        .iter()
        .map(|(name, d)| {
            OwnedValue::dict()
                .with("length", d.len() as i64)
                .with("path", vec![OwnedValue::from(*name)])
        })
        .collect();
    OwnedValue::dict()
        .with("files", list)
        .with("name", name)
        .with("piece length", piece_len as i64)
        .with("pieces", pieces)
}

fn write_files(root: &Path, files: &[(&str, Vec<u8>)]) {
    write_files_named(root, files, "swarm-test");
}

fn write_files_named(root: &Path, files: &[(&str, Vec<u8>)], name: &str) {
    let dir = root.join(name);
    std::fs::create_dir_all(&dir).unwrap();
    for (name, d) in files {
        std::fs::write(dir.join(name), d).unwrap();
    }
}

fn config(listen: Option<SocketAddr>) -> SessionConfig {
    config_with_store(listen, 1024 * 1024) // small, to exercise backpressure
}

fn config_with_store(listen: Option<SocketAddr>, store_buffer_bytes: usize) -> SessionConfig {
    SessionConfig {
        listen_addr: listen,
        enable_trackers: false,
        enable_dht: false,
        enable_lsd: false,
        store_buffer_bytes,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

fn sample_files() -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("a.bin", data(1_000_003, 1)),
        ("b.bin", data(17, 2)),
        ("c.bin", data(2_500_000, 3)),
        ("empty.bin", Vec::new()),
        ("d.bin", data(PIECE * 3 + 5, 4)),
    ]
}

async fn seeder(
    files: &[(&str, Vec<u8>)],
    torrent: &[u8],
) -> (Session, tempfile::TempDir, SocketAddr) {
    seeder_named(files, torrent, "swarm-test").await
}

async fn seeder_named(
    files: &[(&str, Vec<u8>)],
    torrent: &[u8],
    name: &str,
) -> (Session, tempfile::TempDir, SocketAddr) {
    let (session, _, dir, addr) = ready_seeder(files, torrent, name).await;
    (session, dir, addr)
}

async fn ready_seeder(
    files: &[(&str, Vec<u8>)],
    torrent: &[u8],
    name: &str,
) -> (Session, TorrentHandle, tempfile::TempDir, SocketAddr) {
    let dir = tempfile::tempdir().unwrap();
    write_files_named(dir.path(), files, name);
    let session = Session::new(config(Some("127.0.0.1:0".parse().unwrap())))
        .await
        .unwrap();
    let addr = session.local_addr().unwrap();
    let meta = Metainfo::from_bytes(torrent).unwrap();
    let mut h = session.add_torrent(meta, dir.path()).unwrap();
    let st = tokio::time::timeout(IO_TIMEOUT, h.wait_active_seeding())
        .await
        .unwrap_or_else(|_| panic!("seeder not ready: {:?}", h.stats()));
    assert_eq!(st.state, TorrentState::Seeding);
    (session, h, dir, addr)
}

fn assert_same(a: &Path, files: &[(&str, Vec<u8>)]) {
    for (name, d) in files {
        let got = std::fs::read(a.join("swarm-test").join(name)).unwrap_or_default();
        assert!(
            got == *d,
            "{name} differs ({} vs {} bytes)",
            got.len(),
            d.len()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn memory_drains_after_torrent_shutdown() {
    let files = [("payload.bin", data(PIECE, 1))];
    let meta = Metainfo::from_bytes(&make_torrent(&files)).unwrap();
    let payload = Bytes::copy_from_slice(&files[0].1);
    let root = tempfile::tempdir().unwrap();
    let leech = Session::new(SessionConfig {
        encryption: EncryptionPolicy::Disabled,
        ..config(None)
    })
    .await
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let h = leech.add_torrent(meta.clone(), root.path()).unwrap();
    assert_eq!(leech.memory_stats().peer_read_capacity_bytes, 0);
    h.add_peers(vec![addr]).await;

    tokio::time::timeout(IO_TIMEOUT, async {
        let mut seed = wire::Seeder::accept(&listener, &meta, 4).await;
        let block = seed.request().await.unwrap();
        assert_eq!(block.len, BLOCK_SIZE);
        assert!(leech.memory_stats().peer_read_capacity_bytes > 0);
        // Leave the other block unserved so the piece is retained until shutdown.
        seed.send_block(block, &payload, PIECE).await;
        loop {
            let memory = leech.memory_stats();
            if memory.piece_buffer_bytes == u64::from(BLOCK_SIZE) {
                // At least: the peer task may hold further read-ahead reservations of its
                // own at this instant, so exact equality is not guaranteed.
                assert!(memory.store_reserved_bytes >= u64::from(BLOCK_SIZE));
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        h.shutdown().await;
        leech.shutdown().await;
        // Peer tasks and queued jobs release their charges asynchronously after shutdown
        // returns, so poll (bounded by the outer timeout) instead of asserting at once.
        loop {
            let memory = leech.memory_stats();
            let drained = [
                memory.store_reserved_bytes,
                memory.piece_buffer_bytes,
                memory.spill_buffer_bytes,
                memory.hash_job_bytes,
                memory.peer_read_capacity_bytes,
                memory.peer_write_pending_bytes,
                memory.pex_queue_bytes,
                memory.upload_read_cache_bytes,
            ]
            .iter()
            .all(|&b| b == 0);
            if drained {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("memory accounting loopback test timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn download_from_local_seeder() {
    let files = sample_files();
    let torrent = make_torrent(&files);
    let (_seed, _seed_dir, seed_addr) = seeder(&files, &torrent).await;

    let leech_dir = tempfile::tempdir().unwrap();
    let leech = Session::new(config(None)).await.unwrap();
    let meta = Metainfo::from_bytes(&torrent).unwrap();
    let mut h = leech.add_torrent(meta, leech_dir.path()).unwrap();
    h.add_peers(vec![seed_addr]).await;
    let st = tokio::time::timeout(IO_TIMEOUT, h.wait_complete())
        .await
        .unwrap_or_else(|_| panic!("download timed out: {:?}", h.stats()));
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    assert_eq!(st.hash_failures, 0);
    tokio::time::timeout(IO_TIMEOUT, h.shutdown())
        .await
        .expect("leecher did not shut down");
    assert_same(leech_dir.path(), &files);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn downloads_buffered_v1_pieces_at_both_verify_write_limits() {
    for piece_len in [16 * 1024, 256 * 1024] {
        let files = [
            ("a.bin", data(piece_len - 5, 1)),
            ("b.bin", data(piece_len + 12, 2)),
        ];
        let torrent = OwnedValue::dict()
            .with("info", make_info(&files, "swarm-test", piece_len))
            .to_bytes();
        let (_seed, _seed_dir, seed_addr) = seeder(&files, &torrent).await;
        let dest = tempfile::tempdir().unwrap();
        let leech = Session::new(config_with_store(None, 2 * 1024 * 1024))
            .await
            .unwrap();
        let meta = Metainfo::from_bytes(&torrent).unwrap();
        let mut handle = leech.add_torrent(meta, dest.path()).unwrap();
        handle.add_peers(vec![seed_addr]).await;
        let st = tokio::time::timeout(IO_TIMEOUT, handle.wait_complete())
            .await
            .unwrap_or_else(|_| panic!("download timed out: {:?}", handle.stats()));
        assert!(st.is_durable_complete(), "{st:?}");
        assert_eq!(st.hash_failures, 0);
        assert_eq!(st.pieces_admitted_memory, 3);
        assert_eq!(st.pieces_spilled, 0);
        assert_eq!(st.write_jobs, 3);
        assert_eq!(st.write_bytes, (2 * piece_len + 7) as u64);
        assert_same(dest.path(), &files);
        tokio::time::timeout(IO_TIMEOUT, handle.shutdown())
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resumes_partial_data() {
    let files = sample_files();
    let torrent = make_torrent(&files);
    let (_seed, _seed_dir, seed_addr) = seeder(&files, &torrent).await;

    // Leecher already has the first file complete and a corrupted copy of the third.
    let leech_dir = tempfile::tempdir().unwrap();
    let mut partial = files.clone();
    partial[2].1[123_456] ^= 0xff;
    partial.truncate(3);
    write_files(leech_dir.path(), &partial);

    let leech = Session::new(config(None)).await.unwrap();
    let meta = Metainfo::from_bytes(&torrent).unwrap();
    let total = meta.num_pieces();
    let mut h = leech.add_torrent(meta, leech_dir.path()).unwrap();
    let mut seen_partial = false;
    while h.stats().state == TorrentState::Checking {
        h.changed().await;
    }
    let have = h.stats().pieces_have;
    if have > 0 && have < total {
        seen_partial = true;
    }
    assert!(
        seen_partial,
        "check should find some but not all pieces ({have}/{total})"
    );
    h.add_peers(vec![seed_addr]).await;
    let st = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
        .await
        .expect("download timed out");
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    // Only the missing/corrupt pieces were fetched.
    assert!(st.downloaded < st.total_bytes, "{st:?}");
    h.shutdown().await;
    assert_same(leech_dir.path(), &files);
}

/// Store buffers of a few blocks up to a few pieces: incomplete pieces must never be able to
/// starve the budget (deadlock regression).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiny_store_buffer_still_completes() {
    let files = sample_files();
    let torrent = make_torrent(&files);
    let (_seed, _seed_dir, seed_addr) = seeder(&files, &torrent).await;
    for store in [16 * 1024, 48 * 1024, 64 * 1024, 256 * 1024] {
        let leech_dir = tempfile::tempdir().unwrap();
        let leech = Session::new(config_with_store(None, store)).await.unwrap();
        let meta = Metainfo::from_bytes(&torrent).unwrap();
        let mut h = leech.add_torrent(meta, leech_dir.path()).unwrap();
        h.add_peers(vec![seed_addr]).await;
        let st = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
            .await
            .unwrap_or_else(|_| panic!("deadlock with a {store} byte store buffer"));
        assert_eq!(st.state, TorrentState::Seeding, "store {store}: {st:?}");
        assert_eq!(st.hash_failures, 0);
        h.shutdown().await;
        assert_same(leech_dir.path(), &files);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn download_io_stats_distinguish_spill_from_memory() {
    let payload = data(4 * PIECE, 6);
    let pieces: Vec<u8> = payload
        .chunks(PIECE)
        .flat_map(|piece| nt_hash::sha1(piece).0)
        .collect();
    let info = OwnedValue::dict()
        .with("name", "payload.bin")
        .with("length", payload.len() as i64)
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    let torrent = OwnedValue::dict().with("info", info).to_bytes();
    let meta = Metainfo::from_bytes(&torrent).unwrap();
    let seed_dir = tempfile::tempdir().unwrap();
    std::fs::write(seed_dir.path().join("payload.bin"), &payload).unwrap();
    let seed = Session::new(config(Some(([127, 0, 0, 1], 0).into())))
        .await
        .unwrap();
    let mut source = seed.add_torrent(meta.clone(), seed_dir.path()).unwrap();
    let seeded = tokio::time::timeout(IO_TIMEOUT, source.wait_active_seeding())
        .await
        .expect("seeder did not finish its initial check");
    assert!(seeded.is_durable_complete(), "{seeded:?}");
    let seed_addr = seed.local_addr().unwrap();

    for (store, force_spill) in [(BLOCK_SIZE as usize, true), (1024 * 1024, false)] {
        let leech_dir = tempfile::tempdir().unwrap();
        let leech = Session::new(config_with_store(None, store)).await.unwrap();
        let mut h = leech.add_torrent(meta.clone(), leech_dir.path()).unwrap();
        h.add_peers(vec![seed_addr]).await;
        let st = tokio::time::timeout(IO_TIMEOUT, h.wait_complete())
            .await
            .unwrap_or_else(|_| panic!("download timed out: {:?}", h.stats()));
        assert!(st.is_durable_complete(), "{st:?}");
        assert_eq!(st.hash_failures, 0);
        assert_eq!(st.partials_memory, 0);
        assert_eq!(st.partials_spill, 0);
        assert!(st.write_calls > 0);
        assert_eq!(st.write_call_bytes, payload.len() as u64);
        assert_eq!(st.write_bytes, payload.len() as u64);
        if force_spill {
            assert_eq!(st.pieces_admitted_memory, 0);
            assert!(st.pieces_spilled > 0);
            assert_eq!(st.spill_readback_bytes, st.pieces_spilled * PIECE as u64);
            assert!(st.write_jobs > u64::from(st.pieces_total));
        } else {
            assert_eq!(st.pieces_spilled, 0);
            assert_eq!(st.spill_readback_bytes, 0);
            assert_eq!(st.pieces_admitted_memory, u64::from(st.pieces_total));
            assert_eq!(st.write_jobs, u64::from(st.pieces_total));
        }
        assert_eq!(
            std::fs::read(leech_dir.path().join("payload.bin")).unwrap(),
            payload
        );
        h.shutdown().await;
        leech.shutdown().await;
    }
    seed.shutdown().await;
}

/// Two torrents of one session share a tiny store buffer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_torrents_share_tiny_store_buffer() {
    let files = sample_files();
    let torrent = make_torrent(&files);
    let (_seed, _seed_dir, seed_addr) = seeder(&files, &torrent).await;
    let other_files = vec![("x.bin", data(900_001, 9)), ("y.bin", data(70_000, 10))];
    let other_torrent = make_torrent_named(&other_files, "swarm-other");
    let (_seed2, _seed2_dir, seed2_addr) =
        seeder_named(&other_files, &other_torrent, "swarm-other").await;

    let leech = Session::new(config_with_store(None, 64 * 1024))
        .await
        .unwrap();
    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    let mut h1 = leech
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), d1.path())
        .unwrap();
    let mut h2 = leech
        .add_torrent(Metainfo::from_bytes(&other_torrent).unwrap(), d2.path())
        .unwrap();
    h1.add_peers(vec![seed_addr]).await;
    h2.add_peers(vec![seed2_addr]).await;
    let (a, b) = tokio::time::timeout(Duration::from_secs(90), async {
        tokio::join!(h1.wait_complete(), h2.wait_complete())
    })
    .await
    .expect("deadlock with two torrents on a tiny store buffer");
    assert_eq!(a.state, TorrentState::Seeding);
    assert_eq!(b.state, TorrentState::Seeding);
    assert_same(d1.path(), &files);
    let got = std::fs::read(d2.path().join("swarm-other").join("x.bin")).unwrap();
    assert!(got == other_files[0].1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn download_from_several_seeders() {
    let files = sample_files();
    let torrent = make_torrent(&files);
    let mut seeders = Vec::new();
    for _ in 0..3 {
        seeders.push(seeder(&files, &torrent).await);
    }
    let addrs: Vec<SocketAddr> = seeders.iter().map(|s| s.2).collect();
    let leech_dir = tempfile::tempdir().unwrap();
    let leech = Session::new(config(None)).await.unwrap();
    let mut h = leech
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), leech_dir.path())
        .unwrap();
    h.add_peers(addrs).await;
    let st = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
        .await
        .expect("download timed out");
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    assert_eq!(st.hash_failures, 0);
    h.shutdown().await;
    assert_same(leech_dir.path(), &files);
}

/// A peer that claims every piece but serves corrupted data for one of them.
async fn corrupt_seeder(files: &[(&str, Vec<u8>)], torrent: &[u8], bad_piece: u32) -> SocketAddr {
    use bytes::BytesMut;
    use nt_core::{Bitfield, PieceIndex};
    use nt_wire::{Decoder, Handshake, Message, Reserved, encode, encode_piece_header};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let all: Vec<u8> = files.iter().flat_map(|(_, d)| d.iter().copied()).collect();
    let meta = Metainfo::from_bytes(torrent).unwrap();
    let info_hash = meta.info_hash.wire_id();
    let num_pieces = meta.num_pieces();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let all = all.clone();
            tokio::spawn(async move {
                let hs = Handshake {
                    reserved: Reserved::NONE,
                    info_hash,
                    peer_id: nt_session::generate_peer_id(),
                };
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
                        if let Message::Request(b) = msg {
                            let start = b.piece.0 as usize * PIECE + b.offset as usize;
                            let mut block = all[start..start + b.len as usize].to_vec();
                            if b.piece == PieceIndex(bad_piece) {
                                block[0] ^= 0xff;
                            }
                            let mut out = BytesMut::new();
                            encode_piece_header(b.piece, b.offset, b.len, &mut out);
                            out.extend_from_slice(&block);
                            if sock.write_all(&out).await.is_err() {
                                return;
                            }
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupt_piece_is_detected_and_refetched_from_honest_seeder() {
    let files = sample_files();
    let torrent = make_torrent(&files);
    let bad = corrupt_seeder(&files, &torrent, 5).await;
    let (_seed, _seed_dir, good) = seeder(&files, &torrent).await;

    for store in [1024 * 1024, 64 * 1024] {
        let leech_dir = tempfile::tempdir().unwrap();
        let leech = Session::new(config_with_store(None, store)).await.unwrap();
        let mut h = leech
            .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), leech_dir.path())
            .unwrap();
        // Only the corrupt peer first: everything but piece 5 verifies, piece 5 keeps failing.
        h.add_peers(vec![bad]).await;
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while h.stats().hash_failures == 0 {
            assert!(std::time::Instant::now() < deadline, "no hash failure seen");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_ne!(h.stats().state, TorrentState::Seeding);
        h.add_peers(vec![good]).await;
        let st = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
            .await
            .expect("did not recover from the corrupt seeder");
        assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
        // The only source of the bad piece is banned after its first failure, so it cannot
        // keep winning the re-download (one more failure is possible: a request in flight).
        assert!(
            (1..=2).contains(&st.hash_failures),
            "corrupt peer was not banned: {st:?}"
        );
        h.shutdown().await;
        assert_same(leech_dir.path(), &files);
    }
}

// ---- magnet links (BEP 9) and peer exchange (BEP 11) ---------------------------------------

mod magnet {
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use bytes::{Bytes, BytesMut};
    use nt_core::{Id20, PieceIndex};
    use nt_metainfo::Magnet;
    use nt_session::EncryptionPolicy;
    use nt_wire::ut_metadata::{DownloadConfig, MetadataMessage, PIECE_SIZE, serve_request};
    use nt_wire::{
        Decoder, EXT_HANDSHAKE_ID, ExtendedHandshake, Handshake, Message, Reserved, UT_METADATA,
        UT_PEX, encode,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    use super::*;

    fn magnet_for(torrent: &[u8], peers: Vec<SocketAddr>) -> Magnet {
        let meta = Metainfo::from_bytes(torrent).unwrap();
        Magnet {
            info_hash: meta.info_hash,
            display_name: None,
            trackers: Vec::new(),
            web_seeds: Vec::new(),
            peers,
            select_only: Vec::new(),
        }
    }

    async fn wait_until(what: &str, secs: u64, mut cond: impl FnMut() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(secs);
        while !cond() {
            assert!(std::time::Instant::now() < deadline, "timed out: {what}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn many_files() -> Vec<(String, Vec<u8>)> {
        (0..700)
            .map(|i| {
                (
                    format!("a-fairly-long-file-name-to-fatten-the-info-dict-{i:04}.bin"),
                    data(10, i as u64 + 1),
                )
            })
            .collect()
    }

    fn as_refs(files: &[(String, Vec<u8>)]) -> Vec<(&str, Vec<u8>)> {
        files.iter().map(|(n, d)| (n.as_str(), d.clone())).collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn magnet_download_multi_file() {
        let files = sample_files();
        let torrent = make_torrent(&files);
        let (_seed, _seed_dir, seed_addr) = seeder(&files, &torrent).await;

        let dir = tempfile::tempdir().unwrap();
        let leech = Session::new(config(None)).await.unwrap();
        let mut h = leech
            .add_magnet(magnet_for(&torrent, vec![seed_addr]), dir.path())
            .unwrap();
        assert_eq!(h.stats().state, TorrentState::FetchingMetadata);
        assert!(!h.stats().is_complete());
        assert!(h.metainfo().is_none());
        let meta = tokio::time::timeout(Duration::from_secs(30), h.wait_metadata())
            .await
            .expect("metadata not fetched")
            .unwrap();
        let orig = Metainfo::from_bytes(&torrent).unwrap();
        assert_eq!(meta.raw_info(), orig.raw_info());
        assert_eq!(meta.name, "swarm-test");
        let st = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
            .await
            .expect("download timed out");
        assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
        assert_eq!(st.hash_failures, 0);
        h.shutdown().await;
        assert_same(dir.path(), &files);
    }

    /// The same magnet, added from a URI with `x.pe`, resumes from data already on disk.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn magnet_uri_with_existing_data() {
        let files = sample_files();
        let torrent = make_torrent(&files);
        let (_seed, _seed_dir, seed_addr) = seeder(&files, &torrent).await;
        let dir = tempfile::tempdir().unwrap();
        let mut partial = files.clone();
        partial.truncate(2);
        write_files(dir.path(), &partial);

        let hash = Metainfo::from_bytes(&torrent).unwrap().info_hash;
        let uri = format!("magnet:?xt=urn:btih:{hash}&dn=x&x.pe={seed_addr}");
        let magnet = Magnet::parse(&uri).unwrap();
        let leech = Session::new(config(None)).await.unwrap();
        let mut h = leech.add_magnet(magnet, dir.path()).unwrap();
        let st = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
            .await
            .expect("download timed out");
        assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
        assert!(st.downloaded < st.total_bytes, "{st:?}");
        assert_same(dir.path(), &files);
        assert!(matches!(
            leech.add_magnet(magnet_for(&torrent, vec![]), dir.path()),
            Err(nt_session::AddTorrentError::Duplicate)
        ));
    }

    /// A magnet leecher that finished serves the metadata and the data to the next one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn magnet_leecher_serves_next_magnet_leecher() {
        let files = sample_files();
        let torrent = make_torrent(&files);
        let (_seed, _seed_dir, seed_addr) = seeder(&files, &torrent).await;
        let mid_dir = tempfile::tempdir().unwrap();
        let mid = Session::new(config(Some("127.0.0.1:0".parse().unwrap())))
            .await
            .unwrap();
        let mid_addr = mid.local_addr().unwrap();
        let mut hm = mid
            .add_magnet(magnet_for(&torrent, vec![seed_addr]), mid_dir.path())
            .unwrap();
        tokio::time::timeout(Duration::from_secs(60), hm.wait_active_seeding())
            .await
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let leech = Session::new(config(None)).await.unwrap();
        let mut h = leech
            .add_magnet(magnet_for(&torrent, vec![mid_addr]), dir.path())
            .unwrap();
        let st = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
            .await
            .expect("download timed out");
        assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
        assert_same(dir.path(), &files);
    }

    // ---- raw peers ------------------------------------------------------------------------

    struct Raw {
        sock: TcpStream,
        buf: BytesMut,
        dec: Decoder,
    }

    impl Raw {
        /// Handshake as the initiator (with the extension bit); returns their handshake.
        async fn connect(addr: SocketAddr, info_hash: Id20) -> (Self, Handshake) {
            let sock = TcpStream::connect(addr).await.unwrap();
            let mut raw = Self::new(sock);
            let hs = raw.handshake(info_hash).await.unwrap();
            (raw, hs)
        }

        fn new(sock: TcpStream) -> Self {
            Self {
                sock,
                buf: BytesMut::new(),
                dec: Decoder::default(),
            }
        }

        async fn handshake(&mut self, info_hash: Id20) -> Option<Handshake> {
            let ours = Handshake {
                reserved: Reserved::NONE.with_extension_protocol(true),
                info_hash,
                peer_id: nt_session::generate_peer_id(),
            };
            self.sock.write_all(&ours.to_bytes()).await.ok()?;
            loop {
                if let Ok(Some(hs)) = Handshake::decode(&mut self.buf) {
                    return Some(hs);
                }
                if self.sock.read_buf(&mut self.buf).await.ok()? == 0 {
                    return None;
                }
            }
        }

        async fn send(&mut self, msg: &Message) {
            let mut out = BytesMut::new();
            encode(msg, &mut out);
            let _ = self.sock.write_all(&out).await;
        }

        /// The next message, `None` once the connection is closed.
        async fn recv(&mut self) -> Option<Message> {
            loop {
                if let Ok(Some(m)) = self.dec.decode(&mut self.buf) {
                    return Some(m);
                }
                if self.sock.read_buf(&mut self.buf).await.ok()? == 0 {
                    return None;
                }
            }
        }

        async fn extensions(&mut self) -> ExtendedHandshake {
            loop {
                if let Message::Extended {
                    id: EXT_HANDSHAKE_ID,
                    payload,
                } = self
                    .recv()
                    .await
                    .expect("peer closed before its extended handshake")
                {
                    return ExtendedHandshake::decode(&payload).unwrap();
                }
            }
        }
    }

    struct MetadataPeer {
        raw: Raw,
        info: Bytes,
        remote_id: u8,
    }

    impl MetadataPeer {
        const ID: u8 = 7;

        async fn accept(listener: &TcpListener, info_hash: Id20, info: Bytes) -> Self {
            let (sock, _) = listener.accept().await.unwrap();
            let mut raw = Raw::new(sock);
            let handshake = raw
                .handshake(info_hash)
                .await
                .expect("leecher did not complete its plaintext handshake");
            assert_eq!(handshake.info_hash, info_hash);
            assert!(handshake.reserved.extension_protocol());
            let extensions = raw.extensions().await;
            assert_eq!(
                extensions.metadata_size, None,
                "leecher already has metadata"
            );
            let remote_id = extensions
                .id_of(UT_METADATA)
                .expect("leecher did not advertise ut_metadata");
            raw.send(
                &ExtendedHandshake {
                    m: vec![(UT_METADATA.to_owned(), Self::ID)],
                    metadata_size: Some(info.len() as u32),
                    ..ExtendedHandshake::default()
                }
                .to_message(),
            )
            .await;
            Self {
                raw,
                info,
                remote_id,
            }
        }

        async fn request(&mut self) -> Option<u32> {
            while let Some(msg) = self.raw.recv().await {
                if let Message::Extended {
                    id: Self::ID,
                    payload,
                } = msg
                    && let MetadataMessage::Request { piece } =
                        MetadataMessage::decode(payload).unwrap()
                {
                    return Some(piece);
                }
            }
            None
        }

        async fn reply(&mut self, piece: u32) {
            self.raw
                .send(&Message::Extended {
                    id: self.remote_id,
                    payload: serve_request(&self.info, piece).encode().unwrap(),
                })
                .await;
        }

        async fn reject(&mut self, piece: u32) {
            self.raw
                .send(&Message::Extended {
                    id: self.remote_id,
                    payload: MetadataMessage::Reject { piece }.encode().unwrap(),
                })
                .await;
        }
    }

    #[derive(Clone, Copy, PartialEq)]
    enum Evil {
        /// Serves the right size but flipped bytes.
        Corrupt,
        /// Announces a 200 MiB `info` dictionary.
        AbsurdSize,
    }

    struct EvilPeer {
        addr: SocketAddr,
        /// Metadata pieces served.
        served: Arc<AtomicUsize>,
        /// A connection was closed by the other side.
        closed: Arc<AtomicBool>,
    }

    async fn evil_peer(torrent: &[u8], evil: Evil) -> EvilPeer {
        let meta = Metainfo::from_bytes(torrent).unwrap();
        let info_hash = meta.info_hash.wire_id();
        let mut bad = meta.raw_info().to_vec();
        let mid = bad.len() / 2;
        bad[mid] ^= 0xff;
        let bad = Bytes::from(bad);
        let size = if evil == Evil::AbsurdSize {
            200 * 1024 * 1024
        } else {
            bad.len() as u32
        };
        let served = Arc::new(AtomicUsize::new(0));
        let closed = Arc::new(AtomicBool::new(false));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (s2, c2) = (Arc::clone(&served), Arc::clone(&closed));
        tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    return;
                };
                let (bad, served, closed) = (bad.clone(), Arc::clone(&s2), Arc::clone(&c2));
                tokio::spawn(async move {
                    let mut raw = Raw::new(sock);
                    if raw.handshake(info_hash).await.is_none() {
                        return;
                    }
                    let hs = ExtendedHandshake {
                        m: vec![(UT_METADATA.to_owned(), 7)],
                        metadata_size: Some(size),
                        ..ExtendedHandshake::default()
                    };
                    raw.send(&hs.to_message()).await;
                    let mut their_id = None;
                    while let Some(msg) = raw.recv().await {
                        let Message::Extended { id, payload } = msg else {
                            continue;
                        };
                        if id == EXT_HANDSHAKE_ID {
                            their_id = ExtendedHandshake::decode(&payload)
                                .ok()
                                .and_then(|h| h.id_of(UT_METADATA));
                        } else if id == 7
                            && let Some(their_id) = their_id
                            && let Ok(MetadataMessage::Request { piece }) =
                                MetadataMessage::decode(payload)
                            && evil == Evil::Corrupt
                        {
                            let reply = serve_request(&bad, piece);
                            raw.send(&Message::Extended {
                                id: their_id,
                                payload: reply.encode().unwrap(),
                            })
                            .await;
                            served.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                    closed.store(true, Ordering::SeqCst);
                });
            }
        });
        EvilPeer {
            addr,
            served,
            closed,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn corrupt_metadata_is_rejected_and_fetched_from_honest_peer() {
        let files_owned = many_files();
        let files = as_refs(&files_owned);
        let torrent = make_torrent(&files);
        let meta = Metainfo::from_bytes(&torrent).unwrap();
        assert!(
            meta.raw_info().len() > 3 * 16 * 1024,
            "want 4 metadata pieces"
        );
        let pieces = meta.raw_info().len().div_ceil(16 * 1024);
        let evil = evil_peer(&torrent, Evil::Corrupt).await;
        let (_seed, _seed_dir, good) = seeder(&files, &torrent).await;

        let dir = tempfile::tempdir().unwrap();
        let leech = Session::new(config(None)).await.unwrap();
        // Only the liar first: everything it serves fails the hash check.
        let mut h = leech
            .add_magnet(magnet_for(&torrent, vec![evil.addr]), dir.path())
            .unwrap();
        wait_until(
            "liar served its pieces and was disconnected",
            IO_TIMEOUT.as_secs(),
            || evil.closed.load(Ordering::SeqCst) && evil.served.load(Ordering::SeqCst) >= pieces,
        )
        .await;
        assert!(h.metainfo().is_none(), "accepted metadata with a bad hash");
        assert_eq!(h.stats().state, TorrentState::FetchingMetadata);
        h.add_peers(vec![good]).await;
        let st = tokio::time::timeout(IO_TIMEOUT, h.wait_complete())
            .await
            .expect("did not recover from the lying peer");
        assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
        // The liar was the only contributor: it is banned, never asked again.
        let served = evil.served.load(Ordering::SeqCst);
        assert_eq!(served, pieces, "banned peer was asked again");
        assert_same(dir.path(), &files);
    }

    #[tokio::test]
    async fn rejected_metadata_requests_allow_another_advertised_size() {
        let torrent = make_torrent(&[("a.bin", vec![1])]);
        let meta = Metainfo::from_bytes(&torrent).unwrap();
        let ih = meta.info_hash.wire_id();
        let good_info = Bytes::copy_from_slice(meta.raw_info());
        // Exercise both the no-progress deadline and three rejects in one request window.
        for (pieces, request_timeout, test_timeout) in [
            (1, Duration::from_secs(1), Duration::from_secs(5)),
            (3, Duration::from_secs(20), Duration::from_secs(5)),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let leech = Session::new(SessionConfig {
                encryption: EncryptionPolicy::Disabled,
                enable_portmap: false,
                metadata_request_timeout: request_timeout,
                ..config(None)
            })
            .await
            .unwrap();
            let bad = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let good = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut h = leech
                .add_magnet(
                    magnet_for(&torrent, vec![bad.local_addr().unwrap()]),
                    dir.path(),
                )
                .unwrap();
            tokio::time::timeout(test_timeout, async {
                let wrong_info = Bytes::from(vec![0; ((pieces - 1) * PIECE_SIZE + 1) as usize]);
                let mut rejecting = MetadataPeer::accept(&bad, ih, wrong_info).await;
                let first = rejecting.request().await.unwrap();
                h.add_peers(vec![good.local_addr().unwrap()]).await;
                let mut honest = MetadataPeer::accept(&good, ih, good_info.clone()).await;
                rejecting.reject(first).await;
                for _ in 1..pieces {
                    let piece = rejecting.request().await.unwrap();
                    rejecting.reject(piece).await;
                }
                let piece = honest.request().await.unwrap();
                honest.reply(piece).await;
                let adopted = h.wait_metadata().await.unwrap();
                assert_eq!(adopted.raw_info(), good_info.as_ref());
            })
            .await
            .expect("the rejected candidate kept the honest peer from supplying metadata");
            h.shutdown().await;
        }
    }

    /// Pieces of one dictionary come from a liar and an honest peer: the failed hash cannot
    /// be pinned on one of them, the next attempts take one peer at a time.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn mixed_contributors_fall_back_to_one_peer_at_a_time() {
        let files_owned = many_files();
        let files = as_refs(&files_owned);
        // Make the dictionary one block larger than a peer's request window without
        // increasing the number of files the seeder and leecher create on disk.
        let metadata_piece_size = PIECE_SIZE as usize;
        let info =
            make_info(&files, "swarm-test", PIECE).with("source", vec![b'x'; metadata_piece_size]);
        let torrent = OwnedValue::dict().with("info", info).to_bytes();
        let meta = Metainfo::from_bytes(&torrent).unwrap();
        let ih = meta.info_hash.wire_id();
        let good_info = Bytes::copy_from_slice(meta.raw_info());
        let mut bad_info = good_info.to_vec();
        for piece in bad_info.chunks_mut(metadata_piece_size) {
            piece[0] ^= 0xff;
        }
        let bad_info = Bytes::from(bad_info);
        let window = DownloadConfig::default().max_outstanding_per_peer as u32;
        let pieces = good_info.len().div_ceil(metadata_piece_size) as u32;
        assert_eq!(
            pieces,
            window + 1,
            "the first peer cannot claim every request"
        );
        let (_seed, _seed_dir, seed_addr) = seeder(&files, &torrent).await;
        for _ in 0..3 {
            let dir = tempfile::tempdir().unwrap();
            let leech = Session::new(SessionConfig {
                // Each scripted peer accepts one plaintext connection.
                encryption: EncryptionPolicy::Disabled,
                metadata_request_timeout: 2 * IO_TIMEOUT,
                ..config(None)
            })
            .await
            .unwrap();
            let bad = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let good = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut h = leech
                .add_magnet(
                    magnet_for(&torrent, vec![bad.local_addr().unwrap()]),
                    dir.path(),
                )
                .unwrap();
            tokio::time::timeout(IO_TIMEOUT, async {
                // Hold the liar's first batch until the honest peer claims the last piece.
                let mut liar = MetadataPeer::accept(&bad, ih, bad_info.clone()).await;
                let mut first_batch = HashSet::new();
                for _ in 0..window {
                    let piece = liar.request().await.expect("liar closed before contributing");
                    assert!(piece < pieces && first_batch.insert(piece));
                }
                h.add_peers(vec![good.local_addr().unwrap()]).await;
                let mut honest = MetadataPeer::accept(&good, ih, good_info.clone()).await;
                let honest_piece = honest.request().await.expect("honest peer did not contribute");
                assert!(honest_piece < pieces && !first_batch.contains(&honest_piece));
                honest.reply(honest_piece).await;
                for piece in first_batch {
                    liar.reply(piece).await;
                }

                // The earlier peer gets the entire next attempt, including the piece that
                // the healthy peer could claim if the requests were still distributed.
                let mut retry = HashSet::new();
                for _ in 0..pieces {
                    let piece = tokio::select! {
                        biased;
                        request = honest.request() => panic!("non-solo retry: {request:?}"),
                        request = liar.request() => request.expect("liar closed before the solo retry"),
                    };
                    assert!(piece < pieces && retry.insert(piece));
                    liar.reply(piece).await;
                }
                assert_eq!(liar.request().await, None, "the solo liar was not banned");
                retry.clear();
                for _ in 0..pieces {
                    let piece = honest.request().await.expect("honest peer closed before its retry");
                    assert!(piece < pieces && retry.insert(piece));
                    honest.reply(piece).await;
                }
                let adopted = h.wait_metadata().await.expect("leecher stopped before adopting metadata");
                assert_eq!(adopted.raw_info(), good_info.as_ref());
            })
            .await
            .expect("mixed metadata did not recover via solo attempts");

            h.add_peers(vec![seed_addr]).await;
            let st = tokio::time::timeout(IO_TIMEOUT, h.wait_complete())
                .await
                .unwrap_or_else(|_| {
                    panic!(
                        "download after metadata recovery timed out: {:?}",
                        h.stats()
                    )
                });
            assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
            assert_same(dir.path(), &files);
            tokio::time::timeout(IO_TIMEOUT, h.shutdown())
                .await
                .expect("leecher did not shut down");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn absurd_metadata_size_drops_the_peer() {
        let files = sample_files();
        let torrent = make_torrent(&files);
        let evil = evil_peer(&torrent, Evil::AbsurdSize).await;
        let dir = tempfile::tempdir().unwrap();
        let leech = Session::new(config(None)).await.unwrap();
        let h = leech
            .add_magnet(magnet_for(&torrent, vec![evil.addr]), dir.path())
            .unwrap();
        wait_until("peer dropped", 20, || evil.closed.load(Ordering::SeqCst)).await;
        assert_eq!(evil.served.load(Ordering::SeqCst), 0);
        assert!(h.metainfo().is_none());
    }

    /// A session that only has a magnet link answers metadata requests with a reject.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn rejects_metadata_requests_without_metadata() {
        let files = sample_files();
        let torrent = make_torrent(&files);
        let dir = tempfile::tempdir().unwrap();
        let s = Session::new(config(Some("127.0.0.1:0".parse().unwrap())))
            .await
            .unwrap();
        let addr = s.local_addr().unwrap();
        let _h = s
            .add_magnet(magnet_for(&torrent, vec![]), dir.path())
            .unwrap();
        let ih = Metainfo::from_bytes(&torrent).unwrap().info_hash.wire_id();
        let (mut raw, hs) = Raw::connect(addr, ih).await;
        assert!(hs.reserved.extension_protocol());
        let ours = ExtendedHandshake {
            m: vec![(UT_METADATA.to_owned(), 3)],
            ..ExtendedHandshake::default()
        };
        raw.send(&ours.to_message()).await;
        let reply = tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(msg) = raw.recv().await {
                let Message::Extended { id, payload } = msg else {
                    continue;
                };
                if id == EXT_HANDSHAKE_ID {
                    let hs = ExtendedHandshake::decode(&payload).unwrap();
                    assert_eq!(hs.metadata_size, None, "no metadata, no size");
                    let id = hs.id_of(UT_METADATA).unwrap();
                    let req = MetadataMessage::Request { piece: 0 };
                    raw.send(&Message::Extended {
                        id,
                        payload: req.encode().unwrap(),
                    })
                    .await;
                } else if id == 3 {
                    return Some(MetadataMessage::decode(payload).unwrap());
                }
            }
            None
        })
        .await
        .expect("no reply");
        assert_eq!(reply, Some(MetadataMessage::Reject { piece: 0 }));
    }

    /// A seeder with the metadata serves it and announces its size.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn serves_metadata_to_a_raw_peer() {
        let files = sample_files();
        let torrent = make_torrent(&files);
        let (_seed, _dir, addr) = seeder(&files, &torrent).await;
        let meta = Metainfo::from_bytes(&torrent).unwrap();
        let (mut raw, _) = Raw::connect(addr, meta.info_hash.wire_id()).await;
        let ours = ExtendedHandshake {
            m: vec![(UT_METADATA.to_owned(), 3)],
            ..ExtendedHandshake::default()
        };
        raw.send(&ours.to_message()).await;
        let got = tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(msg) = raw.recv().await {
                let Message::Extended { id, payload } = msg else {
                    continue;
                };
                if id == EXT_HANDSHAKE_ID {
                    let hs = ExtendedHandshake::decode(&payload).unwrap();
                    assert_eq!(hs.metadata_size, Some(meta.raw_info().len() as u32));
                    assert!(hs.id_of(UT_PEX).is_some());
                    let req = MetadataMessage::Request { piece: 0 };
                    raw.send(&Message::Extended {
                        id: hs.id_of(UT_METADATA).unwrap(),
                        payload: req.encode().unwrap(),
                    })
                    .await;
                } else if id == 3 {
                    return Some(MetadataMessage::decode(payload).unwrap());
                }
            }
            None
        })
        .await
        .expect("no reply");
        let Some(MetadataMessage::Data { bytes, .. }) = got else {
            panic!("expected data, got {got:?}");
        };
        assert_eq!(&bytes[..], meta.raw_info());
    }

    /// Private torrents do not advertise `ut_pex`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn private_torrent_does_not_offer_pex() {
        let files = sample_files();
        let all: Vec<u8> = files.iter().flat_map(|(_, d)| d.iter().copied()).collect();
        let pieces: Vec<u8> = all.chunks(PIECE).flat_map(|c| nt_hash::sha1(c).0).collect();
        let list: Vec<OwnedValue> = files
            .iter()
            .map(|(name, d)| {
                OwnedValue::dict()
                    .with("length", d.len() as i64)
                    .with("path", vec![OwnedValue::from(*name)])
            })
            .collect();
        let info = OwnedValue::dict()
            .with("files", list)
            .with("name", "swarm-test")
            .with("piece length", PIECE as i64)
            .with("pieces", pieces)
            .with("private", 1i64);
        let torrent = OwnedValue::dict().with("info", info).to_bytes();
        let (_seed, _dir, addr) = seeder(&files, &torrent).await;
        let ih = Metainfo::from_bytes(&torrent).unwrap().info_hash.wire_id();
        let (mut raw, _) = Raw::connect(addr, ih).await;
        let hs = tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(msg) = raw.recv().await {
                if let Message::Extended { id, payload } = msg
                    && id == EXT_HANDSHAKE_ID
                {
                    return ExtendedHandshake::decode(&payload).ok();
                }
            }
            None
        })
        .await
        .unwrap()
        .expect("no extended handshake");
        assert!(hs.id_of(UT_METADATA).is_some());
        assert!(hs.id_of(UT_PEX).is_none(), "private torrent offers PEX");
    }

    // ---- PEX ------------------------------------------------------------------------------

    async fn pex_relay(
        files: &[(&str, Vec<u8>)],
        torrent: &[u8],
        seed_addr: SocketAddr,
        without_allowed_fast: bool,
    ) -> (Session, TorrentHandle, tempfile::TempDir, SocketAddr, Raw) {
        let dir = tempfile::tempdir().unwrap();
        let meta = Metainfo::from_bytes(torrent).unwrap();
        let ih = meta.info_hash.wire_id();
        let missing = if without_allowed_fast {
            // The magnet case expects zero payload bytes from B. It can still serve
            // metadata and must remain choked even though it holds other wanted pieces.
            nt_wire::fast::allowed_fast_set(seed_addr.ip(), ih, meta.num_pieces(), 10)
        } else {
            vec![PieceIndex(0)]
        };
        let mut partial = files.to_vec();
        for piece in &missing {
            let mut offset = piece.0 as usize * PIECE;
            for (_, data) in &mut partial {
                if offset < data.len() {
                    data[offset] ^= 0xff;
                    break;
                }
                offset -= data.len();
            }
        }
        write_files(dir.path(), &partial);

        let session = Session::new(SessionConfig {
            upload_slots: 0,
            peer_timeout: 3 * IO_TIMEOUT,
            ..config(Some("127.0.0.1:0".parse().unwrap()))
        })
        .await
        .unwrap();
        let addr = session.local_addr().unwrap();
        let h = session.add_torrent(meta, dir.path()).unwrap();
        let st = wait_for_stats(&h, IO_TIMEOUT, "relay ready", |s| {
            s.state == TorrentState::Downloading
        })
        .await;
        assert_eq!(st.pieces_have, st.pieces_total - missing.len() as u32);

        // Represent C's link to B with a peer that advertises C's real listen port and
        // keeps the connection open without transferring pieces. Two seeds can otherwise
        // close their redundant link while the leecher's initial disk work is still running.
        let link = tokio::time::timeout(IO_TIMEOUT, async {
            let (mut link, _) = Raw::connect(addr, ih).await;
            let our_metadata_id = 7;
            let relay_metadata_id = link.extensions().await.id_of(UT_METADATA).unwrap();
            link.send(
                &ExtendedHandshake {
                    m: vec![(UT_METADATA.to_owned(), our_metadata_id)],
                    listen_port: Some(seed_addr.port()),
                    ..ExtendedHandshake::default()
                }
                .to_message(),
            )
            .await;
            link.send(&Message::Extended {
                id: relay_metadata_id,
                payload: MetadataMessage::Request { piece: 0 }.encode().unwrap(),
            })
            .await;
            // The reply proves the peer task processed the handshake. A round trip through
            // the actor then ensures the advertised port is registered for PEX.
            loop {
                if let Message::Extended { id, payload } = link
                    .recv()
                    .await
                    .expect("relay closed before acknowledging its link")
                    && id == our_metadata_id
                {
                    assert!(matches!(
                        MetadataMessage::decode(payload),
                        Ok(MetadataMessage::Data { piece: 0, .. })
                    ));
                    break;
                }
            }
            assert_eq!(
                h.detail(nt_session::DetailInclude {
                    peers: true,
                    ..Default::default()
                })
                .await
                .unwrap()
                .peers_total,
                1
            );
            link
        })
        .await
        .expect("C's link to B was not established");
        (session, h, dir, addr, link)
    }

    /// L only knows B. B never unchokes anybody but is connected to C, which has the data:
    /// L can complete only after it learned C from B's PEX message.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn leecher_learns_third_peer_through_pex() {
        let files = sample_files();
        let torrent = make_torrent(&files);
        let (_c, hc, _cdir, c_addr) = ready_seeder(&files, &torrent, "swarm-test").await;
        let (_b, hb, _bdir, b_addr, _link) = pex_relay(&files, &torrent, c_addr, false).await;

        let dir = tempfile::tempdir().unwrap();
        let leech = Session::new(config(None)).await.unwrap();
        let mut h = leech
            .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
            .unwrap();
        h.add_peers(vec![b_addr]).await;
        let st = tokio::time::timeout(IO_TIMEOUT, h.wait_complete())
            .await
            .expect("leecher never got data: PEX did not deliver C");
        assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
        // B never unchokes, so the only data it may give is its BEP 6 Allowed Fast set (k = 10).
        assert!(
            hb.stats().uploaded <= 10 * PIECE as u64,
            "B uploaded more than its Allowed Fast set: {}",
            hb.stats().uploaded
        );
        wait_for_stats(&hc, IO_TIMEOUT, "C uploaded data", |s| s.uploaded > 0).await;
        assert_same(dir.path(), &files);
    }

    /// The same through a magnet link: metadata comes from B (which serves it although it
    /// does not unchoke), data from C.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn magnet_leecher_learns_third_peer_through_pex() {
        let files = sample_files();
        let torrent = make_torrent(&files);
        let (_c, _cdir, c_addr) = seeder(&files, &torrent).await;
        let (_b, hb, _bdir, b_addr, _link) = pex_relay(&files, &torrent, c_addr, true).await;

        let dir = tempfile::tempdir().unwrap();
        let leech = Session::new(config(None)).await.unwrap();
        let mut h = leech
            .add_magnet(magnet_for(&torrent, vec![b_addr]), dir.path())
            .unwrap();
        let st = tokio::time::timeout(IO_TIMEOUT, h.wait_complete())
            .await
            .expect("magnet leecher never got data");
        assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
        assert_eq!(hb.stats().uploaded, 0);
        assert_same(dir.path(), &files);
    }
}
