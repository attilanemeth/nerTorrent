//! BEP 52 v2-only torrents end to end on loopback: check, seed, download, corruption.
//! Torrents come from the real builder (`nt_storage::create`), so the layout of the metadata
//! is what `nt create --v2` writes.

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use nt_metainfo::builder::{BuildOptions as MetainfoOptions, PieceSize, TorrentFormat};
use nt_metainfo::{Magnet, Metainfo};
use nt_session::{Session, SessionConfig, TorrentState};
use nt_storage::create::{BuildInput, BuildOptions, CancellationToken, build_torrent};

const PIECE: usize = 32 * 1024;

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

fn config(listen: Option<SocketAddr>) -> SessionConfig {
    SessionConfig {
        listen_addr: listen,
        enable_trackers: false,
        enable_dht: false,
        store_buffer_bytes: 1024 * 1024,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

/// Writes `files` under `root/<name>` (a single file when `files` has one entry named like
/// the torrent) and returns the torrent built from them.
fn make(root: &Path, files: &[(&str, Vec<u8>)], format: TorrentFormat) -> (Vec<u8>, PathBuf) {
    let top = root.join("content");
    std::fs::create_dir_all(&top).unwrap();
    for (name, d) in files {
        std::fs::write(top.join(name), d).unwrap();
    }
    let input = if let [(name, _)] = files {
        top.join(name)
    } else {
        top.clone()
    };
    let options = BuildOptions {
        metainfo: MetainfoOptions {
            format,
            piece_size: PieceSize::Bytes(PIECE as u32),
            ..MetainfoOptions::default()
        },
        ..BuildOptions::default()
    };
    let built = build_torrent(
        BuildInput::Path(input),
        options,
        &CancellationToken::default(),
        |_| {},
    )
    .unwrap();
    (built.torrent.into_bytes(), top)
}

/// Where a torrent's payload lives under a save directory.
fn payload_dir(meta: &Metainfo, save: &Path) -> PathBuf {
    if meta.is_single_file() {
        save.to_path_buf()
    } else {
        save.join(&meta.name)
    }
}

async fn start_seeder(torrent: &[u8], content: &Path) -> (Session, SocketAddr, Metainfo) {
    let meta = Metainfo::from_bytes(torrent).unwrap();
    let save = if meta.is_single_file() {
        content.to_path_buf()
    } else {
        content.parent().unwrap().to_path_buf()
    };
    let session = Session::new(config(Some("127.0.0.1:0".parse().unwrap())))
        .await
        .unwrap();
    let addr = session.local_addr().unwrap();
    let root = save;
    let mut h = session.add_torrent(meta.clone(), &root).unwrap();
    let st = tokio::time::timeout(Duration::from_secs(30), h.wait_active_seeding())
        .await
        .unwrap();
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    assert_eq!(st.pieces_have, st.pieces_total);
    (session, addr, meta)
}

fn assert_same(meta: &Metainfo, save: &Path, files: &[(&str, Vec<u8>)]) {
    let dir = payload_dir(meta, save);
    for (name, d) in files {
        let path = dir.join(name);
        let got = std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        assert!(
            got == *d,
            "{name} differs ({} vs {} bytes)",
            got.len(),
            d.len()
        );
    }
}

async fn leech(
    meta: &Metainfo,
    peer: SocketAddr,
    files: &[(&str, Vec<u8>)],
    store: usize,
) -> nt_session::TorrentStats {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(SessionConfig {
        store_buffer_bytes: store,
        ..config(None)
    })
    .await
    .unwrap();
    let mut h = session.add_torrent(meta.clone(), dir.path()).unwrap();
    h.add_peers(vec![peer]).await;
    let st = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
        .await
        .expect("download timed out");
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    assert_eq!(st.hash_failures, 0, "{st:?}");
    assert_eq!(st.verified_bytes, meta.total_length);
    h.shutdown().await;
    assert_same(meta, dir.path(), files);
    st
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_file_is_checked_seeded_and_downloaded() {
    let root = tempfile::tempdir().unwrap();
    let files = [("one.bin", data(PIECE * 7 + 1234, 1))];
    let (torrent, content) = make(root.path(), &files, TorrentFormat::V2);
    let (_seed, addr, meta) = start_seeder(&torrent, &content).await;
    assert!(meta.piece_hashes_v1().is_none());
    assert_eq!(meta.num_pieces(), 8);
    // Both with a roomy store buffer (pieces verified in memory) and a tiny one (blocks
    // written through, the piece read back and verified from disk).
    for store in [1024 * 1024, 64 * 1024] {
        leech(&meta, addr, &files, store).await;
    }
}

/// Files that are exact multiples of the piece length, then a file smaller than a piece (it
/// sorts last) and an empty one: the only short piece is the last of the torrent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_file_with_tiny_and_empty_files_is_downloaded() {
    let root = tempfile::tempdir().unwrap();
    let files = [
        ("a.bin", data(PIECE * 3, 1)),
        ("b.bin", data(PIECE * 2, 2)),
        ("c-empty.bin", Vec::new()),
        ("d.bin", data(PIECE, 3)),
        ("z-tiny.bin", data(100, 4)),
    ];
    let (torrent, content) = make(root.path(), &files, TorrentFormat::V2);
    let (_seed, addr, meta) = start_seeder(&torrent, &content).await;
    assert_eq!(meta.num_pieces(), 3 + 2 + 1 + 1);
    for store in [1024 * 1024, 64 * 1024] {
        leech(&meta, addr, &files, store).await;
    }
}

/// Short pieces between files (every file but the empty one ends mid-piece): the picker gets
/// per-piece lengths, so the torrent downloads like any other — in memory and written
/// through with read-back verification.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn short_pieces_between_files_are_downloaded() {
    let root = tempfile::tempdir().unwrap();
    let files = [
        ("a.bin", data(PIECE * 2 + 5, 1)),
        ("b.bin", data(3, 2)),
        ("c-empty.bin", Vec::new()),
        ("d.bin", data(PIECE * 4 - 1, 3)),
    ];
    let (torrent, content) = make(root.path(), &files, TorrentFormat::V2);
    let (_seed, addr, meta) = start_seeder(&torrent, &content).await;
    assert_eq!(meta.num_pieces(), 3 + 1 + 4);
    for store in [1024 * 1024, 64 * 1024] {
        leech(&meta, addr, &files, store).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupt_piece_on_disk_is_found_by_the_check() {
    let root = tempfile::tempdir().unwrap();
    let files = [
        ("a.bin", data(PIECE * 2 + 5, 1)),
        ("b.bin", data(3, 2)),
        ("d.bin", data(PIECE * 4 - 1, 3)),
    ];
    let (torrent, content) = make(root.path(), &files, TorrentFormat::V2);
    let meta = Metainfo::from_bytes(&torrent).unwrap();
    let save = content.parent().unwrap().to_path_buf();
    let top = content;
    let mut bad = files[2].1.clone();
    bad[PIECE * 2 + 7] ^= 1; // piece 2 of d.bin
    std::fs::write(top.join("d.bin"), &bad).unwrap();
    let session = Session::new(config(None)).await.unwrap();
    let mut h = session.add_torrent(meta.clone(), &save).unwrap();
    let st = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let st = h.stats();
            if st.state != TorrentState::Checking {
                return st;
            }
            h.changed().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(st.pieces_have, st.pieces_total - 1, "{st:?}");
    h.shutdown().await;
}

/// A peer that claims every piece but serves corrupted data for one of them.
async fn corrupt_seeder(file: &[u8], meta: &Metainfo, bad_piece: u32) -> SocketAddr {
    use bytes::BytesMut;
    use nt_core::{Bitfield, PieceIndex};
    use nt_wire::{Decoder, Handshake, Message, Reserved, encode, encode_piece_header};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let all = file.to_vec();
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

/// With the roomy store the bad piece is collected in memory: its stale leaf hashes must not
/// leak into the honest re-download of the same piece (verifier generations).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupt_piece_is_detected_and_refetched_from_honest_seeder() {
    let root = tempfile::tempdir().unwrap();
    let files = [("one.bin", data(PIECE * 9 + 77, 5))];
    let (torrent, content) = make(root.path(), &files, TorrentFormat::V2);
    let (_seed, good, meta) = start_seeder(&torrent, &content).await;
    let bad = corrupt_seeder(&files[0].1, &meta, 5).await;

    for store in [1024 * 1024, 64 * 1024] {
        let dir = tempfile::tempdir().unwrap();
        let session = Session::new(SessionConfig {
            store_buffer_bytes: store,
            ..config(None)
        })
        .await
        .unwrap();
        let mut h = session.add_torrent(meta.clone(), dir.path()).unwrap();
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
        assert!(
            (1..=2).contains(&st.hash_failures),
            "corrupt peer was not banned: {st:?}"
        );
        h.shutdown().await;
        assert_same(&meta, dir.path(), &files);
    }
}

/// Hybrid torrents keep the v1 path.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hybrid_torrent_still_downloads() {
    let root = tempfile::tempdir().unwrap();
    let files = [
        ("a.bin", data(PIECE * 2 + 5, 1)),
        ("b.bin", data(3, 2)),
        ("d.bin", data(PIECE * 4 - 1, 3)),
    ];
    let (torrent, content) = make(root.path(), &files, TorrentFormat::Hybrid);
    let (_seed, addr, meta) = start_seeder(&torrent, &content).await;
    assert!(meta.piece_hashes_v1().is_some());
    leech(&meta, addr, &files, 1024 * 1024).await;
}

/// A v2 magnet whose files all fit in one piece needs no piece layers: the metadata fetched
/// with BEP 9 is enough to verify everything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn magnet_of_single_piece_files_downloads() {
    let root = tempfile::tempdir().unwrap();
    let files = [
        ("a.bin", data(PIECE, 1)),
        ("b.bin", data(PIECE, 2)),
        ("z.bin", data(1, 3)),
    ];
    let (torrent, content) = make(root.path(), &files, TorrentFormat::V2);
    let (_seed, addr, meta) = start_seeder(&torrent, &content).await;
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config(None)).await.unwrap();
    let mut h = session
        .add_magnet(
            Magnet {
                info_hash: meta.info_hash,
                display_name: None,
                trackers: Vec::new(),
                web_seeds: Vec::new(),
                peers: vec![addr],
                select_only: Vec::new(),
            },
            dir.path(),
        )
        .unwrap();
    let st = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
        .await
        .expect("magnet download timed out");
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    h.shutdown().await;
    assert_same(&meta, dir.path(), &files);
}

/// A torrent file without its piece layers cannot be verified yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn missing_piece_layers_are_rejected() {
    let root = tempfile::tempdir().unwrap();
    let files = [("one.bin", data(PIECE * 3, 5))];
    let (torrent, _) = make(root.path(), &files, TorrentFormat::V2);
    let meta =
        Metainfo::from_info_bytes(Metainfo::from_bytes(&torrent).unwrap().raw_info()).unwrap();
    let session = Session::new(config(None)).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    assert!(matches!(
        session.add_torrent(meta, dir.path()),
        Err(nt_session::AddTorrentError::Unsupported(_))
    ));
}
