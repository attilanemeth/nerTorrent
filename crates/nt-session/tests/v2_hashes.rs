//! BEP 52 hash requests end to end on loopback: a v2 magnet fetches its piece layers from a
//! seeder, the seeder answers (and bounds) hash requests, a peer that sends wrong hashes is
//! banned while an honest one finishes the download.

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use nt_core::Id32;
use nt_metainfo::builder::{BuildOptions as MetainfoOptions, PieceSize, TorrentFormat};
use nt_metainfo::{Magnet, Metainfo};
use nt_session::{EncryptionPolicy, Session, SessionConfig, TorrentState};
use nt_storage::create::{BuildInput, BuildOptions, CancellationToken, build_torrent};
use nt_wire::v2hash::{self, HashMessage, HashRequest, Hashes};
use nt_wire::{Decoder, Handshake, Message, Reserved};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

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
        enable_pex: false,
        enable_portmap: false,
        encryption: EncryptionPolicy::Disabled,
        store_buffer_bytes: 1024 * 1024,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

fn make(root: &Path, files: &[(&str, Vec<u8>)]) -> (Vec<u8>, PathBuf) {
    let top = root.join("content");
    std::fs::create_dir_all(&top).unwrap();
    for (name, d) in files {
        std::fs::write(top.join(name), d).unwrap();
    }
    let options = BuildOptions {
        metainfo: MetainfoOptions {
            format: TorrentFormat::V2,
            piece_size: PieceSize::Bytes(PIECE as u32),
            ..MetainfoOptions::default()
        },
        ..BuildOptions::default()
    };
    let built = build_torrent(
        BuildInput::Path(top.clone()),
        options,
        &CancellationToken::default(),
        |_| {},
    )
    .unwrap();
    (built.torrent.into_bytes(), top)
}

async fn start_seeder(torrent: &[u8], content: &Path) -> (Session, SocketAddr, Metainfo) {
    let meta = Metainfo::from_bytes(torrent).unwrap();
    let session = Session::new(config(Some("127.0.0.1:0".parse().unwrap())))
        .await
        .unwrap();
    let addr = session.local_addr().unwrap();
    let mut h = session
        .add_torrent(meta.clone(), content.parent().unwrap())
        .unwrap();
    let st = tokio::time::timeout(Duration::from_secs(30), h.wait_active_seeding())
        .await
        .unwrap();
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    (session, addr, meta)
}

fn magnet(meta: &Metainfo, peers: Vec<SocketAddr>) -> Magnet {
    Magnet {
        info_hash: meta.info_hash,
        display_name: None,
        trackers: Vec::new(),
        web_seeds: Vec::new(),
        peers,
        select_only: Vec::new(),
    }
}

fn assert_same(meta: &Metainfo, save: &Path, files: &[(&str, Vec<u8>)]) {
    for (name, d) in files {
        let got = std::fs::read(save.join(&meta.name).join(name)).unwrap();
        assert!(got == *d, "{name} differs");
    }
}

fn many_files() -> Vec<(&'static str, Vec<u8>)> {
    const NAMES: [&str; 12] = [
        "f00", "f01", "f02", "f03", "f04", "f05", "f06", "f07", "f08", "f09", "f10", "f11",
    ];
    NAMES
        .iter()
        .enumerate()
        .map(|(i, n)| (*n, data(PIECE * 3 + i * 100 + 1, i as u64 + 1)))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn magnet_fetches_piece_layers_and_remembers_them() {
    let root = tempfile::tempdir().unwrap();
    let files = many_files();
    let (torrent, content) = make(root.path(), &files);
    let (_seed, addr, meta) = start_seeder(&torrent, &content).await;

    let dir = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let session = Session::new(SessionConfig {
        state_dir: Some(state.path().to_path_buf()),
        ..config(None)
    })
    .await
    .unwrap();
    let mut h = session
        .add_magnet(magnet(&meta, vec![addr]), dir.path())
        .unwrap();
    let st = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
        .await
        .expect("magnet download timed out");
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    assert_eq!(st.hash_failures, 0, "{st:?}");
    let got = h.metainfo().unwrap();
    assert!(!got.files.is_empty() && got.piece_layer(0).is_some());
    h.shutdown().await;
    assert_same(&meta, dir.path(), &files);

    // The layers are on disk: a second run needs no peer for the metadata or the layers.
    let layers = std::fs::read_dir(state.path().join("resume"))
        .unwrap()
        .filter_map(Result::ok)
        .any(|e| e.path().extension().is_some_and(|x| x == "layers"));
    assert!(layers, "no saved piece layers");
    let dir2 = tempfile::tempdir().unwrap();
    let session2 = Session::new(SessionConfig {
        state_dir: Some(state.path().to_path_buf()),
        ..config(None)
    })
    .await
    .unwrap();
    let mut h2 = session2
        .add_magnet(magnet(&meta, Vec::new()), dir2.path())
        .unwrap();
    let m = tokio::time::timeout(Duration::from_secs(20), h2.wait_metadata())
        .await
        .expect("saved metadata not used")
        .unwrap();
    assert!(m.piece_layer(0).is_some(), "saved layers not used");
}

/// Connects to the seeder as a plain peer and returns the stream.
async fn raw_peer(addr: SocketAddr, meta: &Metainfo) -> (TcpStream, BytesMut) {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let hs = Handshake {
        reserved: Reserved::NONE,
        info_hash: meta.info_hash.wire_id(),
        peer_id: nt_session::generate_peer_id(),
    };
    s.write_all(&hs.to_bytes()).await.unwrap();
    (s, BytesMut::new())
}

fn request_frame(req: HashRequest) -> BytesMut {
    let mut out = BytesMut::new();
    v2hash::encode(&HashMessage::Request(req), &mut out).unwrap();
    out
}

/// Next hash message from the peer, skipping everything else; `None` once it closed.
async fn next_hash_msg(
    s: &mut TcpStream,
    buf: &mut BytesMut,
    state: &mut (bool, Decoder),
) -> Option<HashMessage> {
    let (hs_done, dec) = state;
    loop {
        if !*hs_done && let Ok(Some(_)) = Handshake::decode(buf) {
            *hs_done = true;
        }
        if *hs_done {
            while let Ok(Some(m)) = dec.decode(buf) {
                if let Message::Unknown { id, payload } = m
                    && (21..=23).contains(&id)
                {
                    return Some(v2hash::decode(id, payload).unwrap());
                }
            }
        }
        match tokio::time::timeout(Duration::from_secs(10), s.read_buf(buf)).await {
            Ok(Ok(n)) if n > 0 => {}
            _ => return None,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seeder_answers_hash_requests_and_rejects_the_rest() {
    let root = tempfile::tempdir().unwrap();
    let files = [("one.bin", data(PIECE * 8, 7))];
    let (torrent, content) = make(root.path(), &files);
    let (_seed, addr, meta) = start_seeder(&torrent, &content).await;
    let pieces_root = meta.files[0].pieces_root.unwrap();
    let piece_layer = meta.piece_layer(0).unwrap().to_vec();
    let good = HashRequest {
        pieces_root,
        base_layer: 1,
        index: 0,
        length: 8,
        proof_layers: 2,
    };
    // The caches are built on the hasher pool right after the check: retry until served.
    let (mut s, mut buf) = raw_peer(addr, &meta).await;
    let mut state = (false, Decoder::default());
    let mut served = None;
    for _ in 0..50 {
        s.write_all(&request_frame(good)).await.unwrap();
        match next_hash_msg(&mut s, &mut buf, &mut state).await.unwrap() {
            HashMessage::Hashes(h) => {
                served = Some(h);
                break;
            }
            HashMessage::Reject(r) => assert_eq!(r, good),
            HashMessage::Request(_) => panic!("unexpected request"),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let h: Hashes = served.expect("the seeder never served the layer");
    assert_eq!(h.request, good);
    let got = v2hash::verify(&h, pieces_root, 8).unwrap();
    let want: Vec<[u8; 32]> = piece_layer.iter().map(|i| i.0).collect();
    assert_eq!(got, want);

    // Unknown root and the leaf layer (not cached) are rejected.
    for bad in [
        HashRequest {
            pieces_root: Id32([9; 32]),
            ..good
        },
        HashRequest {
            base_layer: 0,
            length: 16,
            proof_layers: 3,
            ..good
        },
    ] {
        s.write_all(&request_frame(bad)).await.unwrap();
        match next_hash_msg(&mut s, &mut buf, &mut state).await.unwrap() {
            HashMessage::Reject(r) => assert_eq!(r, bad),
            other => panic!("expected a reject, got {other:?}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_request_flood_is_bounded() {
    let root = tempfile::tempdir().unwrap();
    let files = [("one.bin", data(PIECE * 8, 8))];
    let (torrent, content) = make(root.path(), &files);
    let (_seed, addr, meta) = start_seeder(&torrent, &content).await;
    let good = HashRequest {
        pieces_root: meta.files[0].pieces_root.unwrap(),
        base_layer: 1,
        index: 0,
        length: 8,
        proof_layers: 2,
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (mut s, _) = raw_peer(addr, &meta).await;
    let mut burst = BytesMut::new();
    for _ in 0..5000 {
        burst.extend_from_slice(&request_frame(good));
    }
    let _ = s.write_all(&burst).await;
    // The seeder drops the connection; what it sent before is a handful of replies.
    let mut total = 0usize;
    let mut chunk = vec![0u8; 64 * 1024];
    let closed = loop {
        match tokio::time::timeout(Duration::from_secs(10), s.read(&mut chunk)).await {
            Ok(Ok(n)) if n > 0 => total += n,
            Ok(_) => break true,
            Err(_) => break false,
        }
    };
    assert!(closed, "flooding peer was not disconnected");
    assert!(total < 512 * 1024, "{total} bytes sent to a flooder");
}

/// A peer that answers every hash request with garbage of the right shape.
async fn evil_peer(
    meta: &Metainfo,
    requests: Arc<AtomicUsize>,
    closed: Arc<AtomicBool>,
) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let info_hash = meta.info_hash.wire_id();
    tokio::spawn(async move {
        let (mut s, _) = listener.accept().await.unwrap();
        let hs = Handshake {
            reserved: Reserved::NONE,
            info_hash,
            peer_id: nt_session::generate_peer_id(),
        };
        s.write_all(&hs.to_bytes()).await.unwrap();
        let mut buf = BytesMut::new();
        let dec = Decoder::default();
        let mut hs_done = false;
        loop {
            if !hs_done && let Ok(Some(_)) = Handshake::decode(&mut buf) {
                hs_done = true;
            }
            while hs_done && let Ok(Some(m)) = dec.decode(&mut buf) {
                if let Message::Unknown { id: 21, payload } = m
                    && let Ok(HashMessage::Request(r)) = v2hash::decode(21, payload)
                {
                    requests.fetch_add(1, Ordering::SeqCst);
                    let n = (r.length + r.uncle_count()) as usize * 32;
                    let reply = HashMessage::Hashes(Hashes {
                        request: r,
                        hashes: Bytes::from(vec![0x5a; n]),
                    });
                    let mut out = BytesMut::new();
                    v2hash::encode(&reply, &mut out).unwrap();
                    if s.write_all(&out).await.is_err() {
                        closed.store(true, Ordering::SeqCst);
                        return;
                    }
                }
            }
            match s.read_buf(&mut buf).await {
                Ok(n) if n > 0 => {}
                _ => {
                    closed.store(true, Ordering::SeqCst);
                    return;
                }
            }
        }
    });
    addr
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peer_with_wrong_hashes_is_banned_and_the_download_completes() {
    let root = tempfile::tempdir().unwrap();
    let files = many_files();
    let (torrent, content) = make(root.path(), &files);
    let (_seed, addr, meta) = start_seeder(&torrent, &content).await;
    let requests = Arc::new(AtomicUsize::new(0));
    let closed = Arc::new(AtomicBool::new(false));
    let evil = evil_peer(&meta, Arc::clone(&requests), Arc::clone(&closed)).await;

    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config(None)).await.unwrap();
    let mut h = session
        .add_magnet(magnet(&meta, vec![evil, addr]), dir.path())
        .unwrap();
    let st = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
        .await
        .expect("magnet download timed out");
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    assert_eq!(st.hash_failures, 0, "{st:?}");
    h.shutdown().await;
    assert_same(&meta, dir.path(), &files);
    assert!(
        requests.load(Ordering::SeqCst) >= 1,
        "evil peer never asked"
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(closed.load(Ordering::SeqCst), "evil peer was not dropped");
}
