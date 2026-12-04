//! Web seeds (BEP 19) against a minimal HTTP/1.1 server with Range support on loopback.
//! No internet: every server here is a `TcpListener` of the test.

#![allow(clippy::unwrap_used)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use nt_bencode::OwnedValue;
use nt_metainfo::{Magnet, Metainfo};
use nt_session::{Session, SessionConfig, TorrentHandle, TorrentState};

#[path = "webseed/http.rs"]
mod http;

use http::{Reply, Request, Server, honest, status};

const PIECE: usize = 32 * 1024;
const NAME: &str = "swarm-test";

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

fn files_map(files: &[(&str, Vec<u8>)], multi: bool) -> Arc<HashMap<String, Vec<u8>>> {
    Arc::new(
        files
            .iter()
            .map(|(n, d)| {
                let path = if multi {
                    format!("/{NAME}/{n}")
                } else {
                    format!("/{n}")
                };
                (path, d.clone())
            })
            .collect(),
    )
}

// ---- torrents --------------------------------------------------------------------------

/// A v1 torrent over `files` (a single file when `multi` is false) with the given web seeds.
fn make_torrent(
    files: &[(&str, Vec<u8>)],
    multi: bool,
    private: bool,
    url_list: &[String],
) -> Vec<u8> {
    let all: Vec<u8> = files.iter().flat_map(|(_, d)| d.iter().copied()).collect();
    let pieces: Vec<u8> = all.chunks(PIECE).flat_map(|c| nt_hash::sha1(c).0).collect();
    let mut info = if multi {
        let list: Vec<OwnedValue> = files
            .iter()
            .map(|(name, d)| {
                OwnedValue::dict()
                    .with("length", d.len() as i64)
                    .with("path", vec![OwnedValue::from(*name)])
            })
            .collect();
        OwnedValue::dict().with("files", list).with("name", NAME)
    } else {
        OwnedValue::dict()
            .with("length", files[0].1.len() as i64)
            .with("name", files[0].0)
    };
    info = info
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    if private {
        info = info.with("private", 1i64);
    }
    let urls: Vec<OwnedValue> = url_list
        .iter()
        .map(|u| OwnedValue::from(u.as_str()))
        .collect();
    OwnedValue::dict()
        .with("info", info)
        .with("url-list", urls)
        .to_bytes()
}

fn multi_files() -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("a.bin", data(300_003, 1)),
        ("b.bin", data(17, 2)),
        ("c.bin", data(500_000, 3)),
        ("empty.bin", Vec::new()),
        ("d.bin", data(PIECE * 3 + 5, 4)),
    ]
}

fn config() -> SessionConfig {
    SessionConfig {
        listen_addr: None,
        enable_trackers: false,
        enable_dht: false,
        store_buffer_bytes: 1024 * 1024,
        // The test servers are on loopback: web seeds on the local network are opt-in.
        webseed_allow_local: true,
        webseed_request_timeout: Duration::from_secs(2),
        webseed_backoff: Duration::from_millis(100),
        webseed_backoff_max: Duration::from_millis(400),
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

fn read(root: &Path, multi: bool, name: &str) -> Vec<u8> {
    let path = if multi {
        root.join(NAME).join(name)
    } else {
        root.join(name)
    };
    std::fs::read(path).unwrap_or_default()
}

fn assert_files(root: &Path, multi: bool, files: &[(&str, Vec<u8>)]) {
    for (name, d) in files {
        let got = read(root, multi, name);
        assert!(
            got == *d,
            "{name} differs ({} vs {} bytes)",
            got.len(),
            d.len()
        );
    }
}

async fn complete(h: &mut TorrentHandle) -> nt_session::TorrentStats {
    let st = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
        .await
        .expect("download timed out");
    assert_eq!(st.state, TorrentState::Seeding, "error: {:?}", st.error);
    st
}

fn total(files: &[(&str, Vec<u8>)]) -> u64 {
    files.iter().map(|(_, d)| d.len() as u64).sum()
}

/// A seeding session with the files and its address.
async fn peer_seeder(
    files: &[(&str, Vec<u8>)],
    torrent: &[u8],
    multi: bool,
) -> (Session, tempfile::TempDir, SocketAddr) {
    let dir = tempfile::tempdir().unwrap();
    if multi {
        std::fs::create_dir_all(dir.path().join(NAME)).unwrap();
    }
    for (name, d) in files {
        let p = if multi {
            dir.path().join(NAME).join(name)
        } else {
            dir.path().join(name)
        };
        std::fs::write(p, d).unwrap();
    }
    let cfg = SessionConfig {
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        enable_webseeds: false,
        ..config()
    };
    let session = Session::new(cfg).await.unwrap();
    let addr = session.local_addr().unwrap();
    let mut h = session
        .add_torrent(Metainfo::from_bytes(torrent).unwrap(), dir.path())
        .unwrap();
    complete(&mut h).await;
    (session, dir, addr)
}

// ---- tests -----------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_file_from_a_web_seed_only() {
    let files = vec![("one.bin", data(1_000_003, 7))];
    let map = files_map(&files, false);
    let server = Server::start(Arc::new(move |_, r| honest(&map, r, false))).await;
    // The URL names the file itself (no trailing slash).
    let torrent = make_torrent(&files, false, false, &[server.url("/one.bin")]);

    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config()).await.unwrap();
    let mut h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    let st = complete(&mut h).await;
    assert_files(dir.path(), false, &files);
    assert_eq!(st.peers, 0);
    assert_eq!(st.webseed_downloaded, total(&files));
    assert!(st.downloaded >= st.webseed_downloaded);
    assert_eq!(st.hash_failures, 0);
    assert!(server.hits() > 0);
}

#[tokio::test]
async fn web_seed_respects_global_download_limit() {
    assert_web_seed_rate(false).await;
}

#[tokio::test]
async fn web_seed_respects_torrent_download_limit() {
    assert_web_seed_rate(true).await;
}

async fn assert_web_seed_rate(per_torrent: bool) {
    const RATE: u64 = 96 * 1024;
    let files = [("one.bin", data(384 * 1024, 7))];
    let map = files_map(&files, false);
    let server = Server::start(Arc::new(move |_, req| honest(&map, req, false))).await;
    let torrent = make_torrent(&files, false, false, &[server.url("/one.bin")]);
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(SessionConfig {
        download_limit: Some(if per_torrent { 0 } else { RATE }),
        // The range needs longer than this to download at RATE even on loopback.
        webseed_request_timeout: Duration::from_secs(1),
        ..config()
    })
    .await
    .unwrap();
    let mut handle = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    if per_torrent {
        handle.set_limits(None, Some(RATE));
        session.set_limits(None, None);
    }

    let stats = tokio::time::timeout(Duration::from_secs(15), complete(&mut handle))
        .await
        .expect("rate-limited web seed did not finish");
    assert_eq!(stats.webseed_downloaded, total(&files));
    assert_files(dir.path(), false, &files);
}

#[tokio::test]
async fn limited_web_seed_accepts_whole_file_200_beyond_one_grant() {
    assert_single_limited_get(true).await;
}

#[tokio::test]
async fn limited_web_seed_uses_one_get_per_delayed_range() {
    assert_single_limited_get(false).await;
}

async fn assert_single_limited_get(ignore_range: bool) {
    let files = [("one.bin", data(PIECE, 7))];
    let map = files_map(&files, false);
    let server = Server::start(Arc::new(move |_, req| {
        let reply = if ignore_range {
            Reply::Http {
                status: 200,
                headers: Vec::new(),
                body: map[&req.path].clone(),
            }
        } else {
            honest(&map, req, false)
        };
        Reply::Delay(Duration::from_millis(50), Box::new(reply))
    }))
    .await;
    let torrent = make_torrent(&files, false, false, &[server.url("/one.bin")]);
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(SessionConfig {
        download_limit: Some(10 * 1024 * 1024),
        ..config()
    })
    .await
    .unwrap();
    let mut handle = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    let stats = tokio::time::timeout(Duration::from_secs(5), complete(&mut handle))
        .await
        .expect("limited whole-file download did not finish in one request");
    assert_eq!(stats.webseed_downloaded, total(&files));
    assert_eq!(server.hits(), 1);
    assert_files(dir.path(), false, &files);
    session.shutdown().await;
}

/// Serves at most `prefix_len` bytes before stalling any unfinished response.
fn range_prefix(files: &HashMap<String, Vec<u8>>, req: &Request, prefix_len: usize) -> Reply {
    let Reply::Http {
        status,
        headers,
        body,
    } = honest(files, req, false)
    else {
        unreachable!("honest range reply is HTTP");
    };
    if body.len() <= prefix_len {
        return Reply::Http {
            status,
            headers,
            body,
        };
    }
    let mut head = format!("HTTP/1.1 {status} X\r\nContent-Length: {}\r\n", body.len());
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    let mut prefix = head.into_bytes();
    prefix.extend_from_slice(&body[..prefix_len]);
    Reply::HangAfter(prefix)
}

#[tokio::test]
async fn pausing_keeps_received_web_seed_bytes_in_download_stats() {
    let files = [("one.bin", data(PIECE, 7))];
    let map = files_map(&files, false);
    let first_chunk = nt_core::BLOCK_SIZE;
    let server = Server::start(Arc::new(move |n, req| {
        if n == 0 {
            range_prefix(&map, req, first_chunk as usize)
        } else {
            Reply::Hang
        }
    }))
    .await;
    let torrent = make_torrent(&files, false, false, &[server.url("/one.bin")]);
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(SessionConfig {
        download_limit: Some(10 * u64::from(first_chunk)),
        webseed_request_timeout: Duration::from_secs(60),
        ..config()
    })
    .await
    .unwrap();
    let handle = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();

    tokio::time::timeout(
        Duration::from_secs(5),
        wait_for(&handle, |s| s.webseed_downloaded == u64::from(first_chunk)),
    )
    .await
    .expect("stats did not record the first chunk of an unfinished range");
    session.set_limits(None, Some(0));
    tokio::time::sleep(Duration::from_millis(250)).await;
    let stats = handle.stats();
    assert_eq!(stats.downloaded, u64::from(first_chunk));
    assert_eq!(stats.webseed_downloaded, u64::from(first_chunk));
    assert_eq!(server.hits(), 1);
    assert_eq!(stats.state, TorrentState::Downloading);
    session.shutdown().await;
}

#[tokio::test]
async fn web_seed_waits_at_zero_download_limit() {
    for per_torrent in [false, true] {
        let files = [("one.bin", data(PIECE, 7))];
        let map = files_map(&files, false);
        let server = Server::start(Arc::new(move |_, req| honest(&map, req, false))).await;
        let torrent = make_torrent(&files, false, false, &[server.url("/one.bin")]);
        let dir = tempfile::tempdir().unwrap();
        let session = Session::new(SessionConfig {
            download_limit: Some(0),
            ..config()
        })
        .await
        .unwrap();
        let mut handle = session
            .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
            .unwrap();
        if per_torrent {
            handle.set_limits(None, Some(0));
            session.set_limits(None, None);
        }

        wait_for(&handle, |stats| stats.webseeds_active > 0).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(250), wait_hits(&server))
                .await
                .is_err(),
            "the paused lane issued a GET (per_torrent={per_torrent})",
        );
        assert_eq!(handle.stats().webseed_downloaded, 0);
        assert_eq!(session.memory_stats().store_reserved_bytes, 0);

        if per_torrent {
            handle.set_limits(None, None);
        } else {
            session.set_limits(None, None);
        }
        assert_eq!(
            complete(&mut handle).await.webseed_downloaded,
            total(&files)
        );
        session.shutdown().await;
    }
}

#[tokio::test]
async fn pausing_an_in_flight_web_seed_releases_store_for_another_torrent() {
    let first_files = [("first.bin", data(nt_core::BLOCK_SIZE as usize, 7))];
    let second_files = [("second.bin", data(nt_core::BLOCK_SIZE as usize, 19))];
    let first_map = files_map(&first_files, false);
    let second_map = files_map(&second_files, false);
    let release_first = Arc::new(AtomicBool::new(false));
    let first_gate = Arc::clone(&release_first);
    let first_server = Server::start(Arc::new(move |_, req| {
        Reply::Until(
            Arc::clone(&first_gate),
            Box::new(honest(&first_map, req, false)),
        )
    }))
    .await;
    let second_server =
        Server::start(Arc::new(move |_, req| honest(&second_map, req, false))).await;
    let first_torrent = make_torrent(
        &first_files,
        false,
        false,
        &[first_server.url("/first.bin")],
    );
    let second_torrent = make_torrent(
        &second_files,
        false,
        false,
        &[second_server.url("/second.bin")],
    );
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(SessionConfig {
        store_buffer_bytes: nt_core::BLOCK_SIZE as usize,
        webseed_request_timeout: Duration::from_secs(60),
        ..config()
    })
    .await
    .unwrap();
    let mut first = session
        .add_torrent(Metainfo::from_bytes(&first_torrent).unwrap(), dir.path())
        .unwrap();
    wait_hits(&first_server).await;
    assert_eq!(
        session.memory_stats().store_reserved_bytes,
        u64::from(nt_core::BLOCK_SIZE)
    );
    first.set_limits(None, Some(0));

    let mut second = session
        .add_torrent(Metainfo::from_bytes(&second_torrent).unwrap(), dir.path())
        .unwrap();
    let stats = tokio::time::timeout(Duration::from_secs(5), complete(&mut second))
        .await
        .expect("the paused torrent kept the only store reservation");
    assert_eq!(stats.webseed_downloaded, total(&second_files));
    assert_eq!(first.stats().webseed_downloaded, 0);
    assert_eq!(first_server.hits(), 1);
    assert_files(dir.path(), false, &second_files);

    release_first.store(true, Ordering::SeqCst);
    first.set_limits(None, None);
    assert_eq!(
        complete(&mut first).await.webseed_downloaded,
        total(&first_files)
    );
    assert_eq!(first_server.hits(), 2);
    assert_files(dir.path(), false, &first_files);
    session.shutdown().await;
}

#[tokio::test]
async fn tiny_positive_web_seed_limit_leaves_the_store_available_to_another_torrent() {
    let first_files = [("first.bin", data(nt_core::BLOCK_SIZE as usize, 7))];
    let second_files = [("second.bin", data(nt_core::BLOCK_SIZE as usize, 19))];
    let first_map = files_map(&first_files, false);
    let second_map = files_map(&second_files, false);
    let first_server =
        Server::start(Arc::new(move |_, req| range_prefix(&first_map, req, 1))).await;
    let second_server =
        Server::start(Arc::new(move |_, req| honest(&second_map, req, false))).await;
    let first_torrent = make_torrent(
        &first_files,
        false,
        false,
        &[first_server.url("/first.bin")],
    );
    let second_torrent = make_torrent(
        &second_files,
        false,
        false,
        &[second_server.url("/second.bin")],
    );
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(SessionConfig {
        download_limit: Some(0),
        store_buffer_bytes: nt_core::BLOCK_SIZE as usize,
        webseed_request_timeout: Duration::from_secs(60),
        ..config()
    })
    .await
    .unwrap();
    let first = session
        .add_torrent(Metainfo::from_bytes(&first_torrent).unwrap(), dir.path())
        .unwrap();
    first.set_limits(None, Some(1));
    session.set_limits(None, None);
    wait_hits(&first_server).await;

    let mut second = session
        .add_torrent(Metainfo::from_bytes(&second_torrent).unwrap(), dir.path())
        .unwrap();
    let stats = tokio::time::timeout(Duration::from_secs(5), complete(&mut second))
        .await
        .expect("the slow torrent kept the only store reservation");
    assert_eq!(stats.webseed_downloaded, total(&second_files));
    assert_files(dir.path(), false, &second_files);
    assert_eq!(first.stats().state, TorrentState::Downloading);
    assert_eq!(first_server.hits(), 1);
    session.shutdown().await;
}

/// Each file can be fetched whole, including the middle file shared by both blocks.
#[tokio::test]
async fn cross_file_blocks_complete_in_three_gets_when_the_server_ignores_range() {
    let files = [
        ("first", data(8 * 1024, 1)),
        ("middle", data(16 * 1024, 2)),
        ("last", data(8 * 1024, 3)),
    ];
    let map = files_map(&files, true);
    let server = Server::start(Arc::new(move |_, req| Reply::Http {
        status: 200,
        headers: Vec::new(),
        body: map[&req.path].clone(),
    }))
    .await;
    let torrent = make_torrent(&files, true, false, &[server.url("/")]);
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config()).await.unwrap();
    let mut handle = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    let stats = complete(&mut handle).await;
    assert_eq!(stats.webseed_downloaded, total(&files));
    assert_files(dir.path(), true, &files);
    assert_eq!(server.hits(), 3);
}

#[tokio::test]
async fn web_seed_only_completes_with_an_eight_kib_store() {
    let files = [("one.bin", data(PIECE, 7))];
    let map = files_map(&files, false);
    let server = Server::start(Arc::new(move |_, req| honest(&map, req, false))).await;
    let torrent = make_torrent(&files, false, false, &[server.url("/one.bin")]);
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(SessionConfig {
        store_buffer_bytes: 8 * 1024,
        ..config()
    })
    .await
    .unwrap();
    let mut handle = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    let stats = complete(&mut handle).await;
    assert_eq!(stats.webseed_downloaded, total(&files));
    assert_files(dir.path(), false, &files);
    let memory = session.memory_stats();
    assert_eq!(memory.store_limit_bytes, 8 * 1024);
    assert_eq!(memory.store_reserved_bytes, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_file_from_a_web_seed_only_directory_url() {
    let files = multi_files();
    let map = files_map(&files, true);
    let server = Server::start(Arc::new(move |_, r| honest(&map, r, false))).await;
    // A trailing slash: the torrent name and the file path are appended.
    let torrent = make_torrent(&files, true, false, &[server.url("/")]);

    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config()).await.unwrap();
    let mut h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    let st = complete(&mut h).await;
    assert_files(dir.path(), true, &files);
    assert_eq!(st.webseed_downloaded, total(&files));
    assert_eq!(st.hash_failures, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn private_torrent_keeps_its_web_seeds() {
    let files = vec![("one.bin", data(200_001, 9))];
    let map = files_map(&files, false);
    let server = Server::start(Arc::new(move |_, r| honest(&map, r, false))).await;
    let torrent = make_torrent(&files, false, true, &[server.url("/one.bin")]);

    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config()).await.unwrap();
    let meta = Metainfo::from_bytes(&torrent).unwrap();
    assert!(meta.private);
    let mut h = session.add_torrent(meta, dir.path()).unwrap();
    let st = complete(&mut h).await;
    assert_files(dir.path(), false, &files);
    assert_eq!(st.webseed_downloaded, total(&files));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn web_seed_and_peer_together() {
    let files = vec![
        ("a.bin", data(3_000_003, 1)),
        ("b.bin", data(17, 2)),
        ("c.bin", data(3_000_000, 3)),
    ];
    let map = files_map(&files, true);
    // The web seed answers its first two requests, then waits until the peer has delivered
    // something: both must take part, whatever the timing.
    let open = Arc::new(AtomicBool::new(false));
    let gate = Arc::clone(&open);
    let server = Server::start(Arc::new(move |n, r| {
        let reply = honest(&map, r, false);
        if n < 2 {
            reply
        } else {
            Reply::Until(Arc::clone(&gate), Box::new(reply))
        }
    }))
    .await;
    let torrent = make_torrent(&files, true, false, &[server.url("/")]);
    let (_seed, _seed_dir, seed_addr) = peer_seeder(&files, &torrent, true).await;

    let dir = tempfile::tempdir().unwrap();
    let cfg = SessionConfig {
        webseed_request_timeout: Duration::from_secs(60),
        ..config()
    };
    let session = Session::new(cfg).await.unwrap();
    let mut h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    wait_for(&h, |s| s.webseed_downloaded > 0).await;
    h.add_peers(vec![seed_addr]).await;
    wait_for(&h, |s| s.downloaded > s.webseed_downloaded).await;
    open.store(true, Ordering::SeqCst);
    let st = complete(&mut h).await;
    assert_files(dir.path(), true, &files);
    assert_eq!(st.hash_failures, 0);
    assert!(st.downloaded > st.webseed_downloaded);
}

async fn wait_for(h: &TorrentHandle, mut f: impl FnMut(&nt_session::TorrentStats) -> bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !f(&h.stats()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("timed out waiting for the torrent");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupt_web_seed_is_banned_and_a_peer_supplies_the_data() {
    let files = multi_files();
    let map = files_map(&files, true);
    let server = Server::start(Arc::new(move |_, r| honest(&map, r, true))).await;
    let torrent = make_torrent(&files, true, false, &[server.url("/")]);
    let (_seed, _seed_dir, seed_addr) = peer_seeder(&files, &torrent, true).await;

    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config()).await.unwrap();
    let mut h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    // The web seed is the only source at first: it serves a piece, which fails its hash.
    tokio::time::timeout(Duration::from_secs(30), async {
        while h.stats().hash_failures == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the corrupt data was never noticed");
    assert!(!h.stats().is_complete());
    h.add_peers(vec![seed_addr]).await;
    let st = complete(&mut h).await;
    assert_files(dir.path(), true, &files);
    assert!(st.hash_failures >= 1);
    assert_eq!(st.webseeds_active, 0);

    // Banned for the session: no further requests, not even after the backoff would be over.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let hits = server.hits();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(server.hits(), hits, "a banned web seed was asked again");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failing_responses_back_off_without_crashing() {
    let files = multi_files();
    let map = files_map(&files, true);
    // 404, 500 and a hang, then a healthy server: the seed rests after each failure and
    // recovers.
    let server = Server::start(Arc::new(move |n, r| match n {
        0 => status(404),
        1 => status(500),
        2 => Reply::Hang,
        _ => honest(&map, r, false),
    }))
    .await;
    let torrent = make_torrent(&files, true, false, &[server.url("/")]);

    let dir = tempfile::tempdir().unwrap();
    let cfg = SessionConfig {
        webseed_request_timeout: Duration::from_millis(400),
        ..config()
    };
    let session = Session::new(cfg).await.unwrap();
    let mut h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    let st = complete(&mut h).await;
    assert_files(dir.path(), true, &files);
    // Ranges that completed next to a failed one are fetched again.
    assert!(st.webseed_downloaded >= total(&files));
    assert!(server.hits() > 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_permanently_failing_web_seed_is_retried_rarely() {
    let files = multi_files();
    let server = Server::start(Arc::new(|_, _| status(404))).await;
    let torrent = make_torrent(&files, true, false, &[server.url("/")]);
    let (_seed, _seed_dir, seed_addr) = peer_seeder(&files, &torrent, true).await;

    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config()).await.unwrap();
    let mut h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    h.add_peers(vec![seed_addr]).await;
    let st = complete(&mut h).await;
    assert_files(dir.path(), true, &files);
    assert_eq!(st.webseed_downloaded, 0);
    // Backoff 100 ms doubling to 400 ms: well under one request per 100 ms.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(server.hits() <= 12, "{} requests", server.hits());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn garbage_content_length_is_rejected() {
    let files = multi_files();
    // Odd requests: a huge declared body; even: a Content-Length that is no number. Neither
    // may be read as data.
    let server = Server::start(Arc::new(|n, req| {
        let (s, e) = req.range.unwrap_or((0, 0));
        let raw = if n % 2 == 1 {
            format!(
                "HTTP/1.1 206 X\r\nContent-Range: bytes {s}-{e}/1000000\r\nContent-Length: 99999999999999\r\n\r\nxxxx"
            )
        } else {
            "HTTP/1.1 200 X\r\nContent-Length: banana\r\n\r\nxxxx".to_owned()
        };
        Reply::Raw(raw.into_bytes())
    }))
    .await;
    let torrent = make_torrent(&files, true, false, &[server.url("/")]);
    let (_seed, _seed_dir, seed_addr) = peer_seeder(&files, &torrent, true).await;

    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config()).await.unwrap();
    let mut h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    // Let the web seed be tried first: the peer must not finish the download before it.
    wait_hits(&server).await;
    h.add_peers(vec![seed_addr]).await;
    let st = complete(&mut h).await;
    assert_files(dir.path(), true, &files);
    assert_eq!(st.webseed_downloaded, 0);
    assert_eq!(st.hash_failures, 0);
    assert!(server.hits() > 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn web_seeds_can_be_turned_off() {
    let files = multi_files();
    let map = files_map(&files, true);
    let server = Server::start(Arc::new(move |_, r| honest(&map, r, false))).await;
    let torrent = make_torrent(&files, true, false, &[server.url("/")]);
    let (_seed, _seed_dir, seed_addr) = peer_seeder(&files, &torrent, true).await;

    let dir = tempfile::tempdir().unwrap();
    let cfg = SessionConfig {
        enable_webseeds: false,
        ..config()
    };
    let session = Session::new(cfg).await.unwrap();
    let mut h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    h.add_peers(vec![seed_addr]).await;
    let st = complete(&mut h).await;
    assert_files(dir.path(), true, &files);
    assert_eq!(st.webseed_downloaded, 0);
    assert_eq!(server.hits(), 0);
}

/// A magnet link has no `url-list` in its metadata: the seed comes from the link's `ws`. The
/// peer here serves the metadata but never unchokes, so the data can only come over HTTP.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn magnet_ws_parameter_supplies_a_web_seed() {
    let files = multi_files();
    let map = files_map(&files, true);
    let server = Server::start(Arc::new(move |_, r| honest(&map, r, false))).await;
    // The .torrent the peer has carries no web seed.
    let torrent = make_torrent(&files, true, false, &[]);
    let meta = Metainfo::from_bytes(&torrent).unwrap();

    let seed_dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(seed_dir.path().join(NAME)).unwrap();
    for (name, d) in &files {
        std::fs::write(seed_dir.path().join(NAME).join(name), d).unwrap();
    }
    let seeder = Session::new(SessionConfig {
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        upload_slots: 0,
        ..config()
    })
    .await
    .unwrap();
    let seed_addr = seeder.local_addr().unwrap();
    let mut sh = seeder.add_torrent(meta.clone(), seed_dir.path()).unwrap();
    complete(&mut sh).await;

    let magnet = Magnet::parse(&format!(
        "magnet:?xt=urn:btih:{}&ws={}",
        meta.info_hash.wire_id(),
        server.url("/")
    ))
    .unwrap();
    assert_eq!(magnet.web_seeds.len(), 1);
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config()).await.unwrap();
    let mut h = session.add_magnet(magnet, dir.path()).unwrap();
    h.add_peers(vec![seed_addr]).await;
    let st = complete(&mut h).await;
    assert_files(dir.path(), true, &files);
    assert_eq!(st.webseed_downloaded, total(&files));
}

/// Web seed URLs come from untrusted torrents: with the default policy (a session that is not
/// local-only) a loopback seed is never contacted, and the peer supplies everything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn loopback_web_seed_is_refused_unless_the_session_allows_local() {
    let files = multi_files();
    let map = files_map(&files, true);
    let server = Server::start(Arc::new(move |_, r| honest(&map, r, false))).await;
    let torrent = make_torrent(&files, true, false, &[server.url("/")]);
    let (_seed, _seed_dir, seed_addr) = peer_seeder(&files, &torrent, true).await;

    let dir = tempfile::tempdir().unwrap();
    let cfg = SessionConfig {
        webseed_allow_local: false,
        ..config()
    };
    let session = Session::new(cfg).await.unwrap();
    let mut h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    h.add_peers(vec![seed_addr]).await;
    let st = complete(&mut h).await;
    assert_files(dir.path(), true, &files);
    assert_eq!(st.webseed_downloaded, 0);
    assert_eq!(server.hits(), 0, "a forbidden web seed was contacted");
}

/// A session that listens on a loopback address only is local: its web seeds may be too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_only_session_allows_local_web_seeds() {
    let files = vec![("one.bin", data(300_001, 5))];
    let map = files_map(&files, false);
    let server = Server::start(Arc::new(move |_, r| honest(&map, r, false))).await;
    let torrent = make_torrent(&files, false, false, &[server.url("/one.bin")]);

    let dir = tempfile::tempdir().unwrap();
    let cfg = SessionConfig {
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        webseed_allow_local: false,
        ..config()
    };
    let session = Session::new(cfg).await.unwrap();
    let mut h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    let st = complete(&mut h).await;
    assert_files(dir.path(), false, &files);
    assert_eq!(st.webseed_downloaded, total(&files));
}

/// A server that ignores `Range` and answers 200 with the whole file sends more than the
/// requested range: it is cut off, nothing of it is used, and the peer supplies the data.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn response_larger_than_the_range_is_rejected() {
    // Without the tiny files: a 200 with the whole of a file that the request covers entirely
    // (b.bin, 17 bytes, when its range is asked on its own) is a correct answer, not an
    // oversized one, so which ranges get asked first would decide the outcome.
    let files: Vec<_> = multi_files()
        .into_iter()
        .filter(|(_, d)| d.len() > PIECE)
        .collect();
    let map = files_map(&files, true);
    let server = Server::start(Arc::new(move |_, r| {
        let whole = Request {
            path: r.path.clone(),
            range: None,
        };
        honest(&map, &whole, false)
    }))
    .await;
    let torrent = make_torrent(&files, true, false, &[server.url("/")]);
    let (_seed, _seed_dir, seed_addr) = peer_seeder(&files, &torrent, true).await;

    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config()).await.unwrap();
    let mut h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    // Let the web seed be tried first: the peer must not finish the download before it.
    wait_hits(&server).await;
    h.add_peers(vec![seed_addr]).await;
    let st = complete(&mut h).await;
    assert_files(dir.path(), true, &files);
    assert_eq!(st.webseed_downloaded, 0);
    assert_eq!(st.hash_failures, 0);
    assert!(server.hits() > 0);
}

/// A 206 whose Content-Range matches but whose body runs past it is cut off too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn body_longer_than_the_declared_range_is_rejected() {
    let files = multi_files();
    let map = files_map(&files, true);
    let server = Server::start(Arc::new(move |_, r| match honest(&map, r, false) {
        Reply::Http {
            status,
            headers,
            mut body,
        } => {
            body.extend_from_slice(&[0u8; 64]);
            Reply::Http {
                status,
                headers,
                body,
            }
        }
        other => other,
    }))
    .await;
    let torrent = make_torrent(&files, true, false, &[server.url("/")]);
    let (_seed, _seed_dir, seed_addr) = peer_seeder(&files, &torrent, true).await;

    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config()).await.unwrap();
    let mut h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    h.add_peers(vec![seed_addr]).await;
    let st = complete(&mut h).await;
    assert_files(dir.path(), true, &files);
    assert_eq!(st.webseed_downloaded, 0);
}

/// Redirects are followed (loopback is allowed here) and the path of a multi-file seed is
/// percent-encoded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn redirects_are_followed_and_paths_are_percent_encoded() {
    let files = vec![("a b#c.bin", data(200_000, 11))];
    let map: Arc<HashMap<String, Vec<u8>>> = Arc::new(
        files
            .iter()
            .map(|(n, d)| {
                (
                    format!(
                        "/moved/{NAME}/{}",
                        n.replace(' ', "%20").replace('#', "%23")
                    ),
                    d.clone(),
                )
            })
            .collect(),
    );
    let server = Server::start(Arc::new(move |_, r| {
        if let Some(rest) = r.path.strip_prefix("/seed/") {
            Reply::Http {
                status: 302,
                headers: vec![("Location".into(), format!("/moved/{rest}"))],
                body: Vec::new(),
            }
        } else {
            honest(&map, r, false)
        }
    }))
    .await;
    // A one-file multi-file torrent: the file path is appended to the directory URL.
    let torrent = make_torrent(&files, true, false, &[server.url("/seed/")]);

    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config()).await.unwrap();
    let mut h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    let st = complete(&mut h).await;
    assert_files(dir.path(), true, &files);
    assert_eq!(st.webseed_downloaded, total(&files));
}

/// A corrupt web seed next to an honest peer: pieces they share fail, the blame (parole and
/// smart ban, as for two peers) lands on the seed, and the download still ends byte-identical.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupt_web_seed_next_to_a_peer_never_corrupts_the_download() {
    let files = vec![("big.bin", data(4_000_003, 21))];
    let map = files_map(&files, false);
    let server = Server::start(Arc::new(move |_, r| honest(&map, r, true))).await;
    let torrent = make_torrent(&files, false, false, &[server.url("/big.bin")]);
    let (_seed, _seed_dir, seed_addr) = peer_seeder(&files, &torrent, false).await;

    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config()).await.unwrap();
    let mut h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    h.add_peers(vec![seed_addr]).await;
    let st = complete(&mut h).await;
    assert_files(dir.path(), false, &files);
    assert_eq!(st.webseeds_active, 0);
}

async fn wait_hits(server: &Server) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while server.hits() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the web seed was never asked");
}
