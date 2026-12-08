//! `TorrentHandle::detail` on loopback: the peer table of a seeder and a leecher (direction,
//! transport, source, rates, progress), the tracker table against a fake HTTP tracker, the
//! file table with priorities after a skip, and the include filters.

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nt_bencode::OwnedValue as V;
use nt_core::Id20;
use nt_metainfo::Metainfo;
use nt_session::{
    DetailInclude, FilePriority, PeerSource, PeerTransport, Session, SessionConfig, TorrentHandle,
    TorrentState, TrackerState, UtpPolicy,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const PIECE: usize = 32 * 1024;
const NAME: &str = "detail-test";
const ALL: DetailInclude = DetailInclude {
    peers: true,
    trackers: true,
    files: true,
    pieces: false,
};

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

/// Three files: 400_000, 500_000 and 148_576 bytes (1 MiB in all, 32 pieces).
fn files() -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("a.bin", data(400_000, 1)),
        ("b.bin", data(500_000, 2)),
        ("c.bin", data(1024 * 1024 - 900_000, 3)),
    ]
}

fn make_torrent(files: &[(&str, Vec<u8>)], announce: &[Vec<String>]) -> Vec<u8> {
    let all: Vec<u8> = files.iter().flat_map(|(_, d)| d.iter().copied()).collect();
    let pieces: Vec<u8> = all.chunks(PIECE).flat_map(|c| nt_hash::sha1(c).0).collect();
    let list: Vec<V> = files
        .iter()
        .map(|(name, d)| {
            V::dict()
                .with("length", d.len() as i64)
                .with("path", vec![V::from(*name)])
        })
        .collect();
    let info = V::dict()
        .with("files", list)
        .with("name", NAME)
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    let tiers = V::List(
        announce
            .iter()
            .map(|t| V::List(t.iter().map(|u| V::from(u.as_str())).collect()))
            .collect(),
    );
    V::dict()
        .with("info", info)
        .with("announce-list", tiers)
        .to_bytes()
}

fn cfg(listen: bool, trackers: bool) -> SessionConfig {
    SessionConfig {
        listen_addr: listen.then(|| "127.0.0.1:0".parse().unwrap()),
        enable_trackers: trackers,
        enable_dht: false,
        enable_portmap: false,
        utp: UtpPolicy::Disabled,
        store_buffer_bytes: 1024 * 1024,
        tracker_min_interval: Duration::ZERO,
        ..SessionConfig::default()
    }
}

async fn wait<F: Fn() -> bool>(secs: u64, what: &str, cond: F) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn seeder(torrent: &[u8]) -> (Session, TorrentHandle, tempfile::TempDir, SocketAddr) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join(NAME);
    std::fs::create_dir_all(&root).unwrap();
    for (name, d) in files() {
        std::fs::write(root.join(name), d).unwrap();
    }
    let session = Session::new(cfg(true, false)).await.unwrap();
    let addr = session.local_addr().unwrap();
    let h = session
        .add_torrent(Metainfo::from_bytes(torrent).unwrap(), dir.path())
        .unwrap();
    wait(30, "seeding", || h.stats().state == TorrentState::Seeding).await;
    (session, h, dir, addr)
}

// ---- a fake HTTP tracker -------------------------------------------------------------

#[derive(Clone)]
enum Answer {
    /// HTTP 500.
    Fail,
    Ok {
        peers: Vec<SocketAddr>,
        complete: i64,
        incomplete: i64,
    },
}

struct Tracker {
    addr: SocketAddr,
    hits: Arc<Mutex<usize>>,
}

impl Tracker {
    async fn start(answer: Answer) -> Self {
        Self::start_with_scrape(answer, None).await
    }

    async fn start_with_scrape(answer: Answer, scrape: Option<(Id20, i64)>) -> Self {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let hits = Arc::new(Mutex::new(0));
        let count = Arc::clone(&hits);
        tokio::spawn(async move {
            loop {
                let Ok((mut s, _)) = l.accept().await else {
                    return;
                };
                let (answer, count) = (answer.clone(), Arc::clone(&count));
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 2048];
                    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                        match s.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    }
                    *count.lock().unwrap() += 1;
                    if let Some((hash, downloaded)) = scrape
                        && buf.starts_with(b"GET /scrape?")
                    {
                        let path = nt_tracker::http::build_scrape_url("/scrape", &[hash]);
                        assert!(buf.starts_with(format!("GET {path} ").as_bytes()));
                        let entry = V::dict()
                            .with("complete", 3_i64)
                            .with("incomplete", 5_i64)
                            .with("downloaded", downloaded);
                        let body = V::dict()
                            .with("files", V::dict().with(hash.0, entry))
                            .to_bytes();
                        let _ = s.write_all(&http_ok(&body)).await;
                        return;
                    }
                    let reply = match answer {
                        Answer::Fail => b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec(),
                        Answer::Ok {
                            peers,
                            complete,
                            incomplete,
                        } => {
                            let compact: Vec<u8> = peers
                                .iter()
                                .filter_map(|p| match p {
                                    SocketAddr::V4(v4) => Some(v4),
                                    SocketAddr::V6(_) => None,
                                })
                                .flat_map(|v4| {
                                    let mut b = v4.ip().octets().to_vec();
                                    b.extend_from_slice(&v4.port().to_be_bytes());
                                    b
                                })
                                .collect();
                            let body = V::dict()
                                .with("interval", 1800_i64)
                                .with("complete", complete)
                                .with("incomplete", incomplete)
                                .with("peers", compact)
                                .to_bytes();
                            http_ok(&body)
                        }
                    };
                    let _ = s.write_all(&reply).await;
                });
            }
        });
        Self { addr, hits }
    }

    fn url(&self) -> String {
        format!("http://{}/announce", self.addr)
    }

    fn hits(&self) -> usize {
        *self.hits.lock().unwrap()
    }
}

fn http_ok(body: &[u8]) -> Vec<u8> {
    let mut out = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    out.extend_from_slice(body);
    out
}

// ---- tests ---------------------------------------------------------------------------

/// Seeder and leecher list each other with the right direction, transport and source; the
/// rates are non-zero during a throttled transfer; the tracker table shows the fake tracker's
/// numbers; the file table follows the download.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peers_trackers_and_files_during_a_transfer() {
    let all = files();
    let plain = make_torrent(&all, &[]);
    let (_seed_session, seed_h, _sd, seed_addr) = seeder(&plain).await;
    let tracker = Tracker::start(Answer::Ok {
        peers: vec![seed_addr],
        complete: 3,
        incomplete: 5,
    })
    .await;
    let torrent = make_torrent(&all, &[vec![tracker.url()]]);

    let save = tempfile::tempdir().unwrap();
    let leech = Session::new(cfg(false, true)).await.unwrap();
    let mut h = leech
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
        .unwrap();
    // About 4 s of transfer: long enough for the one-second rate ticks.
    h.set_limits(None, Some(256 * 1024));

    // Peers only: the other tables stay empty.
    let only_peers = DetailInclude {
        peers: true,
        ..DetailInclude::default()
    };
    let (mut leech_view, mut seed_view) = (None, None);
    let deadline = Instant::now() + Duration::from_secs(30);
    while leech_view.is_none() || seed_view.is_none() {
        assert!(
            Instant::now() < deadline,
            "no peer with a rate: {leech_view:?} {seed_view:?}"
        );
        let d = h.detail(only_peers).await.unwrap();
        assert!(d.trackers.is_empty() && d.files.is_empty());
        if let Some(p) = d.peers.first()
            && p.down_rate > 0
        {
            leech_view = Some((d.peers_total, p.clone()));
        }
        let s = seed_h.detail(only_peers).await.unwrap();
        if let Some(p) = s.peers.first()
            && p.up_rate > 0
            // BEP 6: the seed may serve Allowed Fast pieces before it unchokes the leecher.
            && !p.am_choking
        {
            seed_view = Some((s.peers_total, p.clone()));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let (total, p) = leech_view.unwrap();
    assert_eq!(total, 1);
    assert_eq!(p.addr, seed_addr);
    assert!(p.outgoing && p.seed && !p.encrypted);
    assert_eq!(p.transport, PeerTransport::Tcp);
    assert_eq!(p.source, PeerSource::Tracker);
    assert_eq!(p.progress_ppm, Some(1_000_000));
    assert_eq!(
        p.client.as_deref(),
        Some(concat!("nertorrent ", env!("CARGO_PKG_VERSION")))
    );
    assert!(!p.am_choking || p.peer_choking || p.down_rate > 0);
    assert_eq!(p.up_rate, 0);

    let (total, p) = seed_view.unwrap();
    assert_eq!(total, 1);
    assert!(!p.outgoing && !p.seed);
    assert_eq!(p.source, PeerSource::Incoming);
    assert_eq!(p.transport, PeerTransport::Tcp);
    assert!(p.peer_interested && !p.am_choking);
    assert!(p.progress_ppm.is_some_and(|v| v < 1_000_000));

    // Trackers and files mid-transfer.
    let d = h.detail(ALL).await.unwrap();
    assert_eq!(d.trackers.len(), 1);
    let t = &d.trackers[0];
    assert_eq!(t.url, tracker.url());
    assert_eq!(t.tier, 0);
    assert_eq!(t.state, TrackerState::Working, "{t:?}");
    assert_eq!(
        (t.seeders, t.leechers, t.downloaded),
        (Some(3), Some(5), None)
    );
    assert!(t.last_error.is_none());
    assert!(t.last_announce_ago.is_some());
    assert!(
        t.next_announce_in
            .is_some_and(|n| n > Duration::from_secs(1000) && n <= Duration::from_secs(1800)),
        "{t:?}"
    );
    assert_eq!(d.files.len(), 3);
    assert_eq!(
        d.files.iter().map(|f| f.path.as_str()).collect::<Vec<_>>(),
        [
            "detail-test/a.bin",
            "detail-test/b.bin",
            "detail-test/c.bin"
        ]
    );
    assert!(d.files.iter().all(|f| f.priority == FilePriority::Normal));
    let part: u64 = d.files.iter().map(|f| f.downloaded).sum();
    assert!(
        part < 1024 * 1024,
        "the throttled download cannot be done yet"
    );

    let st = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
        .await
        .unwrap();
    assert!(st.is_durable_finished());
    let d = h.detail(ALL).await.unwrap();
    for (f, (_, bytes)) in d.files.iter().zip(&all) {
        assert_eq!(
            (f.size, f.downloaded),
            (bytes.len() as u64, bytes.len() as u64)
        );
    }
    assert!(tracker.hits() >= 1);
    h.shutdown().await;
    seed_h.shutdown().await;
}

/// A failing tracker shows `Error` with its message and a retry time; a torrent with no
/// tracker driver lists the configured trackers as disabled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failing_tracker_shows_its_error() {
    let tracker = Tracker::start(Answer::Fail).await;
    let torrent = make_torrent(&files(), &[vec![tracker.url()]]);
    let save = tempfile::tempdir().unwrap();
    let session = Session::new(cfg(false, true)).await.unwrap();
    let h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
        .unwrap();
    let only = DetailInclude {
        trackers: true,
        ..DetailInclude::default()
    };
    let deadline = Instant::now() + Duration::from_secs(20);
    let t = loop {
        let d = h.detail(only).await.unwrap();
        assert!(d.peers.is_empty() && d.files.is_empty());
        let t = d.trackers[0].clone();
        if t.state == TrackerState::Error {
            break t;
        }
        assert!(Instant::now() < deadline, "never failed: {t:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert!(t.last_error.as_deref().is_some_and(|e| !e.is_empty()));
    assert!(t.next_announce_in.is_some_and(|n| n > Duration::ZERO));
    assert_eq!((t.seeders, t.leechers), (None, None));
    h.shutdown().await;

    let session = Session::new(cfg(false, false)).await.unwrap();
    let h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
        .unwrap();
    let d = h.detail(only).await.unwrap();
    assert_eq!(d.trackers.len(), 1);
    assert_eq!(d.trackers[0].state, TrackerState::Disabled);
    h.shutdown().await;
}

#[tokio::test]
async fn repeated_tracker_details_exclude_oversized_imported_urls() {
    let short = "https://tracker.example/announce";
    let oversized = format!("{short}?{}", "x".repeat(4097 - short.len() - 1));
    let bytes = make_torrent(&[("a.bin", vec![0])], &[vec![oversized, short.into()]]);
    let save = tempfile::tempdir().unwrap();
    let session = Session::new(cfg(false, false)).await.unwrap();
    let h = session
        .add_torrent(Metainfo::from_bytes(&bytes).unwrap(), save.path())
        .unwrap();
    let only_trackers = DetailInclude {
        trackers: true,
        ..DetailInclude::default()
    };
    for request in 1..=2 {
        let detail = h.detail(only_trackers).await.unwrap();
        assert_eq!(detail.trackers.len(), 1, "detail request {request}");
        let tracker = &detail.trackers[0];
        assert_eq!(
            (tracker.url.as_str(), tracker.tier, tracker.state),
            (short, 0, TrackerState::Disabled)
        );
    }
    h.shutdown().await;
}

#[tokio::test]
async fn tracker_completed_downloads_come_from_a_scrape() {
    let files = files();
    let hash = Metainfo::from_bytes(&make_torrent(&files, &[]))
        .unwrap()
        .info_hash
        .wire_id();
    let tracker = Tracker::start_with_scrape(
        Answer::Ok {
            peers: Vec::new(),
            complete: 3,
            incomplete: 5,
        },
        Some((hash, 42)),
    )
    .await;
    let bytes = make_torrent(&files, &[vec![tracker.url()]]);
    let save = tempfile::tempdir().unwrap();
    let session = Session::new(SessionConfig {
        tracker_scrape_interval: Duration::from_secs(10),
        allow_local_trackers: true,
        ..cfg(false, true)
    })
    .await
    .unwrap();
    let h = session
        .add_torrent(Metainfo::from_bytes(&bytes).unwrap(), save.path())
        .unwrap();
    let only_trackers = DetailInclude {
        trackers: true,
        ..DetailInclude::default()
    };
    tokio::time::timeout(Duration::from_secs(25), async {
        let mut saw_announce_counts = false;
        loop {
            let detail = h.detail(only_trackers).await.unwrap();
            let t = &detail.trackers[0];
            if let Some(downloaded) = t.downloaded {
                assert!(saw_announce_counts);
                assert_eq!(downloaded, 42);
                break;
            }
            saw_announce_counts |= t.seeders == Some(3) && t.leechers == Some(5);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("expected a successful scrape");
    h.shutdown().await;
}

/// After a skip, the file table shows the priority and the bytes of the verified pieces
/// only; the other files are complete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn files_show_priorities_and_progress_after_a_skip() {
    let all = files();
    let torrent = make_torrent(&all, &[]);
    let (_seed_session, seed_h, _sd, seed_addr) = seeder(&torrent).await;
    let save = tempfile::tempdir().unwrap();
    let leech = Session::new(cfg(false, false)).await.unwrap();
    let mut h = leech
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
        .unwrap();
    h.set_file_priority(1, FilePriority::Skip).await.unwrap();
    h.set_file_priority(2, FilePriority::High).await.unwrap();
    h.add_peers(vec![seed_addr]).await;
    let st = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
        .await
        .unwrap();
    assert_eq!(st.state, TorrentState::Finished);

    let only = DetailInclude {
        files: true,
        ..DetailInclude::default()
    };
    let d = h.detail(only).await.unwrap();
    assert!(d.peers.is_empty() && d.trackers.is_empty());
    assert_eq!(
        d.files.iter().map(|f| f.priority).collect::<Vec<_>>(),
        [FilePriority::Normal, FilePriority::Skip, FilePriority::High]
    );
    assert_eq!(d.files[0].downloaded, 400_000);
    assert_eq!(d.files[2].downloaded, d.files[2].size);
    // File b spans bytes 400_000..900_000 (pieces 12..=27); pieces 13..=26 are wholly inside
    // it and skipped, the two boundary pieces are shared with wanted files.
    let b = &d.files[1];
    let boundary = (13 * PIECE as u64 - 400_000) + (900_000 - 27 * PIECE as u64);
    assert_eq!(b.downloaded, boundary, "{b:?}");
    assert_eq!(
        d.files.iter().map(|f| f.index).collect::<Vec<_>>(),
        [0, 1, 2]
    );

    // No peers requested, none listed; a stopped torrent reports it.
    h.shutdown().await;
    assert!(h.detail(ALL).await.is_err());
    seed_h.shutdown().await;
}
