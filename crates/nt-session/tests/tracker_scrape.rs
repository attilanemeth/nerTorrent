//! Periodic tracker scrape through the session: a paused torrent is not scraped, and
//! scraping resumes with the torrent.

#![allow(clippy::unwrap_used)]

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nt_bencode::OwnedValue as V;
use nt_metainfo::Metainfo;
use nt_session::{Session, SessionConfig, UtpPolicy};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const PIECE: usize = 32 * 1024;
/// The scheduler's floor for a scrape interval.
const SCRAPE_INTERVAL: Duration = Duration::from_secs(10);

#[derive(Clone, Debug)]
struct Seen {
    scrape: bool,
    event: Option<String>,
}

struct Tracker {
    url: String,
    seen: Arc<Mutex<Vec<Seen>>>,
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

impl Tracker {
    async fn start(hash: nt_core::Id20, failure: Option<&'static str>) -> Self {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/announce", l.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        tokio::spawn(async move {
            loop {
                let Ok((mut s, _)) = l.accept().await else {
                    return;
                };
                let log = Arc::clone(&log);
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 2048];
                    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                        match s.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    }
                    let text = String::from_utf8_lossy(&buf).into_owned();
                    let target = text.split_whitespace().nth(1).unwrap_or("").to_owned();
                    let (path, query) = target.split_once('?').unwrap_or((&target, ""));
                    let event = query
                        .split('&')
                        .find_map(|kv| kv.strip_prefix("event="))
                        .map(str::to_owned);
                    let scrape = path == "/scrape";
                    log.lock().unwrap().push(Seen { scrape, event });
                    let body = if let Some(reason) = failure.filter(|_| scrape) {
                        V::dict().with("failure_reason", reason).to_bytes()
                    } else if scrape {
                        let entry = V::dict()
                            .with("complete", 3_i64)
                            .with("incomplete", 5_i64)
                            .with("downloaded", 42_i64);
                        V::dict()
                            .with("files", V::dict().with(hash.0, entry))
                            .to_bytes()
                    } else {
                        V::dict()
                            .with("interval", 3600_i64)
                            .with("peers", Vec::<u8>::new())
                            .to_bytes()
                    };
                    let _ = s.write_all(&http_ok(&body)).await;
                });
            }
        });
        Self { url, seen }
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    fn scrapes(&self) -> usize {
        self.seen().iter().filter(|s| s.scrape).count()
    }

    async fn wait(&self, secs: u64, what: &str, cond: impl Fn(&[Seen]) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(secs);
        while !cond(&self.seen()) {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {what}; tracker saw {:?}",
                self.seen()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

fn file() -> Vec<u8> {
    (0..PIECE * 2).map(|i| (i * 7 % 251) as u8).collect()
}

fn torrent(file: &[u8], announce: &str) -> Vec<u8> {
    let pieces: Vec<u8> = file
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = V::dict()
        .with("length", file.len() as i64)
        .with("name", "t.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    V::dict()
        .with("info", info)
        .with("announce", announce)
        .to_bytes()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scrape_rejection_reaches_the_affected_torrent() {
    let (session, tracker, meta) = setup(Some("BANNED CLIENT")).await;
    let dir = tempfile::tempdir().unwrap();
    let handle = session.add_torrent(meta, dir.path()).unwrap();
    let issue = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let Some(issue) = handle.tracker_issues().into_iter().next() {
                break issue;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the tracker scrape rejection did not reach the torrent");
    assert_eq!(issue.reason, "banned client");
    assert_eq!(issue.origin, tracker.url.trim_end_matches("/announce"));
    handle.shutdown().await;
}

async fn setup(failure: Option<&'static str>) -> (Session, Tracker, Metainfo) {
    let data = file();
    let hash = Metainfo::from_bytes(&torrent(&data, "http://127.0.0.1:1/announce"))
        .unwrap()
        .info_hash
        .wire_id();
    let tracker = Tracker::start(hash, failure).await;
    let meta = Metainfo::from_bytes(&torrent(&data, &tracker.url)).unwrap();
    let session = Session::new(SessionConfig {
        listen_addr: None,
        enable_trackers: true,
        enable_dht: false,
        enable_portmap: false,
        utp: UtpPolicy::Disabled,
        store_buffer_bytes: 1024 * 1024,
        tracker_min_interval: Duration::ZERO,
        tracker_scrape_interval: SCRAPE_INTERVAL,
        allow_local_trackers: true,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    })
    .await
    .unwrap();
    (session, tracker, meta)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_paused_torrent_is_not_scraped_and_scraping_resumes_with_it() {
    let (session, tracker, meta) = setup(None).await;
    let dir = tempfile::tempdir().unwrap();
    let h = session.add_torrent(meta, dir.path()).unwrap();

    tracker
        .wait(30, "the first scrape", |s| s.iter().any(|x| x.scrape))
        .await;

    h.pause().await.unwrap();
    tracker
        .wait(10, "the stopped announce", |s| {
            s.iter().any(|x| x.event.as_deref() == Some("stopped"))
        })
        .await;
    // Let a scrape that was already in flight at the pause land, then freeze the picture.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let frozen = tracker.seen();

    // A full interval plus margin with nothing reaching the tracker.
    tokio::time::sleep(SCRAPE_INTERVAL + Duration::from_secs(3)).await;
    let after = tracker.seen();
    assert_eq!(
        after.len(),
        frozen.len(),
        "a paused torrent still talked to the tracker: before {frozen:?}, after {after:?}"
    );

    let scrapes_before_resume = tracker.scrapes();
    h.resume().await.unwrap();
    tracker
        .wait(30, "a scrape after resume", |s| {
            s.iter().filter(|x| x.scrape).count() > scrapes_before_resume
        })
        .await;
    h.shutdown().await;
}
