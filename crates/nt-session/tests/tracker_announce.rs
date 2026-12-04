//! Tracker announces through the session: BEP 12 tiers, the tracker's intervals, the
//! local-tracker policy, `started` / `completed` / `stopped`, and passkey-free logs.

#![allow(clippy::unwrap_used)]

use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use nt_bencode::OwnedValue as V;
use nt_metainfo::Metainfo;
use nt_session::{Session, SessionConfig, TorrentHandle, TorrentState, UtpPolicy};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const PIECE: usize = 32 * 1024;

// ---- captured logs -----------------------------------------------------------------------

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

/// Installs the capturing subscriber once per test binary.
fn log() -> Log {
    static LOG: OnceLock<Log> = OnceLock::new();
    LOG.get_or_init(|| {
        let log = Log::default();
        tracing::subscriber::set_global_default(
            tracing_subscriber::fmt()
                .with_writer(log.clone())
                .with_ansi(false)
                .with_max_level(tracing::Level::DEBUG)
                .finish(),
        )
        .unwrap();
        log
    })
    .clone()
}

// ---- a fake HTTP tracker -----------------------------------------------------------------

#[derive(Clone)]
enum Answer {
    /// HTTP 500.
    Fail,
    Ok {
        interval: u32,
        min_interval: Option<u32>,
        peers: Vec<SocketAddr>,
    },
}

#[derive(Clone, Debug)]
struct Seen {
    at: Instant,
    path: String,
    event: Option<String>,
}

struct Tracker {
    addr: SocketAddr,
    seen: Arc<Mutex<Vec<Seen>>>,
    /// While set, requests are logged but their answers are held back.
    hold: Arc<AtomicBool>,
}

impl Tracker {
    async fn start(answer: Answer) -> Self {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        let hold = Arc::new(AtomicBool::new(false));
        let gate = Arc::clone(&hold);
        tokio::spawn(async move {
            loop {
                let Ok((mut s, _)) = l.accept().await else {
                    return;
                };
                let (log, answer, gate) = (Arc::clone(&log), answer.clone(), Arc::clone(&gate));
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
                    log.lock().unwrap().push(Seen {
                        at: Instant::now(),
                        path: path.to_owned(),
                        event,
                    });
                    while gate.load(Ordering::SeqCst) {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    let reply = match answer {
                        Answer::Fail => b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec(),
                        Answer::Ok {
                            interval,
                            min_interval,
                            peers,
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
                            let mut d = V::dict()
                                .with("interval", i64::from(interval))
                                .with("peers", compact);
                            if let Some(m) = min_interval {
                                d = d.with("min interval", i64::from(m));
                            }
                            let body = d.to_bytes();
                            let mut out = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                body.len()
                            )
                            .into_bytes();
                            out.extend_from_slice(&body);
                            out
                        }
                    };
                    let _ = s.write_all(&reply).await;
                });
            }
        });
        Self { addr, seen, hold }
    }

    fn url(&self) -> String {
        format!("http://{}/announce", self.addr)
    }

    fn hold_answers(&self, on: bool) {
        self.hold.store(on, Ordering::SeqCst);
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    async fn wait_for(&self, what: &str, n: usize) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while self.seen().len() < n {
            assert!(
                Instant::now() < deadline,
                "{what}: tracker saw {:?}",
                self.seen()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

// ---- torrents and sessions ---------------------------------------------------------------

fn torrent(file: &[u8], tiers: &[Vec<String>]) -> Vec<u8> {
    let pieces: Vec<u8> = file
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = V::dict()
        .with("length", file.len() as i64)
        .with("name", "t.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    let list = V::List(
        tiers
            .iter()
            .map(|t| V::List(t.iter().map(|u| V::from(u.as_str())).collect()))
            .collect(),
    );
    V::dict()
        .with("info", info)
        .with("announce-list", list)
        .to_bytes()
}

fn config(listen: bool) -> SessionConfig {
    SessionConfig {
        listen_addr: listen.then(|| "127.0.0.1:0".parse().unwrap()),
        enable_trackers: true,
        enable_dht: false,
        enable_portmap: false,
        utp: UtpPolicy::Disabled,
        store_buffer_bytes: 1024 * 1024,
        tracker_min_interval: Duration::ZERO,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

async fn leech(cfg: SessionConfig, torrent: &[u8]) -> (Session, TorrentHandle, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(cfg).await.unwrap();
    let h = session
        .add_torrent(Metainfo::from_bytes(torrent).unwrap(), dir.path())
        .unwrap();
    (session, h, dir)
}

fn file() -> Vec<u8> {
    (0..PIECE * 2).map(|i| (i * 7 % 251) as u8).collect()
}

fn ok(interval: u32) -> Answer {
    Answer::Ok {
        interval,
        min_interval: None,
        peers: Vec::new(),
    }
}

// ---- tests -------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failing_tracker_falls_back_within_the_tier_and_the_working_one_is_promoted() {
    let bad = Tracker::start(Answer::Fail).await;
    let good = Tracker::start(ok(1)).await;
    let lower = Tracker::start(ok(1)).await;
    let t = torrent(&file(), &[vec![bad.url(), good.url()], vec![lower.url()]]);
    let cfg = SessionConfig {
        announce_to_all_tiers: false,
        ..config(false)
    };
    let (_s, h, _d) = leech(cfg, &t).await;
    // Two announces to the working tracker (interval 1 s): the promoted one is used again,
    // the failing one is in backoff and the lower tier stays a standby.
    good.wait_for("working tracker", 2).await;
    let s = good.seen();
    assert_eq!(s[0].event.as_deref(), Some("started"));
    assert_eq!(s[1].event, None);
    assert!(bad.seen().len() <= 1, "{:?}", bad.seen());
    assert!(lower.seen().is_empty(), "{:?}", lower.seen());
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_next_tier_is_used_only_when_the_whole_tier_fails() {
    let log = log();
    let bad1 = Tracker::start(Answer::Fail).await;
    let bad2 = Tracker::start(Answer::Fail).await;
    let lower = Tracker::start(ok(60)).await;
    let t = torrent(&file(), &[vec![bad1.url(), bad2.url()], vec![lower.url()]]);
    let cfg = SessionConfig {
        announce_to_all_tiers: false,
        ..config(false)
    };
    let (_s, h, _d) = leech(cfg, &t).await;
    lower.wait_for("lower tier", 1).await;
    assert_eq!(lower.seen()[0].event.as_deref(), Some("started"));
    // Each failing tracker of the first tier was tried exactly once before that.
    assert_eq!(bad1.seen().len(), 1);
    assert_eq!(bad2.seen().len(), 1);
    let output = String::from_utf8_lossy(&log.0.lock().unwrap()).into_owned();
    for tracker in [&bad1, &bad2] {
        assert!(
            output.lines().any(|line| {
                line.contains(&format!("tracker=http://{}", tracker.addr))
                    && line.contains(&format!("info_hashes={}", &h.info_hash().to_hex()[..8]))
                    && line.contains("operation=\"announce\"")
                    && line.contains("reason=HTTP status 500")
            }),
            "{output}"
        );
    }
    h.shutdown().await;
}

#[tokio::test]
async fn public_torrents_use_all_tiers_by_default_and_replan_after_a_live_change() {
    let mut trackers = Vec::new();
    for _ in 0..5 {
        trackers.push(Tracker::start(ok(600)).await);
    }
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config(false)).await.unwrap();
    let tiers: Vec<_> = trackers.iter().map(|tracker| vec![tracker.url()]).collect();
    let add_public = |data: &[u8]| {
        let meta = Metainfo::from_bytes(&torrent(data, &tiers)).unwrap();
        session.add_torrent(meta, dir.path()).unwrap()
    };
    let default = add_public(b"default policy");
    for tracker in &trackers {
        tracker.wait_for("all tiers enabled by default", 1).await;
    }
    default.shutdown().await;
    for tracker in &trackers {
        tracker.wait_for("stopped", 2).await;
    }

    session.set_tracker_announce_policy(Some(false), None).await;
    let fallback = add_public(b"fallback policy");
    trackers[0].wait_for("first tier", 3).await;
    assert!(
        trackers[1..]
            .iter()
            .all(|tracker| tracker.seen().len() == 2)
    );
    session.set_tracker_announce_policy(Some(true), None).await;
    for tracker in &trackers[1..] {
        tracker.wait_for("live replan", 3).await;
        assert_eq!(tracker.seen()[2].event.as_deref(), Some("started"));
    }
    fallback.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_trackers_min_interval_raises_the_wait_above_its_interval() {
    let tracker = Tracker::start(Answer::Ok {
        interval: 1,
        min_interval: Some(3),
        peers: Vec::new(),
    })
    .await;
    let t = torrent(&file(), &[vec![tracker.url()]]);
    let (_s, h, _d) = leech(config(false), &t).await;
    tracker.wait_for("two announces", 2).await;
    let s = tracker.seen();
    let gap = s[1].at.duration_since(s[0].at);
    assert!(gap >= Duration::from_millis(2900), "{gap:?}");
    assert!(gap < Duration::from_secs(8), "{gap:?}");
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn our_own_floor_raises_the_wait_above_the_trackers_interval() {
    let tracker = Tracker::start(ok(1)).await;
    let t = torrent(&file(), &[vec![tracker.url()]]);
    let mut cfg = config(false);
    cfg.tracker_min_interval = Duration::from_secs(3);
    let (_s, h, _d) = leech(cfg, &t).await;
    tracker.wait_for("two announces", 2).await;
    let s = tracker.seen();
    let gap = s[1].at.duration_since(s[0].at);
    assert!(gap >= Duration::from_millis(2900), "{gap:?}");
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stopped_is_sent_on_shutdown() {
    let tracker = Tracker::start(ok(60)).await;
    let t = torrent(&file(), &[vec![tracker.url()]]);
    let (_s, h, _d) = leech(config(false), &t).await;
    tracker.wait_for("started", 1).await;
    h.shutdown().await;
    // `shutdown` waits for the `stopped` announce.
    let s = tracker.seen();
    assert_eq!(s.len(), 2, "{s:?}");
    assert_eq!(s[1].event.as_deref(), Some("stopped"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_torrent_sends_stopped_on_session_shutdown() {
    // More torrents than the per-host announce limit (4): the stops beyond the first batch
    // wait in the scheduler and must still be sent, not dropped as "torrent gone".
    const N: usize = 12;
    let tracker = Tracker::start(ok(600)).await;
    let session = Session::new(config(false)).await.unwrap();
    let mut dirs = Vec::new();
    for i in 0..N {
        let data: Vec<u8> = file().iter().map(|b| b.wrapping_add(i as u8)).collect();
        let t = torrent(&data, &[vec![tracker.url()]]);
        let dir = tempfile::tempdir().unwrap();
        session
            .add_torrent(Metainfo::from_bytes(&t).unwrap(), dir.path())
            .unwrap();
        dirs.push(dir);
    }
    tracker.wait_for("every started", N).await;
    session.shutdown().await;
    let s = tracker.seen();
    let stopped = s
        .iter()
        .filter(|x| x.event.as_deref() == Some("stopped"))
        .count();
    assert_eq!(stopped, N, "{s:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peers_of_a_local_tracker_are_used_and_completion_is_announced() {
    let data = file();
    // A seeder on loopback.
    let seed_dir = tempfile::tempdir().unwrap();
    std::fs::write(seed_dir.path().join("t.bin"), &data).unwrap();
    let seeder = Session::new(config(true)).await.unwrap();
    // The seeder serves the same info hash whatever the announce list says.
    let seed_torrent = torrent(&data, &[]);
    let sh = seeder
        .add_torrent(
            Metainfo::from_bytes(&seed_torrent).unwrap(),
            seed_dir.path(),
        )
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while sh.stats().state != TorrentState::Seeding {
        assert!(Instant::now() < deadline, "seeder never started seeding");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let seed_addr = seeder.local_addr().unwrap();
    let tracker = Tracker::start(Answer::Ok {
        interval: 1,
        min_interval: None,
        peers: vec![seed_addr],
    })
    .await;
    // Same info dictionary, so the same info hash.
    let leech_torrent = torrent(&data, &[vec![tracker.url()]]);
    let (_s, mut h, _d) = leech(config(false), &leech_torrent).await;
    let st = tokio::time::timeout(Duration::from_secs(30), h.wait_complete())
        .await
        .expect("the leecher never finished: local tracker peers were dropped");
    assert_eq!(st.state, TorrentState::Seeding);
    // `completed` follows once the download ends (interval 1 s, no minimum).
    let deadline = Instant::now() + Duration::from_secs(10);
    while !tracker
        .seen()
        .iter()
        .any(|s| s.event.as_deref() == Some("completed"))
    {
        assert!(
            Instant::now() < deadline,
            "no completed: {:?}",
            tracker.seen()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let events: Vec<_> = tracker.seen().into_iter().map(|s| s.event).collect();
    assert_eq!(events[0].as_deref(), Some("started"));
    assert_eq!(
        events
            .iter()
            .filter(|e| e.as_deref() == Some("completed"))
            .count(),
        1
    );
    h.shutdown().await;
    sh.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_local_tracker_with_a_custom_path_needs_the_opt_in_and_logs_hide_the_passkey() {
    const PASSKEY: &str = "pk9f3a7c1d5e8b2046";
    let log = log();
    let tracker = Tracker::start(ok(60)).await;
    let url = format!("http://{}/{PASSKEY}/announce?uid=77", tracker.addr);
    let t = torrent(&file(), &[vec![url]]);

    // Default: a LAN tracker may only be a bare /announce.
    let (_s, h, _d) = leech(config(false), &t).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(tracker.seen().is_empty(), "{:?}", tracker.seen());
    h.shutdown().await;

    // Opted in: it is used.
    let mut cfg = config(false);
    cfg.allow_local_trackers = true;
    let (_s2, h2, _d2) = leech(cfg, &t).await;
    tracker.wait_for("opted-in local tracker", 1).await;
    assert!(tracker.seen()[0].path.contains(PASSKEY));
    h2.shutdown().await;

    let text = String::from_utf8_lossy(&log.0.lock().unwrap()).into_owned();
    assert!(text.contains("announce"), "nothing was logged: {text}");
    assert!(!text.contains(PASSKEY), "passkey in logs:\n{text}");
    assert!(!text.contains("uid=77"), "query in logs:\n{text}");
}

// ---- torrent control ---------------------------------------------------------------------

/// Waits (up to `secs`) until `cond` holds for the tracker's log.
async fn wait_log(tracker: &Tracker, secs: u64, what: &str, cond: impl Fn(&[Seen]) -> bool) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while !cond(&tracker.seen()) {
        assert!(
            Instant::now() < deadline,
            "{what}: tracker saw {:?}",
            tracker.seen()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reannounce_announces_within_a_second_instead_of_at_the_interval() {
    let tracker = Tracker::start(ok(3600)).await;
    let t = torrent(&file(), &[vec![tracker.url()]]);
    let (_s, h, _d) = leech(config(false), &t).await;
    tracker.wait_for("started", 1).await;
    // The regular next announce is an hour away.
    let before = Instant::now();
    h.reannounce().await.unwrap();
    wait_log(&tracker, 5, "forced announce", |s| s.len() >= 2).await;
    let s = tracker.seen();
    assert!(
        s[1].at.duration_since(before) < Duration::from_secs(1),
        "{s:?}"
    );
    assert_eq!(s[1].event, None);
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reannounce_respects_the_trackers_min_interval() {
    let tracker = Tracker::start(Answer::Ok {
        interval: 3600,
        min_interval: Some(3),
        peers: Vec::new(),
    })
    .await;
    let t = torrent(&file(), &[vec![tracker.url()]]);
    let (_s, h, _d) = leech(config(false), &t).await;
    tracker.wait_for("started", 1).await;
    h.reannounce().await.unwrap();
    wait_log(&tracker, 10, "forced announce", |s| s.len() >= 2).await;
    let s = tracker.seen();
    let gap = s[1].at.duration_since(s[0].at);
    assert!(gap >= Duration::from_millis(2900), "{gap:?}");
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pause_sends_stopped_and_resume_starts_again_and_reannounce_is_ignored_while_paused() {
    let tracker = Tracker::start(ok(3600)).await;
    let t = torrent(&file(), &[vec![tracker.url()]]);
    let (_s, h, _d) = leech(config(false), &t).await;
    tracker.wait_for("started", 1).await;
    h.pause().await.unwrap();
    h.pause().await.unwrap(); // idempotent
    wait_log(&tracker, 5, "stopped", |s| {
        s.iter().any(|x| x.event.as_deref() == Some("stopped"))
    })
    .await;
    assert_eq!(h.stats().state, TorrentState::Paused);
    h.reannounce().await.unwrap();
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(tracker.seen().len(), 2, "{:?}", tracker.seen());
    h.resume().await.unwrap();
    wait_log(&tracker, 5, "started again", |s| s.len() >= 3).await;
    assert_eq!(tracker.seen()[2].event.as_deref(), Some("started"));
    assert_ne!(h.stats().state, TorrentState::Paused);
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_torrent_ignores_tracker_peers_and_never_announces_again() {
    let data = file();
    let seed_dir = tempfile::tempdir().unwrap();
    std::fs::write(seed_dir.path().join("t.bin"), &data).unwrap();
    let seeder = Session::new(config(true)).await.unwrap();
    let sh = seeder
        .add_torrent(
            Metainfo::from_bytes(&torrent(&data, &[])).unwrap(),
            seed_dir.path(),
        )
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while sh.stats().state != TorrentState::Seeding {
        assert!(Instant::now() < deadline, "seeder never started seeding");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The tracker offers the seeder at every announce, once a second.
    let tracker = Tracker::start(Answer::Ok {
        interval: 1,
        min_interval: None,
        peers: vec![seeder.local_addr().unwrap()],
    })
    .await;
    // The `started` answer (which carries the seeder) is held until the pause is applied, so
    // the torrent can never finish downloading first, however loaded the machine is.
    tracker.hold_answers(true);
    let (_s, h, _d) = leech(config(false), &torrent(&data, &[vec![tracker.url()]])).await;
    tracker.wait_for("started", 1).await;
    h.pause().await.unwrap();
    assert_eq!(h.stats().state, TorrentState::Paused);
    tracker.hold_answers(false);
    wait_log(&tracker, 5, "stopped", |s| {
        s.iter().any(|x| x.event.as_deref() == Some("stopped"))
    })
    .await;
    let announces = tracker.seen().len();
    let before = h.stats();
    tokio::time::sleep(Duration::from_secs(3)).await;
    let after = h.stats();
    assert_eq!(tracker.seen().len(), announces, "{:?}", tracker.seen());
    assert_eq!(after.state, TorrentState::Paused);
    assert_eq!((after.peers, after.connecting), (0, 0), "{after:?}");
    assert_eq!(after.downloaded, before.downloaded, "{after:?}");
    assert_eq!(after.pieces_have, 0, "{after:?}");
    h.shutdown().await;
    sh.shutdown().await;
}

#[tokio::test]
async fn live_replacement_stops_removed_tracker_and_keeps_working_tracker() {
    let removed = Tracker::start(ok(600)).await;
    let kept = Tracker::start(ok(600)).await;
    let new = Tracker::start(ok(600)).await;
    let tiers = vec![vec![removed.url()], vec![kept.url()]];
    let (session, handle, _dir) = leech(config(false), &torrent(&file(), &tiers)).await;
    let detail = nt_session::DetailInclude {
        trackers: true,
        ..Default::default()
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let rows = handle.detail(detail).await.unwrap().trackers;
            if rows.len() == 2
                && rows
                    .iter()
                    .all(|row| row.state == nt_session::TrackerState::Working)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("both original trackers register");

    handle
        .replace_trackers(vec![vec![new.url(), kept.url()]])
        .await
        .unwrap();
    removed.wait_for("stopped after removal", 2).await;
    assert_eq!(removed.seen()[1].event.as_deref(), Some("stopped"));
    let rows = handle.detail(detail).await.unwrap().trackers;
    let retained = rows.iter().find(|row| row.url == kept.url()).unwrap();
    assert_eq!(retained.tier, 0);
    assert_eq!(retained.state, nt_session::TrackerState::Working);
    assert!(
        retained
            .next_announce_in
            .is_some_and(|next| next > Duration::from_secs(500))
    );
    assert_eq!(kept.seen().len(), 1);
    assert!(rows.iter().all(|row| row.url != removed.url()));

    handle
        .replace_trackers(vec![vec![kept.url()], vec![new.url()]])
        .await
        .unwrap();
    new.wait_for("new tier is contacted", 1).await;
    assert_eq!(new.seen()[0].event.as_deref(), Some("started"));
    handle.shutdown().await;
    session.shutdown().await;
}
