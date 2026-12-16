use std::net::Ipv4Addr;
use std::path::PathBuf;

use nt_api::TorrentId;
use nt_api::alert::Alert;
use nt_api::command::{Command, CommandOutcome};
use nt_api::snapshot::{TorrentRow, TorrentSnapshot, TorrentState, TrackerIssue};
use nt_engine::{EngineConfig, EngineSettings, ProxyKind, ProxySettings};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::time::advance;

use super::*;
use crate::{Full, Request, WebConfig, auth::Credentials};

const PATH: &str = "/api/v1/events";
const PEER: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);
// The production limit is process-wide. Serialize tests that reserve those slots.
static ROUTES: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn request() -> Request<Full<Bytes>> {
    Request::builder()
        .uri(PATH)
        .header("host", "localhost")
        .body(Full::default())
        .unwrap()
}

fn start(dir: &TempDir) -> Arc<Engine> {
    Arc::new(
        Engine::start(EngineConfig {
            state_dir: dir.path().join("state"),
            settings: EngineSettings {
                enable_trackers: false,
                worker_threads: Some(2),
                // Requests are exercised in process and torrents stay paused. Use
                // force_proxy to keep the engine from opening listening sockets.
                proxy: ProxySettings {
                    kind: ProxyKind::Socks5,
                    host: Ipv4Addr::LOCALHOST.to_string(),
                    port: 1,
                    force_proxy: true,
                    ..ProxySettings::default()
                },
                ..EngineSettings::default()
            },
        })
        .expect("start in-process engine"),
    )
}

fn payload(frame: &Bytes, event: &str) -> Value {
    let frame = std::str::from_utf8(frame).unwrap();
    let data = frame
        .strip_prefix(&format!("event: {event}\ndata: "))
        .unwrap()
        .strip_suffix("\n\n")
        .unwrap();
    assert!(!data.contains(['\r', '\n']));
    serde_json::from_str(data).unwrap()
}

#[test]
fn frames_json_on_a_single_data_line() {
    let message = "file\r\nremoved\n\nevent: snapshot";
    let bytes = sse(
        "toast",
        &Toast {
            message,
            error: true,
        },
    )
    .unwrap();
    assert_eq!(
        payload(&bytes, "toast"),
        json!({ "message": message, "error": true })
    );
    assert_eq!(PING, ": ping\n\n");
}

fn snapshot(version: u64) -> SnapshotReply {
    SnapshotReply {
        snapshot: Arc::new(Snapshot {
            version,
            ..Snapshot::default()
        }),
        status: EngineStatus::default(),
    }
}

#[test]
fn status_only_sample_sends_an_empty_patch_with_the_new_status() {
    let mut previous = snapshot(1);
    let feed = Arc::new(Feed::new(previous.clone()));
    let (initial, mut subscriber) = feed.subscribe();
    let mut next = snapshot(2);
    next.status.portmap_searching = true;

    publish_sample(
        &feed,
        &mut previous,
        next.clone(),
        false,
        ToastBudget::default(),
    );
    let update = payload(&subscriber.receiver.try_recv().unwrap(), "changes");
    assert_eq!(
        update["changes"],
        json!({ "base_version": "1", "version": "2" })
    );
    assert_eq!(update["status"]["portmap_searching"], true);
    let changes = serde_json::from_value(update["changes"].clone()).unwrap();
    assert_eq!(
        diff::apply(&initial.snapshot, &changes).unwrap(),
        *next.snapshot
    );

    publish_sample(&feed, &mut previous, next, false, ToastBudget::default());
    assert!(matches!(
        subscriber.receiver.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn lag_sends_latest_snapshot_then_changes_with_that_base() {
    let mut previous = snapshot(0);
    let feed = Arc::new(Feed::new(previous.clone()));
    let (initial, mut subscriber) = feed.subscribe();
    assert_eq!(initial.snapshot.version, 0);
    for version in 1..=9 {
        let mut next = snapshot(version);
        next.status.utp_connections = version;
        publish_sample(&feed, &mut previous, next, false, ToastBudget::default());
    }

    let frame = subscriber.next().await.unwrap();
    let baseline = payload(&frame, "snapshot");
    assert_eq!(baseline["snapshot"]["version"], "9");
    assert_eq!(baseline["status"]["utp_connections"], 9);

    publish_sample(
        &feed,
        &mut previous,
        snapshot(10),
        false,
        ToastBudget::default(),
    );
    let frame = subscriber.next().await.unwrap();
    assert_eq!(payload(&frame, "changes")["changes"]["base_version"], "9");
}

#[tokio::test(start_paused = true)]
async fn stream_sends_latest_release_state_and_clears_it() {
    let feed = Arc::new(Feed::new(snapshot(0)));
    let (_, subscription) = feed.subscribe();
    let (sender, mut frames) = mpsc::channel(1);
    let (updates, mut receiver) = watch::channel(Some(AvailableUpdate {
        version: "1.2.3".into(),
        url: "https://github.com/example/project/releases/tag/v1.2.3".into(),
    }));
    receiver.mark_changed();
    let pump = tokio::spawn(stream(subscription, sender, Some(receiver), None));

    let frame = frames.recv().await.unwrap();
    assert_eq!(payload(&frame, "release-update")["version"], "1.2.3");
    updates.send_replace(None);
    let frame = frames.recv().await.unwrap();
    assert!(payload(&frame, "release-update").is_null());
    drop(frames);
    pump.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn speed_mode_is_delivered_without_snapshot_change() {
    let feed = Arc::new(Feed::new(snapshot(3)));
    let (initial, subscription) = feed.subscribe();
    let (sender, mut frames) = mpsc::channel(1);
    let (updates, receiver) = watch::channel(SpeedStatus::default());
    let pump = tokio::spawn(stream(subscription, sender, None, Some(receiver)));
    updates.send_replace(SpeedStatus {
        enabled: true,
        scheduled: true,
        overridden: true,
    });
    assert_eq!(
        payload(&frames.recv().await.unwrap(), "speed-mode"),
        json!({"enabled": true, "scheduled": true, "overridden": true}),
    );
    assert_eq!(
        feed.subscribe().0.snapshot.version,
        initial.snapshot.version
    );
    drop(frames);
    pump.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn reconnect_receives_current_speed_mode() {
    let _routes = ROUTES.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let engine = start(&dir);
    let (updates, receiver) = watch::channel(SpeedStatus::default());
    let web = Web::new(WebConfig::default())
        .with_engine(Arc::clone(&engine))
        .with_speed_status(receiver);

    for enabled in [false, true] {
        updates.send_replace(SpeedStatus {
            enabled,
            ..SpeedStatus::default()
        });
        let reply = web.handle(PEER, request()).await.unwrap();
        assert_eq!(reply.status(), StatusCode::OK);
        let mut body = reply.into_body();
        let initial = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert!(payload(&initial, "snapshot").get("snapshot").is_some());
        let speed = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(payload(&speed, "speed-mode")["enabled"], enabled);
    }
    engine.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn stream_sends_toasts_and_periodic_pings_and_exits_when_body_drops() {
    let mut previous = snapshot(2);
    let feed = Arc::new(Feed::new(previous.clone()));
    let (_, subscription) = feed.subscribe();
    let (sender, mut receiver) = mpsc::channel(1);
    let pump = tokio::spawn(stream(subscription, sender, None, None));

    let id = TorrentId(1);
    let mut listed = Snapshot::default();
    listed.torrents.insert(
        id,
        TorrentSnapshot::new(TorrentRow::new(
            id,
            "example".into(),
            PathBuf::new(),
            TorrentState::Paused,
        )),
    );
    let mut removals = RemovalToasts::default();
    removals.messages(&[], &listed);
    let mut budget = ToastBudget::default();
    let same = previous.clone();
    for message in removals.messages(
        &[Alert::TorrentError {
            id,
            code: nt_api::command::CommandErrorCode::Io,
        }],
        &same.snapshot,
    ) {
        budget.send(&feed, &message);
    }
    publish_sample(&feed, &mut previous, same, false, budget);
    assert_eq!(
        payload(&receiver.recv().await.unwrap(), "toast"),
        json!({ "message": "Removing example did not finish cleanly (Io); some files may be left behind", "error": true }),
    );
    advance(KEEPALIVE - Duration::from_secs(1)).await;
    assert!(matches!(
        receiver.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    advance(Duration::from_secs(1)).await;
    assert_eq!(receiver.recv().await.unwrap(), PING);
    advance(KEEPALIVE).await;
    assert_eq!(receiver.recv().await.unwrap(), PING);

    drop(receiver);
    pump.await.unwrap();
    assert_eq!(feed.events.receiver_count(), 0);
}

#[tokio::test]
async fn toast_burst_stays_within_broadcast_capacity_and_is_summarised() {
    let feed = Arc::new(Feed::new(snapshot(0)));
    let (_, mut subscriber) = feed.subscribe();
    let mut budget = ToastBudget::default();
    for n in 0..100 {
        budget.send(&feed, &format!("notice {n}"));
    }
    budget.finish(&feed);
    for n in 0..MAX_TOASTS_PER_TICK {
        let frame = subscriber.next().await.unwrap();
        assert_eq!(payload(&frame, "toast")["message"], format!("notice {n}"));
    }
    let frame = subscriber.next().await.unwrap();
    assert_eq!(
        payload(&frame, "toast")["message"],
        "96 more notices not shown."
    );
    // Four toasts, the summary and the changes frame fit without a lag.
    const { assert!(MAX_TOASTS_PER_TICK + 2 <= CAPACITY) };
}

#[test]
fn tracker_toasts_use_desktop_keys_and_message_format() {
    let id = TorrentId(1);
    let row = TorrentRow::new(
        id,
        "Debian".into(),
        "/downloads".into(),
        TorrentState::Paused,
    );
    let mut current = Snapshot::default();
    current.torrents.insert(id, TorrentSnapshot::new(row));
    let issue = TrackerIssue {
        key: 1,
        origin: "https://example.test:443".into(),
        reason: "passkey invalid".into(),
    };
    current
        .torrents
        .get_mut(&id)
        .unwrap()
        .row
        .tracker_issues
        .push(issue);
    let mut messages = Vec::new();
    tracker_toasts(None, &current, |message| messages.push(message));
    tracker_toasts(Some(&current), &current, |message| messages.push(message));
    let mut cleared = current.clone();
    cleared
        .torrents
        .get_mut(&id)
        .unwrap()
        .row
        .tracker_issues
        .clear();
    tracker_toasts(Some(&current), &cleared, |message| messages.push(message));
    tracker_toasts(Some(&cleared), &current, |message| messages.push(message));
    assert_eq!(
        messages,
        ["Debian — https://example.test:443: passkey invalid"; 2]
    );
}

#[tokio::test]
async fn event_route_requires_authentication() {
    let web = Web::new(WebConfig {
        credentials: Some(Credentials::new("alice", "s3cret")),
        ..WebConfig::default()
    });
    assert!(Web::owns_path(PATH));
    let reply = web.handle(PEER, request()).await.unwrap();
    assert_eq!(reply.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(reply.headers()["cache-control"], "no-store");
}

#[tokio::test]
async fn event_route_starts_with_snapshot_and_releases_client_slots_on_drop() {
    let _routes = ROUTES.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let engine = start(&dir);
    let web = Web::new(WebConfig::default()).with_engine(Arc::clone(&engine));
    let other_web = Web::new(WebConfig::default()).with_engine(Arc::clone(&engine));
    let mut replies = Vec::new();
    for _ in 0..MAX_CLIENTS {
        let mut reply = web.handle(PEER, request()).await.unwrap();
        assert_eq!(reply.status(), StatusCode::OK);
        assert_eq!(reply.headers()[CONTENT_TYPE], "text/event-stream");
        assert_eq!(reply.headers()["cache-control"], "no-store");
        assert_eq!(reply.headers()["x-accel-buffering"], "no");
        assert_eq!(reply.headers()["x-content-type-options"], "nosniff");
        assert!(reply.headers().contains_key("content-security-policy"));
        let initial = reply
            .body_mut()
            .frame()
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        let initial = payload(&initial, "snapshot");
        assert_eq!(initial["snapshot"]["torrents"], json!({}));
        assert_eq!(
            initial["status"],
            serde_json::to_value(engine.status()).unwrap()
        );
        replies.push(reply);
    }
    assert_eq!(
        other_web.handle(PEER, request()).await.unwrap().status(),
        StatusCode::SERVICE_UNAVAILABLE,
    );
    drop(replies.pop());
    assert_eq!(
        other_web.handle(PEER, request()).await.unwrap().status(),
        StatusCode::OK
    );

    drop(replies);
    engine.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn cookie_streams_end_on_logout_expiry_and_eviction() {
    use hyper::header::{AUTHORIZATION, COOKIE};

    let _routes = ROUTES.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let engine = start(&dir);
    let mut web = Web::new(WebConfig {
        credentials: Some(Credentials::new("alice", "s3cret")),
        ..WebConfig::default()
    })
    .with_engine(Arc::clone(&engine));
    web.sessions = Arc::new(Mutex::new(Sessions::new(KEEPALIVE * 2)));

    let new_session = || {
        web.sessions
            .lock()
            .unwrap()
            .start(None, Instant::now())
            .unwrap()
    };
    let open = |req| async {
        let reply = web.handle(PEER, req).await.unwrap();
        assert_eq!(reply.status(), StatusCode::OK);
        let mut body = reply.into_body();
        let initial = body.frame().await.unwrap().unwrap().into_data().unwrap();
        payload(&initial, "snapshot");
        body
    };
    let cookie_request = |id: &str| {
        let mut req = request();
        req.headers_mut()
            .insert(COOKIE, format!("nt_session={id}").parse().unwrap());
        req
    };

    let session = new_session();
    let mut logged_out = open(cookie_request(&session)).await;
    let logout = Request::post("/api/v1/logout")
        .header("x-nt-request", "1")
        .header(COOKIE, format!("nt_session={session}"))
        .body(Full::<Bytes>::default())
        .unwrap();
    assert_eq!(
        web.handle(PEER, logout).await.unwrap().status(),
        StatusCode::NO_CONTENT
    );
    assert!(logged_out.frame().await.is_none());

    let mut basic_request = cookie_request(&session);
    basic_request.headers_mut().insert(
        AUTHORIZATION,
        HeaderValue::from_static("Basic YWxpY2U6czNjcmV0"),
    );
    let mut basic = open(basic_request).await;

    let mut idle = open(cookie_request(&new_session())).await;
    tokio::time::timeout(KEEPALIVE + TICK, async {
        loop {
            let frame = idle.frame().await.unwrap().unwrap().into_data().unwrap();
            if frame == PING {
                break;
            }
        }
    })
    .await
    .expect("a live session receives a keepalive");
    advance(KEEPALIVE).await;
    assert!(
        idle.frame().await.is_none(),
        "a ping must not refresh the session"
    );

    let mut evicted = open(cookie_request(&new_session())).await;
    for _ in 0..64 {
        new_session();
    }
    assert!(evicted.frame().await.is_none());
    assert!(
        basic.frame().await.is_some(),
        "Basic auth does not require a session"
    );
    drop((logged_out, idle, evicted, basic));
    engine.shutdown().await;
}

async fn add_paused(engine: &Engine, save_path: PathBuf, digit: char) -> TorrentId {
    let outcome = engine
        .command(Command::AddMagnet {
            uri: format!("magnet:?xt=urn:btih:{}", digit.to_string().repeat(40)),
            incomplete_path: None,
            save_path,
            paused: true,
            preallocation: None,
            select_files_before_download: false,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap();
    let CommandOutcome::Added { id } = outcome else {
        panic!("expected an accepted magnet");
    };
    id
}

#[tokio::test(start_paused = true)]
async fn ticker_broadcasts_once_and_stops_draining_when_the_last_client_leaves() {
    let dir = tempfile::tempdir().unwrap();
    let engine = start(&dir);
    let hub = Arc::new(Hub::new(Arc::clone(&engine)));
    assert!(hub.active.lock().unwrap().is_none());

    let (first, baseline, mut subscriber) = hub.connect();
    let (last, _, mut second_subscriber) = hub.connect();
    let ticker = hub
        .active
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .ticker
        .abort_handle();
    tokio::task::yield_now().await;

    let downloads = dir.path().join("downloads");
    let id = tokio::task::spawn_blocking({
        // Waiting for the engine's separate runtime must not auto-advance this clock.
        let runtime = tokio::runtime::Handle::current();
        let engine = Arc::clone(&engine);
        let downloads = downloads.clone();
        move || runtime.block_on(add_paused(&engine, downloads, 'a'))
    })
    .await
    .unwrap();
    advance(TICK).await;
    let frame = subscriber.next().await.unwrap();
    assert_eq!(second_subscriber.next().await.unwrap(), frame);
    let update = payload(&frame, "changes");
    assert_eq!(
        update["changes"]["base_version"],
        baseline.snapshot.version.to_string()
    );
    assert!(update["changes"]["torrents"][id.0.to_string()]["added"].is_object());
    assert!(update["status"].is_object());
    assert!(engine.drain_alerts(256).await.is_empty());

    drop(first);
    assert!(!ticker.is_finished());
    drop(last);
    assert!(hub.active.lock().unwrap().is_none());
    let id = add_paused(&engine, downloads, 'b').await;
    advance(TICK * 5).await;
    assert!(ticker.is_finished());
    assert!(engine.drain_alerts(256).await.iter().any(
        |alert| matches!(alert, Alert::TorrentStateChanged { id: changed_id, .. } if *changed_id == id),
    ));
    engine.shutdown().await;
}
