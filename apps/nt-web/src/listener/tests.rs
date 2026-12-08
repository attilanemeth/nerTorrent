use std::net::Ipv4Addr;

use hyper::body::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader, DuplexStream, duplex};
use tokio::time::{advance, timeout};

use super::admission::MAX_UNAUTHENTICATED_PER_KEY;
use super::test_util::{MemoryListener, assert_closed, exchange, read_reply};
use super::*;
use crate::auth::{Credentials, SharedThrottle};
use crate::{WebConfig, response};

#[tokio::test(start_paused = true)]
async fn stalled_response_write_times_out_after_last_progress() {
    let (server, mut client) = duplex(1);
    let mut server = WriteDeadline::new(server);
    // No response data is pending. Quiet connections can stay open indefinitely.
    advance(WRITE_PROGRESS_TIMEOUT * 2).await;
    server.write_all(b"a").await.expect("first write");
    let start = Instant::now();
    let send = tokio::spawn(async move { server.write_all(b"bc").await });

    let almost = WRITE_PROGRESS_TIMEOUT - Duration::from_secs(1);
    tokio::task::yield_now().await;
    advance(almost).await;
    assert!(!send.is_finished());
    assert_eq!(client.read_u8().await.expect("first byte"), b'a');
    tokio::task::yield_now().await;

    let error = timeout(WRITE_PROGRESS_TIMEOUT + Duration::from_secs(1), send)
        .await
        .expect("stalled write deadline")
        .expect("writer task")
        .expect_err("client stopped reading");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert_eq!(start.elapsed(), almost + WRITE_PROGRESS_TIMEOUT);
    assert_eq!(client.read_u8().await.expect("progress byte"), b'b');
}

const REMOTE: IpAddr = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));
const LOCAL: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);
const CHECK: &str = "GET /api/v1/info HTTP/1.1\r\nHost: localhost\r\n\r\n";
const BASIC: &str =
    "GET /api/v1/info HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic YWxpY2U6c2VjcmV0\r\n\r\n";

fn web_listener(credentials: Option<Credentials>) -> MemoryListener {
    listen_web(Web::new(WebConfig {
        credentials,
        ..WebConfig::default()
    }))
}

fn listen_web(web: Web) -> MemoryListener {
    let web = Arc::new(web);
    MemoryListener::start(move |ip, request| {
        let web = Arc::clone(&web);
        async move { web.handle(ip, request).await.expect("web route") }
    })
}

async fn login(client: &mut BufReader<DuplexStream>) -> String {
    let body = r#"{"username":"alice","password":"secret"}"#;
    let login = format!(
        "POST /api/v1/login HTTP/1.1\r\nHost: localhost\r\nX-NT-Request: 1\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let headers = exchange(client, &login).await;
    assert!(headers.starts_with("HTTP/1.1 204"), "{headers}");
    headers
        .lines()
        .find_map(|line| line.strip_prefix("set-cookie: "))
        .and_then(|line| line.split(';').next())
        .expect("session cookie")
        .to_owned()
}

#[tokio::test(start_paused = true)]
async fn unauthenticated_keep_alive_expires_while_authenticated_connection_stays_open() {
    let server = web_listener(Some(Credentials::new("alice", "secret")));
    let mut guest = server.connect(REMOTE).await;
    let mut authenticated = server.connect(REMOTE).await;
    assert!(
        exchange(&mut authenticated, BASIC)
            .await
            .starts_with("HTTP/1.1 200")
    );
    assert!(
        exchange(&mut guest, CHECK)
            .await
            .starts_with("HTTP/1.1 200")
    );
    for _ in 0..4 {
        advance(Duration::from_secs(6)).await;
        exchange(&mut guest, CHECK).await;
        exchange(&mut authenticated, CHECK).await;
    }
    advance(Duration::from_secs(6)).await;
    assert_closed(&mut guest).await;
    exchange(&mut authenticated, BASIC).await;
    server.stop().await;
    assert_closed(&mut authenticated).await;
}

#[tokio::test(start_paused = true)]
async fn age_limit_finishes_the_in_flight_response() {
    let started = Arc::new(Notify::new());
    let finish = Arc::new(Notify::new());
    let server = MemoryListener::start({
        let started = Arc::clone(&started);
        let finish = Arc::clone(&finish);
        move |_, _| {
            let started = Arc::clone(&started);
            let finish = Arc::clone(&finish);
            async move {
                started.notify_one();
                finish.notified().await;
                response(StatusCode::OK, Bytes::from_static(b"finished"))
            }
        }
    });
    let mut client = server.connect(REMOTE).await;
    client
        .write_all(CHECK.as_bytes())
        .await
        .expect("send request");
    started.notified().await;
    advance(Duration::from_secs(30)).await;
    finish.notify_one();
    assert!(read_reply(&mut client).await.starts_with("HTTP/1.1 200"));
    assert_closed(&mut client).await;
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn pre_login_drain_drops_a_stalled_response_and_releases_the_key_quota() {
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let admission = Arc::new(Mutex::new(Admission::default()));
    // Keep every other slot for this key occupied while this connection ages out.
    let _held: Vec<_> = (1..MAX_UNAUTHENTICATED_PER_KEY)
        .map(|_| try_admit(&slots, &admission, REMOTE).expect("pre-login slot"))
        .collect();
    let slot = try_admit(&slots, &admission, REMOTE).expect("last pre-login slot");
    let (_stop, stop_rx) = watch::channel(false);
    let started = Arc::new(Notify::new());
    let (stream, client) = duplex(4096);
    let mut client = BufReader::new(client);
    let connection = tokio::spawn({
        let started = Arc::clone(&started);
        async move {
            serve_connection(stream, REMOTE, &slot, Instant::now(), stop_rx, |_, _| {
                started.notify_one();
                pending::<Reply>()
            })
            .await
        }
    });
    client
        .write_all(CHECK.as_bytes())
        .await
        .expect("send request");
    started.notified().await;
    advance(UNAUTHENTICATED_LIFETIME).await;

    let almost = UNAUTHENTICATED_DRAIN_GRACE - Duration::from_secs(1);
    assert!(timeout(almost, client.read_u8()).await.is_err());
    assert!(try_admit(&slots, &admission, REMOTE).is_none());
    advance(Duration::from_secs(1)).await;

    assert_closed(&mut client).await;
    connection
        .await
        .expect("connection task")
        .expect("clean shutdown");
    assert!(try_admit(&slots, &admission, REMOTE).is_some());
}

#[tokio::test(start_paused = true)]
async fn guests_can_load_assets_on_six_parallel_connections() {
    let server = web_listener(Some(Credentials::new("alice", "secret")));
    let paths = [
        "/",
        "/login.html",
        "/login.js",
        "/style.css",
        "/main.js",
        "/api.js",
    ];
    let mut clients = Vec::new();
    for path in paths {
        let mut client = server.connect(REMOTE).await;
        let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n");
        client
            .write_all(request.as_bytes())
            .await
            .expect("send asset request");
        clients.push(client);
    }
    for (client, path) in clients.iter_mut().zip(paths) {
        assert!(
            read_reply(client).await.starts_with("HTTP/1.1 200"),
            "{path}"
        );
    }
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn authenticated_assets_release_pre_login_slots() {
    for path in ["/", "/main.js"] {
        let server = web_listener(Some(Credentials::new("alice", "secret")));
        let credentials = {
            let mut client = server.connect(REMOTE).await;
            format!("Cookie: {}", login(&mut client).await)
        };
        let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n{credentials}\r\n\r\n");
        let mut clients = Vec::new();
        for _ in 0..=MAX_UNAUTHENTICATED_PER_KEY {
            let mut client = server.connect(REMOTE).await;
            assert!(
                exchange(&mut client, &request)
                    .await
                    .starts_with("HTTP/1.1 200"),
                "{path}"
            );
            clients.push(client);
        }
        server.stop().await;
    }
}

// Public routes ignore Basic credentials, so they cannot be used to test passwords
// against the connection limit without the login throttle seeing it.
#[tokio::test(start_paused = true)]
async fn basic_credentials_on_assets_keep_the_pre_login_slot() {
    let server = web_listener(Some(Credentials::new("alice", "secret")));
    let request =
        "GET /main.js HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic YWxpY2U6c2VjcmV0\r\n\r\n";
    let mut clients = Vec::new();
    for _ in 0..MAX_UNAUTHENTICATED_PER_KEY {
        let mut client = server.connect(REMOTE).await;
        assert!(
            exchange(&mut client, request)
                .await
                .starts_with("HTTP/1.1 200")
        );
        clients.push(client);
    }
    let mut extra = server.connect(REMOTE).await;
    assert_closed(&mut extra).await;
    server.stop().await;
}

async fn asset_auth_does_not_throttle_login(authorization: &str) {
    let throttle = SharedThrottle::default();
    let server = listen_web(Web::with_throttle(
        WebConfig {
            credentials: Some(Credentials::new("alice", "secret")),
            ..WebConfig::default()
        },
        Arc::clone(&throttle),
    ));
    let mut client = server.connect(REMOTE).await;
    let request = format!(
        "GET /main.js HTTP/1.1\r\nHost: localhost\r\nAuthorization: {authorization}\r\n\r\n"
    );
    for _ in 0..10 {
        assert!(
            exchange(&mut client, &request)
                .await
                .starts_with("HTTP/1.1 200")
        );
    }
    login(&mut client).await;
    assert!(throttle.lock().expect("login throttle").is_empty());
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn foreign_authorization_on_assets_does_not_throttle_login() {
    asset_auth_does_not_throttle_login("Bearer proxy-token").await;
}

#[tokio::test(start_paused = true)]
async fn wrong_basic_credentials_on_assets_do_not_throttle_login() {
    asset_auth_does_not_throttle_login("Basic YWxpY2U6d3Jvbmc=").await;
}

#[tokio::test(start_paused = true)]
async fn assets_without_a_pre_login_slot_do_not_refresh_the_session() {
    let server = listen_web(Web::new(WebConfig {
        credentials: Some(Credentials::new("alice", "secret")),
        session_idle_days: 1,
        ..WebConfig::default()
    }));
    let cookie = login(&mut server.connect(LOCAL).await).await;
    let half_day = Duration::from_secs(crate::SECONDS_PER_DAY / 2);
    advance(half_day).await;

    let request = format!("GET /main.js HTTP/1.1\r\nHost: localhost\r\nCookie: {cookie}\r\n\r\n");
    let mut loopback = server.connect(LOCAL).await;
    let mut authenticated_remote = server.connect(REMOTE).await;
    exchange(&mut authenticated_remote, BASIC).await;
    for client in [&mut loopback, &mut authenticated_remote] {
        assert!(exchange(client, &request).await.starts_with("HTTP/1.1 200"));
    }

    advance(half_day).await;
    let request =
        format!("GET /api/v1/torrents HTTP/1.1\r\nHost: localhost\r\nCookie: {cookie}\r\n\r\n");
    let mut client = server.connect(LOCAL).await;
    assert!(
        exchange(&mut client, &request)
            .await
            .starts_with("HTTP/1.1 401")
    );
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn request_limit_finishes_the_32nd_response_and_skips_pipelined_requests() {
    let server = web_listener(Some(Credentials::new("alice", "secret")));
    let mut guest = server.connect(REMOTE).await;
    guest
        .write_all(CHECK.repeat(33).as_bytes())
        .await
        .expect("send pipeline");
    for _ in 0..32 {
        assert!(read_reply(&mut guest).await.starts_with("HTTP/1.1 200"));
    }
    assert_closed(&mut guest).await;

    let mut authenticated = server.connect(REMOTE).await;
    for _ in 0..31 {
        exchange(&mut authenticated, CHECK).await;
    }
    exchange(&mut authenticated, BASIC).await;
    for _ in 0..33 {
        exchange(&mut authenticated, CHECK).await;
    }
    for _ in 0..2 {
        advance(UNAUTHENTICATED_DRAIN_GRACE / 2 + Duration::from_secs(1)).await;
        exchange(&mut authenticated, CHECK).await;
    }
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn request_limit_drops_a_stalled_32nd_handler_after_its_drain_grace() {
    let started = Arc::new(Notify::new());
    let server = MemoryListener::start({
        let started = Arc::clone(&started);
        move |_, request| {
            let started = Arc::clone(&started);
            async move {
                if request.uri().path() == "/hold" {
                    started.notify_one();
                    return pending::<Reply>().await;
                }
                response(StatusCode::OK, Bytes::new())
            }
        }
    });
    let mut client = server.connect(REMOTE).await;
    for _ in 1..UNAUTHENTICATED_REQUESTS {
        exchange(&mut client, CHECK).await;
    }
    client
        .write_all(b"GET /hold HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .expect("send final request");
    started.notified().await;

    let received_at = Instant::now();
    let almost = UNAUTHENTICATED_DRAIN_GRACE - Duration::from_secs(1);
    assert!(timeout(almost, client.read_u8()).await.is_err());
    assert_eq!(
        timeout(Duration::from_secs(2), client.read(&mut [0]))
            .await
            .expect("request-limit drain deadline")
            .expect("closed stream"),
        0
    );
    assert_eq!(received_at.elapsed(), UNAUTHENTICATED_DRAIN_GRACE);
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn login_credentials_and_session_cookie_release_pre_login_slots() {
    let server = web_listener(Some(Credentials::new("alice", "secret")));
    let mut connections = Vec::new();
    for _ in 0..MAX_UNAUTHENTICATED_PER_KEY {
        let mut client = server.connect(REMOTE).await;
        exchange(&mut client, CHECK).await;
        connections.push(client);
    }
    let mut rejected = server.connect(REMOTE).await;
    assert_closed(&mut rejected).await;

    let cookie = login(&mut connections[0]).await;

    let mut with_cookie = server.connect(REMOTE).await;
    let request =
        format!("GET /api/v1/info HTTP/1.1\r\nHost: localhost\r\nCookie: {cookie}\r\n\r\n");
    exchange(&mut with_cookie, &request).await;
    let mut next = server.connect(REMOTE).await;
    exchange(&mut next, CHECK).await;
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn remote_capacity_leaves_eight_loopback_slots() {
    let server = web_listener(None);
    let mut held = Vec::new();
    for (host, count) in [(1, 16), (2, 16), (3, 16), (4, 8)] {
        for _ in 0..count {
            let mut client = server.connect(Ipv4Addr::new(192, 0, 2, host).into()).await;
            exchange(&mut client, CHECK).await;
            held.push(client);
        }
    }
    let mut rejected = server.connect(Ipv4Addr::new(192, 0, 2, 5).into()).await;
    assert_closed(&mut rejected).await;
    for _ in 0..8 {
        let mut client = server.connect(LOCAL).await;
        exchange(&mut client, CHECK).await;
        held.push(client);
    }
    server.stop().await;
    for mut client in held {
        assert_closed(&mut client).await;
    }
}

#[tokio::test(start_paused = true)]
async fn full_listener_drops_new_streams_and_recovers() {
    let server = web_listener(None);
    let mut held = Vec::new();
    for _ in 0..64 {
        let mut client = server.connect(LOCAL).await;
        exchange(&mut client, CHECK).await;
        held.push(client);
    }
    let mut overflow = server.connect(LOCAL).await;
    assert_closed(&mut overflow).await;
    let mut client = held.pop().expect("held slot");
    client.shutdown().await.expect("close request stream");
    assert_closed(&mut client).await;
    let mut next = server.connect(LOCAL).await;
    exchange(&mut next, CHECK).await;
    server.stop().await;
}
