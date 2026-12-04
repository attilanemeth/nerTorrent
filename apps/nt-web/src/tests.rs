use std::collections::VecDeque;
use std::convert::Infallible;
use std::net::Ipv4Addr;
use std::pin::Pin;
use std::task::{Context, Poll};

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use http_body_util::BodyExt;
use hyper::body::Frame;
use hyper::header::{CONTENT_LENGTH, COOKIE, ETAG, IF_NONE_MATCH, ORIGIN, WWW_AUTHENTICATE};
use serde_json::Value;

use super::*;
use crate::request::{BODY_READ_TIMEOUT, read_body};
use ntops::MAX_TORRENT_BYTES;

const PEER: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);
const OTHER: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2));
const LOGIN: &str = "/api/v1/login";
const LOGOUT: &str = "/api/v1/logout";
const INFO: &str = "/api/v1/info";
const VALID: &str = r#"{"username":"alice","password":"s3cret"}"#;
const INVALID: &str = r#"{"username":"alice","password":"wrong"}"#;
const TEST_CSP: &str = "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; \
                        connect-src 'self'; font-src 'self'; frame-ancestors 'none'; base-uri 'none'; \
                        form-action 'self'";

fn config() -> WebConfig {
    WebConfig {
        credentials: Some(Credentials::new("alice", "s3cret")),
        ..WebConfig::default()
    }
}

fn get(path: &str) -> Request<Full<Bytes>> {
    Request::builder()
        .uri(path)
        .header(HOST, "localhost:9091")
        .body(Full::default())
        .unwrap()
}

fn post<B>(path: &str, body: B) -> Request<B> {
    Request::builder()
        .method(Method::POST)
        .uri(path)
        .header(HOST, "localhost:9091")
        .header("X-NT-Request", "1")
        .body(body)
        .unwrap()
}

fn login(body: &'static str) -> Request<Full<Bytes>> {
    post(LOGIN, Full::new(Bytes::from_static(body.as_bytes())))
}

fn basic(user: &str, password: &str) -> HeaderValue {
    HeaderValue::from_str(&format!(
        "Basic {}",
        STANDARD.encode(format!("{user}:{password}"))
    ))
    .unwrap()
}

fn with_cookie<B>(mut req: Request<B>, cookie: &str) -> Request<B> {
    req.headers_mut()
        .insert(COOKIE, HeaderValue::from_str(cookie).unwrap());
    req
}

fn assert_headers(reply: &Reply, cache: &str) {
    assert_eq!(reply.headers()[CONTENT_SECURITY_POLICY], TEST_CSP);
    assert_eq!(reply.headers()[X_CONTENT_TYPE_OPTIONS], "nosniff");
    assert_eq!(reply.headers()[REFERRER_POLICY], "no-referrer");
    assert_eq!(reply.headers()[CACHE_CONTROL], cache);
    assert!(!reply.headers().contains_key("access-control-allow-origin"));
}

#[tokio::test]
async fn torrent_preview_validates_uploads_without_needing_a_running_engine() {
    const PREVIEW: &str = "/api/v1/torrents/preview";
    let web = Web::new(config());
    let request = |bytes| {
        let mut req = post(PREVIEW, Full::new(Bytes::from_static(bytes)));
        req.headers_mut().insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/x-bittorrent"),
        );
        req
    };
    let denied = web.handle(PEER, request(b"invalid")).await.unwrap();
    assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
    let cookie = issued_cookie(&web).await;
    let mut missing_csrf = with_cookie(request(b"invalid"), &cookie);
    missing_csrf.headers_mut().remove("X-NT-Request");
    assert_eq!(
        web.handle(PEER, missing_csrf).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );

    let metainfo = b"d4:infod5:filesld6:lengthi2e4:pathl5:a.txteed4:attr1:p6:lengthi1e4:pathl4:.pad1:1eed6:lengthi4e4:pathl3:sub5:b.txteee4:name4:pack12:piece lengthi16384e6:pieces20:abcdefghijklmnopqrstee";
    let reply = web
        .handle(PEER, with_cookie(request(metainfo), &cookie))
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    let value: Value = serde_json::from_slice(&body(reply).await).unwrap();
    assert_eq!(value["name"], "pack");
    assert_eq!(value["total_size"], 6);
    assert_eq!(value["info_hash"].as_str().unwrap().len(), 40);
    assert_eq!(
        value["files"],
        serde_json::json!([
            {"index": "0", "path": ["pack", "a.txt"], "size": 2},
            {"index": "2", "path": ["pack", "sub", "b.txt"], "size": 4}
        ])
    );

    let invalid = web
        .handle(PEER, with_cookie(request(b"invalid"), &cookie))
        .await
        .unwrap();
    assert_eq!(invalid.status(), StatusCode::UNPROCESSABLE_ENTITY);

    let mut oversized = with_cookie(request(b""), &cookie);
    oversized
        .headers_mut()
        .insert(CONTENT_LENGTH, (MAX_TORRENT_BYTES + 1).into());
    assert_eq!(
        web.handle(PEER, oversized).await.unwrap().status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );
}

async fn body(reply: Reply) -> Bytes {
    reply.into_body().collect().await.unwrap().to_bytes()
}

async fn read_info(web: &Web, request: Request<Full<Bytes>>) -> Value {
    let reply = web.handle(PEER, request).await.unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    assert_headers(&reply, "no-store");
    assert_eq!(
        reply.headers()[CONTENT_TYPE],
        "application/json; charset=utf-8"
    );
    serde_json::from_slice(&body(reply).await).unwrap()
}

async fn issued_cookie(web: &Web) -> String {
    let reply = web.handle(PEER, login(VALID)).await.unwrap();
    assert_eq!(reply.status(), StatusCode::NO_CONTENT);
    reply.headers()[SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn static_assets_and_conditional_requests() {
    let web = Web::new(config());
    for (path, mime, content) in [
        (
            "/",
            "text/html; charset=utf-8",
            include_bytes!("../../../ui/index.html").as_slice(),
        ),
        (
            "/login",
            "text/html; charset=utf-8",
            include_bytes!("../../../ui/login.html").as_slice(),
        ),
        (
            "/style.css",
            "text/css; charset=utf-8",
            include_bytes!("../../../ui/style.css").as_slice(),
        ),
        (
            "/login.js",
            "text/javascript; charset=utf-8",
            include_bytes!("../../../ui/login.js").as_slice(),
        ),
        (
            "/favicon.ico",
            "image/png",
            include_bytes!("../../nertorrent-desktop/icons/32x32.png").as_slice(),
        ),
    ] {
        assert!(Web::owns_path(path));
        let reply = web.handle(PEER, get(path)).await.unwrap();
        assert_eq!(reply.status(), StatusCode::OK);
        assert_headers(&reply, "no-cache");
        assert_eq!(reply.headers()[CONTENT_TYPE], mime);
        let etag = reply.headers()[ETAG].clone();
        assert_eq!(body(reply).await, content);
        for tag in [
            etag.to_str().unwrap().to_owned(),
            format!("\"other\", W/{}", etag.to_str().unwrap()),
            "*".to_owned(),
        ] {
            let mut req = get(path);
            req.headers_mut()
                .insert(IF_NONE_MATCH, HeaderValue::from_str(&tag).unwrap());
            let reply = web.handle(PEER, req).await.unwrap();
            assert_eq!(reply.status(), StatusCode::NOT_MODIFIED);
            assert_headers(&reply, "no-cache");
            assert_eq!(reply.headers()[ETAG], etag);
            assert!(body(reply).await.is_empty());
        }
        let mut req = get(path);
        req.headers_mut()
            .insert(IF_NONE_MATCH, HeaderValue::from_static("\"stale\""));
        assert_eq!(
            web.handle(PEER, req).await.unwrap().status(),
            StatusCode::OK
        );
    }
}

#[tokio::test]
async fn routes_leave_unowned_paths_to_the_caller() {
    let web = Web::new(WebConfig::default());
    for path in [
        "/transmission/rpc",
        "/api/v1/unknown",
        "/missing",
        "/tests/csp.test.mjs",
        "/%2e%2e/Cargo.toml",
    ] {
        assert!(!Web::owns_path(path));
        assert!(web.handle(PEER, get(path)).await.is_none(), "{path}");
        assert!(
            web.handle(PEER, post(path, Full::<Bytes>::default()))
                .await
                .is_none(),
            "{path}"
        );
    }
    let reply = web
        .handle(PEER, post(INFO, Full::<Bytes>::default()))
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(reply.headers()[ALLOW], "GET");
    assert_headers(&reply, "no-store");
}

#[tokio::test]
async fn info_and_auth_helper_accept_cookie_or_basic() {
    let web = Web::new(config());
    assert_eq!(
        read_info(&web, get(INFO)).await,
        json!({
            "version": env!("CARGO_PKG_VERSION"), "platform": std::env::consts::OS,
            "caps": { "nativeDialogs": false, "reveal": false, "createTorrent": false, "appSettings": false, "localPaths": false },
            "auth_required": true, "logged_in": false, "update": null,
        })
    );
    let mut req = with_cookie(get(INFO), "nt_session=invalid");
    req.headers_mut()
        .insert(AUTHORIZATION, basic("alice", "s3cret"));
    assert!(web.is_authenticated(PEER, req.headers()).await);
    assert_eq!(read_info(&web, req).await["logged_in"], true);

    let cookie = issued_cookie(&web).await;
    let mut req = with_cookie(get(INFO), &format!("other=1; {cookie}; another=2"));
    req.headers_mut()
        .insert(AUTHORIZATION, basic("alice", "wrong"));
    assert!(web.is_authenticated(PEER, req.headers()).await);
    assert_eq!(read_info(&web, req).await["logged_in"], true);
    let wrong_name = with_cookie(get(INFO), &format!("other_{cookie}"));
    assert!(!web.is_authenticated(PEER, wrong_name.headers()).await);
    let restarted = Web::new(config());
    assert!(
        !restarted
            .is_authenticated(PEER, with_cookie(get(INFO), &cookie).headers())
            .await
    );
}

#[tokio::test]
async fn info_only_serves_release_metadata_to_authenticated_clients() {
    let (updates, receiver) = watch::channel(None);
    let web = Web::new(config()).with_release_updates(Some(receiver));
    let cookie = issued_cookie(&web).await;
    assert!(read_info(&web, with_cookie(get(INFO), &cookie)).await["update"].is_null());
    updates.send_replace(Some(AvailableUpdate {
        version: "1.2.3".into(),
        url: "https://github.com/example/project/releases/tag/v1.2.3".into(),
    }));
    assert!(read_info(&web, get(INFO)).await["update"].is_null());
    assert_eq!(
        read_info(&web, with_cookie(get(INFO), &cookie)).await["update"],
        json!({"version": "1.2.3", "url": "https://github.com/example/project/releases/tag/v1.2.3"})
    );
}

#[tokio::test]
async fn hashed_credentials_work_for_basic_auth_and_cookie_login() {
    let hash = tokio::task::spawn_blocking(|| auth::PasswordHash::new("s3cret"))
        .await
        .unwrap()
        .unwrap();
    let web = Web::new(WebConfig {
        credentials: Some(Credentials::from_hash("alice", hash)),
        ..WebConfig::default()
    });
    let mut request = get(INFO);
    request
        .headers_mut()
        .insert(AUTHORIZATION, basic("alice", "s3cret"));
    assert_eq!(read_info(&web, request).await["logged_in"], true);
    assert_eq!(
        web.handle(PEER, login(INVALID)).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    let cookie = issued_cookie(&web).await;
    assert_eq!(
        read_info(&web, with_cookie(get(INFO), &cookie)).await["logged_in"],
        true
    );
}

#[tokio::test]
async fn login_cookies_and_logout() {
    for secure_cookie in [false, true] {
        let web = Web::new(WebConfig {
            secure_cookie,
            ..config()
        });
        let mut req = login(VALID);
        req.headers_mut()
            .insert(ORIGIN, HeaderValue::from_static("https://localhost:9091"));
        let reply = web.handle(PEER, req).await.unwrap();
        assert_eq!(reply.status(), StatusCode::NO_CONTENT);
        assert_headers(&reply, "no-store");
        assert!(reply.headers()[SET_COOKIE].is_sensitive());
        let cookie = reply.headers()[SET_COOKIE].to_str().unwrap();
        let (pair, attrs) = cookie.split_once(';').unwrap();
        let token = pair.strip_prefix("nt_session=").unwrap();
        assert_eq!(URL_SAFE_NO_PAD.decode(token).unwrap().len(), 32);
        let secure = if secure_cookie { "; Secure" } else { "" };
        assert_eq!(attrs, format!(" HttpOnly; SameSite=Strict; Path=/{secure}"));
        let pair = pair.to_owned();
        assert!(body(reply).await.is_empty());
        let other = issued_cookie(&web).await;
        assert_ne!(pair, other);

        let logout = || with_cookie(post(LOGOUT, Full::<Bytes>::default()), &pair);
        let mut invalid = logout();
        invalid.headers_mut().remove("x-nt-request");
        let reply = web.handle(PEER, invalid).await.unwrap();
        assert_eq!(reply.status(), StatusCode::FORBIDDEN);
        assert!(
            web.is_authenticated(PEER, with_cookie(get(INFO), &pair).headers())
                .await
        );

        let reply = web.handle(PEER, logout()).await.unwrap();
        assert_eq!(reply.status(), StatusCode::NO_CONTENT);
        assert_headers(&reply, "no-store");
        assert_eq!(
            reply.headers()[SET_COOKIE],
            format!("nt_session=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0{secure}")
        );
        assert!(body(reply).await.is_empty());
        assert!(
            !web.is_authenticated(PEER, with_cookie(get(INFO), &pair).headers())
                .await
        );
        assert!(
            web.is_authenticated(PEER, with_cookie(get(INFO), &other).headers())
                .await
        );
        assert_eq!(
            web.handle(PEER, logout()).await.unwrap().status(),
            StatusCode::NO_CONTENT
        );
    }
}

#[tokio::test(start_paused = true)]
async fn oldest_created_session_is_evicted_even_with_equal_times() {
    let web = Web::new(config());
    let mut cookies = Vec::new();
    for _ in 0..64 {
        cookies.push(issued_cookie(&web).await);
    }
    let valid = |cookie: &str| {
        let request = with_cookie(get(INFO), cookie);
        let web = &web;
        async move { web.is_authenticated(PEER, request.headers()).await }
    };
    assert!(valid(&cookies[0]).await);
    let last = issued_cookie(&web).await;
    assert!(!valid(&cookies[0]).await);
    for cookie in &cookies[1..] {
        assert!(valid(cookie).await);
    }
    assert!(valid(&last).await);
}

#[tokio::test(start_paused = true)]
async fn session_use_refreshes_the_configured_idle_deadline() {
    let day = Duration::from_secs(86_400);
    assert_eq!(WebConfig::default().session_idle_days, 7);
    let web = Web::new(WebConfig {
        session_idle_days: 2,
        ..config()
    });
    let unused = issued_cookie(&web).await;
    let cookie = issued_cookie(&web).await;
    let req = |cookie| with_cookie(get(INFO), cookie);
    tokio::time::advance(day).await;
    assert_eq!(read_info(&web, req(&cookie)).await["logged_in"], true);
    tokio::time::advance(day).await;
    assert_eq!(read_info(&web, req(&unused)).await["logged_in"], false);
    tokio::time::advance(day).await;
    assert_eq!(read_info(&web, req(&cookie)).await["logged_in"], false);
}

#[tokio::test]
async fn disabled_auth_uses_host_guard_on_every_owned_path() {
    let web = Web::new(WebConfig {
        credentials: Some(Credentials::new("alice", "")),
        host_whitelist: vec!["nas.lan".to_owned()],
        ..WebConfig::default()
    });
    let info = read_info(&web, get(INFO)).await;
    assert_eq!(info["auth_required"], false);
    assert_eq!(info["logged_in"], true);
    for req in [
        get("/"),
        get("/login"),
        get("/style.css"),
        get("/favicon.ico"),
        get(INFO),
        login(VALID),
        post(LOGOUT, Full::default()),
    ] {
        let mut req = req;
        req.headers_mut()
            .insert(HOST, HeaderValue::from_static("evil.example"));
        let reply = web.handle(PEER, req).await.unwrap();
        assert_eq!(reply.status(), StatusCode::MISDIRECTED_REQUEST);
        assert_headers(&reply, "no-store");
    }
    for host in ["NAS.lan:9091", "127.0.0.1:9091", "[::1]:9091"] {
        let mut req = get("/");
        req.headers_mut()
            .insert(HOST, HeaderValue::from_str(host).unwrap());
        assert_eq!(
            web.handle(PEER, req).await.unwrap().status(),
            StatusCode::OK
        );
    }
    let mut req = get("/");
    req.headers_mut()
        .insert(HOST, HeaderValue::from_static("example.com"));
    assert_eq!(
        Web::new(config()).handle(PEER, req).await.unwrap().status(),
        StatusCode::OK
    );
}

#[test]
fn csrf_checks_header_origin_host_and_port() {
    let mut headers = HeaderMap::new();
    assert!(csrf_allowed(&Method::GET, &headers));
    for method in [
        Method::POST,
        Method::PUT,
        Method::DELETE,
        Method::HEAD,
        Method::OPTIONS,
    ] {
        assert!(!csrf_allowed(&method, &headers));
    }
    headers.insert("x-nt-request", HeaderValue::from_static("0"));
    assert!(!csrf_allowed(&Method::POST, &headers));
    headers.insert("x-nt-request", HeaderValue::from_static("1"));
    assert!(csrf_allowed(&Method::POST, &headers));
    headers.insert(HOST, HeaderValue::from_static("localhost:9091"));
    for origin in ["http://localhost:9091", "https://LOCALHOST:9091"] {
        headers.insert(ORIGIN, HeaderValue::from_static(origin));
        assert!(csrf_allowed(&Method::POST, &headers), "{origin}");
    }
    for origin in [
        "null",
        "http://localhost",
        "http://evil.example:9091",
        "http://localhost:9092",
        "http://user@localhost:9091",
        "http://localhost:9091/path",
        "ftp://localhost:9091",
        "http://localhost:9091, http://evil.example",
    ] {
        headers.insert(ORIGIN, HeaderValue::from_static(origin));
        assert!(!csrf_allowed(&Method::POST, &headers), "{origin}");
        assert!(!csrf_allowed(&Method::GET, &headers), "{origin}");
    }
    headers.insert(HOST, HeaderValue::from_static("[::1]:9091"));
    headers.insert(ORIGIN, HeaderValue::from_static("http://[::1]:9091"));
    assert!(csrf_allowed(&Method::POST, &headers));
    for name in ["x-nt-request", "origin", "host"] {
        let mut duplicate = headers.clone();
        duplicate.append(name, headers[name].clone());
        assert!(!csrf_allowed(&Method::POST, &duplicate), "{name}");
    }
    headers.remove(HOST);
    assert!(!csrf_allowed(&Method::POST, &headers));
}

#[tokio::test]
async fn login_rejects_cross_origin_requests_and_preflights() {
    let web = Web::new(config());
    let mut req = login(VALID);
    req.headers_mut().insert(
        ORIGIN,
        HeaderValue::from_static("https://evil.example:9091"),
    );
    let reply = web.handle(PEER, req).await.unwrap();
    assert_eq!(reply.status(), StatusCode::FORBIDDEN);
    assert_headers(&reply, "no-store");
    assert!(!reply.headers().contains_key(SET_COOKIE));
    let mut req = get(LOGIN);
    *req.method_mut() = Method::OPTIONS;
    req.headers_mut().insert(
        "access-control-request-method",
        HeaderValue::from_static("POST"),
    );
    let reply = web.handle(PEER, req).await.unwrap();
    assert_eq!(reply.status(), StatusCode::FORBIDDEN);
    assert_headers(&reply, "no-store");
    assert!(!reply.headers().contains_key("access-control-allow-headers"));
}

#[tokio::test(start_paused = true)]
async fn login_and_basic_share_the_injected_per_peer_throttle() {
    let throttle = SharedThrottle::default();
    let web = Web::with_throttle(config(), throttle.clone());
    let now = Instant::now().into_std();
    // Failures recorded through the RPC's throttle also constrain browser logins.
    for _ in 0..4 {
        throttle.lock().unwrap().record_failure(PEER, now);
    }
    let mut info = get(INFO);
    info.headers_mut()
        .insert(AUTHORIZATION, basic("alice", "wrong"));
    assert_eq!(read_info(&web, info).await["logged_in"], false);
    for _ in 0..5 {
        let reply = web.handle(PEER, login(INVALID)).await.unwrap();
        assert_eq!(reply.status(), StatusCode::UNAUTHORIZED);
        assert!(!reply.headers().contains_key(WWW_AUTHENTICATE));
        assert_headers(&reply, "no-store");
        assert_eq!(
            serde_json::from_slice::<Value>(&body(reply).await).unwrap(),
            json!({"error": "Invalid username or password."})
        );
    }
    assert!(throttle.lock().unwrap().is_blocked(PEER, now));
    assert_eq!(
        web.handle(PEER, login(VALID)).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    let mut info = get(INFO);
    info.headers_mut()
        .insert(AUTHORIZATION, basic("alice", "s3cret"));
    assert_eq!(read_info(&web, info).await["logged_in"], false);
    assert_eq!(
        web.handle(OTHER, login(VALID)).await.unwrap().status(),
        StatusCode::NO_CONTENT
    );
    tokio::time::advance(Duration::from_secs(60)).await;
    assert_eq!(
        web.handle(PEER, login(VALID)).await.unwrap().status(),
        StatusCode::NO_CONTENT
    );
}

struct Frames(VecDeque<Bytes>);

impl Body for Frames {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        Poll::Ready(self.0.pop_front().map(|bytes| Ok(Frame::data(bytes))))
    }
}

struct Unpolled;

impl Body for Unpolled {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        panic!("oversized request body was polled");
    }
}

#[tokio::test]
async fn torrent_limit_checked_before_polling_and_across_frames() {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_LENGTH, (MAX_TORRENT_BYTES + 1).into());
    let too_large = "Torrent body exceeds 32 MiB.";
    assert_eq!(
        read_body(
            &headers,
            Unpolled,
            MAX_TORRENT_BYTES,
            too_large,
            BODY_READ_TIMEOUT
        )
        .await,
        Err((StatusCode::PAYLOAD_TOO_LARGE, too_large))
    );

    headers.remove(CONTENT_LENGTH);
    let mib = Bytes::from(vec![0; MAX_TORRENT_BYTES / 32]);
    let frames = Frames(VecDeque::from(vec![mib; 33]));
    assert_eq!(
        read_body(
            &headers,
            frames,
            MAX_TORRENT_BYTES,
            too_large,
            BODY_READ_TIMEOUT
        )
        .await,
        Err((StatusCode::PAYLOAD_TOO_LARGE, too_large))
    );
}

#[tokio::test]
async fn login_limit_checked_before_polling_and_across_frames() {
    let web = Web::new(config());
    for len in [
        (MAX_LOGIN_BYTES + 1).to_string(),
        "99999999999999999999999999".to_owned(),
    ] {
        let mut req = post(LOGIN, Unpolled);
        req.headers_mut()
            .insert(CONTENT_LENGTH, HeaderValue::from_str(&len).unwrap());
        let reply = web.handle(PEER, req).await.unwrap();
        assert_eq!(reply.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_headers(&reply, "no-store");
    }
    for len in [None, Some("1")] {
        let frames = Frames(
            [
                Bytes::from(vec![b' '; MAX_LOGIN_BYTES]),
                Bytes::from_static(b" "),
            ]
            .into(),
        );
        let mut req = post(LOGIN, frames);
        if let Some(len) = len {
            req.headers_mut()
                .insert(CONTENT_LENGTH, HeaderValue::from_static(len));
        }
        let reply = web.handle(PEER, req).await.unwrap();
        assert_eq!(reply.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_headers(&reply, "no-store");
    }
    let frames = Frames(
        [
            Bytes::from(vec![b' '; MAX_LOGIN_BYTES - VALID.len()]),
            Bytes::from_static(VALID.as_bytes()),
        ]
        .into(),
    );
    let reply = web.handle(PEER, post(LOGIN, frames)).await.unwrap();
    assert_eq!(reply.status(), StatusCode::NO_CONTENT);
}

#[tokio::test(start_paused = true)]
async fn login_body_deadline_is_ten_seconds() {
    struct Stalled;

    impl Body for Stalled {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
            Poll::Pending
        }
    }

    let web = Web::new(config());
    let start = Instant::now();
    let reply = web.handle(PEER, post(LOGIN, Stalled)).await.unwrap();
    assert_eq!(reply.status(), StatusCode::REQUEST_TIMEOUT);
    assert_eq!(start.elapsed(), Duration::from_secs(10));
}

#[tokio::test]
async fn body_reader_releases_each_tiny_frame_before_polling_the_next() {
    struct TinyFrames {
        left: usize,
        owner: Arc<[u8]>,
    }

    impl Body for TinyFrames {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
            assert_eq!(Arc::strong_count(&self.owner), 1, "previous frame retained");
            if self.left == 0 {
                return Poll::Ready(None);
            }
            self.left -= 1;
            Poll::Ready(Some(Ok(Frame::data(Bytes::from_owner(Arc::clone(
                &self.owner,
            ))))))
        }
    }

    let body = TinyFrames {
        left: 4097,
        owner: Arc::from(&b"x"[..]),
    };
    let result = read_body(
        &HeaderMap::new(),
        body,
        4097,
        "too large",
        BODY_READ_TIMEOUT,
    )
    .await
    .unwrap();
    assert_eq!(result, vec![b'x'; 4097]);
    assert_eq!(result.capacity(), 4097);
}

#[tokio::test]
async fn login_requires_well_formed_typed_json() {
    let web = Web::new(config());
    for input in [
        "{",
        "",
        r#"["alice","s3cret"]"#,
        r#"{"username":"alice"}"#,
        r#"{"username":3,"password":"x"}"#,
        r#"{"username":"alice","password":"wrong","password":"s3cret"}"#,
        r#"{"username":"alice","password":"s3cret","extra":null}"#,
    ] {
        let reply = web.handle(PEER, login(input)).await.unwrap();
        assert_eq!(reply.status(), StatusCode::BAD_REQUEST);
        assert_headers(&reply, "no-store");
        assert!(!reply.headers().contains_key(SET_COOKIE));
    }
}
