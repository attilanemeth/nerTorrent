//! The HTTP listener, embedded web service and Transmission RPC transport.
//!
//! Order of checks, as in Transmission: path and method, failure throttle, host guard (only
//! without auth), auth, session id, body, JSON. See `docs/DAEMON.md` §4.

use std::future::Future;
use std::io;
use std::net::IpAddr;
use std::sync::{Arc, PoisonError};
use std::time::{Duration, Instant};

use http_body_util::{BodyExt, Full, LengthLimitError};
use hyper::body::{Body, Bytes};
use hyper::header::{
    AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, HOST, HeaderValue, WWW_AUTHENTICATE,
};
use hyper::{Method, Request, Response, StatusCode};
use ntweb::auth::SharedThrottle;
pub use ntweb::auth::{Credentials, Throttle, ct_eq, host_allowed, new_session_id, parse_basic};
use ntweb::{AvailableUpdate, Web, WebBody, WebConfig, collect_body, mark_authenticated};
pub use ntweb::{HEADER_READ_TIMEOUT, MAX_CONNECTIONS, SHUTDOWN_GRACE};
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::config::Config;
use crate::rpc::Rpc;
use crate::web::Host;

/// Largest request body (base64 `.torrent` files); more is answered with 413.
pub const MAX_BODY_BYTES: usize = 32 * 1024 * 1024;
/// How long a client may take to send the request body.
pub const BODY_READ_TIMEOUT: Duration = Duration::from_secs(60);
/// The header that carries the session id, in both directions.
pub const SESSION_ID_HEADER: &str = "X-Transmission-Session-Id";

/// What `HttpState` needs from the config.
#[derive(Debug, Clone)]
pub struct HttpConfig {
    /// Accepted request paths.
    pub paths: Vec<String>,
    /// Basic auth credentials; `None` switches auth (and enables the host guard).
    pub credentials: Option<Credentials>,
    /// Extra `Host` names allowed when auth is off.
    pub host_whitelist: Vec<String>,
}

impl HttpConfig {
    /// Builds the HTTP settings from a validated config.
    #[must_use]
    pub fn from_config(config: &Config) -> Self {
        Self {
            paths: if config.rpc.enabled {
                rpc_paths(&config.rpc.path)
            } else {
                Vec::new()
            },
            credentials: config
                .auth_enabled()
                .then(|| Credentials::new(&config.rpc.username, &config.rpc.password)),
            host_whitelist: config.rpc.host_whitelist.clone(),
        }
    }
}

/// The configured path, the same with a trailing slash, and `/rpc`.
#[must_use]
pub fn rpc_paths(path: &str) -> Vec<String> {
    let base = path.trim_end_matches('/');
    let mut paths = vec![base.to_owned(), format!("{base}/"), "/rpc".to_owned()];
    paths.sort();
    paths.dedup();
    paths
}

/// Shared state of the server: the RPC endpoint, the security settings, the session id
/// (fixed for the process lifetime) and the throttle.
#[derive(Debug)]
pub struct HttpState {
    rpc: Rpc,
    web: Option<Web>,
    config: HttpConfig,
    session_id: String,
    throttle: SharedThrottle,
}

impl HttpState {
    /// Mounts the configured services with a shared failure throttle.
    #[must_use]
    pub fn from_config(rpc: Rpc, config: &Config) -> Arc<Self> {
        Self::with_release_updates(rpc, config, None)
    }

    /// Mounts the services and forwards the daemon's release state to the web service.
    #[must_use]
    pub fn with_release_updates(
        rpc: Rpc,
        config: &Config,
        updates: Option<watch::Receiver<Option<AvailableUpdate>>>,
    ) -> Arc<Self> {
        let http = HttpConfig::from_config(config);
        let throttle = SharedThrottle::default();
        let web = config.web.enabled.then(|| {
            let web = WebConfig {
                secure_cookie: config.web.secure_cookie,
                session_idle_days: config.web.session_idle_days,
                credentials: http.credentials.clone(),
                host_whitelist: http.host_whitelist.clone(),
            };
            let ctx = rpc.context();
            Web::with_throttle(web, Arc::clone(&throttle))
                .with_engine(Arc::clone(&ctx.engine))
                .with_api(Arc::clone(&ctx.engine), Arc::new(Host(Arc::clone(ctx))))
                .with_release_updates(updates)
                .with_speed_status(ctx.speed_updates())
        });
        Arc::new(Self {
            rpc,
            web,
            config: http,
            session_id: new_session_id(),
            throttle,
        })
    }

    /// Creates the RPC transport with a fresh session id.
    #[must_use]
    pub fn new(rpc: Rpc, config: HttpConfig) -> Arc<Self> {
        Self::with_session_id(rpc, config, new_session_id())
    }

    /// Like [`new`](Self::new) with a given session id.
    #[must_use]
    pub fn with_session_id(rpc: Rpc, config: HttpConfig, session_id: String) -> Arc<Self> {
        Arc::new(Self {
            rpc,
            web: None,
            config,
            session_id,
            throttle: SharedThrottle::default(),
        })
    }

    /// The session id clients must echo.
    #[must_use]
    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    /// The failure counter to share with a web service on the same listener.
    #[must_use]
    pub fn shared_throttle(&self) -> SharedThrottle {
        Arc::clone(&self.throttle)
    }

    fn throttle(&self) -> std::sync::MutexGuard<'_, Throttle> {
        self.throttle.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn respond(
        &self,
        status: StatusCode,
        content_type: &'static str,
        body: impl Into<Bytes>,
    ) -> Response<Full<Bytes>> {
        let mut response = Response::new(Full::new(body.into()));
        *response.status_mut() = status;
        let headers = response.headers_mut();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
        if let Ok(id) = HeaderValue::from_str(&self.session_id) {
            headers.insert(SESSION_ID_HEADER, id);
        }
        response
    }

    fn text(&self, status: StatusCode, message: &'static str) -> Response<Full<Bytes>> {
        self.respond(status, "text/plain; charset=utf-8", message)
    }

    fn session_conflict(&self) -> Response<Full<Bytes>> {
        let body = format!(
            "<h1>409: Conflict</h1><p>Your request had an invalid session-id header.</p>\
             <p>To fix this, follow these steps:\
             <ol><li>When reading a response, get its X-Transmission-Session-Id header and \
             remember it\
             <li>Add the updated header to your outgoing requests\
             <li>When you get this 409 error message, resend your request with the updated \
             header</ol></p><p><code>{SESSION_ID_HEADER}: {}</code></p>",
            self.session_id
        );
        self.respond(StatusCode::CONFLICT, "text/html; charset=utf-8", body)
    }

    /// Handles one request. `peer` is the client address, for the failure throttle. Web UI
    /// paths go to the web service (whose event stream is a streaming body); everything else
    /// is the Transmission RPC.
    pub async fn handle<B>(&self, peer: IpAddr, request: Request<B>) -> Response<WebBody>
    where
        B: Body,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        if let Some(web) = &self.web
            && Web::owns_path(request.uri().path())
        {
            if let Some(reply) = web.handle(peer, request).await {
                return reply;
            }
            return self
                .text(StatusCode::NOT_FOUND, "404: Not Found")
                .map(BodyExt::boxed_unsync);
        }
        self.handle_rpc(peer, request)
            .await
            .map(BodyExt::boxed_unsync)
    }

    async fn handle_rpc<B>(&self, peer: IpAddr, request: Request<B>) -> Response<Full<Bytes>>
    where
        B: Body,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let (parts, body) = request.into_parts();
        if !self.config.paths.iter().any(|p| p == parts.uri.path())
            || !matches!(parts.method, Method::GET | Method::POST)
        {
            return self.text(StatusCode::NOT_FOUND, "404: Not Found");
        }
        let header = |name| parts.headers.get(name).and_then(|v| v.to_str().ok());

        match &self.config.credentials {
            Some(credentials) => {
                let now = Instant::now();
                if self.throttle().is_blocked(peer, now) {
                    return self.text(
                        StatusCode::FORBIDDEN,
                        "403: Forbidden. Too many failed logins; try again in a minute.",
                    );
                }
                if !credentials.verify(header(AUTHORIZATION)) {
                    // curl negotiates Basic auth with an unauthenticated probe.
                    // Only supplied credentials consume the failed-password budget.
                    if parts.headers.contains_key(AUTHORIZATION) {
                        self.throttle().record_failure(peer, now);
                    }
                    let mut response = self.text(StatusCode::UNAUTHORIZED, "Unauthorized User");
                    response.headers_mut().insert(
                        WWW_AUTHENTICATE,
                        HeaderValue::from_static("Basic realm=\"ntd\""),
                    );
                    return response;
                }
            }
            None => {
                if !host_allowed(header(HOST), &self.config.host_whitelist) {
                    return self.text(
                        StatusCode::MISDIRECTED_REQUEST,
                        "421: Misdirected Request. The Host header is not an IP address, \
                         localhost or in rpc.host_whitelist (DNS rebinding protection).",
                    );
                }
            }
        }
        mark_authenticated(&parts.extensions);

        let session_ok = parts
            .headers
            .get(SESSION_ID_HEADER)
            .is_some_and(|v| v.as_bytes() == self.session_id.as_bytes());
        // A GET never carries an RPC: answer it with the id (some remotes probe this way).
        if !session_ok || parts.method == Method::GET {
            return self.session_conflict();
        }

        if let Some(len) = header(CONTENT_LENGTH).and_then(|v| v.trim().parse::<u64>().ok())
            && len > MAX_BODY_BYTES as u64
        {
            return self.text(StatusCode::PAYLOAD_TOO_LARGE, "413: Payload Too Large");
        }
        let collected =
            tokio::time::timeout(BODY_READ_TIMEOUT, collect_body(body, MAX_BODY_BYTES)).await;
        let bytes = match collected {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(e)) if e.downcast_ref::<LengthLimitError>().is_some() => {
                return self.text(StatusCode::PAYLOAD_TOO_LARGE, "413: Payload Too Large");
            }
            Ok(Err(_)) => return self.text(StatusCode::BAD_REQUEST, "400: Bad Request"),
            Err(_) => return self.text(StatusCode::REQUEST_TIMEOUT, "408: Request Timeout"),
        };
        let Ok(request) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
            return self.text(StatusCode::BAD_REQUEST, "400: Bad Request. Invalid JSON.");
        };
        let reply = self.rpc.handle(request).await;
        match serde_json::to_vec(&reply) {
            Ok(json) => self.respond(StatusCode::OK, "application/json; charset=UTF-8", json),
            Err(_) => self.text(
                StatusCode::INTERNAL_SERVER_ERROR,
                "500: Internal Server Error",
            ),
        }
    }
}

/// Accepts connections on `listener` until `shutdown` completes, then stops accepting, lets
/// in-flight requests finish for [`SHUTDOWN_GRACE`] and returns.
///
/// # Errors
/// Accept errors are logged and retried.
pub async fn serve(
    listener: TcpListener,
    state: Arc<HttpState>,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()> {
    ntweb::serve_http(listener, shutdown, move |peer, request| {
        let state = Arc::clone(&state);
        async move { state.handle(peer, request).await }
    })
    .await
}

#[cfg(test)]
mod quota_tests;

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr};

    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use hyper::header::HeaderName;
    use serde_json::{Value, json};

    use super::*;
    use crate::testutil::TestDaemon;

    fn basic(user: &str, pass: &str) -> String {
        format!("Basic {}", STANDARD.encode(format!("{user}:{pass}")))
    }

    #[test]
    fn paths() {
        assert_eq!(
            rpc_paths("/transmission/rpc"),
            ["/rpc", "/transmission/rpc", "/transmission/rpc/"]
        );
        assert_eq!(rpc_paths("/rpc/"), ["/rpc", "/rpc/"]);
    }

    const PEER: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

    fn request(
        method: Method,
        path: &str,
        session: Option<&str>,
        body: &str,
    ) -> Request<Full<Bytes>> {
        let mut b = Request::builder()
            .method(method)
            .uri(path)
            .header(HOST, "127.0.0.1:9091");
        if let Some(id) = session {
            b = b.header(HeaderName::from_static("x-transmission-session-id"), id);
        }
        b.body(Full::new(Bytes::from(body.to_owned()))).unwrap()
    }

    fn session_header(r: &Response<WebBody>) -> String {
        r.headers()[SESSION_ID_HEADER].to_str().unwrap().to_owned()
    }

    async fn json_body(r: Response<WebBody>) -> Value {
        serde_json::from_slice(&r.into_body().collect().await.unwrap().to_bytes()).unwrap()
    }

    fn state(
        d: &TestDaemon,
        credentials: Option<Credentials>,
        whitelist: &[&str],
    ) -> Arc<HttpState> {
        HttpState::with_session_id(
            d.rpc(),
            HttpConfig {
                paths: rpc_paths("/transmission/rpc"),
                credentials,
                host_whitelist: whitelist.iter().map(|s| (*s).to_owned()).collect(),
            },
            "S".repeat(48),
        )
    }

    const RPC: &str = "/transmission/rpc";
    const GET_REQ: &str = r#"{"method":"session-get","tag":7}"#;

    #[tokio::test]
    async fn session_id_flow() {
        let d = TestDaemon::start();
        let s = state(&d, None, &[]);

        // No id: 409 carrying the id.
        let r = s
            .handle(PEER, request(Method::POST, RPC, None, GET_REQ))
            .await;
        assert_eq!(r.status(), StatusCode::CONFLICT);
        let id = session_header(&r);
        assert_eq!(id, s.session_id());

        // Wrong id: 409 again.
        let r = s
            .handle(PEER, request(Method::POST, RPC, Some("nope"), GET_REQ))
            .await;
        assert_eq!(r.status(), StatusCode::CONFLICT);

        // Right id: 200, JSON, the header is on every response.
        let r = s
            .handle(PEER, request(Method::POST, RPC, Some(&id), GET_REQ))
            .await;
        assert_eq!(r.status(), StatusCode::OK);
        assert_eq!(session_header(&r), id);
        assert!(
            r.headers()[CONTENT_TYPE]
                .to_str()
                .unwrap()
                .starts_with("application/json")
        );
        let body = json_body(r).await;
        assert_eq!(body["result"], "success");
        assert_eq!(body["tag"], 7);
        assert_eq!(body["arguments"]["rpc-version"], 17);

        // The other served paths.
        for path in ["/transmission/rpc/", "/rpc"] {
            let r = s
                .handle(PEER, request(Method::POST, path, Some(&id), GET_REQ))
                .await;
            assert_eq!(r.status(), StatusCode::OK, "{path}");
        }

        // GET on the path: 409 with the id, even with a valid one.
        for sent in [None, Some(id.as_str())] {
            let r = s.handle(PEER, request(Method::GET, RPC, sent, "")).await;
            assert_eq!(r.status(), StatusCode::CONFLICT);
            assert_eq!(session_header(&r), id);
        }

        // Other paths and methods: 404.
        let r = s
            .handle(PEER, request(Method::POST, "/other", Some(&id), GET_REQ))
            .await;
        assert_eq!(r.status(), StatusCode::NOT_FOUND);
        let r = s
            .handle(PEER, request(Method::PUT, RPC, Some(&id), GET_REQ))
            .await;
        assert_eq!(r.status(), StatusCode::NOT_FOUND);
        d.stop().await;
    }

    #[tokio::test]
    async fn malformed_json_and_oversized_bodies() {
        let d = TestDaemon::start();
        let s = state(&d, None, &[]);
        let id = s.session_id().to_owned();

        let r = s
            .handle(PEER, request(Method::POST, RPC, Some(&id), "{not json"))
            .await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        let r = s
            .handle(PEER, request(Method::POST, RPC, Some(&id), ""))
            .await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);

        // Declared too large: rejected before reading.
        let mut big = request(Method::POST, RPC, Some(&id), "{}");
        big.headers_mut().insert(
            CONTENT_LENGTH,
            HeaderValue::from_str(&(MAX_BODY_BYTES + 1).to_string()).unwrap(),
        );
        assert_eq!(
            s.handle(PEER, big).await.status(),
            StatusCode::PAYLOAD_TOO_LARGE
        );

        // Actually too large (no or wrong Content-Length): rejected while reading.
        let huge = " ".repeat(MAX_BODY_BYTES + 1);
        let r = s
            .handle(PEER, request(Method::POST, RPC, Some(&id), &huge))
            .await;
        assert_eq!(r.status(), StatusCode::PAYLOAD_TOO_LARGE);

        // Exactly the limit still reaches the JSON parser (and fails there, not at 413).
        let at_limit = " ".repeat(MAX_BODY_BYTES);
        let r = s
            .handle(PEER, request(Method::POST, RPC, Some(&id), &at_limit))
            .await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        d.stop().await;
    }

    #[tokio::test]
    async fn auth_flow_and_throttle() {
        let d = TestDaemon::start();
        let s = state(&d, Some(Credentials::new("alice", "s3cret")), &[]);
        let id = s.session_id().to_owned();
        let with = |auth: Option<&str>, session: Option<&str>| {
            let mut r = request(Method::POST, RPC, session, GET_REQ);
            if let Some(a) = auth {
                r.headers_mut()
                    .insert(AUTHORIZATION, HeaderValue::from_str(a).unwrap());
            }
            r
        };

        // Auth comes before the session id: no credentials and no id is 401, not 409.
        let r = s.handle(PEER, with(None, None)).await;
        assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(r.headers()[WWW_AUTHENTICATE], "Basic realm=\"ntd\"");
        assert_eq!(session_header(&r), id);

        // Repeated auth challenges are normal for transmission-remote invocations.
        for _ in 0..12 {
            let r = s.handle(PEER, with(None, None)).await;
            assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
        }
        assert!(s.shared_throttle().lock().unwrap().is_empty());

        let good = basic("alice", "s3cret");
        let r = s.handle(PEER, with(Some(&good), None)).await;
        assert_eq!(r.status(), StatusCode::CONFLICT);
        let r = s.handle(PEER, with(Some(&good), Some(&id))).await;
        assert_eq!(r.status(), StatusCode::OK);

        // The host guard is off with auth: any Host is fine.
        let mut r = with(Some(&good), Some(&id));
        r.headers_mut()
            .insert(HOST, HeaderValue::from_static("anything.example"));
        assert_eq!(s.handle(PEER, r).await.status(), StatusCode::OK);

        // Ten supplied wrong passwords block the address, even for the right password.
        let bad = basic("alice", "wrong");
        let other = IpAddr::V4(Ipv4Addr::new(10, 1, 1, 1));
        for _ in 0..10 {
            let r = s.handle(PEER, with(Some(&bad), Some(&id))).await;
            assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
        }
        let r = s.handle(PEER, with(Some(&good), Some(&id))).await;
        assert_eq!(r.status(), StatusCode::FORBIDDEN);
        let r = s.handle(other, with(Some(&good), Some(&id))).await;
        assert_eq!(r.status(), StatusCode::OK, "other addresses are unaffected");
        // A supplied header that cannot be decoded still consumes the failure budget.
        let mut malformed = with(None, Some(&id));
        malformed.headers_mut().insert(
            AUTHORIZATION,
            HeaderValue::from_bytes(b"\xff").expect("header bytes"),
        );
        assert_eq!(
            s.handle(other, malformed).await.status(),
            StatusCode::UNAUTHORIZED
        );
        for _ in 0..9 {
            assert_eq!(
                s.handle(other, with(Some(&bad), Some(&id))).await.status(),
                StatusCode::UNAUTHORIZED
            );
        }
        assert_eq!(
            s.handle(other, with(Some(&good), Some(&id))).await.status(),
            StatusCode::FORBIDDEN
        );
        d.stop().await;
    }

    #[tokio::test]
    async fn host_guard_applies_only_without_auth() {
        let d = TestDaemon::start();
        let s = state(&d, None, &["nas.lan"]);
        let id = s.session_id().to_owned();
        let with_host = |host: &str| {
            let mut r = request(Method::POST, RPC, Some(&id), GET_REQ);
            r.headers_mut()
                .insert(HOST, HeaderValue::from_str(host).unwrap());
            r
        };
        for ok in ["127.0.0.1:9091", "localhost:9091", "nas.lan:9091"] {
            assert_eq!(
                s.handle(PEER, with_host(ok)).await.status(),
                StatusCode::OK,
                "{ok}"
            );
        }
        let r = s.handle(PEER, with_host("evil.example")).await;
        assert_eq!(r.status(), StatusCode::MISDIRECTED_REQUEST);
        // The guard runs before the session id check.
        let mut r = request(Method::POST, RPC, None, GET_REQ);
        r.headers_mut()
            .insert(HOST, HeaderValue::from_static("evil.example"));
        assert_eq!(
            s.handle(PEER, r).await.status(),
            StatusCode::MISDIRECTED_REQUEST
        );
        d.stop().await;
    }

    #[tokio::test]
    async fn unknown_methods_are_http_200_with_a_message() {
        let d = TestDaemon::start();
        let s = state(&d, None, &[]);
        let id = s.session_id().to_owned();
        let r = s
            .handle(
                PEER,
                request(
                    Method::POST,
                    RPC,
                    Some(&id),
                    &json!({"method": "unknown-rpc"}).to_string(),
                ),
            )
            .await;
        assert_eq!(r.status(), StatusCode::OK);
        assert_eq!(json_body(r).await["result"], "method name not recognized");
        d.stop().await;
    }
}
