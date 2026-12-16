//! The nertorrent web UI and its HTTP API, ready to mount alongside the daemon's RPC.

#![forbid(unsafe_code)]

use std::convert::Infallible;
use std::fmt;
use std::net::IpAddr;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full};
use hyper::body::{Body, Bytes};
use hyper::header::{
    ALLOW, AUTHORIZATION, CACHE_CONTROL, CONTENT_SECURITY_POLICY, CONTENT_TYPE, HOST, HeaderValue,
    REFERRER_POLICY, SET_COOKIE, X_CONTENT_TYPE_OPTIONS,
};
use hyper::http::Extensions;
use hyper::{HeaderMap, Method, Request, Response, StatusCode};
use nt_engine::Engine;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::{Semaphore, broadcast, watch};
use tokio::time::Instant;

use crate::auth::{Credentials, SharedThrottle, host_allowed, parse_basic};
use crate::request::{read_json_object, unique_header};
use crate::sessions::{Sessions, session_cookie, set_session_cookie};

mod api;
mod assets;
pub mod auth;
mod events;
mod listener;
pub mod paths;
mod request;
mod sessions;

pub use api::{ApiHost, ConfirmSheet, SessionSettingsError};
#[cfg(feature = "test-util")]
#[doc(hidden)]
pub use listener::test_util;
pub use listener::{
    HEADER_READ_TIMEOUT, MAX_CONNECTIONS, SHUTDOWN_GRACE, WriteDeadline, mark_authenticated, serve,
    serve_http,
};
pub use ntops::SessionSettings;
use ntops::speed::SpeedStatus;
pub use request::{collect_body, csrf_allowed};

const SECONDS_PER_DAY: u64 = 86_400;
const CSP: &str = "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; \
                   connect-src 'self'; font-src 'self'; frame-ancestors 'none'; base-uri 'none'; \
                   form-action 'self'";
static PASSWORD_WORKERS: Semaphore = Semaphore::const_new(2);
const THROTTLED: &str = "Too many failed logins; try again in a minute.";
// Login accepts only two credential strings and runs before authentication.
const MAX_LOGIN_BYTES: usize = 4 * 1024;
// Bound how long an unauthenticated client can hold a slot by trickling credentials.
const LOGIN_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// Response body for embedded assets, JSON replies and the live event stream.
pub type WebBody = UnsyncBoxBody<Bytes, Infallible>;
type Reply = Response<WebBody>;

/// Settings for the web service. The listener supplies its own bind address and TLS policy.
#[derive(Debug, Clone)]
pub struct WebConfig {
    /// Set the `Secure` attribute when serving through an HTTPS proxy.
    pub secure_cookie: bool,
    /// Expire a session after this many days without use.
    pub session_idle_days: u32,
    /// The host's credentials. A missing or empty password disables authentication.
    pub credentials: Option<Credentials>,
    /// Additional allowed `Host` names when authentication is disabled.
    pub host_whitelist: Vec<String>,
}

impl Default for WebConfig {
    fn default() -> Self {
        Self {
            secure_cookie: false,
            session_idle_days: 7,
            credentials: None,
            host_whitelist: Vec::new(),
        }
    }
}

/// A release available to the daemon, served as native web metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AvailableUpdate {
    /// Release version without a leading `v`.
    pub version: String,
    /// Release page for the user to open.
    pub url: String,
}

/// The embedded UI, native HTTP API and their per-instance session state.
/// The caller owns the listener and must restrict unauthenticated binds.
pub struct Web {
    config: WebConfig,
    sessions: Arc<Mutex<Sessions>>,
    throttle: SharedThrottle,
    hub: Option<Arc<events::Hub>>,
    api: Option<api::Api>,
    release_updates: Option<watch::Receiver<Option<AvailableUpdate>>>,
    speed_status: Option<watch::Receiver<SpeedStatus>>,
}

enum Authentication<'a> {
    Cookie(&'a str),
    BasicOrDisabled,
}

impl fmt::Debug for Web {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Web")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl Web {
    /// Creates a standalone web service with its own login throttle.
    #[must_use]
    pub fn new(config: WebConfig) -> Self {
        Self::with_throttle(config, SharedThrottle::default())
    }

    /// Creates a web service using the supplied RPC or standalone login throttle.
    #[must_use]
    pub fn with_throttle(mut config: WebConfig, throttle: SharedThrottle) -> Self {
        config.credentials = config.credentials.filter(Credentials::has_password);
        let idle = Duration::from_secs(u64::from(config.session_idle_days) * SECONDS_PER_DAY);
        Self {
            config,
            sessions: Arc::new(Mutex::new(Sessions::new(idle))),
            throttle,
            hub: None,
            api: None,
            release_updates: None,
            speed_status: None,
        }
    }

    /// Enables the event stream with a shared engine. The ticker starts on the first stream.
    #[must_use]
    pub fn with_engine(mut self, engine: Arc<nt_engine::Engine>) -> Self {
        self.hub = Some(Arc::new(events::Hub::new(engine)));
        self
    }

    /// Uses the host's removal notices for SSE. Call after [`Self::with_engine`]
    /// when the host already drains the engine's alerts for its own UI.
    #[must_use]
    pub fn with_removal_toasts(mut self, toasts: broadcast::Sender<String>) -> Self {
        if let Some(hub) = self.hub.as_mut().and_then(Arc::get_mut) {
            hub.removal_toasts = Some(toasts);
        }
        self
    }

    /// Connects the native command and transfer endpoints to an engine and host policy.
    #[must_use]
    pub fn with_api(mut self, engine: Arc<Engine>, host: Arc<dyn ApiHost>) -> Self {
        self.api = Some(api::Api::new(engine, host));
        self
    }

    /// Adds the host's release information to authenticated info and event replies.
    #[must_use]
    pub fn with_release_updates(
        mut self,
        updates: Option<watch::Receiver<Option<AvailableUpdate>>>,
    ) -> Self {
        self.release_updates = updates;
        self
    }

    /// Supplies the current alternative speed mode to every event stream.
    #[must_use]
    pub fn with_speed_status(mut self, status: watch::Receiver<SpeedStatus>) -> Self {
        self.speed_status = Some(status);
        self
    }

    /// Checks whether this service owns a path before giving it the request body.
    #[must_use]
    pub fn owns_path(path: &str) -> bool {
        Route::find(path).is_some()
    }

    /// Handles a request from `peer`. Returns `None` for unowned paths. A dispatcher can
    /// use [`Self::owns_path`] before moving the request. The Tokio runtime must have time enabled.
    pub async fn handle<B>(&self, peer: IpAddr, req: Request<B>) -> Option<Response<WebBody>>
    where
        B: Body,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let route = Route::find(req.uri().path())?;
        let is_api = !matches!(route, Route::Asset(_));
        let method = route.method();
        let headers = req.headers();
        let extensions = req.extensions();
        let auth_disabled = self.config.credentials.is_none();
        let allowed_host = !auth_disabled
            || unique_header(headers, HOST)
                .is_ok_and(|host| host_allowed(host, &self.config.host_whitelist));
        if auth_disabled && allowed_host {
            mark_authenticated(extensions);
        }
        let mut reply = if !allowed_host {
            error(StatusCode::MISDIRECTED_REQUEST, "Host not allowed.")
        } else if matches!(route, Route::Api(_))
            && self
                .authenticate_request(peer, headers, extensions)
                .await
                .is_none()
        {
            error(StatusCode::UNAUTHORIZED, "Authentication required.")
        } else if is_api && !csrf_allowed(req.method(), headers) {
            error(StatusCode::FORBIDDEN, "Invalid request origin or header.")
        } else if *req.method() != method {
            let mut reply = error(StatusCode::METHOD_NOT_ALLOWED, "Method not allowed.");
            reply.headers_mut().insert(
                ALLOW,
                HeaderValue::from_static(if method == Method::GET { "GET" } else { "POST" }),
            );
            reply
        } else {
            if matches!(route, Route::Asset(_) | Route::Login | Route::Logout) {
                self.release_pre_login_quota(headers, extensions);
            }
            match route {
                Route::Info => {
                    let logged_in = self
                        .authenticate_request(peer, headers, extensions)
                        .await
                        .is_some();
                    self.info(logged_in)
                }
                Route::Login => self.login(peer, req).await,
                Route::Logout => self.logout(headers),
                Route::Events => self.events(peer, headers, extensions).await,
                Route::Api(route) => route.handle(self.api.as_ref(), req).await,
                Route::Asset(asset) => asset.serve(headers),
            }
        };

        let headers = reply.headers_mut();
        headers.insert(CONTENT_SECURITY_POLICY, HeaderValue::from_static(CSP));
        headers.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
        headers.insert(REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
        headers
            .entry(CACHE_CONTROL)
            .or_insert(HeaderValue::from_static("no-store"));
        Some(reply)
    }

    /// Checks a session cookie or Basic credentials. Using a valid session refreshes its
    /// idle deadline. When authentication is disabled, the router's host guard still applies.
    pub async fn is_authenticated(&self, peer: IpAddr, headers: &HeaderMap) -> bool {
        self.authenticate(peer, headers).await.is_some()
    }

    async fn authenticate_request<'a>(
        &self,
        peer: IpAddr,
        headers: &'a HeaderMap,
        extensions: &Extensions,
    ) -> Option<Authentication<'a>> {
        let auth = self.authenticate(peer, headers).await?;
        mark_authenticated(extensions);
        Some(auth)
    }

    fn release_pre_login_quota(&self, headers: &HeaderMap, extensions: &Extensions) {
        if self.config.credentials.is_none() || !listener::has_pre_login_quota(extensions) {
            return;
        }
        // Public requests release the slot only for a valid session cookie. Basic credentials
        // are checked on protected routes, where failures count toward the login throttle;
        // checking them here would let a client test passwords through the connection limit
        // without the throttle seeing it.
        if self.refresh_session_cookie(headers).is_some() {
            mark_authenticated(extensions);
        }
    }

    fn refresh_session_cookie<'a>(&self, headers: &'a HeaderMap) -> Option<&'a str> {
        let id = session_cookie(headers)?;
        let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        sessions.refresh(id, Instant::now()).then_some(id)
    }

    async fn authenticate<'a>(
        &self,
        peer: IpAddr,
        headers: &'a HeaderMap,
    ) -> Option<Authentication<'a>> {
        let Some(credentials) = &self.config.credentials else {
            return Some(Authentication::BasicOrDisabled);
        };
        if let Some(id) = self.refresh_session_cookie(headers) {
            return Some(Authentication::Cookie(id));
        }
        let Ok(Some(value)) = unique_header(headers, AUTHORIZATION) else {
            return None;
        };
        if credentials.has_password_hash() && self.login_blocked(peer) {
            return None;
        }
        let valid = if let Some((user, pass)) = parse_basic(value) {
            self.verify_credentials(peer, credentials, user, pass).await
        } else {
            false
        };
        self.check_attempt(peer, valid)
            .ok()
            .map(|()| Authentication::BasicOrDisabled)
    }

    fn info(&self, logged_in: bool) -> Reply {
        let update = if logged_in {
            self.release_updates
                .as_ref()
                .and_then(|updates| updates.borrow().clone())
        } else {
            None
        };
        json_reply(
            StatusCode::OK,
            json!({
                "version": env!("CARGO_PKG_VERSION"),
                "platform": std::env::consts::OS,
                "caps": {
                    "nativeDialogs": false,
                    "reveal": false,
                    "createTorrent": false,
                    "appSettings": false,
                    "localPaths": false,
                },
                "auth_required": self.config.credentials.is_some(),
                "logged_in": logged_in,
                "update": update,
            }),
        )
    }

    async fn login<B>(&self, peer: IpAddr, req: Request<B>) -> Reply
    where
        B: Body,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let (parts, body) = req.into_parts();
        if self.config.credentials.is_some() && self.login_blocked(peer) {
            return error(StatusCode::FORBIDDEN, THROTTLED);
        }
        let login: Login = match read_json_object(
            &parts.headers,
            body,
            MAX_LOGIN_BYTES,
            "Login body exceeds 4 KiB.",
            LOGIN_READ_TIMEOUT,
        )
        .await
        {
            Ok(login) => login,
            Err((status, message)) => return error(status, message),
        };
        let Some(credentials) = &self.config.credentials else {
            return response(StatusCode::NO_CONTENT, Bytes::new());
        };
        let valid = self
            .verify_credentials(
                peer,
                credentials,
                login.username.into_bytes(),
                login.password.into_bytes(),
            )
            .await;
        if let Err(status) = self.check_attempt(peer, valid) {
            let message = if status == StatusCode::FORBIDDEN {
                THROTTLED
            } else {
                "Invalid username or password."
            };
            return error(status, message);
        }

        let session = self
            .sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .start(session_cookie(&parts.headers), Instant::now());
        match session {
            Ok(id) => {
                mark_authenticated(&parts.extensions);
                self.cookie_reply(&id, false)
            }
            Err(err) => {
                tracing::error!(%err, "could not generate web session token");
                error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Could not create a session.",
                )
            }
        }
    }

    async fn verify_credentials(
        &self,
        peer: IpAddr,
        credentials: &Credentials,
        user: Vec<u8>,
        pass: Vec<u8>,
    ) -> bool {
        if !credentials.has_password_hash() {
            return credentials.verify_pair(&user, &pass);
        }
        let Ok(permit) = PASSWORD_WORKERS.acquire().await else {
            return false;
        };
        if self.login_blocked(peer) {
            return false;
        }
        let credentials = credentials.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            credentials.verify_pair(&user, &pass)
        })
        .await
        .unwrap_or(false)
    }

    fn login_blocked(&self, peer: IpAddr) -> bool {
        self.throttle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_blocked(peer, Instant::now().into_std())
    }

    fn check_attempt(&self, peer: IpAddr, valid: bool) -> Result<(), StatusCode> {
        let mut throttle = self.throttle.lock().unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now().into_std();
        if throttle.is_blocked(peer, now) {
            return Err(StatusCode::FORBIDDEN);
        }
        if !valid {
            throttle.record_failure(peer, now);
            return Err(StatusCode::UNAUTHORIZED);
        }
        Ok(())
    }

    fn logout(&self, headers: &HeaderMap) -> Reply {
        if let Some(id) = session_cookie(headers) {
            self.sessions
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(id);
        }
        self.cookie_reply("", true)
    }

    fn cookie_reply(&self, id: &str, clear: bool) -> Reply {
        let mut reply = response(StatusCode::NO_CONTENT, Bytes::new());
        reply.headers_mut().insert(
            SET_COOKIE,
            set_session_cookie(id, self.config.secure_cookie, clear),
        );
        reply
    }
}

enum Route {
    Info,
    Login,
    Logout,
    Events,
    Api(api::Route),
    Asset(&'static assets::Asset),
}

impl Route {
    fn find(path: &str) -> Option<Self> {
        match path {
            "/api/v1/info" => Some(Self::Info),
            "/api/v1/login" => Some(Self::Login),
            "/api/v1/logout" => Some(Self::Logout),
            "/api/v1/events" => Some(Self::Events),
            path => api::Route::find(path)
                .map(Self::Api)
                .or_else(|| assets::find(path).map(Self::Asset)),
        }
    }

    fn method(&self) -> Method {
        match self {
            Self::Info | Self::Events | Self::Asset(_) => Method::GET,
            Self::Login | Self::Logout => Method::POST,
            Self::Api(route) => route.method(),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Login {
    username: String,
    password: String,
}

fn response(status: StatusCode, body: Bytes) -> Reply {
    let mut reply = Response::new(Full::new(body).boxed_unsync());
    *reply.status_mut() = status;
    reply
}

fn json_reply(status: StatusCode, value: impl Serialize) -> Reply {
    let mut reply = match serde_json::to_vec(&value) {
        Ok(bytes) => response(status, Bytes::from(bytes)),
        Err(err) => {
            tracing::error!(%err, "could not serialize web API response");
            response(
                StatusCode::INTERNAL_SERVER_ERROR,
                Bytes::from_static(br#"{"error":"Could not serialize response."}"#),
            )
        }
    };
    reply.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    reply
}

fn error(status: StatusCode, message: impl AsRef<str>) -> Reply {
    json_reply(status, json!({ "error": message.as_ref() }))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
