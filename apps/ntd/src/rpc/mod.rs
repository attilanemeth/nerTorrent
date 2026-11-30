//! The Transmission RPC envelope and method dispatch.
//!
//! [`Rpc::handle`] turns one request value into one response value without any HTTP, so it
//! can be tested directly. Errors in a method are reported in `result` with HTTP 200, as
//! Transmission does.

mod arguments;
mod fields;
pub mod ids;
pub mod session;
mod torrent;

#[doc(hidden)]
pub use torrent::parse_untrusted_arguments;

use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Instant;

use nt_api::command::QueueMove;
use nt_engine::{Engine, EngineSettings};
use serde_json::{Map, Value, json};

use crate::paths::{AuthorizedPath, authorize_path};
use crate::state::{self, LiveSettings};

/// The Transmission version we claim. Sonarr turns torrent labels on from 4.0.
pub const CLAIMED_TRANSMISSION_VERSION: &str = "4.0.6";
/// Transmission 4.0.x's `rpc-version`.
pub const RPC_VERSION: u64 = 17;
/// Oldest `rpc-version` we stay compatible with.
pub const RPC_VERSION_MINIMUM: u64 = 14;

/// The `version` string of `session-get`.
#[must_use]
pub fn version_string() -> String {
    format!(
        "{CLAIMED_TRANSMISSION_VERSION} (nertorrent {})",
        env!("CARGO_PKG_VERSION")
    )
}

/// Everything the RPC methods share. Handlers only send commands to the engine and read its
/// snapshot; no engine work runs on the HTTP runtime.
pub struct Context {
    /// The embedded engine.
    pub engine: Arc<Engine>,
    /// What the engine was started with (read only; changes need a restart).
    pub engine_settings: EngineSettings,
    /// The state directory (`config-dir`, and where `ntd.json` lives).
    pub state_dir: PathBuf,
    /// `download_dir` from the config file.
    pub default_download_dir: PathBuf,
    allowed_dirs: Arc<[PathBuf]>,
    live: Mutex<LiveSettings>,
    /// Serializes `session-set` so the engine, the file and memory end up agreeing. An async
    /// mutex because a change spans engine commands; no other state is touched under it.
    set_lock: Arc<tokio::sync::Mutex<()>>,
    started: Instant,
    torrents: OnceLock<torrent::Service>,
}

impl std::fmt::Debug for Context {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Context").finish_non_exhaustive()
    }
}

impl Context {
    /// Builds the shared context. `live` is what was loaded from `ntd.json` (and already
    /// applied to the engine). Empty `allowed_dirs` uses `default_download_dir` as the root.
    #[must_use]
    pub fn new(
        engine: Arc<Engine>,
        engine_settings: EngineSettings,
        state_dir: PathBuf,
        default_download_dir: PathBuf,
        allowed_dirs: Vec<PathBuf>,
        live: LiveSettings,
    ) -> Arc<Self> {
        let allowed_dirs = if allowed_dirs.is_empty() {
            Arc::from([default_download_dir.clone()])
        } else {
            Arc::from(allowed_dirs)
        };
        Arc::new(Self {
            engine,
            engine_settings,
            state_dir,
            default_download_dir,
            allowed_dirs,
            live: Mutex::new(live),
            set_lock: Arc::default(),
            started: Instant::now(),
            torrents: OnceLock::new(),
        })
    }

    fn torrent_service(self: &Arc<Self>) -> &torrent::Service {
        self.torrents
            .get_or_init(|| torrent::Service::start(Arc::downgrade(self)))
    }

    fn live_guard(&self) -> MutexGuard<'_, LiveSettings> {
        self.live.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A copy of the current live settings.
    #[must_use]
    pub fn live(&self) -> LiveSettings {
        self.live_guard().clone()
    }

    /// The directory for torrents added without a `download-dir`.
    #[must_use]
    pub fn download_dir(&self) -> PathBuf {
        self.live_guard()
            .download_dir
            .clone()
            .unwrap_or_else(|| self.default_download_dir.clone())
    }

    pub(crate) fn allowed_dirs(&self) -> &[PathBuf] {
        &self.allowed_dirs
    }

    async fn checked_save_path(
        &self,
        path: PathBuf,
        key: &'static str,
    ) -> Result<AuthorizedPath, String> {
        let allowed_dirs = Arc::clone(&self.allowed_dirs);
        tokio::task::spawn_blocking(move || {
            authorize_path(&allowed_dirs, &path).map_err(|e| format!("{key} {e}"))
        })
        .await
        .map_err(|e| format!("cannot validate {key}: {e}"))?
    }

    /// Seconds since the daemon started.
    #[must_use]
    pub fn uptime_secs(&self) -> u64 {
        self.started.elapsed().as_secs()
    }

    /// Where `ntd.json` is written.
    #[must_use]
    pub fn state_file(&self) -> PathBuf {
        state::path(&self.state_dir)
    }
}

/// The RPC endpoint behind the HTTP layer. Cheap to clone.
#[derive(Debug, Clone)]
pub struct Rpc {
    ctx: Arc<Context>,
}

impl Rpc {
    /// Wraps a context.
    #[must_use]
    pub fn new(ctx: Arc<Context>) -> Self {
        Self { ctx }
    }

    /// The shared context.
    #[must_use]
    pub fn context(&self) -> &Arc<Context> {
        &self.ctx
    }

    /// Preloads torrent details for torrents restored by the engine at startup.
    pub async fn warm_torrent_cache(&self) {
        self.ctx.torrent_service().ready().await;
    }

    /// Handles one request `{ "method", "arguments"?, "tag"? }` and returns
    /// `{ "result", "arguments", "tag"? }`.
    pub async fn handle(&self, mut request: Value) -> Value {
        let tag = request.get("tag").cloned();
        let outcome = self.dispatch(&mut request).await;
        let (result, arguments) = match outcome {
            Ok(arguments) => ("success".to_owned(), arguments),
            Err(message) => (message, json!({})),
        };
        let mut reply = Map::new();
        reply.insert("arguments".into(), arguments);
        reply.insert("result".into(), Value::String(result));
        if let Some(tag) = tag {
            reply.insert("tag".into(), tag);
        }
        Value::Object(reply)
    }

    async fn dispatch(&self, request: &mut Value) -> Result<Value, String> {
        use torrent::Action;

        let arguments = request.get_mut("arguments").map(Value::take);
        let args = match arguments {
            // Let handlers take ownership of large metainfo arguments without cloning.
            Some(Value::Object(args)) => args,
            Some(_) => return Err("arguments must be an object".to_owned()),
            None => Map::new(),
        };
        let Some(method) = request.get("method").and_then(Value::as_str) else {
            return Err("no method name".to_owned());
        };
        let action = match method {
            "session-get" => return Ok(session::get(&self.ctx, &Value::Object(args))),
            "session-set" => return session::set(&self.ctx, &Value::Object(args)).await,
            "session-stats" => return Ok(session::stats(&self.ctx)),
            "torrent-add" => return self.ctx.torrent_service().add(args).await,
            "torrent-get" => return self.ctx.torrent_service().get(args).await,
            "torrent-set" => return self.ctx.torrent_service().set(args).await,
            "torrent-remove" => Action::Remove,
            "torrent-start" | "torrent-start-now" => Action::Start,
            "torrent-stop" => Action::Stop,
            "torrent-verify" => Action::Verify,
            "torrent-reannounce" => Action::Reannounce,
            "torrent-set-location" => Action::SetLocation,
            "queue-move-top" => Action::Queue(QueueMove::Top),
            "queue-move-up" => Action::Queue(QueueMove::Up),
            "queue-move-down" => Action::Queue(QueueMove::Down),
            "queue-move-bottom" => Action::Queue(QueueMove::Bottom),
            "free-space" => return torrent::free_space(&args),
            _ => return Err("method name not recognized".to_owned()),
        };
        action.run(&self.ctx, &args).await
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::testutil::TestDaemon;

    #[tokio::test]
    async fn envelope_tag_and_errors() {
        let d = TestDaemon::start();
        let rpc = d.rpc();

        let r = rpc
            .handle(json!({"method": "session-stats", "tag": 42}))
            .await;
        assert_eq!(r["result"], "success");
        assert_eq!(r["tag"], 42);

        let r = rpc
            .handle(json!({"method": "unknown-rpc", "tag": "x"}))
            .await;
        assert_eq!(r["result"], "method name not recognized");
        assert_eq!(r["arguments"], json!({}));
        assert_eq!(r["tag"], "x");

        for bad in [
            json!({}),
            json!([1]),
            json!("session-get"),
            json!({"method": 1}),
        ] {
            let r = rpc.handle(bad).await;
            assert_eq!(r["result"], "no method name");
            assert!(r.get("tag").is_none());
        }
        d.stop().await;
    }

    #[tokio::test]
    async fn malformed_remove_arguments_leave_torrents_in_the_library() {
        let d = TestDaemon::start();
        let rpc = d.rpc();
        let added = rpc
            .handle(json!({"method": "torrent-add", "arguments": {
                "filename": "magnet:?xt=urn:btih:1111111111111111111111111111111111111111",
                "paused": true
            }}))
            .await;
        assert_eq!(added["result"], "success");
        let id = &added["arguments"]["torrent-added"]["id"];
        assert!(id.is_number());

        for invalid in [json!(null), json!([]), json!(false), json!(1), json!("")] {
            let response = rpc
                .handle(json!({"method": "torrent-remove", "arguments": invalid, "tag": 7}))
                .await;
            assert_eq!(
                response,
                json!({
                    "result": "arguments must be an object", "arguments": {}, "tag": 7
                })
            );
        }
        let listed = rpc
            .handle(json!({"method": "torrent-get", "arguments": {"fields": ["id"]}}))
            .await;
        assert_eq!(listed["arguments"]["torrents"], json!([{"id": id}]));
        d.stop().await;
    }
}
