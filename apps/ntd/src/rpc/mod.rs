//! The Transmission RPC envelope and method dispatch.
//!
//! [`Rpc::handle`] turns one request value into one response value without any HTTP, so it
//! can be tested directly. Errors in a method are reported in `result` with HTTP 200, as
//! Transmission does.

mod arguments;
mod disk_space;
mod fields;
mod files;
pub mod ids;
pub mod session;
mod torrent;

#[doc(hidden)]
pub fn parse_untrusted_arguments(arguments: &Value) {
    torrent::parse_untrusted_arguments(arguments);
    session::parse_untrusted_arguments(arguments);
}

use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Instant;

use nt_api::command::QueueMove;
use nt_engine::{Engine, EngineSettings};
use ntops::speed::{SpeedState, SpeedStatus};
use serde_json::{Map, Value, json};
use tokio::sync::watch;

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
    live: Mutex<LiveState>,
    speed_status: watch::Sender<SpeedStatus>,
    speed_scheduler: Mutex<Option<session::SpeedScheduler>>,
    settings_writes: OnceLock<session::SettingsWrites>,
    started: Instant,
    torrents: OnceLock<torrent::Service>,
}

struct LiveState {
    settings: LiveSettings,
    speed: SpeedState,
    dirty: bool,
}

impl std::fmt::Debug for Context {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Context").finish_non_exhaustive()
    }
}

impl Context {
    /// Builds the shared context with the saved settings. Start the speed scheduler before
    /// serving requests. Empty `allowed_dirs` uses `default_download_dir` as the root.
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
        let speed = SpeedState::default();
        let speed_status = watch::channel(speed.status(live.speed_policy())).0;
        Arc::new(Self {
            engine,
            engine_settings,
            state_dir,
            default_download_dir,
            allowed_dirs,
            live: Mutex::new(LiveState {
                settings: live,
                speed,
                dirty: false,
            }),
            speed_status,
            speed_scheduler: Mutex::new(None),
            settings_writes: OnceLock::new(),
            started: Instant::now(),
            torrents: OnceLock::new(),
        })
    }

    fn torrent_service(self: &Arc<Self>) -> &torrent::Service {
        self.torrents
            .get_or_init(|| torrent::Service::start(Arc::downgrade(self)))
    }

    pub(crate) async fn remove_torrent(
        self: &Arc<Self>,
        id: nt_api::TorrentId,
        delete_files: bool,
    ) -> Result<(), String> {
        self.torrent_service()
            .remove(&self.engine, id, delete_files)
            .await
    }

    fn live_guard(&self) -> MutexGuard<'_, LiveState> {
        self.live.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A copy of the current live settings.
    #[must_use]
    pub fn live(&self) -> LiveSettings {
        self.live_guard().settings.clone()
    }

    pub(crate) fn live_with_speed(&self) -> (LiveSettings, SpeedStatus) {
        let live = self.live_guard();
        (
            live.settings.clone(),
            live.speed.status(live.settings.speed_policy()),
        )
    }

    /// The current alternative speed mode, followed by updates.
    #[must_use]
    pub fn speed_updates(&self) -> watch::Receiver<SpeedStatus> {
        self.speed_status.subscribe()
    }

    /// Records the speed state the engine was started with, so the first reconcile only
    /// sends limits that changed since. Call before [`Self::start_speed_scheduler`].
    pub fn set_startup_speed(&self, speed: SpeedState) {
        let status = {
            let mut live = self.live_guard();
            live.speed = speed;
            speed.status(live.settings.speed_policy())
        };
        self.speed_status.send_if_modified(|current| {
            let changed = *current != status;
            *current = status;
            changed
        });
    }

    /// Applies saved limits and starts the weekly timer after the engine has started.
    pub async fn start_speed_scheduler(self: &Arc<Self>) {
        session::start_speed_scheduler(self).await;
    }

    /// Stops admitting timer work and waits for its last serialized update.
    pub async fn stop_speed_scheduler(&self) {
        let scheduler = self
            .speed_scheduler
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(scheduler) = scheduler {
            scheduler.stop().await;
        }
    }

    fn settings_writes(&self) -> &session::SettingsWrites {
        self.settings_writes
            .get_or_init(session::SettingsWrites::start)
    }

    /// Closes admission and waits for admitted live settings writes before engine shutdown.
    pub async fn drain_settings_writes(&self) {
        self.settings_writes().drain().await;
    }

    /// The directory for torrents added without a `download-dir`.
    #[must_use]
    pub fn download_dir(&self) -> PathBuf {
        self.live_guard()
            .settings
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
            "session-get" => return session::get(&self.ctx, &args).await,
            "session-set" => return session::set(&self.ctx, &args).await,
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
            "free-space" => return disk_space::get(&self.ctx, &args).await,
            _ => return Err("method name not recognized".to_owned()),
        };
        action.run(&self.ctx, &args).await
    }
}

#[cfg(test)]
mod tests {
    use std::future::{poll_fn, ready};
    use std::task::Poll;
    use std::time::Duration;

    use base64::Engine as _;
    use nt_api::command::{Command, CommandOutcome, FilePriority, LimitScope, Limits};
    use nt_api::{FileIndex, TorrentId};
    use nt_engine::create::{CancelToken, CreateFormat, CreateOptions, create_torrent};
    use serde_json::{Value, json};
    use tokio::runtime::{Builder, Handle};
    use tokio::sync::oneshot;
    use tokio::time::{Timeout, timeout};

    use super::Rpc;
    use crate::testutil::TestDaemon;

    const FIRST_HASH: &str = "1111111111111111111111111111111111111111";
    const SECOND_HASH: &str = "2222222222222222222222222222222222222222";
    const WATCHDOG: Duration = Duration::from_secs(5);

    async fn add_magnet(rpc: &Rpc, hash: &str, paused: bool) -> u64 {
        let response = rpc
            .handle(json!({"method": "torrent-add", "arguments": {
                "filename": format!("magnet:?xt=urn:btih:{hash}"),
                "paused": paused
            }}))
            .await;
        assert_eq!(response["result"], "success", "{response}");
        response["arguments"]["torrent-added"]["id"]
            .as_u64()
            .expect("numeric torrent id")
    }

    fn watchdog<F: Future>(clock: &Handle, operation: F) -> Timeout<F> {
        let _clock = clock.enter();
        timeout(WATCHDOG, operation)
    }

    async fn assert_bulk_set_snapshot_visibility(explicit_ids: bool, clock: &Handle) {
        let daemon = TestDaemon::start_without_sockets();
        let rpc = daemon.rpc();
        let first = watchdog(clock, add_magnet(&rpc, FIRST_HASH, true))
            .await
            .expect("add first torrent");
        let second = watchdog(clock, add_magnet(&rpc, SECOND_HASH, true))
            .await
            .expect("add second torrent");
        let ctx = daemon.context();
        let engine = &ctx.engine;
        let label = "bulk-edit";
        assert_eq!(engine.snapshot().torrents.len(), 2);

        let mut args = json!({"labels": [label]});
        if explicit_ids {
            args["ids"] = json!([first, second]);
        }
        let batch = rpc.handle(json!({"method": "torrent-set", "arguments": args, "tag": 465}));
        tokio::pin!(batch);

        let ((second_entered, release_second), cold_id) = if explicit_ids {
            // Admit an engine-only add after set preparation so this unrelated row is
            // published with no daemon cache entry by the time the second edit starts.
            let (entered, release_first) =
                engine.gate_label_save(TorrentId(first), vec![label.into()]);
            tokio::select! {
                reply = &mut batch => panic!("set replied before its first save: {reply}"),
                result = watchdog(clock, entered) => result.expect("first label save").unwrap(),
            }
            let cold = engine.command(Command::AddMagnet {
                uri: format!("magnet:?xt=urn:btih:{}", "3".repeat(40)),
                incomplete_path: None,
                save_path: daemon.download_dir(),
                paused: true,
                preallocation: None,
                select_files_before_download: false,
                file_priorities: vec![],
                labels: vec![],
            });
            tokio::pin!(cold);
            poll_fn(|cx| {
                assert!(cold.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            let gate = engine.gate_label_save(TorrentId(second), vec![label.into()]);
            release_first.send(Ok(())).unwrap();
            let CommandOutcome::Added { id } =
                watchdog(clock, cold).await.expect("add cold row").unwrap()
            else {
                panic!("expected an added cold row")
            };
            assert!(engine.snapshot().torrents[&id].row.labels.is_empty());
            (gate, Some(id))
        } else {
            (
                engine.gate_label_save(TorrentId(second), vec![label.into()]),
                None,
            )
        };
        tokio::select! {
            reply = &mut batch => panic!("set replied before its second save: {reply}"),
            result = watchdog(clock, second_entered) => result.expect("second label save").unwrap(),
        }
        if explicit_ids {
            // Exercise a daemon tick while the cold row is present and the engine is busy.
            tokio::time::advance(Duration::from_secs(1)).await;
        }

        let get = |hash: &str, format: &str| {
            let request = json!({"method": "torrent-get", "arguments": {
                "ids": hash, "fields": ["id", "labels"], "format": format
            }});
            watchdog(clock, rpc.handle(request))
        };
        let first_reply = get(FIRST_HASH, "objects")
            .await
            .expect("snapshot read during a save");
        assert_eq!(
            first_reply,
            json!({"result": "success", "arguments": {
                "torrents": [{"id": first, "labels": [label]}]
            }})
        );
        let selector = super::ids::parse(&json!({"ids": FIRST_HASH})).unwrap();
        assert_eq!(
            watchdog(clock, ctx.torrent_service().resolve(selector))
                .await
                .expect("ID resolution during a save")
                .unwrap(),
            vec![TorrentId(first)]
        );
        assert_eq!(
            get(SECOND_HASH, "table")
                .await
                .expect("table read during a save"),
            json!({
                "result": "success", "arguments": {"torrents": [["id", "labels"], [second, []]]}
            })
        );
        tokio::select! {
            biased;
            reply = &mut batch => panic!("set replied while the save was held: {reply}"),
            () = ready(()) => {}
        }
        release_second.send(Ok(())).unwrap();
        assert_eq!(
            watchdog(clock, batch)
                .await
                .expect("bulk set after releasing the save"),
            json!({"result": "success", "arguments": {}, "tag": 465})
        );
        for (hash, id) in [(FIRST_HASH, first), (SECOND_HASH, second)] {
            assert_eq!(
                get(hash, "objects")
                    .await
                    .expect("snapshot read after bulk set"),
                json!({
                    "result": "success", "arguments": {"torrents": [{"id": id, "labels": [label]}]}
                })
            );
        }
        if let Some(id) = cold_id {
            assert!(engine.snapshot().torrents[&id].row.labels.is_empty());
        }
        watchdog(clock, daemon.stop()).await.expect("stop daemon");
    }

    #[tokio::test]
    async fn explicit_bulk_set_keeps_snapshot_get_and_resolution_responsive_with_a_cold_row() {
        let wall_clock = Handle::current();
        tokio::task::spawn_blocking(move || {
            Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap()
                .block_on(async {
                    // A blocking task prevents auto-advance while the engine is on its
                    // separate runtime. Operation watchdogs use the outer, real clock.
                    let (release, wait) = oneshot::channel();
                    let hold_clock = tokio::task::spawn_blocking(move || wait.blocking_recv());
                    assert_bulk_set_snapshot_visibility(true, &wall_clock).await;
                    release.send(()).unwrap();
                    hold_clock.await.unwrap().unwrap();
                });
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn all_torrents_bulk_set_exposes_the_committed_prefix() {
        assert_bulk_set_snapshot_visibility(false, &Handle::current()).await;
    }

    #[tokio::test]
    async fn transmission_tracker_list_and_id_based_edits_round_trip() {
        let daemon = TestDaemon::start();
        let rpc = daemon.rpc();
        let id = add_magnet(&rpc, FIRST_HASH, true).await;
        let set = |mut args: Value| {
            args["ids"] = json!([id]);
            rpc.handle(json!({"method": "torrent-set", "arguments": args}))
        };
        let get = || async {
            let reply = rpc
                .handle(json!({"method": "torrent-get", "arguments": {
                    "ids": [id], "fields": ["trackerList", "trackers"]
                }}))
                .await;
            assert_eq!(reply["result"], "success", "{reply}");
            reply["arguments"]["torrents"][0].clone()
        };
        let first = "https://first.example/announce";
        let backup = "http://backup.example/announce";
        let udp = "udp://second.example:6969/announce";
        let added = "https://third.example/announce";
        let replacement = "https://replaced.example/announce";

        let text = format!("  {first}  \r\n{backup}\r\n\r\n{udp}\r\n");
        assert_eq!(set(json!({"trackerList": text})).await["result"], "success");
        let initial = get().await;
        assert_eq!(
            initial["trackerList"],
            format!("{backup}\n{first}\n\n{udp}\n")
        );
        assert_eq!(initial["trackers"][2]["tier"], 1);
        let id_of = |rows: &Value, url: &str| {
            rows["trackers"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["announce"] == url)
                .unwrap()["id"]
                .as_u64()
                .unwrap()
        };
        let keep = id_of(&initial, first);
        let edit = id_of(&initial, backup);
        let remove = id_of(&initial, udp);

        assert_eq!(
            set(json!({"trackerAdd": [false, first, "bad", added]})).await["result"],
            "success"
        );
        assert_eq!(
            set(json!({"trackerAdd": [first]})).await["result"],
            "error setting announce list"
        );
        assert_eq!(
            set(json!({"trackerRemove": [true, u64::MAX, remove]})).await["result"],
            "success"
        );
        assert_eq!(
            set(json!({"trackerReplace": [edit, "bad", edit, replacement, u64::MAX]})).await["result"],
            "success"
        );
        assert_eq!(
            set(json!({"trackerReplace": [edit, udp]})).await["result"],
            "error setting announce list"
        );
        let edited = get().await;
        assert_eq!(
            edited["trackerList"],
            format!("{first}\n{replacement}\n\n{added}\n")
        );
        assert_eq!(id_of(&edited, first), keep);
        assert_ne!(id_of(&edited, replacement), edit);

        assert_eq!(
            set(json!({"trackerList": format!("{first}\n{first}\n")})).await["result"],
            "Invalid tracker list"
        );
        assert_eq!(
            set(json!({"trackerList": "https:tracker.example/announce?next=http://example.org"}))
                .await["result"],
            "Invalid tracker list"
        );
        assert_eq!(get().await, edited);
        assert_eq!(
            set(json!({"trackerList": edited["trackerList"]})).await["result"],
            "success"
        );
        let rebuilt = get().await;
        assert_eq!(rebuilt["trackerList"], edited["trackerList"]);
        for url in [first, replacement, added] {
            assert_ne!(id_of(&rebuilt, url), id_of(&edited, url));
        }
        assert_eq!(
            set(json!({"trackerRemove": [keep]})).await["result"],
            "error setting announce list"
        );
        assert_eq!(get().await, rebuilt);
        assert_eq!(set(json!({"trackerList": ""})).await["result"], "success");
        assert_eq!(get().await, json!({"trackerList": "", "trackers": []}));
        daemon.stop().await;
    }

    #[tokio::test]
    async fn torrent_set_limits_are_read_back_from_the_engine() {
        let d = TestDaemon::start();
        let rpc = d.rpc();
        let id = add_magnet(&rpc, FIRST_HASH, true).await;
        let other_id = add_magnet(&rpc, SECOND_HASH, true).await;
        let set = |mut args: Value| {
            args["ids"] = json!([id]);
            rpc.handle(json!({"method": "torrent-set", "arguments": args}))
        };
        let get = || async {
            let reply = rpc
                .handle(
                    json!({"method": "torrent-get", "arguments": {"ids": [id], "fields": [
                        "downloadLimit", "downloadLimited", "uploadLimit", "uploadLimited",
                        "honorsSessionLimits", "peer-limit", "maxConnectedPeers"
                    ]}}),
                )
                .await;
            assert_eq!(reply["result"], "success", "{reply}");
            reply["arguments"]["torrents"][0].clone()
        };
        let r = set(json!({
            "downloadLimit": 256, "downloadLimited": true, "uploadLimit": 72, "uploadLimited": true
        }))
        .await;
        assert_eq!(r["result"], "success", "{r}");
        let peers = d.context().engine_settings.max_peers_per_torrent;
        assert_eq!(
            get().await,
            json!({"downloadLimit": 256, "downloadLimited": true, "uploadLimit": 72,
                "uploadLimited": true, "honorsSessionLimits": true, "peer-limit": peers,
                "maxConnectedPeers": peers})
        );

        let r = set(json!({"downloadLimited": false, "uploadLimit": 0})).await;
        assert_eq!(r["result"], "success", "{r}");
        let row = get().await;
        assert_eq!(row["downloadLimit"], 256);
        assert_eq!(row["downloadLimited"], false);
        assert_eq!(row["uploadLimit"], 0);
        assert_eq!(row["uploadLimited"], true);

        d.context()
            .engine
            .command(Command::SetLimits {
                scope: LimitScope::Torrent { id: TorrentId(id) },
                limits: Limits {
                    upload: Some(33_000),
                    download: Some(99_000),
                },
            })
            .await
            .unwrap();
        let row = get().await;
        assert_eq!(row["downloadLimit"], 99);
        assert_eq!(row["downloadLimited"], true);
        assert_eq!(row["uploadLimit"], 33);
        assert_eq!(row["uploadLimited"], true);

        let rejected = set(
            json!({"peer-limit": peers + 1, "honorsSessionLimits": false,
            "downloadLimit": 500}),
        )
        .await;
        assert_eq!(
            rejected["result"],
            "unsupported arguments: honorsSessionLimits, peer-limit"
        );
        assert_eq!(get().await, row);
        let echoed = set(json!({"peer-limit": peers, "honorsSessionLimits": true,
            "downloadLimit": 450, "seedRatioMode": 1, "seedRatioLimit": 1.5}))
        .await;
        assert_eq!(echoed["result"], "success", "{echoed}");
        let other = rpc
            .handle(json!({"method": "torrent-set", "arguments": {
                "ids": [other_id], "downloadLimit": 86, "downloadLimited": false
            }}))
            .await;
        assert_eq!(other["result"], "success", "{other}");
        let library = rpc
            .handle(json!({"method": "torrent-get", "arguments": {
                "fields": ["id", "downloadLimit", "downloadLimited", "seedRatioMode", "peer-limit"]
            }}))
            .await;
        assert_eq!(library["result"], "success", "{library}");
        let rows = library["arguments"]["torrents"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.contains(
            &json!({"id": id, "downloadLimit": 450, "downloadLimited": true,
            "seedRatioMode": 1, "peer-limit": peers})
        ));
        assert!(rows.contains(
            &json!({"id": other_id, "downloadLimit": 86, "downloadLimited": false,
            "seedRatioMode": 0, "peer-limit": peers})
        ));
        d.stop().await;
    }

    #[tokio::test]
    async fn torrent_get_combines_file_selection_rate_limits_and_trackers_in_one_table() {
        let daemon = TestDaemon::start();
        let rpc = daemon.rpc();
        let payload = daemon.state_dir().join("episode.bin");
        std::fs::write(&payload, b"episode").unwrap();
        let torrent = create_torrent(
            &CreateOptions {
                source: payload,
                output: daemon.state_dir().join("episode.torrent"),
                format: CreateFormat::V1,
                piece_size: None,
                trackers: vec![],
                web_seeds: vec![],
                comment: None,
                private: false,
                overwrite: false,
            },
            &CancelToken::default(),
            |_| {},
        )
        .unwrap();
        let metainfo = base64::engine::general_purpose::STANDARD
            .encode(std::fs::read(torrent.output).unwrap());
        let added = rpc
            .handle(json!({"method": "torrent-add", "arguments": {
                "metainfo": metainfo, "paused": true
            }}))
            .await;
        assert_eq!(added["result"], "success", "{added}");
        let id = &added["arguments"]["torrent-added"]["id"];
        let tracker_list = "https://tracker.example/announce\n";
        let updated = rpc
            .handle(json!({"method": "torrent-set", "arguments": {
                "ids": [id], "priority-high": [0], "downloadLimit": 42, "downloadLimited": true,
                "seedRatioLimit": 1.5, "seedRatioMode": 1, "trackerList": tracker_list
            }}))
            .await;
        assert_eq!(updated["result"], "success", "{updated}");

        let fields = json!([
            "id",
            "files",
            "fileStats",
            "wanted",
            "priorities",
            "downloadLimit",
            "downloadLimited",
            "seedRatioLimit",
            "seedRatioMode",
            "trackerList"
        ]);
        let reply = rpc
            .handle(json!({"method": "torrent-get", "arguments": {
                "ids": [id], "fields": fields, "format": "table"
            }}))
            .await;
        assert_eq!(reply["result"], "success", "{reply}");
        assert_eq!(
            reply["arguments"]["torrents"],
            json!([
                fields,
                [
                    id,
                    [{"name": "episode.bin", "length": 7, "bytesCompleted": 0}],
                    [{"bytesCompleted": 0, "wanted": true, "priority": 1}],
                    [1], [1], 42, true, 1.5, 1, tracker_list
                ]
            ])
        );
        daemon.stop().await;
    }

    #[tokio::test]
    async fn moving_a_restored_paused_magnet_clears_rpc_completion_at_the_empty_path() {
        let dir = tempfile::tempdir().expect("temp dir");
        let state = dir.path().join("state");
        let src = dir.path().join("downloads");
        let dst = src.join("moved");
        std::fs::create_dir(&src).unwrap();
        std::fs::write(src.join("payload"), b"x").unwrap();

        // A persisted one-piece magnet, with cached v1 info for the payload above.
        const HASH: &str = "71a3540ffb2b1855ef29cb27a921eba01b57566a";
        const INFO: &[u8] = b"d6:lengthi1e4:name7:payload12:piece lengthi16384e6:pieces20:\x11\xf6\xad\x8e\xc5\x2a\x29\x84\xab\xaa\xfd\x7c\x3b\x51\x65\x03\x78\x5c\x20\x72e";
        let resume = state.join("resume");
        std::fs::create_dir_all(&resume).unwrap();
        std::fs::write(resume.join(format!("{HASH}.info")), INFO).unwrap();
        std::fs::write(
            state.join("torrents.json"),
            json!({"version": 1, "next_id": 2, "torrents": [{
                "id": "1",
                "source": {"type": "magnet", "uri": format!("magnet:?xt=urn:btih:{HASH}")},
                "save_path": src,
                "paused": true,
                "verified_bytes": 1,
                "seeding_goal_reached": true,
                "selection": {
                    "pieces_total": 1, "total_bytes": 1, "wanted_bytes": 1,
                    "wanted_verified_bytes": 1
                }
            }]})
            .to_string(),
        )
        .unwrap();
        let daemon = TestDaemon::start_in(dir);
        let rpc = daemon.rpc();
        let read = || async {
            let reply = rpc
                .handle(
                    json!({"method": "torrent-get", "arguments": {"ids": [1], "fields": [
                        "downloadDir", "sizeWhenDone", "leftUntilDone", "percentDone",
                        "percentComplete", "haveValid", "isFinished"
                    ]}}),
                )
                .await;
            assert_eq!(reply["result"], "success", "{reply}");
            reply["arguments"]["torrents"][0].clone()
        };
        assert_eq!(
            read().await,
            json!({"downloadDir": src, "sizeWhenDone": 1, "leftUntilDone": 0,
                "percentDone": 1.0, "percentComplete": 1.0, "haveValid": 1, "isFinished": true})
        );
        let moved = rpc
            .handle(json!({"method": "torrent-set-location", "arguments": {
                "ids": [1], "location": dst, "move": true
            }}))
            .await;
        assert_eq!(moved["result"], "success", "{moved}");
        assert_eq!(std::fs::read(src.join("payload")).unwrap(), b"x");
        assert!(!dst.join("payload").exists());
        assert_eq!(
            read().await,
            json!({"downloadDir": dst, "sizeWhenDone": 1, "leftUntilDone": 1,
                "percentDone": 0.0, "percentComplete": 0.0, "haveValid": 0, "isFinished": false})
        );
        daemon.stop().await;
    }

    #[tokio::test]
    async fn torrent_get_distinguishes_selected_completion_from_a_seeding_goal_stop() {
        const PIECE: usize = 16 * 1024;
        let daemon = TestDaemon::start();
        let rpc = daemon.rpc();
        let payload = daemon.download_dir().join("selected");
        std::fs::create_dir(&payload).expect("payload directory");
        std::fs::write(payload.join("a-wanted.bin"), vec![1; PIECE]).expect("wanted file");
        let skipped = payload.join("b-skipped.bin");
        std::fs::write(&skipped, vec![2; PIECE]).expect("skipped file");
        let created = create_torrent(
            &CreateOptions {
                source: payload,
                output: daemon.state_dir().join("selected.torrent"),
                format: CreateFormat::V1,
                piece_size: Some(PIECE as u32),
                trackers: vec![],
                web_seeds: vec![],
                comment: None,
                private: false,
                overwrite: false,
            },
            &CancelToken::default(),
            |_| {},
        )
        .expect("multi-file metainfo");
        std::fs::remove_file(skipped).expect("only the wanted file is on disk");
        let metainfo = base64::engine::general_purpose::STANDARD
            .encode(std::fs::read(created.output).expect("read torrent"));
        let added = rpc
            .handle(json!({"method": "torrent-add", "arguments": {
                "metainfo": metainfo, "paused": true
            }}))
            .await;
        assert_eq!(added["result"], "success", "{added}");
        let id = added["arguments"]["torrent-added"]["id"]
            .as_u64()
            .expect("numeric id");
        daemon
            .context()
            .engine
            .command(Command::SetFilePriority {
                id: TorrentId(id),
                file_index: FileIndex(1),
                priority: FilePriority::Skip,
            })
            .await
            .expect("select the first file");

        assert_eq!(
            rpc.handle(json!({"method": "torrent-start", "arguments": {"ids": [id]}}))
                .await["result"],
            "success"
        );
        let read = || async {
            let reply = rpc
                .handle(
                    json!({"method": "torrent-get", "arguments": {"ids": [id], "fields": [
                        "percentDone", "percentComplete", "sizeWhenDone", "leftUntilDone",
                        "desiredAvailable", "haveValid", "status", "isFinished"
                    ]}}),
                )
                .await;
            assert_eq!(reply["result"], "success", "{reply}");
            reply["arguments"]["torrents"][0].clone()
        };
        let wait_for = |status| async move {
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let row = read().await;
                    if row["status"] == status {
                        return row;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("torrent reached the expected status")
        };
        let complete: Value = json!({
            "percentDone": 1.0, "percentComplete": 0.5, "sizeWhenDone": PIECE,
            "leftUntilDone": 0, "desiredAvailable": 0, "haveValid": PIECE,
            "status": 6, "isFinished": false
        });
        assert_eq!(wait_for(6).await, complete);

        assert_eq!(
            rpc.handle(json!({"method": "torrent-stop", "arguments": {"ids": [id]}}))
                .await["result"],
            "success"
        );
        let mut stopped = complete.clone();
        stopped["status"] = json!(0);
        assert_eq!(wait_for(0).await, stopped);
        let set = rpc
            .handle(json!({"method": "torrent-set", "arguments": {
                "ids": [id], "seedRatioMode": 1, "seedRatioLimit": 0
            }}))
            .await;
        assert_eq!(set["result"], "success", "{set}");
        assert_eq!(read().await, stopped);
        assert_eq!(
            rpc.handle(json!({"method": "torrent-start", "arguments": {"ids": [id]}}))
                .await["result"],
            "success"
        );
        stopped["isFinished"] = json!(true);
        assert_eq!(wait_for(0).await, stopped);
        daemon
            .context()
            .engine
            .command(Command::SetFilePriority {
                id: TorrentId(id),
                file_index: FileIndex(1),
                priority: FilePriority::Normal,
            })
            .await
            .expect("want the missing file while paused for the goal");
        // Expanding a diverted selection rechecks its backing data before restoring
        // verified progress. The priority reply acknowledges the edit, not that scan.
        let rechecked = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let row = read().await;
                if row["haveValid"] == PIECE {
                    break row;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the paused selection finished rechecking");
        assert_eq!(
            rechecked,
            json!({
                "percentDone": 0.5, "percentComplete": 0.5, "sizeWhenDone": 2 * PIECE,
                "leftUntilDone": PIECE, "desiredAvailable": 0, "haveValid": PIECE,
                "status": 0, "isFinished": false
            })
        );
        daemon
            .context()
            .engine
            .command(Command::SetFilePriority {
                id: TorrentId(id),
                file_index: FileIndex(1),
                priority: FilePriority::Skip,
            })
            .await
            .expect("restore the selection");
        assert_eq!(
            rpc.handle(json!({"method": "torrent-start", "arguments": {"ids": [id]}}))
                .await["result"],
            "success"
        );
        assert_eq!(wait_for(6).await, complete);
        daemon.stop().await;
    }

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
    async fn malformed_remove_requests_leave_torrents_in_the_library() {
        let d = TestDaemon::start();
        let rpc = d.rpc();
        let id = add_magnet(&rpc, FIRST_HASH, true).await;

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
        for arguments in [
            json!({"id": null}),
            json!({"id": "invalid hash"}),
            json!({"ids": null, "id": id}),
        ] {
            let response = rpc
                .handle(json!({"method": "torrent-remove", "arguments": arguments}))
                .await;
            assert_eq!(response["result"], "invalid ids", "{arguments}");
        }
        let listed = rpc
            .handle(json!({"method": "torrent-get", "arguments": {"fields": ["id"]}}))
            .await;
        assert_eq!(listed["arguments"]["torrents"], json!([{"id": id}]));
        d.stop().await;
    }

    #[tokio::test]
    async fn torrent_remove_with_singular_id_removes_only_the_selected_torrent() {
        let d = TestDaemon::start();
        let rpc = d.rpc();
        let first = add_magnet(&rpc, FIRST_HASH, true).await;
        let second = add_magnet(&rpc, SECOND_HASH, true).await;

        let response = rpc
            .handle(json!({"method": "torrent-remove", "arguments": {"id": first}}))
            .await;
        assert_eq!(response["result"], "success", "{response}");

        let request = json!({"method": "torrent-get", "arguments": {"fields": ["id"]}});
        let listed = rpc.handle(request.clone()).await;
        assert_eq!(listed["arguments"]["torrents"], json!([{"id": second}]));

        let response = rpc.handle(json!({"method": "torrent-remove"})).await;
        assert_eq!(response["result"], "success", "{response}");
        let listed = rpc.handle(request).await;
        assert_eq!(listed["arguments"]["torrents"], json!([]));
        d.stop().await;
    }

    #[tokio::test]
    async fn torrent_stop_with_singular_hash_stops_only_the_selected_torrent() {
        let d = TestDaemon::start();
        let rpc = d.rpc();
        let first = add_magnet(&rpc, FIRST_HASH, false).await;
        let second = add_magnet(&rpc, SECOND_HASH, false).await;

        let request = json!({"method": "torrent-get", "arguments": {
            "ids": [first, second], "fields": ["id", "status"]
        }});
        let before = rpc.handle(request.clone()).await;
        assert_eq!(
            before["arguments"]["torrents"],
            json!([{"id": first, "status": 4}, {"id": second, "status": 4}])
        );

        let response = rpc
            .handle(json!({"method": "torrent-stop", "arguments": {"id": FIRST_HASH}}))
            .await;
        assert_eq!(response["result"], "success", "{response}");

        let after = rpc.handle(request).await;
        assert_eq!(
            after["arguments"]["torrents"],
            json!([{"id": first, "status": 0}, {"id": second, "status": 4}])
        );
        d.stop().await;
    }

    #[tokio::test]
    async fn torrent_get_and_set_accept_the_singular_selector() {
        let d = TestDaemon::start();
        let rpc = d.rpc();
        let first = add_magnet(&rpc, FIRST_HASH, true).await;
        let second = add_magnet(&rpc, SECOND_HASH, true).await;

        let response = rpc
            .handle(json!({"method": "torrent-set", "arguments": {
                "id": [first], "labels": ["selected"]
            }}))
            .await;
        assert_eq!(response["result"], "success", "{response}");

        for (hash, id, labels) in [
            (FIRST_HASH, first, json!(["selected"])),
            (SECOND_HASH, second, json!([])),
        ] {
            let listed = rpc
                .handle(json!({"method": "torrent-get", "arguments": {
                    "id": hash, "fields": ["id", "labels"]
                }}))
                .await;
            assert_eq!(
                listed["arguments"]["torrents"],
                json!([{"id": id, "labels": labels}])
            );
        }
        d.stop().await;
    }
}
