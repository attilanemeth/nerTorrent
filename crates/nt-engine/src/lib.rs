//! The nertorrent BitTorrent engine, packaged for embedding in a user interface.
//!
//! [`Engine`] owns a tokio runtime on dedicated threads and one actor task that owns every
//! torrent entry (one owner per state). Clients send [`Command`]s
//! in, read the latest [`Snapshot`] and consume bounded alerts.
//! No lock is held across an `.await`.
//!
//! The data types live in the [`nt_api`] crate, re-exported here, so depending on
//! `nt-engine` alone is enough. The repository's `docs/ENGINE_API.md` is a guide to building
//! a UI on top of this crate, and `crates/nt-engine/examples/embed.rs` is a complete program.
//!
//! # Example
//!
//! ```no_run
//! use nt_engine::nt_api::command::{Command, CommandOutcome};
//! use nt_engine::{Engine, EngineConfig, EngineSettings};
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! // Starts its own runtime; `start` is not async and works from any thread.
//! let engine = Engine::start(EngineConfig {
//!     state_dir: nt_engine::default_state_dir().ok_or("no home directory")?,
//!     settings: EngineSettings::default(),
//! })?;
//!
//! let CommandOutcome::Added { id } = engine
//!     .command(Command::AddMagnet {
//!         uri: "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567".into(),
//!         save_path: "/tmp/downloads".into(),
//!         paused: false,
//!         preallocation: None,
//!         labels: vec![], // optional tags
//!     })
//!     .await?
//! else {
//!     return Err("unexpected reply".into());
//! };
//!
//! // Poll about once a second: the snapshot for the list, alerts for events.
//! if let Some(t) = engine.snapshot().torrents.get(&id) {
//!     println!("{} {:?} {}%", t.row.name, t.row.state, t.row.progress.as_ppm() / 10_000);
//! }
//! for alert in engine.drain_alerts(256).await {
//!     println!("{alert:?}");
//! }
//!
//! engine.shutdown().await;
//! # Ok(())
//! # }
//! ```
//!
//! # Behaviour
//!
//! Pause keeps the torrent registered in the session (`TorrentHandle::pause`: no peers, no
//! announces, output files still reserved) and resume undoes it. A torrent that was paused
//! when the engine stopped is not started again until it is resumed (or rechecked). The
//! torrent list lives in `<state_dir>/torrents.json` and is restored on the next start.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod actor;
pub mod create;
pub mod detail;
mod row;
pub mod settings;
mod store;

use std::fmt;
use std::io;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use nt_api::TorrentId;
use nt_api::alert::Alert;
use nt_api::command::{
    Command, CommandError, CommandErrorCode, CommandResult, DetailParts, Limits, SeedingGoals,
};
use nt_api::snapshot::{SeedingGoalsView, Snapshot, TorrentDetail as DetailTables};
use tokio::sync::{mpsc, oneshot};

pub use detail::{EngineStatus, FileDetail, StatsDetail, TorrentDetail};
/// The engine's data contract (commands, snapshots, alerts), re-exported so a UI can depend
/// on `nt-engine` alone.
pub use nt_api;
pub use settings::{Encryption, EngineSettings, ProxyKind, ProxySettings, Utp};

/// How to start the engine.
#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// Holds `torrents.json`, the kept `.torrent` files and, if enabled, resume data.
    /// Created if missing. Use one directory per engine: two engines must not share it.
    /// [`default_state_dir`] is the one the desktop app and `nt` use.
    pub state_dir: PathBuf,
    /// Startup settings, including the alert queue capacity.
    pub settings: EngineSettings,
}

/// Canonical paths captured when a remote host authorizes a save directory.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SavePathScope {
    /// The canonical allowed directory, including any missing suffix at authorization.
    pub allowed_root: PathBuf,
    /// The authorized canonical destination, including any missing suffix.
    pub resolved_path: PathBuf,
}

impl SavePathScope {
    /// Creates the authorized directory on a blocking worker using the storage checks.
    ///
    /// # Errors
    /// Returns an error if a component is unsafe or cannot be accessed or created.
    pub fn create_directory(&self) -> io::Result<()> {
        nt_storage::bound::SaveDirectory::open_within(
            &self.resolved_path,
            Some(&self.allowed_root),
            true,
        )
        .map(drop)
    }
}

/// A torrent settings edit computed from the engine's current values.
#[derive(Debug, Default)]
pub struct TorrentSettingsUpdate {
    /// Replace the rate limits when provided.
    pub limits: Option<Limits>,
    /// Keep the override with `None`, inherit with `Some(None)`, or set custom goals
    /// with `Some(Some(goals))`.
    pub seeding_goals: Option<Option<SeedingGoals>>,
}

type EditTorrentSettings =
    Box<dyn FnOnce(Limits, SeedingGoalsView) -> TorrentSettingsUpdate + Send>;

pub(crate) enum Msg {
    Command(Command, oneshot::Sender<CommandResult>),
    ScopedCommand(Command, SavePathScope, oneshot::Sender<CommandResult>),
    EditTorrentSettings(
        TorrentId,
        EditTorrentSettings,
        oneshot::Sender<Result<Limits, CommandError>>,
    ),
    Detail(TorrentId, bool, oneshot::Sender<Option<TorrentDetail>>),
    DetailTables {
        id: TorrentId,
        include: DetailParts,
        max_files: usize,
        reply: oneshot::Sender<Result<(DetailTables, usize), CommandError>>,
    },
    SaveTorrent(
        TorrentId,
        PathBuf,
        oneshot::Sender<Result<(), CommandError>>,
    ),
    MagnetUri(TorrentId, oneshot::Sender<Option<String>>),
    PopAlert(oneshot::Sender<Option<Alert>>),
    DrainAlerts(usize, oneshot::Sender<Vec<Alert>>),
    Shutdown(oneshot::Sender<()>),
}

#[derive(Default)]
pub(crate) struct Shared {
    publication: Mutex<(Arc<Snapshot>, EngineStatus)>,
}

impl Shared {
    fn snapshot(&self) -> Arc<Snapshot> {
        Arc::clone(
            &self
                .publication
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .0,
        )
    }

    fn snapshot_with_status(&self) -> (Arc<Snapshot>, EngineStatus) {
        self.publication
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// A running engine.
///
/// `Engine` is `Send + Sync`: wrap it in an [`Arc`] to use it from several threads or tasks.
/// The `async` methods only send a message to the engine's actor and wait for the reply, so
/// they can be awaited from any async runtime (tokio, a UI framework's executor, or
/// `futures::executor::block_on` on a plain thread). The non-async getters
/// ([`snapshot`](Self::snapshot), [`status`](Self::status),
/// [`snapshot_with_status`](Self::snapshot_with_status)) read the latest publication.
///
/// Call [`shutdown`](Self::shutdown) before dropping it so the torrents save their resume
/// data; dropping alone stops the runtime without that.
pub struct Engine {
    runtime: Mutex<Option<tokio::runtime::Runtime>>,
    tx: mpsc::Sender<Msg>,
    shared: Arc<Shared>,
}

impl fmt::Debug for Engine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Engine").finish_non_exhaustive()
    }
}

/// The per-user directory for state that survives restarts (the same one `nt` uses).
#[must_use]
pub fn default_state_dir() -> Option<PathBuf> {
    let var = |k: &str| {
        std::env::var_os(k)
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
    };
    if cfg!(windows) {
        var("APPDATA").map(|d| d.join("nertorrent"))
    } else if cfg!(target_os = "macos") {
        var("HOME").map(|d| d.join("Library/Application Support/nertorrent"))
    } else {
        var("XDG_DATA_HOME")
            .filter(|d| d.is_absolute())
            .or_else(|| var("HOME").map(|d| d.join(".local/share")))
            .map(|d| d.join("nertorrent"))
    }
}

fn stopped() -> CommandError {
    CommandError {
        code: CommandErrorCode::EngineStopped,
        message: "the engine has stopped".into(),
    }
}

impl Engine {
    /// Starts the runtime, the session and the actor, and restores the saved torrents.
    ///
    /// Safe to call from any thread, including one that is inside another runtime.
    /// An invalid list or a list over 64 MiB or 100,000 entries is reported and moved
    /// aside as `torrents.json.corrupt` before starting with an empty library.
    ///
    /// # Errors
    /// The runtime, the listen socket or the state directory could not be set up, or
    /// the torrent list could not be read or moved aside.
    pub fn start(config: EngineConfig) -> io::Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(
                config
                    .settings
                    .worker_threads
                    .map_or_else(nt_session::default_worker_threads, |n| n.clamp(1, 16)),
            )
            .thread_name("nt-engine")
            .enable_all()
            .build()?;
        let shared = Arc::new(Shared::default());
        let (tx, rx) = mpsc::channel(256);
        // A fresh thread has no runtime context, so `block_on` is allowed even when the
        // caller is async.
        let started = std::thread::scope(|s| {
            s.spawn(|| runtime.block_on(actor::Actor::new(config, Arc::clone(&shared))))
                .join()
                .map_err(|_| io::Error::other("engine start panicked"))?
        });
        let actor = match started {
            Ok(a) => a,
            Err(e) => {
                // Dropping a runtime can panic inside an async context; this cannot.
                runtime.shutdown_background();
                return Err(e);
            }
        };
        runtime.spawn(actor.run(rx));
        Ok(Self {
            runtime: Mutex::new(Some(runtime)),
            tx,
            shared,
        })
    }

    async fn ask<T>(&self, make: impl FnOnce(oneshot::Sender<T>) -> Msg) -> Option<T> {
        let (tx, rx) = oneshot::channel();
        self.tx.send(make(tx)).await.ok()?;
        rx.await.ok()
    }

    /// Runs a command. Adds are accepted once validated and progress shows up in snapshots.
    /// Changes to the publication are visible through [`Self::snapshot_with_status`]
    /// before the reply.
    ///
    /// A known output conflict with a library torrent returns
    /// [`CommandErrorCode::Duplicate`], including for paused adds. A magnet's output is
    /// checked once its metadata arrives and a conflict then appears as a torrent error.
    /// Removal updates the saved list before it schedules cleanup. A list save failure
    /// leaves the entry in the library and returns an I/O error. Overlapping legacy
    /// entries keep their payload when removed.
    pub async fn command(&self, cmd: Command) -> CommandResult {
        self.ask(|r| Msg::Command(cmd, r))
            .await
            .unwrap_or_else(|| Err(stopped()))
    }

    /// Runs an add or move with the canonical path scope supplied by a trusted host.
    /// The original command path remains visible to clients. The scope is saved with
    /// the torrent and checked again when storage is used, including after a restart.
    ///
    /// # Errors
    /// Rejects unsupported commands, out-of-scope destinations and filesystem errors.
    pub async fn command_with_save_scope(
        &self,
        cmd: Command,
        scope: SavePathScope,
    ) -> CommandResult {
        self.ask(|reply| Msg::ScopedCommand(cmd, scope, reply))
            .await
            .unwrap_or_else(|| Err(stopped()))
    }

    /// Computes and applies an edit in a single actor turn, returning the previous limits.
    /// The callback runs on the engine actor and should only compute the update; it must
    /// not block or call back into the engine.
    ///
    /// # Errors
    /// Returns an error if the torrent is absent or the engine cannot apply the edit.
    pub async fn update_torrent_settings(
        &self,
        id: TorrentId,
        update: impl FnOnce(Limits, SeedingGoalsView) -> TorrentSettingsUpdate + Send + 'static,
    ) -> Result<Limits, CommandError> {
        self.ask(|reply| Msg::EditTorrentSettings(id, Box::new(update), reply))
            .await
            .unwrap_or_else(|| Err(stopped()))
    }

    /// The latest published snapshot. The engine samples about once a second and keeps the
    /// same `Arc` while rows, session fields and [`EngineStatus`] are unchanged.
    /// Command effects on these fields are published before the reply. Identical or
    /// failed commands advance the version only if the sampled publication changes.
    /// Versions strictly increase within this engine instance. A status-only change
    /// advances the version with an empty snapshot patch.
    #[must_use]
    pub fn snapshot(&self) -> Arc<Snapshot> {
        self.shared.snapshot()
    }

    /// Reads the latest snapshot and the engine status from the same publication.
    #[must_use]
    pub fn snapshot_with_status(&self) -> (Arc<Snapshot>, EngineStatus) {
        self.shared.snapshot_with_status()
    }

    /// Takes the oldest retained alert. Returns `None` if the queue is empty or the engine
    /// has stopped. This does not wait for new alerts to arrive.
    pub async fn pop_alert(&self) -> Option<Alert> {
        self.ask(Msg::PopAlert).await.flatten()
    }

    /// Takes up to `max` retained alerts in FIFO order in a single actor request.
    /// Returns an empty vector if `max` is zero, the queue is empty or the engine has stopped.
    pub async fn drain_alerts(&self, max: usize) -> Vec<Alert> {
        if max == 0 {
            return Vec::new();
        }
        self.ask(|reply| Msg::DrainAlerts(max, reply))
            .await
            .unwrap_or_default()
    }

    /// The latest published listen port, port mapping, uTP and DHT status.
    /// Use [`Self::snapshot_with_status`] to read it alongside its snapshot.
    #[must_use]
    pub fn status(&self) -> EngineStatus {
        self.shared
            .publication
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .1
            .clone()
    }

    /// Metainfo and statistics for one torrent, including its full file list.
    pub async fn detail(&self, id: TorrentId) -> Option<TorrentDetail> {
        self.ask(|r| Msg::Detail(id, true, r)).await.flatten()
    }

    /// Metainfo and statistics for a detail pane, with the file list omitted.
    pub async fn detail_summary(&self, id: TorrentId) -> Option<TorrentDetail> {
        self.ask(|r| Msg::Detail(id, false, r)).await.flatten()
    }

    /// Samples the selected detail tables, like [`Command::GetTorrentDetail`], with
    /// at most `max_files` file rows in metainfo order. The second result is the total
    /// number of listable files, or zero if the file table was not requested.
    ///
    /// # Errors
    /// The torrent is unknown, its actor stopped while sampling, or the engine has stopped.
    pub async fn detail_tables(
        &self,
        id: TorrentId,
        include: DetailParts,
        max_files: usize,
    ) -> Result<(DetailTables, usize), CommandError> {
        self.ask(|reply| Msg::DetailTables {
            id,
            include,
            max_files,
            reply,
        })
        .await
        .unwrap_or_else(|| Err(stopped()))
    }

    /// Writes the torrent as a `.torrent` file (needs its metadata).
    ///
    /// # Errors
    /// The torrent is unknown, has no metadata yet, or the file cannot be written.
    pub async fn save_torrent(&self, id: TorrentId, path: PathBuf) -> Result<(), CommandError> {
        self.ask(|r| Msg::SaveTorrent(id, path, r))
            .await
            .unwrap_or_else(|| Err(stopped()))
    }

    /// A `magnet:` link for the torrent.
    pub async fn magnet_uri(&self, id: TorrentId) -> Option<String> {
        self.ask(|r| Msg::MagnetUri(id, r)).await.flatten()
    }

    /// Stops every torrent (writing resume data), the DHT and port mappings. Idempotent.
    pub async fn shutdown(&self) {
        let _ = self.ask(Msg::Shutdown).await;
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        let rt = self
            .runtime
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(rt) = rt {
            // Never blocks, so dropping inside an async context is fine. Call `shutdown`
            // first to stop the torrents cleanly.
            rt.shutdown_background();
        }
    }
}
