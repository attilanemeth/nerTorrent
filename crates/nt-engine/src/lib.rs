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
//!         select_files_before_download: false,
//!         file_priorities: vec![],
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
mod rate_history;
mod row;
pub mod settings;
/// Metainfo-indexed file projections and ordered file selection edits.
pub mod files {
    pub use nt_session::{
        FilePriority, FileSelectionAction, FileSelectionEdit, FileTable, FileTableRequest,
        FileTableRow,
    };
}
mod state_lock;
mod store;

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use nt_api::alert::Alert;
use nt_api::command::{
    Command, CommandError, CommandErrorCode, CommandOutcome, CommandResult, DetailParts,
    FilePriority, Limits, SeedingGoals,
};
use nt_api::snapshot::{RateHistory, SeedingGoalsView, Snapshot, TorrentDetail as DetailTables};
use nt_api::{FileIndex, TorrentId};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};

pub use detail::{
    EngineStatus, FileDetail, NetworkBindingStatus, SessionNetworkStatus, StatsDetail,
    TorrentDetail, TorrentSettings, TorrentSettingsSnapshot,
};
/// The engine's data contract (commands, snapshots, alerts), re-exported so a UI can depend
/// on `nt-engine` alone.
pub use nt_api;
// Shared validation for frontends preparing tracker edits.
pub use nt_session::{MAX_EDITED_TRACKERS, MAX_TRACKER_URL_BYTES, validate_tracker_tiers};
pub use nt_session::{NetworkInterfaceInfo, network_interfaces};
pub use settings::{Encryption, EngineSettings, NetworkInterface, ProxyKind, ProxySettings, Utp};

/// How to start the engine.
#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// Holds `torrents.json`, the kept `.torrent` files and, if enabled, resume data.
    /// Created if missing, resolved at startup and locked exclusively while in use.
    /// [`default_state_dir`] is the one the desktop app and `nt` use.
    pub state_dir: PathBuf,
    /// Startup settings, including the alert queue capacity.
    pub settings: EngineSettings,
}

/// A failure to start an [`Engine`].
#[derive(Debug)]
pub enum StartError {
    /// Another engine holds the exclusive state directory lock.
    StateDirInUse {
        /// The resolved state directory.
        path: PathBuf,
        /// The last recorded process ID, if readable.
        pid: Option<u32>,
    },
    /// The runtime, session or persistent state could not be set up.
    Io(io::Error),
}

impl fmt::Display for StartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::StateDirInUse { path, pid } => {
                write!(
                    f,
                    "state directory {} is in use by another nertorrent instance",
                    path.display()
                )?;
                if let Some(pid) = pid {
                    write!(f, " (pid {pid})")?;
                }
                Ok(())
            }
            Self::Io(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for StartError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::StateDirInUse { .. } => None,
            Self::Io(error) => Some(error),
        }
    }
}

impl From<io::Error> for StartError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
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
    /// Keep the override with `None`, inherit both thresholds with `Some(None)`, or set
    /// thresholds and their inheritance flags with `Some(Some(goals))`.
    pub seeding_goals: Option<Option<SeedingGoals>>,
}

type EditTorrentSettings =
    Box<dyn FnOnce(Limits, SeedingGoalsView) -> TorrentSettingsUpdate + Send>;

/// One full metainfo file list fits in the budget on 64-bit platforms.
const MAILBOX_PAYLOAD_BYTES: usize = 16 * 1024 * 1024;

pub(crate) struct QueuedMsg {
    msg: Msg,
    _payload_budget: Option<OwnedSemaphorePermit>,
}

impl From<Msg> for QueuedMsg {
    fn from(msg: Msg) -> Self {
        Self {
            msg,
            _payload_budget: None,
        }
    }
}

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
    FileTable(
        TorrentId,
        files::FileTableRequest,
        oneshot::Sender<Result<files::FileTable, CommandError>>,
    ),
    EditFileSelection(
        TorrentId,
        Vec<files::FileSelectionEdit>,
        oneshot::Sender<Result<(), CommandError>>,
    ),
    SessionRateHistory(oneshot::Sender<RateHistory>),
    SessionNetworkStatus(oneshot::Sender<SessionNetworkStatus>),
    TorrentSettings(Box<[TorrentId]>, oneshot::Sender<TorrentSettingsSnapshot>),
    DesiredAvailable(TorrentId, oneshot::Sender<u64>),
    TransferSeconds(
        HashSet<TorrentId>,
        oneshot::Sender<HashMap<TorrentId, (u64, u64)>>,
    ),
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
/// The `async` methods dispatch work to the engine's runtime, so they can be awaited from
/// any async runtime (tokio, a UI framework's executor, or
/// `futures::executor::block_on` on a plain thread). The non-async getters
/// ([`snapshot`](Self::snapshot), [`status`](Self::status),
/// [`snapshot_with_status`](Self::snapshot_with_status)) read the latest publication.
///
/// Call [`shutdown`](Self::shutdown) before dropping it so the torrents save their resume
/// data. Dropping alone starts runtime teardown in the background and holds the state
/// directory lock until that teardown finishes.
pub struct Engine {
    // Closing this channel on drop tells the runtime owner to stop without waiting for a checkpoint.
    _stop_on_drop: oneshot::Sender<()>,
    stopped: watch::Receiver<()>,
    tx: mpsc::Sender<QueuedMsg>,
    mailbox_payload: Arc<Semaphore>,
    shared: Arc<Shared>,
    state_dir: PathBuf,
    runtime: tokio::runtime::Handle,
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
        existing_id: None,
    }
}

impl Engine {
    /// Starts the runtime, the session and the actor, and restores the saved torrents.
    ///
    /// Resolves the state directory to an absolute path and locks it before reading any saved
    /// state. Cross-host exclusion requires the filesystem mount and server to propagate OS locks.
    /// Safe to call from any thread, including one that is inside another runtime.
    /// An invalid list or a list over 64 MiB or 100,000 entries is reported and moved
    /// aside as `torrents.json.corrupt` before starting with an empty library.
    ///
    /// # Errors
    /// Returns [`StartError::StateDirInUse`] if another engine holds the lock.
    /// Returns [`StartError::Io`] if setup fails, including an unsupported network binding
    /// mode or a listen port that is already in use.
    pub fn start(config: EngineConfig) -> Result<Self, StartError> {
        Self::start_on(config, |settings| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(
                    settings
                        .worker_threads
                        .map_or_else(nt_session::default_worker_threads, |n| n.clamp(1, 16)),
                )
                .thread_name("nt-engine")
                .enable_all()
                .build()
        })
    }

    /// Starts an engine on a current-thread runtime and returns its handle for virtual-time tests.
    /// The caller can pause and advance Tokio time on this runtime.
    ///
    /// # Errors
    /// Has the same startup errors as [`Self::start`].
    #[cfg(feature = "test-util")]
    pub fn start_with_test_clock(
        config: EngineConfig,
    ) -> Result<(Self, tokio::runtime::Handle), StartError> {
        let engine = Self::start_on(config, |_| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
        })?;
        let runtime = engine.runtime.clone();
        Ok((engine, runtime))
    }

    fn start_on(
        mut config: EngineConfig,
        build_runtime: impl FnOnce(&EngineSettings) -> io::Result<tokio::runtime::Runtime>
        + Send
        + 'static,
    ) -> Result<Self, StartError> {
        config.settings.network_interface.validate()?;
        let shared = Arc::new(Shared::default());
        let actor_shared = Arc::clone(&shared);
        let (tx, rx) = mpsc::channel(256);
        let (ready, started) = std::sync::mpsc::sync_channel(1);
        let (stop_on_drop, dropped) = oneshot::channel();
        let (done, stopped) = watch::channel(());
        // A plain thread can start and drain the runtime even when the caller uses Tokio.
        std::thread::Builder::new()
            .name("nt-engine-owner".into())
            .spawn(move || {
                let run = || -> Result<(), StartError> {
                    // The lock outlives the runtime, whose drop waits for in-flight state writes.
                    config.state_dir = state_lock::resolve(&config.state_dir)?;
                    let _state_lock = state_lock::acquire(&config.state_dir)?;
                    let state_dir = config.state_dir.clone();
                    let runtime = build_runtime(&config.settings)?;
                    let actor = runtime.block_on(actor::Actor::new(config, actor_shared))?;
                    if ready
                        .send(Ok((state_dir, runtime.handle().clone())))
                        .is_ok()
                    {
                        runtime.block_on(async {
                            tokio::select! {
                                _ = actor.run(rx) => {}
                                _ = dropped => {}
                            }
                        });
                    }
                    Ok(())
                };
                if let Err(error) = run() {
                    let _ = ready.send(Err(error));
                }
                drop(done);
            })?;
        let (state_dir, runtime) = started
            .recv()
            .map_err(|_| io::Error::other("engine start panicked"))??;
        Ok(Self {
            _stop_on_drop: stop_on_drop,
            stopped,
            tx,
            mailbox_payload: Arc::new(Semaphore::new(MAILBOX_PAYLOAD_BYTES)),
            shared,
            state_dir,
            runtime,
        })
    }

    /// The absolute, canonical directory used for the lock and persistent state.
    #[must_use]
    pub fn state_dir(&self) -> &Path {
        &self.state_dir
    }

    async fn ask<T, M: Into<QueuedMsg>>(
        &self,
        make: impl FnOnce(oneshot::Sender<T>) -> M,
    ) -> Option<T> {
        let (tx, rx) = oneshot::channel();
        self.tx.send(make(tx).into()).await.ok()?;
        rx.await.ok()
    }

    fn reserve_command_bytes(
        &self,
        cmd: &Command,
    ) -> Result<Option<OwnedSemaphorePermit>, CommandError> {
        let priorities = match cmd {
            Command::AddTorrent {
                file_priorities, ..
            }
            | Command::AddMagnet {
                file_priorities, ..
            } => file_priorities,
            Command::ConfirmFileSelection { files, .. }
            | Command::SetFilePriorities { files, .. } => files,
            Command::ReplaceTrackers { tiers, .. } => {
                validate_tracker_tiers(tiers)
                    .map_err(|error| actor::cmd_err(CommandErrorCode::InvalidInput, error))?;
                let bytes = tiers.iter().fold(
                    tiers.capacity().saturating_mul(size_of::<Vec<String>>()),
                    |bytes, tier| {
                        tier.iter().fold(
                            bytes.saturating_add(
                                tier.capacity().saturating_mul(size_of::<String>()),
                            ),
                            |bytes, url| bytes.saturating_add(url.capacity()),
                        )
                    },
                );
                return self.reserve_mailbox_bytes(bytes, "a tracker edit exceeds 16 MiB");
            }
            _ => return Ok(None),
        };
        let bytes = priorities
            .capacity()
            .saturating_mul(size_of::<(FileIndex, FilePriority)>());
        self.reserve_mailbox_bytes(bytes, "a file priority batch exceeds 16 MiB")
    }

    fn reserve_mailbox_bytes(
        &self,
        bytes: usize,
        too_large: &'static str,
    ) -> Result<Option<OwnedSemaphorePermit>, CommandError> {
        if bytes == 0 {
            return Ok(None);
        }
        let bytes = u32::try_from(bytes)
            .ok()
            .filter(|_| bytes <= MAILBOX_PAYLOAD_BYTES)
            .ok_or_else(|| actor::cmd_err(CommandErrorCode::InvalidInput, too_large))?;
        Arc::clone(&self.mailbox_payload)
            .try_acquire_many_owned(bytes)
            .map(Some)
            .map_err(|_| {
                actor::cmd_err(
                    CommandErrorCode::Busy,
                    "the engine's mailbox payload budget is full",
                )
            })
    }

    async fn send_command(&self, cmd: Command, scope: Option<SavePathScope>) -> CommandResult {
        let budget = self.reserve_command_bytes(&cmd)?;
        self.ask(|reply| QueuedMsg {
            msg: match scope {
                Some(scope) => Msg::ScopedCommand(cmd, scope, reply),
                None => Msg::Command(cmd, reply),
            },
            _payload_budget: budget,
        })
        .await
        .unwrap_or_else(|| Err(stopped()))
    }

    /// Runs a command. Adds, moves, magnet confirmations and library settings updates report
    /// success after a durable save. A library save failure returns [`CommandErrorCode::Io`].
    /// Changes to the publication are visible through [`Self::snapshot_with_status`]
    /// before the reply.
    ///
    /// An add with an existing info hash returns [`CommandErrorCode::Duplicate`] with
    /// [`CommandError::existing_id`]. An output conflict with a library torrent returns
    /// [`CommandErrorCode::InvalidState`], including for paused adds and filesystem aliases.
    /// A move checks for conflicts at both the source and destination. For magnets whose
    /// metadata arrives later, output conflicts appear as torrent errors.
    /// File-priority changes return [`CommandErrorCode::Busy`] during a storage move.
    /// Priority vectors and tracker edits are charged by allocated capacity. Tracker edits are
    /// validated before submission. A batch over 16 MiB returns [`CommandErrorCode::InvalidInput`]. If the shared
    /// 16 MiB engine mailbox budget is temporarily full, the command returns
    /// [`CommandErrorCode::Busy`].
    /// If both rollback publications fail before rename after a move or confirmation's
    /// directory sync fails, the engine keeps the published change and its output claim,
    /// returns [`CommandErrorCode::Io`], and retries saving the list.
    /// Removal updates the saved list before it schedules cleanup. A failure before
    /// publication leaves the entry in the library and returns an I/O error. If directory
    /// sync fails after publication, removal is accepted and cleanup waits for a durable save.
    /// Preparing a payload deletion runs in the background. Commands that need the same
    /// torrent actor return [`CommandErrorCode::Busy`] while the removal is being prepared.
    /// Removing an overlapping legacy entry preserves the payload, including when another
    /// entry references it through a filesystem alias.
    pub async fn command(&self, cmd: Command) -> CommandResult {
        match cmd {
            Command::GetSessionRateHistory => self
                .session_rate_history()
                .await
                .map(CommandOutcome::RateHistory),
            cmd => self.send_command(cmd, None).await,
        }
    }

    /// Runs an add or move with the canonical path scope supplied by a trusted host.
    /// The original command path remains visible to clients. The scope is saved with
    /// the torrent and checked again when storage is used, including after a restart.
    ///
    /// # Errors
    /// Rejects unsupported commands, out-of-scope destinations and filesystem errors.
    /// Priority vectors share the same mailbox byte budget as [`Self::command`].
    pub async fn command_with_save_scope(
        &self,
        cmd: Command,
        scope: SavePathScope,
    ) -> CommandResult {
        self.send_command(cmd, Some(scope)).await
    }

    /// Computes and saves an edit in a single actor turn, returning the previous limits.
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

    /// Reads the effective peer connection caps, IP filter size and running network services.
    /// The read does not publish a new snapshot.
    ///
    /// # Errors
    /// The engine has stopped.
    pub async fn session_network_status(&self) -> Result<SessionNetworkStatus, CommandError> {
        self.ask(Msg::SessionNetworkStatus)
            .await
            .ok_or_else(stopped)
    }

    /// Reads rate caps and effective seeding goals for the selected torrents in one actor
    /// request, along with the session's per-torrent peer ceiling. Unknown IDs are omitted.
    /// An empty selection reads only the peer ceiling. This leaves the snapshot version unchanged.
    ///
    /// # Errors
    /// The engine has stopped, the ID list exceeds 16 MiB, or the shared mailbox byte budget is full.
    pub async fn torrent_settings(
        &self,
        ids: &[TorrentId],
    ) -> Result<TorrentSettingsSnapshot, CommandError> {
        let budget = self.reserve_mailbox_bytes(
            std::mem::size_of_val(ids),
            "a torrent settings request exceeds 16 MiB",
        )?;
        self.ask(|reply| QueuedMsg {
            msg: Msg::TorrentSettings(ids.into(), reply),
            _payload_budget: budget,
        })
        .await
        .ok_or_else(stopped)
    }

    /// Metainfo and statistics for one torrent, including its full file list.
    pub async fn detail(&self, id: TorrentId) -> Option<TorrentDetail> {
        self.ask(|r| Msg::Detail(id, true, r)).await.flatten()
    }

    /// Metainfo and statistics for a detail pane, with the file list omitted.
    pub async fn detail_summary(&self, id: TorrentId) -> Option<TorrentDetail> {
        self.ask(|r| Msg::Detail(id, false, r)).await.flatten()
    }

    /// Bytes in missing wanted pieces offered by at least one connected BitTorrent peer.
    /// Reads the latest session stats publication. Returns zero when stopped, done or unknown.
    pub async fn desired_available(&self, id: TorrentId) -> u64 {
        self.ask(|reply| Msg::DesiredAvailable(id, reply))
            .await
            .unwrap_or_default()
    }

    /// Samples whole lifetime seconds spent downloading and seeding, in that order, for
    /// the requested torrents at a common monotonic instant. Running intervals are included.
    /// Seeding uses the same elapsed time as seeding time goals, with long observation
    /// gaps capped at five seconds.
    /// Unknown torrents are omitted. An engine that has stopped returns an empty map.
    /// Reading the clocks does not advance the [snapshot version](Self::snapshot).
    pub async fn transfer_seconds(
        &self,
        ids: impl IntoIterator<Item = TorrentId>,
    ) -> HashMap<TorrentId, (u64, u64)> {
        let ids: HashSet<_> = ids.into_iter().collect();
        if ids.is_empty() {
            return HashMap::new();
        }
        self.ask(|reply| Msg::TransferSeconds(ids, reply))
            .await
            .unwrap_or_default()
    }

    /// Samples the selected detail parts, like [`Command::GetTorrentDetail`], with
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

    /// Reads a bounded table in metainfo order, including explicit padding. A count-only
    /// request sets `max_rows` to zero. Paths and block coverage are sampled only if requested
    /// and the full table fits the budget. A stopped torrent uses its resume checkpoint.
    ///
    /// # Errors
    /// The torrent is unknown, or the torrent actor or engine stopped.
    pub async fn file_table(
        &self,
        id: TorrentId,
        request: files::FileTableRequest,
    ) -> Result<files::FileTable, CommandError> {
        self.ask(|reply| Msg::FileTable(id, request, reply))
            .await
            .unwrap_or_else(|| Err(stopped()))
    }

    /// Applies ordered wanted and priority lists in one torrent selection transaction.
    /// Priority-only edits preserve the actor's current wanted status. A skipped file starts
    /// at normal priority when re-wanted, unless the batch supplies a priority for it.
    /// The edit batch shares the engine's 16 MiB mailbox budget with priority commands and
    /// torrent settings reads.
    ///
    /// # Errors
    /// An invalid index returns `InvalidInput` after applying valid entries from its list.
    /// Later lists are omitted. A batch that exceeds 16 MiB also returns `InvalidInput`.
    /// The method can also fail for an unknown torrent, during a storage move, while awaiting
    /// magnet confirmation, on storage errors, or if the engine mailbox is full.
    pub async fn edit_file_selection(
        &self,
        id: TorrentId,
        edits: Vec<files::FileSelectionEdit>,
    ) -> Result<(), CommandError> {
        let budget = self.reserve_mailbox_bytes(
            files::FileSelectionEdit::batch_bytes(&edits),
            "a file priority batch exceeds 16 MiB",
        )?;
        self.ask(|reply| QueuedMsg {
            msg: Msg::EditFileSelection(id, edits, reply),
            _payload_budget: budget,
        })
        .await
        .unwrap_or_else(|| Err(stopped()))
    }

    /// Reads the session-wide transfer-rate history since the engine started.
    /// This read copies the sampled history without sampling torrents or publishing a snapshot.
    ///
    /// # Errors
    /// The engine has stopped.
    pub async fn session_rate_history(&self) -> Result<RateHistory, CommandError> {
        self.ask(Msg::SessionRateHistory).await.ok_or_else(stopped)
    }

    /// Writes the torrent as a `.torrent` file with its current tracker list. Requires metadata.
    ///
    /// # Errors
    /// The torrent is unknown, has no metadata yet, the destination is this engine's
    /// state lock, or the file cannot be written.
    pub async fn save_torrent(&self, id: TorrentId, path: PathBuf) -> Result<(), CommandError> {
        // Reserve capacity before the blocking path check, including if this caller cancels.
        let permit = self
            .tx
            .clone()
            .reserve_owned()
            .await
            .map_err(|_| stopped())?;
        let state_dir = self.state_dir.clone();
        let (permit, path) = self
            .runtime
            .spawn_blocking(move || {
                state_lock::export_path(&state_dir, &path).map(|path| (permit, path))
            })
            .await
            .map_err(|_| stopped())?
            .map_err(|error| CommandError {
                code: if error.kind() == io::ErrorKind::InvalidInput {
                    CommandErrorCode::InvalidInput
                } else {
                    CommandErrorCode::Io
                },
                message: error.to_string(),
                existing_id: None,
            })?;
        let (reply, result) = oneshot::channel();
        permit.send(Msg::SaveTorrent(id, path, reply).into());
        result.await.unwrap_or_else(|_| Err(stopped()))
    }

    /// A `magnet:` link for the torrent with its current tracker list.
    pub async fn magnet_uri(&self, id: TorrentId) -> Option<String> {
        self.ask(|r| Msg::MagnetUri(id, r)).await.flatten()
    }

    /// Stops every torrent (writing resume data), the DHT and port mappings.
    /// Waits for the runtime to stop and release the state directory lock. Idempotent.
    pub async fn shutdown(&self) {
        let _ = self.ask(Msg::Shutdown).await;
        let _ = self.stopped.clone().changed().await;
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use std::{fs, future, thread, time::Duration};

    use super::*;

    fn engine_with_unread_mailbox() -> (Arc<Engine>, mpsc::Receiver<QueuedMsg>) {
        let (tx, rx) = mpsc::channel(8);
        let engine = Engine {
            _stop_on_drop: oneshot::channel().0,
            stopped: watch::channel(()).1,
            tx,
            mailbox_payload: Arc::new(Semaphore::new(MAILBOX_PAYLOAD_BYTES)),
            shared: Arc::default(),
            state_dir: PathBuf::new(),
            runtime: tokio::runtime::Handle::current(),
        };
        (Arc::new(engine), rx)
    }

    #[tokio::test]
    async fn priority_commands_share_the_engine_mailbox_byte_budget() {
        let (engine, mut rx) = engine_with_unread_mailbox();
        let id = TorrentId(1);
        let capacity = MAILBOX_PAYLOAD_BYTES / size_of::<(FileIndex, FilePriority)>();
        let edit = Command::SetFilePriorities {
            id,
            files: Vec::with_capacity(capacity),
        };
        let pending = tokio::spawn({
            let engine = Arc::clone(&engine);
            async move { engine.command(edit).await }
        });
        let timeout = Duration::from_secs(2);
        let queued = tokio::time::timeout(timeout, rx.recv())
            .await
            .unwrap()
            .unwrap();
        // Cancelling the caller leaves the vector and its permit with the queued command.
        pending.abort();
        assert!(pending.await.unwrap_err().is_cancelled());
        let confirm = move || Command::ConfirmFileSelection {
            id,
            files: vec![(FileIndex(0), FilePriority::High)],
            paused: true,
        };
        let result = tokio::time::timeout(timeout, engine.command(confirm())).await;
        assert_eq!(result.unwrap().unwrap_err().code, CommandErrorCode::Busy);
        assert!(rx.try_recv().is_err());
        drop(queued);

        let pending = tokio::spawn({
            let engine = Arc::clone(&engine);
            async move { engine.command(confirm()).await }
        });
        let QueuedMsg {
            msg: Msg::Command(Command::ConfirmFileSelection { .. }, reply),
            ..
        } = tokio::time::timeout(timeout, rx.recv())
            .await
            .unwrap()
            .unwrap()
        else {
            panic!("expected confirmation once bytes were released");
        };
        reply
            .send(Ok(nt_api::command::CommandOutcome::Accepted))
            .unwrap();
        assert!(pending.await.unwrap().is_ok());
    }

    #[tokio::test]
    async fn torrent_settings_and_file_selection_edits_share_the_mailbox_budget() {
        let (engine, mut rx) = engine_with_unread_mailbox();
        let id = TorrentId(1);
        let timeout = Duration::from_secs(2);
        let settings = tokio::spawn({
            let engine = Arc::clone(&engine);
            async move {
                let ids = vec![id; MAILBOX_PAYLOAD_BYTES / size_of::<TorrentId>()];
                engine.torrent_settings(&ids).await
            }
        });
        let queued = tokio::time::timeout(timeout, rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(queued.msg, Msg::TorrentSettings(..)));

        let edits = || {
            vec![files::FileSelectionEdit {
                action: files::FileSelectionAction::Wanted(false),
                indices: vec![0],
            }]
        };
        let result = tokio::time::timeout(timeout, engine.edit_file_selection(id, edits())).await;
        assert_eq!(result.unwrap().unwrap_err().code, CommandErrorCode::Busy);
        assert!(rx.try_recv().is_err());
        drop(queued);
        assert_eq!(
            settings.await.unwrap().unwrap_err().code,
            CommandErrorCode::EngineStopped
        );

        let pending = tokio::spawn({
            let engine = Arc::clone(&engine);
            async move { engine.edit_file_selection(id, edits()).await }
        });
        let QueuedMsg {
            msg: Msg::EditFileSelection(_, _, reply),
            ..
        } = tokio::time::timeout(timeout, rx.recv())
            .await
            .unwrap()
            .unwrap()
        else {
            panic!("expected file selection edit once bytes were released");
        };
        reply.send(Ok(())).unwrap();
        pending.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn tracker_edits_validate_and_charge_allocated_capacity_before_enqueueing() {
        let (engine, mut rx) = engine_with_unread_mailbox();
        let id = TorrentId(1);
        let edit = move |url| Command::ReplaceTrackers {
            id,
            tiers: vec![vec![url]],
            if_current: None,
        };
        let timeout = Duration::from_secs(2);
        let oversized = String::with_capacity(MAILBOX_PAYLOAD_BYTES);
        for invalid in [edit("x".repeat(MAX_TRACKER_URL_BYTES + 1)), {
            let mut url = oversized;
            url.push_str("https://tracker.example/announce");
            edit(url)
        }] {
            let error = tokio::time::timeout(timeout, engine.command(invalid))
                .await
                .unwrap()
                .unwrap_err();
            assert_eq!(error.code, CommandErrorCode::InvalidInput);
        }
        assert!(rx.try_recv().is_err());

        let url = "https://tracker.example/announce";
        let capacity = MAILBOX_PAYLOAD_BYTES - size_of::<Vec<String>>() - size_of::<String>();
        let mut allocated = String::with_capacity(capacity);
        allocated.push_str(url);
        let pending = tokio::spawn({
            let engine = Arc::clone(&engine);
            async move { engine.command(edit(allocated)).await }
        });
        let queued = tokio::time::timeout(timeout, rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(engine.mailbox_payload.available_permits(), 0);
        let result = tokio::time::timeout(timeout, engine.command(edit(url.to_owned()))).await;
        assert_eq!(result.unwrap().unwrap_err().code, CommandErrorCode::Busy);
        drop(queued);
        assert_eq!(
            engine.mailbox_payload.available_permits(),
            MAILBOX_PAYLOAD_BYTES
        );
        assert_eq!(
            pending.await.unwrap().unwrap_err().code,
            CommandErrorCode::EngineStopped
        );
    }

    #[tokio::test]
    async fn oversized_priority_commands_are_rejected_before_enqueueing() {
        let (engine, mut rx) = engine_with_unread_mailbox();
        let files = || {
            Vec::with_capacity(MAILBOX_PAYLOAD_BYTES / size_of::<(FileIndex, FilePriority)>() + 1)
        };
        let id = TorrentId(1);
        for (command, scoped) in [
            (
                Command::ConfirmFileSelection {
                    id,
                    files: files(),
                    paused: true,
                },
                false,
            ),
            (Command::SetFilePriorities { id, files: files() }, false),
            (
                Command::AddMagnet {
                    uri: String::new(),
                    save_path: PathBuf::new(),
                    paused: true,
                    preallocation: None,
                    select_files_before_download: false,
                    file_priorities: files(),
                    labels: Vec::new(),
                },
                false,
            ),
            (
                Command::AddTorrent {
                    source: nt_api::command::MetainfoSource::Bytes(Vec::new()),
                    save_path: PathBuf::new(),
                    paused: true,
                    preallocation: None,
                    file_priorities: files(),
                    labels: Vec::new(),
                },
                true,
            ),
        ] {
            let result = tokio::time::timeout(Duration::from_secs(2), async {
                if scoped {
                    engine
                        .command_with_save_scope(
                            command,
                            SavePathScope {
                                allowed_root: PathBuf::new(),
                                resolved_path: PathBuf::new(),
                            },
                        )
                        .await
                } else {
                    engine.command(command).await
                }
            })
            .await;
            assert_eq!(
                result.unwrap().unwrap_err().code,
                CommandErrorCode::InvalidInput
            );
            assert!(rx.try_recv().is_err());
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn unavailable_network_is_published_and_alerted() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::start(EngineConfig {
            state_dir: dir.path().to_path_buf(),
            settings: EngineSettings {
                network_interface: NetworkInterface::Interface("nt-376-missing".into()),
                ..EngineSettings::default()
            },
        })
        .unwrap();
        let (snapshot, status) = engine.snapshot_with_status();
        assert!(snapshot.session.network_interface_unavailable);
        assert!(status.network_interface_unavailable);
        assert_eq!(
            status.network_binding,
            Some(NetworkBindingStatus {
                interface: Some("nt-376-missing".into()),
                address: None,
            })
        );
        assert_eq!(status.listen_port, None);
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        rt.block_on(async {
            let alerts = engine.drain_alerts(8).await;
            assert_eq!(
                alerts,
                vec![nt_api::alert::Alert::NetworkInterfaceUnavailable]
            );
            assert!(engine.drain_alerts(8).await.is_empty());
            engine.shutdown().await;
        });
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    #[test]
    fn unsupported_network_binding_is_rejected_before_creating_state() {
        let dir = tempfile::tempdir().unwrap();
        let state_dir = dir.path().join("state");
        for network_interface in [
            NetworkInterface::Interface("test-vpn".into()),
            NetworkInterface::Address(std::net::Ipv4Addr::LOCALHOST.into()),
        ] {
            let result = Engine::start(EngineConfig {
                state_dir: state_dir.clone(),
                settings: EngineSettings {
                    network_interface,
                    ..EngineSettings::default()
                },
            });
            let Err(StartError::Io(error)) = result else {
                panic!("expected an unsupported binding startup error");
            };
            assert_eq!(error.kind(), io::ErrorKind::Unsupported);
            assert!(error.to_string().contains(std::env::consts::OS));
            assert!(!state_dir.exists());
        }
    }

    #[test]
    fn drop_keeps_the_lock_until_a_started_blocking_write_finishes() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            state_dir: dir.path().to_path_buf(),
            settings: EngineSettings {
                listen_port: 0,
                enable_portmap: false,
                enable_dht: false,
                enable_trackers: false,
                worker_threads: Some(2),
                ..EngineSettings::default()
            },
        };
        let engine = Engine::start(config.clone()).unwrap();
        let mut stopped = engine.stopped.clone();
        let (writing, started) = oneshot::channel();
        let (release, gate) = std::sync::mpsc::channel();
        let written = dir.path().join("written");
        let destination = written.clone();
        let write = engine.runtime.spawn_blocking(move || {
            writing.send(()).unwrap();
            if gate.recv().is_ok() {
                fs::write(destination, b"finished").unwrap();
            }
        });
        let (task, task_ended) = oneshot::channel::<()>();
        engine.runtime.spawn(async move {
            let _task = task;
            future::pending::<()>().await;
        });
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let timeout = Duration::from_secs(5);
        rt.block_on(async { tokio::time::timeout(timeout, started).await.unwrap() })
            .unwrap();

        // Time drop independently of its runtime. On timeout, dropping release also
        // opens the write gate so a synchronous drop regression cannot hang the suite.
        let (returned, dropped) = std::sync::mpsc::channel();
        let dropper = thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(async { drop(engine) });
            returned.send(()).unwrap();
        });
        dropped.recv_timeout(timeout).unwrap();
        dropper.join().unwrap();
        rt.block_on(async { tokio::time::timeout(timeout, task_ended).await.unwrap() })
            .unwrap_err();
        assert!(matches!(
            Engine::start(config.clone()),
            Err(StartError::StateDirInUse { .. })
        ));
        assert!(!written.exists());

        release.send(()).unwrap();
        rt.block_on(async {
            write.await.unwrap();
            tokio::time::timeout(timeout, stopped.changed())
                .await
                .unwrap()
                .unwrap_err();
            Engine::start(config).unwrap().shutdown().await;
        });
        assert_eq!(fs::read(written).unwrap(), b"finished");
    }
}
