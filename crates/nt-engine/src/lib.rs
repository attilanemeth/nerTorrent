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
//!         incomplete_path: None,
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
mod readers;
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
use std::mem::DropGuard;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use nt_api::alert::Alert;
use nt_api::command::{
    Command, CommandError, CommandErrorCode, CommandOutcome, CommandResult, DetailParts,
    FetchedMetainfo, FilePriority, Limits, MetainfoUrl, SeedingGoals,
};
use nt_api::snapshot::{RateHistory, SeedingGoalsView, Snapshot, TorrentDetail as DetailTables};
use nt_api::{FileIndex, FileStatus, TorrentId};
use nt_session::{MetainfoDocument, MetainfoFetchError, MetainfoFetcher};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};

pub use detail::{
    EngineStatus, FileDetail, NetworkBindingStatus, SessionNetworkStatus, StatsDetail,
    TorrentDetail, TorrentSettings, TorrentSettingsSnapshot,
};
/// The engine's data contract (commands, snapshots, alerts), re-exported so a UI can depend
/// on `nt-engine` alone.
pub use nt_api;
pub use readers::{
    MAX_READ_CHUNK, MAX_READER_BYTES, MAX_READER_CHUNKS, MAX_READER_PAYLOAD_BYTES,
    MAX_READERS_PER_ENGINE, MAX_READERS_PER_TORRENT, VerifiedReader,
};
// Shared validation for frontends preparing tracker edits.
pub use nt_session::{MAX_EDITED_TRACKERS, MAX_TRACKER_URL_BYTES, validate_tracker_tiers};
pub use nt_session::{NetworkInterfaceInfo, network_interfaces};
pub use settings::{Encryption, EngineSettings, NetworkInterface, ProxyKind, ProxySettings, Utp};

/// Host policy for a magnet added with automatic file confirmation enabled.
///
/// The engine calls it on a blocking worker with verified metainfo while payload is held.
/// Return sparse priority overrides (an empty vector wants every selectable file), or
/// `None` to leave the magnet held for manual selection. The engine serializes policy
/// evaluations and uses its durable confirmation path with the stored start preference.
pub type MagnetSelectionPolicy =
    Arc<dyn Fn(&nt_metainfo::Metainfo) -> Option<Vec<(FileIndex, FilePriority)>> + Send + Sync>;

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
    /// Use [`Engine::create_save_directory`] while an engine is running so the
    /// creation also updates its output ownership index.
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

/// Canonical scopes supplied by a trusted host for an add or storage move.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaveScopes {
    /// Scope of the command's `save_path`.
    pub save: SavePathScope,
    /// Scope of an add's `incomplete_path`, when present.
    pub incomplete: Option<SavePathScope>,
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

pub(crate) struct QueuedMsg<M = Msg> {
    msg: M,
    _payload_budget: Option<OwnedSemaphorePermit>,
}

impl<M> From<M> for QueuedMsg<M> {
    fn from(msg: M) -> Self {
        Self {
            msg,
            _payload_budget: None,
        }
    }
}

pub(crate) enum Msg {
    Command(Command, oneshot::Sender<CommandResult>),
    ScopedCommand(Command, SaveScopes, oneshot::Sender<CommandResult>),
    AutoConfirmMagnet(Command, Option<SaveScopes>, oneshot::Sender<CommandResult>),
    EditTorrentSettings(
        TorrentId,
        EditTorrentSettings,
        oneshot::Sender<Result<Limits, CommandError>>,
    ),
    EditFileSelection(
        TorrentId,
        Vec<files::FileSelectionEdit>,
        oneshot::Sender<Result<(), CommandError>>,
    ),
    SaveTorrent(
        TorrentId,
        PathBuf,
        oneshot::Sender<Result<(), CommandError>>,
    ),
    CreateSaveDirectory(SavePathScope, oneshot::Sender<Result<(), CommandError>>),
    ResumeReader(
        readers::ResumeReader,
        oneshot::Sender<Result<nt_session::TorrentHandle, nt_api::read::ReadError>>,
    ),
    Shutdown(oneshot::Sender<()>),
}

pub(crate) enum Query {
    Detail(TorrentId, bool, oneshot::Sender<Option<TorrentDetail>>),
    DetailTables {
        id: TorrentId,
        include: DetailParts,
        max_files: usize,
        reply: oneshot::Sender<Result<(DetailTables, usize), CommandError>>,
    },
    HeldMagnetMetainfo(
        TorrentId,
        oneshot::Sender<Result<Option<Arc<nt_metainfo::Metainfo>>, CommandError>>,
    ),
    Metainfo(
        TorrentId,
        oneshot::Sender<Result<Option<Arc<nt_metainfo::Metainfo>>, CommandError>>,
    ),
    FileStatus(
        TorrentId,
        Box<[FileIndex]>,
        oneshot::Sender<Result<Vec<FileStatus>, CommandError>>,
    ),
    FileTable(
        TorrentId,
        files::FileTableRequest,
        oneshot::Sender<Result<files::FileTable, CommandError>>,
    ),
    OpenReader(
        TorrentId,
        FileIndex,
        nt_api::read::ReadMode,
        oneshot::Sender<Result<readers::OpenReader, nt_api::read::ReadError>>,
    ),
    SessionRateHistory(oneshot::Sender<RateHistory>),
    SessionNetworkStatus(oneshot::Sender<SessionNetworkStatus>),
    MetainfoFetcher(oneshot::Sender<Result<Arc<MetainfoFetcher>, MetainfoFetchError>>),
    TorrentSettings(Box<[TorrentId]>, oneshot::Sender<TorrentSettingsSnapshot>),
    DesiredAvailable(TorrentId, oneshot::Sender<u64>),
    TransferSeconds(
        Option<HashSet<TorrentId>>,
        oneshot::Sender<HashMap<TorrentId, (u64, u64)>>,
    ),
    MagnetUri(TorrentId, oneshot::Sender<Option<String>>),
    PopAlert(oneshot::Sender<Option<Alert>>),
    DrainAlerts(usize, oneshot::Sender<Vec<Alert>>),
}

/// A removal's list save to hold in integration tests. Available with `test-util`.
#[cfg(any(test, feature = "test-util"))]
#[derive(Debug, Clone, Copy)]
pub enum RemovalSavePhase {
    /// Publication that removes the row and, for payload deletion, records cleanup.
    Publish,
    /// Publication that clears a completed payload deletion from the journal.
    ClearJournal,
}

#[derive(Default)]
pub(crate) struct Shared {
    publication: Mutex<(Arc<Snapshot>, EngineStatus)>,
    #[cfg(any(test, feature = "test-util"))]
    save_gate: Mutex<Option<SaveGate>>,
    #[cfg(any(test, feature = "test-util"))]
    add_preparation_gate: Mutex<Option<AddPreparationGate>>,
    #[cfg(any(test, feature = "test-util"))]
    add_preparation_hold: Mutex<Option<Arc<AddPreparationHold>>>,
    #[cfg(test)]
    panic_add_preparation: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    panic_add_preparation_after_start: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    path_load_hold: Mutex<Option<Arc<AddPreparationHold>>>,
}

#[cfg(any(test, feature = "test-util"))]
enum SaveMatch {
    #[cfg(test)]
    Addition(TorrentId),
    #[cfg(feature = "test-util")]
    Labels(TorrentId, Vec<String>),
    Removal(TorrentId, RemovalSavePhase),
}

#[cfg(any(test, feature = "test-util"))]
struct SaveGate {
    target: SaveMatch,
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<io::Result<()>>,
}

#[cfg(any(test, feature = "test-util"))]
struct AddPreparationGate {
    /// Match only this info-hash key, or every add when `None`.
    key: Option<String>,
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<io::Result<()>>,
}

/// Blocks every add preparation until the test releases it, so a bounded queue
/// of loaded candidates can be observed deterministically.
#[cfg(any(test, feature = "test-util"))]
struct AddPreparationHold {
    /// Locked by the test to hold, unlocked (dropped) to release.
    latch: std::sync::Mutex<()>,
    /// Preparations currently blocked on the latch.
    blocked: std::sync::atomic::AtomicUsize,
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

    #[cfg(any(test, feature = "test-util"))]
    fn gate_add_preparation_for(
        &self,
        key: Option<String>,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<io::Result<()>>) {
        let (entered, waiting) = oneshot::channel();
        let (release, proceed) = oneshot::channel();
        *self
            .add_preparation_gate
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(AddPreparationGate {
            key,
            entered,
            release: proceed,
        });
        (waiting, release)
    }

    /// Blocks every add preparation until the returned handle's latch is
    /// unlocked, so a bounded backlog of prepared candidates can be observed.
    #[cfg(any(test, feature = "test-util"))]
    #[allow(dead_code)] // Exercised by the addition lifecycle tests.
    fn hold_add_preparations(&self) -> Arc<AddPreparationHold> {
        let hold = Arc::new(AddPreparationHold {
            latch: std::sync::Mutex::new(()),
            blocked: std::sync::atomic::AtomicUsize::new(0),
        });
        *self
            .add_preparation_hold
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Arc::clone(&hold));
        hold
    }

    /// Makes the next add preparation panic, to exercise the panic cleanup path.
    #[cfg(test)]
    fn set_panic_add_preparation(&self, panic: bool) {
        use std::sync::atomic::Ordering::SeqCst;
        self.panic_add_preparation.store(panic, SeqCst);
    }

    /// Makes the next add preparation panic after session registration, so the
    /// gated-start cancellation must release the reservation before the hash.
    #[cfg(test)]
    fn set_panic_add_preparation_after_start(&self, panic: bool) {
        use std::sync::atomic::Ordering::SeqCst;
        self.panic_add_preparation_after_start.store(panic, SeqCst);
    }

    /// Blocks every filesystem (path) metainfo load until the handle's latch is
    /// unlocked, so expensive loads can be held without real filesystem stalls.
    #[cfg(test)]
    fn hold_path_loads(&self) -> Arc<AddPreparationHold> {
        let hold = Arc::new(AddPreparationHold {
            latch: std::sync::Mutex::new(()),
            blocked: std::sync::atomic::AtomicUsize::new(0),
        });
        *self
            .path_load_hold
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Arc::clone(&hold));
        hold
    }

    #[cfg(test)]
    fn wait_before_path_load(&self) -> io::Result<()> {
        let hold = self
            .path_load_hold
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(hold) = hold {
            use std::sync::atomic::Ordering::SeqCst;
            hold.blocked.fetch_add(1, SeqCst);
            let _guard = hold.latch.lock().unwrap_or_else(PoisonError::into_inner);
            hold.blocked.fetch_sub(1, SeqCst);
        }
        Ok(())
    }

    #[cfg(any(test, feature = "test-util"))]
    fn wait_before_add_preparation(&self, key: &str) -> io::Result<()> {
        let gate = {
            let mut slot = self
                .add_preparation_gate
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if slot.as_ref().is_some_and(|gate| match gate.key.as_deref() {
                Some(gate_key) => gate_key == key,
                None => true,
            }) {
                slot.take()
            } else {
                None
            }
        };
        if let Some(gate) = gate {
            let _ = gate.entered.send(());
            return gate.release.blocking_recv().unwrap_or(Ok(()));
        }
        let hold = self
            .add_preparation_hold
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(hold) = hold {
            use std::sync::atomic::Ordering::SeqCst;
            hold.blocked.fetch_add(1, SeqCst);
            let _guard = hold.latch.lock().unwrap_or_else(PoisonError::into_inner);
            hold.blocked.fetch_sub(1, SeqCst);
        }
        Ok(())
    }

    #[cfg(any(test, feature = "test-util"))]
    fn gate_save(
        &self,
        target: SaveMatch,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<io::Result<()>>) {
        let (entered, waiting) = oneshot::channel();
        let (release, proceed) = oneshot::channel();
        *self
            .save_gate
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(SaveGate {
            target,
            entered,
            release: proceed,
        });
        (waiting, release)
    }

    #[cfg(any(test, feature = "test-util"))]
    fn wait_before_list_save(
        &self,
        _state: &store::StoredState,
        removed: Option<TorrentId>,
        completed: &[store::StoredDelete],
    ) -> io::Result<()> {
        let gate = {
            let mut gate = self
                .save_gate
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if !gate.as_ref().is_some_and(|gate| match &gate.target {
                #[cfg(test)]
                SaveMatch::Addition(id) => _state.torrents.iter().any(|entry| entry.id == *id),
                #[cfg(feature = "test-util")]
                SaveMatch::Labels(id, labels) => _state
                    .torrents
                    .iter()
                    .any(|entry| entry.id == *id && entry.labels == *labels),
                SaveMatch::Removal(id, RemovalSavePhase::Publish) => removed == Some(*id),
                SaveMatch::Removal(id, RemovalSavePhase::ClearJournal) => {
                    completed.iter().any(|entry| entry.id == *id)
                }
            }) {
                return Ok(());
            }
            gate.take()
        };
        if let Some(gate) = gate {
            let _ = gate.entered.send(());
            return gate.release.blocking_recv().unwrap_or(Ok(()));
        }
        Ok(())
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
    queries: mpsc::Sender<QueuedMsg<Query>>,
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

fn metainfo_fetch_error(error: MetainfoFetchError) -> CommandError {
    let code = match error {
        MetainfoFetchError::InvalidUrl
        | MetainfoFetchError::InvalidCookie
        | MetainfoFetchError::BodyTooLarge => CommandErrorCode::InvalidInput,
        _ => CommandErrorCode::Network,
    };
    actor::cmd_err(code, error.to_string())
}

fn metainfo_task_error(error: tokio::task::JoinError) -> CommandError {
    if error.is_cancelled() {
        stopped()
    } else {
        actor::cmd_err(CommandErrorCode::Internal, "metainfo task failed")
    }
}

fn stopped() -> CommandError {
    CommandError {
        code: CommandErrorCode::EngineStopped,
        message: "the engine has stopped".into(),
        existing_id: None,
    }
}

fn complete_torrent_detail((detail, files_total): (DetailTables, usize)) -> CommandResult {
    if detail.files.len() < files_total {
        return Err(actor::cmd_err(
            CommandErrorCode::InvalidState,
            "Paged file preview required. Use Engine::held_magnet_metainfo to page the full file list.",
        ));
    }
    Ok(CommandOutcome::TorrentDetail(detail))
}

impl Engine {
    /// Starts the runtime, the session and the actor, and restores the saved torrents.
    ///
    /// Resolves the state directory to an absolute path and locks it before reading any saved
    /// state. Cross-host exclusion requires the filesystem mount and server to propagate OS locks.
    /// Safe to call from any thread, including one that is inside another runtime.
    /// An invalid, unsupported, or oversized list (over 64 MiB or 100,000 entries)
    /// fails startup without modifying the list or discarding its output claims.
    ///
    /// # Errors
    /// Returns [`StartError::StateDirInUse`] if another engine holds the lock.
    /// Returns [`StartError::Io`] if setup fails, including an unsupported network binding
    /// mode or a listen port that is already in use.
    pub fn start(config: EngineConfig) -> Result<Self, StartError> {
        Self::start_with_selection(config, None)
    }

    /// Starts the engine with a host policy for new and restored auto-confirming magnets.
    ///
    /// # Errors
    /// Returns the same startup errors as [Self::start].
    pub fn start_with_magnet_selection(
        config: EngineConfig,
        policy: MagnetSelectionPolicy,
    ) -> Result<Self, StartError> {
        Self::start_with_selection(config, Some(policy))
    }

    fn start_with_selection(
        config: EngineConfig,
        policy: Option<MagnetSelectionPolicy>,
    ) -> Result<Self, StartError> {
        Self::start_on(config, policy, |settings| {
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
        let engine = Self::start_on(config, None, |_| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
        })?;
        let runtime = engine.runtime.clone();
        Ok((engine, runtime))
    }

    /// Holds the next add's preparation on a blocking worker, before storage inspection.
    ///
    /// Available with `test-util`. The receiver signals that preparation has entered.
    /// Send `Ok(())` or drop the release sender to proceed, or send an I/O error to fail
    /// preparation. The engine can process commands and queries while this gate is held.
    /// Arming another gate replaces any gate that has not entered yet.
    #[cfg(feature = "test-util")]
    pub fn gate_add_preparation(&self) -> (oneshot::Receiver<()>, oneshot::Sender<io::Result<()>>) {
        self.shared.gate_add_preparation_for(None)
    }

    /// Holds the next add preparation whose info-hash key matches `key`, before
    /// storage inspection.
    ///
    /// Available with `test-util`. Unlike [`Self::gate_add_preparation`], adds
    /// with a different key pass through, so a slow candidate can be paused
    /// deterministically while unrelated small adds are admitted.
    #[cfg(feature = "test-util")]
    pub fn gate_add_preparation_for(
        &self,
        key: String,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<io::Result<()>>) {
        self.shared.gate_add_preparation_for(Some(key))
    }

    /// Holds this engine's next library save whose proposed row has exactly these labels.
    ///
    /// Available with `test-util`. The first receiver signals that the blocking worker
    /// reached the point just before publication. Send `Ok(())` or drop the release sender
    /// to let the save proceed, or send an I/O error to fail it before publication. Arming
    /// another gate replaces any gate still waiting for a match.
    #[cfg(feature = "test-util")]
    pub fn gate_label_save(
        &self,
        id: TorrentId,
        labels: Vec<String>,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<io::Result<()>>) {
        self.shared.gate_save(SaveMatch::Labels(id, labels))
    }

    /// Holds this engine's next matching removal save on its blocking worker.
    ///
    /// Available with `test-util`. The entered and release signals behave as in
    /// [`Self::gate_label_save`], including support for injecting a pre-publication I/O error.
    #[cfg(feature = "test-util")]
    pub fn gate_removal_save(
        &self,
        id: TorrentId,
        phase: RemovalSavePhase,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<io::Result<()>>) {
        self.shared.gate_save(SaveMatch::Removal(id, phase))
    }

    /// Returns occupied command mailbox slots while the receiver is held by a test gate.
    ///
    /// Available with `test-util`.
    #[cfg(feature = "test-util")]
    pub fn queued_commands(&self) -> usize {
        self.tx.max_capacity() - self.tx.capacity()
    }

    fn start_on(
        mut config: EngineConfig,
        policy: Option<MagnetSelectionPolicy>,
        build_runtime: impl FnOnce(&EngineSettings) -> io::Result<tokio::runtime::Runtime>
        + Send
        + 'static,
    ) -> Result<Self, StartError> {
        config.settings.network_interface.validate()?;
        let shared = Arc::new(Shared::default());
        let actor_shared = Arc::clone(&shared);
        let (tx, rx) = mpsc::channel(256);
        let (queries, query_rx) = mpsc::channel(64);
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
                    let mut actor =
                        runtime.block_on(actor::Actor::new(config, actor_shared, query_rx))?;
                    actor.set_magnet_selection_policy(policy);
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
            queries,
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

    async fn ask<T, M, N: Into<QueuedMsg<M>>>(
        inbox: &mpsc::Sender<QueuedMsg<M>>,
        make: impl FnOnce(oneshot::Sender<T>) -> N,
    ) -> Option<T> {
        let (tx, rx) = oneshot::channel();
        inbox.send(make(tx).into()).await.ok()?;
        rx.await.ok()
    }

    fn reserve_command_bytes(
        &self,
        cmd: &Command,
    ) -> Result<Option<OwnedSemaphorePermit>, CommandError> {
        let priorities = match cmd {
            Command::AddTorrent {
                file_priorities,
                path_mappings,
                root_name,
                ..
            } => {
                let bytes = file_priorities
                    .capacity()
                    .saturating_mul(size_of::<(FileIndex, FilePriority)>())
                    .saturating_add(store::path_mappings_heap_bytes(path_mappings))
                    .saturating_add(root_name.as_ref().map_or(0, String::capacity));
                return self.reserve_mailbox_bytes(bytes, "torrent import options exceed 16 MiB");
            }
            Command::AddSeed {
                path_mappings,
                root_name,
                ..
            } => {
                let bytes = store::path_mappings_heap_bytes(path_mappings)
                    .saturating_add(root_name.as_ref().map_or(0, String::capacity));
                return self.reserve_mailbox_bytes(bytes, "torrent import options exceed 16 MiB");
            }
            Command::AddMagnet {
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

    async fn send_command(&self, cmd: Command, scope: Option<SaveScopes>) -> CommandResult {
        let budget = self.reserve_command_bytes(&cmd)?;
        Self::ask(&self.tx, |reply| QueuedMsg {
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
    /// Removal waits for the list write and directory sync attempt before replying.
    /// Reads and alert drains can proceed during that wait. A failure before publication
    /// leaves the entry in the library and returns an I/O error. If directory sync fails
    /// after publication, removal is accepted and cleanup waits for a durable save.
    /// Preparing a payload deletion runs in the background. Detailed reads may return
    /// [`CommandErrorCode::Busy`] during removal. Offline file tables remain readable
    /// until publication, and live file tables can return `Busy` if the actor is held for deletion.
    /// Removing an overlapping legacy entry preserves the payload, including when another
    /// entry references it through a filesystem alias.
    /// [`Command::GetTorrentDetail`] returns [`CommandErrorCode::InvalidState`] when a
    /// requested file list for a held magnet exceeds the preview limits. Use
    /// [`Self::held_magnet_metainfo`] to page that list.
    pub async fn command(&self, cmd: Command) -> CommandResult {
        match cmd {
            Command::GetTorrentDetail { id, include } => self
                .detail_tables(id, include, usize::MAX)
                .await
                .and_then(complete_torrent_detail),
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
        self.command_with_save_scopes(
            cmd,
            SaveScopes {
                save: scope,
                incomplete: None,
            },
        )
        .await
    }

    /// Runs an add or move with canonical scopes supplied by a trusted host.
    /// Each supplied command path must have a matching scope, including an add's
    /// incomplete directory. Both bindings survive restart. The original command
    /// paths are visible to clients.
    ///
    /// # Errors
    /// Rejects unsupported commands, missing or extraneous scopes, out-of-scope
    /// destinations and filesystem errors. Uses the mailbox budget of [Self::command].
    pub async fn command_with_save_scopes(
        &self,
        cmd: Command,
        scopes: SaveScopes,
    ) -> CommandResult {
        self.send_command(cmd, Some(scopes)).await
    }

    /// Creates a host-authorized save directory and accounts for its namespace
    /// changes in the running engine's ownership index.
    ///
    /// # Errors
    /// Returns an error if the engine has stopped, the mailbox budget is full,
    /// or the authorized directory cannot be safely created.
    pub async fn create_save_directory(&self, scope: SavePathScope) -> Result<(), CommandError> {
        let bytes = scope
            .allowed_root
            .capacity()
            .saturating_add(scope.resolved_path.capacity());
        let budget = self.reserve_mailbox_bytes(bytes, "save directory scope exceeds 16 MiB")?;
        Self::ask(&self.tx, |reply| QueuedMsg {
            msg: Msg::CreateSaveDirectory(scope, reply),
            _payload_budget: budget,
        })
        .await
        .unwrap_or_else(|| Err(stopped()))
    }

    /// Adds a held magnet with a durable request for host-driven confirmation.
    ///
    /// Once the file list is ready, the policy installed with [Self::start_with_magnet_selection]
    /// can select files. Without a policy the magnet stays held. Save scopes, when supplied,
    /// have the same requirements and lifetime as [Self::command_with_save_scopes].
    ///
    /// # Errors
    /// Requires `Command::AddMagnet` with `select_files_before_download: true`.
    /// Has the same add and mailbox errors as [Self::command].
    pub async fn add_auto_confirm_magnet(
        &self,
        cmd: Command,
        scopes: Option<SaveScopes>,
    ) -> CommandResult {
        if !matches!(
            cmd,
            Command::AddMagnet {
                select_files_before_download: true,
                ..
            }
        ) {
            return Err(actor::cmd_err(
                CommandErrorCode::InvalidInput,
                "automatic confirmation requires a held magnet",
            ));
        }
        let budget = self.reserve_command_bytes(&cmd)?;
        Self::ask(&self.tx, |reply| QueuedMsg {
            msg: Msg::AutoConfirmMagnet(cmd, scopes, reply),
            _payload_budget: budget,
        })
        .await
        .unwrap_or_else(|| Err(stopped()))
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
        Self::ask(&self.tx, |reply| {
            Msg::EditTorrentSettings(id, Box::new(update), reply)
        })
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
        Self::ask(&self.queries, Query::PopAlert).await.flatten()
    }

    /// Takes up to `max` retained alerts in FIFO order in a single actor request.
    /// Returns an empty vector if `max` is zero, the queue is empty or the engine has stopped.
    pub async fn drain_alerts(&self, max: usize) -> Vec<Alert> {
        if max == 0 {
            return Vec::new();
        }
        Self::ask(&self.queries, |reply| Query::DrainAlerts(max, reply))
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
        Self::ask(&self.queries, Query::SessionNetworkStatus)
            .await
            .ok_or_else(stopped)
    }

    /// Fetches `.torrent` metainfo or a magnet redirect from an HTTP(S) URL.
    ///
    /// HTTP runs on the engine's runtime outside the actor, with a 32 MiB body cap,
    /// a shared 64 MiB in-flight HTTP budget, a 30-second deadline and at most five
    /// redirects. The current network interface and tracker or web seed proxy apply.
    /// Public destinations are required by default, subject to the configured proxy's
    /// DNS policy. A blocking worker validates torrent bytes before returning them.
    /// The caller can then use [`Command::AddTorrent`] or [`Command::AddMagnet`] to add it.
    ///
    /// # Errors
    /// Returns [`CommandErrorCode::InvalidInput`] for an invalid URL, cookie, oversized
    /// body or invalid torrent. Returns [`CommandErrorCode::Network`] for a blocked
    /// destination, timeout or other failed HTTP exchange. An engine that has stopped
    /// returns [`CommandErrorCode::EngineStopped`]. Error messages omit secrets.
    pub async fn fetch_metainfo(&self, req: MetainfoUrl) -> Result<FetchedMetainfo, CommandError> {
        let fetcher = Self::ask(&self.queries, Query::MetainfoFetcher)
            .await
            .ok_or_else(stopped)?
            .map_err(metainfo_fetch_error)?;
        let task = self.runtime.spawn(async move {
            let document = fetcher
                .fetch(req.url, req.cookie)
                .await
                .map_err(metainfo_fetch_error)?;
            match document {
                MetainfoDocument::Body(bytes) => tokio::task::spawn_blocking(move || {
                    nt_metainfo::Metainfo::from_bytes(&bytes).map_err(|_| {
                        actor::cmd_err(
                            CommandErrorCode::InvalidInput,
                            "response contains invalid torrent metainfo",
                        )
                    })?;
                    Ok(FetchedMetainfo::Torrent(bytes.into()))
                })
                .await
                .map_err(metainfo_task_error)?,
                MetainfoDocument::MagnetRedirect(uri) => Ok(FetchedMetainfo::Magnet(uri)),
            }
        });
        // A dropped request releases HTTP capacity even if the server never responds.
        let mut task = DropGuard::new(task, |task| task.abort());
        (&mut *task).await.map_err(metainfo_task_error)?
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
        Self::ask(&self.queries, |reply| QueuedMsg {
            msg: Query::TorrentSettings(ids.into(), reply),
            _payload_budget: budget,
        })
        .await
        .ok_or_else(stopped)
    }

    /// Metainfo and statistics for one torrent, including its full file list.
    pub async fn detail(&self, id: TorrentId) -> Option<TorrentDetail> {
        Self::ask(&self.queries, |r| Query::Detail(id, true, r))
            .await
            .flatten()
    }

    /// Metainfo and statistics for a detail pane, with the file list omitted.
    pub async fn detail_summary(&self, id: TorrentId) -> Option<TorrentDetail> {
        Self::ask(&self.queries, |r| Query::Detail(id, false, r))
            .await
            .flatten()
    }

    /// Bytes in missing wanted pieces offered by at least one connected BitTorrent peer.
    /// Reads the latest session stats publication. Returns zero when stopped, done or unknown.
    pub async fn desired_available(&self, id: TorrentId) -> u64 {
        Self::ask(&self.queries, |reply| Query::DesiredAvailable(id, reply))
            .await
            .unwrap_or_default()
    }

    /// Samples whole lifetime seconds spent downloading and seeding, in that order, for
    /// the requested torrents at a common monotonic instant. Running intervals are included.
    /// Seeding uses the same elapsed time as seeding time goals, with long observation
    /// gaps capped at five seconds.
    /// Unknown torrents are omitted. An engine that has stopped returns an empty map.
    /// If the selection cannot fit in the mailbox payload budget, the engine samples the
    /// library clocks and the caller filters the result. Both paths can run during a removal save.
    /// Reading the clocks does not advance the [snapshot version](Self::snapshot).
    pub async fn transfer_seconds(
        &self,
        ids: impl IntoIterator<Item = TorrentId>,
    ) -> HashMap<TorrentId, (u64, u64)> {
        let ids: HashSet<_> = ids.into_iter().collect();
        if ids.is_empty() {
            return HashMap::new();
        }
        // Account conservatively for hash buckets, control bytes and spare capacity.
        let bytes = ids
            .capacity()
            .saturating_mul(2)
            .saturating_add(16)
            .saturating_mul(size_of::<TorrentId>() + 1);
        if let Ok(budget) =
            self.reserve_mailbox_bytes(bytes, "a transfer time request exceeds 16 MiB")
        {
            return Self::ask(&self.queries, |reply| QueuedMsg {
                msg: Query::TransferSeconds(Some(ids), reply),
                _payload_budget: budget,
            })
            .await
            .unwrap_or_default();
        }
        // Keep this selection outside both mailboxes. The query carries only a reply handle.
        Self::ask(&self.queries, |reply| Query::TransferSeconds(None, reply))
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|(id, _)| ids.contains(id))
            .collect()
    }

    /// Samples the selected detail parts, like [`Command::GetTorrentDetail`], with
    /// at most `max_files` file rows in metainfo order. The second result is the total
    /// number of listable files, or zero if the file table was not requested.
    /// Magnets held for file selection additionally cap the file rows at 120 and
    /// 256 KiB of estimated JSON. Use [`Self::held_magnet_metainfo`] to page the full list.
    /// The query can run while a removal save is pending.
    ///
    /// # Errors
    /// The torrent is unknown or being removed, its actor stopped while sampling, or the
    /// engine has stopped.
    pub async fn detail_tables(
        &self,
        id: TorrentId,
        include: DetailParts,
        max_files: usize,
    ) -> Result<(DetailTables, usize), CommandError> {
        Self::ask(&self.queries, |reply| Query::DetailTables {
            id,
            include,
            max_files,
            reply,
        })
        .await
        .unwrap_or_else(|| Err(stopped()))
    }

    /// Shares the verified metainfo of a magnet still held for initial file selection.
    /// Returns `Ok(None)` while metadata is pending. The snapshot is immutable and
    /// does not bind storage or sample download progress. Confirmation must still
    /// check the hold because it can be resolved after this read.
    /// The query can run while a removal save is pending.
    ///
    /// # Errors
    /// The torrent is unknown or being removed, the hold has been resolved, or the
    /// engine has stopped.
    pub async fn held_magnet_metainfo(
        &self,
        id: TorrentId,
    ) -> Result<Option<Arc<nt_metainfo::Metainfo>>, CommandError> {
        Self::ask(&self.queries, |reply| Query::HeldMagnetMetainfo(id, reply))
            .await
            .unwrap_or_else(|| Err(stopped()))
    }

    /// Shares the verified, immutable metainfo of a known torrent, including stopped torrents.
    /// Returns `Ok(None)` while a magnet's metadata is pending. This query does no disk I/O.
    ///
    /// # Errors
    /// The torrent is unknown or being removed, or the engine has stopped.
    pub async fn metainfo(
        &self,
        id: TorrentId,
    ) -> Result<Option<Arc<nt_metainfo::Metainfo>>, CommandError> {
        Self::ask(&self.queries, |reply| Query::Metainfo(id, reply))
            .await
            .unwrap_or_else(|| Err(stopped()))
    }

    /// Samples verified bytes, progress and priority for up to 1,000 original file indices.
    /// The response preserves the order of the request. Zero-length files are complete.
    /// Stopped torrents use the same zero-byte baseline and priorities as
    /// [`Self::detail_tables`]. The query uses no paths or disk I/O.
    ///
    /// # Errors
    /// Oversized requests and unknown, padding and symlink indices return
    /// [`CommandErrorCode::InvalidInput`]. Pending metadata, a move, removal or a full
    /// mailbox byte budget returns [`CommandErrorCode::Busy`]. An unknown torrent or a
    /// stopped engine or torrent actor also returns an error.
    pub async fn file_status(
        &self,
        id: TorrentId,
        indices: Vec<FileIndex>,
    ) -> Result<Vec<FileStatus>, CommandError> {
        if indices.len() > nt_session::MAX_FILE_STATUS_INDICES {
            return Err(actor::cmd_err(
                CommandErrorCode::InvalidInput,
                "file status accepts at most 1,000 indices",
            ));
        }
        let indices = indices.into_boxed_slice();
        let budget = self.reserve_mailbox_bytes(
            size_of_val(indices.as_ref()),
            "a file status request exceeds 16 MiB",
        )?;
        Self::ask(&self.queries, |reply| QueuedMsg {
            msg: Query::FileStatus(id, indices, reply),
            _payload_budget: budget,
        })
        .await
        .unwrap_or_else(|| Err(stopped()))
    }

    /// Reads a bounded table in metainfo order, including explicit padding. A count-only
    /// request sets `max_rows` to zero. Paths and block coverage are sampled only if requested
    /// and the full table fits the budget. A stopped torrent uses its resume checkpoint,
    /// including while its removal is being saved.
    ///
    /// # Errors
    /// The torrent is unknown, or the torrent actor or engine stopped. Returns
    /// [`CommandErrorCode::Busy`] if the table needs a torrent actor held for payload removal.
    pub async fn file_table(
        &self,
        id: TorrentId,
        request: files::FileTableRequest,
    ) -> Result<files::FileTable, CommandError> {
        Self::ask(&self.queries, |reply| Query::FileTable(id, request, reply))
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
        Self::ask(&self.tx, |reply| QueuedMsg {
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
        Self::ask(&self.queries, Query::SessionRateHistory)
            .await
            .ok_or_else(stopped)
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
        Self::ask(&self.queries, |r| Query::MagnetUri(id, r))
            .await
            .flatten()
    }

    /// Stops every torrent (writing resume data), the DHT and port mappings.
    /// Waits for the runtime to stop and release the state directory lock. Idempotent.
    pub async fn shutdown(&self) {
        let _ = Self::ask(&self.tx, Msg::Shutdown).await;
        let _ = self.stopped.clone().changed().await;
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use std::{fs, future, thread, time::Duration};

    use super::*;

    fn engine_with_unread_mailbox() -> (
        Arc<Engine>,
        mpsc::Receiver<QueuedMsg>,
        mpsc::Receiver<QueuedMsg<Query>>,
    ) {
        let (tx, rx) = mpsc::channel(8);
        let (queries, query_rx) = mpsc::channel(8);
        let engine = Engine {
            _stop_on_drop: oneshot::channel().0,
            stopped: watch::channel(()).1,
            tx,
            queries,
            mailbox_payload: Arc::new(Semaphore::new(MAILBOX_PAYLOAD_BYTES)),
            shared: Arc::default(),
            state_dir: PathBuf::new(),
            runtime: tokio::runtime::Handle::current(),
        };
        (Arc::new(engine), rx, query_rx)
    }

    #[tokio::test]
    async fn priority_commands_share_the_engine_mailbox_byte_budget() {
        let (engine, mut rx, _queries) = engine_with_unread_mailbox();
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
        let (engine, mut rx, mut queries) = engine_with_unread_mailbox();
        let id = TorrentId(1);
        let timeout = Duration::from_secs(2);
        let settings = tokio::spawn({
            let engine = Arc::clone(&engine);
            async move {
                let ids = vec![id; MAILBOX_PAYLOAD_BYTES / size_of::<TorrentId>()];
                engine.torrent_settings(&ids).await
            }
        });
        let queued = tokio::time::timeout(timeout, queries.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(queued.msg, Query::TorrentSettings(..)));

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
        let (engine, mut rx, _queries) = engine_with_unread_mailbox();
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
        let (engine, mut rx, _queries) = engine_with_unread_mailbox();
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
                    incomplete_path: None,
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
                    root_name: None,
                    path_mappings: Vec::new(),
                    incomplete_path: None,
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

    #[tokio::test]
    async fn import_mapping_capacities_count_towards_mailbox_budget() {
        let (engine, _rx, _queries) = engine_with_unread_mailbox();
        let command = Command::AddTorrent {
            source: nt_api::command::MetainfoSource::Bytes(Vec::new()),
            root_name: None,
            path_mappings: vec![("a".into(), String::with_capacity(MAILBOX_PAYLOAD_BYTES))],
            save_path: PathBuf::new(),
            incomplete_path: None,
            paused: true,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        };
        assert_eq!(
            engine.reserve_command_bytes(&command).unwrap_err().code,
            CommandErrorCode::InvalidInput
        );
        assert_eq!(
            engine.mailbox_payload.available_permits(),
            MAILBOX_PAYLOAD_BYTES
        );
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
