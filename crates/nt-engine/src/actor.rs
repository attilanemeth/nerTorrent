//! The actor that owns the session and the torrent entries.

use std::io::{self, Read as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use nt_api::TorrentId;
use nt_api::alert::{Alert, AlertQueue};
use nt_api::command::{
    Command, CommandError, CommandErrorCode, CommandOutcome, CommandResult, LimitScope, Limits,
    MetainfoSource, Preallocation, QueueMove, SeedingGoals,
};
use nt_api::labels::normalize_labels;
use nt_api::snapshot::{
    SeedingGoalsSource, SeedingGoalsView, SessionMemoryStats, SessionSnapshot, Snapshot,
    SymlinkCounts, TorrentSnapshot, TrackerIssue,
};
use nt_metainfo::{Magnet, Metainfo, torrent_file_bytes};
use nt_session::{
    AddTorrentError, AddTorrentOptions, Session, TorrentHandle, TorrentObserver, TorrentStats,
};
use tokio::sync::{mpsc, oneshot};

use crate::detail::{EngineStatus, FileDetail, StatsDetail, TorrentDetail, format_name};
use crate::row::{Sample, torrent_row};
use crate::store::{
    MAX_TORRENTS, SeedingOverride, StoredSource, StoredState, StoredTorrent, StoredTotals,
    TORRENT_DIR, delete_content, load_state, save_state, write_atomic, write_state_file,
};
use crate::{EngineConfig, Msg, SavePathScope, Shared};

mod outputs;
use outputs::{OutputPaths, Outputs, ResolvedOutput, RestoredOutput};

#[cfg(test)]
mod tests;

/// Largest `.torrent` file we read.
const MAX_TORRENT_FILE: u64 = 32 * 1024 * 1024;

fn push_alert(queue: &mut AlertQueue, alert: Alert) {
    // A rejected push records the overflow. Replace the oldest entry unless capacity is zero.
    if !queue.push(alert) && queue.pop().is_some() {
        queue.push(alert);
    }
}

fn cmd_err(code: CommandErrorCode, message: impl Into<String>) -> CommandError {
    CommandError {
        code,
        message: message.into(),
    }
}

fn io_err(e: &io::Error) -> CommandError {
    cmd_err(CommandErrorCode::Io, e.to_string())
}

fn stopped_err(e: nt_session::TorrentStopped) -> CommandError {
    cmd_err(CommandErrorCode::InvalidState, e.to_string())
}

/// Converts a session ratio to the `u64` thousandths of `SeedingGoalsView`. The view is wider
/// than `SeedingGoals.ratio_milli` (`u32`) because the session ratio is an unbounded `f64`
/// (and may come from a legacy `queue.state`): the cast saturates, so a negative or NaN ratio
/// reads as 0 and a huge one as `u64::MAX`, never wrapping. Widening a `u32` goal is lossless.
fn ratio_milli(ratio: f64) -> u64 {
    (ratio * 1000.0).round() as u64
}

impl SeedingOverride {
    fn thresholds(self) -> (Option<f64>, Option<Duration>) {
        match self {
            Self::Inherited => (None, None),
            Self::Custom(goals) => (
                Some(
                    goals
                        .ratio_milli
                        .map_or(f64::INFINITY, |m| f64::from(m) / 1000.0),
                ),
                Some(
                    goals
                        .seed_time_secs
                        .map_or(Duration::MAX, Duration::from_secs),
                ),
            ),
        }
    }
}

fn stream_err(e: nt_session::StreamError) -> CommandError {
    use nt_session::StreamError as E;
    let code = match e {
        E::BadIndex | E::BadRange | E::BadRate | E::TooLarge | E::Skipped => {
            CommandErrorCode::InvalidInput
        }
        E::Stopped | E::NoMetadata => CommandErrorCode::InvalidState,
        E::Busy => CommandErrorCode::Busy,
        E::Io(_) => CommandErrorCode::Io,
    };
    cmd_err(code, e.to_string())
}

fn unsupported(what: &str) -> CommandError {
    cmd_err(
        CommandErrorCode::Unsupported,
        format!("{what} is not supported by the engine yet"),
    )
}

fn move_err(e: &nt_session::MoveError) -> CommandError {
    use nt_session::MoveError as M;
    let code = match e {
        M::Stopped | M::BadState(_) | M::PathConflict { .. } => CommandErrorCode::InvalidState,
        M::InProgress => CommandErrorCode::Busy,
        M::Target(_) | M::Failed(_) | M::Inconsistent { .. } | M::NotRecorded => {
            CommandErrorCode::Io
        }
    };
    cmd_err(code, e.to_string())
}

fn add_err(e: &AddTorrentError) -> CommandError {
    let code = match e {
        AddTorrentError::Duplicate => CommandErrorCode::Duplicate,
        AddTorrentError::Unsupported(_) => CommandErrorCode::Unsupported,
        AddTorrentError::Layout(_) => CommandErrorCode::InvalidInput,
        AddTorrentError::PathConflict { .. } => CommandErrorCode::InvalidState,
        AddTorrentError::Output(_) => CommandErrorCode::Io,
    };
    cmd_err(code, e.to_string())
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| io::Error::other(e.to_string()))?
}

fn read_capped(path: &Path) -> io::Result<Vec<u8>> {
    let mut buf = Vec::new();
    std::fs::File::open(path)?
        .take(MAX_TORRENT_FILE + 1)
        .read_to_end(&mut buf)?;
    if buf.len() as u64 > MAX_TORRENT_FILE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "torrent file is too large",
        ));
    }
    Ok(buf)
}

async fn load_torrent(source: MetainfoSource) -> Result<(Vec<u8>, Metainfo), CommandError> {
    #[cfg(test)]
    let caller = std::thread::current().id();
    tokio::task::spawn_blocking(move || {
        let bytes = match source {
            MetainfoSource::Bytes(bytes) => bytes,
            MetainfoSource::Path(path) => read_capped(&path).map_err(|e| io_err(&e))?,
        };
        #[cfg(test)]
        assert_ne!(std::thread::current().id(), caller, "parsing on the caller");
        let meta = Metainfo::from_bytes(&bytes).map_err(|e| {
            cmd_err(
                CommandErrorCode::InvalidInput,
                format!("not a valid torrent: {e}"),
            )
        })?;
        Ok((bytes, meta))
    })
    .await
    .map_err(|e| io_err(&io::Error::other(e)))?
}

async fn cached_magnet_output(
    session: Arc<Session>,
    magnet: Magnet,
    root: PathBuf,
) -> io::Result<Option<ResolvedOutput>> {
    blocking(move || {
        session
            .cached_magnet_metainfo(&magnet)
            .map(|meta| OutputPaths::for_metainfo(&meta, &root))
            .transpose()
    })
    .await
}

fn storage_path<'a>(path: &'a Path, scope: Option<&'a SavePathScope>) -> &'a Path {
    scope.map_or(path, |scope| scope.resolved_path.as_path())
}

fn allowed_root(scope: Option<&SavePathScope>) -> Option<&Path> {
    scope.map(|scope| scope.allowed_root.as_path())
}

fn recheck_save_scope(scope: &SavePathScope) -> io::Result<()> {
    match nt_storage::bound::SaveDirectory::open_within(
        &scope.resolved_path,
        Some(&scope.allowed_root),
        false,
    ) {
        Ok(_) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

struct Entry {
    id: TorrentId,
    /// Wire info hash in hex; identifies the torrent for duplicate checks.
    key: String,
    source: StoredSource,
    magnet: Option<Magnet>,
    meta: Option<Arc<Metainfo>>,
    save_path: PathBuf,
    save_scope: Option<SavePathScope>,
    paused: bool,
    preallocation: Option<Preallocation>,
    handle: Option<TorrentHandle>,
    observer: Option<TorrentObserver>,
    cached_row: Option<TorrentSnapshot>,
    tracker_issues: Vec<TrackerIssue>,
    /// Per-torrent rate limits, applied again whenever the torrent starts.
    limits: Limits,
    seeding_override: Option<SeedingOverride>,
    sequential: bool,
    last: Option<TorrentStats>,
    verified_bytes: u64,
    /// All-time totals and times from the last stats seen, for rows without live stats.
    totals: StoredTotals,
    /// User labels, validated and without duplicates.
    labels: Vec<String>,
    error: Option<String>,
    /// A detached storage move of this torrent is running (see `Actor::begin_move`).
    moving: bool,
    /// A removal that arrived during the move; it runs once the move has settled, so it knows
    /// where the files are (see `Actor::on_move_done`).
    pending_remove: Option<PendingRemove>,
}

/// A `Remove` waiting for a running move of the same torrent.
struct PendingRemove {
    delete_files: bool,
    reply: oneshot::Sender<CommandResult>,
}

impl Entry {
    fn storage_path(&self) -> &Path {
        storage_path(&self.save_path, self.save_scope.as_ref())
    }

    fn name(&self) -> String {
        if let Some(m) = &self.meta {
            m.name.clone()
        } else if let Some(n) = self.magnet.as_ref().and_then(|m| m.display_name.clone()) {
            n
        } else {
            self.key.clone()
        }
    }

    fn sample(&self) -> Sample<'_> {
        let mut s = match (&self.last, &self.meta) {
            (Some(s), _) => Sample::from_stats(s),
            (None, Some(m)) => Sample::idle(
                m.num_pieces(),
                m.total_length,
                self.verified_bytes,
                self.totals,
            ),
            (None, None) => Sample::idle(0, 0, 0, self.totals),
        };
        s.moving |= self.moving;
        s.sequential = self.sequential;
        s
    }

    fn attach(&mut self, handle: TorrentHandle) {
        self.observer = Some(handle.observe());
        self.handle = Some(handle);
        self.last = None;
        self.error = None;
        self.tracker_issues.clear();
        self.cached_row = None;
    }

    fn row_queue_fields(&self, session: &Session) -> (Option<u32>, bool) {
        if let Some(h) = &self.handle {
            let (position, auto_managed) = h.queue_position_and_management();
            (position.filter(|_| auto_managed), auto_managed)
        } else {
            (None, self.queue_settings(session).0)
        }
    }

    fn build_row(&self, (position, auto_managed): (Option<u32>, bool)) -> TorrentSnapshot {
        let mut row = torrent_row(
            self.id,
            self.name(),
            &self.save_path,
            self.paused,
            self.error.as_deref(),
            &self.sample(),
        );
        row.info_hash.clone_from(&self.key);
        row.labels.clone_from(&self.labels);
        row.queue_position = position;
        row.auto_managed = auto_managed;
        row.tracker_issues.clone_from(&self.tracker_issues);
        TorrentSnapshot::new(row)
    }

    fn update_tracker_issues(&mut self, issues: Vec<nt_session::TrackerIssue>) {
        let issues: Vec<_> = issues
            .into_iter()
            .map(|issue| TrackerIssue {
                key: issue.key,
                origin: issue.origin,
                reason: issue.reason.to_owned(),
            })
            .collect();
        if self.tracker_issues != issues {
            self.tracker_issues = issues;
            self.cached_row = None;
        }
    }

    /// Applies a new stats publication, even when it projects to the same row.
    /// Returns whether the torrent list needs saving.
    fn apply_stats(&mut self, stats: TorrentStats, alerts: &mut AlertQueue) -> bool {
        if let Some(error) = &stats.error {
            if self.error.is_none()
                && self.last.as_ref().and_then(|s| s.error.as_ref()) != Some(error)
            {
                // Session stats expose the error message without a typed cause.
                push_alert(
                    alerts,
                    Alert::TorrentError {
                        id: self.id,
                        code: CommandErrorCode::Internal,
                    },
                );
            }
        } else if stats.is_durable_finished()
            && !self
                .last
                .as_ref()
                .is_some_and(TorrentStats::is_durable_finished)
        {
            push_alert(alerts, Alert::TorrentFinished { id: self.id });
        }

        let goal_paused =
            stats.state == nt_session::TorrentState::Paused && !self.paused && !stats.moving;
        let list_changed = goal_paused || stats.sequential != self.sequential;
        let mut sample = Sample::from_stats(&stats);
        sample.moving |= self.moving;
        if goal_paused || self.sample() != sample {
            self.cached_row = None;
        }
        self.paused |= goal_paused;
        self.sequential = stats.sequential;
        self.verified_bytes = stats.verified_bytes;
        // Persisted with the next list write; a change alone does not trigger one.
        self.totals = StoredTotals::from_stats(&stats);
        self.last = Some(stats);
        list_changed
    }

    fn stored(&self) -> StoredTorrent {
        StoredTorrent {
            id: self.id,
            source: self.source.clone(),
            save_path: self.save_path.clone(),
            save_scope: self.save_scope.clone(),
            paused: self.paused,
            preallocation: self.preallocation,
            limits: self.limits,
            seeding_override: self.seeding_override,
            sequential: self.sequential,
            verified_bytes: self.verified_bytes,
            totals: self.totals,
            labels: self.labels.clone(),
        }
    }

    fn queue_settings(&self, session: &Session) -> (bool, Option<f64>, Option<Duration>) {
        self.meta
            .as_ref()
            .map(|meta| meta.info_hash)
            .or_else(|| self.magnet.as_ref().map(|magnet| magnet.info_hash))
            .map_or((true, None, None), |hash| {
                session.torrent_queue_settings(hash.wire_id())
            })
    }

    fn start_magnet(
        &self,
        session: &Session,
        outputs: Arc<Outputs>,
    ) -> Result<TorrentHandle, AddTorrentError> {
        let magnet = self
            .magnet
            .as_ref()
            .ok_or(AddTorrentError::Unsupported("no source"))?;
        let id = self.id;
        session.add_magnet_with_output_check(
            magnet.clone(),
            self.storage_path(),
            self.add_options(),
            move |meta, root| outputs.adopt(id, meta, root),
        )
    }

    fn add_options(&self) -> AddTorrentOptions {
        let preallocation = self.preallocation.map(|mode| match mode {
            Preallocation::Sparse => nt_session::Preallocation::Sparse,
            Preallocation::Full => nt_session::Preallocation::Full,
            Preallocation::None => nt_session::Preallocation::None,
        });
        AddTorrentOptions {
            preallocation,
            allowed_save_root: allowed_root(self.save_scope.as_ref()).map(Path::to_path_buf),
            ..AddTorrentOptions::default()
        }
    }

    async fn start(
        &mut self,
        session: &Session,
        outputs: Arc<Outputs>,
    ) -> Result<(), AddTorrentError> {
        let handle = match &self.meta {
            Some(meta) => {
                session
                    .add_shared_torrent_async_with_options(
                        Arc::clone(meta),
                        self.storage_path(),
                        self.add_options(),
                    )
                    .await?
            }
            None => self.start_magnet(session, outputs)?,
        };
        self.apply_limits(&handle);
        self.attach(handle);
        Ok(())
    }

    fn apply_limits(&self, handle: &TorrentHandle) {
        if self.limits != Limits::default() {
            handle.set_limits(self.limits.upload, self.limits.download);
        }
    }

    /// Applies API settings if the queue has an older record. Matching thresholds keep
    /// the session's existing seeding history and any waiver from a user resume.
    async fn sync_seeding_override(
        &self,
        session: &Session,
        handle: &TorrentHandle,
    ) -> Result<(), nt_session::TorrentStopped> {
        if let Some(setting) = self.seeding_override {
            let (ratio, time) = setting.thresholds();
            let (_, saved_ratio, saved_time) = self.queue_settings(session);
            if ratio != saved_ratio || time.map(|t| t.as_secs()) != saved_time.map(|t| t.as_secs())
            {
                handle.set_seeding_goals(ratio, time).await?;
            }
        }
        Ok(())
    }

    /// Stops the torrent, keeping the last stats and the entry.
    async fn stop(&mut self) {
        if let Some(mut h) = self.handle.take() {
            h.shutdown().await;
            // The shutdown reply is sent just before the torrent actor exits.
            while h.changed().await {}
            self.finish(&h);
        }
    }

    fn finish(&mut self, h: &TorrentHandle) {
        self.observer = None;
        self.tracker_issues.clear();
        self.cached_row = None;
        let stats = h.stats();
        self.verified_bytes = stats.verified_bytes;
        self.totals = StoredTotals::from_stats(&stats);
        self.sequential = stats.sequential;
        self.last = Some(stats);
        if self.meta.is_none() {
            self.meta = h.metainfo();
        }
    }

    fn detail(&self, include_files: bool) -> TorrentDetail {
        let meta = self.meta.as_deref();
        let hash = |m: Option<&Metainfo>, magnet: Option<&Magnet>| {
            let ih = m.map(|m| m.info_hash).or(magnet.map(|m| m.info_hash));
            (
                ih.and_then(|h| h.v1()).map(|h| h.to_hex()),
                ih.and_then(|h| h.v2()).map(|h| h.to_hex()),
            )
        };
        let (v1, v2) = hash(meta, self.magnet.as_ref());
        let files = meta
            .filter(|_| include_files)
            .map(|m| {
                let single = m.is_single_file();
                m.files
                    .iter()
                    .filter(|f| !f.pad)
                    .map(|f| FileDetail {
                        path: if single {
                            m.name.clone()
                        } else {
                            format!("{}/{}", m.name, f.path.join("/"))
                        },
                        size: f.length,
                    })
                    .collect()
            })
            .unwrap_or_default();
        let trackers = match meta {
            Some(m) if !m.trackers.is_empty() => m.trackers.clone(),
            _ => self
                .magnet
                .as_ref()
                .filter(|m| !m.trackers.is_empty())
                .map(|m| vec![m.trackers.clone()])
                .unwrap_or_default(),
        };
        let web_seeds = match meta {
            Some(m) if !m.url_list.is_empty() => m.url_list.clone(),
            _ => self
                .magnet
                .as_ref()
                .map(|m| m.web_seeds.clone())
                .unwrap_or_default(),
        };
        TorrentDetail {
            id: self.id,
            name: self.name(),
            save_path: self.save_path.display().to_string(),
            has_metadata: meta.is_some(),
            info_hash_v1: v1,
            info_hash_v2: v2,
            format: meta.map(|m| format_name(m).to_owned()),
            content_size: meta.map(Metainfo::content_length),
            piece_length: meta.map(|m| m.piece_length),
            piece_count: meta.map(Metainfo::num_pieces),
            private: meta.is_some_and(|m| m.private),
            comment: meta.and_then(|m| m.comment.clone()),
            created_by: meta.and_then(|m| m.created_by.clone()),
            creation_date: meta.and_then(|m| m.creation_date),
            files,
            trackers,
            web_seeds,
            stats: self.last.as_ref().map(StatsDetail::from),
            can_save_torrent: meta.is_some(),
        }
    }

    fn magnet_uri(&self) -> Option<String> {
        if let Some(m) = &self.meta {
            let trackers = if m.trackers.is_empty() {
                self.magnet
                    .as_ref()
                    .map(|g| g.trackers.clone())
                    .unwrap_or_default()
            } else {
                m.trackers.iter().flatten().cloned().collect()
            };
            Some(
                Magnet {
                    info_hash: m.info_hash,
                    display_name: Some(m.name.clone()),
                    trackers,
                    web_seeds: m.url_list.clone(),
                    peers: Vec::new(),
                    select_only: self
                        .magnet
                        .as_ref()
                        .map(|g| g.select_only.clone())
                        .unwrap_or_default(),
                }
                .to_uri(),
            )
        } else {
            self.magnet.as_ref().map(Magnet::to_uri)
        }
    }
}

/// A detached storage move that finished (see `Actor::begin_move`).
struct MoveDone {
    id: TorrentId,
    save_path: PathBuf,
    save_scope: Option<SavePathScope>,
    result: Result<(), nt_session::MoveError>,
    reply: oneshot::Sender<CommandResult>,
}

/// A removal running in the background (see `Actor::remove_entry`).
struct Removing {
    id: TorrentId,
    key: String,
    save_path: PathBuf,
    deleting_files: bool,
}

/// A detached removal that finished.
struct RemovalDone {
    id: TorrentId,
    result: io::Result<()>,
}

#[derive(Default)]
struct SamplingCounters {
    stats_cloned: u64,
    rows_rebuilt: u64,
    snapshots_materialized: u64,
}

pub(crate) struct Actor {
    moves_tx: mpsc::UnboundedSender<MoveDone>,
    moves_rx: mpsc::UnboundedReceiver<MoveDone>,
    /// Detached removals (see `Actor::remove_entry`) report here when they are over.
    removals_tx: mpsc::UnboundedSender<RemovalDone>,
    removals_rx: mpsc::UnboundedReceiver<RemovalDone>,
    /// The removals still running in the background; the actor no longer lists these
    /// torrents, but their files and state records are not gone yet.
    removing: Vec<Removing>,
    /// Test seam: a background removal waits for a permit here before it stops the torrent,
    /// as if the shutdown were slow.
    #[cfg(test)]
    removal_gate: Option<Arc<tokio::sync::Semaphore>>,
    session: Arc<Session>,
    outputs: Arc<Outputs>,
    state_dir: PathBuf,
    entries: Vec<Entry>,
    next_id: u64,
    alerts: AlertQueue,
    shared: Arc<Shared>,
    /// The queue limits as last set (the session has no getter).
    queue: nt_session::queue::QueueConfig,
    /// Configuration defaults used when the API has not supplied a replacement.
    startup_seeding_goals: SeedingGoalsView,
    session_seeding_goals: Option<SeedingGoals>,
    /// An observed setting changed or a save failed. Cleared by a successful save.
    list_dirty: bool,
    list_save_failed: bool,
    sampling: SamplingCounters,
}

impl Actor {
    /// The torrent's session handle, or an error when it is not running.
    fn running_handle(&self, i: usize) -> Result<&TorrentHandle, CommandError> {
        self.entries[i]
            .handle
            .as_ref()
            .ok_or_else(|| cmd_err(CommandErrorCode::InvalidState, "the torrent is not running"))
    }

    pub(crate) async fn new(config: EngineConfig, shared: Arc<Shared>) -> io::Result<Self> {
        let session_config = config
            .settings
            .session_config(Some(config.state_dir.clone()));
        Self::start(
            config.state_dir,
            session_config,
            config.settings.alert_capacity(),
            shared,
        )
        .await
    }

    async fn start(
        dir: PathBuf,
        mut session_config: nt_session::SessionConfig,
        alert_capacity: usize,
        shared: Arc<Shared>,
    ) -> io::Result<Self> {
        let queue = session_config.queue;
        let startup_seeding_goals = SeedingGoalsView {
            ratio_milli: session_config.share_ratio_limit.map(ratio_milli),
            seed_time_secs: session_config.seed_time_limit.map(|limit| limit.as_secs()),
            ..SeedingGoalsView::default()
        };
        let stored = blocking({
            let dir = dir.clone();
            move || {
                std::fs::create_dir_all(&dir)?;
                load_state(&dir)
            }
        })
        .await?;
        if let Some(goals) = stored.seeding_goals {
            session_config.share_ratio_limit = goals.ratio_milli.map(|m| f64::from(m) / 1000.0);
            session_config.seed_time_limit = goals.seed_time_secs.map(Duration::from_secs);
        }
        let session = Session::new(session_config).await?;
        let (moves_tx, moves_rx) = mpsc::unbounded_channel();
        let (removals_tx, removals_rx) = mpsc::unbounded_channel();
        let mut actor = Self {
            moves_tx,
            moves_rx,
            removals_tx,
            removals_rx,
            removing: Vec::new(),
            #[cfg(test)]
            removal_gate: None,
            session: Arc::new(session),
            outputs: Arc::default(),
            state_dir: dir,
            entries: Vec::new(),
            next_id: stored.next_id.max(1),
            alerts: AlertQueue::with_capacity(alert_capacity),
            shared,
            queue,
            startup_seeding_goals,
            session_seeding_goals: stored.seeding_goals,
            list_dirty: false,
            list_save_failed: false,
            sampling: SamplingCounters::default(),
        };
        for t in stored.torrents {
            actor.restore(t).await;
        }
        // Install claims even for paused entries before any magnet can adopt cached metadata.
        for i in 0..actor.entries.len() {
            actor.start_restored(i).await;
        }
        actor.publish();
        Ok(actor)
    }

    async fn restore(&mut self, t: StoredTorrent) {
        let (meta, magnet) = match &t.source {
            StoredSource::File { path } => {
                let parsed = load_torrent(MetainfoSource::Path(path.clone())).await;
                match parsed {
                    Ok((_, m)) => (Some(Arc::new(m)), None),
                    Err(e) => {
                        tracing::warn!(
                            "dropping torrent {}: {}: {}",
                            t.id.0,
                            path.display(),
                            e.message
                        );
                        push_alert(
                            &mut self.alerts,
                            Alert::TorrentError {
                                id: t.id,
                                code: e.code,
                            },
                        );
                        return;
                    }
                }
            }
            StoredSource::Magnet { uri } => match Magnet::parse(uri) {
                Ok(m) => (None, Some(m)),
                Err(e) => {
                    tracing::warn!("dropping magnet {}: {e}", t.id.0);
                    push_alert(
                        &mut self.alerts,
                        Alert::TorrentError {
                            id: t.id,
                            code: CommandErrorCode::InvalidInput,
                        },
                    );
                    return;
                }
            },
        };
        let key = match (&meta, &magnet) {
            (Some(m), _) => m.info_hash.wire_id().to_hex(),
            (None, Some(g)) => g.info_hash.wire_id().to_hex(),
            (None, None) => return,
        };
        let e = Entry {
            id: t.id,
            key,
            source: t.source,
            magnet,
            meta,
            save_path: t.save_path,
            save_scope: t.save_scope,
            paused: t.paused,
            preallocation: t.preallocation,
            handle: None,
            observer: None,
            cached_row: None,
            tracker_issues: Vec::new(),
            limits: t.limits,
            seeding_override: t.seeding_override,
            sequential: t.sequential,
            last: None,
            verified_bytes: t.verified_bytes,
            totals: t.totals,
            labels: t.labels,
            error: None,
            moving: false,
            pending_remove: None,
        };
        let root = e.storage_path().to_path_buf();
        let output = match (&e.meta, &e.magnet) {
            (Some(meta), _) => {
                let meta = Arc::clone(meta);
                blocking(move || OutputPaths::for_metainfo(&meta, &root).map(RestoredOutput::Known))
                    .await
            }
            (_, Some(magnet)) => {
                let session = Arc::clone(&self.session);
                let magnet = magnet.clone();
                blocking(move || match session.cached_magnet_metainfo(&magnet) {
                    Some(meta) => {
                        OutputPaths::for_metainfo(&meta, &root).map(RestoredOutput::Known)
                    }
                    None => OutputPaths::possible_magnet_root(&root)
                        .map(RestoredOutput::UnverifiedMagnet),
                })
                .await
            }
            (None, None) => return,
        };
        self.outputs.restore(e.id, output);
        self.next_id = self.next_id.max(t.id.0.saturating_add(1));
        self.entries.push(e);
    }

    async fn start_restored(&mut self, i: usize) {
        let e = &mut self.entries[i];
        if !e.paused {
            // Engine::start drives startup on a dedicated thread, so it can block here.
            let result = match &e.meta {
                Some(meta) => self.session.add_shared_torrent_with_options(
                    Arc::clone(meta),
                    e.storage_path(),
                    e.add_options(),
                ),
                None => e.start_magnet(&self.session, Arc::clone(&self.outputs)),
            };
            match result {
                Ok(handle) => {
                    e.apply_limits(&handle);
                    if let Err(err) = e.sync_seeding_override(&self.session, &handle).await {
                        tracing::warn!(id = e.id.0, error = %err, "cannot restore seeding goals");
                    }
                    // The session's record may say "paused" (a crash after a pause but
                    // before this list was saved): the list is the truth.
                    let _ = handle.resume().await;
                    e.attach(handle);
                }
                Err(err) => {
                    let err = add_err(&err);
                    push_alert(
                        &mut self.alerts,
                        Alert::TorrentError {
                            id: e.id,
                            code: err.code,
                        },
                    );
                    e.error = Some(err.message);
                }
            }
        }
    }

    pub(crate) async fn run(mut self, mut rx: mpsc::Receiver<Msg>) {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                msg = rx.recv() => match msg {
                    None => { self.stop().await; break; }
                    Some(Msg::Shutdown(done)) => { self.stop().await; let _ = done.send(()); break; }
                    Some(msg) => self.handle(msg).await,
                },
                Some(d) = self.moves_rx.recv() => self.on_move_done(d).await,
                Some(d) = self.removals_rx.recv() => self.on_removal_done(d),
                _ = tick.tick() => self.on_tick().await,
            }
        }
    }

    async fn on_tick(&mut self) {
        self.sample_entries();
        if self.list_dirty {
            self.persist().await;
        }
        self.publish();
    }

    async fn handle(&mut self, msg: Msg) {
        match msg {
            Msg::Command(Command::MoveStorage { id, save_path }, reply) => {
                self.begin_move(id, save_path, None, reply).await;
            }
            Msg::ScopedCommand(cmd, scope, reply) => {
                let check = scope.clone();
                if let Err(error) = blocking(move || recheck_save_scope(&check)).await {
                    let _ = reply.send(Err(io_err(&error)));
                    return;
                }
                if let Command::MoveStorage { id, save_path } = cmd {
                    self.begin_move(id, save_path, Some(scope), reply).await;
                } else {
                    let result = self.command_scoped(cmd, Some(scope)).await;
                    self.publish_command_effects();
                    let _ = reply.send(result);
                }
            }
            Msg::Command(Command::Remove { id, delete_files }, reply)
                if self.find(id).is_some_and(|i| self.entries[i].moving) =>
            {
                self.defer_remove(id, delete_files, reply);
                self.publish_command_effects();
            }
            Msg::Command(cmd, reply) => {
                let r = self.command(cmd).await;
                self.publish_command_effects();
                let _ = reply.send(r);
            }
            Msg::EditTorrentSettings(id, update, reply) => {
                let result = self.edit_torrent_settings(id, update).await;
                self.publish_command_effects();
                let _ = reply.send(result);
            }
            Msg::Detail(id, include_files, reply) => {
                let _ = reply.send(self.find(id).map(|i| self.entries[i].detail(include_files)));
            }
            Msg::DetailTables {
                id,
                include,
                max_files,
                reply,
            } => {
                let _ = reply.send(self.torrent_detail(id, include, max_files).await);
            }
            Msg::MagnetUri(id, reply) => {
                let _ = reply.send(self.find(id).and_then(|i| self.entries[i].magnet_uri()));
            }
            Msg::SaveTorrent(id, path, reply) => {
                let _ = reply.send(self.save_torrent(id, path).await);
            }
            Msg::PopAlert(reply) => {
                if !reply.is_closed() {
                    let _ = reply.send(self.alerts.pop());
                }
            }
            Msg::DrainAlerts(max, reply) => {
                if !reply.is_closed() {
                    let count = max.min(self.alerts.len());
                    let mut batch = Vec::with_capacity(count);
                    batch.extend((0..count).filter_map(|_| self.alerts.pop()));
                    let _ = reply.send(batch);
                }
            }
            Msg::Shutdown(_) => {}
        }
    }

    fn find(&self, id: TorrentId) -> Option<usize> {
        self.entries.iter().position(|e| e.id == id)
    }

    fn require(&self, id: TorrentId) -> Result<usize, CommandError> {
        self.find(id)
            .ok_or_else(|| cmd_err(CommandErrorCode::NotFound, format!("no torrent {}", id.0)))
    }

    async fn edit_torrent_settings(
        &mut self,
        id: TorrentId,
        update: crate::EditTorrentSettings,
    ) -> Result<Limits, CommandError> {
        let entry = &self.entries[self.require(id)?];
        let previous = entry.limits;
        let patch = update(previous, self.seeding_goals_view(entry));
        if let Some(goals) = patch.seeding_goals {
            let command = match goals {
                Some(goals) => Command::SetSeedingGoals { id, goals },
                None => Command::ClearSeedingGoals { id },
            };
            self.command(command).await?;
        }
        if let Some(limits) = patch.limits.filter(|limits| *limits != previous) {
            self.command(Command::SetLimits {
                scope: LimitScope::Torrent { id },
                limits,
            })
            .await?;
        }
        Ok(previous)
    }

    async fn command(&mut self, cmd: Command) -> CommandResult {
        self.command_scoped(cmd, None).await
    }

    async fn command_scoped(
        &mut self,
        cmd: Command,
        save_scope: Option<SavePathScope>,
    ) -> CommandResult {
        if save_scope.is_some()
            && !matches!(cmd, Command::AddTorrent { .. } | Command::AddMagnet { .. })
        {
            return Err(cmd_err(
                CommandErrorCode::InvalidInput,
                "a save scope requires an add or move",
            ));
        }
        match cmd {
            Command::AddTorrent {
                source,
                save_path,
                paused,
                preallocation,
                labels,
            } => {
                self.add_torrent(source, save_path, save_scope, paused, preallocation, labels)
                    .await
            }
            Command::AddMagnet {
                uri,
                save_path,
                paused,
                preallocation,
                labels,
            } => {
                self.add_magnet(&uri, save_path, save_scope, paused, preallocation, labels)
                    .await
            }
            Command::SetLabels { id, labels } => {
                let labels = normalize_labels(labels)?;
                let i = self.require(id)?;
                let entry = &mut self.entries[i];
                if entry.labels != labels {
                    entry.labels = labels;
                    entry.cached_row = None;
                }
                self.persist().await;
                Ok(CommandOutcome::Accepted)
            }
            Command::Pause { id } => {
                let i = self.require(id)?;
                // The torrent stays registered in the session (it keeps its output files
                // reserved and its progress); the session closes its peers and announces.
                if let Some(h) = &self.entries[i].handle
                    && h.pause().await.is_err()
                {
                    // The torrent actor is gone: forget the handle, keep the entry.
                    self.entries[i].stop().await;
                }
                let entry = &mut self.entries[i];
                if !entry.paused {
                    entry.paused = true;
                    entry.cached_row = None;
                }
                self.persist().await;
                Ok(CommandOutcome::Accepted)
            }
            Command::Resume { id } => {
                let i = self.require(id)?;
                self.resume(i).await?;
                self.persist().await;
                Ok(CommandOutcome::Accepted)
            }
            Command::Remove { id, delete_files } => {
                let i = self.require(id)?;
                self.remove_entry(i, delete_files, Vec::new()).await
            }
            Command::SetLimits { scope, limits } => match scope {
                LimitScope::Global => {
                    self.session.set_limits(limits.upload, limits.download);
                    Ok(CommandOutcome::Accepted)
                }
                LimitScope::Torrent { id } => {
                    let i = self.require(id)?;
                    // A torrent without a handle receives its limits the next time it starts.
                    self.entries[i].limits = limits;
                    if let Some(h) = &self.entries[i].handle {
                        h.set_limits(limits.upload, limits.download);
                    }
                    self.persist().await;
                    Ok(CommandOutcome::Accepted)
                }
                LimitScope::Peer { .. } => Err(unsupported("per-peer rate limits")),
            },
            Command::SetFilePriority {
                id,
                file_index,
                priority,
            } => {
                let i = self.require(id)?;
                self.set_file_priorities(i, &[(file_index, priority)])
                    .await?;
                Ok(CommandOutcome::Accepted)
            }
            Command::SetFilePriorities { id, files } => {
                let i = self.require(id)?;
                self.set_file_priorities(i, &files).await?;
                Ok(CommandOutcome::Accepted)
            }
            Command::GetTorrentDetail { id, include } => {
                let (detail, _) = self.torrent_detail(id, include, usize::MAX).await?;
                Ok(CommandOutcome::TorrentDetail(detail))
            }
            Command::Recheck { id } => {
                let i = self.require(id)?;
                self.recheck(i).await?;
                Ok(CommandOutcome::Accepted)
            }
            // Handled in `handle` (the reply waits for the move without blocking the engine).
            Command::MoveStorage { .. } => Err(unsupported("moving storage")),
            Command::ForceReannounce { id } => {
                let i = self.require(id)?;
                // A paused torrent has nothing registered to announce; the session ignores it.
                let Some(h) = &self.entries[i].handle else {
                    return Err(cmd_err(
                        CommandErrorCode::InvalidState,
                        "the torrent is not running",
                    ));
                };
                h.reannounce().await.map_err(stopped_err)?;
                Ok(CommandOutcome::Accepted)
            }
            Command::QueueMove { id, to } => {
                let i = self.require(id)?;
                let h = self.running_handle(i)?;
                match to {
                    QueueMove::Up => h.queue_up().await,
                    QueueMove::Down => h.queue_down().await,
                    QueueMove::Top => h.queue_top().await,
                    QueueMove::Bottom => h.queue_bottom().await,
                }
                .map_err(stopped_err)?;
                Ok(CommandOutcome::Accepted)
            }
            Command::SetAutoManaged { id, enabled } => {
                let i = self.require(id)?;
                self.running_handle(i)?
                    .set_auto_managed(enabled)
                    .await
                    .map_err(stopped_err)?;
                Ok(CommandOutcome::Accepted)
            }
            Command::SetSeedingGoals { id, goals } => {
                let i = self.require(id)?;
                let setting = SeedingOverride::Custom(goals);
                // A paused or queued torrent has no handle: the stored override is applied
                // when it starts (`sync_seeding_override`).
                if let Some(h) = &self.entries[i].handle {
                    let (ratio, time) = setting.thresholds();
                    h.set_seeding_goals(ratio, time)
                        .await
                        .map_err(stopped_err)?;
                }
                self.entries[i].seeding_override = Some(setting);
                self.persist().await;
                Ok(CommandOutcome::Accepted)
            }
            Command::ClearSeedingGoals { id } => {
                let i = self.require(id)?;
                let entry = &self.entries[i];
                let (_, ratio, time) = entry.queue_settings(&self.session);
                if let Some(h) = &entry.handle
                    && (ratio.is_some() || time.is_some())
                {
                    h.set_seeding_goals(None, None).await.map_err(stopped_err)?;
                }
                self.entries[i].seeding_override = Some(SeedingOverride::Inherited);
                self.persist().await;
                Ok(CommandOutcome::Accepted)
            }
            Command::SetSessionSettings { settings } => {
                // The queue limits are literal here: 0 means no slots (unlike
                // `EngineSettings`, where 0 is unlimited).
                let q = &mut self.queue;
                if let Some(n) = settings.active_downloads {
                    q.active_downloads = n as usize;
                }
                if let Some(n) = settings.active_seeds {
                    q.active_seeds = n as usize;
                }
                if let Some(n) = settings.active_checking {
                    q.active_checking = n as usize;
                }
                if let Some(n) = settings.active_limit {
                    q.active_limit = n as usize;
                }
                self.session.set_queue_limits(self.queue);
                if let Some(g) = settings.seeding_goals {
                    self.session.set_seeding_goals(
                        g.ratio_milli.map(|m| f64::from(m) / 1000.0),
                        g.seed_time_secs.map(Duration::from_secs),
                    );
                    self.session_seeding_goals = Some(g);
                    self.persist().await;
                }
                Ok(CommandOutcome::Accepted)
            }
            Command::SetSequential { id, enabled } => {
                let i = self.require(id)?;
                self.started_handle(i)
                    .await?
                    .set_sequential(enabled)
                    .await
                    .map_err(stopped_err)?;
                let entry = &mut self.entries[i];
                if entry.sequential != enabled {
                    entry.sequential = enabled;
                    entry.cached_row = None;
                }
                self.persist().await;
                Ok(CommandOutcome::Accepted)
            }
            Command::SetStreamingRange {
                id,
                file,
                range,
                playback_bytes_per_sec,
            } => {
                let i = self.require(id)?;
                let file = usize::try_from(file.0).unwrap_or(usize::MAX);
                self.started_handle(i)
                    .await?
                    .set_streaming_range(file, range.offset, range.len, playback_bytes_per_sec)
                    .await
                    .map_err(stream_err)?;
                Ok(CommandOutcome::Accepted)
            }
            Command::ClearStreaming { id } => {
                let i = self.require(id)?;
                // Nothing to clear on a torrent that is not running.
                if let Some(h) = &self.entries[i].handle {
                    h.clear_streaming().await.map_err(stopped_err)?;
                }
                Ok(CommandOutcome::Accepted)
            }
        }
    }

    /// Samples the requested detail tables. A torrent without a running handle (added paused or
    /// failed to start) has no peers and no announce state: its files show no progress and
    /// `Normal` priority and its trackers are listed as not contacted.
    async fn torrent_detail(
        &self,
        id: TorrentId,
        include: nt_api::command::DetailParts,
        max_files: usize,
    ) -> Result<(nt_api::snapshot::TorrentDetail, usize), CommandError> {
        let entry = &self.entries[self.require(id)?];
        let ((data, files_total), stats) = if let Some(h) = &entry.handle {
            let sample = if include.peers || include.trackers || include.files {
                h.detail_with_file_limit(
                    nt_session::DetailInclude {
                        peers: include.peers,
                        trackers: include.trackers,
                        files: include.files,
                    },
                    max_files,
                )
                .await
                .map_err(stopped_err)?
            } else {
                (nt_session::TorrentDetailData::default(), 0)
            };
            (sample, Some(h.stats()))
        } else {
            (
                offline_detail(entry.meta.as_deref(), include, max_files),
                None,
            )
        };
        let symlinks =
            stats
                .as_ref()
                .or(entry.last.as_ref())
                .map_or_else(SymlinkCounts::default, |stats| SymlinkCounts {
                    created: stats.symlinks_created,
                    skipped: stats.symlinks_skipped,
                    errors: stats.symlink_errors,
                });
        Ok((
            detail_snapshot(
                id,
                &data,
                entry.limits,
                self.seeding_goals_view(entry),
                symlinks,
            ),
            files_total,
        ))
    }

    fn seeding_goals_view(&self, entry: &Entry) -> SeedingGoalsView {
        let mut goals = self
            .session_seeding_goals
            .map_or(self.startup_seeding_goals, |g| SeedingGoalsView {
                ratio_milli: g.ratio_milli.map(u64::from),
                seed_time_secs: g.seed_time_secs,
                action_on_reach: g.action_on_reach,
                source: SeedingGoalsSource::Inherited,
            });
        match entry.seeding_override {
            Some(SeedingOverride::Inherited) => return goals,
            Some(SeedingOverride::Custom(custom)) => {
                return SeedingGoalsView {
                    ratio_milli: custom.ratio_milli.map(u64::from),
                    seed_time_secs: custom.seed_time_secs,
                    action_on_reach: custom.action_on_reach,
                    source: SeedingGoalsSource::Custom,
                };
            }
            None => {}
        }
        let (_, ratio, time) = entry.queue_settings(&self.session);
        if let Some(ratio) = ratio {
            goals.ratio_milli = ratio.is_finite().then(|| ratio_milli(ratio));
        }
        if let Some(time) = time {
            // Older overrides stored only in queue.state use the disabled sentinel.
            let secs = time.as_secs();
            goals.seed_time_secs = (secs != u64::MAX).then_some(secs);
        }
        if ratio.is_some() || time.is_some() {
            goals.source = SeedingGoalsSource::Custom;
        }
        goals
    }

    /// The entry's running torrent: starts it (paused again if the user had paused it) when it
    /// is not in the session, like a priority change does.
    async fn started_handle(
        &mut self,
        i: usize,
    ) -> Result<nt_session::TorrentHandle, CommandError> {
        if self.entries[i].handle.is_none() {
            self.ensure_started(i).await?;
            if self.entries[i].paused
                && let Some(h) = &self.entries[i].handle
            {
                h.pause().await.map_err(stopped_err)?;
            }
        }
        self.entries[i]
            .handle
            .clone()
            .ok_or_else(|| cmd_err(CommandErrorCode::InvalidState, "the torrent is not running"))
    }

    /// Adds the entry's torrent to the session if it is not there (a torrent added paused, or
    /// one that failed to start).
    async fn ensure_started(&mut self, i: usize) -> Result<(), CommandError> {
        if self.entries[i].handle.is_some() {
            return Ok(());
        }
        // The session may still be tearing the stopped torrent down.
        let mut tries = 0;
        loop {
            match self.entries[i]
                .start(&self.session, Arc::clone(&self.outputs))
                .await
            {
                Ok(()) => {
                    // Before any caller resumes the torrent, so it never runs with the goals
                    // the queue record still holds from an earlier override.
                    let entry = &self.entries[i];
                    if let Some(handle) = &entry.handle
                        && let Err(err) = entry.sync_seeding_override(&self.session, handle).await
                    {
                        tracing::warn!(id = entry.id.0, error = %err, "cannot restore seeding goals");
                    }
                    return Ok(());
                }
                Err(AddTorrentError::Duplicate) if tries < 40 => {
                    tries += 1;
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(e) => {
                    let err = add_err(&e);
                    let id = self.entries[i].id;
                    push_alert(&mut self.alerts, Alert::TorrentError { id, code: err.code });
                    return Err(err);
                }
            }
        }
    }

    async fn resume(&mut self, i: usize) -> Result<(), CommandError> {
        if !self.entries[i].paused && self.entries[i].error.is_none() {
            return Ok(());
        }
        self.ensure_started(i).await?;
        // A torrent started from a resume record that says "paused" starts paused in the
        // session; resuming is idempotent either way.
        if let Some(h) = &self.entries[i].handle {
            h.resume().await.map_err(stopped_err)?;
        }
        let entry = &mut self.entries[i];
        if entry.paused {
            entry.paused = false;
            entry.cached_row = None;
        }
        Ok(())
    }

    async fn recheck(&mut self, i: usize) -> Result<(), CommandError> {
        if self.entries[i].handle.is_none() {
            self.ensure_started(i).await?;
            if self.entries[i].paused
                && let Some(h) = &self.entries[i].handle
            {
                // Check it, but do not let it connect: it stays paused.
                h.pause().await.map_err(stopped_err)?;
            }
        }
        if let Some(h) = &self.entries[i].handle {
            h.recheck().await.map_err(stopped_err)?;
        }
        Ok(())
    }

    /// Applies a file priority to the running torrent (starting it first if it is not in the
    /// session, like a recheck). The session keeps the priorities in the torrent's resume
    /// record, so a restart restores them.
    /// Applies `files` in order (later entries win); every index is checked first when the
    /// file list is known, so a bad entry changes nothing.
    async fn set_file_priorities(
        &mut self,
        i: usize,
        files: &[(nt_api::FileIndex, nt_api::command::FilePriority)],
    ) -> Result<(), CommandError> {
        use nt_api::command::FilePriority as Api;
        use nt_session::FilePriority as Session;
        let index = |f: nt_api::FileIndex| usize::try_from(f.0).unwrap_or(usize::MAX);
        if let Some(meta) = &self.entries[i].meta
            && files.iter().any(|&(f, _)| index(f) >= meta.files.len())
        {
            return Err(cmd_err(CommandErrorCode::InvalidInput, "no such file"));
        }
        if self.entries[i].handle.is_none() {
            self.ensure_started(i).await?;
            if self.entries[i].paused
                && let Some(h) = &self.entries[i].handle
            {
                h.pause().await.map_err(stopped_err)?;
            }
        }
        let Some(h) = &self.entries[i].handle else {
            return Err(cmd_err(
                CommandErrorCode::InvalidState,
                "the torrent is not running",
            ));
        };
        for &(file, priority) in files {
            let priority = match priority {
                Api::Skip => Session::Skip,
                Api::Low => Session::Low,
                Api::Normal => Session::Normal,
                Api::High => Session::High,
            };
            h.set_file_priority(index(file), priority)
                .await
                .map_err(|e| {
                    use nt_session::FilePriorityError as E;
                    let code = match e {
                        E::BadIndex | E::BadLength { .. } => CommandErrorCode::InvalidInput,
                        E::NoMetadata | E::Stopped => CommandErrorCode::InvalidState,
                        E::Storage(_) => CommandErrorCode::Io,
                        E::Busy => CommandErrorCode::Busy,
                    };
                    cmd_err(code, e.to_string())
                })?;
        }
        Ok(())
    }

    /// Removes the torrent; with `delete_files` its payload goes too, from the entry's save
    /// path and from every root in `also` (where a move that did not settle may have left
    /// files).
    ///
    /// The entry leaves the list, the snapshot and the stored list at once. The slow part (the
    /// torrent's shutdown with its last checkpoint and flush, then the state files and the
    /// payload) runs in a background task that owns the entry, so the actor keeps serving
    /// meanwhile; see `run_removal`. A failure there is an alert, not a reply.
    async fn remove_entry(
        &mut self,
        i: usize,
        delete_files: bool,
        also: Vec<(PathBuf, Option<SavePathScope>)>,
    ) -> CommandResult {
        let id = self.entries[i].id;
        // Keep the entry and its live handle until the list update is durable.
        self.try_persist_without(Some(id)).await.map_err(|e| {
            cmd_err(
                CommandErrorCode::Io,
                format!("cannot save the torrent list: {e}"),
            )
        })?;
        let delete_files = self.outputs.begin_removal(id, delete_files);
        let e = self.entries.remove(i);
        self.removing.push(Removing {
            id,
            key: e.key.clone(),
            save_path: e.save_path.clone(),
            deleting_files: delete_files,
        });
        push_alert(&mut self.alerts, Alert::TorrentRemoved { id });
        let session = Arc::clone(&self.session);
        let done = self.removals_tx.clone();
        #[cfg(test)]
        let gate = self.removal_gate.clone();
        let inner = tokio::spawn(async move {
            #[cfg(test)]
            if let Some(gate) = gate {
                // A closed gate makes the task panic (the test of a failing task).
                let _ = gate.acquire().await.expect("removal gate closed");
            }
            run_removal(&session, e, delete_files, also).await
        });
        // Whatever happens to the task (a panic, an abort), the outcome is reported, so
        // `removing` never stays stuck and a stopping engine does not wait for nothing.
        tokio::spawn(async move {
            let result = match inner.await {
                Ok(result) => result,
                Err(err) => Err(io::Error::other(format!("the removal task failed: {err}"))),
            };
            let _ = done.send(RemovalDone { id, result });
        });
        Ok(CommandOutcome::Accepted)
    }

    /// A background removal is over: a failure becomes an alert (the command was answered
    /// when the torrent left the list).
    fn on_removal_done(&mut self, d: RemovalDone) {
        self.removing.retain(|r| r.id != d.id);
        self.outputs.release(d.id);
        if let Err(err) = d.result {
            tracing::warn!("removing torrent {} did not complete: {err}", d.id.0);
            push_alert(
                &mut self.alerts,
                Alert::TorrentError {
                    id: d.id,
                    code: io_err(&err).code,
                },
            );
        }
    }

    /// Waits for the background removals, up to `limit`, so a stopping engine does not leave
    /// files half-deleted. A removal still running after that is left running in the background
    /// until the engine is dropped (it is not aborted mid-delete).
    async fn finish_removals(&mut self, limit: Duration) {
        let deadline = tokio::time::Instant::now() + limit;
        while !self.removing.is_empty() {
            match tokio::time::timeout_at(deadline, self.removals_rx.recv()).await {
                Ok(Some(d)) => self.on_removal_done(d),
                Ok(None) | Err(_) => break,
            }
        }
    }

    /// A `Remove` for a torrent whose files are being moved waits for the move: the payload
    /// is deleted where the move's outcome says it is (see `on_move_done`), never by name
    /// under a root the files may just have left.
    fn defer_remove(
        &mut self,
        id: TorrentId,
        delete_files: bool,
        reply: oneshot::Sender<CommandResult>,
    ) {
        let Some(i) = self.find(id) else {
            let _ = reply.send(Err(cmd_err(
                CommandErrorCode::NotFound,
                format!("no torrent {}", id.0),
            )));
            return;
        };
        if self.entries[i].pending_remove.is_some() {
            let _ = reply.send(Err(cmd_err(
                CommandErrorCode::InvalidState,
                "the torrent is already being removed",
            )));
            return;
        }
        self.entries[i].pending_remove = Some(PendingRemove {
            delete_files,
            reply,
        });
    }

    /// Starts moving the torrent's files to `save_path`. The torrent is paused for the move
    /// by the session and resumes afterwards (unless it was paused); a torrent that is not
    /// running is started paused for it, like for a recheck. The move itself runs detached:
    /// `reply` is answered when it is over (after the new path is stored), and meanwhile the
    /// engine keeps handling other commands and the row shows the `Moving` state.
    async fn begin_move(
        &mut self,
        id: TorrentId,
        save_path: PathBuf,
        save_scope: Option<SavePathScope>,
        reply: oneshot::Sender<CommandResult>,
    ) {
        let started = async {
            let i = self.require(id)?;
            if self.entries[i].moving {
                return Err(move_err(&nt_session::MoveError::InProgress));
            }
            if save_path.as_os_str().is_empty() {
                return Err(cmd_err(
                    CommandErrorCode::InvalidInput,
                    "no download folder given",
                ));
            }
            if self.entries[i].handle.is_none() && self.entries[i].meta.is_some() {
                self.ensure_started(i).await?;
                if self.entries[i].paused
                    && let Some(h) = &self.entries[i].handle
                {
                    h.pause().await.map_err(stopped_err)?;
                }
            }
            let layout = self.outputs.layout(id);
            let before_metadata = layout.is_none();
            if let Some(layout) = layout {
                let target = storage_path(&save_path, save_scope.as_ref()).to_path_buf();
                let paths = blocking(move || OutputPaths::resolve(&layout, &target))
                    .await
                    .map_err(|e| io_err(&e))?;
                self.outputs.begin_move(id, paths).map_err(|mut error| {
                    if error.code == CommandErrorCode::Duplicate {
                        error.code = CommandErrorCode::InvalidState;
                    }
                    error
                })?;
            }
            Ok((i, before_metadata))
        }
        .await;
        let (i, before_metadata) = match started {
            Ok(started) => started,
            Err(e) => {
                self.publish_command_effects();
                let _ = reply.send(Err(e));
                return;
            }
        };
        let Some(h) = self.entries[i].handle.clone() else {
            // A magnet entry that is not running has nothing on disk: only the path changes.
            self.outputs.finish_move(id, true, false);
            let entry = &mut self.entries[i];
            if entry.save_path != save_path {
                entry.save_path = save_path;
                entry.cached_row = None;
            }
            entry.save_scope = save_scope;
            self.persist().await;
            self.publish_command_effects();
            let _ = reply.send(Ok(CommandOutcome::Accepted));
            return;
        };
        self.entries[i].moving = true;
        self.entries[i].cached_row = None;
        let done = self.moves_tx.clone();
        tokio::spawn(async move {
            let result = h
                .move_storage_within(
                    storage_path(&save_path, save_scope.as_ref()),
                    allowed_root(save_scope.as_ref()).map(Path::to_path_buf),
                    before_metadata,
                )
                .await;
            let _ = done.send(MoveDone {
                id,
                save_path,
                save_scope,
                result,
                reply,
            });
        });
        self.publish_command_effects();
    }

    /// A move settled. The torrent list is saved with the path the files now have; a failure
    /// to save it is reported (the move's reply is an error: the files did move) and retried
    /// by the tick until it works, so the list never silently keeps the old path.
    ///
    /// A `Remove` that waited for the move deletes the payload under the confirmed root: the
    /// new one after a success (also when only the session's own resume record is not saved,
    /// `NotRecorded`), the old one after a refusal or a rollback. After `Inconsistent` (files
    /// may be in both) and `Stopped` (nobody knows how far it got) it deletes under both.
    async fn on_move_done(&mut self, d: MoveDone) {
        use nt_session::MoveError as M;
        let id = d.id;
        if let Some(i) = self.find(id) {
            self.entries[i].moving = false;
            self.entries[i].cached_row = None;
        }
        let moved = matches!(d.result, Ok(()) | Err(M::NotRecorded));
        self.outputs.finish_move(
            id,
            moved,
            matches!(d.result, Err(M::Inconsistent { .. } | M::Stopped)),
        );
        let mut also = Vec::new();
        let mut result = match &d.result {
            Ok(()) => Ok(CommandOutcome::Accepted),
            Err(M::NotRecorded) => {
                tracing::warn!(
                    "{}; it is retried, and the torrent list has the new path",
                    M::NotRecorded
                );
                push_alert(
                    &mut self.alerts,
                    Alert::TorrentError {
                        id,
                        code: CommandErrorCode::Io,
                    },
                );
                Ok(CommandOutcome::Accepted)
            }
            Err(e) => {
                if matches!(e, M::Inconsistent { .. } | M::Stopped) {
                    also.push((d.save_path.clone(), d.save_scope.clone()));
                }
                if matches!(e, M::Inconsistent { .. })
                    && let Some(i) = self.find(id)
                {
                    self.entries[i].error = Some(e.to_string());
                }
                let err = move_err(e);
                push_alert(&mut self.alerts, Alert::TorrentError { id, code: err.code });
                Err(err)
            }
        };
        if moved && let Some(i) = self.find(id) {
            self.entries[i].save_path = d.save_path;
            self.entries[i].save_scope = d.save_scope;
            if let Err(e) = self.try_persist().await {
                tracing::warn!("cannot save the torrent list: {e}");
                result = Err(cmd_err(
                    CommandErrorCode::Io,
                    format!(
                        "the files were moved, but the torrent list could not be saved ({e}); \
                         it is retried"
                    ),
                ));
            }
        }
        let removal = if let Some(i) = self.find(id)
            && let Some(p) = self.entries[i].pending_remove.take()
        {
            let removed = self.remove_entry(i, p.delete_files, also).await;
            Some((p.reply, removed))
        } else {
            None
        };
        self.publish_command_effects();
        if let Some((reply, result)) = removal {
            let _ = reply.send(result);
        }
        let _ = d.reply.send(result);
    }

    fn check_new(&self, key: &str, save_path: &Path, is_magnet: bool) -> Result<(), CommandError> {
        if save_path.as_os_str().is_empty() {
            return Err(cmd_err(
                CommandErrorCode::InvalidInput,
                "no download folder given",
            ));
        }
        if self.entries.iter().any(|e| e.key == key) {
            return Err(cmd_err(
                CommandErrorCode::Duplicate,
                "torrent already added",
            ));
        }
        if self.entries.len() >= MAX_TORRENTS {
            return Err(cmd_err(
                CommandErrorCode::InvalidState,
                "the torrent list is full",
            ));
        }
        // A removal still running owns the torrent's records and, with delete_files, its
        // payload: adding the same torrent now could have the new files deleted or the new
        // record overwritten. Wait until it is over.
        if self
            .removing
            .iter()
            .any(|r| r.key == key || (is_magnet && r.deleting_files && r.save_path == save_path))
        {
            return Err(cmd_err(
                CommandErrorCode::Busy,
                "the torrent is still being removed",
            ));
        }
        Ok(())
    }

    fn new_id(&mut self) -> Result<TorrentId, CommandError> {
        let id = TorrentId(self.next_id);
        self.next_id = self
            .next_id
            .checked_add(1)
            .ok_or_else(|| cmd_err(CommandErrorCode::InvalidState, "torrent IDs are exhausted"))?;
        Ok(id)
    }

    async fn add_torrent(
        &mut self,
        source: MetainfoSource,
        save_path: PathBuf,
        save_scope: Option<SavePathScope>,
        paused: bool,
        preallocation: Option<Preallocation>,
        labels: Vec<String>,
    ) -> CommandResult {
        let labels = normalize_labels(labels)?;
        let (bytes, meta) = load_torrent(source).await?;
        let meta = Arc::new(meta);
        let key = meta.info_hash.wire_id().to_hex();
        self.check_new(&key, &save_path, false)?;
        let output = blocking({
            let meta = Arc::clone(&meta);
            let root = storage_path(&save_path, save_scope.as_ref()).to_path_buf();
            move || OutputPaths::for_metainfo(&meta, &root)
        })
        .await
        .map_err(|e| {
            cmd_err(
                CommandErrorCode::Io,
                format!("cannot resolve the save directory: {e}"),
            )
        })?;
        let id = self.new_id()?;
        self.outputs.insert(id, Some(output))?;
        let file = self
            .state_dir
            .join(TORRENT_DIR)
            .join(format!("{key}.torrent"));
        {
            let file = file.clone();
            if let Err(e) = blocking(move || write_state_file(&file, &bytes)).await {
                self.outputs.release(id);
                return Err(io_err(&e));
            }
        }
        let mut e = Entry {
            id,
            key,
            source: StoredSource::File { path: file.clone() },
            magnet: None,
            meta: Some(meta),
            save_path,
            save_scope,
            paused,
            preallocation,
            handle: None,
            observer: None,
            cached_row: None,
            tracker_issues: Vec::new(),
            limits: Limits::default(),
            seeding_override: None,
            sequential: false,
            last: None,
            verified_bytes: 0,
            totals: StoredTotals::default(),
            labels,
            error: None,
            moving: false,
            pending_remove: None,
        };
        if !paused && let Err(err) = e.start(&self.session, Arc::clone(&self.outputs)).await {
            let _ = blocking(move || std::fs::remove_file(file)).await;
            self.outputs.release(id);
            return Err(add_err(&err));
        }
        self.entries.push(e);
        self.persist().await;
        Ok(CommandOutcome::Added { id })
    }

    async fn add_magnet(
        &mut self,
        uri: &str,
        save_path: PathBuf,
        save_scope: Option<SavePathScope>,
        paused: bool,
        preallocation: Option<Preallocation>,
        labels: Vec<String>,
    ) -> CommandResult {
        let labels = normalize_labels(labels)?;
        let magnet = Magnet::parse(uri.trim()).map_err(|e| {
            cmd_err(
                CommandErrorCode::InvalidInput,
                format!("not a valid magnet link: {e}"),
            )
        })?;
        let key = magnet.info_hash.wire_id().to_hex();
        self.check_new(&key, &save_path, true)?;
        let output = cached_magnet_output(
            Arc::clone(&self.session),
            magnet.clone(),
            storage_path(&save_path, save_scope.as_ref()).to_path_buf(),
        )
        .await
        .map_err(|e| io_err(&e))?;
        let id = self.new_id()?;
        self.outputs.insert(id, output)?;
        let mut e = Entry {
            id,
            key,
            source: StoredSource::Magnet {
                uri: uri.trim().to_owned(),
            },
            magnet: Some(magnet),
            meta: None,
            save_path,
            save_scope,
            paused,
            preallocation,
            handle: None,
            observer: None,
            cached_row: None,
            tracker_issues: Vec::new(),
            limits: Limits::default(),
            seeding_override: None,
            sequential: false,
            last: None,
            verified_bytes: 0,
            totals: StoredTotals::default(),
            labels,
            error: None,
            moving: false,
            pending_remove: None,
        };
        if !paused && let Err(err) = e.start(&self.session, Arc::clone(&self.outputs)).await {
            self.outputs.release(id);
            return Err(add_err(&err));
        }
        self.entries.push(e);
        self.persist().await;
        Ok(CommandOutcome::Added { id })
    }

    async fn save_torrent(&self, id: TorrentId, path: PathBuf) -> Result<(), CommandError> {
        let e = &self.entries[self.require(id)?];
        let Some(meta) = e.meta.clone() else {
            return Err(cmd_err(
                CommandErrorCode::InvalidState,
                "metadata has not been fetched yet",
            ));
        };
        let source = e.source.clone();
        let magnet_trackers = e
            .magnet
            .as_ref()
            .map(|m| m.trackers.clone())
            .unwrap_or_default();
        blocking(move || {
            let bytes = match source {
                StoredSource::File { path } => std::fs::read(path)?,
                StoredSource::Magnet { .. } => {
                    let tiers = if meta.trackers.is_empty() && !magnet_trackers.is_empty() {
                        vec![magnet_trackers]
                    } else {
                        meta.trackers.clone()
                    };
                    torrent_file_bytes(&meta, &tiers, &meta.url_list)
                }
            };
            write_atomic(&path, &bytes)
        })
        .await
        .map_err(|e| io_err(&e))
    }

    async fn persist(&mut self) {
        if let Err(e) = self.try_persist().await {
            tracing::warn!("cannot save the torrent list: {e}");
        }
    }

    /// Saves the torrent list. A failure leaves `list_dirty` set, and the tick saves again.
    async fn try_persist(&mut self) -> io::Result<()> {
        self.try_persist_without(None).await
    }

    async fn try_persist_without(&mut self, omitted: Option<TorrentId>) -> io::Result<()> {
        let state = StoredState {
            version: 1,
            next_id: self.next_id,
            seeding_goals: self.session_seeding_goals,
            torrents: self
                .entries
                .iter()
                .filter(|e| Some(e.id) != omitted)
                .map(Entry::stored)
                .collect(),
        };
        let dir = self.state_dir.clone();
        let result = blocking(move || save_state(&dir, &state)).await;
        if result.is_err() && !self.list_save_failed {
            push_alert(
                &mut self.alerts,
                Alert::SessionError {
                    code: CommandErrorCode::Io,
                },
            );
        }
        self.list_save_failed = result.is_err();
        self.list_dirty = self.list_save_failed;
        result
    }

    /// Records new observations and latches any list write they require.
    fn sample_entries(&mut self) {
        for e in &mut self.entries {
            let Some(observer) = &mut e.observer else {
                continue;
            };
            let stats = observer.poll_stats();
            let meta = if e.meta.is_none() {
                observer.poll_metainfo()
            } else {
                None
            };
            if let Some(stats) = stats {
                self.sampling.stats_cloned += 1;
                self.list_dirty |= e.apply_stats(stats, &mut self.alerts);
            }
            if let Some(meta) = meta {
                e.meta = Some(meta);
                e.cached_row = None;
            }
        }
    }

    fn publish_command_effects(&mut self) {
        // Session controls can publish stats before acknowledging their effect (for
        // example, recheck entering Checking). Include these in the command's publication.
        self.sample_entries();
        self.publish();
    }

    fn publish(&mut self) {
        let (previous, previous_status) = self.shared.snapshot_with_status();
        let mut rows_changed = self.entries.len() != previous.torrents.len();
        let mut session = SessionSnapshot::default();
        for e in &mut self.entries {
            if let Some(issues) = e
                .observer
                .as_mut()
                .and_then(TorrentObserver::poll_tracker_issues)
            {
                e.update_tracker_issues(issues);
            }
            // An order change can shift rows whose torrent actors never published.
            let queue_fields = e.row_queue_fields(&self.session);
            let rebuild = e.cached_row.as_ref().is_none_or(|cached| {
                (cached.row.queue_position, cached.row.auto_managed) != queue_fields
            });
            if rebuild {
                e.cached_row = Some(e.build_row(queue_fields));
                self.sampling.rows_rebuilt += 1;
            }
            // Always set just above; no panic path in the engine actor.
            let Some(cached) = e.cached_row.as_ref() else {
                debug_assert!(false, "row cached before publication");
                continue;
            };
            let row = &cached.row;
            session.torrent_count += 1;
            if e.paused {
                session.paused_torrents += 1;
            } else {
                session.active_torrents += 1;
                session.download_rate += row.download_rate;
                session.upload_rate += row.upload_rate;
                session.peer_count += row.peers;
            }
            session.downloaded += row.downloaded;
            session.uploaded += row.uploaded;
            if rebuild {
                let old = previous.torrents.get(&e.id);
                rows_changed |= old.is_none_or(|old| old.row != *row);
                if old.is_none_or(|old| old.row.state != row.state) {
                    push_alert(
                        &mut self.alerts,
                        Alert::TorrentStateChanged {
                            id: e.id,
                            state: row.state,
                        },
                    );
                }
            }
        }
        let mut status = EngineStatus {
            listen_port: self.session.local_addr().map(|a| a.port()),
            ..EngineStatus::default()
        };
        if let Some(rx) = self.session.portmap_state() {
            let st = *rx.borrow();
            status.portmap_searching = st.searching;
            if let Some(t) = st.tcp {
                status.mapped_port = Some(t.external.port());
                status.mapped_via = Some(t.via.to_string());
            }
        }
        if let Some(u) = self.session.utp_stats() {
            status.utp_connections = u.connections as u64;
        }
        if let Some(d) = self.session.dht_stats() {
            session.dht_nodes_good = d.nodes_good as u64;
            session.dht_nodes_questionable = d.nodes_questionable as u64;
            status.dht_nodes = d.nodes_good as u64;
        }
        session.alerts_dropped = self.alerts.dropped();
        session.memory = self.memory_stats();
        // Version zero is the startup placeholder. Every later publication must change
        // visible data. Keep the previous Arc and avoid building an owned map on a no-op.
        if previous.version == 0
            || rows_changed
            || previous.session != session
            || previous_status != status
        {
            let snapshot = Arc::new(Snapshot {
                version: previous.version + 1,
                session,
                torrents: self
                    .entries
                    .iter()
                    .filter_map(|e| Some((e.id, e.cached_row.clone()?)))
                    .collect(),
            });
            self.sampling.snapshots_materialized += 1;
            *self
                .shared
                .publication
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = (snapshot, status);
        }
        tracing::trace!(
            stats_cloned = self.sampling.stats_cloned,
            rows_rebuilt = self.sampling.rows_rebuilt,
            snapshots_materialized = self.sampling.snapshots_materialized,
            "engine sampling totals"
        );
    }

    fn memory_stats(&self) -> SessionMemoryStats {
        map_memory_stats(
            self.session.memory_stats(),
            self.alerts.len() as u64,
            self.alerts.queued_bytes() as u64,
        )
    }

    async fn stop(&mut self) {
        let mut tasks = Vec::new();
        for (i, e) in self.entries.iter_mut().enumerate() {
            if let Some(h) = e.handle.take() {
                let h2 = h.clone();
                let task = tokio::spawn(async move {
                    let _ = tokio::time::timeout(Duration::from_secs(20), h2.shutdown()).await;
                });
                tasks.push((i, h, task));
            }
        }
        for (i, h, task) in tasks {
            let _ = task.await;
            self.entries[i].finish(&h);
        }
        self.finish_removals(Duration::from_secs(30)).await;
        self.persist().await;
        self.session.shutdown().await;
    }
}

/// The slow part of a removal, in the order that matters: the links the torrent created go
/// first, while it still knows which they are; then the torrent stops (closing its files and
/// finishing its last writes to the state directory); then its state files go; then the
/// payload, on a blocking thread.
async fn run_removal(
    session: &Session,
    mut e: Entry,
    delete_files: bool,
    also: Vec<(PathBuf, Option<SavePathScope>)>,
) -> io::Result<()> {
    let mut links_error = None;
    // A link removal ran and failed (also: the torrent died before it ran): the ownership
    // record stays so the links stay owned.
    let mut keep_links = false;
    if delete_files
        && let Some(h) = &e.handle
        && let Err(err) = h.remove_symlinks().await
    {
        keep_links = true;
        if err.kind() != io::ErrorKind::BrokenPipe {
            links_error = Some(err);
        }
    } else if delete_files
        && e.handle.is_none()
        && let (Some(meta), Some(state)) = (&e.meta, session.state_dir())
        && let Err(err) = nt_session::remove_recorded_symlinks_shared_within(
            state,
            Arc::clone(meta),
            e.storage_path(),
            allowed_root(e.save_scope.as_ref()).map(Path::to_path_buf),
        )
        .await
    {
        // Queued or not started: no handle knows the links, the record does.
        keep_links = true;
        links_error = Some(err);
    }
    e.stop().await;
    // A removed torrent's queue position and goals are not kept.
    if let Ok(ih) = e.key.parse() {
        session.forget_torrent(ih);
    }
    // The torrent is stopped: its last write to the state directory is done, so its files
    // there (resume record, metadata, layers, ownership record, parts) can go now, whether
    // or not the payload does. The payload and the symlinks in the save directory stay,
    // unless `delete_files` removes them below.
    let info_hash = e
        .meta
        .as_ref()
        .map(|m| m.info_hash)
        .or_else(|| e.magnet.as_ref().map(|m| m.info_hash));
    if let Some(ih) = info_hash
        && let Err(err) = session.remove_torrent_state(ih, keep_links).await
    {
        // The torrent is removed all the same; leftovers in the state dir are only litter.
        tracing::warn!("cannot delete the state files of a removed torrent: {err}");
    }
    blocking(move || {
        if let StoredSource::File { path } = &e.source {
            let _ = std::fs::remove_file(path);
        }
        if delete_files && let Some(meta) = &e.meta {
            let mut first =
                delete_content(e.storage_path(), allowed_root(e.save_scope.as_ref()), meta).err();
            for (path, scope) in &also {
                if let Err(err) = delete_content(
                    storage_path(path, scope.as_ref()),
                    allowed_root(scope.as_ref()),
                    meta,
                ) {
                    first.get_or_insert(err);
                }
            }
            if let Some(err) = first.or(links_error) {
                return Err(err);
            }
        } else if let Some(err) = links_error {
            return Err(err);
        }
        Ok(())
    })
    .await
}

/// The detail of a torrent that has no running handle: only what the metainfo says.
fn offline_detail(
    meta: Option<&Metainfo>,
    include: nt_api::command::DetailParts,
    max_files: usize,
) -> (nt_session::TorrentDetailData, usize) {
    use nt_session::{FileDetail, TrackerDetail, TrackerState};
    let mut data = nt_session::TorrentDetailData::default();
    let Some(m) = meta else {
        return (data, 0);
    };
    let mut files_total = 0;
    if include.files {
        let single = m.is_single_file();
        let mut files = m.files.iter().enumerate().filter(|(_, f)| !f.pad);
        data.files = files
            .by_ref()
            .take(max_files)
            .filter_map(|(index, f)| {
                Some(FileDetail {
                    index: u32::try_from(index).ok()?,
                    path: if single {
                        m.name.clone()
                    } else {
                        format!("{}/{}", m.name, f.path.join("/"))
                    },
                    size: f.length,
                    downloaded: 0,
                    priority: nt_session::FilePriority::Normal,
                })
            })
            .collect();
        files_total = data.files.len() + files.count();
    }
    if include.trackers {
        data.trackers = m
            .trackers
            .iter()
            .enumerate()
            .flat_map(|(tier, urls)| urls.iter().map(move |u| (tier, u)))
            .map(|(tier, url)| TrackerDetail {
                url: url.clone(),
                tier: u32::try_from(tier).unwrap_or(u32::MAX),
                state: TrackerState::NotContacted,
                last_error: None,
                seeders: None,
                leechers: None,
                downloaded: None,
                next_announce_in: None,
                last_announce_ago: None,
            })
            .collect();
    }
    (data, files_total)
}

/// Converts the session's detail data to the API's types.
fn detail_snapshot(
    id: TorrentId,
    data: &nt_session::TorrentDetailData,
    limits: Limits,
    seeding_goals: SeedingGoalsView,
    symlinks: SymlinkCounts,
) -> nt_api::snapshot::TorrentDetail {
    use nt_api::command::FilePriority as Api;
    use nt_api::snapshot::{
        FileSnapshot, PeerFlags, PeerSnapshot, PeerSource as ApiSource,
        PeerTransport as ApiTransport, Progress, TrackerSnapshot, TrackerStatus,
    };
    use nt_session::{PeerSource, PeerTransport, TrackerState};
    let secs_up = |d: Duration| d.as_secs() + u64::from(d.subsec_nanos() > 0);
    nt_api::snapshot::TorrentDetail {
        id,
        limits,
        seeding_goals,
        symlinks,
        peers: data
            .peers
            .iter()
            .map(|p| PeerSnapshot {
                addr: p.addr,
                client: p.client.clone(),
                flags: PeerFlags {
                    incoming: !p.outgoing,
                    peer_choking: p.peer_choking,
                    peer_interested: p.peer_interested,
                    am_choking: p.am_choking,
                    am_interested: p.am_interested,
                    snubbed: p.snubbed,
                    seed: p.seed,
                    optimistic: p.optimistic,
                    endgame: p.endgame,
                    upload_only: p.upload_only,
                    holepunched: p.holepunched,
                },
                up_rate: p.up_rate,
                down_rate: p.down_rate,
                progress: p.progress_ppm.and_then(|v| Progress::try_from(v).ok()),
                transport: match p.transport {
                    PeerTransport::Tcp => ApiTransport::Tcp,
                    PeerTransport::Utp => ApiTransport::Utp,
                },
                encrypted: p.encrypted,
                source: match p.source {
                    PeerSource::Tracker => ApiSource::Tracker,
                    PeerSource::Dht => ApiSource::Dht,
                    PeerSource::Pex => ApiSource::Pex,
                    PeerSource::Lsd => ApiSource::Lsd,
                    PeerSource::Incoming => ApiSource::Incoming,
                    PeerSource::Manual => ApiSource::Manual,
                    PeerSource::Holepunch => ApiSource::Holepunch,
                },
            })
            .collect(),
        trackers: data
            .trackers
            .iter()
            .map(|t| TrackerSnapshot {
                url: t.url.clone(),
                tier: t.tier,
                status: match t.state {
                    TrackerState::NotContacted => TrackerStatus::NotContacted,
                    TrackerState::Updating => TrackerStatus::Updating,
                    TrackerState::Working => TrackerStatus::Working,
                    TrackerState::Error => TrackerStatus::Error,
                    TrackerState::Disabled => TrackerStatus::Disabled,
                },
                last_error: t.last_error.clone(),
                seeders: t.seeders,
                leechers: t.leechers,
                downloaded: t.downloaded,
                next_announce_secs: t.next_announce_in.map(secs_up),
                last_announce_secs: t.last_announce_ago.map(|d| d.as_secs()),
            })
            .collect(),
        files: data
            .files
            .iter()
            .map(|f| {
                let ppm = if f.size == 0 {
                    1_000_000
                } else {
                    (u128::from(f.downloaded.min(f.size)) * 1_000_000 / u128::from(f.size)) as u32
                };
                FileSnapshot {
                    index: nt_api::FileIndex(u64::from(f.index)),
                    path: f.path.clone(),
                    size: f.size,
                    downloaded: f.downloaded.min(f.size),
                    progress: Progress::try_from(ppm).unwrap_or(Progress::ZERO),
                    priority: match f.priority {
                        nt_session::FilePriority::Skip => Api::Skip,
                        nt_session::FilePriority::Low => Api::Low,
                        nt_session::FilePriority::Normal => Api::Normal,
                        nt_session::FilePriority::High => Api::High,
                    },
                }
            })
            .collect(),
    }
}
/// Maps the session's gauges to the API type (nt-session does not depend on nt-api).
fn map_memory_stats(
    memory: nt_session::SessionMemoryStats,
    alert_queue_len: u64,
    alert_queue_bytes: u64,
) -> SessionMemoryStats {
    SessionMemoryStats {
        store_reserved_bytes: memory.store_reserved_bytes,
        store_limit_bytes: memory.store_limit_bytes,
        piece_buffer_bytes: memory.piece_buffer_bytes,
        spill_buffer_bytes: memory.spill_buffer_bytes,
        hash_job_bytes: memory.hash_job_bytes,
        peer_read_capacity_bytes: memory.peer_read_capacity_bytes,
        peer_write_pending_bytes: memory.peer_write_pending_bytes,
        dht_table_bytes: memory.dht_table_bytes,
        pex_queue_bytes: memory.pex_queue_bytes,
        upload_read_cache_bytes: memory.upload_read_cache_bytes,
        udp_receive_slab_bytes: memory.udp_receive_slab_bytes,
        alert_queue_len,
        alert_queue_bytes,
    }
}

#[cfg(test)]
mod memory_map_tests {
    use super::*;

    #[test]
    fn every_memory_field_is_mapped_from_its_own_source() {
        let session = nt_session::SessionMemoryStats {
            store_reserved_bytes: 1,
            store_limit_bytes: 2,
            piece_buffer_bytes: 3,
            spill_buffer_bytes: 4,
            hash_job_bytes: 5,
            peer_read_capacity_bytes: 6,
            peer_write_pending_bytes: 7,
            dht_table_bytes: 8,
            pex_queue_bytes: 9,
            upload_read_cache_bytes: 10,
            udp_receive_slab_bytes: 11,
        };
        // Exhaustive destructuring: a new API field fails to compile here until mapped.
        let SessionMemoryStats {
            store_reserved_bytes,
            store_limit_bytes,
            piece_buffer_bytes,
            spill_buffer_bytes,
            hash_job_bytes,
            peer_read_capacity_bytes,
            peer_write_pending_bytes,
            dht_table_bytes,
            pex_queue_bytes,
            upload_read_cache_bytes,
            udp_receive_slab_bytes,
            alert_queue_len,
            alert_queue_bytes,
        } = map_memory_stats(session, 12, 13);
        assert_eq!(
            [
                store_reserved_bytes,
                store_limit_bytes,
                piece_buffer_bytes,
                spill_buffer_bytes,
                hash_job_bytes,
                peer_read_capacity_bytes,
                peer_write_pending_bytes,
                dht_table_bytes,
                pex_queue_bytes,
                upload_read_cache_bytes,
                udp_receive_slab_bytes,
                alert_queue_len,
                alert_queue_bytes,
            ],
            [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13]
        );
    }
}
