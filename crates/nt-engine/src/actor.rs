//! The actor that owns the session and the torrent entries.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::hash::{BuildHasher, RandomState};
use std::io::{self, Read as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, PoisonError};
use std::time::Duration;

use nt_api::alert::{Alert, AlertQueue};
use nt_api::command::{
    Command, CommandError, CommandErrorCode, CommandOutcome, CommandResult, FilePriority,
    LimitScope, Limits, MetainfoSource, Preallocation, QueueMove, SeedingGoals,
};
use nt_api::labels::normalize_labels;
use nt_api::snapshot::{
    ContentWarning, SeedingGoalsSource, SeedingGoalsView, SessionMemoryStats, SessionSnapshot,
    Snapshot, SymlinkCounts, TorrentSnapshot, TrackerIssue,
};
use nt_api::{FileIndex, FileStatus, TorrentId, TrackerRevision};
use nt_metainfo::{Magnet, Metainfo, replace_torrent_trackers, torrent_file_bytes};
use nt_session::{
    AddTorrentError, AddTorrentOptions, Session, TorrentHandle, TorrentObserver, TorrentStats,
};
use nt_storage::bound::FileIdentity;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::{Id as TaskId, JoinError, JoinSet};

use crate::detail::{
    EngineStatus, FileDetail, NetworkBindingStatus, StatsDetail, TorrentDetail, format_name,
};
use crate::rate_history::RateHistoryBuffer;
use crate::row::{Sample, torrent_row};
#[cfg(test)]
use crate::store::save_state;
use crate::store::{
    DeleteRoot, InterruptedMove, MAX_TORRENTS, MagnetSelection, SeedingOverride, StoredCompletion,
    StoredDelete, StoredSelection, StoredSource, StoredState, StoredTorrent, StoredTotals,
    TORRENT_DIR, load_state, publish_state, sync_kept_metainfo, sync_state_dir, write_atomic,
    write_state_file,
};
use crate::{
    EngineConfig, Msg, NetworkInterface, Query, QueuedMsg, SavePathScope, SaveScopes, Shared,
    TorrentSettings, TorrentSettingsSnapshot,
};

mod auto_confirmation;
mod outputs;
use outputs::{OutputPaths, OutputRoot, Outputs, RestoredOutput};
mod completion;
mod content;
use content::TorrentContent;
mod move_recovery;
use completion::{CompletionMove, IncompletePath};
mod queries;
mod readers;
mod removal;
use queries::{Replies, Response};
use readers::EntryReaders;

#[cfg(test)]
mod tests;

/// Largest `.torrent` file we read.
const MAX_TORRENT_FILE: u64 = 32 * 1024 * 1024;
// Move workers can block on a list save. Bound their fan-out so they cannot
// occupy the blocking pool that also runs the save and startup binding jobs.
const MAX_ACTIVE_RELOCATIONS: usize = 8;

fn push_alert(queue: &mut AlertQueue, alert: Alert) {
    // A rejected push records the overflow. Replace the oldest entry unless capacity is zero.
    if !queue.push(alert) && queue.pop().is_some() {
        queue.push(alert);
    }
}

pub(super) fn cmd_err(code: CommandErrorCode, message: impl Into<String>) -> CommandError {
    CommandError {
        code,
        message: message.into(),
        existing_id: None,
    }
}

fn io_err(e: &io::Error) -> CommandError {
    cmd_err(CommandErrorCode::Io, e.to_string())
}

fn priority_err(e: nt_session::FilePriorityError) -> CommandError {
    use nt_session::FilePriorityError as E;
    let code = match e {
        E::BadIndex | E::BadLength { .. } => CommandErrorCode::InvalidInput,
        E::NoMetadata | E::Stopped | E::NotAwaitingSelection => CommandErrorCode::InvalidState,
        E::Storage(_) => CommandErrorCode::Io,
        E::Busy => CommandErrorCode::Busy,
    };
    cmd_err(code, e.to_string())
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

fn seeding_goals_source(inherit_ratio: bool, inherit_time: bool) -> SeedingGoalsSource {
    match (inherit_ratio, inherit_time) {
        (true, true) => SeedingGoalsSource::Inherited,
        (true, false) => SeedingGoalsSource::RatioInherited,
        (false, true) => SeedingGoalsSource::TimeInherited,
        (false, false) => SeedingGoalsSource::Custom,
    }
}

impl SeedingOverride {
    fn thresholds(self) -> (Option<f64>, Option<Duration>) {
        match self {
            Self::Inherited => (None, None),
            Self::Custom(goals) => (
                (!goals.inherit_ratio).then(|| {
                    goals
                        .ratio_milli
                        .map_or(f64::INFINITY, |m| f64::from(m) / 1000.0)
                }),
                (!goals.inherit_time).then(|| {
                    goals
                        .seed_time_secs
                        .map_or(Duration::MAX, Duration::from_secs)
                }),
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
        M::Target(_)
        | M::Failed(_)
        | M::Inconsistent { .. }
        | M::NotRecorded
        | M::ResumeInvalidation(_)
        | M::Verification(_) => CommandErrorCode::Io,
    };
    cmd_err(code, e.to_string())
}

fn add_err(e: &AddTorrentError) -> CommandError {
    let code = match e {
        // A session registration conflict alone cannot identify a library entry.
        AddTorrentError::Duplicate => CommandErrorCode::InvalidState,
        AddTorrentError::Unsupported(_) => CommandErrorCode::Unsupported,
        AddTorrentError::Layout(_) | AddTorrentError::InvalidFileIndex { .. } => {
            CommandErrorCode::InvalidInput
        }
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

fn read_capped(path: &Path, limit: u64) -> io::Result<Vec<u8>> {
    let mut file = std::fs::File::open(path)?;
    let mut buf = Vec::new();
    file.by_ref().take(limit).read_to_end(&mut buf)?;
    if buf.len() as u64 == limit && io::copy(&mut file.take(1), &mut io::sink())? != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "torrent file is too large",
        ));
    }
    Ok(buf)
}

fn keep_metainfo(
    dir: &Path,
    key: &str,
    id: TorrentId,
    bytes: &[u8],
) -> io::Result<(PathBuf, bool)> {
    let path = dir.join(format!("{key}.torrent"));
    match crate::store::create_kept_metainfo(&path, bytes) {
        Ok(()) => return Ok((path, true)),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error),
    }

    let existing = std::fs::symlink_metadata(&path)?;
    if existing.is_file()
        && existing.len() == bytes.len() as u64
        && read_capped(&path, bytes.len() as u64)? == bytes
    {
        crate::store::sync_existing_metainfo(&path)?;
        return Ok((path, false));
    }
    // Older attempts or the caller may own the matching name. Stash different
    // metainfo in a fresh file, leaving the previous contents untouched.
    for suffix in 0..=u64::MAX {
        let path = dir.join(format!("{key}-{}-{suffix}.torrent", id.0));
        match crate::store::create_kept_metainfo(&path, bytes) {
            Ok(()) => return Ok((path, true)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::other("no available file name for kept metainfo"))
}

async fn load_torrent(
    source: MetainfoSource,
    root_name: Option<String>,
    path_mappings: Vec<(String, String)>,
    mut content: TorrentContent,
) -> Result<(Vec<u8>, Metainfo, TorrentContent), CommandError> {
    #[cfg(test)]
    let caller = std::thread::current().id();
    tokio::task::spawn_blocking(move || {
        let bytes = match source {
            MetainfoSource::Bytes(bytes) => bytes,
            MetainfoSource::Path(path) => {
                read_capped(&path, MAX_TORRENT_FILE).map_err(|e| io_err(&e))?
            }
        };
        #[cfg(test)]
        assert_ne!(std::thread::current().id(), caller, "parsing on the caller");
        let mut meta = Metainfo::from_bytes(&bytes).map_err(|e| {
            cmd_err(
                CommandErrorCode::InvalidInput,
                format!("not a valid torrent: {e}"),
            )
        })?;
        apply_root_name(&mut meta, root_name)?;
        apply_path_mappings(&mut meta, path_mappings)?;
        content.check(&meta);
        Ok((bytes, meta, content))
    })
    .await
    .map_err(|e| io_err(&io::Error::other(e)))?
}

fn file_index(file: FileIndex) -> usize {
    usize::try_from(file.0).unwrap_or(usize::MAX)
}

fn session_priority(priority: FilePriority) -> nt_session::FilePriority {
    match priority {
        FilePriority::Skip => nt_session::FilePriority::Skip,
        FilePriority::Low => nt_session::FilePriority::Low,
        FilePriority::Normal => nt_session::FilePriority::Normal,
        FilePriority::High => nt_session::FilePriority::High,
    }
}

fn api_file_priority(priority: nt_session::FilePriority) -> FilePriority {
    match priority {
        nt_session::FilePriority::Skip => FilePriority::Skip,
        nt_session::FilePriority::Low => FilePriority::Low,
        nt_session::FilePriority::Normal => FilePriority::Normal,
        nt_session::FilePriority::High => FilePriority::High,
    }
}

fn session_priorities(
    list: &[(FileIndex, FilePriority)],
) -> Vec<(usize, nt_session::FilePriority)> {
    list.iter()
        .map(|&(file, priority)| (file_index(file), session_priority(priority)))
        .collect()
}

fn validate_file_priorities(
    files: usize,
    priorities: &[(FileIndex, FilePriority)],
) -> Result<(), CommandError> {
    if let Some(&(index, _)) = priorities
        .iter()
        .find(|&&(file, _)| file_index(file) >= files)
    {
        return Err(cmd_err(
            CommandErrorCode::InvalidInput,
            format!("file index {} is out of range ({files} files)", index.0),
        ));
    }
    Ok(())
}

fn metainfo_limit() -> u64 {
    nt_metainfo::MetainfoLimits::default().bencode.max_input_len as u64
}

async fn load_kept_torrent(
    path: PathBuf,
    root_name: Option<String>,
    path_mappings: Vec<(String, String)>,
) -> Result<(Metainfo, TorrentContent), CommandError> {
    let bytes = blocking(move || read_capped(&path, metainfo_limit()))
        .await
        .map_err(|error| io_err(&error))?;
    let (_, meta, content) = load_torrent(
        MetainfoSource::Bytes(bytes),
        root_name,
        path_mappings,
        TorrentContent::Restored,
    )
    .await?;
    Ok((meta, content))
}

fn apply_root_name(meta: &mut Metainfo, root_name: Option<String>) -> Result<(), CommandError> {
    if let Some(name) = root_name {
        meta.set_storage_root_name(name)
            .map_err(|message| cmd_err(CommandErrorCode::InvalidInput, message))?;
    }
    Ok(())
}

fn apply_path_mappings(
    meta: &mut Metainfo,
    mappings: Vec<(String, String)>,
) -> Result<(), CommandError> {
    meta.set_storage_path_mappings(mappings)
        .map_err(|error| cmd_err(CommandErrorCode::InvalidInput, error.to_string()))
}

fn storage_path<'a>(path: &'a Path, scope: Option<&'a SavePathScope>) -> &'a Path {
    scope.map_or(path, |scope| scope.resolved_path.as_path())
}

async fn capture_output_root(path: &Path, scope: Option<&SavePathScope>) -> io::Result<DeleteRoot> {
    let path = storage_path(path, scope).to_path_buf();
    let allowed_root = scope.map(|scope| scope.allowed_root.clone());
    blocking(move || {
        let path = match &allowed_root {
            Some(_) => path,
            None => removal::absolute_save_path(&path)?,
        };
        Ok(DeleteRoot {
            allowed_root: allowed_root.unwrap_or_else(|| path.clone()),
            path,
            directories: Vec::new(),
        })
    })
    .await
}

async fn capture_save_location(
    root: &DeleteRoot,
    confined: bool,
) -> io::Result<(nt_session::SaveVolume, bool)> {
    let path = root.path.clone();
    let allowed = confined.then(|| root.allowed_root.clone());
    blocking(move || nt_session::capture_save_location(&path, allowed.as_deref())).await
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

struct AddSettings {
    save_path: PathBuf,
    save_scope: Option<SavePathScope>,
    incomplete: Option<IncompletePath>,
    paused: bool,
    preallocation: Option<Preallocation>,
    file_priorities: Vec<(FileIndex, FilePriority)>,
    labels: Vec<String>,
}

struct OfflineFiles {
    meta: Arc<Metainfo>,
    selection: nt_session::StoppedSelection,
}

fn sort_file_priorities(
    mut files: Vec<(FileIndex, FilePriority)>,
) -> Vec<(FileIndex, FilePriority)> {
    // Keep the relative order of repeated overrides so the last one still wins.
    files.sort_by_key(|&(index, _)| index);
    files
}

const UNSETTLED_MOVE: &str = "the previous storage move has unsettled files";

struct Entry {
    id: TorrentId,
    /// Wire info hash in hex; identifies the torrent for duplicate checks.
    key: String,
    source: StoredSource,
    magnet: Option<Magnet>,
    meta: Option<Arc<Metainfo>>,
    /// Pad-free size cached when metadata is loaded or adopted.
    content_size: Option<u64>,
    content: TorrentContent,
    save_path: PathBuf,
    save_scope: Option<SavePathScope>,
    output_root: Option<DeleteRoot>,
    interrupted_move_root: Option<DeleteRoot>,
    interrupted_move: Option<InterruptedMove>,
    completion: Option<CompletionMove>,
    save_volume: Option<nt_session::SaveVolume>,
    create_save_root: bool,
    paused: bool,
    preallocation: Option<Preallocation>,
    /// Add-time overrides, sorted by index for offline reads.
    file_priorities: Vec<(FileIndex, FilePriority)>,
    magnet_selection: MagnetSelection,
    auto_confirm: bool,
    auto_confirmation_queued: bool,
    offline_files: Option<OfflineFiles>,
    handle: Option<TorrentHandle>,
    observer: Option<TorrentObserver>,
    cached_row: Option<TorrentSnapshot>,
    tracker_issues: Vec<TrackerIssue>,
    tracker_override: Option<Vec<Vec<String>>>,
    tracker_revision: TrackerRevision,
    /// Per-torrent rate limits, applied again whenever the torrent starts.
    limits: Limits,
    seeding_override: Option<SeedingOverride>,
    sequential: bool,
    sequential_override: Option<bool>,
    last: Option<TorrentStats>,
    rate_history: RateHistoryBuffer,
    verified_bytes: u64,
    selection: Option<StoredSelection>,
    seeding_goal_reached: bool,
    /// All-time totals and times from the last stats seen, for rows without live stats.
    totals: StoredTotals,
    /// User labels, validated and without duplicates.
    labels: Vec<String>,
    error: Option<String>,
    /// A detached storage move of this torrent is running (see `Actor::begin_move`).
    moving: bool,
    pending_remove: Option<PendingRemove>,
    readers: Option<EntryReaders>,
}

enum PendingRemove {
    AfterMove {
        delete_files: bool,
        reply: oneshot::Sender<CommandResult>,
    },
    Preparing {
        task: TaskId,
        reply: oneshot::Sender<CommandResult>,
    },
    Publishing {
        actor_held: bool,
    },
}

impl Entry {
    fn seed_only(&self) -> bool {
        matches!(self.source, StoredSource::Seed { .. })
    }

    fn verified_metainfo(&self) -> Option<Arc<Metainfo>> {
        self.meta
            .clone()
            .or_else(|| self.handle.as_ref()?.metainfo())
            .or_else(|| Some(Arc::clone(&self.offline_files.as_ref()?.meta)))
    }

    fn awaiting_file_selection(&self) -> bool {
        self.magnet_selection == MagnetSelection::Awaiting
    }

    fn require_confirmed_selection(&self) -> Result<(), CommandError> {
        if self.awaiting_file_selection() {
            return Err(cmd_err(
                CommandErrorCode::InvalidState,
                "choose files before starting the torrent",
            ));
        }
        Ok(())
    }

    fn require_settled_storage(&self) -> Result<(), CommandError> {
        if self.completion_started() && !self.moving
            || self.interrupted_move_root.is_some()
                && !(self.moving
                    && self
                        .handle
                        .as_ref()
                        .is_some_and(|handle| handle.stats().moving))
        {
            return Err(cmd_err(CommandErrorCode::InvalidState, UNSETTLED_MOVE));
        }
        Ok(())
    }

    fn storage_path(&self) -> &Path {
        self.output_root.as_ref().map_or_else(
            || storage_path(&self.save_path, self.save_scope.as_ref()),
            |root| root.path.as_path(),
        )
    }

    fn name(&self) -> String {
        if let Some(m) = &self.meta {
            // Remote importers and desktop Reveal resolve this name under save_path.
            if m.is_single_file() {
                m.storage_relative_path(0).join("/")
            } else {
                m.storage_root_name().to_owned()
            }
        } else if let Some(n) = self.magnet.as_ref().and_then(|m| m.display_name.clone()) {
            n
        } else {
            self.key.clone()
        }
    }

    fn sample(&self) -> Sample<'_> {
        let selection = self.selection.as_ref();
        let mut s = if let Some(stats) = &self.last {
            Sample::from_stats(stats)
        } else {
            let (pieces, bytes) = self.meta.as_ref().map_or_else(
                || selection.map_or((0, 0), |s| (s.pieces_total, s.total_bytes)),
                |meta| (meta.num_pieces(), meta.total_length),
            );
            Sample::idle(pieces, bytes, self.verified_bytes, selection, self.totals)
        };
        s.moving |= self.moving;
        s.sequential = self.sequential;
        s.seeding_goal_reached = self.seeding_goal_reached;
        s
    }

    fn attach(&mut self, handle: TorrentHandle) {
        self.observer = Some(handle.observe());
        self.handle = Some(handle);
        self.offline_files = None;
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
            self.paused || self.completion_started(),
            self.error.as_deref(),
            &self.sample(),
        );
        row.awaiting_file_selection = self.awaiting_file_selection();
        row.seed_only = self.seed_only();
        row.content_size = self.content_size;
        row.content_risk = self.content.risk();
        row.info_hash.clone_from(&self.key);
        row.labels.clone_from(&self.labels);
        row.queue_position = position;
        row.auto_managed = auto_managed;
        row.tracker_issues.clone_from(&self.tracker_issues);
        if let Some(completion) = &self.completion {
            row.complete_path = Some(completion.target.path.clone());
            row.move_error.clone_from(&completion.error);
        }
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
                push_alert(
                    alerts,
                    Alert::TorrentError {
                        id: self.id,
                        code: if stats.invalid_file_index.is_some() {
                            CommandErrorCode::InvalidInput
                        } else {
                            CommandErrorCode::Internal
                        },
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
        // The tick also uses this durable verdict for completion moves. It must
        // consider unchanged stats so a failed move can retry without a new alert.

        let newly_paused = stats.state == nt_session::TorrentState::Paused
            && !self.paused
            && !self.moving
            && !self.completion_started()
            && !stats.moving;
        // A moving sample may predate the most recent pause or resume command.
        let seeding_goal_reached =
            self.seeding_goal_reached || (stats.seeding_goal_reached && !stats.moving);
        let list_changed = newly_paused
            || seeding_goal_reached != self.seeding_goal_reached
            || (self.sequential_override.is_none() && stats.sequential != self.sequential);
        let mut sample = Sample::from_stats(&stats);
        sample.moving |= self.moving;
        sample.sequential = self.sequential_override.unwrap_or(stats.sequential);
        sample.seeding_goal_reached = seeding_goal_reached;
        if newly_paused || self.sample() != sample {
            self.cached_row = None;
        }
        self.paused |= newly_paused;
        self.seeding_goal_reached = seeding_goal_reached;
        self.remember_progress(&stats);
        self.last = Some(stats);
        list_changed
    }

    fn remember_progress(&mut self, stats: &TorrentStats) {
        self.sequential = self.sequential_override.unwrap_or(stats.sequential);
        if stats.pieces_total != 0 {
            self.verified_bytes = stats.verified_bytes;
            self.selection = Some(StoredSelection::from_stats(stats));
        }
        // Persisted with the next list write; a change alone does not trigger one.
        self.totals = StoredTotals::from_stats(stats);
    }

    fn stored(&self) -> StoredTorrent {
        StoredTorrent {
            id: self.id,
            source: self.source.clone(),
            save_path: self.save_path.clone(),
            save_scope: self.save_scope.clone(),
            output_root: self.output_root.clone(),
            interrupted_move_root: self.interrupted_move_root.clone(),
            interrupted_move: self.interrupted_move.clone(),
            completion: self
                .completion
                .as_ref()
                .map(|completion| completion.target.clone()),
            save_volume: self.save_volume.clone(),
            create_save_root: self.create_save_root,
            paused: self.paused,
            preallocation: self.preallocation,
            file_priorities: self.file_priorities.clone(),
            magnet_selection: self.magnet_selection,
            auto_confirm: self.auto_confirm,
            limits: self.limits,
            tracker_override: self.tracker_override.clone(),
            seeding_override: self.seeding_override,
            sequential: self.sequential,
            sequential_override: self.sequential_override,
            verified_bytes: self.verified_bytes,
            selection: self.selection.clone(),
            seeding_goal_reached: Some(self.seeding_goal_reached),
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
        start: Option<oneshot::Receiver<oneshot::Sender<()>>>,
    ) -> Result<TorrentHandle, AddTorrentError> {
        let magnet = self
            .magnet
            .as_ref()
            .ok_or(AddTorrentError::Unsupported("no source"))?;
        let id = self.id;
        let check = move |meta: &Arc<Metainfo>, root: &Path| outputs.adopt(id, meta, root);
        if let Some(start) = start {
            session.add_magnet_gated(
                magnet.clone(),
                self.storage_path(),
                self.add_options(),
                check,
                start,
            )
        } else {
            session.add_magnet_with_shared_output_check(
                magnet.clone(),
                self.storage_path(),
                self.add_options(),
                check,
            )
        }
    }

    fn add_options(&self) -> AddTorrentOptions {
        let preallocation = self.preallocation.map(|mode| match mode {
            Preallocation::Sparse => nt_session::Preallocation::Sparse,
            Preallocation::Full => nt_session::Preallocation::Full,
            Preallocation::None => nt_session::Preallocation::None,
        });
        AddTorrentOptions {
            seed_only: self.seed_only(),
            added_at: self.totals.added_at,
            defer_check_for_move: self.interrupted_move.is_some() || self.completion_started(),
            save_location: nt_session::SaveLocation::Library {
                volume: self.save_volume.clone(),
                create_missing: self.create_save_root,
            },
            preallocation,
            file_priorities: session_priorities(&self.file_priorities),
            select_files_before_download: self.awaiting_file_selection(),
            confirmed_magnet_start_paused: self
                .magnet_selection
                .is_confirmed()
                .then_some(self.paused),
            allowed_save_root: self
                .save_scope
                .as_ref()
                .map(|scope| scope.allowed_root.clone()),
            tracker_override: self.tracker_override.clone().or_else(|| {
                self.magnet
                    .as_ref()
                    .map(|m| m.trackers.iter().map(|url| vec![url.clone()]).collect())
            }),
            ..AddTorrentOptions::default()
        }
    }

    fn remember_stopped_selection(
        &mut self,
        stopped: Option<(Arc<Metainfo>, nt_session::StoppedSelection)>,
    ) {
        if self.seed_only() {
            self.verified_bytes = 0;
            self.selection = None;
            self.offline_files = None;
            return;
        }
        let Some((meta, stopped)) = stopped else {
            return;
        };
        let progress = stopped.progress;
        if stopped.checkpointed {
            self.verified_bytes = progress.verified_bytes;
        }
        if stopped.checkpointed || self.selection.is_none() {
            self.selection = Some(StoredSelection {
                pieces_total: progress.pieces_total,
                total_bytes: progress.total_bytes,
                wanted_bytes: progress.wanted_bytes,
                wanted_verified_bytes: if stopped.checkpointed {
                    progress.wanted_verified_bytes
                } else {
                    self.verified_bytes.min(progress.wanted_bytes)
                },
            });
        }
        self.offline_files = Some(OfflineFiles {
            meta,
            selection: stopped,
        });
    }

    async fn start(
        &mut self,
        session: &Session,
        outputs: Arc<Outputs>,
        start: Option<oneshot::Receiver<oneshot::Sender<()>>>,
    ) -> Result<(), AddTorrentError> {
        let handle = match (&self.meta, self.magnet_selection, start) {
            (Some(meta), MagnetSelection::Default, Some(start)) => {
                session
                    .add_shared_torrent_gated(
                        Arc::clone(meta),
                        self.storage_path(),
                        self.add_options(),
                        start,
                    )
                    .await?
            }
            (Some(meta), MagnetSelection::Default, None) => {
                session
                    .add_shared_torrent_async_with_options(
                        Arc::clone(meta),
                        self.storage_path(),
                        self.add_options(),
                    )
                    .await?
            }
            (_, _, start) => self.start_magnet(session, outputs, start)?,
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

    async fn restore_settings(&self, session: &Session, handle: &TorrentHandle) {
        if let Err(err) = self.sync_seeding_override(session, handle).await {
            tracing::warn!(id = self.id.0, error = %err, "cannot restore seeding goals");
        }
        if let Some(enabled) = self.sequential_override
            && let Err(err) = handle.set_sequential(enabled).await
        {
            tracing::warn!(id = self.id.0, error = %err, "cannot restore sequential mode");
        }
    }

    /// Stops the torrent, keeping the last stats and the entry.
    async fn stop(&mut self) {
        self.stop_with_removal(None).await;
    }

    async fn stop_with_removal(&mut self, held: Option<nt_session::CommittedPayloadRemoval>) {
        if let Some(mut h) = self.handle.take() {
            if let Some(held) = held {
                held.shutdown().await;
            } else {
                h.shutdown().await;
            }
            // The shutdown reply is sent just before the torrent actor exits.
            while h.changed().await {}
            self.finish(&h);
        }
    }

    fn finish(&mut self, h: &TorrentHandle) {
        self.observer = None;
        self.tracker_issues.clear();
        self.cached_row = None;
        let mut stats = h.stats();
        stats.verification = nt_session::VerificationState::Idle;
        if stats.seeding_goal_reached && !stats.moving {
            self.paused = true;
            self.seeding_goal_reached = true;
        }
        self.remember_progress(&stats);
        self.last = Some(stats);
        if self.meta.is_none()
            && let Some(meta) = h.metainfo()
        {
            self.adopt_metainfo(meta);
        }
    }

    fn adopt_metainfo(&mut self, meta: Arc<Metainfo>) {
        self.content.check(&meta);
        self.content_size
            .get_or_insert_with(|| meta.content_length());
        self.meta = Some(meta);
        self.auto_confirmation_queued = false;
        self.cached_row = None;
    }

    fn tracker_tiers(&self) -> Vec<Vec<String>> {
        if let Some(tiers) = &self.tracker_override {
            tiers.clone()
        } else if let Some(magnet) = &self.magnet {
            magnet
                .trackers
                .iter()
                .map(|url| vec![url.clone()])
                .collect()
        } else {
            self.meta
                .as_ref()
                .map(|meta| meta.trackers.clone())
                .unwrap_or_default()
        }
    }

    fn tracker_tiers_match(&self, tiers: &[Vec<String>]) -> bool {
        if let Some(current) = &self.tracker_override {
            current == tiers
        } else if let Some(magnet) = &self.magnet {
            magnet.trackers.len() == tiers.len()
                && magnet
                    .trackers
                    .iter()
                    .zip(tiers)
                    .all(|(url, tier)| tier == std::slice::from_ref(url))
        } else {
            self.meta
                .as_ref()
                .map_or(&[][..], |m| m.trackers.as_slice())
                == tiers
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
                m.files
                    .iter()
                    .enumerate()
                    .filter(|(_, f)| !f.pad)
                    .map(|(index, f)| FileDetail {
                        path: m.storage_file_path(index).join("/"),
                        size: f.length,
                    })
                    .collect()
            })
            .unwrap_or_default();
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
            awaiting_file_selection: self.awaiting_file_selection(),
            info_hash_v1: v1,
            info_hash_v2: v2,
            format: meta.map(|m| format_name(m).to_owned()),
            content_size: self.content_size,
            piece_length: meta.map(|m| m.piece_length),
            piece_count: meta.map(Metainfo::num_pieces),
            private: meta.is_some_and(|m| m.private),
            comment: meta.and_then(|m| m.comment.clone()),
            created_by: meta.and_then(|m| m.created_by.clone()),
            creation_date: meta.and_then(|m| m.creation_date),
            files,
            trackers: self.tracker_tiers(),
            tracker_revision: self.tracker_revision,
            web_seeds,
            stats: self.last.as_ref().map(StatsDetail::from),
            can_save_torrent: meta.is_some(),
        }
    }

    fn magnet_uri(&self) -> Option<String> {
        if let Some(m) = &self.meta {
            Some(
                Magnet {
                    info_hash: m.info_hash,
                    display_name: Some(m.name.clone()),
                    trackers: self.tracker_tiers().into_iter().flatten().collect(),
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
            self.magnet.clone().map(|mut magnet| {
                if let Some(tiers) = &self.tracker_override {
                    magnet.trackers = tiers.iter().flatten().cloned().collect();
                }
                magnet.to_uri()
            })
        }
    }
}

/// A detached storage move that finished (see `Actor::begin_move`).
struct MoveDone {
    id: TorrentId,
    save_path: PathBuf,
    save_scope: Option<SavePathScope>,
    output_root: Option<DeleteRoot>,
    old_root: Option<DeleteRoot>,
    recovering: bool,
    stage: MoveStage,
    origin: MoveOrigin,
}

enum MoveOrigin {
    User {
        reply: oneshot::Sender<CommandResult>,
    },
    Completion,
}

impl MoveOrigin {
    fn reply(self, result: CommandResult) {
        if let Self::User { reply } = self {
            let _ = reply.send(result);
        }
    }
}

enum MoveEvent {
    RelocationEvidence {
        id: TorrentId,
        target: Box<(DeleteRoot, PathBuf, Option<SavePathScope>)>,
        index: usize,
        identity: FileIdentity,
        len: u64,
        reply: oneshot::Sender<io::Result<()>>,
    },
    Done(Box<MoveDone>),
}

enum MoveStage {
    Prepared(nt_session::PendingStorageMove),
    Finished {
        result: Result<(), nt_session::MoveError>,
        save: Option<ListCommit>,
    },
}

/// A published removal running in the background.
struct Removing {
    id: TorrentId,
    key: String,
    other_key: Option<String>,
    save_path: PathBuf,
    deleting_files: bool,
}

/// A detached removal that finished.
struct RemovalDone {
    id: TorrentId,
    result: io::Result<()>,
    recovery: bool,
}

#[derive(Clone, Copy)]
enum ListSaveMode {
    Ordered,
    Add,
    MoveJournal,
    Remove(TorrentId),
    RemovalJournal,
}

impl ListSaveMode {
    fn serves_queries(self) -> bool {
        matches!(self, Self::Add | Self::Remove(_) | Self::RemovalJournal)
    }

    fn removal(self) -> bool {
        matches!(self, Self::Remove(_) | Self::RemovalJournal)
    }
}

#[derive(Debug)]
enum ListSave {
    Durable,
    Published(io::Error),
}

enum ListCommit {
    Durable,
    Rejected(CommandError),
    /// The new list is still visible on disk after republishing the old list failed.
    Published(CommandError),
}

impl ListCommit {
    fn keeps_proposal(&self) -> bool {
        matches!(self, Self::Durable | Self::Published(_))
    }

    fn into_result(self) -> Result<(), CommandError> {
        match self {
            Self::Durable => Ok(()),
            Self::Rejected(error) | Self::Published(error) => Err(error),
        }
    }
}

#[derive(Default)]
struct SamplingCounters {
    stats_cloned: u64,
    rows_rebuilt: u64,
    snapshots_materialized: u64,
}

pub(crate) struct Actor {
    queries: mpsc::Receiver<QueuedMsg<Query>>,
    query_replies: Replies,
    tick: tokio::time::Interval,
    moves_tx: mpsc::UnboundedSender<MoveEvent>,
    moves_rx: mpsc::UnboundedReceiver<MoveEvent>,
    relocation_slots: Arc<tokio::sync::Semaphore>,
    removal_preparations: JoinSet<removal::Preparation>,
    auto_confirmation: auto_confirmation::AutoConfirmation,
    /// Published removals report here when cleanup finishes.
    removals_tx: mpsc::UnboundedSender<RemovalDone>,
    removals_rx: mpsc::UnboundedReceiver<RemovalDone>,
    /// The removals still running in the background; the actor no longer lists these
    /// torrents, but their files and state records are not gone yet.
    removing: Vec<Removing>,
    pending_deletes: Vec<StoredDelete>,
    completed_deletes: Vec<StoredDelete>,
    recovery: VecDeque<StoredDelete>,
    recovery_synced: Arc<OnceLock<()>>,
    /// Releases removals whose list rename succeeded once a later save is durable.
    unsynced_removals: Option<watch::Sender<()>>,
    /// Test seam: a background removal waits for a permit here before it stops the torrent,
    /// as if the shutdown were slow.
    #[cfg(test)]
    removal_gate: Option<Arc<tokio::sync::Semaphore>>,
    #[cfg(test)]
    sync_state_dir: fn(&Path) -> io::Result<()>,
    #[cfg(test)]
    publish_state: fn(&Path, &StoredState) -> io::Result<()>,
    session: Arc<Session>,
    outputs: Arc<Outputs>,
    state_dir: PathBuf,
    entries: Vec<Entry>,
    rate_history: RateHistoryBuffer,
    history_started: tokio::time::Instant,
    next_id: u64,
    alerts: AlertQueue,
    shared: Arc<Shared>,
    reader_bounds: crate::readers::ReadBounds,
    /// The queue limits as last set (the session has no getter).
    queue: nt_session::queue::QueueConfig,
    /// Configuration defaults used when the API has not supplied a replacement.
    startup_seeding_goals: SeedingGoalsView,
    session_seeding_goals: Option<SeedingGoals>,
    /// False while a legacy checkpoint still needs the time-goal migration.
    seed_time_migrated: bool,
    /// An observed setting changed after the last save image was taken, or a save failed.
    list_dirty: bool,
    list_save_failed: bool,
    retry_removal_save: bool,
    network_outages_seen: u64,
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

    pub(crate) async fn new(
        config: EngineConfig,
        shared: Arc<Shared>,
        queries: mpsc::Receiver<QueuedMsg<Query>>,
    ) -> io::Result<Self> {
        let session_config = config
            .settings
            .session_config(Some(config.state_dir.clone()));
        let mut actor = Self::start(
            config.state_dir,
            session_config,
            config.settings.alert_capacity(),
            shared,
        )
        .await?;
        actor.queries = queries;
        Ok(actor)
    }

    fn sample_interval() -> tokio::time::Interval {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        tick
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
            queries: mpsc::channel(1).1,
            query_replies: Replies::default(),
            tick: Self::sample_interval(),
            moves_tx,
            moves_rx,
            relocation_slots: Arc::new(tokio::sync::Semaphore::new(MAX_ACTIVE_RELOCATIONS)),
            removal_preparations: JoinSet::new(),
            auto_confirmation: auto_confirmation::AutoConfirmation::default(),
            removals_tx,
            removals_rx,
            removing: Vec::new(),
            recovery: stored.pending_deletes.iter().cloned().collect(),
            pending_deletes: stored.pending_deletes,
            completed_deletes: Vec::new(),
            recovery_synced: Arc::default(),
            unsynced_removals: None,
            #[cfg(test)]
            removal_gate: None,
            #[cfg(test)]
            sync_state_dir,
            #[cfg(test)]
            publish_state,
            session: Arc::new(session),
            outputs: Arc::default(),
            state_dir: dir,
            entries: Vec::new(),
            rate_history: RateHistoryBuffer::default(),
            history_started: tokio::time::Instant::now(),
            next_id: stored.next_id.max(1),
            alerts: AlertQueue::with_capacity(alert_capacity),
            shared,
            reader_bounds: crate::readers::ReadBounds::default(),
            queue,
            startup_seeding_goals,
            session_seeding_goals: stored.seeding_goals,
            seed_time_migrated: true,
            list_dirty: false,
            list_save_failed: false,
            retry_removal_save: false,
            network_outages_seen: 0,
            sampling: SamplingCounters::default(),
        };
        let migrate_seed_time = !stored.seed_time_migrated;
        let seed_ids: Vec<_> = stored
            .torrents
            .iter()
            .filter(|torrent| matches!(torrent.source, StoredSource::Seed { .. }))
            .map(|torrent| torrent.id)
            .collect();
        let restore_total = stored.torrents.len();
        tracing::info!(torrents = restore_total, "restoring torrent library");
        for (index, t) in stored.torrents.into_iter().enumerate() {
            if let Err(error) = actor.restore(t, migrate_seed_time).await {
                actor.session.shutdown().await;
                return Err(error);
            }
            if (index + 1) % 128 == 0 || index + 1 == restore_total {
                tracing::info!(
                    restored = index + 1,
                    total = restore_total,
                    "restoring torrent library"
                );
            }
        }
        for id in seed_ids {
            if !actor.entries.iter().any(|entry| {
                entry.id == id
                    && entry.seed_only()
                    && entry.meta.is_some()
                    && entry.completion.is_none()
                    && entry.interrupted_move.is_none()
                    && !entry.awaiting_file_selection()
            }) {
                actor.session.shutdown().await;
                return Err(io::Error::other(format!(
                    "cannot restore seed-only torrent {id:?}: missing metainfo or incompatible storage state"
                )));
            }
        }
        for deletion in &actor.pending_deletes {
            actor.next_id = actor.next_id.max(deletion.id.0.saturating_add(1));
        }
        for deletion in &actor.pending_deletes {
            // Invalid records are reported by replay without inspecting their metainfo.
            let _ = actor.outputs.reserve_pending(deletion);
        }
        let outputs = Arc::clone(&actor.outputs);
        let pending = actor
            .entries
            .iter()
            .any(Entry::seed_only)
            .then(|| (actor.state_dir.clone(), actor.pending_deletes.clone()));
        if let Err(error) = blocking(move || {
            if let Some((dir, records)) = pending {
                for record in records {
                    removal::restore_claim(&dir, &record, &outputs)?;
                }
            }
            outputs
                .validate_read_only()
                .map_err(|error| io::Error::other(error.message))
        })
        .await
        {
            actor.session.shutdown().await;
            return Err(error);
        }
        // Persist migrations only after all read-only ownership constraints are valid.
        if migrate_seed_time {
            actor.persist(ListSaveMode::Ordered).await;
        }
        // Install claims even for paused entries before any magnet can adopt cached metadata.
        tracing::info!(torrents = actor.entries.len(), "starting restored torrents");
        for i in 0..actor.entries.len() {
            actor.start_restored(i).await;
        }
        actor.publish();
        actor.start_recovery();
        tracing::info!("torrent library ready");
        Ok(actor)
    }

    async fn restore(&mut self, t: StoredTorrent, migrate_seed_time: bool) -> io::Result<()> {
        let (meta, magnet, content) = match &t.source {
            StoredSource::File {
                path,
                root_name,
                path_mappings,
            }
            | StoredSource::Seed {
                path,
                root_name,
                path_mappings,
            } => {
                let parsed =
                    load_kept_torrent(path.clone(), root_name.clone(), path_mappings.clone()).await;
                match parsed {
                    Ok((m, content)) => (Some(Arc::new(m)), None, content),
                    Err(e) => {
                        // Never drop a library entry over a metainfo that merely failed to
                        // load: the list and its output claims must survive startup intact so
                        // a transient read error cannot permanently orphan the payload.
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "cannot restore torrent {}: kept metainfo {}: {}",
                                t.id.0,
                                path.display(),
                                e.message
                            ),
                        ));
                    }
                }
            }
            StoredSource::Magnet { uri } => match Magnet::parse(uri) {
                Ok(mut m) => {
                    if t.magnet_selection.is_confirmed() {
                        m.select_only.clear();
                    }
                    (None, Some(m), TorrentContent::Restored)
                }
                Err(e) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("cannot restore magnet {}: {e}", t.id.0),
                    ));
                }
            },
        };
        let hash = match (&meta, &magnet) {
            (Some(m), _) => m.info_hash.wire_id(),
            (None, Some(g)) => g.info_hash.wire_id(),
            (None, None) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "cannot restore torrent {}: no metainfo or magnet source",
                        t.id.0
                    ),
                ));
            }
        };
        let output_root = match t.output_root {
            Some(root) => Some(root),
            None => capture_output_root(&t.save_path, t.save_scope.as_ref())
                .await
                .ok(),
        };
        let seeding_goal_reached = t.paused
            && t.seeding_goal_reached
                .unwrap_or_else(|| self.session.saved_seeding_goal_reached(hash));
        let mut e = Entry {
            id: t.id,
            key: hash.to_hex(),
            source: t.source,
            magnet,
            content_size: meta.as_deref().map(Metainfo::content_length),
            meta,
            content,
            save_path: t.save_path,
            save_scope: t.save_scope,
            output_root,
            interrupted_move_root: t.interrupted_move_root,
            interrupted_move: t.interrupted_move,
            completion: t.completion.map(CompletionMove::from),
            save_volume: t.save_volume,
            create_save_root: t.create_save_root,
            paused: t.paused,
            preallocation: t.preallocation,
            file_priorities: sort_file_priorities(t.file_priorities),
            magnet_selection: t.magnet_selection,
            auto_confirm: t.auto_confirm,
            auto_confirmation_queued: false,
            offline_files: None,
            handle: None,
            observer: None,
            cached_row: None,
            tracker_issues: Vec::new(),
            tracker_revision: TrackerRevision(RandomState::new().hash_one(t.id)),
            tracker_override: t.tracker_override.filter(|tiers| {
                let valid = nt_session::validate_tracker_tiers(tiers).is_ok();
                if !valid {
                    tracing::warn!(id = t.id.0, "ignoring invalid saved tracker tiers");
                }
                valid
            }),
            limits: t.limits,
            seeding_override: t.seeding_override,
            sequential: t.sequential_override.unwrap_or(t.sequential),
            sequential_override: t.sequential_override,
            last: None,
            rate_history: RateHistoryBuffer::default(),
            verified_bytes: t.verified_bytes,
            selection: t.selection,
            seeding_goal_reached,
            totals: t.totals,
            labels: t.labels,
            error: None,
            moving: false,
            pending_remove: None,
            readers: None,
        };
        self.restore_output(&mut e, migrate_seed_time).await;
        self.next_id = self.next_id.max(t.id.0.saturating_add(1));
        self.entries.push(e);
        Ok(())
    }

    async fn restore_output(&mut self, e: &mut Entry, migrate_seed_time: bool) {
        if e.awaiting_file_selection() {
            // A held magnet has never bound storage or created payload.
            self.outputs
                .register_unresolved(e.id, e.output_root.as_ref().map(OutputRoot::from));
            return;
        }
        let boundary = (migrate_seed_time && e.seeding_goal_reached)
            .then(|| self.seeding_goals_view(e).seed_time_secs)
            .flatten()
            .filter(|&secs| secs % 60 == 0 && secs == e.totals.seeding_secs);
        let restored = if let Some(output_root) = &e.output_root {
            let recorded = OutputRoot::from(output_root);
            let meta = e.meta.clone();
            let magnet = e.magnet.clone();
            let session = Arc::clone(&self.session);
            let selection = e.selection.clone();
            let verified = e.verified_bytes;
            let priorities = e.paused.then(|| session_priorities(&e.file_priorities));
            let magnet_selection = e.magnet_selection;
            let other = e.other_storage_root().map(OutputRoot::from);
            blocking(move || {
                let root = &recorded.path;
                let mut content = None;
                let meta = meta.or_else(|| {
                    let meta = session.cached_magnet_metainfo(magnet.as_ref()?)?;
                    let mut checked = TorrentContent::Restored;
                    checked.check(&meta);
                    content = Some((checked, meta.content_length()));
                    Some(Arc::new(meta))
                });
                let (output, stopped) = match &meta {
                    Some(meta) => (
                        if magnet_selection == MagnetSelection::ConfirmedUnresolved
                            && other.is_none()
                        {
                            Ok(RestoredOutput::UnverifiedMagnet(OutputPaths::whole_root(
                                recorded.clone(),
                            )))
                        } else {
                            OutputPaths::for_metainfo(meta, recorded.clone())
                                .map(RestoredOutput::Known)
                        },
                        priorities.and_then(|priorities| {
                            let ranges = magnet
                                .as_ref()
                                .map_or(&[][..], |m| m.select_only.as_slice());
                            let selection = if magnet_selection.is_confirmed() {
                                session.stopped_confirmed_selection(meta, root, &priorities)
                            } else {
                                session.stopped_selection(meta, root, ranges, &priorities)
                            }?;
                            Some((Arc::clone(meta), selection))
                        }),
                    ),
                    None => (
                        Ok(RestoredOutput::UnverifiedMagnet(OutputPaths::whole_root(
                            recorded.clone(),
                        ))),
                        None,
                    ),
                };
                let migrated = if let Some(boundary) = boundary
                    && stopped
                        .as_ref()
                        .filter(|(_, stopped)| stopped.checkpointed)
                        .map_or_else(
                            || {
                                selection.as_ref().map_or_else(
                                    || meta.as_ref().is_some_and(|m| verified == m.total_length),
                                    |s| s.wanted_verified_bytes == s.wanted_bytes,
                                )
                            },
                            |(_, stopped)| {
                                stopped.progress.wanted_verified_bytes
                                    == stopped.progress.wanted_bytes
                            },
                        ) {
                    let result = meta.as_ref().map_or(Ok(()), |meta| {
                        session.migrate_legacy_seed_stop(meta, root, boundary)
                    });
                    result.map(|()| Some(boundary + 1))
                } else {
                    Ok(None)
                };
                let other = other.map(|root| match &output {
                    Ok(RestoredOutput::Known(paths)) => paths.at_root(root),
                    _ => OutputPaths::whole_root(root),
                });
                Ok((output, stopped, migrated, other, content))
            })
            .await
        } else {
            Err(io::Error::other("cannot capture the save directory"))
        };
        let (output, stopped, migrated, other, content) = match restored {
            Ok(restored) => restored,
            Err(error) => {
                if boundary.is_some() {
                    self.seed_time_migrated = false;
                }
                (
                    Err(error),
                    None,
                    Ok(None),
                    e.other_storage_root()
                        .map(OutputRoot::from)
                        .map(OutputPaths::whole_root),
                    None,
                )
            }
        };
        if let Some((content, content_size)) = content {
            e.content = content;
            e.content_size = Some(content_size);
        }
        match migrated {
            Ok(Some(seeding_secs)) => {
                e.totals.active_secs = e.totals.transfer_seconds().0.saturating_add(seeding_secs);
                e.totals.seeding_secs = seeding_secs;
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(id = e.id.0, %error, "retrying legacy seed time migration on next startup");
                self.seed_time_migrated = false;
            }
        }
        e.remember_stopped_selection(stopped);
        self.outputs.restore(
            e.id,
            e.output_root.as_ref().map(OutputRoot::from),
            output,
            other,
        );
        if e.seed_only() {
            self.outputs.set_read_only(e.id);
        }
    }

    async fn start_restored(&mut self, i: usize) {
        if self.entries[i].completion_started() {
            self.begin_completion_move(i).await;
            return;
        }
        if self.entries[i].interrupted_move.is_some() {
            self.recover_interrupted_move(i).await;
            return;
        }
        let e = &mut self.entries[i];
        if let Err(error) = e.require_settled_storage() {
            e.error = Some(error.message);
            return;
        }
        if !e.paused || e.awaiting_file_selection() {
            // Engine::start drives startup on a dedicated thread, so it can block here.
            let result = match &e.meta {
                Some(meta) => self.session.add_shared_torrent_with_options(
                    Arc::clone(meta),
                    e.storage_path(),
                    e.add_options(),
                ),
                None => e.start_magnet(&self.session, Arc::clone(&self.outputs), None),
            };
            match result {
                Ok(handle) => {
                    e.apply_limits(&handle);
                    e.restore_settings(&self.session, &handle).await;
                    // The session's record may say "paused" (a crash after a pause but
                    // before this list was saved): the list is the truth.
                    if !e.awaiting_file_selection() {
                        let _ = handle.resume().await;
                    }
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

    pub(crate) async fn run(mut self, mut rx: mpsc::Receiver<QueuedMsg>) {
        self.history_started = tokio::time::Instant::now();
        self.tick.reset_immediately();
        loop {
            tokio::select! {
                msg = rx.recv() => match msg {
                    None => { self.stop().await; break; }
                    Some(QueuedMsg { msg: Msg::Shutdown(done), .. }) => {
                        self.stop().await;
                        let _ = done.send(());
                        break;
                    }
                    Some(QueuedMsg { msg, _payload_budget }) => self.handle(msg).await,
                },
                Some(d) = self.moves_rx.recv() => self.on_move_done(d).await,
                Some(d) = self.removal_preparations.join_next_with_id() => self.on_removal_prepared(d).await,
                Some(done) = self.auto_confirmation.jobs.join_next() => self.finish_auto_confirmation(done).await,
                Some(d) = self.removals_rx.recv() => self.on_removals_ready(d).await,
                Some(query) = self.queries.recv() => self.handle_query(query).await,
                _ = self.query_replies.reap(), if !self.query_replies.is_empty() => {}
                _ = self.tick.tick() => self.on_tick().await,
            }
        }
    }

    async fn on_tick(&mut self) {
        let now = tokio::time::Instant::now();
        let second = self.history_started.elapsed().as_secs();
        self.sample_entries();
        if self.list_dirty && !self.retry_removal_save {
            self.persist(ListSaveMode::Ordered).await;
        }
        self.publish_tick(second);
        self.start_auto_confirmation();
        if self.list_dirty && self.retry_removal_save {
            self.persist(ListSaveMode::RemovalJournal).await;
        }
        for i in 0..self.entries.len() {
            if self.entries[i].completion_due(now) {
                self.begin_completion_move(i).await;
            }
        }
    }

    fn publish_tick(&mut self, second: u64) {
        self.publish();
        self.sample_rate_history(second);
    }

    async fn handle(&mut self, msg: Msg) {
        match msg {
            Msg::Command(Command::MoveStorage { id, save_path }, reply) => {
                self.begin_move(id, save_path, None, reply).await;
            }
            Msg::ScopedCommand(cmd, scopes, reply) => {
                if let Err(error) = self
                    .wait_with_queries(Self::check_command_scopes(&scopes))
                    .await
                {
                    let _ = reply.send(Err(error));
                    return;
                }
                if let Command::MoveStorage { id, save_path } = cmd {
                    if scopes.incomplete.is_some() {
                        let _ = reply.send(Err(completion::mismatched_scopes()));
                        return;
                    }
                    self.begin_move(id, save_path, Some(scopes.save), reply)
                        .await;
                } else {
                    let result = self.command_scoped(cmd, Some(scopes), false).await;
                    self.publish_command_effects();
                    let _ = reply.send(result);
                }
            }
            Msg::Command(Command::Remove { id, delete_files }, reply) => {
                self.begin_remove(id, delete_files, reply).await;
            }
            Msg::Command(cmd, reply) => {
                let r = self.command_scoped(cmd, None, false).await;
                self.publish_command_effects();
                let _ = reply.send(r);
            }
            Msg::AutoConfirmMagnet(cmd, scopes, reply) => {
                if let Some(scopes) = &scopes
                    && let Err(error) = self
                        .wait_with_queries(Self::check_command_scopes(scopes))
                        .await
                {
                    let _ = reply.send(Err(error));
                    return;
                }
                let result = self.command_scoped(cmd, scopes, true).await;
                self.publish_command_effects();
                let _ = reply.send(result);
            }
            Msg::EditTorrentSettings(id, update, reply) => {
                let result = self.edit_torrent_settings(id, update).await;
                self.publish_command_effects();
                let _ = reply.send(result);
            }
            Msg::EditFileSelection(id, edits, reply) => {
                let result = self.edit_file_selection(id, edits).await;
                self.publish_command_effects();
                let _ = reply.send(result);
            }
            Msg::SaveTorrent(id, path, reply) => {
                let _ = reply.send(self.save_torrent(id, path).await);
            }
            Msg::ResumeReader(request, reply) => {
                if !reply.is_closed() {
                    let result = self.resume_reader(request).await;
                    let _ = reply.send(result);
                }
            }
            Msg::Shutdown(_) => {}
        }
    }
    async fn handle_query(
        &mut self,
        QueuedMsg {
            msg,
            _payload_budget,
        }: QueuedMsg<Query>,
    ) {
        match msg {
            Query::Detail(id, include_files, reply) => {
                let _ = reply.send(self.find(id).map(|i| self.entries[i].detail(include_files)));
            }
            Query::DetailTables {
                id,
                include,
                max_files,
                reply,
            } => {
                if !reply.is_closed() {
                    let response = self.prepare_detail(id, include, max_files);
                    self.query_replies.send(response, reply, _payload_budget);
                }
            }
            Query::HeldMagnetMetainfo(id, reply) => {
                if !reply.is_closed() {
                    let _ = reply.send(self.held_magnet_metainfo(id));
                }
            }
            Query::Metainfo(id, reply) => {
                if !reply.is_closed() {
                    let _ = reply.send(self.metainfo(id));
                }
            }
            Query::FileStatus(id, indices, reply) => {
                if !reply.is_closed() {
                    let response = self.file_status(id, &indices);
                    self.query_replies.send(response, reply, _payload_budget);
                }
            }
            Query::FileTable(id, request, reply) => {
                if !reply.is_closed() {
                    let response = self.file_table(id, request);
                    self.query_replies.send(response, reply, _payload_budget);
                }
            }
            Query::OpenReader(id, file, mode, reply) => {
                if !reply.is_closed() {
                    let _ = reply.send(self.admit_reader(id, file, mode));
                }
            }
            Query::SessionRateHistory(reply) => {
                if !reply.is_closed() {
                    let _ = reply.send(self.rate_history.snapshot());
                }
            }
            Query::SessionNetworkStatus(reply) => {
                let session = &self.session;
                let (peer_limit_global, peer_limit_per_torrent) = session.peer_connection_limits();
                let _ = reply.send(crate::SessionNetworkStatus {
                    peer_limit_global,
                    peer_limit_per_torrent,
                    blocked_ip_ranges: session.ip_filter_stats().ranges,
                    dht_enabled: session.dht_stats().is_some(),
                    lsd_enabled: session.lsd_stats().is_some(),
                    utp_enabled: session.utp_stats().is_some(),
                    port_forwarding_enabled: session.portmap_state().is_some(),
                });
            }
            Query::MetainfoFetcher(reply) => {
                if !reply.is_closed() {
                    let _ = reply.send(self.session.metainfo_fetcher());
                }
            }
            Query::TorrentSettings(ids, reply) => {
                if !reply.is_closed() {
                    let (_, peer_limit_per_torrent) = self.session.peer_connection_limits();
                    let ids: HashSet<_> = ids.iter().copied().collect();
                    let torrents = if ids.is_empty() {
                        Default::default()
                    } else {
                        self.entries
                            .iter()
                            .filter(|entry| ids.contains(&entry.id))
                            .map(|entry| {
                                (
                                    entry.id,
                                    TorrentSettings {
                                        limits: entry.limits,
                                        seeding_goals: self.seeding_goals_view(entry),
                                    },
                                )
                            })
                            .collect()
                    };
                    let _ = reply.send(TorrentSettingsSnapshot {
                        torrents,
                        peer_limit_per_torrent,
                    });
                }
            }
            Query::DesiredAvailable(id, reply) => {
                if !reply.is_closed() {
                    let available = self
                        .find(id)
                        .and_then(|i| self.entries[i].handle.as_ref())
                        .map_or(0, TorrentHandle::desired_available);
                    let _ = reply.send(available);
                }
            }
            Query::TransferSeconds(ids, reply) => {
                if !reply.is_closed() {
                    let now = tokio::time::Instant::now().into_std();
                    let times = self
                        .entries
                        .iter()
                        .filter(|e| ids.as_ref().is_none_or(|ids| ids.contains(&e.id)))
                        .map(|e| {
                            let time = e.handle.as_ref().map_or_else(
                                || e.totals.transfer_seconds(),
                                |h| h.transfer_seconds_at(now),
                            );
                            (e.id, time)
                        })
                        .collect();
                    let _ = reply.send(times);
                }
            }
            Query::MagnetUri(id, reply) => {
                let _ = reply.send(self.find(id).and_then(|i| self.entries[i].magnet_uri()));
            }
            Query::PopAlert(reply) => {
                if !reply.is_closed() {
                    let _ = reply.send(self.alerts.pop());
                }
            }
            Query::DrainAlerts(max, reply) => {
                if !reply.is_closed() {
                    let count = max.min(self.alerts.len());
                    let mut batch = Vec::with_capacity(count);
                    batch.extend((0..count).filter_map(|_| self.alerts.pop()));
                    let _ = reply.send(batch);
                }
            }
        }
    }

    fn find(&self, id: TorrentId) -> Option<usize> {
        self.entries.iter().position(|e| e.id == id)
    }

    fn find_or_error(&self, id: TorrentId) -> Result<usize, CommandError> {
        self.find(id)
            .ok_or_else(|| cmd_err(CommandErrorCode::NotFound, format!("no torrent {}", id.0)))
    }

    fn require(&self, id: TorrentId) -> Result<usize, CommandError> {
        let i = self.find_or_error(id)?;
        // The session actor can be holding for our publication decision.
        if matches!(
            self.entries[i].pending_remove,
            Some(PendingRemove::Preparing { .. } | PendingRemove::Publishing { .. })
        ) {
            return Err(cmd_err(
                CommandErrorCode::Busy,
                "the torrent is being removed",
            ));
        }
        Ok(i)
    }

    async fn edit_torrent_settings(
        &mut self,
        id: TorrentId,
        update: crate::EditTorrentSettings,
    ) -> Result<Limits, CommandError> {
        let i = self.require(id)?;
        let entry = &self.entries[i];
        let previous = entry.limits;
        let patch = update(previous, self.seeding_goals_view(entry));
        let goals = patch
            .seeding_goals
            .map(|goals| goals.map_or(SeedingOverride::Inherited, SeedingOverride::Custom));
        self.set_torrent_settings(i, patch.limits.filter(|limits| *limits != previous), goals)
            .await?;
        Ok(previous)
    }

    async fn set_torrent_settings(
        &mut self,
        i: usize,
        limits: Option<Limits>,
        goals: Option<SeedingOverride>,
    ) -> Result<(), CommandError> {
        if limits.is_none() && goals.is_none() {
            return Ok(());
        }
        self.commit_entry(i, |stored| {
            if let Some(limits) = limits {
                stored.limits = limits;
            }
            if let Some(goals) = goals {
                stored.seeding_override = Some(goals);
            }
        })
        .await?;
        let entry = &mut self.entries[i];
        if let Some(limits) = limits {
            entry.limits = limits;
            if let Some(h) = &entry.handle {
                h.set_limits(limits.upload, limits.download);
            }
        }
        if let Some(goals) = goals {
            entry.seeding_override = Some(goals);
            let (_, old_ratio, old_time) = entry.queue_settings(&self.session);
            if let Some(h) = &entry.handle
                && (goals != SeedingOverride::Inherited
                    || old_ratio.is_some()
                    || old_time.is_some())
            {
                let (ratio, time) = goals.thresholds();
                if h.set_seeding_goals(ratio, time).await.is_err() {
                    // The saved settings apply the next time this torrent starts.
                    entry.stop().await;
                }
            }
        }
        Ok(())
    }

    async fn check_command_scopes(scopes: &SaveScopes) -> Result<(), CommandError> {
        let scopes = scopes.clone();
        blocking(move || {
            recheck_save_scope(&scopes.save)?;
            if let Some(scope) = &scopes.incomplete {
                recheck_save_scope(scope)?;
            }
            Ok(())
        })
        .await
        .map_err(|error| io_err(&error))
    }

    async fn command_scoped(
        &mut self,
        cmd: Command,
        scopes: Option<SaveScopes>,
        auto_confirm: bool,
    ) -> CommandResult {
        if scopes.is_some()
            && !matches!(
                cmd,
                Command::AddTorrent { .. } | Command::AddSeed { .. } | Command::AddMagnet { .. }
            )
        {
            return Err(cmd_err(
                CommandErrorCode::InvalidInput,
                "a save scope requires an add or move",
            ));
        }
        match cmd {
            Command::AddSeed {
                source,
                root_name,
                path_mappings,
                save_path,
                paused,
                labels,
            } => {
                let (save_scope, incomplete) = completion::split_scopes(scopes, None)?;
                self.add_torrent_with_access(
                    source,
                    root_name,
                    path_mappings,
                    AddSettings {
                        save_path,
                        save_scope,
                        incomplete,
                        paused,
                        preallocation: Some(Preallocation::None),
                        file_priorities: Vec::new(),
                        labels,
                    },
                    true,
                )
                .await
            }
            Command::SetSeedOnly { id } => {
                let i = self.require(id)?;
                if self.entries[i].seed_only() {
                    return Ok(CommandOutcome::Accepted);
                }
                let entry = &self.entries[i];
                entry.require_settled_storage()?;
                entry.require_confirmed_selection()?;
                if entry
                    .file_priorities
                    .iter()
                    .any(|(_, priority)| *priority == FilePriority::Skip)
                {
                    return Err(cmd_err(
                        CommandErrorCode::InvalidState,
                        "select all payload files before enabling seed-only mode",
                    ));
                }
                if !entry.paused
                    || entry.moving
                    || entry.completion.is_some()
                    || entry.pending_remove.is_some()
                    || entry.output_root.is_none()
                {
                    return Err(cmd_err(
                        CommandErrorCode::InvalidState,
                        "pause the torrent and finish its storage operations before enabling seed-only mode",
                    ));
                }
                let StoredSource::File {
                    path,
                    root_name,
                    path_mappings,
                } = &entry.source
                else {
                    return Err(cmd_err(
                        CommandErrorCode::InvalidInput,
                        "seed-only mode requires a torrent added from metainfo",
                    ));
                };
                if !entry.handle.as_ref().is_some_and(|handle| {
                    let stats = handle.stats();
                    stats.is_durable_complete()
                        && stats.error.is_none()
                        && stats.state != nt_session::TorrentState::Checking
                        && stats.verification == nt_session::VerificationState::Idle
                }) {
                    return Err(cmd_err(
                        CommandErrorCode::InvalidState,
                        "verify all payload files while paused before enabling seed-only mode",
                    ));
                }
                let source = StoredSource::Seed {
                    path: path.clone(),
                    root_name: root_name.clone(),
                    path_mappings: path_mappings.clone(),
                };
                let info_hash = entry
                    .meta
                    .as_ref()
                    .expect("verified metainfo")
                    .info_hash
                    .wire_id();
                let detail = entry
                    .handle
                    .as_ref()
                    .expect("verified handle")
                    .detail(nt_session::DetailInclude {
                        files: true,
                        ..Default::default()
                    })
                    .await
                    .map_err(stopped_err)?;
                if detail
                    .files
                    .iter()
                    .any(|file| file.priority == nt_session::FilePriority::Skip)
                {
                    return Err(cmd_err(
                        CommandErrorCode::InvalidState,
                        "select all payload files before enabling seed-only mode",
                    ));
                }
                self.entries[i].stop().await;
                if self.session.has_output_reservation(info_hash) {
                    return Err(cmd_err(
                        CommandErrorCode::Busy,
                        "payload I/O is still draining; verify again before retrying conversion",
                    ));
                }
                let mut commit = self
                    .save_proposed_entry(i, |stored| {
                        stored.source = source.clone();
                        stored.create_save_root = false;
                    })
                    .await;
                if commit.keeps_proposal() {
                    self.entries[i].source = source;
                    self.entries[i].create_save_root = false;
                    self.entries[i].cached_row = None;
                    self.outputs.set_read_only(id);
                }
                if let ListCommit::Published(error) = &mut commit {
                    error.message.push_str(
                        "; seed-only conversion took effect; inspect the torrent before retrying",
                    );
                }
                commit.into_result()?;
                Ok(CommandOutcome::Accepted)
            }
            Command::AddTorrent {
                source,
                root_name,
                path_mappings,
                save_path,
                incomplete_path,
                paused,
                preallocation,
                file_priorities,
                labels,
            } => {
                let (save_scope, incomplete) = completion::split_scopes(scopes, incomplete_path)?;
                self.add_torrent(
                    source,
                    root_name,
                    path_mappings,
                    AddSettings {
                        save_path,
                        save_scope,
                        incomplete,
                        paused,
                        preallocation,
                        file_priorities,
                        labels,
                    },
                )
                .await
            }
            Command::AddMagnet {
                uri,
                save_path,
                incomplete_path,
                paused,
                preallocation,
                select_files_before_download,
                file_priorities,
                labels,
            } => {
                let (save_scope, incomplete) = completion::split_scopes(scopes, incomplete_path)?;
                self.add_magnet(
                    uri,
                    select_files_before_download,
                    auto_confirm,
                    AddSettings {
                        save_path,
                        save_scope,
                        incomplete,
                        paused,
                        preallocation,
                        file_priorities,
                        labels,
                    },
                )
                .await
            }
            Command::SetLabels { id, labels } => {
                let labels = normalize_labels(labels)?;
                let i = self.require(id)?;
                if self.entries[i].labels != labels {
                    self.commit_entry(i, |stored| stored.labels.clone_from(&labels))
                        .await?;
                    let entry = &mut self.entries[i];
                    entry.labels = labels;
                    entry.cached_row = None;
                }
                Ok(CommandOutcome::Accepted)
            }
            Command::Pause { id } => {
                let i = self.require(id)?;
                self.entries[i].require_confirmed_selection()?;
                let order = crate::readers::next_order(&self.reader_bounds.order);
                self.commit_entry(i, |stored| stored.paused = true).await?;
                if let Some(readers) = &mut self.entries[i].readers {
                    readers.last_pause = order;
                }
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
                Ok(CommandOutcome::Accepted)
            }
            Command::Resume { id } => {
                let i = self.require(id)?;
                self.resume_with_completion(i).await?;
                Ok(CommandOutcome::Accepted)
            }
            Command::SetLimits { scope, limits } => match scope {
                LimitScope::Global => {
                    self.session.set_limits(limits.upload, limits.download);
                    Ok(CommandOutcome::Accepted)
                }
                LimitScope::Torrent { id } => {
                    let i = self.require(id)?;
                    self.set_torrent_settings(i, Some(limits), None).await?;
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
            Command::ConfirmFileSelection { id, files, paused } => {
                let i = self.require_pending_selection(id)?;
                self.confirm_file_selection(i, files, paused).await?;
                Ok(CommandOutcome::Accepted)
            }
            Command::CancelFileSelection { id } => {
                let i = self.require_pending_selection(id)?;
                self.publish_removal(i, None).await
            }
            Command::GetTorrentDetail { id, include } => {
                crate::complete_torrent_detail(self.torrent_detail(id, include, usize::MAX).await?)
            }
            // Routed as a read-only actor message by `Engine::command`.
            Command::GetSessionRateHistory => Err(unsupported("reading session rate history")),
            Command::Recheck { id } => {
                let i = self.require(id)?;
                self.recheck(i).await?;
                Ok(CommandOutcome::Accepted)
            }
            // These are routed by `handle` so their preparation can wait outside the engine loop.
            Command::Remove { .. } => Err(unsupported("removing a torrent")),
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
            Command::ReplaceTrackers {
                id,
                tiers,
                if_current,
            } => {
                self.replace_trackers(id, tiers, if_current).await?;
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
                self.set_torrent_settings(i, None, Some(SeedingOverride::Custom(goals)))
                    .await?;
                Ok(CommandOutcome::Accepted)
            }
            Command::ClearSeedingGoals { id } => {
                let i = self.require(id)?;
                self.set_torrent_settings(i, None, Some(SeedingOverride::Inherited))
                    .await?;
                Ok(CommandOutcome::Accepted)
            }
            Command::SetSessionSettings { settings } => {
                if let Some(goals) = settings.seeding_goals {
                    self.commit_list(|state| state.seeding_goals = Some(goals))
                        .await?;
                }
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
                }
                self.session
                    .set_tracker_announce_policy(
                        settings.announce_to_all_tiers,
                        settings.announce_to_all_trackers,
                    )
                    .await;
                Ok(CommandOutcome::Accepted)
            }
            Command::SetSequential { id, enabled } => {
                let i = self.require(id)?;
                self.commit_entry(i, |stored| {
                    stored.sequential = enabled;
                    stored.sequential_override = Some(enabled);
                })
                .await?;
                let entry = &mut self.entries[i];
                entry.sequential_override = Some(enabled);
                if entry.sequential != enabled {
                    entry.sequential = enabled;
                    entry.cached_row = None;
                }
                if let Some(h) = &entry.handle
                    && h.set_sequential(enabled).await.is_err()
                {
                    entry.stop().await;
                }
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

    fn metainfo(&self, id: TorrentId) -> Result<Option<Arc<Metainfo>>, CommandError> {
        Ok(self.entries[self.require(id)?].verified_metainfo())
    }

    fn file_status(
        &self,
        id: TorrentId,
        indices: &[FileIndex],
    ) -> Result<Response<Vec<FileStatus>>, CommandError> {
        let entry = &self.entries[self.require(id)?];
        if entry.moving {
            return Err(move_err(&nt_session::MoveError::InProgress));
        }
        let meta = entry
            .verified_metainfo()
            .ok_or_else(|| cmd_err(CommandErrorCode::Busy, "torrent metadata is pending"))?;
        let raw_indices: Vec<_> = indices.iter().copied().map(file_index).collect();
        if let Some(handle) = &entry.handle
            && !entry.awaiting_file_selection()
        {
            let handle = handle.clone();
            let indices = indices.to_vec();
            return Ok(Response::pending(async move {
                Ok(indices
                    .iter()
                    .copied()
                    .zip(
                        handle
                            .file_status(raw_indices)
                            .await
                            .map_err(priority_err)?,
                    )
                    .map(|(index, file)| {
                        file_status(index, file.size, file.downloaded, file.priority)
                    })
                    .collect())
            }));
        }
        indices
            .iter()
            .copied()
            .zip(raw_indices)
            .map(|(index, raw)| {
                let file = meta
                    .files
                    .get(raw)
                    .filter(|file| !file.pad && !file.is_symlink())
                    .ok_or_else(|| priority_err(nt_session::FilePriorityError::BadIndex))?;
                let priority = if let Some(offline) = &entry.offline_files {
                    offline
                        .selection
                        .file_priorities
                        .get(raw)
                        .copied()
                        .unwrap_or_default()
                } else {
                    let end = entry
                        .file_priorities
                        .partition_point(|&(file, _)| file <= index);
                    entry.file_priorities[..end]
                        .last()
                        .filter(|&&(file, _)| file == index)
                        .map_or_else(Default::default, |&(_, priority)| {
                            session_priority(priority)
                        })
                };
                Ok(file_status(index, file.length, 0, priority))
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Response::Ready)
    }

    fn file_table(
        &self,
        id: TorrentId,
        request: nt_session::FileTableRequest,
    ) -> Result<Response<nt_session::FileTable>, CommandError> {
        use nt_session::FileTable;

        let entry = &self.entries[self.find_or_error(id)?];
        if let Some(handle) = &entry.handle
            && !entry.awaiting_file_selection()
        {
            // Preparation can park the session actor before reporting back here.
            if matches!(
                entry.pending_remove,
                Some(
                    PendingRemove::Preparing { .. }
                        | PendingRemove::Publishing { actor_held: true }
                )
            ) {
                return Err(cmd_err(
                    CommandErrorCode::Busy,
                    "the torrent is being removed",
                ));
            }
            let handle = handle.clone();
            return Ok(Response::pending(async move {
                handle.file_table(request).await.map_err(stopped_err)
            }));
        }
        if let Some(files) = &entry.offline_files {
            return Ok(Response::Ready(
                files.selection.file_table(&files.meta, request),
            ));
        }
        let meta = entry
            .meta
            .clone()
            .or_else(|| entry.handle.as_ref()?.metainfo());
        let Some(meta) = meta else {
            return Ok(Response::Ready(FileTable::default()));
        };
        let mut overrides = None;
        Ok(Response::Ready(FileTable::from_metainfo(
            &meta,
            request,
            |index| {
                let overrides = overrides.get_or_insert_with(|| {
                    entry
                        .file_priorities
                        .iter()
                        .copied()
                        .collect::<BTreeMap<_, _>>()
                });
                overrides
                    .get(&FileIndex(index as u64))
                    .copied()
                    .map_or_else(Default::default, session_priority)
            },
        )))
    }

    /// Samples the requested detail tables. A torrent without a running handle (added paused or
    /// failed to start) shows its checkpoint or add-time priorities, zero file progress,
    /// and trackers listed as not contacted.
    async fn torrent_detail(
        &self,
        id: TorrentId,
        include: nt_api::command::DetailParts,
        max_files: usize,
    ) -> Result<(nt_api::snapshot::TorrentDetail, usize), CommandError> {
        self.prepare_detail(id, include, max_files)?.await
    }

    fn prepare_detail(
        &self,
        id: TorrentId,
        include: nt_api::command::DetailParts,
        max_files: usize,
    ) -> Result<Response<(nt_api::snapshot::TorrentDetail, usize)>, CommandError> {
        let entry = &self.entries[self.require(id)?];
        let preview = entry.awaiting_file_selection() && include.files;
        // A forwarded reply uses the engine context captured at admission, even
        // if a later command changes or removes this entry.
        let limits = entry.limits;
        let goals = self.seeding_goals_view(entry);
        let warning = entry.content.warning().cloned();
        let history = include.rate_history.then(|| entry.rate_history.snapshot());
        let symlinks = entry
            .last
            .as_ref()
            .map_or_else(SymlinkCounts::default, |stats| SymlinkCounts {
                created: stats.symlinks_created,
                skipped: stats.symlinks_skipped,
                errors: stats.symlink_errors,
            });
        let finish = move |data, count, stats: Option<TorrentStats>| {
            let symlinks = stats.as_ref().map_or(symlinks, |stats| SymlinkCounts {
                created: stats.symlinks_created,
                skipped: stats.symlinks_skipped,
                errors: stats.symlink_errors,
            });
            let mut detail = detail_snapshot(id, data, limits, goals, symlinks, warning.as_ref());
            detail.rate_history = history;
            (detail, count)
        };
        let Some(handle) = &entry.handle else {
            let (data, count) = offline_detail(entry, include, max_files);
            return Ok(Response::Ready(finish(data, count, None)));
        };
        let preview_files = preview.then(|| {
            offline_detail(
                entry,
                nt_api::command::DetailParts {
                    files: true,
                    ..Default::default()
                },
                max_files,
            )
        });
        if include.peers || include.trackers || include.pieces || (include.files && !preview) {
            let handle = handle.clone();
            return Ok(Response::pending(async move {
                let (mut data, mut count) = handle
                    .detail_with_file_limit(
                        nt_session::DetailInclude {
                            peers: include.peers,
                            trackers: include.trackers,
                            files: include.files && !preview,
                            pieces: include.pieces,
                        },
                        max_files,
                    )
                    .await
                    .map_err(stopped_err)?;
                if let Some((offline, total)) = preview_files {
                    data.files = offline.files;
                    count = total;
                }
                Ok(finish(data, count, Some(handle.stats())))
            }));
        }
        let (data, count) = preview_files.unwrap_or_default();
        Ok(Response::Ready(finish(data, count, Some(handle.stats()))))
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
                if !custom.inherit_ratio {
                    goals.ratio_milli = custom.ratio_milli.map(u64::from);
                }
                if !custom.inherit_time {
                    goals.seed_time_secs = custom.seed_time_secs;
                }
                goals.action_on_reach = custom.action_on_reach;
                goals.source = seeding_goals_source(custom.inherit_ratio, custom.inherit_time);
                return goals;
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
        goals.source = seeding_goals_source(ratio.is_none(), time.is_none());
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
        self.entries[i].require_settled_storage()?;
        if self.entries[i].handle.is_some() {
            return Ok(());
        }
        // The session may still be tearing the stopped torrent down.
        let mut tries = 0;
        loop {
            match self.entries[i]
                .start(&self.session, Arc::clone(&self.outputs), None)
                .await
            {
                Ok(()) => {
                    // Before any caller resumes the torrent, so it never runs with the goals
                    // the queue record still holds from an earlier override.
                    let entry = &self.entries[i];
                    if let Some(handle) = &entry.handle {
                        entry.restore_settings(&self.session, handle).await;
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
        self.entries[i].require_confirmed_selection()?;
        self.entries[i].require_settled_storage()?;
        if !self.entries[i].paused && self.entries[i].error.is_none() {
            return Ok(());
        }
        self.commit_entry(i, |stored| {
            stored.paused = false;
            stored.seeding_goal_reached = Some(false);
        })
        .await?;
        if let Err(error) = self.ensure_started(i).await {
            self.persist(ListSaveMode::Ordered).await;
            return Err(error);
        }
        // A torrent started from a resume record that says "paused" starts paused in the
        // session; resuming is idempotent either way.
        if let Some(h) = &self.entries[i].handle
            && let Err(error) = h.resume().await
        {
            self.entries[i].stop().await;
            self.persist(ListSaveMode::Ordered).await;
            return Err(stopped_err(error));
        }
        let entry = &mut self.entries[i];
        if entry.paused {
            entry.paused = false;
            entry.seeding_goal_reached = false;
            entry.cached_row = None;
        }
        Ok(())
    }

    async fn recheck(&mut self, i: usize) -> Result<(), CommandError> {
        self.entries[i].require_confirmed_selection()?;
        self.entries[i].require_settled_storage()?;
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

    /// Applies file priorities to the running torrent (starting it first if necessary).
    /// Confirmed magnets keep their selection in the library, including before their
    /// first check. Other torrents keep their selection in their resume record.
    /// Applies `files` in order (later entries win); every index is checked first when the
    /// file list is known, so a bad entry changes nothing.
    async fn set_file_priorities(
        &mut self,
        i: usize,
        files: &[(FileIndex, FilePriority)],
    ) -> Result<(), CommandError> {
        if self.entries[i].seed_only() {
            return Err(cmd_err(
                CommandErrorCode::InvalidState,
                "seed-only mode requires all payload files",
            ));
        }
        self.entries[i].require_confirmed_selection()?;
        // The session can defer priority changes until this actor settles the move.
        if self.entries[i].moving {
            return Err(move_err(&nt_session::MoveError::InProgress));
        }
        if let Some(meta) = &self.entries[i].meta
            && files
                .iter()
                .any(|&(file, _)| file_index(file) >= meta.files.len())
        {
            return Err(cmd_err(CommandErrorCode::InvalidInput, "no such file"));
        }
        let h = self.started_handle(i).await?;
        if !files.is_empty() {
            h.update_file_priorities(session_priorities(files))
                .await
                .map_err(priority_err)?;
            self.remember_file_priorities(i, files.iter().copied());
        }
        Ok(())
    }

    async fn edit_file_selection(
        &mut self,
        id: TorrentId,
        edits: Vec<nt_session::FileSelectionEdit>,
    ) -> Result<(), CommandError> {
        let i = self.require(id)?;
        if edits.is_empty() {
            return Ok(());
        }
        let entry = &self.entries[i];
        entry.require_confirmed_selection()?;
        if entry.moving {
            return Err(move_err(&nt_session::MoveError::InProgress));
        }
        let invalid_index =
            if entry.handle.is_none() && entry.meta.is_none() && entry.offline_files.is_none() {
                edits.iter().any(|edit| !edit.indices.is_empty())
            } else {
                let report_changes = entry.magnet_selection.is_confirmed();
                let handle = self.started_handle(i).await?;
                let result = handle
                    .edit_file_selection(edits, report_changes)
                    .await
                    .map_err(priority_err)?;
                if !result.changed.is_empty() {
                    self.remember_file_priorities(
                        i,
                        result.changed.into_iter().map(|(index, priority)| {
                            (FileIndex(index as u64), api_file_priority(priority))
                        }),
                    );
                }
                result.invalid_index
            };
        if invalid_index {
            return Err(cmd_err(
                CommandErrorCode::InvalidInput,
                "file index out of range",
            ));
        }
        Ok(())
    }

    fn remember_file_priorities(
        &mut self,
        i: usize,
        files: impl IntoIterator<Item = (FileIndex, FilePriority)>,
    ) {
        let entry = &mut self.entries[i];
        if entry.magnet_selection.is_confirmed() {
            let mut priorities: BTreeMap<_, _> = entry.file_priorities.drain(..).collect();
            priorities.extend(files);
            entry.file_priorities = priorities.into_iter().collect();
            self.list_dirty = true;
        }
    }

    fn require_pending_selection(&self, id: TorrentId) -> Result<usize, CommandError> {
        let i = self.require(id)?;
        if !self.entries[i].awaiting_file_selection() {
            return Err(priority_err(
                nt_session::FilePriorityError::NotAwaitingSelection,
            ));
        }
        Ok(i)
    }

    fn held_magnet_metainfo(&self, id: TorrentId) -> Result<Option<Arc<Metainfo>>, CommandError> {
        let entry = &self.entries[self.require_pending_selection(id)?];
        Ok(entry
            .meta
            .clone()
            .or_else(|| entry.handle.as_ref()?.metainfo()))
    }

    async fn confirm_file_selection(
        &mut self,
        i: usize,
        files: Vec<(FileIndex, FilePriority)>,
        paused: bool,
    ) -> Result<(), CommandError> {
        let entry = &self.entries[i];
        let handle = entry
            .handle
            .clone()
            .ok_or_else(|| priority_err(nt_session::FilePriorityError::Stopped))?;
        let meta = handle.metainfo();
        if !files.is_empty() {
            let meta = meta
                .as_ref()
                .ok_or_else(|| priority_err(nt_session::FilePriorityError::NoMetadata))?;
            validate_file_priorities(meta.files.len(), &files)?;
        }
        let prepared = handle
            .prepare_file_selection(session_priorities(&files), paused)
            .map_err(priority_err)?;
        let id = entry.id;
        let root = entry.storage_path().to_path_buf();
        let recorded = entry.output_root.as_ref().map(OutputRoot::from);
        let selection = if let Some(meta) = meta {
            let outputs = Arc::clone(&self.outputs);
            self.session
                .run_disk_maintenance(root.capacity(), move || {
                    Ok(outputs.claim_magnet(id, &meta, &root))
                })
                .await
                .map_err(|error| io_err(&error))??;
            MagnetSelection::Confirmed
        } else {
            MagnetSelection::ConfirmedUnresolved
        };
        let save = self
            .save_proposed_entry(i, |stored| {
                stored.magnet_selection = selection;
                stored.auto_confirm = false;
                stored.file_priorities.clone_from(&files);
                stored.paused = paused;
            })
            .await;
        if let ListCommit::Rejected(error) = save {
            if selection == MagnetSelection::Confirmed {
                self.outputs.register_unresolved(id, recorded);
            }
            return Err(error);
        }
        if selection == MagnetSelection::ConfirmedUnresolved {
            self.outputs.restore(
                id,
                recorded.clone(),
                recorded
                    .map(OutputPaths::whole_root)
                    .map(RestoredOutput::UnverifiedMagnet)
                    .ok_or_else(|| io::Error::other("cannot capture the save directory")),
                None,
            );
        }
        let entry = &mut self.entries[i];
        entry.magnet_selection = selection;
        entry.auto_confirm = false;
        self.auto_confirmation.ready.remove(&id);
        entry.file_priorities = sort_file_priorities(files);
        entry.paused = paused;
        entry.cached_row = None;
        if let Some(magnet) = &mut entry.magnet {
            magnet.select_only.clear();
        }
        if let Err(error) = prepared.apply().await {
            // The persisted selection already took effect. Expose a stopped handle as a
            // recoverable start error without restoring the hold.
            entry.stop().await;
            entry.error = Some(error.to_string());
            entry.cached_row = None;
        }
        save.into_result()
    }

    /// Keep the torrent and its output claim while a worker quiesces it and captures evidence.
    async fn begin_remove(
        &mut self,
        id: TorrentId,
        delete_files: bool,
        reply: oneshot::Sender<CommandResult>,
    ) {
        let i = match self.require(id) {
            Ok(i) => i,
            Err(error) => {
                self.publish_command_effects();
                let _ = reply.send(Err(error));
                return;
            }
        };
        if delete_files && self.entries[i].seed_only() {
            self.publish_command_effects();
            let _ = reply.send(Err(cmd_err(
                CommandErrorCode::InvalidState,
                "seed-only torrents cannot delete shared payload; remove without deleting files",
            )));
            return;
        }
        if self.entries[i].moving {
            self.defer_remove(id, delete_files, reply);
            self.publish_command_effects();
            return;
        }
        if delete_files && !self.entries[i].awaiting_file_selection() {
            self.outputs.freeze_removal(id);
            let preparation = removal::prepare(
                self.state_dir.clone(),
                Arc::clone(&self.session),
                Arc::clone(&self.outputs),
                &self.entries[i],
            );
            let task = self.removal_preparations.spawn(preparation).id();
            self.entries[i].pending_remove = Some(PendingRemove::Preparing { task, reply });
            self.publish_command_effects();
            return;
        }
        let result = self.publish_removal(i, None).await;
        self.publish_command_effects();
        let _ = reply.send(result);
    }

    async fn on_removal_prepared(
        &mut self,
        done: Result<(TaskId, removal::Preparation), JoinError>,
    ) {
        let (task, prepared) = match done {
            Ok(done) => done,
            Err(error) => (error.id(), Err(io_err(&io::Error::other(error)))),
        };
        let Some(i) = self.entries.iter().position(|entry| {
            matches!(entry.pending_remove, Some(PendingRemove::Preparing { task: id, .. }) if id == task)
        }) else {
            return;
        };
        let Some(PendingRemove::Preparing { reply, .. }) = self.entries[i].pending_remove.take()
        else {
            return;
        };
        let result = match prepared {
            Ok(prepared) => self.publish_removal(i, prepared).await,
            Err(error) => {
                self.outputs.set_removing(self.entries[i].id, false);
                Err(error)
            }
        };
        self.publish_command_effects();
        let _ = reply.send(result);
    }

    /// Publish the removal before detaching cleanup. After publication any failure is an alert.
    async fn publish_removal(
        &mut self,
        i: usize,
        prepared: Option<removal::Prepared>,
    ) -> CommandResult {
        if self.entries[i].seed_only() && prepared.is_some() {
            self.outputs.set_removing(self.entries[i].id, false);
            if let Some(removal::Prepared {
                held: Some(held), ..
            }) = prepared
            {
                held.restore().await;
            }
            self.entries[i].pending_remove = None;
            return Err(cmd_err(
                CommandErrorCode::InvalidState,
                "seed-only storage cannot delete shared payload",
            ));
        }
        let id = self.entries[i].id;
        let (prepared, held) = match prepared {
            Some(removal::Prepared { plan, held }) => (Some(plan), held),
            None => (None, None),
        };
        let delete_files = prepared.is_some();
        self.entries[i].pending_remove = Some(PendingRemove::Publishing {
            actor_held: held.is_some(),
        });
        // Once published, recovery can see the removal. Keep the claim and let the next
        // durable save release cleanup if the directory sync failed.
        let durability = match self
            .try_persist_list(ListSaveMode::Remove(id), prepared.as_ref())
            .await
        {
            Ok(ListSave::Durable) => None,
            Ok(ListSave::Published(error)) => {
                tracing::warn!("cannot sync the published torrent list: {error}");
                Some(
                    self.unsynced_removals
                        .get_or_insert_with(|| watch::channel(()).0)
                        .subscribe(),
                )
            }
            Err(error) => {
                self.outputs.set_removing(id, false);
                if let Some(held) = held {
                    held.restore().await;
                }
                self.entries[i].pending_remove = None;
                return Err(cmd_err(
                    CommandErrorCode::Io,
                    format!("cannot save the torrent list: {error}"),
                ));
            }
        };
        let held = held.map(nt_session::PreparedPayloadRemoval::commit);
        if let Some((record, _)) = &prepared {
            self.pending_deletes.push(record.clone());
        }
        self.outputs.set_removing(id, true);
        self.auto_confirmation.ready.remove(&id);
        let mut entry = self.entries.remove(i);
        if let Some(readers) = entry.readers.take() {
            readers.remove();
        }
        // Release the rings before handing the entry to the background remover.
        entry.rate_history = RateHistoryBuffer::default();
        let other_key = prepared
            .as_ref()
            .and_then(|(record, _)| record.other_key.clone())
            .or_else(|| {
                let meta = entry
                    .meta
                    .clone()
                    .or_else(|| entry.handle.as_ref()?.metainfo())?;
                meta.info_hash
                    .swarm_ids()
                    .map(|(_, hash)| hash.to_hex())
                    .find(|key| *key != entry.key)
            });
        let active_keys = self.entries.iter().map(|other| other.key.clone()).collect();
        self.removing.push(Removing {
            id,
            key: entry.key.clone(),
            other_key,
            save_path: entry.save_path.clone(),
            deleting_files: delete_files,
        });
        push_alert(&mut self.alerts, Alert::TorrentRemoved { id });
        let session = Arc::clone(&self.session);
        #[cfg(test)]
        let gate = self.removal_gate.clone();
        self.spawn_removal(id, false, async move {
            if let Some(mut durability) = durability {
                durability.changed().await.map_err(io::Error::other)?;
            }
            #[cfg(test)]
            if let Some(gate) = gate {
                // A closed gate makes the task panic (the test of a failing task).
                let _ = gate.acquire().await.expect("removal gate closed");
            }
            removal::run(&session, entry, prepared, active_keys, held).await
        });
        Ok(CommandOutcome::Accepted)
    }

    /// Replay one record at a time so restart cannot flood the disk queue.
    fn start_recovery(&mut self) {
        let Some(record) = self.recovery.pop_front() else {
            return;
        };
        let id = record.id;
        let active_keys: Vec<_> = self.entries.iter().map(|entry| entry.key.clone()).collect();
        let overlaps = active_keys.contains(&record.key);
        self.removing.push(Removing {
            id,
            key: record.key.clone(),
            other_key: record.other_key.clone(),
            save_path: record
                .roots
                .first()
                .map_or_else(PathBuf::new, |root| root.path.clone()),
            deleting_files: true,
        });
        let session = Arc::clone(&self.session);
        let dir = self.state_dir.clone();
        let outputs = Arc::clone(&self.outputs);
        let synced = Arc::clone(&self.recovery_synced);
        self.spawn_removal(id, true, async move {
            if overlaps {
                return Err(io::Error::other(
                    "pending deletion overlaps a restored torrent",
                ));
            }
            removal::recover(&session, dir, outputs, record, active_keys, synced).await
        });
    }

    fn spawn_removal(
        &self,
        id: TorrentId,
        recovery: bool,
        work: impl Future<Output = io::Result<()>> + Send + 'static,
    ) {
        let done = self.removals_tx.clone();
        let inner = tokio::spawn(work);
        // Also report a panic or cancellation, so shutdown does not wait for a lost task.
        tokio::spawn(async move {
            let result = match inner.await {
                Ok(result) => result,
                Err(err) => Err(io::Error::other(format!("the removal task failed: {err}"))),
            };
            let _ = done.send(RemovalDone {
                id,
                result,
                recovery,
            });
        });
    }

    /// Clears completed journal records promptly, sharing one save across ready completions.
    async fn on_removals_ready(&mut self, first: RemovalDone) {
        // Bound each turn so a burst of completions cannot keep the actor in this branch.
        const MAX_COMPLETIONS_PER_TURN: usize = 32;
        let mut needs_save = self.on_removal_done(first);
        for _ in 1..MAX_COMPLETIONS_PER_TURN {
            let Ok(done) = self.removals_rx.try_recv() else {
                break;
            };
            needs_save |= self.on_removal_done(done);
        }
        if needs_save {
            self.persist(ListSaveMode::RemovalJournal).await;
        }
    }

    /// Returns whether a successfully cleaned deletion still needs to be cleared durably.
    fn on_removal_done(&mut self, done: RemovalDone) -> bool {
        self.removing.retain(|r| r.id != done.id);
        let pending = self
            .pending_deletes
            .iter()
            .position(|record| record.id == done.id);
        let needs_save = match (pending, done.result) {
            (Some(i), Ok(())) => {
                self.completed_deletes
                    .push(self.pending_deletes.swap_remove(i));
                self.list_dirty = true;
                true
            }
            (None, Ok(())) => {
                self.outputs.release(done.id);
                false
            }
            (pending, Err(error)) => {
                if pending.is_none() {
                    self.outputs.release(done.id);
                }
                self.report_removal_error(done.id, &error);
                false
            }
        };
        if done.recovery {
            self.start_recovery();
        }
        needs_save
    }

    fn report_removal_error(&mut self, id: TorrentId, error: &io::Error) {
        tracing::warn!("removing torrent {} did not complete: {error}", id.0);
        push_alert(
            &mut self.alerts,
            Alert::TorrentError {
                id,
                code: io_err(error).code,
            },
        );
    }

    /// Waits for the background removals, up to `limit`, so a stopping engine does not leave
    /// files half-deleted. A removal still running after that is left running in the background
    /// until the engine is dropped (it is not aborted mid-delete).
    async fn finish_removals(&mut self, limit: Duration) {
        let deadline = tokio::time::Instant::now() + limit;
        while !self.removing.is_empty() {
            match tokio::time::timeout_at(deadline, self.removals_rx.recv()).await {
                Ok(Some(d)) => {
                    self.on_removal_done(d);
                }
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
        self.entries[i].pending_remove = Some(PendingRemove::AfterMove {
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
        // Keep the command reply here until the move is staged or rejected.
        let origin = MoveOrigin::User { reply };
        if let Err((origin, error)) = self
            .begin_move_with_recovery(id, save_path, save_scope, origin, false)
            .await
        {
            self.publish_command_effects();
            origin.reply(Err(error));
        }
    }

    async fn begin_move_with_recovery(
        &mut self,
        id: TorrentId,
        save_path: PathBuf,
        save_scope: Option<SavePathScope>,
        origin: MoveOrigin,
        recovering: bool,
    ) -> Result<(), (MoveOrigin, CommandError)> {
        let completion_move = matches!(origin, MoveOrigin::Completion);
        let started = async {
            let i = self.require(id)?;
            if self.entries[i].seed_only() {
                return Err(cmd_err(
                    CommandErrorCode::InvalidState,
                    "seed-only torrents cannot move shared payload",
                ));
            }
            self.entries[i].require_confirmed_selection()?;
            if self.entries[i].moving {
                return Err(move_err(&nt_session::MoveError::InProgress));
            }
            if !recovering {
                self.entries[i].require_settled_storage()?;
            }
            if save_path.as_os_str().is_empty() {
                return Err(cmd_err(
                    CommandErrorCode::InvalidInput,
                    "no download folder given",
                ));
            }
            let (output_root, pinned) = if completion_move {
                let target = &self.entries[i]
                    .completion
                    .as_ref()
                    .ok_or_else(|| cmd_err(CommandErrorCode::InvalidState, UNSETTLED_MOVE))?
                    .target;
                (
                    target.output_root.clone(),
                    Some((target.volume.clone(), target.create_missing)),
                )
            } else if recovering {
                (
                    self.entries[i]
                        .interrupted_move_root
                        .clone()
                        .filter(|root| {
                            save_scope.as_ref().is_none_or(|scope| {
                                scope.allowed_root == root.allowed_root
                                    && scope.resolved_path == root.path
                            })
                        })
                        .ok_or_else(|| cmd_err(CommandErrorCode::InvalidState, UNSETTLED_MOVE))?,
                    None,
                )
            } else {
                (
                    capture_output_root(&save_path, save_scope.as_ref())
                        .await
                        .map_err(|error| io_err(&error))?,
                    None,
                )
            };
            let outputs = Arc::clone(&self.outputs);
            let target = OutputRoot::from(&output_root);
            let before_metadata = self
                .session
                .run_disk_maintenance(target.heap_bytes(), move || {
                    Ok(outputs.begin_move(id, target))
                })
                .await
                .map_err(|error| io_err(&error))??;
            Ok((i, before_metadata, output_root, pinned))
        }
        .await;
        let (i, before_metadata, output_root, pinned) = match started {
            Ok(started) => started,
            Err(error) => return Err((origin, error)),
        };
        if recovering && let Err(error) = self.start_move_recovery_handle(i).await {
            self.outputs.finish_move(id, false, false);
            return Err((origin, error));
        }
        if self.entries[i].handle.is_none()
            && self.entries[i].meta.is_some()
            && let Err(error) = self.started_handle(i).await
        {
            self.outputs.finish_move(id, false, false);
            return Err((origin, error));
        }
        let Some(h) = self.entries[i].handle.clone() else {
            if completion_move {
                self.outputs.finish_move(id, false, false);
                return Err((origin, move_err(&nt_session::MoveError::Stopped)));
            }
            // With no running magnet handle this only changes the path. Remember the
            // selection, but discard verification and the goal stop tied to the old root.
            let root_changed = self.entries[i].storage_path() != output_root.path;
            let binding = if root_changed {
                match capture_save_location(&output_root, save_scope.is_some()).await {
                    Ok(binding) => Some(binding),
                    Err(error) => {
                        self.outputs.finish_move(id, false, false);
                        return Err((origin, io_err(&error)));
                    }
                }
            } else {
                None
            };
            let save = self
                .save_proposed_entry(i, |stored| {
                    if let Some((volume, create_missing)) = &binding {
                        stored.verified_bytes = 0;
                        if let Some(selection) = &mut stored.selection {
                            selection.wanted_verified_bytes = 0;
                        }
                        stored.seeding_goal_reached = Some(false);
                        stored.save_volume = Some(volume.clone());
                        stored.create_save_root = *create_missing;
                    }
                    stored.save_path.clone_from(&save_path);
                    stored.save_scope.clone_from(&save_scope);
                    stored.output_root = Some(output_root.clone());
                    stored.completion = None;
                })
                .await;
            self.outputs.finish_move(id, save.keeps_proposal(), false);
            if save.keeps_proposal() {
                let entry = &mut self.entries[i];
                if let Some((volume, create_missing)) = binding {
                    entry.last = None;
                    entry.verified_bytes = 0;
                    if let Some(selection) = &mut entry.selection {
                        selection.wanted_verified_bytes = 0;
                    }
                    entry.seeding_goal_reached = false;
                    entry.save_volume = Some(volume);
                    entry.create_save_root = create_missing;
                }
                entry.cached_row = None;
                entry.save_path = save_path;
                entry.save_scope = save_scope;
                entry.output_root = Some(output_root);
                entry.completion = None;
            }
            self.publish_command_effects();
            origin.reply(save.into_result().map(|()| CommandOutcome::Accepted));
            return Ok(());
        };
        if completion_move && !recovering {
            // The marker must reach stable storage before the session can touch payload.
            if let Err(error) = self
                .save_proposed_entry_in_mode(i, ListSaveMode::MoveJournal, |stored| {
                    if let Some(target) = &mut stored.completion {
                        target.started = true;
                    }
                })
                .await
                .into_result()
            {
                self.outputs.finish_move(id, false, false);
                return Err((origin, error));
            }
            if let Some(completion) = &mut self.entries[i].completion {
                completion.target.started = true;
            }
        }
        if !completion_move && !recovering {
            // A manual move mutates payload with no completion write-ahead marker. Persist
            // the two-root intent first so a crash leaves the destination known and both
            // roots reserved on restart, instead of orphaning the already-moved files.
            let interrupted = InterruptedMove {
                save_path: save_path.clone(),
                save_scope: save_scope.clone(),
                off_length_copies: BTreeMap::new(),
            };
            let intent_root = output_root.clone();
            let stored_interrupted = interrupted.clone();
            let stored_root = intent_root.clone();
            let commit = self
                .save_proposed_entry_in_mode(i, ListSaveMode::MoveJournal, move |stored| {
                    stored.interrupted_move_root = Some(stored_root);
                    stored.interrupted_move = Some(stored_interrupted);
                })
                .await;
            match commit {
                ListCommit::Durable => {
                    self.entries[i].interrupted_move_root = Some(intent_root);
                    self.entries[i].interrupted_move = Some(interrupted);
                }
                ListCommit::Rejected(error) => {
                    // Nothing reached disk; the move must not touch payload.
                    self.outputs.finish_move(id, false, false);
                    return Err((origin, error));
                }
                ListCommit::Published(error) => {
                    // The intent is visible on disk even though its directory sync failed
                    // (and republishing the old list failed too). Keep the in-memory intent
                    // and both root claims so a crash recovers from the disk-visible intent;
                    // report the sync failure to the caller.
                    self.entries[i].interrupted_move_root = Some(intent_root);
                    self.entries[i].interrupted_move = Some(interrupted);
                    self.outputs.finish_move(id, false, true);
                    return Err((origin, error));
                }
            }
        }
        self.entries[i].moving = true;
        self.entries[i].cached_row = None;
        let done = self.moves_tx.clone();
        let slots = Arc::clone(&self.relocation_slots);
        let old_root = self.entries[i].output_root.clone();
        let recovery = self.relocation_recovery(i, &output_root, &save_path, save_scope.as_ref());
        tokio::spawn(async move {
            let prepared = match slots.acquire().await {
                Ok(_slot) => {
                    move_recovery::prepare(
                        h,
                        &output_root.path,
                        save_scope.as_ref().map(|scope| scope.allowed_root.clone()),
                        before_metadata,
                        recovery,
                        recovering,
                        pinned,
                    )
                    .await
                }
                Err(_) => Err(nt_session::MoveError::Stopped),
            };
            let stage = match prepared {
                Ok(pending) => MoveStage::Prepared(pending),
                Err(error) => MoveStage::Finished {
                    result: Err(error),
                    save: None,
                },
            };
            let _ = done.send(MoveEvent::Done(Box::new(MoveDone {
                id,
                save_path,
                save_scope,
                output_root: Some(output_root),
                old_root,
                recovering,
                stage,
                origin,
            })));
        });
        self.publish_command_effects();
        Ok(())
    }

    /// Keep both claims and defer any waiting removal until the move settles.
    async fn on_move_done(&mut self, event: MoveEvent) {
        let d = match event {
            MoveEvent::RelocationEvidence {
                id,
                target,
                index,
                identity,
                len,
                reply,
            } => {
                let result = self
                    .record_relocation_evidence(id, *target, index, identity, len)
                    .await;
                let _ = reply.send(result);
                return;
            }
            MoveEvent::Done(done) => *done,
        };
        use nt_session::MoveError as M;
        let id = d.id;
        let Some(i) = self.find(id) else {
            d.origin.reply(Err(cmd_err(
                CommandErrorCode::NotFound,
                format!("no torrent {}", id.0),
            )));
            return;
        };
        let completion_move = matches!(d.origin, MoveOrigin::Completion);
        let (move_result, save) = match d.stage {
            MoveStage::Prepared(pending) => {
                let binding = pending.destination_binding();
                let mode = if completion_move {
                    ListSaveMode::MoveJournal
                } else {
                    ListSaveMode::Ordered
                };
                let save = self
                    .save_proposed_entry_in_mode(i, mode, |stored| {
                        stored.save_path.clone_from(&d.save_path);
                        stored.save_scope.clone_from(&d.save_scope);
                        stored.output_root.clone_from(&d.output_root);
                        stored.interrupted_move_root = None;
                        stored.interrupted_move = None;
                        stored.completion = None;
                        if let Some((volume, create_missing)) = binding {
                            stored.save_volume = Some(volume.clone());
                            stored.create_save_root = *create_missing;
                        }
                    })
                    .await;
                let keep_destination = save.keeps_proposal();
                if keep_destination {
                    let entry = &mut self.entries[i];
                    entry.save_path.clone_from(&d.save_path);
                    entry.save_scope.clone_from(&d.save_scope);
                    entry.output_root.clone_from(&d.output_root);
                    entry.interrupted_move_root = None;
                    entry.interrupted_move = None;
                    entry.completion = None;
                    if let Some((volume, create_missing)) = binding {
                        entry.save_volume = Some(volume.clone());
                        entry.create_save_root = *create_missing;
                    }
                    entry.cached_row = None;
                }
                let completion = pending.finish(keep_destination);
                if keep_destination && completion_move {
                    // Payload is at the committed path. Publish both row fields
                    // together while the session verifies and checkpoints it.
                    self.publish_command_effects();
                }
                let tx = self.moves_tx.clone();
                tokio::spawn(async move {
                    let _ = tx.send(MoveEvent::Done(Box::new(MoveDone {
                        stage: MoveStage::Finished {
                            result: completion.await,
                            save: Some(save),
                        },
                        ..d
                    })));
                });
                return;
            }
            MoveStage::Finished { result, save } => (result, save),
        };
        self.entries[i].moving = false;
        self.entries[i].cached_row = None;
        let uncertain = matches!(move_result, Err(M::Inconsistent { .. } | M::Stopped));
        let keep_destination = save.as_ref().is_some_and(ListCommit::keeps_proposal);
        self.outputs
            .finish_move(id, keep_destination && !uncertain, uncertain);
        if uncertain {
            let entry = &mut self.entries[i];
            if self.outputs.layout(id).is_some() {
                entry.interrupted_move_root = if keep_destination {
                    d.old_root
                } else {
                    d.output_root
                }
                .filter(|root| {
                    entry
                        .output_root
                        .as_ref()
                        .is_none_or(|primary| root.path != primary.path)
                });
            }
            if completion_move && matches!(move_result, Err(M::Inconsistent { .. })) {
                // Keep both deletion roots and enter the existing terminal move error path.
                entry.completion = None;
                entry.interrupted_move = None;
            }
            if entry.interrupted_move_root.is_some() {
                // Save even if no removal is waiting, or if its preparation fails.
                self.persist(ListSaveMode::Ordered).await;
            }
        } else if completion_move && !d.recovering && !keep_destination {
            // This attempt rolled back to the original, unsplit source. Clear both the
            // marker and any copy evidence before a removal or a later retry.
            let entry = &mut self.entries[i];
            if let Some(completion) = &mut entry.completion {
                completion.target.started = false;
            }
            entry.interrupted_move = None;
            entry.interrupted_move_root = None;
            self.persist(ListSaveMode::Ordered).await;
        } else if !d.recovering && self.entries[i].interrupted_move.take().is_some() {
            self.entries[i].interrupted_move_root = None;
            self.persist(ListSaveMode::Ordered).await;
        }
        if d.recovering && (!completion_move || keep_destination && !uncertain) {
            self.finish_move_recovery(i, keep_destination && !uncertain, &move_result)
                .await;
        }
        if matches!(move_result, Err(M::Stopped))
            || (completion_move && d.recovering && !keep_destination)
        {
            self.entries[i].stop().await;
        }
        if let Err(error @ M::Inconsistent { .. }) = &move_result {
            self.entries[i].error = Some(error.to_string());
        }
        let result = if let Some(Err(error)) = save.map(ListCommit::into_result) {
            if let Err(settlement) = &move_result
                && !matches!(settlement, M::NotRecorded)
            {
                push_alert(
                    &mut self.alerts,
                    Alert::TorrentError {
                        id,
                        code: error.code,
                    },
                );
                let action = if keep_destination {
                    "finish the move"
                } else {
                    "move the files back"
                };
                Err(cmd_err(
                    error.code,
                    format!("{}; cannot {action}: {settlement}", error.message),
                ))
            } else {
                Err(error)
            }
        } else {
            match &move_result {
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
                    let err = move_err(e);
                    push_alert(&mut self.alerts, Alert::TorrentError { id, code: err.code });
                    Err(err)
                }
            }
        };
        if completion_move && let Err(error) = &result {
            if uncertain && let Some(completion) = &mut self.entries[i].completion {
                completion.recovering = true;
            }
            self.entries[i].completion_failed(tokio::time::Instant::now(), error.message.clone());
        }
        if let Some(PendingRemove::AfterMove {
            delete_files,
            reply,
        }) = self.entries[i].pending_remove.take()
        {
            self.begin_remove(id, delete_files, reply).await;
        } else {
            self.publish_command_effects();
        }
        d.origin.reply(result);
    }

    fn check_new(&self, key: &str, save_path: &Path, is_magnet: bool) -> Result<(), CommandError> {
        if save_path.as_os_str().is_empty() {
            return Err(cmd_err(
                CommandErrorCode::InvalidInput,
                "no download folder given",
            ));
        }
        if let Some(existing) = self.entries.iter().find(|e| e.key == key) {
            return Err(CommandError {
                existing_id: Some(existing.id),
                ..cmd_err(CommandErrorCode::Duplicate, "torrent already added")
            });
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
        if self.removing.iter().any(|r| {
            r.key == key
                || r.other_key.as_deref() == Some(key)
                || (is_magnet && r.deleting_files && r.save_path == save_path)
        }) || self
            .pending_deletes
            .iter()
            .chain(&self.completed_deletes)
            .any(|record| {
                record.matches_key(key)
                    || (is_magnet && record.roots.iter().any(|root| root.path == save_path))
            })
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
        root_name: Option<String>,
        path_mappings: Vec<(String, String)>,
        settings: AddSettings,
    ) -> CommandResult {
        self.add_torrent_with_access(source, root_name, path_mappings, settings, false)
            .await
    }

    async fn add_torrent_with_access(
        &mut self,
        source: MetainfoSource,
        root_name: Option<String>,
        path_mappings: Vec<(String, String)>,
        settings: AddSettings,
        seed_only: bool,
    ) -> CommandResult {
        let AddSettings {
            save_path,
            save_scope,
            incomplete,
            paused,
            preallocation,
            file_priorities,
            labels,
        } = settings;
        let labels = normalize_labels(labels)?;
        let (bytes, meta, content) = self
            .wait_with_queries(load_torrent(
                source,
                root_name.clone(),
                path_mappings.clone(),
                TorrentContent::New,
            ))
            .await?;
        validate_file_priorities(meta.files.len(), &file_priorities)?;
        let meta = Arc::new(meta);
        let key = meta.info_hash.wire_id().to_hex();
        self.check_new(&key, &save_path, false)?;
        let (location, completion) = self
            .wait_with_queries(completion::add_location(
                save_path,
                save_scope,
                incomplete,
                Some(&meta),
            ))
            .await?;
        let StoredCompletion {
            path: save_path,
            scope: save_scope,
            output_root,
            volume: save_volume,
            create_missing: create_save_root,
            ..
        } = location;
        if seed_only && create_save_root {
            return Err(cmd_err(
                CommandErrorCode::InvalidInput,
                "seed-only mode requires an existing download directory",
            ));
        }
        let stopped = if paused && !seed_only {
            let meta = Arc::clone(&meta);
            let root = output_root.path.clone();
            let session = Arc::clone(&self.session);
            let priorities = session_priorities(&file_priorities);
            let work = blocking(move || {
                Ok(session
                    .stopped_selection(&meta, &root, &[], &priorities)
                    .map(|selection| (meta, selection)))
            });
            self.wait_with_queries(work)
                .await
                .map_err(|error| add_err(&AddTorrentError::Output(error)))?
        } else {
            None
        };
        let id = self.new_id()?;
        self.insert_output_with_access(id, &meta, &output_root, seed_only)
            .await?;
        let keep = blocking({
            let dir = self.state_dir.join(TORRENT_DIR);
            let key = key.clone();
            move || keep_metainfo(&dir, &key, id, &bytes)
        });
        let (file, created) = match self.wait_with_queries(keep).await {
            Ok(kept) => kept,
            Err(e) => {
                self.outputs.release(id);
                return Err(io_err(&e));
            }
        };
        let created_copy = created.then(|| file.clone());
        let mut e = Entry {
            id,
            key,
            source: if seed_only {
                StoredSource::Seed {
                    path: file,
                    root_name,
                    path_mappings,
                }
            } else {
                StoredSource::File {
                    path: file,
                    root_name,
                    path_mappings,
                }
            },
            magnet: None,
            content_size: Some(meta.content_length()),
            meta: Some(meta),
            content,
            save_path,
            save_scope,
            output_root: Some(output_root),
            interrupted_move_root: None,
            interrupted_move: None,
            completion,
            save_volume: Some(save_volume),
            create_save_root,
            paused,
            preallocation,
            file_priorities: sort_file_priorities(file_priorities),
            magnet_selection: MagnetSelection::Default,
            auto_confirm: false,
            auto_confirmation_queued: false,
            offline_files: None,
            handle: None,
            observer: None,
            cached_row: None,
            tracker_issues: Vec::new(),
            tracker_revision: TrackerRevision(RandomState::new().hash_one(id)),
            tracker_override: None,
            limits: Limits::default(),
            seeding_override: None,
            sequential: false,
            sequential_override: None,
            last: None,
            rate_history: RateHistoryBuffer::default(),
            verified_bytes: 0,
            selection: None,
            seeding_goal_reached: false,
            totals: StoredTotals::default(),
            labels,
            error: None,
            moving: false,
            pending_remove: None,
            readers: None,
        };
        e.remember_stopped_selection(stopped);
        self.add_entry(e, created_copy).await
    }

    async fn add_magnet(
        &mut self,
        uri: String,
        awaiting_file_selection: bool,
        auto_confirm: bool,
        settings: AddSettings,
    ) -> CommandResult {
        let AddSettings {
            save_path,
            save_scope,
            incomplete,
            paused,
            preallocation,
            file_priorities,
            labels,
        } = settings;
        let labels = normalize_labels(labels)?;
        let magnet = Magnet::parse(uri.trim()).map_err(|e| {
            cmd_err(
                CommandErrorCode::InvalidInput,
                format!("not a valid magnet link: {e}"),
            )
        })?;
        let key = magnet.info_hash.wire_id().to_hex();
        let initial_path = incomplete.as_ref().map_or(&save_path, |(path, _)| path);
        self.check_new(&key, initial_path, true)?;
        let (location, completion) = self
            .wait_with_queries(completion::add_location(
                save_path, save_scope, incomplete, None,
            ))
            .await?;
        let StoredCompletion {
            path: save_path,
            scope: save_scope,
            output_root,
            volume: save_volume,
            create_missing: create_save_root,
            ..
        } = location;
        let (cached, stopped, file_priorities) = if awaiting_file_selection {
            if !file_priorities.is_empty() {
                return Err(cmd_err(
                    CommandErrorCode::InvalidInput,
                    "set file priorities when confirming the selection",
                ));
            }
            (None, None, file_priorities)
        } else {
            let work = blocking({
                let session = Arc::clone(&self.session);
                let magnet = magnet.clone();
                let root = output_root.path.clone();
                move || {
                    let mut stopped = None;
                    let cached = session.cached_magnet_metainfo(&magnet).map(|meta| {
                        validate_file_priorities(meta.files.len(), &file_priorities)?;
                        let meta = Arc::new(meta);
                        if paused {
                            stopped = session
                                .stopped_selection(
                                    &meta,
                                    &root,
                                    &magnet.select_only,
                                    &session_priorities(&file_priorities),
                                )
                                .map(|selection| (Arc::clone(&meta), selection));
                        }
                        let mut content = TorrentContent::New;
                        content.check(&meta);
                        Ok((meta, content))
                    });
                    Ok(cached
                        .transpose()
                        .map(|cached| (cached, stopped, file_priorities)))
                }
            });
            self.wait_with_queries(work)
                .await
                .map_err(|e| io_err(&e))??
        };
        let id = self.new_id()?;
        let (content, content_size) = if let Some((meta, content)) = cached {
            self.insert_output(id, &meta, &output_root).await?;
            (content, Some(meta.content_length()))
        } else {
            self.outputs
                .register_unresolved(id, Some(OutputRoot::from(&output_root)));
            (TorrentContent::New, None)
        };
        let mut e = Entry {
            id,
            key,
            source: StoredSource::Magnet {
                uri: uri.trim().to_owned(),
            },
            magnet: Some(magnet),
            meta: None,
            content_size,
            content,
            save_path,
            save_scope,
            output_root: Some(output_root),
            interrupted_move_root: None,
            interrupted_move: None,
            completion,
            save_volume: Some(save_volume),
            create_save_root,
            paused,
            preallocation,
            file_priorities: sort_file_priorities(file_priorities),
            magnet_selection: if awaiting_file_selection {
                MagnetSelection::Awaiting
            } else {
                MagnetSelection::Default
            },
            auto_confirm,
            auto_confirmation_queued: false,
            offline_files: None,
            handle: None,
            observer: None,
            cached_row: None,
            tracker_issues: Vec::new(),
            tracker_revision: TrackerRevision(RandomState::new().hash_one(id)),
            tracker_override: None,
            limits: Limits::default(),
            seeding_override: None,
            sequential: false,
            sequential_override: None,
            last: None,
            rate_history: RateHistoryBuffer::default(),
            verified_bytes: 0,
            selection: None,
            seeding_goal_reached: false,
            totals: StoredTotals::default(),
            labels,
            error: None,
            moving: false,
            pending_remove: None,
            readers: None,
        };
        e.remember_stopped_selection(stopped);
        self.add_entry(e, None).await
    }

    async fn insert_output(
        &mut self,
        id: TorrentId,
        meta: &Arc<Metainfo>,
        root: &DeleteRoot,
    ) -> Result<(), CommandError> {
        self.insert_output_with_access(id, meta, root, false).await
    }

    async fn insert_output_with_access(
        &mut self,
        id: TorrentId,
        meta: &Arc<Metainfo>,
        root: &DeleteRoot,
        seed_only: bool,
    ) -> Result<(), CommandError> {
        let outputs = Arc::clone(&self.outputs);
        let root = OutputRoot::from(root);
        let meta = Arc::clone(meta);
        if !self.removal_preparations.is_empty() {
            // A conflicting add can be rejected while removal waits for a disk worker.
            let work = blocking({
                let root = root.clone();
                let meta = Arc::clone(&meta);
                let outputs = Arc::clone(&outputs);
                move || {
                    let output = OutputPaths::for_metainfo(&meta, root)?;
                    Ok(outputs.check_removing_overlap(&output))
                }
            });
            self.wait_with_queries(work)
                .await
                .map_err(|error| io_err(&error))??;
        }
        let session = Arc::clone(&self.session);
        self.wait_with_queries(session.run_disk_maintenance(root.heap_bytes(), move || {
            let result = OutputPaths::for_metainfo(&meta, root)
                .map_err(|error| io_err(&error))
                .and_then(|output| outputs.insert_with_access(id, output, seed_only));
            Ok(result)
        }))
        .await
        .map_err(|error| io_err(&error))?
    }

    async fn add_entry(
        &mut self,
        mut entry: Entry,
        created_copy: Option<PathBuf>,
    ) -> CommandResult {
        let id = entry.id;
        let info_hash = entry.meta.as_ref().map(|meta| meta.info_hash);
        let magnet = entry.magnet.clone();
        let session = Arc::clone(&self.session);
        let read_added_at = blocking(move || {
            let hash = info_hash.or_else(|| {
                let magnet = magnet.as_ref()?;
                Some(
                    session
                        .cached_magnet_metainfo(magnet)
                        .map_or(magnet.info_hash, |meta| meta.info_hash),
                )
            });
            Ok(hash.and_then(|hash| session.saved_added_at(hash)))
        });
        let saved_added_at = self
            .wait_with_queries(read_added_at)
            .await
            .unwrap_or_default();
        entry
            .totals
            .added_at
            .get_or_insert_with(|| saved_added_at.unwrap_or_else(crate::create::unix_now));
        let add = async {
            let start = if entry.paused && !entry.awaiting_file_selection() {
                None
            } else {
                let (start, ready) = oneshot::channel();
                let session = Arc::clone(&self.session);
                let outputs = Arc::clone(&self.outputs);
                self.wait_with_queries(entry.start(&session, outputs, Some(ready)))
                    .await
                    .map_err(|error| add_err(&error))?;
                Some(start)
            };
            let stored = entry.stored();
            let result = self
                .save_proposed_list_in_mode(ListSaveMode::Add, |state| state.torrents.push(stored))
                .await;
            if let ListCommit::Rejected(error) = result {
                // Stop while the gate is still closed so no payload or checkpoint is written.
                if let Some(handle) = &entry.handle {
                    self.wait_with_queries(handle.shutdown()).await;
                }
                return Err(error);
            }
            if let Some(start) = start {
                let (ready, registered) = oneshot::channel();
                let _ = start.send(ready);
                let _ = self.wait_with_queries(registered).await;
            }
            Ok(result)
        }
        .await;
        match add {
            Ok(result) => {
                self.entries.push(entry);
                if let ListCommit::Published(mut error) = result {
                    error
                        .message
                        .push_str(". The torrent remains in the library");
                    return Err(error);
                }
                Ok(CommandOutcome::Added { id })
            }
            Err(error) => {
                self.outputs.release(id);
                if let Some(path) = created_copy {
                    let _ = self
                        .wait_with_queries(blocking(move || std::fs::remove_file(path)))
                        .await;
                }
                Err(error)
            }
        }
    }

    async fn replace_trackers(
        &mut self,
        id: TorrentId,
        tiers: Vec<Vec<String>>,
        if_current: Option<TrackerRevision>,
    ) -> Result<(), CommandError> {
        let i = self.require(id)?;
        nt_session::validate_tracker_tiers(&tiers)
            .map_err(|error| cmd_err(CommandErrorCode::InvalidInput, error))?;
        let entry = &self.entries[i];
        if if_current.is_some_and(|expected| expected != entry.tracker_revision) {
            return Err(cmd_err(
                CommandErrorCode::InvalidState,
                "the tracker list has changed",
            ));
        }
        let saved = if entry.tracker_override.as_ref() == Some(&tiers) {
            Ok(())
        } else {
            let changed = !entry.tracker_tiers_match(&tiers);
            let commit = self
                .save_proposed_entry(i, |stored| stored.tracker_override = Some(tiers.clone()))
                .await;
            if !commit.keeps_proposal() {
                return commit.into_result();
            }
            let entry = &mut self.entries[i];
            entry.tracker_override = Some(tiers.clone());
            if changed {
                entry.tracker_revision = entry.tracker_revision.next();
            }
            commit.into_result()
        };
        // The live actor owns edit confirmation, including retries of saved tiers.
        let entry = &mut self.entries[i];
        if let Some(handle) = &entry.handle {
            handle.replace_trackers(tiers).await.map_err(|error| {
                use nt_session::TrackerEditError as E;
                let code = match error {
                    E::InvalidInput(_) => CommandErrorCode::InvalidInput,
                    E::Busy => CommandErrorCode::Busy,
                    E::Stopped => CommandErrorCode::InvalidState,
                };
                cmd_err(code, error.to_string())
            })?;
            entry.update_tracker_issues(handle.tracker_issues());
        }
        saved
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
        let tiers = (e.tracker_override.is_some() || e.magnet.is_some()).then(|| e.tracker_tiers());
        blocking(move || {
            let bytes = match source {
                StoredSource::File { path, .. } | StoredSource::Seed { path, .. } => {
                    let original = std::fs::read(path)?;
                    if let Some(tiers) = tiers {
                        replace_torrent_trackers(&original, &tiers).map_err(io::Error::other)?
                    } else {
                        original
                    }
                }
                StoredSource::Magnet { .. } => {
                    torrent_file_bytes(&meta, &tiers.unwrap_or_default(), &meta.url_list)
                }
            };
            write_atomic(&path, &bytes)
        })
        .await
        .map_err(|e| io_err(&e))
    }

    async fn persist(&mut self, mode: ListSaveMode) {
        if let Err(e) = self.try_persist(mode).await {
            tracing::warn!("cannot save the torrent list: {e}");
        }
    }

    /// Saves the torrent list. A failure leaves `list_dirty` set, and the tick saves again.
    async fn try_persist(&mut self, mode: ListSaveMode) -> io::Result<()> {
        match self.try_persist_list(mode, None).await? {
            ListSave::Durable => Ok(()),
            ListSave::Published(error) => Err(error),
        }
    }

    async fn try_persist_list(
        &mut self,
        mode: ListSaveMode,
        deletion: Option<&(StoredDelete, Arc<Metainfo>)>,
    ) -> io::Result<ListSave> {
        let mut state = self.stored_state();
        if let ListSaveMode::Remove(id) = mode {
            state.torrents.retain(|entry| entry.id != id);
        }
        if let Some((record, _)) = deletion {
            state.pending_deletes.push(record.clone());
        }
        let deletion_metadata = deletion.map(|(record, meta)| {
            (
                record.metadata_path(&self.state_dir),
                record.info_dictionary.then(|| Arc::clone(meta)),
            )
        });
        self.save_list(state, deletion_metadata, mode).await
    }

    fn stored_state(&self) -> StoredState {
        StoredState {
            seed_time_migrated: self.seed_time_migrated,
            next_id: self.next_id,
            seeding_goals: self.session_seeding_goals,
            torrents: self.entries.iter().map(Entry::stored).collect(),
            pending_deletes: self.pending_deletes.clone(),
            ..StoredState::default()
        }
    }

    /// Commits a proposed change without exposing it through the actor's current state.
    async fn commit_list(
        &mut self,
        edit: impl FnOnce(&mut StoredState),
    ) -> Result<(), CommandError> {
        self.save_proposed_list(edit).await.into_result()
    }

    async fn save_proposed_list(&mut self, edit: impl FnOnce(&mut StoredState)) -> ListCommit {
        self.save_proposed_list_in_mode(ListSaveMode::Ordered, edit)
            .await
    }

    async fn save_proposed_list_in_mode(
        &mut self,
        mode: ListSaveMode,
        edit: impl FnOnce(&mut StoredState),
    ) -> ListCommit {
        let mut state = self.stored_state();
        edit(&mut state);
        let error = match self.save_list(state, None, mode).await {
            Ok(ListSave::Durable) => return ListCommit::Durable,
            Ok(ListSave::Published(error)) => {
                // Republish the previous list immediately. A failure before rename
                // leaves the proposed list visible, so retry once before giving up.
                if self.try_persist_list(mode, None).await.is_err()
                    && let Err(rollback) = self.try_persist_list(mode, None).await
                {
                    return ListCommit::Published(cmd_err(
                        CommandErrorCode::Io,
                        format!(
                            "cannot sync the torrent list: {error}; cannot republish the previous list: {rollback}"
                        ),
                    ));
                }
                error
            }
            Err(error) => error,
        };
        ListCommit::Rejected(cmd_err(
            CommandErrorCode::Io,
            format!("cannot save the torrent list: {error}"),
        ))
    }

    async fn commit_entry(
        &mut self,
        i: usize,
        edit: impl FnOnce(&mut StoredTorrent),
    ) -> Result<(), CommandError> {
        self.save_proposed_entry(i, edit).await.into_result()
    }

    async fn save_proposed_entry(
        &mut self,
        i: usize,
        edit: impl FnOnce(&mut StoredTorrent),
    ) -> ListCommit {
        self.save_proposed_entry_in_mode(i, ListSaveMode::Ordered, edit)
            .await
    }

    async fn save_proposed_entry_in_mode(
        &mut self,
        i: usize,
        mode: ListSaveMode,
        edit: impl FnOnce(&mut StoredTorrent),
    ) -> ListCommit {
        self.save_proposed_list_in_mode(mode, |state| edit(&mut state.torrents[i]))
            .await
    }

    async fn save_list(
        &mut self,
        state: StoredState,
        deletion_metadata: Option<(io::Result<PathBuf>, Option<Arc<Metainfo>>)>,
        mode: ListSaveMode,
    ) -> io::Result<ListSave> {
        let dir = self.state_dir.clone();
        let completed = self.completed_deletes.clone();
        #[cfg(not(test))]
        let sync = sync_state_dir;
        #[cfg(test)]
        let sync = self.sync_state_dir;
        #[cfg(not(test))]
        let publish = publish_state;
        #[cfg(test)]
        let publish = self.publish_state;
        #[cfg(any(test, feature = "test-util"))]
        let shared = Arc::clone(&self.shared);
        // The image includes all observations up to this point. Sampling during the write
        // can make the live state dirty again, including after a successful save.
        self.list_dirty = false;
        let write = blocking(move || {
            if let Some((path, backup)) = deletion_metadata {
                let path = path?;
                if let Some(meta) = backup {
                    write_state_file(&path, meta.raw_info())?;
                } else {
                    sync_kept_metainfo(&path)?;
                }
            }
            #[cfg(any(test, feature = "test-util"))]
            shared.wait_before_list_save(
                &state,
                match mode {
                    ListSaveMode::Remove(id) => Some(id),
                    _ => None,
                },
                &completed,
            )?;
            publish(&dir, &state)?;
            if let Err(error) = sync(&dir) {
                return Ok(ListSave::Published(error));
            }
            #[cfg(windows)]
            if matches!(mode, ListSaveMode::MoveJournal)
                && let Err(error) = nt_storage::bound::SaveDirectory::open_within(&dir, None, false)
                    .and_then(|root| root.sync_entries())
            {
                return Ok(ListSave::Published(error));
            }
            for record in completed {
                removal::discard_metadata(&dir, &record);
            }
            Ok(ListSave::Durable)
        });
        let result = if mode.serves_queries() {
            self.wait_with_queries(write).await
        } else {
            write.await
        };
        let durable = matches!(result, Ok(ListSave::Durable));
        if durable {
            for record in self.completed_deletes.drain(..) {
                self.outputs.release(record.id);
            }
            if let Some(waiting) = self.unsynced_removals.take() {
                let _ = waiting.send(());
            }
        }
        if !durable && !self.list_save_failed {
            push_alert(
                &mut self.alerts,
                Alert::SessionError {
                    code: CommandErrorCode::Io,
                },
            );
        }
        self.list_save_failed = !durable;
        self.list_dirty |= !durable;
        self.retry_removal_save = !durable && (mode.removal() || self.retry_removal_save);
        result
    }

    /// Keep read queries responsive while one ordered operation owns mutation.
    /// Only sampling/publication is allowed here: no command or completion handler
    /// may publish another proposed list or change the operation's claim ownership.
    async fn wait_with_queries<T>(&mut self, write: impl Future<Output = T>) -> T {
        tokio::pin!(write);
        loop {
            tokio::select! {
                // Apply the write result before another query once it is ready.
                biased;
                result = &mut write => return result,
                _ = self.tick.tick() => {
                    let second = self.history_started.elapsed().as_secs();
                    self.sample_entries();
                    self.publish_tick(second);
                }
                Some(query) = self.queries.recv() => self.handle_query(query).await,
                _ = self.query_replies.reap(), if !self.query_replies.is_empty() => {}
            }
        }
    }

    /// Records new observations and latches any list write they require.
    fn sample_entries(&mut self) {
        for e in &mut self.entries {
            if let Some(observer) = &mut e.observer {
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
                    e.adopt_metainfo(meta);
                }
                if e.magnet_selection == MagnetSelection::ConfirmedUnresolved
                    && e.meta.is_some()
                    && self.outputs.layout(e.id).is_some()
                {
                    e.magnet_selection = MagnetSelection::Confirmed;
                    self.list_dirty = true;
                }
            }
            self.auto_confirmation.queue_if_ready(e);
        }
    }

    fn publish_command_effects(&mut self) {
        // Session controls can publish stats before acknowledging their effect (for
        // example, recheck entering Checking). Include these in the command's publication.
        self.sample_entries();
        self.publish();
        self.start_auto_confirmation();
    }

    fn sample_rate_history(&mut self, second: u64) {
        let (mut download, mut upload) = (0_u64, 0_u64);
        for entry in &mut self.entries {
            if let Some(cached) = &entry.cached_row {
                let row = &cached.row;
                entry
                    .rate_history
                    .record(second, row.download_rate, row.upload_rate);
                download = download.saturating_add(row.download_rate);
                upload = upload.saturating_add(row.upload_rate);
            }
        }
        self.rate_history.record(second, download, upload);
    }

    fn publish(&mut self) {
        let (previous, previous_status) = self.shared.snapshot_with_status();
        let mut rows_changed = self.entries.len() != previous.torrents.len();
        let active_binding = self.session.network_binding();
        let selection = self.session.network_interface();
        let mut session = SessionSnapshot {
            network_interface_unavailable: *selection != NetworkInterface::Any
                && active_binding.is_none(),
            ..SessionSnapshot::default()
        };
        let network_binding = match (active_binding, selection) {
            (Some((interface, address)), _) => Some(NetworkBindingStatus {
                interface: Some(interface),
                address: Some(address),
            }),
            (None, NetworkInterface::Interface(name)) => Some(NetworkBindingStatus {
                interface: Some(name.clone()),
                address: None,
            }),
            (None, NetworkInterface::Address(address)) => Some(NetworkBindingStatus {
                interface: previous_status
                    .network_binding
                    .as_ref()
                    .and_then(|binding| binding.interface.clone()),
                address: Some(*address),
            }),
            (None, NetworkInterface::Any) => None,
        };
        let outages = self.session.network_interface_outages();
        if self.network_outages_seen != outages {
            push_alert(&mut self.alerts, Alert::NetworkInterfaceUnavailable);
            self.network_outages_seen = outages;
        }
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
                if let Some(alert) = e.content.take_alert(e.id) {
                    push_alert(&mut self.alerts, alert);
                }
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
            network_interface_unavailable: session.network_interface_unavailable,
            network_binding,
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
        self.queries.close();
        while self.queries.try_recv().is_ok() {}
        self.query_replies.shutdown().await;
        self.reader_bounds.shutdown.send_replace(true);
        // Release any workers waiting for a list save before shutting down the session.
        self.moves_rx.close();
        while self.moves_rx.try_recv().is_ok() {}
        // These removals have not been published. Drop their session holds (including any
        // already returned by a worker) before asking the torrents to shut down.
        self.removal_preparations.shutdown().await;
        for entry in &mut self.entries {
            if matches!(entry.pending_remove, Some(PendingRemove::Preparing { .. })) {
                entry.pending_remove = None;
                self.outputs.set_removing(entry.id, false);
            }
        }
        let mut tasks = Vec::new();
        for (i, e) in self.entries.iter_mut().enumerate() {
            if let Some(h) = e.handle.take() {
                let h2 = h.clone();
                let task = tokio::spawn(async move {
                    tokio::time::timeout(
                        Duration::from_secs(20),
                        h2.shutdown_with_directory_snapshot(),
                    )
                    .await
                    .ok()
                });
                tasks.push((i, h, task));
            }
        }
        for (i, h, task) in tasks {
            if let Ok(Some(directories)) = task.await
                && let Some(root) = &mut self.entries[i].output_root
            {
                root.remember_directories(directories);
            }
            self.entries[i].finish(&h);
        }
        if self.unsynced_removals.is_some() {
            self.persist(ListSaveMode::Ordered).await;
            // A shutdown with no durable save leaves these records for startup recovery.
            self.unsynced_removals = None;
        }
        self.finish_removals(Duration::from_secs(30)).await;
        self.persist(ListSaveMode::Ordered).await;
        self.session.shutdown().await;
    }
}

/// The detail of a torrent without a running handle, or the file rows for a held magnet.
fn offline_detail(
    entry: &Entry,
    include: nt_api::command::DetailParts,
    max_files: usize,
) -> (nt_session::TorrentDetailData, usize) {
    use nt_session::{FileDetail, TrackerDetail, TrackerState};
    let mut data = nt_session::TorrentDetailData::default();
    if include.trackers {
        data.trackers = entry
            .tracker_tiers()
            .into_iter()
            .enumerate()
            .flat_map(|(tier, urls)| urls.into_iter().map(move |u| (tier, u)))
            .map(|(tier, url)| TrackerDetail {
                url,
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
    let offline = entry.offline_files.as_ref();
    let Some(m) = entry
        .meta
        .as_deref()
        .or_else(|| offline.map(|f| f.meta.as_ref()))
    else {
        return (data, 0);
    };
    let mut files_total = 0;
    if include.files {
        let max_files = if entry.awaiting_file_selection() {
            held_detail_file_limit(m, max_files)
        } else {
            max_files
        };
        let mut files = m.files.iter().enumerate().filter(|(_, f)| !f.pad);
        data.files = files
            .by_ref()
            .take(max_files)
            .filter_map(|(index, f)| {
                Some(FileDetail {
                    index: u32::try_from(index).ok()?,
                    path: m.storage_file_path(index).join("/"),
                    size: f.length,
                    downloaded: 0,
                    priority: offline
                        .and_then(|files| files.selection.file_priorities.get(index).copied())
                        .unwrap_or_default(),
                })
            })
            .collect();
        files_total = data.files.len() + files.count();
    }
    if offline.is_none() && !data.files.is_empty() {
        for &(file, priority) in &entry.file_priorities {
            if let Ok(index) = data
                .files
                .binary_search_by_key(&file.0, |row| u64::from(row.index))
            {
                data.files[index].priority = session_priority(priority);
            }
        }
    }
    (data, files_total)
}

fn held_detail_file_limit(meta: &Metainfo, max_files: usize) -> usize {
    // Keep the polling projection within the same row and JSON byte budgets as previews.
    const MAX_ROWS: usize = 120;
    const MAX_BYTES: usize = 256 * 1024;
    const ROW_OVERHEAD: usize = 160;
    const ARRAY_OVERHEAD: usize = 2;
    let mut remaining = MAX_BYTES - ARRAY_OVERHEAD;
    meta.files
        .iter()
        .enumerate()
        .filter(|(_, file)| !file.pad)
        .take(max_files.min(MAX_ROWS))
        .take_while(|(index, _)| {
            let mut cost = ROW_OVERHEAD;
            if !meta.is_single_file() {
                cost = cost.saturating_add(meta.storage_root_name().len().saturating_mul(6) + 1);
            }
            for part in meta.storage_relative_path(*index) {
                // Bound JSON escaping and include separators.
                cost = cost.saturating_add(part.len().saturating_mul(6) + 1);
            }
            let Some(left) = remaining.checked_sub(cost) else {
                return false;
            };
            remaining = left;
            true
        })
        .count()
}

fn file_status(
    index: FileIndex,
    size: u64,
    downloaded: u64,
    priority: nt_session::FilePriority,
) -> FileStatus {
    use nt_api::snapshot::Progress;

    let downloaded = downloaded.min(size);
    let ppm = if size == 0 {
        1_000_000
    } else {
        (u128::from(downloaded) * 1_000_000 / u128::from(size)) as u32
    };
    FileStatus {
        index,
        downloaded,
        progress: Progress::try_from(ppm).unwrap_or(Progress::ZERO),
        priority: api_file_priority(priority),
    }
}

/// Converts the session's detail data to the API's types.
fn detail_snapshot(
    id: TorrentId,
    data: nt_session::TorrentDetailData,
    limits: Limits,
    seeding_goals: SeedingGoalsView,
    symlinks: SymlinkCounts,
    content_warning: Option<&ContentWarning>,
) -> nt_api::snapshot::TorrentDetail {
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
        content_warning: content_warning.cloned(),
        pieces: data.pieces.map(|pieces| nt_api::snapshot::PieceMap {
            piece_count: pieces.piece_count,
            packed: pieces.packed,
        }),
        rate_history: None,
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
                let index = FileIndex(u64::from(f.index));
                let status = file_status(index, f.size, f.downloaded, f.priority);
                FileSnapshot {
                    index,
                    path: f.path.clone(),
                    size: f.size,
                    downloaded: status.downloaded,
                    progress: status.progress,
                    priority: status.priority,
                    flag: content_warning.and_then(|warning| {
                        warning
                            .samples
                            .iter()
                            .find(|sample| sample.index == index)
                            .map(|sample| sample.reason)
                    }),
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
