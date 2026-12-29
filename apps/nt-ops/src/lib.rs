//! Shared nertorrent operations for the desktop and web UI.
//!
//! Callers own the engine, apply their transport's access rules, and serialize the replies.
//! Argument field names match the desktop's IPC payloads. Local file selection and writes to
//! user-selected paths are handled by the desktop application.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod args;
mod disk_space;
mod export;
mod fetch;
mod files;
mod label_defaults;
mod preview;
mod proxy;
mod session;
pub mod speed;
mod toasts;
pub mod watch;

pub use args::*;
pub use disk_space::{FilesystemSpace, download_disk_space, filesystem_space};
pub use export::save_torrent_bytes;
pub use fetch::{FetchTorrentUrlArgs, FetchedTorrent, fetch_torrent_url};
pub use files::{
    FileBrowserEntry, FileChildrenReply, FileStatusReply, MEDIA_TYPES, MediaType,
    PlaybackCandidate, PlaybackCandidates, file_path_for_open, get_file_children, get_file_status,
    playback_candidate, set_folder_priority,
};
pub use label_defaults::{
    AddDestination, DestinationSource, LabelDefinition, LabelDefinitionsError, LabelFolderError,
    resolve_add_destination, validate_label_definitions, validate_label_definitions_detailed,
};
pub use preview::{
    MAX_PREVIEW_BYTES, MAX_PREVIEW_ROWS, MAX_TORRENT_BYTES, MagnetFilesReply,
    PreviewContentWarning, PreviewFile, PreviewFolderSummary, PreviewSelectionSummary,
    TorrentPreview, TorrentPreviewPage, TorrentPreviewReply, get_magnet_files,
    magnet_selection_policy, magnet_selection_summary, prepare_local_torrent,
    prepare_torrent_upload, preview_torrent_bytes, preview_torrent_path,
    torrent_selection_summary_bytes, torrent_selection_summary_path,
};
pub use proxy::{ProxyUpdate, ProxyView, apply_proxy_update, validate_proxy};
pub use session::{SessionSettings, incomplete_path_for};
pub use toasts::RemovalToasts;
pub use watch::{AfterAdd, WatchDefaults, WatchFolder};

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use nt_api::TorrentId;
use nt_api::command::{
    Command, CommandError, CommandErrorCode, CommandOutcome, DetailParts, Limits, MetainfoSource,
    SeedingGoals,
};
use nt_api::labels::normalize_labels;
use nt_api::snapshot::{
    RateHistory, SeedingGoalsSource, SeedingGoalsView, Snapshot, TorrentDetail as PartsDetail,
};
use nt_engine::{
    Engine, EngineStatus, SavePathScope, SaveScopes, TorrentDetail, TorrentSettingsUpdate,
};
use serde::Serialize;

/// An operation failure suitable for display in the UI.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Error {
    /// The message shown to the user.
    pub message: String,
    /// The engine's failure category, when available.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<CommandErrorCode>,
    /// The existing torrent on a duplicate add.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub existing_id: Option<TorrentId>,
}

impl Error {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code: None,
            existing_id: None,
        }
    }
}

impl From<CommandError> for Error {
    fn from(error: CommandError) -> Self {
        Self {
            message: error.message,
            code: Some(error.code),
            existing_id: error.existing_id,
        }
    }
}

impl From<String> for Error {
    fn from(message: String) -> Self {
        Self::new(message)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Error {}

/// Result of an operation that can fail.
pub type Result<T> = std::result::Result<T, Error>;

/// The latest torrent list and engine status.
#[derive(Debug, Clone, Serialize)]
pub struct SnapshotReply {
    /// The latest coherent snapshot.
    pub snapshot: Arc<Snapshot>,
    /// Engine network and listener status.
    pub status: EngineStatus,
}

impl SnapshotReply {
    /// Reads the snapshot and status from the same engine publication.
    pub fn read(engine: &Engine) -> Self {
        let (snapshot, status) = engine.snapshot_with_status();
        Self { snapshot, status }
    }
}

/// Returns the current snapshot and engine status without sampling individual torrents.
pub async fn get_snapshot(engine: &Engine, _: SnapshotArgs) -> SnapshotReply {
    SnapshotReply::read(engine)
}

/// Reads the session-wide history with the same shape as torrent rate histories.
pub async fn get_session_rate_history(
    engine: &Engine,
    _: SessionRateHistoryArgs,
) -> Result<RateHistory> {
    Ok(engine.session_rate_history().await?)
}

/// General data and/or sampled tables for the detail pane.
#[derive(Debug, Serialize)]
pub struct DetailReply {
    /// General torrent data, when requested and available, with the file list omitted.
    pub detail: Option<TorrentDetail>,
    /// The requested tables and settings, when available.
    pub parts: Option<PartsDetail>,
    /// Total listable files when the file table was sampled, including rows past the display limit.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub files_total: Option<usize>,
}

// The legacy detail reply caps the file table.
const DETAIL_FILE_LIMIT: usize = 2_000;

/// Samples the detail pane. When general data is requested, the table and settings sample
/// is best effort so that a sample failure does not prevent the general data from refreshing.
pub async fn get_detail(engine: &Engine, args: DetailArgs) -> Result<DetailReply> {
    let detail = if args.general {
        engine.detail_summary(args.id).await
    } else {
        None
    };
    let sample = if !args.general && args.parts == DetailParts::default() {
        None
    } else {
        let sample = engine
            .detail_tables(args.id, args.parts, DETAIL_FILE_LIMIT)
            .await;
        if args.general {
            sample.ok()
        } else {
            Some(sample?)
        }
    };
    let (parts, files_total) = match sample {
        Some((parts, count)) => (Some(parts), args.parts.files.then_some(count)),
        None => (None, None),
    };
    Ok(DetailReply {
        detail,
        parts,
        files_total,
    })
}

/// Values used to prefill the Limits and Seeding Goals sheets.
#[derive(Debug, Serialize)]
pub struct TorrentSettings {
    /// Current rate limits in bytes per second.
    pub limits: Limits,
    /// Current seeding goals and their source.
    pub seeding_goals: SeedingGoalsView,
}

/// Returns a torrent's rate limits and seeding goals without sampling its tables.
pub async fn get_torrent_settings(engine: &Engine, args: TorrentArgs) -> Result<TorrentSettings> {
    let detail = api_detail(engine, args.id, DetailParts::default()).await?;
    Ok(TorrentSettings {
        limits: detail.limits,
        seeding_goals: detail.seeding_goals,
    })
}

async fn api_detail(engine: &Engine, id: TorrentId, include: DetailParts) -> Result<PartsDetail> {
    match engine
        .command(Command::GetTorrentDetail { id, include })
        .await?
    {
        CommandOutcome::TorrentDetail(detail) => Ok(detail),
        _ => Err(Error::new("unexpected engine reply")),
    }
}

/// The torrent created by a metainfo or magnet add.
#[derive(Debug, Serialize)]
pub struct AddedTorrent {
    /// The engine-assigned torrent ID.
    pub id: TorrentId,
}

/// Adds a torrent from `.torrent` bytes and returns its assigned ID.
pub async fn add_torrent_file(engine: &Engine, args: AddTorrentFileArgs) -> Result<AddedTorrent> {
    add_torrent_file_with_scope(engine, args, None).await
}

/// Converts a paused file torrent to read-only seeding while retaining its history.
pub async fn set_seed_only(engine: &Engine, args: TorrentArgs) -> Result<()> {
    engine.command(Command::SetSeedOnly { id: args.id }).await?;
    Ok(())
}

/// Adds metainfo subject to the remote host's save scopes, when provided.
pub async fn add_torrent_file_with_scope(
    engine: &Engine,
    args: AddTorrentFileArgs,
    scopes: Option<SaveScopes>,
) -> Result<AddedTorrent> {
    if args.seed_only {
        if args.incomplete_path.is_some()
            || args
                .file_priorities
                .iter()
                .any(|(_, priority)| *priority == nt_api::command::FilePriority::Skip)
        {
            return Err(Error::new(
                "seed-only mode requires all files in their final directory",
            ));
        }
        let outcome = run_with_scope(
            engine,
            Command::AddSeed {
                root_name: args.root_name,
                path_mappings: args.path_mappings,
                source: MetainfoSource::Bytes(args.bytes),
                save_path: args.save_path,
                paused: args.paused,
                labels: args.labels,
            },
            scopes,
        )
        .await?;
        return match outcome {
            CommandOutcome::Added { id } => Ok(AddedTorrent { id }),
            _ => Err(Error::new("unexpected engine reply")),
        };
    }
    let outcome = run_with_scope(
        engine,
        Command::AddTorrent {
            source: MetainfoSource::Bytes(args.bytes),
            root_name: args.root_name,
            path_mappings: args.path_mappings,
            incomplete_path: args.incomplete_path,
            save_path: args.save_path,
            paused: args.paused,
            preallocation: args.preallocation,
            file_priorities: args.file_priorities,
            labels: args.labels,
        },
        scopes,
    )
    .await?;
    match outcome {
        CommandOutcome::Added { id } => Ok(AddedTorrent { id }),
        _ => Err(Error::new("unexpected engine reply")),
    }
}

/// Adds a magnet link. Its metadata and progress become available through snapshots.
pub async fn add_magnet(engine: &Engine, args: AddMagnetArgs) -> Result<()> {
    add_magnet_with_scope(engine, args, None).await.map(|_| ())
}

/// Adds a magnet subject to the remote host's save scopes, when provided.
pub async fn add_magnet_with_scope(
    engine: &Engine,
    args: AddMagnetArgs,
    scopes: Option<SaveScopes>,
) -> Result<AddedTorrent> {
    add_magnet_inner(engine, args, scopes, false).await
}

/// Adds a magnet and keeps the payload on hold while acquiring its metadata.
/// With `args.auto_confirm`, the engine persists the request for automatic confirmation.
pub async fn add_magnet_for_selection(
    engine: &Engine,
    args: AddMagnetArgs,
    scopes: Option<SaveScopes>,
) -> Result<AddedTorrent> {
    add_magnet_inner(engine, args, scopes, true).await
}

async fn add_magnet_inner(
    engine: &Engine,
    args: AddMagnetArgs,
    scopes: Option<SaveScopes>,
    select_files_before_download: bool,
) -> Result<AddedTorrent> {
    let command = Command::AddMagnet {
        uri: args.uri,
        incomplete_path: args.incomplete_path,
        save_path: args.save_path,
        paused: args.paused,
        preallocation: args.preallocation,
        select_files_before_download,
        file_priorities: args.file_priorities,
        labels: args.labels,
    };
    let outcome = if select_files_before_download && args.auto_confirm {
        engine.add_auto_confirm_magnet(command, scopes).await?
    } else {
        run_with_scope(engine, command, scopes).await?
    };
    match outcome {
        CommandOutcome::Added { id } => Ok(AddedTorrent { id }),
        _ => Err(Error::new("unexpected engine reply")),
    }
}

async fn run_with_scope(
    engine: &Engine,
    command: Command,
    scopes: Option<SaveScopes>,
) -> nt_api::command::CommandResult {
    match scopes {
        Some(scopes) => engine.command_with_save_scopes(command, scopes).await,
        None => engine.command(command).await,
    }
}

async fn run(engine: &Engine, command: Command) -> Result<()> {
    engine.command(command).await?;
    Ok(())
}

async fn run_each(
    engine: &Engine,
    ids: Vec<TorrentId>,
    make: impl Fn(TorrentId) -> Command,
) -> Result<()> {
    dispatch_batch(engine, batch_ids(ids)?, |id| run(engine, make(id))).await
}

// Bound work before deduplication, including requests made entirely of duplicate IDs.
const MAX_BATCH_IDS: usize = 10_000;

fn batch_ids(mut ids: Vec<TorrentId>) -> Result<Vec<TorrentId>> {
    if ids.len() > MAX_BATCH_IDS {
        return Err(Error::new(format!(
            "at most {MAX_BATCH_IDS} torrent IDs are allowed"
        )));
    }
    let mut seen = HashSet::with_capacity(ids.len());
    ids.retain(|id| seen.insert(*id));
    Ok(ids)
}

async fn dispatch_batch<F: Future<Output = Result<()>>>(
    engine: &Engine,
    ids: Vec<TorrentId>,
    apply: impl Fn(TorrentId) -> F,
) -> Result<()> {
    let total = ids.len();
    let mut failed = 0;
    let mut first = None;
    for id in ids {
        if let Err(error) = apply(id).await {
            failed += 1;
            first.get_or_insert((id, error));
        }
    }
    let Some((id, error)) = first else {
        return Ok(());
    };
    if total <= 1 {
        return Err(error);
    }
    let snapshot = engine.snapshot();
    let message = match snapshot.torrents.get(&id) {
        Some(torrent) => format!("{failed} of {total} failed: {}: {error}", torrent.row.name),
        None => format!("{failed} of {total} failed: {error}"),
    };
    Err(Error::new(message))
}

/// Pauses the selected torrents, attempting each even if an earlier one fails.
pub async fn pause(engine: &Engine, args: TorrentIdsArgs) -> Result<()> {
    run_each(engine, args.ids, |id| Command::Pause { id }).await
}

/// Pauses each torrent through the host's per-torrent operation, with the same batch
/// validation and error reporting as [`pause`].
pub async fn pause_with<F: Future<Output = std::result::Result<(), String>>>(
    engine: &Engine,
    args: TorrentIdsArgs,
    pause: impl Fn(TorrentId) -> F,
) -> Result<()> {
    dispatch_batch(engine, batch_ids(args.ids)?, |id| {
        let operation = pause(id);
        async move { operation.await.map_err(Error::new) }
    })
    .await
}

/// Resumes the selected torrents.
pub async fn resume(engine: &Engine, args: TorrentIdsArgs) -> Result<()> {
    run_each(engine, args.ids, |id| Command::Resume { id }).await
}

/// Removes the selected torrents, optionally deleting their payloads in the background.
pub async fn remove(engine: &Engine, args: RemoveArgs) -> Result<()> {
    run_each(engine, args.ids, |id| Command::Remove {
        id,
        delete_files: args.delete_files,
    })
    .await
}

/// Removes the selected torrents through the host's per-torrent operation, with the
/// same batch validation and error reporting as [`remove`].
pub async fn remove_with<F: Future<Output = std::result::Result<(), String>>>(
    engine: &Engine,
    args: RemoveArgs,
    remove: impl Fn(TorrentId, bool) -> F,
) -> Result<()> {
    let delete_files = args.delete_files;
    dispatch_batch(engine, batch_ids(args.ids)?, |id| {
        let removal = remove(id, delete_files);
        async move { removal.await.map_err(Error::new) }
    })
    .await
}

/// Requests a data integrity check for each selected torrent.
pub async fn recheck(engine: &Engine, args: TorrentIdsArgs) -> Result<()> {
    run_each(engine, args.ids, |id| Command::Recheck { id }).await
}

/// Requests a tracker reannounce for each selected torrent.
pub async fn force_reannounce(engine: &Engine, args: TorrentIdsArgs) -> Result<()> {
    run_each(engine, args.ids, |id| Command::ForceReannounce { id }).await
}

/// Saves and applies the complete tracker list for a torrent.
pub async fn replace_trackers(engine: &Engine, args: ReplaceTrackersArgs) -> Result<()> {
    run(
        engine,
        Command::ReplaceTrackers {
            id: args.id,
            tiers: args.tiers,
            if_current: args.if_current,
        },
    )
    .await
}

/// Moves one torrent's files and waits for the move to finish. During the move its row shows
/// the `Moving` state. Call once per torrent to run multiple moves concurrently.
pub async fn move_storage(engine: &Engine, args: MoveStorageArgs) -> Result<()> {
    move_storage_with_scope(engine, args, None).await
}

/// Moves payload to a destination subject to the remote host's save scope, when provided.
pub async fn move_storage_with_scope(
    engine: &Engine,
    args: MoveStorageArgs,
    scope: Option<SavePathScope>,
) -> Result<()> {
    run_with_scope(
        engine,
        Command::MoveStorage {
            id: args.id,
            save_path: args.save_path,
        },
        scope.map(|save| SaveScopes {
            save,
            incomplete: None,
        }),
    )
    .await?;
    Ok(())
}

/// Enables or disables sequential downloading for the selected torrents.
pub async fn set_sequential(engine: &Engine, args: SetEnabledArgs) -> Result<()> {
    run_each(engine, args.ids, |id| Command::SetSequential {
        id,
        enabled: args.enabled,
    })
    .await
}

/// Enables or disables queue management for the selected torrents.
pub async fn set_auto_managed(engine: &Engine, args: SetEnabledArgs) -> Result<()> {
    run_each(engine, args.ids, |id| Command::SetAutoManaged {
        id,
        enabled: args.enabled,
    })
    .await
}

/// Moves the selected torrents in the queue in the given order.
pub async fn queue_move(engine: &Engine, args: QueueMoveArgs) -> Result<()> {
    run_each(engine, args.ids, |id| Command::QueueMove {
        id,
        to: args.to,
    })
    .await
}

/// Validates the shared label list before replacing the labels of the selected torrents.
pub async fn set_labels(engine: &Engine, args: SetLabelsArgs) -> Result<()> {
    let ids = batch_ids(args.ids)?;
    if ids.is_empty() {
        return Ok(());
    }
    let labels = normalize_labels(args.labels)?;
    dispatch_batch(engine, ids, |id| {
        run(
            engine,
            Command::SetLabels {
                id,
                labels: labels.clone(),
            },
        )
    })
    .await
}

/// Converts an optional KiB/s limit to bytes per second with saturating arithmetic.
#[must_use]
pub fn kib_to_bytes(kib: Option<u64>) -> Option<u64> {
    kib.map(|k| k.saturating_mul(1024))
}

/// Updates the selected per-torrent limits. Each direction whose flag is false keeps its
/// current limit in exact bytes per second. A zero limit stops that direction.
pub async fn set_torrent_limits(engine: &Engine, args: SetTorrentLimitsArgs) -> Result<()> {
    dispatch_batch(engine, batch_ids(args.ids)?, |id| async move {
        engine
            .update_torrent_settings(id, move |mut limits, _| {
                if args.set_download {
                    limits.download = kib_to_bytes(args.download_kib);
                }
                if args.set_upload {
                    limits.upload = kib_to_bytes(args.upload_kib);
                }
                TorrentSettingsUpdate {
                    limits: Some(limits),
                    ..Default::default()
                }
            })
            .await?;
        Ok(())
    })
    .await
}

/// Updates the provided seeding goals on the selected torrents.
pub async fn set_seeding_goals(engine: &Engine, args: SetSeedingGoalsArgs) -> Result<()> {
    dispatch_batch(engine, batch_ids(args.ids)?, |id| async move {
        engine
            .update_torrent_settings(id, move |_, current| TorrentSettingsUpdate {
                seeding_goals: apply_seeding_patch(args.goals, current).map(Some),
                ..Default::default()
            })
            .await?;
        Ok(())
    })
    .await
}

fn apply_seeding_patch(
    patch: SeedingGoalsPatch,
    current: SeedingGoalsView,
) -> Option<SeedingGoals> {
    if patch == SeedingGoalsPatch::default() {
        return None;
    }
    let inherit_ratio = patch.ratio_milli.is_none()
        && matches!(
            current.source,
            SeedingGoalsSource::Inherited | SeedingGoalsSource::RatioInherited
        );
    let inherit_time = patch.seed_time_secs.is_none()
        && matches!(
            current.source,
            SeedingGoalsSource::Inherited | SeedingGoalsSource::TimeInherited
        );
    Some(SeedingGoals {
        ratio_milli: patch.ratio_milli.unwrap_or_else(|| {
            current
                .ratio_milli
                .filter(|_| !inherit_ratio)
                .map(|n| u32::try_from(n).unwrap_or(u32::MAX))
        }),
        seed_time_secs: patch
            .seed_time_secs
            .unwrap_or(current.seed_time_secs.filter(|_| !inherit_time)),
        action_on_reach: patch.action_on_reach.unwrap_or(current.action_on_reach),
        inherit_ratio,
        inherit_time,
    })
}

/// Removes custom seeding goals so the selected torrents follow the session defaults again.
pub async fn clear_seeding_goals(engine: &Engine, args: TorrentIdsArgs) -> Result<()> {
    run_each(engine, args.ids, |id| Command::ClearSeedingGoals { id }).await
}

/// Sets a batch of file priorities for one torrent.
pub async fn set_file_priorities(engine: &Engine, args: SetFilePrioritiesArgs) -> Result<()> {
    run(
        engine,
        Command::SetFilePriorities {
            id: args.id,
            files: args.files,
        },
    )
    .await
}

/// Installs the selected priorities and releases a held magnet.
pub async fn confirm_file_selection(engine: &Engine, args: ConfirmFileSelectionArgs) -> Result<()> {
    let selection = preview::CompactSelection::from_options(
        args.skip_default,
        args.selection_rules,
        &args.files,
    )?;
    let files = if let Some(selection) = selection {
        preview::magnet_priorities(engine, args.id, selection).await?
    } else {
        args.files
    };
    run(
        engine,
        Command::ConfirmFileSelection {
            id: args.id,
            files,
            paused: args.paused,
        },
    )
    .await
}

/// Removes a magnet that is still held for file selection.
pub async fn cancel_file_selection(engine: &Engine, args: TorrentArgs) -> Result<()> {
    run(engine, Command::CancelFileSelection { id: args.id }).await
}

/// Returns the torrent's magnet link, if available.
pub async fn magnet_uri(engine: &Engine, args: TorrentArgs) -> Option<String> {
    engine.magnet_uri(args.id).await
}

#[cfg(test)]
mod tests;
