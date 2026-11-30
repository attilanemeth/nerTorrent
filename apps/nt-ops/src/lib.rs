//! Shared nertorrent operations for the desktop and web UI.
//!
//! Callers own the engine, apply their transport's access rules, and serialize the replies.
//! Argument field names match the desktop's IPC payloads. Local file selection and writes to
//! user-selected paths are handled by the desktop application.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod args;
mod export;
mod toasts;

pub use args::*;
pub use export::save_torrent_bytes;
pub use toasts::RemovalToasts;

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use nt_api::TorrentId;
use nt_api::command::{
    Command, CommandError, CommandOutcome, DetailParts, Limits, MetainfoSource, SeedingGoals,
};
use nt_api::labels::normalize_labels;
use nt_api::snapshot::{SeedingGoalsView, Snapshot, TorrentDetail as PartsDetail};
use nt_engine::{Engine, EngineStatus, SavePathScope, TorrentDetail, TorrentSettingsUpdate};
use serde::Serialize;

/// An operation failure suitable for display in the UI.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Error {
    /// The message shown to the user.
    pub message: String,
}

impl Error {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl From<CommandError> for Error {
    fn from(error: CommandError) -> Self {
        Self::new(error.message)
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

// The shared UI shows only the first 2,000 file rows.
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

/// The torrent created by a metainfo upload.
#[derive(Debug, Serialize)]
pub struct AddedTorrent {
    /// The engine-assigned torrent ID.
    pub id: TorrentId,
}

/// Adds a torrent from `.torrent` bytes and returns its assigned ID.
pub async fn add_torrent_file(engine: &Engine, args: AddTorrentFileArgs) -> Result<AddedTorrent> {
    add_torrent_file_with_scope(engine, args, None).await
}

/// Adds metainfo subject to the remote host's save scope, when provided.
pub async fn add_torrent_file_with_scope(
    engine: &Engine,
    args: AddTorrentFileArgs,
    scope: Option<SavePathScope>,
) -> Result<AddedTorrent> {
    let outcome = run_with_scope(
        engine,
        Command::AddTorrent {
            source: MetainfoSource::Bytes(args.bytes),
            save_path: args.save_path,
            paused: args.paused,
            preallocation: args.preallocation,
            labels: args.labels,
        },
        scope,
    )
    .await?;
    match outcome {
        CommandOutcome::Added { id } => Ok(AddedTorrent { id }),
        _ => Err(Error::new("unexpected engine reply")),
    }
}

/// Adds a magnet link. Its metadata and progress become available through snapshots.
pub async fn add_magnet(engine: &Engine, args: AddMagnetArgs) -> Result<()> {
    add_magnet_with_scope(engine, args, None).await
}

/// Adds a magnet subject to the remote host's save scope, when provided.
pub async fn add_magnet_with_scope(
    engine: &Engine,
    args: AddMagnetArgs,
    scope: Option<SavePathScope>,
) -> Result<()> {
    run_with_scope(
        engine,
        Command::AddMagnet {
            uri: args.uri,
            save_path: args.save_path,
            paused: args.paused,
            preallocation: args.preallocation,
            labels: Vec::new(),
        },
        scope,
    )
    .await?;
    Ok(())
}

async fn run_with_scope(
    engine: &Engine,
    command: Command,
    scope: Option<SavePathScope>,
) -> nt_api::command::CommandResult {
    match scope {
        Some(scope) => engine.command_with_save_scope(command, scope).await,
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

/// Requests a data integrity check for each selected torrent.
pub async fn recheck(engine: &Engine, args: TorrentIdsArgs) -> Result<()> {
    run_each(engine, args.ids, |id| Command::Recheck { id }).await
}

/// Requests a tracker reannounce for each selected torrent.
pub async fn force_reannounce(engine: &Engine, args: TorrentIdsArgs) -> Result<()> {
    run_each(engine, args.ids, |id| Command::ForceReannounce { id }).await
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
        scope,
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
            .update_torrent_settings(id, move |_, current| {
                let patch = args.goals;
                if patch == SeedingGoalsPatch::default() {
                    return TorrentSettingsUpdate::default();
                }
                let goals = SeedingGoals {
                    ratio_milli: patch.ratio_milli.unwrap_or_else(|| {
                        current
                            .ratio_milli
                            .map(|n| u32::try_from(n).unwrap_or(u32::MAX))
                    }),
                    seed_time_secs: patch.seed_time_secs.unwrap_or(current.seed_time_secs),
                    action_on_reach: patch.action_on_reach.unwrap_or(current.action_on_reach),
                };
                TorrentSettingsUpdate {
                    seeding_goals: Some(Some(goals)),
                    ..Default::default()
                }
            })
            .await?;
        Ok(())
    })
    .await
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

/// Returns the torrent's magnet link, if available.
pub async fn magnet_uri(engine: &Engine, args: TorrentArgs) -> Option<String> {
    engine.magnet_uri(args.id).await
}

#[cfg(test)]
mod tests;
