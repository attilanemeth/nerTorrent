//! Arguments shared by the desktop and HTTP command adapters.

use std::path::PathBuf;

use nt_api::command::{DetailParts, FilePriority, Preallocation, QueueMove, SeedingGoalAction};
use nt_api::{FileIndex, TorrentId, TrackerRevision};
use serde::{Deserialize, Serialize};

/// Arguments for a full snapshot request.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SnapshotArgs {}

/// Arguments for reading the session-wide transfer-rate history.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionRateHistoryArgs {}

/// Arguments for an operation on a single torrent.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TorrentArgs {
    /// The torrent to operate on.
    pub id: TorrentId,
}

/// Arguments for an operation on an ordered selection of torrents.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TorrentIdsArgs {
    /// Torrents in the order in which to process them.
    pub ids: Vec<TorrentId>,
}

/// Arguments for sampling a torrent's detail pane.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DetailArgs {
    /// The torrent to sample.
    pub id: TorrentId,
    /// Whether to include general torrent data.
    pub general: bool,
    /// Which detail parts to sample. Omitted selections default to false.
    #[serde(with = "DetailPartsWire")]
    pub parts: DetailParts,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(
    remote = "DetailParts",
    default,
    rename_all = "camelCase",
    deny_unknown_fields
)]
struct DetailPartsWire {
    peers: bool,
    trackers: bool,
    files: bool,
    pieces: bool,
    #[serde(alias = "rate_history")]
    rate_history: bool,
}

/// Arguments for adding a torrent from metainfo bytes.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AddTorrentFileArgs {
    /// Bencoded contents of a `.torrent` file.
    pub bytes: Vec<u8>,
    /// Destination directory for the payload.
    pub save_path: PathBuf,
    /// Whether the torrent should start paused.
    pub paused: bool,
    /// Disk allocation override. An omitted value uses the engine default.
    pub preallocation: Option<Preallocation>,
    /// Initial per-file priorities by zero-based metainfo index.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub file_priorities: Vec<(FileIndex, FilePriority)>,
    /// Initial labels, if any.
    #[serde(default)]
    pub labels: Vec<String>,
}

/// Arguments for adding a magnet link.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AddMagnetArgs {
    /// The magnet URI.
    pub uri: String,
    /// Destination directory for the payload.
    pub save_path: PathBuf,
    /// Whether the torrent should start paused.
    pub paused: bool,
    /// Disk allocation override. An omitted value uses the engine default.
    pub preallocation: Option<Preallocation>,
    /// Initial per-file priorities by zero-based metainfo index.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub file_priorities: Vec<(FileIndex, FilePriority)>,
}

/// Arguments for removing torrents.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RemoveArgs {
    /// Torrents to remove.
    pub ids: Vec<TorrentId>,
    /// Whether removal should also delete their payload files.
    pub delete_files: bool,
}

/// Arguments for saving a torrent's edited tracker list.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReplaceTrackersArgs {
    /// Torrent to edit.
    pub id: TorrentId,
    /// Ordered announce tiers. An empty list clears the torrent's trackers.
    pub tiers: Vec<Vec<String>>,
    /// Optional tracker revision read by the caller before editing, to detect concurrent updates.
    pub if_current: Option<TrackerRevision>,
}

/// Arguments for moving one torrent's storage.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MoveStorageArgs {
    /// The torrent whose files will be moved.
    pub id: TorrentId,
    /// The new destination directory.
    pub save_path: PathBuf,
}

/// Arguments for changing sequential downloading or auto-management.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SetEnabledArgs {
    /// Torrents to update.
    pub ids: Vec<TorrentId>,
    /// The new flag value.
    pub enabled: bool,
}

/// Arguments for moving torrents in the queue.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct QueueMoveArgs {
    /// Torrents in the order in which to move them.
    pub ids: Vec<TorrentId>,
    /// The requested queue movement.
    pub to: QueueMove,
}

/// Arguments for changing per-torrent rate limits.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SetTorrentLimitsArgs {
    /// Torrents to update.
    pub ids: Vec<TorrentId>,
    /// Whether to change the download limit. Defaults to false.
    #[serde(default)]
    pub set_download: bool,
    /// Download cap in KiB/s. Null or omitted means unlimited when setting this direction.
    pub download_kib: Option<u64>,
    /// Whether to change the upload limit. Defaults to false.
    #[serde(default)]
    pub set_upload: bool,
    /// Upload cap in KiB/s. Null or omitted means unlimited when setting this direction.
    pub upload_kib: Option<u64>,
}

/// Arguments for setting custom seeding goals.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SetSeedingGoalsArgs {
    /// Torrents to update.
    pub ids: Vec<TorrentId>,
    /// Patch to apply to each torrent's effective goals.
    pub goals: SeedingGoalsPatch,
}

/// Omitted fields keep their current values. Null disables a threshold.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SeedingGoalsPatch {
    /// Ratio in thousandths.
    #[serde(deserialize_with = "present", skip_serializing_if = "Option::is_none")]
    pub ratio_milli: Option<Option<u32>>,
    /// Seeding time in seconds.
    #[serde(deserialize_with = "present", skip_serializing_if = "Option::is_none")]
    pub seed_time_secs: Option<Option<u64>>,
    /// Action on reaching either threshold.
    #[serde(deserialize_with = "present", skip_serializing_if = "Option::is_none")]
    pub action_on_reach: Option<SeedingGoalAction>,
}

fn present<'de, D, T>(deserializer: D) -> std::result::Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

/// Arguments for changing file priorities.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SetFilePrioritiesArgs {
    /// The torrent containing the files.
    pub id: TorrentId,
    /// Pairs of metainfo file index and new priority.
    pub files: Vec<(FileIndex, FilePriority)>,
}

/// Arguments for releasing a held magnet.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ConfirmFileSelectionArgs {
    /// The held torrent.
    pub id: TorrentId,
    /// Priorities by metainfo index. Unlisted files start at normal priority.
    pub files: Vec<(FileIndex, FilePriority)>,
    /// Whether to start paused after confirming.
    pub paused: bool,
}

/// Arguments for replacing the labels of torrents.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SetLabelsArgs {
    /// Torrents to update.
    pub ids: Vec<TorrentId>,
    /// The new label set, in display order. An empty list clears the labels.
    pub labels: Vec<String>,
}
