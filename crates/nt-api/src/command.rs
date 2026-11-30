//! Commands a client sends to the engine, and their results.
//!
//! Send a [`Command`] with `nt_engine::Engine::command`. Most commands only start an
//! operation and reply [`CommandOutcome::Accepted`]; watch the effect in the next
//! [`Snapshot`](crate::snapshot::Snapshot) and in the [alerts](crate::alert).

use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::snapshot::TorrentDetail;
use crate::{FileIndex, PeerId, TorrentId};

/// A request for the engine thread. File paths and input payloads are resolved by the
/// engine, which also checks that the requested operation is valid for the target.
///
/// Every command that names a torrent fails with [`CommandErrorCode::NotFound`] if the
/// engine does not know its id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Command {
    /// Adds a torrent from `.torrent` metainfo. Replies [`CommandOutcome::Added`] with the
    /// new id once the metainfo is validated; the file check and download run afterwards.
    ///
    /// Fails with [`CommandErrorCode::Duplicate`] if the same info hash is already added and
    /// [`CommandErrorCode::InvalidInput`] if the metainfo cannot be parsed.
    AddTorrent {
        /// The metainfo, as raw bytes or as a path to a `.torrent` file.
        source: MetainfoSource,
        /// Directory the payload is written to.
        save_path: PathBuf,
        /// Add the torrent in the [`Paused`](crate::snapshot::TorrentState::Paused) state.
        #[serde(default)]
        paused: bool,
        /// If omitted, use the session's allocation mode.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        preallocation: Option<Preallocation>,
        /// Labels to put on the torrent (validated and deduplicated as by
        /// [`normalize_labels`](crate::labels::normalize_labels)); fails with
        /// [`CommandErrorCode::InvalidInput`] if they break its rules.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        labels: Vec<String>,
    },
    /// Adds a torrent from a `magnet:` link. Replies [`CommandOutcome::Added`] at once; the
    /// torrent stays in [`FetchingMetadata`](crate::snapshot::TorrentState::FetchingMetadata)
    /// until a peer sends the metadata.
    ///
    /// Fails with [`CommandErrorCode::Duplicate`] if the same info hash is already added and
    /// [`CommandErrorCode::InvalidInput`] if the link cannot be parsed.
    AddMagnet {
        /// The `magnet:?xt=urn:btih:…` (or `urn:btmh:`) link.
        uri: String,
        /// Directory the payload is written to.
        save_path: PathBuf,
        /// Add the torrent in the [`Paused`](crate::snapshot::TorrentState::Paused) state.
        #[serde(default)]
        paused: bool,
        /// If omitted, use the session's allocation mode.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        preallocation: Option<Preallocation>,
        /// Labels to put on the torrent (validated and deduplicated as by
        /// [`normalize_labels`](crate::labels::normalize_labels)); fails with
        /// [`CommandErrorCode::InvalidInput`] if they break its rules.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        labels: Vec<String>,
    },
    /// Stops transferring: closes the torrent's peers and stops announcing. The torrent keeps
    /// its progress and stays paused across engine restarts until [`Command::Resume`].
    Pause {
        /// The torrent to pause.
        id: TorrentId,
    },
    /// Undoes [`Command::Pause`]. An auto-managed torrent may go to
    /// [`Queued`](crate::snapshot::TorrentState::Queued) until a queue slot frees up.
    Resume {
        /// The torrent to resume.
        id: TorrentId,
    },
    /// Removes the torrent from the engine, optionally deleting its payload files.
    ///
    /// The torrent leaves the snapshot at once and
    /// [`Alert::TorrentRemoved`](crate::alert::Alert::TorrentRemoved) is queued. (A torrent
    /// that is being moved is removed, and the reply sent, only when the move has finished.) Stopping it
    /// and deleting files finish in the background; if that fails, a later
    /// [`Alert::TorrentError`](crate::alert::Alert::TorrentError) reports it. Adding the same
    /// torrent again before the background part ends fails with [`CommandErrorCode::Busy`].
    Remove {
        /// The torrent to remove.
        id: TorrentId,
        /// Also delete the torrent's payload files (the files listed in its metainfo) from
        /// the save path. Without it the payload stays on disk.
        #[serde(default)]
        delete_files: bool,
    },
    /// Replace both rate limits at the selected scope.
    ///
    /// [`LimitScope::Peer`] is not supported yet ([`CommandErrorCode::Unsupported`]).
    SetLimits {
        /// Session-wide, one torrent or one peer.
        scope: LimitScope,
        /// The new limits; a `None` direction is uncapped at this scope.
        limits: Limits,
    },
    /// Sets the download priority of one file. [`FilePriority::Skip`] stops downloading it.
    SetFilePriority {
        /// The torrent that holds the file.
        id: TorrentId,
        /// Zero-based index of the file in the metainfo.
        file_index: FileIndex,
        /// The new priority.
        priority: FilePriority,
    },
    /// Re-hashes the payload already on disk and downloads whatever fails the check.
    Recheck {
        /// The torrent to check.
        id: TorrentId,
    },
    /// Moves the payload to another directory. The torrent shows
    /// [`Moving`](crate::snapshot::TorrentState::Moving) while the files are copied, and the
    /// reply arrives when the move has finished or failed.
    MoveStorage {
        /// The torrent to move.
        id: TorrentId,
        /// The new download directory.
        save_path: PathBuf,
    },
    /// Announces to the trackers (and the DHT) now instead of waiting for the next interval.
    ///
    /// Fails with [`CommandErrorCode::InvalidState`] if the torrent has not been started in
    /// this run (for example, it was added paused). A paused, checking or failed torrent that
    /// has been started replies [`CommandOutcome::Accepted`] but does not announce.
    ForceReannounce {
        /// The torrent to announce.
        id: TorrentId,
    },
    /// Poll a single torrent for the selected detail tables.
    ///
    /// Replies [`CommandOutcome::TorrentDetail`]. This is how a UI reads the peer, tracker
    /// and file tables; the snapshot only carries the list row.
    GetTorrentDetail {
        /// The torrent to sample.
        id: TorrentId,
        /// Which tables to fill.
        include: DetailParts,
    },
    /// Change priorities for multiple files in one request.
    SetFilePriorities {
        /// The torrent that holds the files.
        id: TorrentId,
        /// `(file index, priority)` pairs; files not listed keep their priority.
        files: Vec<(FileIndex, FilePriority)>,
    },
    /// Reorder an auto-managed torrent in the queue.
    QueueMove {
        /// The torrent to move.
        id: TorrentId,
        /// Where to move it.
        to: QueueMove,
    },
    /// Turns queue management on or off for one torrent. A torrent that is not auto-managed
    /// ignores the active-torrent limits and never waits in the queue.
    SetAutoManaged {
        /// The torrent to change.
        id: TorrentId,
        /// Let the session queue start and stop it.
        enabled: bool,
    },
    /// Replace the torrent's seeding goals.
    SetSeedingGoals {
        /// The torrent to change.
        id: TorrentId,
        /// The new goals; they override the session's default goals.
        goals: SeedingGoals,
    },
    /// Remove the override and follow the session's seeding goals again.
    ClearSeedingGoals {
        /// The torrent to change.
        id: TorrentId,
    },
    /// Changes session-wide queue limits and default seeding goals while the engine runs.
    SetSessionSettings {
        /// The fields to change; `None` fields keep their value.
        settings: SessionSettings,
    },
    /// Replaces the torrent's labels with `labels` (an empty list clears them). The list is
    /// validated and deduplicated as by [`normalize_labels`](crate::labels::normalize_labels);
    /// fails with [`CommandErrorCode::InvalidInput`] if it breaks the rules.
    SetLabels {
        /// The torrent to change.
        id: TorrentId,
        /// The new set of labels, in display order.
        labels: Vec<String>,
    },
    /// Downloads pieces in order (from the start of the torrent) instead of rarest first.
    SetSequential {
        /// The torrent to change.
        id: TorrentId,
        /// Request pieces in sequential order.
        enabled: bool,
    },
    /// Replace the torrent's streaming request for a file-relative byte range.
    ///
    /// The engine fetches the range first, with deadlines derived from the playback rate, so a
    /// media player can read the file while it downloads.
    SetStreamingRange {
        /// The torrent that holds the file.
        id: TorrentId,
        /// Zero-based index of the file in the metainfo.
        file: FileIndex,
        /// Byte range within that file, starting at the playback position.
        range: StreamingRange,
        /// Expected playback rate, used to set piece deadlines.
        playback_bytes_per_sec: u64,
    },
    /// Drops the streaming request set by [`Command::SetStreamingRange`].
    ClearStreaming {
        /// The torrent to change.
        id: TorrentId,
    },
}

/// How the engine allocates space for a torrent's payload files.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Preallocation {
    /// Set the file's logical length on its first write.
    Sparse,
    /// Reserve disk space during the initial check when supported by the filesystem.
    Full,
    /// Let writes grow the file as needed.
    None,
}

/// Target of [`Command::QueueMove`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueMove {
    /// One position towards the front.
    Up,
    /// One position towards the back.
    Down,
    /// To the front of the queue.
    Top,
    /// To the back of the queue.
    Bottom,
}

/// Seeding thresholds. Each missing threshold is disabled.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SeedingGoals {
    /// Uploaded / downloaded, in thousandths (1,000 represents a ratio of 1.0).
    pub ratio_milli: Option<u32>,
    /// Seconds spent seeding.
    pub seed_time_secs: Option<u64>,
    /// What happens when either threshold is reached.
    pub action_on_reach: SeedingGoalAction,
}

/// What the engine does with a torrent that reaches a seeding goal.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SeedingGoalAction {
    /// Pause the torrent.
    #[default]
    Pause,
}

/// Partial update to global settings. Omitted fields retain their current values.
/// A zero queue limit disables the corresponding slots for auto-managed torrents.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SessionSettings {
    /// Auto-managed torrents that may download at once.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_downloads: Option<u32>,
    /// Auto-managed torrents that may seed at once.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_seeds: Option<u32>,
    /// Auto-managed torrents that may check their files at once.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_checking: Option<u32>,
    /// Total active slots across classes, including checking.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_limit: Option<u32>,
    /// Default goals for torrents without an override. Replaces both thresholds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seeding_goals: Option<SeedingGoals>,
}

/// A half-open byte range within one file. The engine validates it against the file length.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamingRange {
    /// First byte, relative to the start of the file.
    pub offset: u64,
    /// Length in bytes.
    pub len: u64,
}

/// Selects the tables to sample. Omitted parts default to `false`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct DetailParts {
    /// Fill [`TorrentDetail::peers`].
    pub peers: bool,
    /// Fill [`TorrentDetail::trackers`].
    pub trackers: bool,
    /// Fill [`TorrentDetail::files`].
    pub files: bool,
}

/// Where [`Command::AddTorrent`] reads the metainfo from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetainfoSource {
    /// The bencoded contents of a `.torrent` file.
    Bytes(Vec<u8>),
    /// Path of a `.torrent` file; the engine reads it.
    Path(PathBuf),
}

/// What a [`Command::SetLimits`] applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LimitScope {
    /// The whole session.
    Global,
    /// One torrent. The limit is kept across pause and restart.
    Torrent {
        /// The torrent.
        id: TorrentId,
    },
    /// One peer connection (not supported yet).
    Peer {
        /// The torrent the peer belongs to.
        id: TorrentId,
        /// The connection.
        peer_id: PeerId,
    },
}

/// Rates in bytes per second. A zero limit stops transfer in that direction.
/// A missing limit leaves that scope uncapped, while parent limits still apply.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Limits {
    /// Upload cap in bytes per second.
    pub upload: Option<u64>,
    /// Download cap in bytes per second.
    pub download: Option<u64>,
}

/// Download priority of one file.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FilePriority {
    /// Do not download the file.
    Skip,
    /// Download after normal and high priority files.
    Low,
    /// The default.
    #[default]
    Normal,
    /// Download before normal and low priority files.
    High,
}

/// What `nt_engine::Engine::command` returns.
pub type CommandResult = Result<CommandOutcome, CommandError>;

/// A successful command result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandOutcome {
    /// The add was accepted. Magnet metadata and file checks can complete later.
    Added {
        /// The new torrent's id; use it in later commands and to find its snapshot row.
        id: TorrentId,
    },
    /// The operation was accepted. Its progress is observed through snapshots and alerts.
    Accepted,
    /// The requested detail tables for one torrent.
    TorrentDetail(TorrentDetail),
}

/// A rejected command: a machine-readable code and a message for the user.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Error)]
#[error("{message}")]
pub struct CommandError {
    /// What kind of failure it is.
    pub code: CommandErrorCode,
    /// Human-readable explanation, suitable for an error dialog.
    pub message: String,
}

/// Failure categories of [`CommandError`] and of the error [alerts](crate::alert::Alert).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandErrorCode {
    /// The input is malformed (bad metainfo or magnet link, empty path, bad range, …).
    InvalidInput,
    /// The torrent is already in the engine.
    Duplicate,
    /// No torrent has the given id.
    NotFound,
    /// The engine does not implement the operation.
    Unsupported,
    /// The operation does not fit the torrent's current state (for example, it has not been
    /// started in this run, or a move is already running).
    InvalidState,
    /// A file system operation failed.
    Io,
    /// An earlier operation on the same torrent is still running (a removal or a move).
    Busy,
    /// The engine has shut down.
    EngineStopped,
    /// An unexpected engine failure.
    Internal,
}
