//! Commands a client sends to the engine, and their results.
//!
//! Send a [`Command`] with `nt_engine::Engine::command`. Most commands only start an
//! operation and reply [`CommandOutcome::Accepted`]; watch the effect in the next
//! [`Snapshot`](crate::snapshot::Snapshot) and in the [alerts](crate::alert).

use std::{fmt, path::PathBuf};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::snapshot::{RateHistory, TorrentDetail};
use crate::{FileIndex, PeerId, TorrentId, TrackerRevision};

/// A request for the engine thread. File paths and input payloads are resolved by the
/// engine, which also checks that the requested operation is valid for the target.
///
/// Every command that names a torrent fails with [`CommandErrorCode::NotFound`] if the
/// engine does not know its id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Command {
    /// Add existing complete payload for read-only cross-seeding. Each torrent
    /// verifies its own data. Missing or corrupt data stops with an error.
    /// Output paths may overlap only with other seed-only entries.
    /// Payload moves, deletion, and downloads are prohibited.
    AddSeed {
        /// Existing local multi-file root, independent of wire metadata.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        root_name: Option<String>,
        /// Sanitized original torrent-relative paths mapped to existing local paths,
        /// using the same longest-prefix rules as [`Command::AddTorrent`].
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        path_mappings: Vec<(String, String)>,
        /// Raw metainfo bytes or a local metainfo path.
        source: MetainfoSource,
        /// Directory containing the existing payload.
        save_path: PathBuf,
        /// Hold verification and network activity until requested.
        #[serde(default)]
        paused: bool,
        /// Validated labels.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        labels: Vec<String>,
    },
    /// Permanently make a paused file torrent seed-only after complete verification
    /// in this run, retaining its identity, counters, settings, and output claim.
    /// Requires all files selected and settled storage. Re-add to regain write access.
    SetSeedOnly {
        /// Torrent to convert.
        id: TorrentId,
    },
    /// Adds a torrent from `.torrent` metainfo. Replies [`CommandOutcome::Added`] with the
    /// new id after validation and a durable library save. File checks and downloads
    /// start after the library is saved.
    ///
    /// An existing info hash returns [`CommandErrorCode::Duplicate`] with its
    /// [`CommandError::existing_id`]. Overlapping output paths return
    /// [`CommandErrorCode::InvalidState`]. Invalid metainfo returns
    /// [`CommandErrorCode::InvalidInput`]. A failed library save returns [`CommandErrorCode::Io`].
    AddTorrent {
        /// The metainfo, as raw bytes or as a path to a `.torrent` file.
        source: MetainfoSource,
        /// Local directory name for an existing multi-file torrent. Changes only
        /// the on-disk root, not the metainfo or info hash. Must be a single
        /// portable path component. Single-file torrents are rejected.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        root_name: Option<String>,
        /// Parsed, sanitized original torrent-relative paths mapped to existing local
        /// paths, using `/`.
        /// Multi-file paths exclude the root. The longest original prefix wins;
        /// mappings do not chain and never move or rename payload on import.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        path_mappings: Vec<(String, String)>,
        /// Final payload directory.
        save_path: PathBuf,
        /// Initial payload directory, with a move to `save_path` once the selected
        /// files are durable. Existing payload only at `save_path` is used in place.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        incomplete_path: Option<PathBuf>,
        /// Add the torrent in the [`Paused`](crate::snapshot::TorrentState::Paused) state.
        #[serde(default)]
        paused: bool,
        /// If omitted, use the session's allocation mode.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        preallocation: Option<Preallocation>,
        /// Initial priorities by zero-based metainfo file index, applied before checking or
        /// transfer. Unlisted files are normal, and the last entry for an index wins.
        /// An out-of-range index returns [`CommandErrorCode::InvalidInput`].
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        file_priorities: Vec<(FileIndex, FilePriority)>,
        /// Labels to put on the torrent (validated and deduplicated as by
        /// [`normalize_labels`](crate::labels::normalize_labels)); fails with
        /// [`CommandErrorCode::InvalidInput`] if they break its rules.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        labels: Vec<String>,
    },
    /// Adds a torrent from a `magnet:` link. Replies [`CommandOutcome::Added`] after a durable
    /// library save. The torrent stays in [`FetchingMetadata`](crate::snapshot::TorrentState::FetchingMetadata)
    /// until a peer sends the metadata.
    ///
    /// An existing info hash returns [`CommandErrorCode::Duplicate`] with its
    /// [`CommandError::existing_id`]. For an ordinary add, cached metadata that identifies
    /// overlapping output paths returns [`CommandErrorCode::InvalidState`]. A held add checks
    /// known output paths at confirmation. An invalid link returns [`CommandErrorCode::InvalidInput`].
    /// A failed library save returns [`CommandErrorCode::Io`].
    AddMagnet {
        /// The `magnet:?xt=urn:btih:…` (or `urn:btmh:`) link.
        uri: String,
        /// Final payload directory.
        save_path: PathBuf,
        /// Initial payload directory, with a move to `save_path` once the selected
        /// files are durable.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        incomplete_path: Option<PathBuf>,
        /// Add the torrent in the [`Paused`](crate::snapshot::TorrentState::Paused) state.
        #[serde(default)]
        paused: bool,
        /// If omitted, use the session's allocation mode.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        preallocation: Option<Preallocation>,
        /// Fetch verified metadata while holding all payload work. The hold survives restart
        /// and is released by [`Command::ConfirmFileSelection`]. While held, `paused` only
        /// records the preferred start mode and discovery is enabled until metadata arrives.
        /// Set `file_priorities` when confirming instead of supplying them with this option.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        select_files_before_download: bool,
        /// Initial priorities by zero-based metainfo file index. Entries override the
        /// magnet's `so=` selection for those indices, and the last entry wins.
        /// An out-of-range index returns [`CommandErrorCode::InvalidInput`] when metadata
        /// is cached. Otherwise validation runs when metadata arrives and reports a
        /// [`TorrentError`](crate::alert::Alert::TorrentError) with that code.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        file_priorities: Vec<(FileIndex, FilePriority)>,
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
    /// [`Alert::TorrentError`](crate::alert::Alert::TorrentError) reports it. Pending payload
    /// deletions are saved with the list and retried in the background on the next start.
    /// If syncing the published list fails, the command is accepted and background cleanup
    /// waits for a durable save. A failure before publication returns [`CommandErrorCode::Io`].
    /// Adding the same torrent or claiming overlapping output can return
    /// [`CommandErrorCode::Busy`] until cleanup completes, including after a cleanup error.
    /// With `delete_files`, a recovery reservation can also return
    /// [`CommandErrorCode::Busy`] and leave the torrent in the library for a retry.
    Remove {
        /// The torrent to remove.
        id: TorrentId,
        /// Also delete the torrent's payload files (the files listed in its metainfo) from
        /// the save path. Without it the payload stays on disk. A pending file selection
        /// preserves any existing payload regardless of this flag.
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
    /// reply arrives after the new path is durably saved or the move fails. A library save
    /// failure returns [`CommandErrorCode::Io`] after the engine tries to move the files back.
    /// A committed move cancels a pending completion move. A request during a move
    /// returns [`CommandErrorCode::Busy`].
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

    /// Replaces the configured tracker tiers and saves the override in the torrent library.
    /// Accepts at most 32 distinct HTTP(S) or UDP URLs of at most 4096 UTF-8 bytes each.
    /// UDP URLs require a port. A completely empty list removes all trackers.
    /// Acceptance waits for removed trackers' in-flight announces to settle.
    /// Requests already handed off for transmission can still arrive.
    /// Existing URLs keep their announce state. A private torrent drops peers when its
    /// active tracker is removed.
    ReplaceTrackers {
        /// Torrent to edit.
        id: TorrentId,
        /// Ordered tiers of announce URLs, with at least one URL per tier.
        tiers: Vec<Vec<String>>,
        /// Apply only if this tracker-list revision is still current. A mismatch returns
        /// [`CommandErrorCode::InvalidState`]. Omit for an unconditional replacement.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        if_current: Option<TrackerRevision>,
    },
    /// Poll a single torrent for the selected detail parts.
    ///
    /// Replies [`CommandOutcome::TorrentDetail`]. Read the tables, piece map and rate
    /// history here independently of the list snapshot.
    /// Returns [`CommandErrorCode::InvalidState`] if a held magnet's requested file list
    /// exceeds the preview limits. Use `Engine::held_magnet_metainfo` to page that list.
    GetTorrentDetail {
        /// The torrent to sample.
        id: TorrentId,
        /// Which parts to fill.
        include: DetailParts,
    },
    /// Reads the sampled session-wide transfer-rate history without advancing the snapshot.
    /// Replies [`CommandOutcome::RateHistory`].
    GetSessionRateHistory,
    /// Durably saves a batch of priorities and releases a magnet's file selection hold.
    /// Known output paths must be available before the library save. A failed save returns
    /// [`CommandErrorCode::Io`] and leaves the active hold in place, unless the new library
    /// was already published and restoring the old one also failed: then the confirmed
    /// selection stays in effect (matching what a restart would load), the reply is still
    /// [`CommandErrorCode::Io`], and the engine keeps retrying the save. Payload checking,
    /// allocation and transfer start only after the selected priorities are installed.
    /// Unlisted files start at normal priority.
    ConfirmFileSelection {
        /// The held torrent.
        id: TorrentId,
        /// Priorities by zero-based metainfo file index. Later entries win. An empty
        /// list selects all files and can be sent while metadata is still fetching.
        files: Vec<(FileIndex, FilePriority)>,
        /// Whether to start paused after confirming.
        paused: bool,
    },
    /// Cancels a pending file selection and removes its magnet entry.
    CancelFileSelection {
        /// The held torrent.
        id: TorrentId,
    },
    /// Change priorities for multiple files in one request. A batch that exceeds available
    /// mailbox capacity returns [`CommandErrorCode::Busy`].
    SetFilePriorities {
        /// The torrent that holds the files.
        id: TorrentId,
        /// `(file index, priority)` pairs. Files not listed keep their priority. Later
        /// entries win, and a bad index leaves the entire selection unchanged.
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
        /// The new goals, including which thresholds follow the session defaults.
        goals: SeedingGoals,
    },
    /// Remove the override and follow the session's seeding goals again.
    ClearSeedingGoals {
        /// The torrent to change.
        id: TorrentId,
    },
    /// Changes queue limits, default seeding goals and public tracker policy while the engine runs.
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

/// Seeding thresholds. Each missing threshold is disabled unless it is inherited.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SeedingGoals {
    /// Uploaded / max(downloaded, verified), in thousandths (1,000 represents a ratio of 1.0).
    pub ratio_milli: Option<u32>,
    /// The torrent stops once its whole seeding seconds exceed this threshold.
    pub seed_time_secs: Option<u64>,
    /// In a torrent override, use the session's ratio threshold instead of `ratio_milli`.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub inherit_ratio: bool,
    /// In a torrent override, use the session's time threshold instead of `seed_time_secs`.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub inherit_time: bool,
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
    /// Announce to every tracker tier for public torrents. Applies to running torrents.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub announce_to_all_tiers: Option<bool>,
    /// Announce to every tracker in each selected tier for public torrents. Applies live.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub announce_to_all_trackers: Option<bool>,
}

/// A half-open byte range within one file. The engine validates it against the file length.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamingRange {
    /// First byte, relative to the start of the file.
    pub offset: u64,
    /// Length in bytes.
    pub len: u64,
}

/// Selects the detail parts to sample. Omitted parts default to `false`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct DetailParts {
    /// Fill [`TorrentDetail::peers`].
    pub peers: bool,
    /// Fill [`TorrentDetail::trackers`].
    pub trackers: bool,
    /// Fill [`TorrentDetail::files`].
    pub files: bool,
    /// Fill [`TorrentDetail::pieces`] when a picker is available.
    pub pieces: bool,
    /// Fill [`TorrentDetail::rate_history`].
    #[serde(alias = "rateHistory")]
    pub rate_history: bool,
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

/// A request to fetch `.torrent` metainfo from an HTTP(S) URL with the engine.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct MetainfoUrl {
    /// The HTTP(S) URL, which may contain a private query string.
    pub url: String,
    /// Optional Cookie header value, sent only while redirects stay on the original origin.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cookie: Option<String>,
}

impl MetainfoUrl {
    /// Creates a request without a cookie.
    #[must_use]
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            cookie: None,
        }
    }
}

impl fmt::Debug for MetainfoUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetainfoUrl").finish_non_exhaustive()
    }
}

/// Validated metainfo returned by the engine's URL fetch.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FetchedMetainfo {
    /// The original `.torrent` bytes, ready for [`MetainfoSource::Bytes`].
    Torrent(Vec<u8>),
    /// A magnet URI from a redirect, ready for [`Command::AddMagnet`].
    Magnet(String),
}

impl fmt::Debug for FetchedMetainfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Torrent(bytes) => f
                .debug_struct("Torrent")
                .field("len", &bytes.len())
                .finish(),
            Self::Magnet(_) => f.write_str("Magnet(..)"),
        }
    }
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
#[allow(
    clippy::large_enum_variant,
    reason = "The public TorrentDetail response is returned by value"
)]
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
    /// Session-wide transfer-rate history for [`Command::GetSessionRateHistory`].
    RateHistory(RateHistory),
}

/// A rejected command: a machine-readable code and a message for the user.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Error)]
#[error("{message}")]
pub struct CommandError {
    /// What kind of failure it is.
    pub code: CommandErrorCode,
    /// Human-readable explanation, suitable for an error dialog.
    pub message: String,
    /// Existing library entry for a [`CommandErrorCode::Duplicate`] add.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub existing_id: Option<TorrentId>,
}

/// Failure categories of [`CommandError`] and of the error [alerts](crate::alert::Alert).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandErrorCode {
    /// The input is malformed (bad metainfo or magnet link, empty path, bad range, …).
    InvalidInput,
    /// An add matched an existing torrent by info hash.
    Duplicate,
    /// No torrent has the given id.
    NotFound,
    /// The engine does not implement the operation.
    Unsupported,
    /// The operation conflicts with the current state (for example, an output path is
    /// already claimed, the torrent has never started, or a move is already running).
    InvalidState,
    /// A file system operation failed.
    Io,
    /// A network request failed, timed out, or was blocked by the destination policy.
    Network,
    /// An earlier operation on the same torrent is still running (a removal or a move).
    Busy,
    /// The engine has shut down.
    EngineStopped,
    /// An unexpected engine failure.
    Internal,
}
