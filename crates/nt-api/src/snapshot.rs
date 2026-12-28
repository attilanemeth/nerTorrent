//! The state a client displays, published by the engine as versioned snapshots.
//!
//! `nt_engine::Engine::snapshot` returns the latest [`Snapshot`]: session totals plus one
//! [`TorrentRow`] per torrent. The engine samples about once a second and publishes on a
//! change to a row, a session field or its accompanying engine status. Command effects on
//! those fields are published before the reply. Identical or failed commands advance the
//! version only if the sampled publication changes. In snapshots from `nt-engine`, the
//! peer and file tables of a [`TorrentSnapshot`] are empty. Poll
//! [`Command::GetTorrentDetail`](crate::command::Command::GetTorrentDetail) for the
//! torrent the user is looking at.
//!
//! Units: rates are bytes per second, sizes and counters are bytes, [`Progress`] is in
//! millionths and ratios are in thousandths.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};

use crate::command::{FilePriority, Limits, SeedingGoalAction};
use crate::id::decimal;
use crate::{FileIndex, PeerId, TorrentId};

/// A coherent session sample. Its version applies to every row in the sample.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    /// Sequence number that strictly increases within one engine instance. A status-only
    /// publication advances it with no changes to the rows or session fields, so its diff
    /// carries only the base and target versions. A new engine starts its own sequence.
    #[serde(with = "decimal")]
    pub version: u64,
    /// Session-wide totals.
    pub session: SessionSnapshot,
    /// Keys must match the embedded torrent IDs.
    pub torrents: BTreeMap<TorrentId, TorrentSnapshot>,
}

/// The list row and detail rows for one torrent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TorrentSnapshot {
    /// The torrent list row.
    pub row: TorrentRow,
    /// Peer table. Empty in snapshots from `nt-engine`; see the [module docs](self).
    pub peers: BTreeMap<PeerId, PeerRow>,
    /// File table. Empty in snapshots from `nt-engine`; see the [module docs](self).
    pub files: BTreeMap<FileIndex, FileRow>,
}

impl TorrentSnapshot {
    /// Starts with empty peer and file tables.
    #[must_use]
    pub fn new(row: TorrentRow) -> Self {
        Self {
            row,
            peers: BTreeMap::new(),
            files: BTreeMap::new(),
        }
    }
}

/// What a torrent is doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TorrentState {
    /// A magnet link waiting for the metadata from peers.
    FetchingMetadata,
    /// Hashing the payload already on disk.
    Checking,
    /// Auto-managed and waiting for a free queue slot.
    Queued,
    /// Paused by the user or by a seeding goal.
    Paused,
    /// Downloading.
    Downloading,
    /// Has every wanted piece and uploads to others.
    Seeding,
    /// Stopped by an error; the message is in [`TorrentRow::error`].
    Error,
    /// A storage move is in progress.
    Moving,
}

/// Payload verification activity, independent of pause and transfer-queue state.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationState {
    /// No verification is requested or running.
    #[default]
    Idle,
    /// Verification is waiting for admission, resources or earlier work to drain.
    Queued,
    /// Verification work has been admitted, including a check at zero progress.
    Checking,
}

impl VerificationState {
    fn is_idle(&self) -> bool {
        *self == Self::Idle
    }
}

/// Heuristic severity based on the torrent's name and file list, ordered from
/// [`None`](Self::None) through [`Caution`](Self::Caution) to [`Danger`](Self::Danger).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContentRisk {
    /// No warning is available. The metadata may be unknown.
    #[default]
    None,
    /// A pattern worth checking that also occurs in legitimate torrents.
    Caution,
    /// A pattern commonly used to disguise or deliver malicious files.
    Danger,
}

impl ContentRisk {
    fn is_none(&self) -> bool {
        *self == Self::None
    }
}

/// Why a file was flagged by the content warning heuristic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContentReason {
    /// Invisible or directional characters in a path component can disguise its name.
    SpoofedName,
    /// A media or document extension is followed by a runnable extension.
    DoubleExtension,
    /// The file is a shortcut, such as a Windows link or an Internet shortcut.
    Shortcut,
    /// A media torrent includes a program.
    ProgramInMedia,
    /// A media torrent includes a program with an installer-like name.
    InstallerNextToMedia,
    /// A media torrent includes a script.
    ScriptInMedia,
    /// A release-like torrent name suggests media, but the largest file is a program or archive.
    NotMediaDespiteName,
}

/// A sampled file that triggered a content warning.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlaggedFile {
    /// Original zero-based metainfo index.
    pub index: FileIndex,
    /// The primary reason the file was flagged.
    pub reason: ContentReason,
    /// Severity of this finding.
    pub risk: ContentRisk,
    /// Root-relative display path, with the torrent name for a single-file torrent.
    /// Older snapshots may omit it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub path: String,
}

/// A heuristic warning about suspicious file names and types in a torrent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContentWarning {
    /// Whether the classifier treated this torrent as media.
    #[serde(default)]
    pub media: bool,
    /// Highest severity across all flagged files.
    pub risk: ContentRisk,
    /// Number of flagged files across the whole torrent.
    pub flagged_files: u32,
    /// Distinct reasons across the whole torrent, including findings outside the sample.
    pub reasons: Vec<ContentReason>,
    /// Up to 20 files, ordered by descending risk, descending size, then ascending index.
    pub samples: Vec<FlaggedFile>,
}

/// The transport of a peer connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PeerTransport {
    /// TCP.
    Tcp,
    /// uTP (BEP 29) over UDP.
    Utp,
}

/// Observed peer stream mode. MSE can also negotiate a plaintext payload stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PeerEncryption {
    /// Unencrypted payload stream.
    Plaintext,
    /// RC4 payload stream (message stream encryption).
    Rc4,
}

/// Connection state from the local client's perspective.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerFlags {
    /// The peer initiated the connection.
    pub incoming: bool,
    /// The remote peer is choking our requests.
    pub peer_choking: bool,
    /// The remote peer is interested in our pieces.
    pub peer_interested: bool,
    /// We are choking the remote peer's requests.
    pub am_choking: bool,
    /// We are interested in the remote peer's pieces.
    pub am_interested: bool,
    /// The peer has stalled in responding to requests.
    pub snubbed: bool,
    /// The peer has all pieces.
    #[serde(default)]
    pub seed: bool,
    /// We have optimistically unchoked this peer. The M1 FCFS choker leaves this false.
    #[serde(default)]
    pub optimistic: bool,
    /// The picker is in endgame and this peer has unanswered block requests.
    #[serde(default)]
    pub endgame: bool,
    /// The peer advertised that it is only uploading.
    #[serde(default)]
    pub upload_only: bool,
    /// The connection was established by hole punching.
    #[serde(default)]
    pub holepunched: bool,
}

/// A fraction in millionths, in the inclusive range 0 to 1,000,000.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u32", into = "u32")]
pub struct Progress(u32);

impl Progress {
    /// Nothing done.
    pub const ZERO: Self = Self(0);
    /// Everything done (1,000,000 millionths).
    pub const COMPLETE: Self = Self(1_000_000);

    /// The value in millionths; divide by 10,000 for a percentage.
    #[must_use]
    pub const fn as_ppm(self) -> u32 {
        self.0
    }
}

impl TryFrom<u32> for Progress {
    type Error = &'static str;

    fn try_from(ppm: u32) -> Result<Self, Self::Error> {
        if ppm > Self::COMPLETE.0 {
            return Err("progress exceeds 1,000,000 millionths");
        }
        Ok(Self(ppm))
    }
}

impl From<Progress> for u32 {
    fn from(progress: Progress) -> Self {
        progress.as_ppm()
    }
}

// The outer option controls field presence. Encode only the inner option for present fields.
fn serialize_optional_change<S, T>(
    change: &Option<Option<T>>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
    T: Serialize,
{
    change
        .as_ref()
        .and_then(Option::as_ref)
        .serialize(serializer)
}

fn deserialize_optional_change<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::deserialize(deserializer).map(Some)
}

// Define each row alongside its patch to keep field coverage, comparison and application in sync.
macro_rules! patchable {
    (
        $(#[$row_doc:meta])*
        $row:ident => $patch:ident {
            identity { $( $(#[$identity_doc:meta])* $identity:ident: $identity_type:ty ),* $(,)? }
            fields { $( $(#[$field_doc:meta])* $field:ident: $type:ty ),* $(,)? }
            optional { $( $(#[$opt_doc:meta])* $opt:ident: $opt_type:ty ),* $(,)? }
        }
    ) => {
        $(#[$row_doc])*
        #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
        pub struct $row {
            $( $(#[$identity_doc])* pub $identity: $identity_type, )*
            $( $(#[$field_doc])* pub $field: $type, )*
            $( $(#[$opt_doc])* pub $opt: Option<$opt_type>, )*
        }

        #[doc = concat!("Field changes for [`", stringify!($row), "`].")]
        /// Outer `None` means unchanged. For nullable fields, `Some(None)` clears the value.
        #[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
        pub struct $patch {
            $(
                #[doc = concat!("New value of [`", stringify!($row), "::", stringify!($field), "`], if it changed.")]
                #[serde(default, skip_serializing_if = "Option::is_none")]
                pub $field: Option<$type>,
            )*
            $(
                #[doc = concat!("New value of [`", stringify!($row), "::", stringify!($opt), "`], if it changed.")]
                #[serde(default, skip_serializing_if = "Option::is_none",
                        serialize_with = "serialize_optional_change",
                        deserialize_with = "deserialize_optional_change")]
                pub $opt: Option<Option<$opt_type>>,
            )*
        }

        impl $row {
            pub(crate) fn changes(&self, next: &Self) -> Option<$patch> {
                // Only materialize a patch for rows where at least one field changed.
                if self == next {
                    return None;
                }
                Some($patch {
                    $($field: changed_field(&self.$field, &next.$field),)*
                    $($opt: changed_field(&self.$opt, &next.$opt),)*
                })
            }

            pub(crate) fn apply_changes(&mut self, patch: &$patch) {
                $(if let Some(value) = &patch.$field { self.$field.clone_from(value); })*
                $(if let Some(value) = &patch.$opt { self.$opt.clone_from(value); })*
            }
        }
    };
}

fn changed_field<T: PartialEq + Clone>(prev: &T, next: &T) -> Option<T> {
    (prev != next).then(|| next.clone())
}

/// Session-wide memory gauges sampled independently. Byte counts can overlap when
/// multiple owners share payloads or a store reservation covers a reported buffer.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SessionMemoryStats {
    /// Store budget unavailable for new reservations, including grants to async waiters.
    pub store_reserved_bytes: u64,
    /// Maximum store budget.
    pub store_limit_bytes: u64,
    /// Download payload held by in-memory pieces before the hash verdict.
    pub piece_buffer_bytes: u64,
    /// Write-through payload queued for disk or held for the read-back verdict.
    pub spill_buffer_bytes: u64,
    /// Logical input bytes in pending, queued and running session hash jobs. Overlaps
    /// `piece_buffer_bytes` and `spill_buffer_bytes` (same payload), and for v2 torrents
    /// per-block leaf hashing is not charged at all; only digests of the fold, read-back
    /// piece checks, layer and metadata hashing are.
    pub hash_job_bytes: u64,
    /// Sum of the read buffer capacities of established peer connections as last seen by
    /// each peer task. Sampled when a peer emits an event, flushes, or reserves read space,
    /// and published only in steps of 4 KiB (or when it reaches 0), so it can lag the live
    /// capacity. Split `Bytes` pinning a buffer's backing memory are not counted.
    pub peer_read_capacity_bytes: u64,
    /// Framed peer writes pending acceptance by the transport. Published in steps of 4 KiB
    /// (or when it reaches 0), so it can lag the live size slightly.
    pub peer_write_pending_bytes: u64,
    /// ESTIMATE, not a measurement: (good + questionable DHT routing nodes) times a fixed
    /// per-node size (64 bytes).
    pub dht_table_bytes: u64,
    /// Payloads of PEX messages pending delivery between torrent and peer tasks.
    pub pex_queue_bytes: u64,
    /// Payload bytes retained in the shared upload read cache.
    pub upload_read_cache_bytes: u64,
    /// Backing storage for active and spare UDP mux receive slabs.
    pub udp_receive_slab_bytes: u64,
    /// Number of notifications waiting in the engine's alert queue.
    pub alert_queue_len: u64,
    /// Bytes of notifications waiting in the engine's alert queue.
    pub alert_queue_bytes: u64,
}

patchable! {
    /// Session-wide rates (bytes per second), payload totals (bytes) and counts.
    #[derive(Default)]
    SessionSnapshot => SessionPatch {
        identity {}
        fields {
            /// Sum of the running torrents' download rates.
            download_rate: u64,
            /// Sum of the running torrents' upload rates.
            upload_rate: u64,
            /// Payload downloaded by all listed torrents.
            downloaded: u64,
            /// Payload uploaded by all listed torrents.
            uploaded: u64,
            /// Torrents in the list.
            torrent_count: u64,
            /// Torrents that are not paused.
            active_torrents: u64,
            /// Paused torrents.
            paused_torrents: u64,
            /// Connected peers of all running torrents.
            peer_count: u64,
            /// Routing-table nodes that answered recently.
            dht_nodes_good: u64,
            /// Routing-table nodes that are stale, unverified or have failed once.
            dht_nodes_questionable: u64,
            /// All torrent networking is suspended because the configured network binding is unavailable.
            #[serde(default)]
            network_interface_unavailable: bool,
            /// Cumulative count of alerts discarded by the engine queue since startup.
            alerts_dropped: u64,
            /// Live memory gauges, in bytes unless stated otherwise.
            #[serde(default)]
            memory: SessionMemoryStats,
        }
        optional {}
    }
}

/// A current tracker rejection that may need user action.
///
/// Appears when an announce or scrape reports a recognized rejection. It stays in
/// [`TorrentRow::tracker_issues`] while any latest result still reports the same issue.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackerIssue {
    /// Opaque identifier assigned from the configured URL and raw rejection text.
    /// Stable within the engine run, including if the issue clears and later recurs.
    #[serde(with = "decimal")]
    pub key: u64,
    /// Scheme, host and effective port of the configured tracker when the issue is reported.
    pub origin: String,
    /// Normalized reason set when the tracker reports a recognized rejection.
    /// The current labels are `client not allowed`, `banned client`, `unregistered torrent`,
    /// `torrent not found`, `passkey invalid`, and `not authorized`.
    pub reason: String,
}

patchable! {
    /// Torrent list data. Rates are in bytes per second, and byte counters match
    /// the engine's payload and verified piece-space counters.
    TorrentRow => TorrentPatch {
        identity {
            /// The torrent's id, the same as its key in [`Snapshot::torrents`].
            id: TorrentId
        }
        fields {
            /// Display name (from the metainfo, or the magnet link until metadata arrives).
            name: String,
            /// Current payload directory.
            save_path: PathBuf,
            /// What the torrent is doing.
            state: TorrentState,
            /// Verification activity. A paused torrent can still verify its payload;
            /// clients should display this phase without changing pause controls.
            #[serde(default, skip_serializing_if = "VerificationState::is_idle")]
            verification: VerificationState,
            /// Fraction of the torrent's bytes that are verified, skipped files included, so a
            /// finished torrent with skipped files stays below 100%.
            progress: Progress,
            /// Payload download rate.
            download_rate: u64,
            /// Payload upload rate.
            upload_rate: u64,
            /// Payload bytes downloaded.
            downloaded: u64,
            /// Payload bytes uploaded.
            uploaded: u64,
            /// Connected peers.
            peers: u64,
            /// Connected peers that have every piece in the torrent, including skipped pieces.
            /// Upload-only peers count when they report full availability.
            seeds: u64,
            /// Connected peers we currently receive payload from (nonzero per-peer download
            /// rate).
            #[serde(default)]
            peers_sending: u64,
            /// Connected peers we currently send payload to (nonzero per-peer upload rate).
            #[serde(default)]
            peers_receiving: u64,
            /// Web seeds with a running download task; zero outside downloading.
            #[serde(default)]
            webseeds_sending: u64,
            /// Settled decisions in the current check, including failed, trusted, and skipped pieces.
            #[serde(default)]
            pieces_checked: u32,
            /// Piece space covered by the current check, or zero when not checking.
            #[serde(default)]
            pieces_check_total: u32,
            /// Verified pieces.
            pieces_have: u32,
            /// Pieces in the torrent (0 until the metadata is known).
            pieces_total: u32,
            /// Verified bytes, including pad files.
            verified_bytes: u64,
            /// Total bytes in the piece space, including pad files.
            total_bytes: u64,
            /// Total size of wanted pieces. A piece shared by wanted and skipped files
            /// contributes its full length. Zero until metadata is known.
            #[serde(default)]
            wanted_bytes: u64,
            /// Verified bytes in wanted pieces. At most [`wanted_bytes`](Self::wanted_bytes).
            #[serde(default)]
            wanted_verified_bytes: u64,
            /// Whether a magnet is held for file selection. Metadata discovery can
            /// run during this hold. Payload work waits for confirmation.
            #[serde(default, skip_serializing_if = "std::ops::Not::not")]
            awaiting_file_selection: bool,
            /// Payload is read-only and may be shared with other seed-only torrents.
            #[serde(default, skip_serializing_if = "std::ops::Not::not")]
            seed_only: bool,
            /// Highest suspicious-content risk, or `None` if no warning is available.
            #[serde(default, skip_serializing_if = "ContentRisk::is_none")]
            content_risk: ContentRisk,
            /// Whether a seeding goal stopped this torrent. An explicit resume clears it.
            /// The current selection can become incomplete after the stop.
            #[serde(default)]
            seeding_goal_reached: bool,
            /// Whether the session queue manages this torrent.
            #[serde(default)]
            auto_managed: bool,
            /// Whether the torrent requests pieces in sequential order.
            #[serde(default)]
            sequential: bool,
            /// The torrent's 20-byte wire info hash as 40 lowercase hex digits (the v1 hash,
            /// or the truncated v2 hash for a v2-only torrent). Empty in JSON from older
            /// engines.
            #[serde(default)]
            info_hash: String,
            /// Payload bytes uploaded over the torrent's whole life (earlier runs included,
            /// when the engine keeps a state directory). [`uploaded`](Self::uploaded) counts
            /// this run only.
            #[serde(default)]
            total_uploaded: u64,
            /// Payload bytes downloaded over the torrent's whole life (see `total_uploaded`).
            #[serde(default)]
            total_downloaded: u64,
            /// Whole lifetime seconds in completed downloading and seeding intervals.
            /// Engine clients can query running intervals separately.
            #[serde(default)]
            active_secs: u64,
            /// Whole lifetime seconds in completed seeding intervals.
            #[serde(default)]
            seeding_secs: u64,
            /// User labels, in display order, without case-insensitive duplicates.
            #[serde(default)]
            labels: Vec<String>,
            /// Current actionable tracker rejections, deduplicated by [`TrackerIssue::key`].
            /// A later success or different failure replaces the outcome for that tracker,
            /// swarm and request type. The list is empty when no matching rejection remains.
            /// Compare keys with the previous row to notify once per appearance. A
            /// [`TorrentPatch::tracker_issues`] value of `Some(vec![])` clears the list.
            #[serde(default, skip_serializing_if = "Vec::is_empty")]
            tracker_issues: Vec<TrackerIssue>,
        }
        optional {
            /// Total size of all content files in bytes, excluding padding. Absent until
            /// metadata is available and in snapshots from older engines.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            content_size: u64,
            /// Final payload directory while a completion move is pending.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            complete_path: PathBuf,
            /// Most recent completion move failure while the move remains pending.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            move_error: String,
            /// Estimated seconds until the download completes, if it can be estimated.
            eta_secs: u64,
            /// Uploaded / downloaded, in thousandths. Absent when undefined.
            ratio_milli: u64,
            /// Error message when [`state`](Self::state) is [`TorrentState::Error`].
            error: String,
            /// Zero-based position, absent when outside the queue or auto-management is off.
            queue_position: u32,
            /// Unix seconds when the torrent was added, once known.
            added_at: i64,
            /// Unix seconds when the torrent first completed, if it did.
            completed_at: i64,
            /// Unix seconds of the most recently sampled payload transfer, if any.
            /// Not persisted across engine restarts.
            activity_date: i64,
        }
    }
}

impl TorrentRow {
    /// Initializes a row before the engine has reported progress or transfer stats.
    #[must_use]
    pub fn new(id: TorrentId, name: String, save_path: PathBuf, state: TorrentState) -> Self {
        Self {
            id,
            name,
            save_path,
            state,
            verification: VerificationState::Idle,
            progress: Progress::ZERO,
            download_rate: 0,
            upload_rate: 0,
            downloaded: 0,
            uploaded: 0,
            peers: 0,
            seeds: 0,
            peers_sending: 0,
            peers_receiving: 0,
            webseeds_sending: 0,
            pieces_checked: 0,
            pieces_check_total: 0,
            pieces_have: 0,
            pieces_total: 0,
            verified_bytes: 0,
            total_bytes: 0,
            content_size: None,
            wanted_bytes: 0,
            wanted_verified_bytes: 0,
            awaiting_file_selection: false,
            content_risk: ContentRisk::None,
            seed_only: false,
            seeding_goal_reached: false,
            auto_managed: false,
            sequential: false,
            info_hash: String::new(),
            total_uploaded: 0,
            total_downloaded: 0,
            active_secs: 0,
            seeding_secs: 0,
            labels: Vec::new(),
            tracker_issues: Vec::new(),
            complete_path: None,
            move_error: None,
            eta_secs: None,
            ratio_milli: None,
            error: None,
            queue_position: None,
            added_at: None,
            completed_at: None,
            activity_date: None,
        }
    }
}

patchable! {
    /// An active peer connection. Rates are in bytes per second.
    PeerRow => PeerPatch {
        identity {}
        fields {
            /// Remote address.
            addr: SocketAddr,
            /// Connection state.
            flags: PeerFlags,
            /// Rate we download from this peer.
            download_rate: u64,
            /// Rate we upload to this peer.
            upload_rate: u64,
            /// TCP or uTP.
            transport: PeerTransport,
            /// Whether the payload stream is encrypted.
            encryption: PeerEncryption,
        }
        optional {
            /// Client name, if the peer reported one.
            client: String,
            /// Availability reported by the peer, if known.
            progress: Progress,
        }
    }
}

patchable! {
    /// A content file identified by its original metainfo index.
    FileRow => FilePatch {
        identity {}
        fields {
            /// Path relative to the torrent's storage root.
            path: PathBuf,
            /// File length in bytes.
            size: u64,
            /// Fraction of the file verified.
            progress: Progress,
            /// Download priority.
            priority: FilePriority,
        }
        optional {}
    }
}

/// A point-in-time sample returned by [`GetTorrentDetail`](crate::command::Command::GetTorrentDetail).
///
/// Each unrequested table is empty and optional parts are omitted. Settings and counts
/// are always included.
/// Detail samples are polled independently of the versioned [`Snapshot`] stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TorrentDetail {
    /// The sampled torrent.
    pub id: TorrentId,
    /// Configured caps at torrent scope, in bytes per second.
    #[serde(default)]
    pub limits: Limits,
    /// Seeding goals in effect and where they come from.
    #[serde(default)]
    pub seeding_goals: SeedingGoalsView,
    /// BEP 47 symlink counts.
    #[serde(default)]
    pub symlinks: SymlinkCounts,
    /// Warning for the whole torrent, independent of the requested tables. Absent while
    /// metadata is unknown or when the heuristic finds no suspicious files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_warning: Option<ContentWarning>,
    /// Connected peers, if [`DetailParts::peers`](crate::command::DetailParts::peers) was set.
    #[serde(default)]
    pub peers: Vec<PeerSnapshot>,
    /// Trackers, if [`DetailParts::trackers`](crate::command::DetailParts::trackers) was set.
    #[serde(default)]
    pub trackers: Vec<TrackerSnapshot>,
    /// Files, if [`DetailParts::files`](crate::command::DetailParts::files) was set.
    #[serde(default)]
    pub files: Vec<FileSnapshot>,
    /// Packed piece states. Available when requested and the torrent actor has metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pieces: Option<PieceMap>,
    /// Transfer-rate history. Present when requested, even if it is empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_history: Option<RateHistory>,
}

/// Up to 2,097,152 pieces (512 KiB packed). Pieces appear in metainfo order.
///
/// Piece `i` is in byte `i / 4`, shifted right by `2 * (i % 4)` and masked
/// with `3`. The codes are 0 missing, 1 verified, 2 downloading (requested or
/// received blocks awaiting verification), 3 skipped (only skipped files).
/// Verified takes precedence over skipped, then downloading.
///
/// Deserialization checks the padded base64 length before decoding and requires
/// exactly `ceil(piece_count / 4)` decoded bytes and zero unused bits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PieceMap {
    /// Number of pieces represented by the map.
    pub piece_count: u32,
    /// Packed bytes, serialized as a padded standard base64 string. The unused
    /// high bits of the final byte are zero.
    #[serde(serialize_with = "serialize_packed")]
    pub packed: Vec<u8>,
}

fn serialize_packed<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
    s.serialize_str(&STANDARD.encode(bytes))
}

impl<'de> Deserialize<'de> for PieceMap {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        const MAX_PACKED_BYTES: u32 = 512 * 1024;

        #[derive(Deserialize)]
        #[serde(rename = "PieceMap")]
        struct EncodedPieceMap<'a> {
            piece_count: u32,
            #[serde(borrow)]
            packed: Cow<'a, str>,
        }

        let EncodedPieceMap {
            piece_count,
            packed,
        } = EncodedPieceMap::deserialize(d)?;
        let expected = piece_count.div_ceil(4);
        if expected > MAX_PACKED_BYTES {
            return Err(D::Error::custom("piece map exceeds 512 KiB"));
        }
        let expected = expected as usize;
        if packed.len() != expected.div_ceil(3) * 4 {
            return Err(D::Error::custom("incorrect base64 piece map length"));
        }
        let packed = STANDARD
            .decode(packed.as_bytes())
            .map_err(D::Error::custom)?;
        if packed.len() != expected {
            return Err(D::Error::custom("incorrect decoded piece map length"));
        }
        let last_pieces = piece_count % 4;
        if last_pieces != 0
            && packed
                .last()
                .is_some_and(|byte| byte >> (2 * last_pieces) != 0)
        {
            return Err(D::Error::custom("nonzero unused piece map bits"));
        }
        Ok(Self {
            piece_count,
            packed,
        })
    }
}

/// One transfer-rate sample in payload bytes per second.
///
/// Engine histories round rates down to a multiple of 1,024 B/s and cap each
/// direction at `u32::MAX` KiB/s.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RateSample {
    /// Download rate.
    pub download: u64,
    /// Upload rate.
    pub upload: u64,
}

/// In-memory transfer-rate samples ordered from oldest to newest.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RateHistory {
    /// Elapsed engine seconds at the end of the last one-second interval.
    /// Zero if no traffic has been sampled yet. The last completed ten-second interval
    /// ends at this value rounded down to a multiple of ten.
    pub sampled_through: u64,
    /// Up to 300 consecutive one-second samples. Missing ticks are zero.
    pub one_second: Vec<RateSample>,
    /// Up to 180 completed ten-second averages, rounded down, including idle seconds.
    pub ten_seconds: Vec<RateSample>,
}

/// Effective seeding goals for the torrent. Missing thresholds are disabled.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SeedingGoalsView {
    /// Uploaded / max(downloaded, verified), in thousandths (1,000 represents 1.0). Wider than
    /// `SeedingGoals::ratio_milli` (`u32`): goals set through the API widen losslessly, while a
    /// ratio read from the session is converted with saturation (see `nt-engine`).
    pub ratio_milli: Option<u64>,
    /// Seconds spent seeding.
    pub seed_time_secs: Option<u64>,
    /// What happens when a threshold is reached.
    pub action_on_reach: SeedingGoalAction,
    /// Which thresholds follow the session defaults.
    pub source: SeedingGoalsSource,
}

/// Where a torrent's seeding goals come from.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SeedingGoalsSource {
    /// The session defaults ([`SessionSettings::seeding_goals`](crate::command::SessionSettings::seeding_goals)).
    #[default]
    Inherited,
    /// Set for this torrent with [`Command::SetSeedingGoals`](crate::command::Command::SetSeedingGoals).
    Custom,
    /// The ratio follows the session default and the time threshold is custom or disabled.
    RatioInherited,
    /// The time follows the session default and the ratio threshold is custom or disabled.
    TimeInherited,
}

/// Latest BEP 47 symlink counts reported by the torrent.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SymlinkCounts {
    /// Links created during this run of the torrent.
    pub created: u32,
    /// Links left alone by the last creation pass (already present, unsupported or neutralised).
    pub skipped: u32,
    /// Creation, removal and ownership record errors during this run of the torrent.
    pub errors: u32,
}

/// An active peer connection sampled for the torrent detail view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerSnapshot {
    /// Remote address.
    pub addr: SocketAddr,
    /// Client display label, if known. The producer strips control characters and
    /// bounds the UTF-8 byte length before publishing it.
    pub client: Option<String>,
    /// Connection state.
    pub flags: PeerFlags,
    /// Upload rate in bytes per second.
    pub up_rate: u64,
    /// Download rate in bytes per second.
    pub down_rate: u64,
    /// Piece availability reported by the peer, if known.
    pub progress: Option<Progress>,
    /// TCP or uTP.
    pub transport: PeerTransport,
    /// Whether the negotiated peer payload stream is encrypted.
    pub encrypted: bool,
    /// How the peer was found.
    pub source: PeerSource,
}

/// How the peer connection was discovered or initiated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PeerSource {
    /// A tracker announce.
    Tracker,
    /// The DHT.
    Dht,
    /// Peer exchange with another peer.
    Pex,
    /// Local Service Discovery on the LAN.
    Lsd,
    /// The peer connected to us.
    Incoming,
    /// Added by hand (for example `x.pe` in a magnet link).
    Manual,
    /// A hole-punched connection.
    Holepunch,
}

/// A configured tracker and its most recent known state for this torrent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackerSnapshot {
    /// Announce URL.
    pub url: String,
    /// Zero-based announce tier in the torrent's tracker list.
    pub tier: u32,
    /// Result of the latest announce.
    pub status: TrackerStatus,
    /// Message of the latest failed announce.
    pub last_error: Option<String>,
    /// Seeders reported by the tracker, if known.
    pub seeders: Option<u32>,
    /// Leechers reported by the tracker, if known.
    pub leechers: Option<u32>,
    /// Completed downloads in the latest successful scrape, if any.
    pub downloaded: Option<u32>,
    /// Seconds from sampling until the next scheduled announce, rounded up.
    /// Zero means due and `None` means no announce is scheduled.
    pub next_announce_secs: Option<u64>,
    /// Seconds elapsed at sampling since the last announce attempt started.
    /// `None` means no attempt has been made.
    pub last_announce_secs: Option<u64>,
}

/// State of one tracker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrackerStatus {
    /// No announce has been sent yet.
    NotContacted,
    /// An announce is in flight.
    Updating,
    /// The latest announce succeeded.
    Working,
    /// The latest announce failed; see [`TrackerSnapshot::last_error`].
    Error,
    /// The engine does not announce to this tracker (for example, trackers are disabled).
    Disabled,
}

/// Verified progress and priority for one original metainfo index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileStatus {
    /// Original zero-based metainfo index.
    pub index: FileIndex,
    /// Bytes in this file covered by verified pieces.
    pub downloaded: u64,
    /// Fraction of the file verified. A zero-length file is complete.
    pub progress: Progress,
    /// Download priority.
    pub priority: FilePriority,
}

/// A content file in the torrent detail view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileSnapshot {
    /// Original zero-based metainfo index.
    pub index: FileIndex,
    /// Display path relative to the torrent's storage root.
    pub path: String,
    /// Total file length in bytes.
    pub size: u64,
    /// Bytes in this file covered by verified pieces.
    pub downloaded: u64,
    /// Fraction of the file verified. A zero-length file is complete.
    pub progress: Progress,
    /// Download priority.
    pub priority: FilePriority,
    /// Primary reason when this file appears in [`ContentWarning::samples`].
    /// Other files may contribute to the warning count and reasons.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flag: Option<ContentReason>,
}
