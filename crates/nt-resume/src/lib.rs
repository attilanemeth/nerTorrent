//! Persisted torrent snapshots and checkpoint scheduling.
//!
//! The caller must sync torrent data (fdatasync/FlushFileBuffers) before recording the
//! corresponding verified pieces or partial blocks. Run the codec and blocking store
//! on the disk thread pool, away from async workers.
//!
//! Resume records are caches. Before using one, compare its file and piece counts
//! against trusted metainfo. Check partial bit counts against actual piece lengths,
//! and verify cached v2 layers against metainfo roots before using them for hashing.

#![forbid(unsafe_code)]

mod checkpointer;
mod decode;
mod encode;
mod save_path;
mod store;

pub use checkpointer::{CHECKPOINT_INTERVAL, Checkpointer};
pub use decode::ResumeError;
pub use store::{
    LoadError, has_record, load, load_record, move_checkpoint_to_recovery, remove,
    remove_preserving, write_atomic,
};

use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;
use std::ops::Range;
use std::path::PathBuf;

use nt_core::{Bitfield, Id32, InfoHash, PieceIndex};

/// Version of the bencoded dictionary currently written by this crate.
pub const FORMAT_VERSION: i64 = 1;
/// Maximum bytes in a complete record, including the trailing SHA-256 digest.
pub const MAX_RECORD_BYTES: usize = 32 * 1024 * 1024;
/// Maximum number of banned IP list entries in a snapshot.
pub const MAX_BANNED_PEERS: usize = 16_384;

const MAX_FILES: usize = 1_000_000;
const MAX_PIECES: u32 = 8_000_000;
const MAX_PARTIAL_PIECES: usize = 16_384;
const MAX_LAYERS: usize = 65_536;
const MAX_TRACKERS: usize = 1_024;
const MAX_URL_SEEDS: usize = 1_024;
const MAX_PATH_BYTES: usize = 128 * 1024;
const MAX_URL_BYTES: usize = 8_192;
const MAX_PRIORITY: u8 = 7;
const NANOS_PER_SECOND: u32 = 1_000_000_000;
const FILE_STATE_BYTES: usize = 20;
const MISSING_MTIME_NANOS: u32 = u32::MAX;

/// Timestamp relative to the Unix epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timestamp {
    /// Whole seconds, rounded toward negative infinity.
    pub seconds: i64,
    /// Nanoseconds following the whole seconds, in `0..1_000_000_000`.
    pub nanos: u32,
}

/// File state observed by the caller, in metainfo order.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FileState {
    /// Observed length in bytes. Set to zero when the file is absent.
    pub size: u64,
    /// Observed mtime. Use `None` for a missing file or unavailable mtime.
    /// An absent mtime never validates a file's pieces.
    pub mtime: Option<Timestamp>,
}

/// Lifetime totals and event times.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Stats {
    pub uploaded: u64,
    pub downloaded: u64,
    pub active_secs: u64,
    pub seeding_secs: u64,
    /// Unix seconds at addition, when known.
    pub added_at: Option<i64>,
    /// Unix seconds at completion, when known.
    pub completed_at: Option<i64>,
}

impl Stats {
    /// Returns lifetime totals with the current run's deltas added, capped at
    /// `u64::MAX`. This leaves the saved baseline and both event times intact.
    #[must_use]
    pub fn saturating_add_counters(
        &self,
        uploaded: u64,
        downloaded: u64,
        active_secs: u64,
        seeding_secs: u64,
    ) -> Self {
        Self {
            uploaded: self.uploaded.saturating_add(uploaded),
            downloaded: self.downloaded.saturating_add(downloaded),
            active_secs: self.active_secs.saturating_add(active_secs),
            seeding_secs: self.seeding_secs.saturating_add(seeding_secs),
            added_at: self.added_at,
            completed_at: self.completed_at,
        }
    }
}

/// Platform-specific identity of the volume that holds the save directory.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SaveVolume {
    /// A legacy Unix device number. Treat as unpinned when restoring.
    Unix(u64),
    /// Volume serial from the bound Windows directory.
    Windows(u64),
    /// Canonical path of the mount root on Unix, possibly the filesystem root.
    UnixMount(PathBuf),
}

impl SaveVolume {
    /// Whether this value can be used to bind storage after a restart.
    #[must_use]
    pub fn is_durable(&self) -> bool {
        !matches!(self, Self::Unix(_))
    }
}

/// Torrent state saved after a checkpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeData {
    pub info_hash: InfoHash,
    /// Nonempty save path without NUL. Non-Unicode paths use the host's native encoding.
    pub save_path: PathBuf,
    /// Volume bound at this path, or `None` for a legacy checkpoint.
    pub save_volume: Option<SaveVolume>,
    /// The save location was lost. Saved pieces are candidates for hashing, not trusted data.
    pub needs_revalidation: bool,
    /// Pieces whose verified data was synced when the checkpoint was taken.
    pub have: Bitfield,
    /// Every saved hybrid piece passed both the v1 and v2 checks.
    pub hybrid_verified: bool,
    pub files: Vec<FileState>,
    /// Saved block maps in wire bit order. Each must have at least one set
    /// and one unset bit, and its piece must be absent from `have`.
    pub partial_pieces: BTreeMap<PieceIndex, Bitfield>,
    /// V2 file pieces roots and their per-piece hashes.
    pub piece_layers: BTreeMap<Id32, Vec<Id32>>,
    pub stats: Stats,
    /// Empty for default priorities, otherwise a byte in `0..=7` per file.
    pub file_priorities: Vec<u8>,
    /// Empty for default priorities, otherwise a byte in `0..=7` per piece.
    pub piece_priorities: Vec<u8>,
    /// Banned IP addresses, oldest first when timestamps are unavailable.
    /// Use [`ResumeRecord`] to also save ban metadata.
    pub banned_peers: Vec<IpAddr>,
    /// Outer list order is tier order. Every tier contains at least one URL.
    pub trackers: Vec<Vec<String>>,
    pub url_seeds: Vec<String>,
    pub queue_position: Option<u32>,
    pub paused: bool,
    pub auto_managed: bool,
    pub sequential: bool,
    pub streaming: bool,
}

impl ResumeData {
    /// Starts a snapshot with default optional fields.
    #[must_use]
    pub fn new(
        info_hash: InfoHash,
        save_path: impl Into<PathBuf>,
        have: Bitfield,
        files: Vec<FileState>,
    ) -> Self {
        Self {
            info_hash,
            save_path: save_path.into(),
            save_volume: None,
            needs_revalidation: false,
            have,
            hybrid_verified: false,
            files,
            partial_pieces: BTreeMap::new(),
            piece_layers: BTreeMap::new(),
            stats: Stats::default(),
            file_priorities: Vec::new(),
            piece_priorities: Vec::new(),
            banned_peers: Vec::new(),
            trackers: Vec::new(),
            url_seeds: Vec::new(),
            queue_position: None,
            paused: false,
            auto_managed: false,
            sequential: false,
            streaming: false,
        }
    }

    /// Encodes a snapshot as a bencoded dictionary followed by its raw SHA-256 digest.
    ///
    /// Retains the last [`MAX_BANNED_PEERS`] banned IPs in list order. The caller
    /// supplies the other fields within the v1 format limits (see the crate README).
    /// Decoding rejects invalid or oversized records.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        encode::encode(self, &BTreeMap::new())
    }

    /// Checks the envelope and decodes a bounded snapshot from untrusted bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, ResumeError> {
        Ok(ResumeRecord::decode(bytes)?.data)
    }

    /// Compares file observations and clears every piece that touches a changed file.
    ///
    /// Both file lists must use the same order as the trusted metainfo. Use
    /// `FileState::default()` for a missing file in the middle of the list. A
    /// missing suffix is also treated as changed. The mapping returns a half-open
    /// piece range per affected file using the metainfo's lengths and offsets.
    /// Use an empty range for zero-length files or virtual pad files.
    /// Discard partial maps touching rechecked files as well before restoring them.
    /// With a loss marker, the trusted set is empty and every saved piece needs a hash.
    #[must_use]
    pub fn validate_against(
        &self,
        files_on_disk: &[FileState],
        mut pieces_for_file: impl FnMut(usize) -> Range<u32>,
    ) -> Validation {
        let mut result = Validation {
            trusted_pieces: if self.needs_revalidation {
                Bitfield::new(self.have.len())
            } else {
                self.have.clone()
            },
            files_to_recheck: Vec::new(),
        };
        for index in 0..self.files.len().max(files_on_disk.len()) {
            let saved = self.files.get(index);
            let current = files_on_disk.get(index);
            if saved == current && saved.is_some_and(|file| file.mtime.is_some()) {
                continue;
            }
            result.files_to_recheck.push(index);
            let pieces = pieces_for_file(index);
            for piece in pieces.start..pieces.end.min(self.have.len()) {
                result.trusted_pieces.clear(piece);
            }
        }
        result
    }
}

/// Optional details about a ban supplied by the session.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BanMetadata {
    /// Application-defined reason code, preserved even if the reader does not recognize it.
    pub reason: Option<u32>,
    /// Unix seconds when the ban was applied, as supplied by the caller.
    pub timestamp: Option<i64>,
}

/// A torrent snapshot with optional metadata for its banned IPs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeRecord {
    pub data: ResumeData,
    /// Metadata keyed by IP. Each key must occur in `data.banned_peers`.
    pub ban_metadata: BTreeMap<IpAddr, BanMetadata>,
}

impl ResumeRecord {
    /// Encodes a snapshot with its ban metadata for use with [`write_atomic`].
    ///
    /// Keeps at most [`MAX_BANNED_PEERS`] bans, favoring newer timestamps and
    /// later list entries for ties or missing timestamps. Encodes metadata
    /// only for retained IPs. Other fields must satisfy the same v1 format
    /// limits as in [`ResumeData::encode`].
    pub fn encode(&self) -> Result<Vec<u8>, ResumeError> {
        Ok(encode::encode(&self.data, &self.ban_metadata))
    }

    /// Decodes a bounded snapshot, defaulting omitted ban metadata to an empty map.
    pub fn decode(bytes: &[u8]) -> Result<Self, ResumeError> {
        decode::decode(bytes)
    }
}

fn check_ban_metadata(
    banned_peers: &[IpAddr],
    metadata: &BTreeMap<IpAddr, BanMetadata>,
) -> Result<(), ResumeError> {
    if !metadata.is_empty() {
        let banned: BTreeSet<_> = banned_peers.iter().copied().collect();
        if metadata.keys().any(|ip| !banned.contains(ip)) {
            return Err(ResumeError::InvalidField("ban_metadata.ip"));
        }
    }
    Ok(())
}

/// Pieces that retain trust and file indices requiring a recheck.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Validation {
    pub trusted_pieces: Bitfield,
    pub files_to_recheck: Vec<usize>,
}

#[cfg(test)]
mod tests;
