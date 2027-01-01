//! Resume data on disk: what the torrent actor persists and how it trusts it again.
//!
//! File sizes and mtimes (checkpoint and load) come from the torrent's bound storage handles,
//! not from the save path name (a swapped root must not vouch for old data).
//!
//! Files live in `<state_dir>/resume/`: `nt-resume`'s `<kind>-<hash>.resume` record per
//! torrent, plus `<info-hash>.info` for magnet torrents (the raw `info` dictionary, so a
//! restart does not fetch the metadata again). Everything here is blocking and runs on the
//! disk pool (checkpoints) or a blocking task (loads), never on an async worker.
//!
//! Rules (ARCHITECTURE.md §4.6 and §7):
//!
//! * A piece is in a record's `have` set only if its data was written before the record's
//!   `fdatasync`. The actor captures the bitfield first, then submits the flush, and the
//!   record is written only after the flush succeeded (see `torrent.rs`).
//! * A record is a cache. It is used only if it names the same torrent, the same piece and
//!   file counts and the same save path. Pieces that touch a file whose size or mtime differs
//!   from the record (or that is missing, or has no mtime) are cleared from the trusted set
//!   and checked against the disk again; so is every other piece of such a file.
//! * After a known storage loss, the old checkpoint is marked in the state directory
//!   without querying the payload. Its have-set is only a list of pieces to hash.
//! * A partial-piece block map lists only blocks of write-through pieces whose write had
//!   completed when the actor captured the record, so the same sync covers them. On load a map
//!   is kept if every file under its piece exists with its exact length; the mtime is not
//!   consulted (it moves with every later write, which would drop every map after `kill -9`).
//!   The piece hash at completion is the authority: stale or altered blocks only cost a re-fetch.

use std::borrow::Cow;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::net::IpAddr;
use std::ops::{Range, RangeInclusive};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use std::collections::{BTreeMap, HashSet};

use nt_core::{Bitfield, Id20, Id32, InfoHash, PieceIndex};
use nt_metainfo::Metainfo;
use nt_picker::Priority;
use nt_resume::{BanMetadata, FileState, ResumeData, ResumeRecord, SaveVolume, Stats, Timestamp};
use nt_storage::{FileStat, OutputMutationTracker, StorageLayout, bound::SaveDirectory};
use tracing::{info, warn};

use crate::fdlimit::{DiskErr, StorageCheck};
use crate::file_table::{Coverage, FileTable, FileTableRequest};

pub(crate) mod checkpoint_executor;

/// `BanMetadata::reason` of a peer banned for sending corrupt data.
pub(crate) const BAN_CORRUPT: u32 = 1;

/// Directory of the resume files under the session's state directory.
pub(crate) fn dir(state_dir: &Path) -> PathBuf {
    state_dir.join("resume")
}

/// Selection and verified progress as of the last durable checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointProgress {
    /// Number of pieces described by the metainfo.
    pub pieces_total: u32,
    /// Total bytes reported by the torrent's metainfo.
    pub total_bytes: u64,
    /// Bytes in verified pieces, including skipped ones.
    pub verified_bytes: u64,
    /// Full lengths of pieces wanted by the checkpoint's file priorities.
    pub wanted_bytes: u64,
    /// Bytes in verified wanted pieces.
    pub wanted_verified_bytes: u64,
}

/// Selection and progress for a torrent with metadata but no running actor.
#[derive(Debug)]
pub struct StoppedSelection {
    /// Progress of the effective selection in piece space.
    pub progress: CheckpointProgress,
    /// Whether a checkpoint matched this layout and save path.
    pub checkpointed: bool,
    /// Effective priorities by metainfo index. Empty means every file uses the default.
    pub file_priorities: Vec<Priority>,
    checkpoint: Option<CheckpointFiles>,
}

#[derive(Debug)]
struct CheckpointFiles {
    have: Bitfield,
    partial: BTreeMap<PieceIndex, Bitfield>,
}

impl StoppedSelection {
    /// Samples the saved priorities and matching resume checkpoint in metainfo order.
    #[must_use]
    pub fn file_table(&self, meta: &Metainfo, mut request: FileTableRequest) -> FileTable {
        request.completed_bytes &= self.checkpoint.is_some();
        FileTable::sample(
            meta,
            request,
            |index| self.file_priorities.get(index).copied().unwrap_or_default(),
            self.checkpoint
                .as_ref()
                .is_some_and(|checkpoint| checkpoint.have.is_full()),
            |piece| {
                let Some(checkpoint) = &self.checkpoint else {
                    return Coverage::Missing;
                };
                if checkpoint.have.get(piece.0) {
                    return Coverage::Full;
                }
                checkpoint
                    .partial
                    .get(&piece)
                    .filter(|bits| bits.len() == nt_core::blocks_in_piece(meta.piece_len(piece)))
                    .map_or(Coverage::Missing, |bits| {
                        Coverage::Blocks(Cow::Borrowed(bits))
                    })
            },
        )
    }
}

pub(crate) fn stopped_selection(
    dir: Option<&Path>,
    meta: &Metainfo,
    root: &Path,
    symlinks: nt_storage::SymlinkPolicy,
    ranges: &[RangeInclusive<u32>],
    overrides: &[(usize, Priority)],
    resume_priorities: bool,
) -> Option<StoppedSelection> {
    use crate::select::{add_priorities, meta_to_layout, saved_priorities};

    let layout = crate::session::layout_for(meta, symlinks).ok()?;
    let data = dir.and_then(|dir| nt_resume::load(dir, meta.info_hash).ok().flatten());
    let priorities = data
        .as_ref()
        .filter(|_| resume_priorities)
        .and_then(|data| saved_priorities(&layout, &data.file_priorities))
        .or_else(|| {
            let by_meta = crate::torrent::select_only(meta.files.len(), ranges);
            add_priorities(meta, &layout, by_meta, overrides)
        });
    let have = data
        .as_ref()
        .filter(|data| {
            data.save_path == absolute(root)
                && data.files.len() == layout.files().len()
                && (data.have.len() == meta.num_pieces() || is_invalidated(data))
        })
        .map(|data| &data.have);
    let needs_revalidation = data.as_ref().is_some_and(|data| data.needs_revalidation);
    let trusted = have.filter(|_| !needs_revalidation);
    let progress = selection_progress(meta, &layout, priorities.as_deref().unwrap_or(&[]), trusted);
    let file_priorities = priorities.map_or_else(Vec::new, |priorities| {
        meta_to_layout(meta, &layout)
            .into_iter()
            .map(|index| priorities[index])
            .collect()
    });
    let checkpointed = have.is_some();
    let checkpoint = data
        .filter(|data| checkpointed && !needs_revalidation && !is_invalidated(data))
        .map(|data| CheckpointFiles {
            have: data.have,
            partial: data.partial_pieces,
        });
    Some(StoppedSelection {
        progress,
        checkpointed,
        file_priorities,
        checkpoint,
    })
}

fn selection_progress(
    meta: &Metainfo,
    layout: &StorageLayout,
    priorities: &[Priority],
    have: Option<&Bitfield>,
) -> CheckpointProgress {
    let pieces_total = meta.num_pieces();
    let selected = if priorities.contains(&Priority::Skip) {
        crate::select::piece_priorities(layout, priorities)
    } else {
        Vec::new()
    };
    let has_piece = |piece| have.is_some_and(|have| have.get(piece));
    let verified = have.map_or(0, Bitfield::count_ones);
    let mut wanted = pieces_total;
    let mut wanted_have = verified;
    for (piece, priority) in selected.iter().enumerate() {
        if *priority == Priority::Skip {
            wanted -= 1;
            wanted_have -= u32::from(has_piece(piece as u32));
        }
    }
    let piece_len = u64::from(meta.piece_length);
    let mut progress = CheckpointProgress {
        pieces_total,
        total_bytes: meta.total_length,
        verified_bytes: u64::from(verified) * piece_len,
        wanted_bytes: u64::from(wanted) * piece_len,
        wanted_verified_bytes: u64::from(wanted_have) * piece_len,
    };
    for &(piece, len) in crate::v2::short_pieces(meta).iter() {
        let deficit = piece_len - u64::from(len);
        let have = has_piece(piece);
        if have {
            progress.verified_bytes -= deficit;
        }
        if selected.get(piece as usize) != Some(&Priority::Skip) {
            progress.wanted_bytes -= deficit;
            if have {
                progress.wanted_verified_bytes -= deficit;
            }
        }
    }
    progress
}

/// Migrate only the time counters, preserving the have-set and file validation data.
pub(crate) fn migrate_legacy_seed_stop(
    dir: &Path,
    meta: &Metainfo,
    root: &Path,
    boundary: u64,
) -> io::Result<()> {
    let Some(target) = boundary.checked_add(1) else {
        return Ok(());
    };
    let mut record = match nt_resume::load_record(dir, meta.info_hash) {
        Ok(Some(record)) => record,
        Err(nt_resume::LoadError::Io(error)) => return Err(error),
        // Absent or invalid checkpoints are already handled by the normal verification path.
        _ => return Ok(()),
    };
    let data = &mut record.data;
    if data.save_path == absolute(root)
        && (data.have.len() == meta.num_pieces() || is_invalidated(data))
        && data.stats.seeding_secs < target
    {
        let stats = &mut data.stats;
        stats.active_secs = stats
            .active_secs
            .saturating_sub(stats.seeding_secs)
            .saturating_add(target);
        stats.seeding_secs = target;
        let bytes = record.encode().map_err(io::Error::other)?;
        nt_resume::write_atomic(dir, meta.info_hash, &bytes)?;
    }
    Ok(())
}

/// Seconds since the Unix epoch.
pub(crate) fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

/// What a valid record gives back to a starting torrent.
#[derive(Debug)]
pub(crate) struct Restored {
    /// Pieces to count as verified without reading them.
    pub(crate) trusted: Bitfield,
    /// Pieces to read and hash: every piece that touches a changed file.
    pub(crate) recheck: Bitfield,
    /// With a loss marker, scan all wanted pieces plus these saved candidates.
    pub(crate) revalidation_candidates: Option<Bitfield>,
    /// Number of files whose size or mtime did not match.
    pub(crate) files_changed: usize,
    /// Banned addresses with their metadata.
    pub(crate) bans: Vec<(IpAddr, BanMetadata)>,
    /// Lifetime totals of earlier runs.
    pub(crate) stats: Stats,
    /// Block maps of partially downloaded pieces whose files exist with their exact length.
    /// Not yet checked against the piece's block count (the caller knows the piece lengths).
    pub(crate) partial: BTreeMap<PieceIndex, Bitfield>,
}

/// What one checkpoint writes. The bitfield was captured before the data was synced.
#[derive(Debug)]
pub(crate) struct Snapshot {
    pub(crate) info_hash: InfoHash,
    pub(crate) save_path: PathBuf,
    pub(crate) save_volume: Option<SaveVolume>,
    pub(crate) have: Bitfield,
    pub(crate) hybrid_verified: bool,
    pub(crate) bans: Vec<(IpAddr, BanMetadata)>,
    pub(crate) stats: Stats,
    /// Blocks of write-through pieces that were written before the data was synced.
    pub(crate) partial: BTreeMap<PieceIndex, Bitfield>,
    /// The torrent is paused: it stays paused after a restart.
    pub(crate) paused: bool,
    /// One byte per layout file (see `select::priority_byte`); empty if all are default.
    pub(crate) file_priorities: Vec<u8>,
    /// Pieces are requested in ascending order.
    pub(crate) sequential: bool,
}

/// What [`load`] found besides the trusted pieces: facts that outlive a distrusted record.
#[derive(Debug, Default)]
pub(crate) struct Loaded {
    /// No payload files exist and there is no data checkpoint to recover.
    pub(crate) payload_absent: bool,
    /// `None`: do a full check.
    pub(crate) restored: Option<Restored>,
    /// The record's `paused` bit.
    pub(crate) paused: bool,
    /// The record's file priorities, one byte per layout file; empty if none were saved.
    pub(crate) file_priorities: Vec<u8>,
    /// The record's `sequential` bit.
    pub(crate) sequential: bool,
}

/// The save path as stored and compared: absolute (not canonicalized, nothing needs to exist).
pub(crate) fn absolute(path: &Path) -> PathBuf {
    let p = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    if p.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        p
    }
}

/// Captures the binding of an open save directory. Call on a blocking worker.
///
/// # Errors
/// On Unix, returns an error if the path no longer names this handle or its mount
/// cannot be inspected.
pub fn save_volume(root: &SaveDirectory, _path: &Path) -> io::Result<SaveVolume> {
    #[cfg(unix)]
    return root.mount_root(_path).map(SaveVolume::UnixMount);
    #[cfg(windows)]
    return Ok(SaveVolume::Windows(root.volume_id()));
}

/// Captures a library binding without creating the save path. If the path has yet
/// to be created, the nearest existing directory determines the binding. The
/// boolean records that only a suffix is missing. Call on a blocking worker.
///
/// # Errors
/// Returns an error if no existing directory can safely be opened and inspected.
pub fn capture_save_location(
    path: &Path,
    allowed: Option<&Path>,
) -> io::Result<(SaveVolume, bool)> {
    let path = absolute(path);
    if allowed.is_some_and(|root| !path.starts_with(root)) {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    for candidate in path.ancestors() {
        let absent = candidate != path;
        // Local save paths may use existing aliases above the missing suffix.
        // The target itself and confined chains still refuse symlinks.
        let resolved;
        let candidate = if absent && allowed.is_none() {
            match candidate.canonicalize() {
                Ok(path) => {
                    resolved = path;
                    resolved.as_path()
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            }
        } else {
            candidate
        };
        let scope = allowed.map(|root| {
            if root.starts_with(candidate) {
                candidate
            } else {
                root
            }
        });
        match SaveDirectory::open_within(candidate, scope, false) {
            Ok(root) => return Ok((save_volume(&root, candidate)?, absent)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Err(io::ErrorKind::NotFound.into())
}

/// Opens a saved root, creating a previously absent suffix only on the pinned volume.
#[cfg(test)]
pub(crate) fn open_save_location(
    path: &Path,
    allowed: Option<&Path>,
    expected: Option<&SaveVolume>,
    create_missing: bool,
) -> io::Result<SaveDirectory> {
    open_save_location_tracked(path, allowed, expected, create_missing, None)
}

/// Opens a saved root and attaches the owner's mutation tracker before any
/// previously absent suffix is created.
pub(crate) fn open_save_location_tracked(
    path: &Path,
    allowed: Option<&Path>,
    expected: Option<&SaveVolume>,
    create_missing: bool,
    output_mutations: Option<OutputMutationTracker>,
) -> io::Result<SaveDirectory> {
    if let Some(expected) = expected.filter(|_| create_missing) {
        let root = SaveDirectory::open_within_checking_parent_tracked(
            path,
            allowed,
            true,
            |parent, path| {
                if save_volume(parent, path)? != *expected {
                    return Err(io::Error::new(
                        io::ErrorKind::NotFound,
                        "the saved mount is unavailable",
                    ));
                }
                Ok(())
            },
            output_mutations,
        )?;
        root.sync_new_root_parents()?;
        return Ok(root);
    }
    SaveDirectory::open_within_tracked(path, allowed, false, output_mutations)
}

/// A damaged checkpoint supplies no file evidence, but an I/O failure can be retried.
fn binding_record(dir: &Path, hash: InfoHash) -> io::Result<Option<ResumeRecord>> {
    match nt_resume::load_record(dir, hash) {
        Ok(record) => Ok(record),
        Err(nt_resume::LoadError::Io(error)) => Err(error),
        Err(_) => Ok(None),
    }
}

/// Marks the last checkpoint without consulting the lost volume. If there is no usable
/// checkpoint for this path, there is nothing at this binding that fast resume could trust.
pub(crate) fn mark_storage_loss(dir: &Path, hash: InfoHash, path: &Path) -> io::Result<()> {
    let Some(mut record) = binding_record(dir, hash)?.filter(|r| r.data.save_path == path) else {
        return Ok(());
    };
    record.data.needs_revalidation = true;
    let bytes = record.encode().map_err(io::Error::other)?;
    nt_resume::write_atomic(dir, hash, &bytes)
}

/// Records a newly bound volume before any payload mutation. A matching legacy
/// checkpoint keeps its bits and file observations. A fresh binding observes no files.
pub(crate) fn write_binding(
    dir: &Path,
    hash: InfoHash,
    path: PathBuf,
    volume: SaveVolume,
    pieces: u32,
    added_at: Option<i64>,
) -> io::Result<()> {
    let mut record = binding_record(dir, hash)?.unwrap_or_else(|| {
        // The caller has already checked the bound volume independently.
        ResumeRecord {
            data: ResumeData::new(hash, path.clone(), Bitfield::new(pieces), Vec::new()),
            ban_metadata: BTreeMap::new(),
        }
    });
    let data = &mut record.data;
    data.stats.added_at = data.stats.added_at.or(added_at);
    if data.save_path != path
        || data
            .save_volume
            .as_ref()
            .is_some_and(|expected| expected.is_durable() && *expected != volume)
    {
        data.save_path = path;
        data.have = Bitfield::new(pieces);
        data.hybrid_verified = false;
        data.partial_pieces.clear();
        // The codec needs a file slot for each saved priority. These placeholders
        // contain no observations from the previous location.
        data.files = vec![FileState::default(); data.file_priorities.len()];
        if data.piece_priorities.len() != pieces as usize {
            data.piece_priorities.clear();
        }
    }
    data.save_volume = Some(volume);
    // A synced record also needs durable directory entries. Always include the
    // parent of resume/ because another torrent or metadata write may have made it.
    #[cfg(unix)]
    let absolute_dir = absolute(dir);
    #[cfg(unix)]
    let dir = absolute_dir.as_path();
    #[cfg(unix)]
    let parents = {
        let mut parents = Vec::new();
        for parent in dir.ancestors().skip(1) {
            parents.push(parent);
            if parent.try_exists()? {
                break;
            }
        }
        parents
    };
    fs::create_dir_all(dir)?;
    let bytes = record.encode().map_err(io::Error::other)?;
    nt_resume::write_atomic(dir, hash, &bytes)?;
    #[cfg(unix)]
    for parent in parents {
        File::open(parent)?.sync_all()?;
    }
    Ok(())
}

pub(crate) const NO_LEGACY_PAYLOAD: &str =
    "the checkpoint has no matching payload evidence on this volume";

/// A legacy checkpoint needs positive evidence on the bound volume before it can
/// establish a pin. No wholly-owned pieces does not make an empty location evidence.
pub(crate) fn legacy_payload_matches(
    data: &ResumeData,
    layout: &StorageLayout,
    stat: &StatFn,
) -> Result<bool, FileStateError> {
    if data.have.len() != layout.num_pieces() || data.files.len() != layout.files().len() {
        return Ok(false);
    }
    match trustworthy_file_states(layout, stat, &data.have) {
        Ok(observed) => Ok(observed.iter().zip(&data.files).any(|(current, saved)| {
            current == saved && current.size != 0 && current.mtime.is_some()
        })),
        Err(error) if error.stat_failed => Err(error),
        Err(_) => Ok(false),
    }
}

fn is_binding_only(data: &ResumeData) -> bool {
    !data.needs_revalidation
        && data.save_volume.is_some()
        && data.files.is_empty()
        && data.have.none()
        && data.partial_pieces.is_empty()
}

fn timestamp(t: SystemTime) -> Timestamp {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => Timestamp {
            seconds: i64::try_from(d.as_secs()).unwrap_or(i64::MAX),
            nanos: d.subsec_nanos(),
        },
        // Before the epoch: whole seconds rounded toward negative infinity.
        Err(e) => {
            let d = e.duration();
            let secs = i64::try_from(d.as_secs()).unwrap_or(i64::MAX);
            match d.subsec_nanos() {
                0 => Timestamp {
                    seconds: -secs,
                    nanos: 0,
                },
                n => Timestamp {
                    seconds: -secs - 1,
                    nanos: 1_000_000_000 - n,
                },
            }
        }
    }
}

/// Stats file `index` of the layout through the handles the torrent writes through
/// (`BoundFileStorage::file_stat`: relative to the bound save directory, no symlinks), never
/// through the save path name, which may have been swapped since the torrent started.
pub(crate) type StatFn = Arc<dyn Fn(usize) -> io::Result<Option<FileStat>> + Send + Sync>;

/// Size and mtime of every file of the layout, in order. Padding files and files that do
/// not exist are `FileState::default()` (no mtime: never trusted).
pub(crate) fn file_states(layout: &StorageLayout, stat: &StatFn) -> Vec<FileState> {
    layout
        .files()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            if f.pad {
                return FileState::default();
            }
            match stat(i) {
                Ok(Some(m)) => FileState {
                    size: m.len,
                    mtime: m.modified.map(timestamp),
                },
                _ => FileState::default(),
            }
        })
        .collect()
}

/// Half-open piece range of each file; empty for padding and zero-length files.
pub(crate) fn piece_ranges(layout: &StorageLayout) -> Vec<Range<u32>> {
    let pl = u64::from(layout.piece_length());
    let mut offset = 0u64;
    layout
        .files()
        .iter()
        .map(|f| {
            let start = offset;
            offset += f.length;
            if f.pad || f.length == 0 {
                return 0..0;
            }
            let first = u32::try_from(start / pl).unwrap_or(u32::MAX);
            let end = u32::try_from((start + f.length).div_ceil(pl)).unwrap_or(u32::MAX);
            first..end
        })
        .collect()
}

/// Loads and validates the record of a torrent. The `Restored` is `None` for "do a full
/// check": there is no record, or it is corrupt, belongs to another torrent or save path, or
/// does not fit the torrent's piece and file counts (all but the first are logged). The paused
/// bit and the file priorities are also given for a record whose pieces are not trusted (the
/// user's choices outlive a changed file), and are default when there is no usable record.
/// Live recovery can require revalidation independently of the checkpoint's marker.
pub(crate) fn load(
    dir: &Path,
    meta: &Metainfo,
    layout: &StorageLayout,
    root: &Path,
    stat: &StatFn,
    revalidate: bool,
) -> Loaded {
    let info_hash = meta.info_hash;
    let record = match nt_resume::load_record(dir, info_hash) {
        Ok(Some(r)) => r,
        Ok(None) => return Loaded::default(),
        Err(e) => {
            warn!(error = %e, "ignoring unusable resume record; checking all data");
            return Loaded::default();
        }
    };
    let ResumeRecord { data, ban_metadata } = record;
    let paused = data.paused;
    let sequential = data.sequential;
    let file_priorities = if data.file_priorities.len() == layout.files().len() {
        data.file_priorities.clone()
    } else {
        Vec::new()
    };
    let unusable = |restored| Loaded {
        payload_absent: false,
        restored,
        paused,
        file_priorities: file_priorities.clone(),
        sequential,
    };
    let path_matches = data.save_path == absolute(root);
    let layout_matches =
        data.have.len() == layout.num_pieces() && data.files.len() == layout.files().len();
    let bans = || {
        data.banned_peers
            .iter()
            .map(|ip| (*ip, ban_metadata.get(ip).copied().unwrap_or_default()))
            .collect()
    };
    if (revalidate || data.needs_revalidation) && path_matches {
        let bans = bans();
        let empty = || Bitfield::new(layout.num_pieces());
        return unusable(Some(Restored {
            trusted: empty(),
            recheck: empty(),
            revalidation_candidates: Some(if layout_matches { data.have } else { empty() }),
            files_changed: 0,
            bans,
            stats: data.stats,
            partial: BTreeMap::new(),
        }));
    }
    if is_invalidated(&data) {
        info!("an earlier recheck did not finish; checking all data");
        return unusable(None);
    }
    if is_binding_only(&data) {
        return unusable(None);
    }
    if !layout_matches || !path_matches {
        warn!(
            pieces = data.have.len(),
            files = data.files.len(),
            "resume record does not match this torrent or save path; checking all data"
        );
        return unusable(None);
    }
    let ranges = piece_ranges(layout);
    let observed = file_states(layout, stat);
    let mut v = data.validate_against(&observed, |i| ranges.get(i).cloned().unwrap_or(0..0));
    let mut recheck = Bitfield::new(layout.num_pieces());
    let mut files_changed = 0;
    for &i in &v.files_to_recheck {
        let r = ranges.get(i).cloned().unwrap_or(0..0);
        if !r.is_empty() {
            files_changed += 1;
        }
        for piece in r {
            recheck.set(piece);
        }
    }
    if matches!(info_hash, InfoHash::Hybrid { .. }) && !data.hybrid_verified {
        // Older clients and checkpoints made without v2 piece layers may only have
        // verified SHA-1. Check saved pieces whose v2 hashes are available.
        for (file, range) in ranges.iter().enumerate() {
            if meta
                .v2_file(file)
                .is_some_and(|f| f.piece_count() == 1 || f.piece_layer().is_some())
            {
                for piece in range.clone() {
                    if v.trusted_pieces.clear(piece) {
                        recheck.set(piece);
                    }
                }
            }
        }
    }
    let bans = bans();
    let partial = usable_partials(data.partial_pieces, layout, stat);
    let restored = Restored {
        trusted: v.trusted_pieces,
        recheck,
        revalidation_candidates: None,
        files_changed,
        bans,
        stats: data.stats,
        partial,
    };
    unusable(Some(restored))
}

/// Keeps the block maps whose piece lies in files that exist with their exact length.
fn usable_partials(
    maps: BTreeMap<PieceIndex, Bitfield>,
    layout: &StorageLayout,
    stat: &StatFn,
) -> BTreeMap<PieceIndex, Bitfield> {
    let mut file_ok: Vec<Option<bool>> = vec![None; layout.files().len()];
    maps.into_iter()
        .filter(|(piece, _)| {
            let Some(len) = layout.piece_len(*piece) else {
                return false;
            };
            let Some(slices) = layout.slices(*piece, 0, len) else {
                return false;
            };
            slices.filter(|s| !s.pad).all(|s| {
                let Some(f) = layout.files().get(s.file) else {
                    return false;
                };
                *file_ok[s.file]
                    .get_or_insert_with(|| matches!(stat(s.file), Ok(Some(m)) if m.len == f.length))
            })
        })
        .collect()
}

/// Pieces that lie wholly inside each file (none for padding and tiny files). A piece shared
/// with a neighbour can be verified while a skipped neighbour is absent from disk (its bytes
/// are kept beside it), so only wholly-owned pieces prove that a file must exist.
fn owned_pieces(layout: &StorageLayout) -> Vec<Range<u32>> {
    let pl = u64::from(layout.piece_length());
    let total: u64 = layout.files().iter().map(|f| f.length).sum();
    let mut offset = 0u64;
    layout
        .files()
        .iter()
        .map(|f| {
            let start = offset;
            let end = start + f.length;
            offset = end;
            if f.pad || f.length == 0 {
                return 0..0;
            }
            // First piece starting at or after the file start; last piece ending at or
            // before the file end (the final short piece ends at the torrent end).
            let first = start.div_ceil(pl);
            let last = if end == total {
                end.div_ceil(pl)
            } else {
                end / pl
            };
            let first = u32::try_from(first).unwrap_or(u32::MAX);
            let last = u32::try_from(last).unwrap_or(u32::MAX);
            first..last.max(first)
        })
        .collect()
}

#[derive(Debug, thiserror::Error)]
#[error("file {index}: {source}")]
pub(crate) struct FileStateError {
    pub(crate) index: usize,
    pub(crate) source: io::Error,
    stat_failed: bool,
}

impl From<FileStateError> for io::Error {
    fn from(error: FileStateError) -> Self {
        Self::new(error.source.kind(), error)
    }
}

/// Stats every file for a record whose have-set is `have`, refusing to produce file states
/// the next start could not trust. A stat error (the save location is gone or unreadable), or
/// a file that wholly owns verified pieces but is missing or has the wrong length, means the
/// states would be blank or wrong: a record built from them would make the next start
/// distrust every piece and recheck the whole torrent. The error names the first such file.
/// Padding files and files without such pieces may be missing (blank state, as before).
pub(crate) fn trustworthy_file_states(
    layout: &StorageLayout,
    stat: &StatFn,
    have: &Bitfield,
) -> Result<Vec<FileState>, FileStateError> {
    let owned = owned_pieces(layout);
    let pl = u64::from(layout.piece_length());
    let mut states = Vec::with_capacity(layout.files().len());
    let mut file_start = 0u64;
    for (i, f) in layout.files().iter().enumerate() {
        let start = file_start;
        file_start += f.length;
        if f.pad {
            states.push(FileState::default());
            continue;
        }
        // Bytes the file must have at least: up to the end of its last verified owned piece.
        // A file written without preallocation grows with its writes, so it may be shorter
        // than its layout length while earlier pieces are verified.
        let needed = owned
            .get(i)
            .and_then(|r| r.clone().rev().find(|&piece| have.get(piece)))
            .map(|piece| ((u64::from(piece) + 1) * pl).min(start + f.length) - start);
        let holds_pieces = needed.is_some();
        let error = |source, stat_failed| FileStateError {
            index: i,
            source,
            stat_failed,
        };
        match stat(i) {
            Ok(Some(m)) if needed.is_none_or(|n| m.len >= n) => states.push(FileState {
                size: m.len,
                mtime: m.modified.map(timestamp),
            }),
            Ok(Some(m)) => {
                return Err(error(
                    io::Error::other(format!(
                        "has {} bytes, its verified pieces need {}",
                        m.len,
                        needed.unwrap_or(f.length)
                    )),
                    false,
                ));
            }
            Ok(None) if !holds_pieces => states.push(FileState::default()),
            Ok(None) => {
                return Err(error(
                    io::Error::new(
                        io::ErrorKind::NotFound,
                        "is missing but holds verified pieces",
                    ),
                    false,
                ));
            }
            Err(e) => return Err(error(e, true)),
        }
    }
    Ok(states)
}

/// True if there is nothing to check: the record is absent or only pins the volume, and
/// no file of the layout exists. The initial check may skip waiting for a checking slot.
/// Blocking I/O: run on a blocking thread.
pub(crate) fn nothing_on_disk(
    dir: Option<&Path>,
    info_hash: InfoHash,
    layout: &StorageLayout,
    stat: &StatFn,
) -> bool {
    if let Some(dir) = dir {
        match nt_resume::load_record(dir, info_hash) {
            Ok(None) => {}
            Ok(Some(record)) if is_binding_only(&record.data) => {}
            _ => return false,
        }
    }
    (0..layout.files().len()).all(|i| layout.files()[i].pad || matches!(stat(i), Ok(None)))
}

/// The synced payload's checkpoint, ready to publish without returning to its volume.
pub(crate) struct PreparedCheckpoint {
    info_hash: InfoHash,
    bytes: Vec<u8>,
}

/// Whether a checkpoint failed on the save location or on the resume record itself.
#[derive(Debug, thiserror::Error)]
pub(crate) enum CheckpointError {
    #[error("{0}")]
    Payload(DiskErr),
    #[error("{0}")]
    Record(#[from] io::Error),
}

impl PreparedCheckpoint {
    pub(crate) fn write(self, dir: &Path, warned: &AtomicBool) -> io::Result<()> {
        fs::create_dir_all(dir)?;
        nt_resume::write_atomic(dir, self.info_hash, &self.bytes)?;
        warned.store(false, Ordering::Relaxed);
        Ok(())
    }
}

/// Update counters without replacing the evidence that made an unchanged payload
/// resumable. Call only after flushing, when no payload or settings change is pending.
/// A restart still compares these original sizes and mtimes against fresh observations.
/// Missing, invalidated, or mismatched records take the full inspection path.
/// The root check precedes encoding, not an atomic filesystem/record publication.
/// An unobserved detach can leave newer counters beside unchanged old file evidence;
/// the caller's write sequence fences a subsequently observed storage-loss marker.
pub(crate) fn prepare_stats_checkpoint(
    dir: &Path,
    layout: &StorageLayout,
    snapshot: &Snapshot,
    storage_check: Option<&StorageCheck>,
) -> Result<Option<PreparedCheckpoint>, CheckpointError> {
    let Some(storage_check) = storage_check else {
        return Ok(None);
    };
    let mut record = match nt_resume::load_record(dir, snapshot.info_hash) {
        Ok(Some(record)) => record,
        Err(nt_resume::LoadError::Io(error)) => return Err(error.into()),
        _ => return Ok(None),
    };
    let data = &record.data;
    let bans: BTreeMap<_, _> = snapshot.bans.iter().copied().collect();
    if data.needs_revalidation
        || is_invalidated(data)
        || data.info_hash != snapshot.info_hash
        || data.save_path != snapshot.save_path
        || data.save_volume != snapshot.save_volume
        || data.files.len() != layout.files().len()
        || data.have.len() != layout.num_pieces()
        || data.have != snapshot.have
        || data.hybrid_verified != snapshot.hybrid_verified
        || data.partial_pieces != snapshot.partial
        || data.paused != snapshot.paused
        || data.file_priorities != snapshot.file_priorities
        || data.sequential != snapshot.sequential
        // Legacy records may contain banned addresses without any metadata.
        || data.banned_peers.len() != bans.len()
        || data.banned_peers.iter().any(|ip| !bans.contains_key(ip))
        || record.ban_metadata != bans
    {
        return Ok(None);
    }
    // A clean flush may have no dirty handles. Still verify the bound root before
    // publishing counters, including when a removable or network volume has gone.
    storage_check
        .verify()
        .map_err(|error| CheckpointError::Payload(DiskErr::root_error("checkpoint root", error)))?;
    record.data.stats = snapshot.stats.clone();
    let bytes = record.encode().map_err(io::Error::other)?;
    Ok(Some(PreparedCheckpoint {
        info_hash: snapshot.info_hash,
        bytes,
    }))
}

/// Stats previously synced files and prepares the record before taking the write lock.
/// If the file states cannot be trusted, the previous record stays on disk. A refusal
/// sets `warned` to suppress repeats until the next successful write.
pub(crate) fn prepare_checkpoint(
    stat: &StatFn,
    layout: &StorageLayout,
    snapshot: Snapshot,
    warned: &AtomicBool,
    storage_check: Option<&StorageCheck>,
) -> Result<PreparedCheckpoint, CheckpointError> {
    let states = match trustworthy_file_states(layout, stat, &snapshot.have) {
        Ok(states) => states,
        Err(e) => {
            if !warned.swap(true, Ordering::Relaxed) {
                warn!(
                    error = %e,
                    "payload could not be inspected; keeping the previous resume record"
                );
            }
            return Err(CheckpointError::Payload(DiskErr::payload(
                storage_check,
                "checkpoint stat",
                Some(&layout.files()[e.index].path),
                &e.source,
                true,
            )));
        }
    };
    let info_hash = snapshot.info_hash;
    let mut data = ResumeData::new(info_hash, snapshot.save_path, snapshot.have, states);
    data.save_volume = snapshot.save_volume;
    data.hybrid_verified = snapshot.hybrid_verified;
    data.stats = snapshot.stats;
    data.partial_pieces = snapshot.partial;
    data.paused = snapshot.paused;
    data.file_priorities = snapshot.file_priorities;
    data.sequential = snapshot.sequential;
    data.banned_peers = snapshot.bans.iter().map(|(ip, _)| *ip).collect();
    let record = ResumeRecord {
        data,
        ban_metadata: snapshot.bans.into_iter().collect(),
    };
    let bytes = record.encode().map_err(io::Error::other)?;
    Ok(PreparedCheckpoint { info_hash, bytes })
}

#[cfg(test)]
pub(crate) fn write(
    dir: &Path,
    stat: &StatFn,
    layout: &StorageLayout,
    snapshot: Snapshot,
    warned: &AtomicBool,
) -> Result<(), CheckpointError> {
    prepare_checkpoint(stat, layout, snapshot, warned, None)?.write(dir, warned)?;
    Ok(())
}

/// What [`write_invalidated`] carries over from the old record besides counters and bans.
#[derive(Debug, Default)]
pub(crate) struct Kept {
    /// One byte per layout file (see `select::priority_byte`).
    pub(crate) file_priorities: Vec<u8>,
    pub(crate) sequential: bool,
    pub(crate) save_volume: Option<SaveVolume>,
}

/// A record written by [`write_invalidated`]: no have-set (and no usable file states).
fn is_invalidated(data: &ResumeData) -> bool {
    data.have.is_empty()
}

/// Replaces the record with one that trusts nothing (a recheck is about to read every piece,
/// and a crash meanwhile must not leave the old have-set standing: the data may be bad, which
/// is why the recheck was asked for). Keeps the save path, counters, bans, the paused bit and
/// the file priorities (one byte per layout file; the file states are blank).
/// Atomic and synced like [`write`]; run on a disk or blocking thread.
pub(crate) fn write_invalidated(
    dir: &Path,
    info_hash: InfoHash,
    save_path: PathBuf,
    stats: Stats,
    bans: Vec<(IpAddr, BanMetadata)>,
    paused: bool,
    kept: Kept,
) -> io::Result<()> {
    // A previous loss already invalidated trust. Keep its file observations and
    // candidates until a checkpoint can replace them with new verdicts. A move
    // before the check must still record the new location.
    if let Some(mut record) = binding_record(dir, info_hash)?.filter(|r| r.data.needs_revalidation)
    {
        if record.data.save_path == save_path && record.data.save_volume == kept.save_volume {
            return Ok(());
        }
        record.data.save_path = save_path;
        record.data.save_volume = kept.save_volume;
        record.data.paused = paused;
        record.data.sequential = kept.sequential;
        if !kept.file_priorities.is_empty() && record.data.files.len() != kept.file_priorities.len()
        {
            record.data.files = vec![FileState::default(); kept.file_priorities.len()];
        }
        record.data.file_priorities = kept.file_priorities;
        let bytes = record.encode().map_err(io::Error::other)?;
        return nt_resume::write_atomic(dir, info_hash, &bytes);
    }
    fs::create_dir_all(dir)?;
    let mut data = ResumeData::new(
        info_hash,
        save_path,
        Bitfield::new(0),
        vec![FileState::default(); kept.file_priorities.len()],
    );
    data.save_volume = kept.save_volume;
    data.stats = stats;
    data.paused = paused;
    data.file_priorities = kept.file_priorities;
    data.sequential = kept.sequential;
    data.banned_peers = bans.iter().map(|(ip, _)| *ip).collect();
    let record = ResumeRecord {
        data,
        ban_metadata: bans.into_iter().collect(),
    };
    let bytes = record.encode().map_err(io::Error::other)?;
    nt_resume::write_atomic(dir, info_hash, &bytes)
}

fn info_path(dir: &Path, wire_id: Id20) -> PathBuf {
    dir.join(format!("{wire_id}.info"))
}

fn layers_path(dir: &Path, wire_id: Id20) -> PathBuf {
    dir.join(format!("{wire_id}.layers"))
}

/// Saves the bencoded `piece layers` dictionary a v2 magnet fetched over the wire (atomic,
/// synced). Untrusted on load: the metainfo parser checks it against the pieces roots.
pub(crate) fn save_layers(dir: &Path, wire_id: Id20, layers: &[u8]) -> io::Result<()> {
    write_atomic_file(dir, &layers_path(dir, wire_id), layers)
}

/// Reads saved piece layers (at most `max` bytes); `None` if there are none.
pub(crate) fn load_layers(dir: &Path, wire_id: Id20, max: usize) -> Option<Vec<u8>> {
    let file = File::open(layers_path(dir, wire_id)).ok()?;
    let mut bytes = Vec::new();
    file.take(max as u64 + 1).read_to_end(&mut bytes).ok()?;
    (!bytes.is_empty() && bytes.len() <= max).then_some(bytes)
}

/// Saves the raw `info` dictionary of a magnet torrent (atomic, synced).
pub(crate) fn save_info(dir: &Path, wire_id: Id20, info: &[u8]) -> io::Result<()> {
    write_atomic_file(dir, &info_path(dir, wire_id), info)
}

fn links_path(dir: &Path, wire_id: Id20) -> PathBuf {
    dir.join(format!("{wire_id}.links"))
}

/// Saves the encoded [`nt_storage::OwnedLinks`] record of a torrent (atomic: temp file,
/// fsync, rename, fsync of the directory). It lives with the torrent's state, never in the
/// payload directory.
pub(crate) fn save_links(dir: &Path, wire_id: Id20, bytes: &[u8]) -> io::Result<()> {
    write_atomic_file(dir, &links_path(dir, wire_id), bytes)
}

/// Loads the ownership record. Anything unreadable (missing, I/O error, corrupt, oversized,
/// unknown version) yields an empty record: the torrent then owns no link.
pub(crate) fn load_links(dir: &Path, wire_id: Id20) -> nt_storage::OwnedLinks {
    let file = match File::open(links_path(dir, wire_id)) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return nt_storage::OwnedLinks::default(),
        Err(e) => {
            warn!(error = %e, "cannot read the symlink ownership record; owning no links");
            return nt_storage::OwnedLinks::default();
        }
    };
    let mut bytes = Vec::new();
    let limit = nt_storage::OwnedLinks::MAX_BYTES as u64 + 1;
    if let Err(e) = file.take(limit).read_to_end(&mut bytes) {
        warn!(error = %e, "cannot read the symlink ownership record; owning no links");
        return nt_storage::OwnedLinks::default();
    }
    nt_storage::OwnedLinks::decode_or_empty(&bytes)
}

/// Removes the ownership record (a missing one is fine) and syncs the directory.
pub(crate) fn delete_links(dir: &Path, wire_id: Id20) -> io::Result<()> {
    match fs::remove_file(links_path(dir, wire_id)) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    }
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    Ok(())
}

/// Deletes every per-torrent file of the session in `state_dir`: the resume record (with its
/// lock and staging files), the saved metadata, piece layers and symlink ownership record
/// (each with its staging file), and the parts store of a partial selection. A missing file is
/// fine; the first other error comes back after every file was tried. Blocking; call it after
/// the torrent stopped, so no write of its own can follow.
pub(crate) fn remove_all(
    state_dir: &Path,
    wire_id: Id20,
    info_hash: Option<InfoHash>,
    active: &HashSet<Id20>,
    keep_links: bool,
) -> io::Result<()> {
    let dir = dir(state_dir);
    let mut first =
        info_hash.and_then(|hash| nt_resume::remove_preserving(&dir, hash, active).err());
    let mut remove = |path: PathBuf| {
        let mut staged = path.as_os_str().to_owned();
        staged.push(".tmp");
        let mut doomed = vec![path.clone(), PathBuf::from(staged)];
        // Staging files of crashed writes (`<file>.<pid>.<counter>.tmp`).
        if let (Some(parent), Some(name)) =
            (path.parent(), path.file_name().and_then(|n| n.to_str()))
            && let Ok(rd) = fs::read_dir(parent)
        {
            doomed.extend(
                rd.flatten()
                    .filter(|e| {
                        e.file_name()
                            .to_str()
                            .is_some_and(|n| is_unique_tmp(n, name))
                    })
                    .map(|e| e.path()),
            );
        }
        for p in doomed {
            match fs::remove_file(&p) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => {
                    first.get_or_insert(e);
                }
            }
        }
    };
    remove(info_path(&dir, wire_id));
    remove(private_path(&dir, wire_id));
    remove(layers_path(&dir, wire_id));
    if !keep_links {
        remove(links_path(&dir, wire_id));
    }
    let parts = crate::select::parts_dir(state_dir);
    remove(parts.join(format!("{wire_id}.parts")));
    remove(parts.join(format!("{wire_id}.idx")));
    #[cfg(unix)]
    if let Ok(d) = File::open(&dir) {
        let _ = d.sync_all();
    }
    first.map_or(Ok(()), Err)
}

/// Whether `name` is `<base>.<digits>.<digits>.tmp`: a staging file of [`write_atomic_file`]
/// style writers (process id, counter). Strict, so neighbouring names never match.
pub(crate) fn is_unique_tmp(name: &str, base: &str) -> bool {
    let Some(rest) = name
        .strip_prefix(base)
        .and_then(|r| r.strip_prefix('.'))
        .and_then(|r| r.strip_suffix(".tmp"))
    else {
        return false;
    };
    let Some((a, b)) = rest.split_once('.') else {
        return false;
    };
    let digits = |x: &str| !x.is_empty() && x.bytes().all(|c| c.is_ascii_digit());
    digits(a) && digits(b)
}

fn write_atomic_file(dir: &Path, path: &Path, bytes: &[u8]) -> io::Result<()> {
    fs::create_dir_all(dir)?;
    // One temp name per target and per call (process id + counter), so neither records of one
    // torrent nor two sessions on one state dir share a staging file.
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let mut temp = path.as_os_str().to_owned();
    temp.push(format!(
        ".{}.{}.tmp",
        std::process::id(),
        SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let temp = PathBuf::from(temp);
    let result = (|| {
        let mut f = File::create(&temp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        drop(f);
        fs::rename(&temp, path)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp);
        return result;
    }
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    Ok(())
}

/// What the saved-metadata cache of a magnet torrent held.
pub(crate) struct SavedInfo {
    /// The `info` dictionary with its SHA-1 and SHA-256, for the caller to compare with the
    /// info hash. `None` if there is none or it cannot be used.
    pub(crate) info: Option<(Bytes, Id20, Id32)>,
    /// An earlier run confirmed the torrent private (see [`save_private_marker`]).
    pub(crate) private: bool,
    /// Privacy cannot be told: the cache or the marker could not be read, or the cache is
    /// gone although a resume record shows the torrent had metadata. Discovery stays closed
    /// until authenticated metadata arrives (unless `private`, which is stricter).
    pub(crate) unknown: bool,
}

fn private_path(dir: &Path, wire_id: Id20) -> PathBuf {
    dir.join(format!("{wire_id}.private"))
}

/// Records that the torrent's authenticated metadata is private (BEP 27), independently of
/// the `.info` cache, so a lost or unreadable cache cannot turn DHT/LSD on for it. Absent for
/// resume files written by older versions, which stay valid.
pub(crate) fn save_private_marker(dir: &Path, wire_id: Id20) -> io::Result<()> {
    write_atomic_file(dir, &private_path(dir, wire_id), b"1")
}

/// Whether the marker exists; `None` if that cannot be told (an error other than not found).
fn marker_present(path: &Path) -> Option<bool> {
    marker_state(fs::symlink_metadata(path).map(drop))
}

fn marker_state(checked: io::Result<()>) -> Option<bool> {
    match checked {
        Ok(()) => Some(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Some(false),
        Err(e) => {
            warn!(error = %e, "cannot check the private marker");
            None
        }
    }
}

/// Reads the saved `info` dictionary (at most `max` bytes), the private marker and, for the
/// case of a missing cache, whether a resume record for `swarm` proves earlier metadata.
pub(crate) fn load_info(dir: &Path, wire_id: Id20, swarm: InfoHash, max: u32) -> SavedInfo {
    let (private, marker_error) = match marker_present(&private_path(dir, wire_id)) {
        Some(present) => (present, false),
        None => (false, true),
    };
    let (info, unreadable) = read_info(dir, wire_id, max);
    let had_metadata = info.is_none() && !matches!(nt_resume::has_record(dir, swarm), Ok(false));
    SavedInfo {
        info,
        private,
        unknown: unreadable || marker_error || had_metadata,
    }
}

fn read_info(dir: &Path, wire_id: Id20, max: u32) -> (Option<(Bytes, Id20, Id32)>, bool) {
    let path = info_path(dir, wire_id);
    let file = match File::open(&path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return (None, false),
        Err(e) => {
            warn!(error = %e, "cannot read the saved metadata");
            return (None, true);
        }
    };
    let mut bytes = Vec::new();
    if let Err(e) = file.take(u64::from(max) + 1).read_to_end(&mut bytes) {
        warn!(error = %e, "cannot read the saved metadata");
        return (None, true);
    }
    if bytes.is_empty() || bytes.len() > max as usize {
        warn!("ignoring the saved metadata: bad size");
        return (None, true);
    }
    info!(bytes = bytes.len(), "saved metadata found");
    let sha1 = nt_hash::sha1(&bytes);
    let sha256 = nt_hash::sha256(&bytes);
    (
        Some((Bytes::from(bytes.into_boxed_slice()), sha1, sha256)),
        false,
    )
}

#[cfg(test)]
mod checkpoint_tests;

#[cfg(test)]
mod checkpoint_bench;

#[cfg(test)]
mod startup_checkpoint_bench;

#[cfg(test)]
mod marker_tests {
    use std::io::{Error, ErrorKind};

    #[test]
    fn a_marker_that_cannot_be_checked_is_not_absent() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(super::marker_present(&dir.path().join("none")), Some(false));
        assert_eq!(super::marker_present(dir.path()), Some(true));
        assert_eq!(super::marker_state(Ok(())), Some(true));
        assert_eq!(
            super::marker_state(Err(Error::from(ErrorKind::NotFound))),
            Some(false)
        );
        for kind in [ErrorKind::PermissionDenied, ErrorKind::Other] {
            assert_eq!(super::marker_state(Err(Error::from(kind))), None);
        }
    }
}

#[cfg(test)]
mod staging_tests {
    use super::*;

    #[test]
    fn hybrid_resume_only_trusts_pieces_after_dual_verification() {
        use nt_core::BLOCK_SIZE;
        use nt_metainfo::builder::{BuildOptions as MetaOptions, PieceSize, TorrentFormat};
        use nt_storage::create::{BuildInput, BuildOptions, CancellationToken, build_torrent};

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let path = root.join("example.bin");
        let length = 2 * u64::from(BLOCK_SIZE);
        fs::write(&path, vec![0x21; length as usize]).unwrap();
        let meta = build_torrent(
            BuildInput::Path(path),
            BuildOptions {
                metainfo: MetaOptions {
                    format: TorrentFormat::Hybrid,
                    piece_size: PieceSize::Bytes(BLOCK_SIZE),
                    ..MetaOptions::default()
                },
                ..BuildOptions::default()
            },
            &CancellationToken::default(),
            |_| {},
        )
        .unwrap()
        .torrent
        .metainfo;
        let without_layers = Metainfo::from_info_bytes(meta.raw_info()).unwrap();
        let layout = StorageLayout::new(
            vec![nt_storage::LayoutFile {
                path: "example.bin".into(),
                length,
                pad: false,
            }],
            BLOCK_SIZE,
        )
        .unwrap();
        let stat: StatFn = Arc::new(move |_| {
            Ok(Some(FileStat {
                len: length,
                modified: Some(UNIX_EPOCH),
            }))
        });
        let mut have = Bitfield::new(2);
        have.set(0);
        let mut data = ResumeData::new(
            meta.info_hash,
            absolute(root),
            have,
            file_states(&layout, &stat),
        );
        data.file_priorities = vec![7];

        for (meta, verified, trusted) in [
            (&meta, false, false),
            (&meta, true, true),
            (&without_layers, false, true),
        ] {
            data.hybrid_verified = verified;
            nt_resume::write_atomic(root, meta.info_hash, &data.encode()).unwrap();
            let loaded = load(root, meta, &layout, root, &stat, false);
            assert_eq!(loaded.file_priorities, [7]);
            let restored = loaded.restored.unwrap();
            assert_eq!(restored.trusted.get(0), trusted);
            assert_eq!(restored.recheck.get(0), !trusted);
            assert!(!restored.trusted.get(1));
            assert!(!restored.recheck.get(1));
        }
    }

    #[test]
    fn stopped_file_table_uses_the_matching_checkpoint_for_partial_blocks() {
        use nt_core::BLOCK_SIZE;

        let dir = tempfile::tempdir().unwrap();
        let other_root = tempfile::tempdir().unwrap();
        let root = dir.path();
        let meta = Metainfo::from_info_bytes(
            b"d6:lengthi49157e4:name7:payload12:piece lengthi32768e6:pieces40:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaae",
        ).unwrap();
        let mut have = Bitfield::new(2);
        have.set(0);
        let mut data = ResumeData::new(
            meta.info_hash,
            absolute(root),
            have,
            vec![FileState::default()],
        );
        let mut blocks = Bitfield::new(2);
        blocks.set(1);
        data.partial_pieces.insert(PieceIndex(1), blocks);
        nt_resume::write_atomic(root, meta.info_hash, &data.encode()).unwrap();

        let sample = |path| {
            let selection = stopped_selection(
                Some(root),
                &meta,
                path,
                nt_storage::SymlinkPolicy::default(),
                &[],
                &[],
                true,
            )
            .unwrap();
            selection
                .file_table(
                    &meta,
                    FileTableRequest {
                        max_rows: 1,
                        completed_bytes: true,
                        ..Default::default()
                    },
                )
                .rows[0]
                .completed_bytes
        };
        assert_eq!(sample(root), u64::from(2 * BLOCK_SIZE + 5));
        assert_eq!(sample(other_root.path()), 0);
    }

    #[test]
    fn unique_tmp_names_match_strictly() {
        assert!(is_unique_tmp("a.info.12.3.tmp", "a.info"));
        assert!(!is_unique_tmp("a.info.tmp", "a.info"));
        assert!(!is_unique_tmp("a.info.12.tmp", "a.info"));
        assert!(!is_unique_tmp("a.info.12.3x.tmp", "a.info"));
        assert!(!is_unique_tmp("a.infox.12.3.tmp", "a.info"));
        assert!(!is_unique_tmp("a.info.1.2.3.tmp", "a.info"));
        assert!(!is_unique_tmp("b.a.info.1.2.tmp", "a.info"));
    }

    #[test]
    fn remove_all_removes_crash_leftover_staging_files_only() {
        let state = tempfile::tempdir().unwrap();
        let ih = InfoHash::V1(Id20([5; 20]));
        let d = dir(state.path());
        fs::create_dir_all(&d).unwrap();
        let info = info_path(&d, ih.wire_id());
        let name = info.file_name().unwrap().to_str().unwrap().to_owned();
        let stale = d.join(format!("{name}.4242.7.tmp"));
        let legacy = d.join(format!("{name}.tmp"));
        let neighbour = d.join(format!("{name}x.4242.7.tmp"));
        for p in [&stale, &legacy, &neighbour] {
            fs::write(p, b"x").unwrap();
        }
        remove_all(state.path(), ih.wire_id(), Some(ih), &HashSet::new(), false).unwrap();
        assert!(!stale.exists() && !legacy.exists());
        assert!(neighbour.exists());
    }
}

#[cfg(test)]
mod refused_checkpoint_tests {
    use super::*;
    use nt_storage::{FileStat, LayoutFile};
    use std::sync::Mutex;

    const PIECE: u32 = 16384;

    fn layout() -> StorageLayout {
        let file = |name: &str| LayoutFile {
            path: name.into(),
            length: u64::from(PIECE),
            pad: false,
        };
        StorageLayout::new(vec![file("a"), file("b")], PIECE).unwrap()
    }

    fn snapshot(ih: InfoHash, have: &[u32]) -> Snapshot {
        let mut bits = Bitfield::new(2);
        for &p in have {
            bits.set(p);
        }
        Snapshot {
            info_hash: ih,
            save_path: PathBuf::from("/save"),
            save_volume: None,
            have: bits,
            hybrid_verified: false,
            bans: Vec::new(),
            stats: Stats::default(),
            partial: BTreeMap::new(),
            paused: false,
            file_priorities: Vec::new(),
            sequential: false,
        }
    }

    #[derive(Clone, Copy)]
    enum Answer {
        Len(u64),
        Missing,
        Gone,
    }

    type Answers = Arc<Mutex<Vec<Answer>>>;

    /// A stat whose answer per file index can be swapped between writes.
    fn stat(answers: &Answers) -> StatFn {
        let answers = Arc::clone(answers);
        Arc::new(move |i| match answers.lock().unwrap()[i] {
            Answer::Len(len) => Ok(Some(FileStat {
                len,
                modified: Some(UNIX_EPOCH),
            })),
            Answer::Missing => Ok(None),
            Answer::Gone => Err(io::Error::from_raw_os_error(6)),
        })
    }

    fn full() -> Answer {
        Answer::Len(PIECE.into())
    }

    fn record_path(dir: &Path) -> Option<PathBuf> {
        fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|x| x == "resume"))
    }

    fn record_bytes(dir: &Path) -> Vec<u8> {
        fs::read(record_path(dir).unwrap()).unwrap()
    }

    #[test]
    fn a_stat_error_keeps_the_old_record_byte_identical_and_a_later_write_works() {
        let dir = tempfile::tempdir().unwrap();
        let ih = InfoHash::V1(Id20([9; 20]));
        let layout = layout();
        let answers: Answers = Arc::new(Mutex::new(vec![full(), full()]));
        let stat = stat(&answers);
        let warned = AtomicBool::new(false);
        write(dir.path(), &stat, &layout, snapshot(ih, &[0, 1]), &warned).unwrap();
        let before = record_bytes(dir.path());

        answers.lock().unwrap()[1] = Answer::Gone;
        let e = write(dir.path(), &stat, &layout, snapshot(ih, &[0]), &warned).unwrap_err();
        assert!(e.to_string().contains("output \"b\""), "{e}");
        assert!(warned.load(Ordering::Relaxed));
        assert_eq!(record_bytes(dir.path()), before);
        // A second refusal changes nothing either.
        write(dir.path(), &stat, &layout, snapshot(ih, &[0]), &warned).unwrap_err();
        assert_eq!(record_bytes(dir.path()), before);

        answers.lock().unwrap()[1] = full();
        write(dir.path(), &stat, &layout, snapshot(ih, &[0]), &warned).unwrap();
        assert!(!warned.load(Ordering::Relaxed));
        assert_ne!(record_bytes(dir.path()), before);
        let record = nt_resume::load_record(dir.path(), ih).unwrap().unwrap();
        assert_eq!(record.data.have.count_ones(), 1);
        assert_eq!(record.data.files[1].size, u64::from(PIECE));
    }

    #[test]
    fn a_missing_or_short_file_holding_pieces_blocks_the_write() {
        let dir = tempfile::tempdir().unwrap();
        let ih = InfoHash::V1(Id20([8; 20]));
        let layout = layout();
        let warned = AtomicBool::new(false);
        for second in [Answer::Missing, Answer::Len(5)] {
            let answers: Answers = Arc::new(Mutex::new(vec![full(), second]));
            let stat = stat(&answers);
            write(dir.path(), &stat, &layout, snapshot(ih, &[1]), &warned).unwrap_err();
            assert!(record_path(dir.path()).is_none());
        }
    }

    #[test]
    fn a_file_growing_without_preallocation_is_recorded_while_its_pieces_fit() {
        // One file of two pieces, written without preallocation: only piece 0 is on disk.
        let layout = StorageLayout::new(
            vec![LayoutFile {
                path: "grow".into(),
                length: 2 * u64::from(PIECE),
                pad: false,
            }],
            PIECE,
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let ih = InfoHash::V1(Id20([6; 20]));
        let warned = AtomicBool::new(false);
        let answers: Answers = Arc::new(Mutex::new(vec![full()]));
        let stat = stat(&answers);
        write(dir.path(), &stat, &layout, snapshot(ih, &[0]), &warned).unwrap();
        let record = nt_resume::load_record(dir.path(), ih).unwrap().unwrap();
        assert_eq!(record.data.files[0].size, u64::from(PIECE));
        // Piece 1 verified but the file is still one piece long: refused.
        write(dir.path(), &stat, &layout, snapshot(ih, &[0, 1]), &warned).unwrap_err();
    }

    #[test]
    fn a_missing_file_without_pieces_is_recorded_as_before() {
        let dir = tempfile::tempdir().unwrap();
        let ih = InfoHash::V1(Id20([7; 20]));
        let layout = layout();
        let answers: Answers = Arc::new(Mutex::new(vec![full(), Answer::Missing]));
        let stat = stat(&answers);
        write(
            dir.path(),
            &stat,
            &layout,
            snapshot(ih, &[0]),
            &AtomicBool::new(false),
        )
        .unwrap();
        let record = nt_resume::load_record(dir.path(), ih).unwrap().unwrap();
        assert_eq!(record.data.files[1], FileState::default());
        assert_eq!(record.data.files[0].size, u64::from(PIECE));
    }

    #[test]
    fn a_skipped_file_sharing_only_a_boundary_piece_may_be_missing() {
        // Two files of 1.5 pieces: piece 1 is shared; file 1 owns no piece but the last.
        let file = |name: &str| LayoutFile {
            path: name.into(),
            length: u64::from(PIECE) * 3 / 2,
            pad: false,
        };
        let layout = StorageLayout::new(vec![file("a"), file("b")], PIECE).unwrap();
        assert_eq!(owned_pieces(&layout), [0..1, 2..3]);
        let dir = tempfile::tempdir().unwrap();
        let ih = InfoHash::V1(Id20([5; 20]));
        let answers: Answers = Arc::new(Mutex::new(vec![
            Answer::Len(u64::from(PIECE) * 3 / 2),
            Answer::Missing,
        ]));
        let stat = stat(&answers);
        let mut have = Bitfield::new(3);
        have.set(0);
        have.set(1);
        let mut snap = snapshot(ih, &[]);
        snap.have = have;
        write(dir.path(), &stat, &layout, snap, &AtomicBool::new(false)).unwrap();
    }

    #[test]
    fn nothing_on_disk_accepts_only_an_absent_or_binding_only_record_and_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let ih = InfoHash::V1(Id20([6; 20]));
        let layout = layout();
        let answers: Answers = Arc::new(Mutex::new(vec![Answer::Missing, Answer::Missing]));
        let stat = stat(&answers);
        assert!(nothing_on_disk(Some(dir.path()), ih, &layout, &stat));
        assert!(nothing_on_disk(None, ih, &layout, &stat));
        answers.lock().unwrap()[1] = Answer::Len(1);
        assert!(!nothing_on_disk(None, ih, &layout, &stat));
        answers.lock().unwrap()[1] = Answer::Gone;
        assert!(!nothing_on_disk(None, ih, &layout, &stat));
        answers.lock().unwrap()[1] = Answer::Missing;
        let root = SaveDirectory::open(dir.path()).unwrap();
        write_binding(
            dir.path(),
            ih,
            absolute(dir.path()),
            save_volume(&root, dir.path()).unwrap(),
            layout.num_pieces(),
            Some(1_700_000_000),
        )
        .unwrap();
        let binding = nt_resume::load(dir.path(), ih).unwrap().unwrap();
        assert_eq!(binding.stats.added_at, Some(1_700_000_000));
        assert!(nothing_on_disk(Some(dir.path()), ih, &layout, &stat));
        let none: StatFn = Arc::new(|_| Ok(None));
        write(
            dir.path(),
            &none,
            &layout,
            snapshot(ih, &[]),
            &AtomicBool::new(false),
        )
        .unwrap();
        assert!(!nothing_on_disk(Some(dir.path()), ih, &layout, &stat));
    }

    #[test]
    fn new_binding_keeps_preferences_and_invalidates_old_payload_state() {
        let dir = tempfile::tempdir().unwrap();
        let hash = InfoHash::V1(Id20([7; 20]));
        let mut have = Bitfield::new(3);
        have.set(0);
        let mut record = ResumeData::new(
            hash,
            absolute(Path::new("old")),
            have,
            vec![FileState {
                size: 12,
                mtime: None,
            }],
        );
        record.hybrid_verified = true;
        let mut blocks = Bitfield::new(2);
        blocks.set(0);
        record.partial_pieces.insert(PieceIndex(1), blocks);
        record.paused = true;
        record.sequential = true;
        record.file_priorities = vec![3];
        record.save_volume = Some(SaveVolume::Windows(1));
        record.stats.added_at = Some(1_700_000_000);
        nt_resume::write_atomic(dir.path(), hash, &record.encode()).unwrap();
        let path = absolute(Path::new("new"));
        let volume = SaveVolume::Windows(2);
        write_binding(
            dir.path(),
            hash,
            path.clone(),
            volume.clone(),
            3,
            Some(1_700_000_001),
        )
        .unwrap();
        let saved = nt_resume::load(dir.path(), hash).unwrap().unwrap();
        assert_eq!(saved.stats.added_at, record.stats.added_at);
        assert!(saved.paused);
        assert!(saved.sequential);
        assert_eq!(saved.file_priorities, [3]);
        assert_eq!(saved.save_path, path);
        assert_eq!(saved.save_volume, Some(volume));
        assert_eq!(saved.have, Bitfield::new(3));
        assert!(!saved.hybrid_verified);
        assert!(saved.partial_pieces.is_empty());
        assert_eq!(saved.files, [FileState::default()]);
    }

    #[test]
    fn a_missing_save_directory_can_only_be_created_on_its_pinned_parent() {
        let dir = tempfile::tempdir().unwrap();
        let parent = dir.path().canonicalize().unwrap();
        let path = parent.join("mount").join("downloads");
        let (expected, absent) = capture_save_location(&path, Some(&parent)).unwrap();
        assert!(absent);
        let wrong = match &expected {
            SaveVolume::UnixMount(_) | SaveVolume::Unix(_) => SaveVolume::Windows(u64::MAX),
            SaveVolume::Windows(serial) => SaveVolume::Windows(serial ^ 1),
        };
        assert!(open_save_location(&path, Some(&parent), Some(&wrong), true).is_err());
        assert!(!parent.join("mount").exists());
        let root = open_save_location(&path, Some(&parent), Some(&expected), true).unwrap();
        assert_eq!(save_volume(&root, &path).unwrap(), expected);
    }
}
