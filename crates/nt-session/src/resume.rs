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
//! * A partial-piece block map lists only blocks of write-through pieces whose write had
//!   completed when the actor captured the record, so the same sync covers them. On load a map
//!   is kept if every file under its piece exists with its exact length; the mtime is not
//!   consulted (it moves with every later write, which would drop every map after `kill -9`).
//!   The piece hash at completion is the authority: stale or altered blocks only cost a re-fetch.

use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::net::IpAddr;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use std::collections::BTreeMap;

use nt_core::{Bitfield, Id20, Id32, InfoHash, PieceIndex};
use nt_metainfo::Metainfo;
use nt_resume::{BanMetadata, FileState, ResumeData, ResumeRecord, Stats, Timestamp};
use nt_storage::{FileStat, StorageLayout};
use tracing::{info, warn};

/// `BanMetadata::reason` of a peer banned for sending corrupt data.
pub(crate) const BAN_CORRUPT: u32 = 1;

/// Directory of the resume files under the session's state directory.
pub(crate) fn dir(state_dir: &Path) -> PathBuf {
    state_dir.join("resume")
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
fn piece_ranges(layout: &StorageLayout) -> Vec<Range<u32>> {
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
pub(crate) fn load(
    dir: &Path,
    meta: &Metainfo,
    layout: &StorageLayout,
    root: &Path,
    stat: &StatFn,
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
        restored,
        paused,
        file_priorities: file_priorities.clone(),
        sequential,
    };
    if is_invalidated(&data) {
        info!("an earlier recheck did not finish; checking all data");
        return unusable(None);
    }
    if data.have.len() != layout.num_pieces()
        || data.files.len() != layout.files().len()
        || data.save_path != absolute(root)
    {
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
    let bans = data
        .banned_peers
        .iter()
        .map(|ip| (*ip, ban_metadata.get(ip).copied().unwrap_or_default()))
        .collect();
    let partial = usable_partials(data.partial_pieces, layout, stat);
    let restored = Restored {
        trusted: v.trusted_pieces,
        recheck,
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

/// Writes the record for `snapshot`: stats the files (the caller has synced the data
/// already) and replaces the old record atomically.
pub(crate) fn write(
    dir: &Path,
    stat: &StatFn,
    layout: &StorageLayout,
    snapshot: Snapshot,
) -> io::Result<()> {
    fs::create_dir_all(dir)?;
    let info_hash = snapshot.info_hash;
    let mut data = ResumeData::new(
        info_hash,
        snapshot.save_path,
        snapshot.have,
        file_states(layout, stat),
    );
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
    nt_resume::write_atomic(dir, info_hash, &bytes)
}

/// What [`write_invalidated`] carries over from the old record besides counters and bans.
#[derive(Debug, Default)]
pub(crate) struct Kept {
    /// One byte per layout file (see `select::priority_byte`).
    pub(crate) file_priorities: Vec<u8>,
    pub(crate) sequential: bool,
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
    fs::create_dir_all(dir)?;
    let mut data = ResumeData::new(
        info_hash,
        save_path,
        Bitfield::new(0),
        vec![FileState::default(); kept.file_priorities.len()],
    );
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
    info_hash: InfoHash,
    keep_links: bool,
) -> io::Result<()> {
    let wire_id = info_hash.wire_id();
    let dir = dir(state_dir);
    let mut first = nt_resume::remove(&dir, info_hash).err();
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

/// Reads a saved `info` dictionary (at most `max` bytes) with its SHA-1 and SHA-256, for the
/// caller to compare with the info hash. `None` if there is none or it cannot be read.
pub(crate) fn load_info(dir: &Path, wire_id: Id20, max: u32) -> Option<(Bytes, Id20, Id32)> {
    let path = info_path(dir, wire_id);
    let file = match File::open(&path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return None,
        Err(e) => {
            warn!(error = %e, "cannot read the saved metadata");
            return None;
        }
    };
    let mut bytes = Vec::new();
    if let Err(e) = file.take(u64::from(max) + 1).read_to_end(&mut bytes) {
        warn!(error = %e, "cannot read the saved metadata");
        return None;
    }
    if bytes.is_empty() || bytes.len() > max as usize {
        warn!("ignoring the saved metadata: bad size");
        return None;
    }
    info!(bytes = bytes.len(), "saved metadata found");
    let sha1 = nt_hash::sha1(&bytes);
    let sha256 = nt_hash::sha256(&bytes);
    Some((Bytes::from(bytes.into_boxed_slice()), sha1, sha256))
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
            let loaded = load(root, meta, &layout, root, &stat);
            assert_eq!(loaded.file_priorities, [7]);
            let restored = loaded.restored.unwrap();
            assert_eq!(restored.trusted.get(0), trusted);
            assert_eq!(restored.recheck.get(0), !trusted);
            assert!(!restored.trusted.get(1));
            assert!(!restored.recheck.get(1));
        }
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
        remove_all(state.path(), ih, false).unwrap();
        assert!(!stale.exists() && !legacy.exists());
        assert!(neighbour.exists());
    }
}
