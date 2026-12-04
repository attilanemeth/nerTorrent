use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use nt_core::{Id20, InfoHash};

use crate::{MAX_RECORD_BYTES, ResumeData, ResumeError, ResumeRecord};

/// Failure loading a resume record. Corrupt or mismatched records require a full recheck.
#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    #[error("resume I/O: {0}")]
    Io(#[from] io::Error),
    #[error("corrupt resume record: {0}")]
    Corrupt(#[from] ResumeError),
    #[error("resume record belongs to a different torrent")]
    WrongTorrent,
}

/// Publishes a snapshot in an existing, application-owned directory.
///
/// Run on the disk thread pool. Sync the torrent data before calling this function.
/// A same-directory temporary file is synced via `File::sync_all` and then
/// renamed over the old checkpoint. Unix also syncs the directory. On Windows,
/// `std::fs::rename` provides MoveFileEx-style replacement and there is no
/// directory sync. If directory sync fails, the new checkpoint may already be visible.
///
/// Each torrent should have one writer to preserve checkpoint order. A stable
/// per-torrent lock file serializes overlapping writes. With the lock held, the
/// store removes abandoned temporary siblings before staging the next write.
pub fn write_atomic(dir: &Path, info_hash: InfoHash, bytes: &[u8]) -> io::Result<()> {
    if bytes.len() > MAX_RECORD_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            ResumeError::TooLarge,
        ));
    }
    let name = filename(info_hash);
    let path = dir.join(&name);
    let lock = lock_writer(dir, &name)?;
    let (file, temp) = stage_write(dir, &name)?;
    if let Err(error) = publish(file, &temp, &path, bytes) {
        let _ = fs::remove_file(&temp);
        return Err(error);
    }
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    drop(lock);
    Ok(())
}

const RECOVERY_SUFFIX: &str = ".recovery";

/// Atomically moves the exact published checkpoint to its recovery name. Readers keep
/// its volume binding and use its have-set only as recheck candidates. Run on a blocking
/// worker, with the caller preventing older writes from republishing the checkpoint.
/// On Unix the directory is synced before returning.
///
/// # Errors
/// Returns I/O errors from locking, renaming, or syncing the checkpoint directory.
pub fn move_checkpoint_to_recovery(dir: &Path, info_hash: InfoHash) -> io::Result<()> {
    let name = filename(info_hash);
    let _lock = lock_writer(dir, &name)?;
    match fs::rename(
        dir.join(&name),
        dir.join(format!("{name}{RECOVERY_SUFFIX}")),
    ) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        result => result?,
    }
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    Ok(())
}

/// Deletes the published snapshot of a torrent together with its lock file and any staged
/// temporary files. For a v1 or v2 hash it also deletes the record of the hybrid torrent that
/// has that hash as one half (`hybrid-<v1>-<v2>.resume`): an entry known only by one hash
/// (a magnet) cannot tell which record is its own. Names are matched on the full hash, so
/// other torrents' files are never touched. Missing files are not an error. Run on a
/// blocking or disk thread, after the torrent's last write: it waits for the per-torrent
/// write lock, so a write that is still running finishes first (and is then deleted), but a
/// write started afterwards would publish a new record.
///
/// # Errors
/// The first I/O error other than a missing file; every file is still tried.
pub fn remove(dir: &Path, info_hash: InfoHash) -> io::Result<()> {
    remove_preserving(dir, info_hash, &HashSet::new())
}

/// Like [`remove`], preserving hybrid checkpoints (and their staging and lock
/// files) with a swarm ID still registered by another torrent.
///
/// # Errors
/// The first I/O error other than a missing file.
pub fn remove_preserving(
    dir: &Path,
    info_hash: InfoHash,
    active: &HashSet<Id20>,
) -> io::Result<()> {
    if matches!(info_hash, InfoHash::Hybrid { .. })
        && info_hash.swarm_ids().any(|(_, id)| active.contains(&id))
    {
        return Ok(());
    }
    let mut bases = vec![filename(info_hash)];
    let mut first = None;
    match fs::read_dir(dir) {
        Ok(entries) => {
            for entry in entries.flatten() {
                let file_name = entry.file_name();
                if let Some(base) = file_name.to_str().and_then(|n| record_base(n, info_hash))
                    && !bases.iter().any(|b| b == base)
                    && (active.is_empty() || !shared_hybrid(base, active))
                {
                    bases.push(base.to_owned());
                }
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => first = Some(error),
    }
    for name in bases {
        // A failed lock does not stop the deletion; the error is reported at the end.
        let lock = match lock_writer(dir, &name) {
            Ok(lock) => Some(lock),
            Err(error) => {
                if error.kind() != io::ErrorKind::NotFound {
                    first.get_or_insert(error);
                }
                None
            }
        };
        let tmp_prefix = format!("{name}.");
        let mut victims = vec![
            dir.join(&name),
            dir.join(format!("{name}{RECOVERY_SUFFIX}")),
        ];
        if let Ok(entries) = fs::read_dir(dir) {
            for entry in entries.flatten() {
                let file_name = entry.file_name();
                if file_name
                    .to_str()
                    .and_then(|n| n.strip_prefix(&tmp_prefix))
                    .is_some_and(|suffix| suffix.ends_with(".tmp") || suffix == "tmp")
                {
                    victims.push(entry.path());
                }
            }
        }
        for path in victims {
            if let Err(error) = remove_temp(&path) {
                first.get_or_insert(error);
            }
        }
        drop(lock);
        if let Err(error) = remove_temp(&dir.join(format!("{name}.lock"))) {
            first.get_or_insert(error);
        }
    }
    #[cfg(unix)]
    if let Ok(d) = File::open(dir) {
        let _ = d.sync_all();
    }
    first.map_or(Ok(()), Err)
}

/// Whether a published or recovery checkpoint exists for `info_hash`, including a hybrid
/// checkpoint that contains either requested half.
///
/// # Errors
/// An I/O error other than a missing directory while listing `dir`.
pub fn has_record(dir: &Path, info_hash: InfoHash) -> io::Result<bool> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let file_name = entry?.file_name();
        if let Some(name) = file_name.to_str()
            && record_base(name, info_hash)
                .is_some_and(|base| name == base || name.ends_with(RECOVERY_SUFFIX))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn shared_hybrid(base: &str, active: &HashSet<Id20>) -> bool {
    let Some((v1, v2)) = base
        .strip_prefix("hybrid-")
        .and_then(|name| name.strip_suffix(".resume"))
        .and_then(|hashes| hashes.split_once('-'))
    else {
        return false;
    };
    v1.parse().is_ok_and(|id| active.contains(&id))
        || v2
            .get(..40)
            .and_then(|prefix| prefix.parse().ok())
            .is_some_and(|id| active.contains(&id))
}

/// The `<kind>-<hashes>.resume` name that a file name (the record itself, or its `.lock` or
/// staging file) belongs to, if that record is one of `hash`'s.
fn record_base(file_name: &str, hash: InfoHash) -> Option<&str> {
    let end = file_name.find(".resume")? + ".resume".len();
    let (base, rest) = file_name.split_at(end);
    if !(rest.is_empty() || rest == ".lock" || rest == RECOVERY_SUFFIX || rest.ends_with(".tmp")) {
        return None;
    }
    let stem = base.strip_suffix(".resume")?;
    let is_hex = |s: &str, len: usize| {
        s.len() == len
            && s.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    };
    let ours = match hash {
        InfoHash::V1(v1) => {
            let v1 = v1.to_string();
            stem == format!("v1-{v1}")
                || stem
                    .strip_prefix(&format!("hybrid-{v1}-"))
                    .is_some_and(|v2| is_hex(v2, 64))
        }
        InfoHash::V2(v2) => {
            let v2 = v2.to_string();
            stem == format!("v2-{v2}")
                || stem
                    .strip_prefix("hybrid-")
                    .and_then(|r| r.strip_suffix(&format!("-{v2}")))
                    .is_some_and(|v1| is_hex(v1, 40))
        }
        InfoHash::Hybrid { .. } => stem == filename(hash).trim_end_matches(".resume"),
    };
    ours.then_some(base)
}

fn write_options() -> OpenOptions {
    let mut options = File::options();
    options.write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
}

fn lock_writer(dir: &Path, name: &str) -> io::Result<File> {
    // Keep this file in place so subsequent writers always lock the same file.
    let lock = write_options()
        .create(true)
        .truncate(false)
        .open(dir.join(format!("{name}.lock")))?;
    lock.lock()?;
    Ok(lock)
}

fn stage_write(dir: &Path, name: &str) -> io::Result<(File, PathBuf)> {
    let prefix = format!("{name}.");
    let temp = dir.join(format!("{prefix}tmp"));
    remove_temp(&temp)?;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let filename = entry.file_name();
        let Some(suffix) = filename
            .to_str()
            .and_then(|name| name.strip_prefix(&prefix))
        else {
            continue;
        };
        // Migrate leftovers from versions that fell back to unique temp names.
        if suffix.ends_with(".tmp") && entry.file_type()?.is_file() {
            remove_temp(&entry.path())?;
        }
    }
    let file = write_options().create_new(true).open(&temp)?;
    Ok((file, temp))
}

fn remove_temp(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

fn publish(mut file: File, temp: &Path, path: &Path, bytes: &[u8]) -> io::Result<()> {
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(temp, path)
}

/// Loads the published snapshot on the disk thread pool.
///
/// Missing records return `Ok(None)`. Temporary files are ignored. A corrupt
/// record or one for another torrent is reported so the caller can recheck.
pub fn load(dir: &Path, info_hash: InfoHash) -> Result<Option<ResumeData>, LoadError> {
    Ok(load_record(dir, info_hash)?.map(|record| record.data))
}

/// Loads a published snapshot with its ban metadata on the disk thread pool.
///
/// If only a recovery snapshot exists, load it with revalidation required.
/// Missing, corrupt, and mismatched records are handled as in [`load`].
pub fn load_record(dir: &Path, info_hash: InfoHash) -> Result<Option<ResumeRecord>, LoadError> {
    let name = filename(info_hash);
    if let Some(record) = load_path(&dir.join(&name), info_hash)? {
        return Ok(Some(record));
    }
    let mut recovery = load_path(&dir.join(format!("{name}{RECOVERY_SUFFIX}")), info_hash)?;
    if let Some(record) = &mut recovery {
        record.data.needs_revalidation = true;
    }
    Ok(recovery)
}

fn load_path(path: &Path, info_hash: InfoHash) -> Result<Option<ResumeRecord>, LoadError> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if !metadata.is_file() {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "not a regular resume file").into());
    }
    if metadata.len() > MAX_RECORD_BYTES as u64 {
        return Err(ResumeError::TooLarge.into());
    }
    let file = match File::open(path) {
        Ok(file) => file,
        // The published file may have just moved to its recovery name.
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    file.take(MAX_RECORD_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    let record = ResumeRecord::decode(&bytes)?;
    if record.data.info_hash != info_hash {
        return Err(LoadError::WrongTorrent);
    }
    Ok(Some(record))
}

fn filename(hash: InfoHash) -> String {
    match hash {
        InfoHash::V1(v1) => format!("v1-{v1}.resume"),
        InfoHash::V2(v2) => format!("v2-{v2}.resume"),
        InfoHash::Hybrid { v1, v2 } => format!("hybrid-{v1}-{v2}.resume"),
    }
}

#[cfg(test)]
mod tests;
