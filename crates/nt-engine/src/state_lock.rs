use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Read, Write};
use std::path::{Component, Path, PathBuf};

#[cfg(unix)]
use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};
#[cfg(windows)]
use std::os::windows::fs::{MetadataExt as _, OpenOptionsExt as _};

use crate::StartError;

pub(crate) struct StateLock(File);

const LOCK_NAME: &str = ".lock";

impl Drop for StateLock {
    fn drop(&mut self) {
        // Unlock explicitly so a successor can start immediately, including on Windows.
        // Closing the handle also releases the lock.
        let _ = self.0.unlock();
    }
}

pub(crate) fn resolve(state_dir: &Path) -> io::Result<PathBuf> {
    let state_dir = if state_dir.as_os_str().is_empty() {
        std::env::current_dir()?
    } else {
        std::path::absolute(state_dir)?
    };
    #[cfg(unix)]
    create_state_dir(&state_dir, crate::store::sync_state_dir)?;
    #[cfg(not(unix))]
    fs::create_dir_all(&state_dir)?;
    state_dir.canonicalize()
}

#[cfg(unix)]
fn create_state_dir(dir: &Path, sync_parent: impl Fn(&Path) -> io::Result<()>) -> io::Result<()> {
    let mut missing = Vec::new();
    for path in dir.ancestors() {
        match fs::metadata(path) {
            Ok(meta) if meta.is_dir() => break,
            Ok(_) => return Err(io::ErrorKind::NotADirectory.into()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => missing.push(path),
            Err(error) => return Err(error),
        }
    }
    for path in missing.into_iter().rev() {
        let created = match fs::create_dir(path) {
            Ok(()) => true,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists && path.is_dir() => false,
            Err(error) => return Err(error),
        };
        let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
        if let Err(error) = sync_parent(parent) {
            if created {
                let _ = fs::remove_dir(path);
            }
            return Err(error);
        }
    }
    Ok(())
}

pub(crate) fn acquire(state_dir: &Path) -> Result<StateLock, StartError> {
    // Keep this file in place between runs so contenders always lock the same file.
    let path = state_dir.join(LOCK_NAME);
    let mut file = lock_options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)?;
    let metadata = file.metadata()?;
    #[cfg(windows)]
    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
    #[cfg(windows)]
    let reparse = metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0;
    #[cfg(unix)]
    let reparse = false;
    if reparse || !metadata.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("state lock {} must be a regular file", path.display()),
        )
        .into());
    }

    #[cfg(unix)]
    let links = metadata.nlink();
    #[cfg(windows)]
    let links = winapi_util::file::information(&file)?.number_of_links();
    if links != 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("state lock {} must have exactly one link", path.display()),
        )
        .into());
    }
    match file.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => {
            return Err(StartError::StateDirInUse {
                path: state_dir.to_path_buf(),
                pid: recorded_pid(file),
            });
        }
        Err(TryLockError::Error(error)) => return Err(error.into()),
    }

    if let Err(error) = file
        .set_len(0)
        .and_then(|()| writeln!(file, "{}", std::process::id()))
    {
        tracing::warn!(path = %path.display(), %error, "cannot record the state directory lock PID");
    }
    Ok(StateLock(file))
}

fn lock_options() -> OpenOptions {
    let mut options = File::options();
    #[cfg(unix)]
    options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    #[cfg(windows)]
    {
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        const FILE_SHARE_READ: u32 = 1;
        const FILE_SHARE_WRITE: u32 = 2;
        options
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE);
    }
    options
}

// Keep relative exports anchored to the path checked here even if the caller changes
// its working directory before the actor writes.
pub(crate) fn export_path(state_dir: &Path, path: &Path) -> io::Result<PathBuf> {
    let path = std::path::absolute(path)?;
    let lock = state_dir.join(LOCK_NAME);
    if path == lock || is_lock_path(&path, &lock)? {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "cannot export to the state directory lock file",
        ));
    }
    Ok(path)
}

fn is_lock_path(path: &Path, lock: &Path) -> io::Result<bool> {
    #[cfg(unix)]
    let lookup = || -> io::Result<bool> {
        let target = fs::metadata(path)?;
        let lock = fs::metadata(lock)?;
        // Also catches aliases on case-insensitive Unix filesystems.
        Ok((target.dev(), target.ino()) == (lock.dev(), lock.ino()))
    };
    #[cfg(windows)]
    let lookup = || -> io::Result<bool> { Ok(path.canonicalize()? == lock) };
    match lookup() {
        // Export creates missing parents. With a '..' component, creating a parent
        // could make a previously missing path resolve to the existing lock.
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            if path.components().any(|part| part == Component::ParentDir)
                && let Some(parent) = path.parent()
            {
                fs::create_dir_all(parent)?;
                match lookup() {
                    Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
                    result => result,
                }
            } else {
                Ok(false)
            }
        }
        result => result,
    }
}

fn recorded_pid(file: File) -> Option<u32> {
    // Windows and some network filesystems deny reads through a contending handle.
    let mut text = String::new();
    file.take(16).read_to_string(&mut text).ok()?;
    text.trim().parse().ok().filter(|&pid| pid != 0)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[cfg(unix)]
    #[test]
    fn syncs_each_new_state_directory_entry_and_skips_existing_directories() {
        let root = tempfile::tempdir().unwrap();
        let parent = root.path().join("new");
        let state = parent.join("state");
        let synced = std::cell::RefCell::new(Vec::new());
        let record = |path: &Path| {
            assert!(path.is_dir());
            synced.borrow_mut().push(path.to_path_buf());
            Ok(())
        };
        create_state_dir(&state, record).unwrap();
        assert_eq!(*synced.borrow(), [root.path().to_path_buf(), parent]);
        synced.borrow_mut().clear();
        create_state_dir(&state, record).unwrap();
        assert!(synced.into_inner().is_empty());
    }

    #[test]
    fn existing_lock_file_can_be_locked_again_after_release() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(".lock");
        fs::write(&path, "4294967295\n").unwrap();

        let lock = acquire(dir.path()).unwrap();
        assert!(matches!(
            acquire(dir.path()),
            Err(StartError::StateDirInUse { .. })
        ));
        drop(lock);

        assert_eq!(
            fs::read_to_string(path).unwrap(),
            format!("{}\n", std::process::id())
        );
        assert!(acquire(dir.path()).is_ok());
    }

    #[test]
    fn contention_does_not_require_a_readable_pid() {
        let dir = tempfile::tempdir().unwrap();
        let lock = File::create(dir.path().join(LOCK_NAME)).unwrap();
        lock.try_lock().unwrap();
        assert!(matches!(
            acquire(dir.path()),
            Err(StartError::StateDirInUse { pid: None, .. })
        ));
    }

    #[test]
    fn symbolic_lock_leaves_its_target_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("target");
        fs::write(&target, b"keep me").unwrap();
        let path = dir.path().join(LOCK_NAME);
        #[cfg(unix)]
        std::os::unix::fs::symlink(&target, &path).unwrap();
        #[cfg(windows)]
        if let Err(error) = std::os::windows::fs::symlink_file(&target, &path) {
            // Windows without Developer Mode may deny symlink creation to this test.
            if error.raw_os_error() == Some(1314) {
                return;
            }
            panic!("cannot create test symlink: {error}");
        }

        assert!(acquire(dir.path()).is_err());
        assert_eq!(fs::read(target).unwrap(), b"keep me");
    }

    #[test]
    fn hard_linked_lock_leaves_its_target_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("target");
        fs::write(&target, b"keep me").unwrap();
        fs::hard_link(&target, dir.path().join(LOCK_NAME)).unwrap();

        assert!(acquire(dir.path()).is_err());
        assert_eq!(fs::read(target).unwrap(), b"keep me");
    }

    #[test]
    fn a_directory_cannot_be_a_lock_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(LOCK_NAME);
        fs::create_dir(&path).unwrap();
        assert!(acquire(dir.path()).is_err());
        assert!(path.is_dir());
    }

    #[test]
    fn export_cannot_replace_the_lock_through_equivalent_paths() {
        let dir = tempfile::tempdir().unwrap();
        let state = resolve(&dir.path().join("state")).unwrap();
        let _lock = acquire(&state).unwrap();
        let mut paths = vec![
            state.join(LOCK_NAME),
            dir.path().join("state/../state").join(LOCK_NAME),
            dir.path().join("state/missing/..").join(LOCK_NAME),
        ];
        #[cfg(unix)]
        {
            let alias = dir.path().join("alias");
            std::os::unix::fs::symlink(&state, &alias).unwrap();
            paths.push(alias.join(LOCK_NAME));
        }
        let upper = state.join(".LOCK");
        if upper.exists() {
            paths.push(upper);
        }
        for path in paths {
            let error = export_path(&state, &path).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{path:?}");
        }
        assert!(matches!(
            acquire(&state),
            Err(StartError::StateDirInUse { .. })
        ));
    }
}
