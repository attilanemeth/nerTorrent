//! One open descriptor per bound save directory.
//!
//! Every [`super::SaveDirectory`] keeps its root open for handle-relative opens. Without
//! sharing, each torrent held its own descriptor for the same directory: a seedbox with
//! 10 000 torrents in one download folder used 10 000 descriptors for it, which the
//! session's descriptor budget does not count. A bind still opens and checks the path in
//! full; only the long-lived handle is shared once the fresh one proves to be the same
//! directory, reached by the same path through the same mount.
//!
//! Directory syncs never use the shared descriptor (see `Directory::sync`): on Linux a
//! writeback error is reported once per open file description, and one torrent's sync must
//! not consume an error another torrent's sync should see.

use std::collections::HashMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, PoisonError, Weak};

use super::FileIdentity;

/// Smallest table size at which dead entries are swept.
const MIN_SWEEP: usize = 64;

/// What tells two mounts of one directory apart: the filesystem id and mount flags
/// (a read-only bind mount differs in `ST_RDONLY`) and, on Linux, the mount id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct Mount {
    fsid: u64,
    flags: u64,
    id: u64,
}

pub(super) fn mount_of(file: &File) -> std::io::Result<Mount> {
    let vfs = rustix::fs::fstatvfs(file)?;
    #[cfg(target_os = "linux")]
    let id = rustix::fs::statx(
        file,
        "",
        rustix::fs::AtFlags::EMPTY_PATH,
        rustix::fs::StatxFlags::MNT_ID,
    )
    .ok()
    .filter(|statx| statx.stx_mask & rustix::fs::StatxFlags::MNT_ID.bits() != 0)
    .map_or(0, |statx| statx.stx_mnt_id);
    #[cfg(not(target_os = "linux"))]
    let id = 0;
    Ok(Mount {
        fsid: vfs.f_fsid,
        flags: vfs.f_flag.bits(),
        id,
    })
}

type Key = (FileIdentity, Mount, PathBuf);

/// Live root handles by directory identity, mount and the absolute path they were bound
/// through. A directory reached through another mount or spelling never borrows a handle.
struct Roots {
    open: HashMap<Key, Weak<File>>,
    /// Size at which the next sweep runs; doubles with the live count.
    sweep_at: usize,
}

impl Roots {
    fn new() -> Self {
        Self {
            open: HashMap::new(),
            sweep_at: MIN_SWEEP,
        }
    }

    /// The live handle for `key`, or `fresh` registered as it.
    fn get_or_insert(&mut self, key: Key, fresh: File) -> (Arc<File>, Option<File>) {
        // A volume that was force-unmounted and mounted again at the same path can come
        // back with the same identity and filesystem id, while the old descriptor only
        // fails (EBADF, ENOTDIR): never hand that one out again.
        if let Some(existing) = self.open.get(&key).and_then(Weak::upgrade)
            && existing.metadata().is_ok()
        {
            return (existing, Some(fresh));
        }
        if self.open.len() >= self.sweep_at {
            self.open.retain(|_, handle| handle.strong_count() > 0);
            self.open.shrink_to_fit();
            self.sweep_at = (self.open.len() * 2).max(MIN_SWEEP);
        }
        let handle = Arc::new(fresh);
        self.open.insert(key, Arc::downgrade(&handle));
        (handle, None)
    }
}

static ROOTS: LazyLock<Mutex<Roots>> = LazyLock::new(|| Mutex::new(Roots::new()));

/// Returns the live handle already bound to `identity` through `path` on the same mount,
/// or registers `fresh` as that handle (also in place of a handle whose volume is gone). A live `Weak` keeps its descriptor open, so the
/// identity cannot have been recycled for another directory. If the mount cannot be
/// read, the fresh handle is used unshared. The lock is held only for the table lookup;
/// an unused fresh handle is closed after it is released.
pub(super) fn root_handle(fresh: File, identity: FileIdentity, path: &Path) -> Arc<File> {
    let Ok(mount) = mount_of(&fresh) else {
        return Arc::new(fresh);
    };
    let (handle, unused) = ROOTS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get_or_insert((identity, mount, path.to_path_buf()), fresh);
    drop(unused);
    handle
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity(index: u64) -> FileIdentity {
        FileIdentity { volume: 1, index }
    }

    const MOUNT: Mount = Mount {
        fsid: 1,
        flags: 0,
        id: 0,
    };

    #[test]
    fn dead_entries_are_swept_and_the_table_follows_the_live_count() {
        let temp = tempfile::tempdir().unwrap();
        let file = || File::open(temp.path()).unwrap();
        let mut roots = Roots::new();
        let key = |i| (identity(i), MOUNT, PathBuf::from(format!("/d{i}")));
        // Keep descriptor usage below macOS's default limit, including concurrent tests.
        let dropped: Vec<_> = (0..80)
            .map(|i| roots.get_or_insert(key(i), file()).0)
            .collect();
        drop(dropped);
        let live: Vec<_> = (80..100)
            .map(|i| roots.get_or_insert(key(i), file()).0)
            .collect();
        // 80 dead and 20 live: the sweep at 128 entries has not run yet.
        assert_eq!(roots.open.len(), 100);
        let more: Vec<_> = (100..140)
            .map(|i| roots.get_or_insert(key(i), file()).0)
            .collect();
        assert_eq!(roots.open.len(), live.len() + more.len());
        // Swept at 128 entries down to the 48 live ones; the next sweep is at twice that.
        assert_eq!(roots.sweep_at, 2 * 48);
    }

    #[test]
    fn a_live_handle_is_shared_only_for_the_same_key() {
        let temp = tempfile::tempdir().unwrap();
        let file = || File::open(temp.path()).unwrap();
        let mut roots = Roots::new();
        let key = (identity(1), MOUNT, PathBuf::from("/d"));
        let (first, unused) = roots.get_or_insert(key.clone(), file());
        assert!(unused.is_none());
        let (again, unused) = roots.get_or_insert(key.clone(), file());
        assert!(Arc::ptr_eq(&first, &again) && unused.is_some());
        let read_only = Mount { flags: 1, ..MOUNT };
        let (other_mount, _) = roots.get_or_insert((identity(1), read_only, "/d".into()), file());
        assert!(!Arc::ptr_eq(&first, &other_mount));
        drop((first, again));
        let (after_close, unused) = roots.get_or_insert(key, file());
        assert!(
            unused.is_none(),
            "a closed handle is never handed out again"
        );
        drop(after_close);
    }
}
