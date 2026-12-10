use std::ffi::OsStr;
use std::fs::File;
use std::io;
use std::path::Path;

use super::{Access, FileIdentity, FileInfo, SaveDirectory, platform as bound_fs};

#[derive(Clone, Copy)]
pub(super) struct Directory<'a> {
    pub(super) handle: &'a File,
    #[cfg(windows)]
    root: &'a SaveDirectory,
    #[cfg(windows)]
    relative: &'a Path,
}

impl<'a> Directory<'a> {
    pub(super) fn new(handle: &'a File, _root: &'a SaveDirectory, _relative: &'a Path) -> Self {
        Self {
            handle,
            #[cfg(windows)]
            root: _root,
            #[cfg(windows)]
            relative: _relative,
        }
    }

    pub(super) fn identity(self) -> io::Result<FileIdentity> {
        bound_fs::directory_identity(self.handle)
    }

    pub(super) fn entry(self, name: &'a OsStr) -> Entry<'a> {
        Entry {
            directory: self,
            name,
        }
    }

    #[cfg(unix)]
    pub(super) fn available_space(self) -> io::Result<u64> {
        let stats = rustix::fs::fstatvfs(self.handle)?;
        Ok(stats.f_bavail.saturating_mul(stats.f_frsize))
    }

    #[cfg(windows)]
    pub(super) fn available_space(self) -> io::Result<u64> {
        let (path, _pinned) = self.pin_path()?;
        Ok(fs4::statvfs(path)?.available_space())
    }

    /// Syncs through a descriptor of its own: the save root's handle is shared between
    /// torrents, and on Linux a writeback error is reported once per open file description.
    #[cfg(unix)]
    pub(super) fn sync(self) -> io::Result<()> {
        bound_fs::open_dir(self.handle, OsStr::new("."))?.sync_all()
    }

    #[cfg(windows)]
    pub(super) fn sync(self) -> io::Result<()> {
        let (path, _pinned) = self.pin_path()?;
        let directory = open_windows_directory(&path, true)?;
        if bound_fs::directory_identity(&directory)? != self.identity()? {
            return Err(super::reservation_changed());
        }
        directory.sync_all()
    }

    #[cfg(windows)]
    pub(super) fn pin_path(self) -> io::Result<(std::path::PathBuf, Vec<File>)> {
        let mut path = self.root.path.clone();
        let root = open_windows_directory(&path, false)?;
        if bound_fs::directory_identity(&root)? != self.root.identity {
            return Err(super::reservation_changed());
        }
        let mut pinned = vec![root];
        for component in self.relative.components() {
            path.push(component.as_os_str());
            let directory = open_windows_directory(&path, false)?;
            bound_fs::directory_identity(&directory)?;
            pinned.push(directory);
        }
        let leaf = pinned.last().ok_or(io::ErrorKind::InvalidInput)?;
        if bound_fs::directory_identity(leaf)? != self.identity()? {
            return Err(super::reservation_changed());
        }
        // Get a verbatim path for the Windows rename API, including long paths.
        Ok((path.canonicalize()?, pinned))
    }
}

#[derive(Clone, Copy)]
pub(super) struct Entry<'a> {
    pub(super) directory: Directory<'a>,
    name: &'a OsStr,
}

impl Entry<'_> {
    pub(super) fn open(self, access: Access) -> io::Result<(File, FileInfo)> {
        let file = bound_fs::open_file(self.directory.handle, self.name, access)?;
        let info = bound_fs::file_info(&file)?;
        Ok((file, info))
    }

    pub(super) fn sync_file(self) -> io::Result<()> {
        #[cfg(unix)]
        let access = Access::Read;
        #[cfg(windows)]
        let access = Access::Write;
        self.open(access)?.0.sync_all()
    }

    pub(super) fn remove(self) -> io::Result<()> {
        bound_fs::remove_file(self.directory.handle, self.name)
    }

    #[cfg(all(
        unix,
        any(
            target_vendor = "apple",
            target_os = "linux",
            target_os = "android",
            target_os = "redox"
        )
    ))]
    pub(super) fn rename_to(self, target: Self, on_publish: impl FnOnce()) -> io::Result<()> {
        use rustix::fs::{RenameFlags, renameat_with};
        renameat_with(
            self.directory.handle,
            self.name,
            target.directory.handle,
            target.name,
            RenameFlags::NOREPLACE,
        )?;
        on_publish();
        Ok(())
    }

    #[cfg(all(
        unix,
        not(any(
            target_vendor = "apple",
            target_os = "linux",
            target_os = "android",
            target_os = "redox"
        ))
    ))]
    pub(super) fn rename_to(self, target: Self, on_publish: impl FnOnce()) -> io::Result<()> {
        use rustix::fs::{AtFlags, linkat};
        // Other Unix targets lack a no-replace rename in rustix. Publish the
        // new hard link durably before unlinking the old one.
        linkat(
            self.directory.handle,
            self.name,
            target.directory.handle,
            target.name,
            AtFlags::empty(),
        )?;
        on_publish();
        target.directory.sync()?;
        self.remove()
    }

    #[cfg(windows)]
    pub(super) fn rename_to(self, target: Self, on_publish: impl FnOnce()) -> io::Result<()> {
        let (source, _source_dirs) = self.directory.pin_path()?;
        let (destination, _destination_dirs) = target.directory.pin_path()?;
        let (_, info) = self.open(Access::Inspect)?;
        if info.identity.volume != target.directory.identity()?.volume {
            return Err(io::ErrorKind::CrossesDevices.into());
        }
        // fs_at provides relative opens/deletes, but no Windows rename. TempPath
        // invokes MoveFileExW without the replace or cross-volume copy flags.
        // Disable its drop cleanup because the source must survive any failure.
        let mut source = tempfile::TempPath::try_from_path(source.join(self.name))?;
        source.disable_cleanup(true);
        source
            .persist_noclobber(destination.join(target.name))
            .map_err(|error| error.error)?;
        on_publish();
        Ok(())
    }
}

impl SaveDirectory {
    /// Flushes changes to the entries named by this directory. Call on a disk worker.
    ///
    /// # Errors
    /// An error opening or syncing the directory.
    pub fn sync_entries(&self) -> io::Result<()> {
        Directory::new(&self.handle, self, Path::new("")).sync()
    }

    /// Flushes the parent directories of entries created when opening this save root.
    /// Call on a blocking worker before committing a reference to the new directory.
    ///
    /// # Errors
    /// Returns an error if a parent directory cannot be opened or synced.
    pub fn sync_new_root_parents(&self) -> io::Result<()> {
        #[cfg(unix)]
        {
            let mut directory = None;
            for _ in 0..self.new_root_depth {
                let child = directory.as_ref().unwrap_or(self.handle.as_ref());
                let parent = bound_fs::open_dir(child, OsStr::new(".."))?;
                parent.sync_all()?;
                directory = Some(parent);
            }
        }
        #[cfg(windows)]
        for parent in self.path.ancestors().skip(1).take(self.new_root_depth) {
            open_windows_directory(&parent.canonicalize()?, true)?.sync_all()?;
        }
        Ok(())
    }
}

#[cfg(windows)]
fn open_windows_directory(path: &Path, writable: bool) -> io::Result<File> {
    use std::os::windows::fs::OpenOptionsExt as _;

    const FILE_READ_ATTRIBUTES: u32 = 0x0080;
    const FILE_LIST_DIRECTORY: u32 = 0x0001;
    const GENERIC_WRITE: u32 = 0x4000_0000;
    const FILE_SHARE_READ_WRITE: u32 = 0x0003;
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
    let access =
        FILE_READ_ATTRIBUTES | FILE_LIST_DIRECTORY | if writable { GENERIC_WRITE } else { 0 };
    File::options()
        .access_mode(access)
        // Deny delete sharing while a path-based filesystem operation runs.
        .share_mode(FILE_SHARE_READ_WRITE)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)
}
