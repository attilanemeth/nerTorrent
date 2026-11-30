use std::fs;
use std::os::windows::fs::{FileTypeExt as _, OpenOptionsExt as _, symlink_dir, symlink_file};

use super::*;
use crate::bound::{Access, reservation_changed};

impl Link<'_> {
    pub(in crate::bound) fn matching(self, target: &Path) -> io::Result<Option<FileIdentity>> {
        let entry = match platform::open_link_entry(self.directory.handle, self.name) {
            Ok(entry) => entry,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        if !self.matches_type(&entry)? {
            return Err(link_conflict());
        }
        let identity = platform::entry_identity(&entry)?;

        // std reads reparse data by path. Hold the validated parents and pin
        // the same leaf found by the relative, no-follow lookup during the read.
        let (parent, _pinned) = self.directory.pin_path()?;
        let path = parent.join(self.name);
        let pinned = pin_link(&path)?;
        if platform::entry_identity(&pinned)? != identity || !self.matches_type(&pinned)? {
            return Err(reservation_changed());
        }
        let actual = fs::read_link(path).map_err(|error| {
            // std reports unsupported reparse types without an OS error.
            if error.raw_os_error().is_none() {
                io::Error::new(io::ErrorKind::AlreadyExists, error)
            } else {
                error
            }
        })?;
        if actual.as_os_str() != target.as_os_str() {
            return Err(link_conflict());
        }
        Ok(Some(identity))
    }

    fn matches_type(self, entry: &File) -> io::Result<bool> {
        let kind = entry.metadata()?.file_type();
        Ok(if self.is_directory {
            kind.is_symlink_dir()
        } else {
            kind.is_symlink_file()
        })
    }

    pub(super) fn publish(self, target: &Path) -> io::Result<()> {
        let (parent, _pinned) = self.directory.pin_path()?;
        let path = parent.join(self.name);
        if self.is_directory {
            symlink_dir(target, path)
        } else {
            symlink_file(target, path)
        }
    }
}

pub(in crate::bound) fn verify_target(
    root: &SaveDirectory,
    target: &SymlinkTarget,
) -> io::Result<()> {
    if target.is_directory {
        let path = &target.path;
        let parent = root.open_parent(path)?;
        let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
        platform::open_dir(parent.as_ref().unwrap_or(&root.handle), name)?;
    } else {
        platform::file_info(&root.open_file(&target.path, Access::Inspect)?)?;
    }
    Ok(())
}

fn pin_link(path: &Path) -> io::Result<File> {
    const FILE_READ_DATA: u32 = 0x0001;
    const FILE_READ_ATTRIBUTES: u32 = 0x0080;
    const FILE_SHARE_READ: u32 = 0x0001;
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
    File::options()
        .access_mode(FILE_READ_DATA | FILE_READ_ATTRIBUTES)
        .share_mode(FILE_SHARE_READ)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)
}
