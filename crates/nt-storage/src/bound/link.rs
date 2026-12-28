use std::ffi::OsStr;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};

#[cfg(unix)]
use rustix::fs::{AtFlags, FileType, Stat, readlinkat, statat, symlinkat};

use super::mutation::{mutation_guards, outcome_for_error, outcome_for_result};
use super::{FileIdentity, OutputMutationOutcome, SaveDirectory, directory::Directory, platform};
use crate::layout::SymlinkTarget;

#[derive(Debug)]
struct LinkError {
    error: io::Error,
    outcome: OutputMutationOutcome,
}

impl LinkError {
    fn uncertain(error: io::Error) -> Self {
        Self {
            error,
            outcome: OutputMutationOutcome::Uncertain,
        }
    }

    fn from_publish(error: io::Error) -> Self {
        let outcome = outcome_for_error(&error, &[io::ErrorKind::AlreadyExists]);
        #[cfg(any(windows, test))]
        let outcome = if privilege_not_held(&error) {
            OutputMutationOutcome::Applied
        } else {
            outcome
        };
        Self { error, outcome }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Link<'a> {
    pub(super) directory: Directory<'a>,
    name: &'a OsStr,
    root: &'a SaveDirectory,
    path: &'a Path,
    #[cfg(windows)]
    is_directory: bool,
}

impl<'a> Link<'a> {
    pub(super) fn new(
        root: &'a SaveDirectory,
        parent: &'a File,
        path: &'a Path,
        _target: &SymlinkTarget,
    ) -> io::Result<Self> {
        Ok(Self {
            directory: Directory::new(
                parent,
                root,
                path.parent().ok_or(io::ErrorKind::InvalidInput)?,
            ),
            name: path.file_name().ok_or(io::ErrorKind::InvalidInput)?,
            root,
            path,
            #[cfg(windows)]
            is_directory: _target.is_directory,
        })
    }
}

impl Link<'_> {
    /// Publish a link exclusively, or recognise an identical existing entry.
    pub(super) fn create(self, target: &Path) -> io::Result<(FileIdentity, bool)> {
        if let Some(identity) = self.matching(target)? {
            return Ok((identity, false));
        }
        let guards = mutation_guards(&[(self.root, Some(self.path))])?;
        let (result, outcome) = match (|| {
            let created = match self.publish(target) {
                Ok(()) => true,
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => false,
                Err(error) => return Err(LinkError::from_publish(error)),
            };
            let identity = self
                .matching(target)
                .map_err(LinkError::uncertain)?
                .ok_or_else(|| LinkError::uncertain(io::ErrorKind::NotFound.into()))?;
            Ok((identity, created))
        })() {
            Ok(value) => (Ok(value), OutputMutationOutcome::Applied),
            Err(error) => (Err(error.error), error.outcome),
        };
        guards.finish_result(outcome, result)
    }

    pub(super) fn remove(self) -> io::Result<()> {
        let guards = mutation_guards(&[(self.root, Some(self.path))])?;
        let result = platform::remove_file(self.directory.handle, self.name);
        let outcome = outcome_for_result(&result, &[io::ErrorKind::NotFound]);
        guards.finish_result(outcome, result)
    }
}

#[cfg(unix)]
impl Link<'_> {
    /// Read and identify the directory entry itself, including dangling links.
    pub(super) fn matching(self, target: &Path) -> io::Result<Option<FileIdentity>> {
        let parent = self.directory.handle;
        let stat = match statat(parent, self.name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => stat,
            Err(rustix::io::Errno::NOENT) => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        if FileType::from_raw_mode(stat.st_mode) != FileType::Symlink
            || readlinkat(parent, self.name, Vec::new())?.as_bytes()
                != target.as_os_str().as_encoded_bytes()
        {
            return Err(link_conflict());
        }
        Ok(Some(identity(stat)))
    }

    fn publish(self, target: &Path) -> io::Result<()> {
        Ok(symlinkat(target, self.directory.handle, self.name)?)
    }
}

fn link_conflict() -> io::Error {
    io::Error::new(
        io::ErrorKind::AlreadyExists,
        "output does not match the expected symlink",
    )
}

#[cfg(unix)]
#[allow(
    clippy::unnecessary_cast,
    reason = "stat field types vary by Unix target"
)]
fn identity(stat: Stat) -> FileIdentity {
    FileIdentity {
        volume: stat.st_dev as u64,
        index: stat.st_ino as u64,
    }
}

#[cfg(unix)]
pub(super) fn verify_target(root: &SaveDirectory, target: &SymlinkTarget) -> io::Result<()> {
    let path = &target.path;
    let parent = root.open_parent(path)?;
    let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
    let stat = statat(
        parent.as_ref().unwrap_or(&root.handle),
        name,
        AtFlags::SYMLINK_NOFOLLOW,
    )?;
    let expected = if target.is_directory {
        FileType::Directory
    } else {
        FileType::RegularFile
    };
    if FileType::from_raw_mode(stat.st_mode) != expected {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "symlink target does not match its layout file type",
        ));
    }
    Ok(())
}

#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub(super) use windows::verify_target;

#[cfg(any(windows, test))]
pub(super) fn privilege_not_held(error: &io::Error) -> bool {
    const ERROR_PRIVILEGE_NOT_HELD: i32 = 1314;
    error.raw_os_error() == Some(ERROR_PRIVILEGE_NOT_HELD)
}

pub(super) fn relative_target(parent: &Path, target: &Path) -> PathBuf {
    let common = parent
        .components()
        .zip(target.components())
        .take_while(|(left, right)| left == right)
        .count();
    let mut relative = PathBuf::new();
    relative.extend(parent.components().skip(common).map(|_| ".."));
    relative.extend(target.components().skip(common));
    if relative.as_os_str().is_empty() {
        relative.push(".");
    }
    relative
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_missing_windows_symlink_privilege_is_unsupported() {
        assert!(privilege_not_held(&io::Error::from_raw_os_error(1314)));
        for code in [5, 50, 80, 183] {
            assert!(!privilege_not_held(&io::Error::from_raw_os_error(code)));
        }
        assert!(!privilege_not_held(&io::ErrorKind::PermissionDenied.into()));
    }
}
