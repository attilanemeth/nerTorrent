use std::fs::File;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Access {
    Read,
    Write,
    Sync,
}

/// The caller chooses a trusted save directory. Every torrent-controlled name is
/// opened relative to this capability, including when an evicted file is reopened.
#[derive(Debug)]
pub(crate) struct SaveDirectory {
    path: PathBuf,
    has_hidden_paths: bool,
    handle: Mutex<Option<Arc<File>>>,
}

impl SaveDirectory {
    pub(crate) fn new(path: PathBuf, has_hidden_paths: bool) -> Self {
        Self {
            path,
            has_hidden_paths,
            handle: Mutex::new(None),
        }
    }

    fn handle(&self, create: bool) -> io::Result<Arc<File>> {
        let mut slot = self.handle.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(root) = &*slot {
            return Ok(Arc::clone(root));
        }
        let path = if self.path.as_os_str().is_empty() {
            Path::new(".")
        } else {
            &self.path
        };
        let path = std::path::absolute(path.components().collect::<PathBuf>())?;
        let (root, _) = crate::bound::root::open_local(&path, create)?;
        if self.has_hidden_paths
            && let Some(home) = std::env::home_dir()
            && let (Ok(root), Ok(home)) = (path.canonicalize(), home.canonicalize())
            && root == home
        {
            tracing::warn!("Torrent output includes a dot-prefixed path under the home directory");
        }
        let root = Arc::new(root);
        *slot = Some(Arc::clone(&root));
        Ok(root)
    }

    fn open(&self, path: &Path, access: Access) -> io::Result<(File, u64)> {
        let root = self.handle(access == Access::Write)?;
        let mut dir = None;
        let mut components = path.components().peekable();
        while let Some(Component::Normal(name)) = components.next() {
            let parent = dir.as_ref().unwrap_or(root.as_ref());
            if components.peek().is_none() {
                let file = platform::open_file(parent, name, access).map_err(|error| {
                    io::Error::new(error.kind(), format!("opening output {path:?}: {error}"))
                })?;
                #[cfg(feature = "bench-counters")]
                crate::bench_counters::record(|c| &mut c.metadata);
                let metadata = file.metadata()?;
                #[cfg(windows)]
                platform::reject_reparse_point(&metadata)?;
                if !metadata.is_file() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "output is not a regular file",
                    ));
                }
                return Ok((file, metadata.len()));
            }
            dir = Some(
                platform::open_dir(parent, name, access == Access::Write).map_err(|error| {
                    io::Error::new(
                        error.kind(),
                        format!("opening directory {name:?} for {path:?}: {error}"),
                    )
                })?,
            );
        }
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid relative output path",
        ))
    }

    pub(crate) fn open_payload(
        &self,
        path: &Path,
        length: u64,
        access: Access,
    ) -> io::Result<File> {
        let (file, actual) = self.open(path, access)?;
        // An over-long existing file stays readable inside the payload range, so a recheck
        // can still trust its pieces; writes and syncs refuse it (never modify a file that
        // is not ours to resize), and `verify_payload` (VerifyLengths) reports the extra
        // bytes before the torrent may seed.
        if actual > length && access != Access::Read {
            return Err(length_error(path, length, actual));
        }
        if actual < length {
            match access {
                // Sparse by default: extend the length without preallocating.
                Access::Write => file.set_len(length)?,
                Access::Sync => return Err(length_error(path, length, actual)),
                Access::Read => {}
            }
        }
        Ok(file)
    }

    pub(crate) fn verify_payload(&self, path: &Path, length: u64) -> io::Result<()> {
        let (_, actual) = self.open(path, Access::Read)?;
        if actual != length {
            return Err(length_error(path, length, actual));
        }
        Ok(())
    }
}

fn length_error(path: &Path, expected: u64, actual: u64) -> io::Error {
    let kind = if actual < expected {
        io::ErrorKind::UnexpectedEof
    } else {
        io::ErrorKind::InvalidData
    };
    io::Error::new(
        kind,
        format!("{path:?}: expected {expected} bytes, found {actual}"),
    )
}

#[cfg(unix)]
mod platform {
    use std::ffi::OsStr;
    use std::fs::File;
    use std::io;

    use rustix::fs::{Mode, OFlags, mkdirat, openat};

    use super::Access;

    const DIRECTORY: OFlags = OFlags::RDONLY
        .union(OFlags::DIRECTORY)
        .union(OFlags::NOFOLLOW)
        .union(OFlags::CLOEXEC);

    pub(super) fn open_dir(parent: &File, name: &OsStr, create: bool) -> io::Result<File> {
        #[cfg(feature = "bench-counters")]
        crate::bench_counters::record(|c| &mut c.dir_opens);
        match openat(parent, name, DIRECTORY, Mode::empty()) {
            Err(rustix::io::Errno::NOENT) if create => {
                match mkdirat(parent, name, Mode::from_bits_truncate(0o777)) {
                    Ok(()) | Err(rustix::io::Errno::EXIST) => {}
                    Err(error) => return Err(error.into()),
                }
                Ok(openat(parent, name, DIRECTORY, Mode::empty())?.into())
            }
            result => Ok(result?.into()),
        }
    }

    pub(super) fn open_file(parent: &File, name: &OsStr, access: Access) -> io::Result<File> {
        #[cfg(feature = "bench-counters")]
        crate::bench_counters::record(|c| &mut c.file_opens);
        let access_flags = match access {
            Access::Read => OFlags::RDONLY,
            Access::Write => OFlags::RDWR,
            Access::Sync => OFlags::WRONLY,
        };
        // A FIFO must not block a worker while we check the type of the opened handle.
        let flags = access_flags | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
        if access != Access::Write {
            return Ok(openat(parent, name, flags, Mode::empty())?.into());
        }
        let mode = Mode::from_bits_truncate(0o666);
        #[cfg(target_vendor = "apple")]
        let file = {
            // Darwin can return ENOENT to a concurrent openat(O_CREAT) loser even
            // though another writer just created the file. Use exclusive creation
            // and reopen the winner's file with O_NOFOLLOW on EEXIST.
            match openat(parent, name, flags, Mode::empty()) {
                Err(rustix::io::Errno::NOENT) => {}
                result => return Ok(result?.into()),
            }
            match openat(parent, name, flags | OFlags::CREATE | OFlags::EXCL, mode) {
                Err(rustix::io::Errno::EXIST) => openat(parent, name, flags, Mode::empty()),
                result => result,
            }
        };
        #[cfg(not(target_vendor = "apple"))]
        let file = openat(parent, name, flags | OFlags::CREATE, mode);
        Ok(file?.into())
    }
}

/// `fs_at` reports `ERROR_DIRECTORY` from `open_at` as `AlreadyExists` (it expects that code
/// only for a directory symlink opened as a file). Our callers ask for a directory, so a file
/// at that name is `NotADirectory`, as on Unix.
#[cfg(windows)]
pub(crate) fn fs_at_not_a_directory(error: io::Error) -> io::Error {
    const ERROR_DIRECTORY: i32 = 267;
    let inner = error
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<io::Error>())
        .and_then(io::Error::raw_os_error);
    if error.kind() == io::ErrorKind::AlreadyExists && inner == Some(ERROR_DIRECTORY) {
        io::Error::from_raw_os_error(ERROR_DIRECTORY)
    } else {
        error
    }
}

#[cfg(windows)]
mod platform {
    use std::ffi::OsStr;
    use std::fs::{File, Metadata};
    use std::io;
    use std::os::windows::fs::MetadataExt as _;

    use fs_at::os::windows::OpenOptionsExt as _;
    use fs_at::{OpenOptions as AtOptions, OpenOptionsWriteMode};

    use super::Access;

    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
    // NtCreateFile uses native create options and access masks.
    const FILE_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
    const FILE_DIRECTORY_FILE: u32 = 0x0001;
    const FILE_NON_DIRECTORY_FILE: u32 = 0x0040;
    const DIRECTORY_ACCESS: u32 = 0x0080 | 0x0020 | 0x0001; // read attributes, traverse, list
    const OBJ_CASE_INSENSITIVE: u32 = 0x0040;

    pub(super) fn reject_reparse_point(meta: &Metadata) -> io::Result<()> {
        if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "reparse point in output path",
            ));
        }
        Ok(())
    }

    fn check_directory(file: File) -> io::Result<File> {
        #[cfg(feature = "bench-counters")]
        crate::bench_counters::record(|c| &mut c.metadata);
        let meta = file.metadata()?;
        reject_reparse_point(&meta)?;
        if !meta.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::NotADirectory,
                "expected a directory",
            ));
        }
        Ok(file)
    }

    pub(super) fn open_dir(parent: &File, name: &OsStr, create: bool) -> io::Result<File> {
        #[cfg(feature = "bench-counters")]
        crate::bench_counters::record(|c| &mut c.dir_opens);
        let file = AtOptions::default()
            .desired_access(DIRECTORY_ACCESS)
            .create_options(FILE_OPEN_REPARSE_POINT | FILE_DIRECTORY_FILE)
            .object_attributes(OBJ_CASE_INSENSITIVE)
            .create(create)
            .open_at(parent, name)
            .map_err(super::fs_at_not_a_directory)?;
        check_directory(file)
    }

    pub(super) fn open_file(parent: &File, name: &OsStr, access: Access) -> io::Result<File> {
        #[cfg(feature = "bench-counters")]
        crate::bench_counters::record(|c| &mut c.file_opens);
        AtOptions::default()
            .read(true)
            .write(if access == Access::Read {
                OpenOptionsWriteMode::None
            } else {
                OpenOptionsWriteMode::Write
            })
            .create_options(FILE_OPEN_REPARSE_POINT | FILE_NON_DIRECTORY_FILE)
            .object_attributes(OBJ_CASE_INSENSITIVE)
            .create(access == Access::Write)
            .open_at(parent, name)
    }
}
