//! Path-based filesystem capacity for local and remotely authorized download directories.

use std::io;
use std::path::{Path, PathBuf};

/// Filesystem capacity in bytes.
#[derive(Debug)]
pub struct FilesystemSpace {
    /// Bytes available to the calling user.
    pub available: u64,
    /// Total filesystem size.
    pub total: u64,
}

/// Queries the filesystem containing `path`, which must exist.
///
/// # Errors
/// Returns the OS error if the filesystem could not be queried.
#[cfg(unix)]
pub fn filesystem_space(path: &Path) -> io::Result<FilesystemSpace> {
    let stats = rustix::fs::statvfs(path)?;
    Ok(FilesystemSpace {
        available: stats.f_bavail.saturating_mul(stats.f_frsize),
        total: stats.f_blocks.saturating_mul(stats.f_frsize),
    })
}

/// Queries the filesystem containing `path`, which must exist.
///
/// # Errors
/// Returns the OS error if the filesystem could not be queried.
#[cfg(windows)]
pub fn filesystem_space(path: &Path) -> io::Result<FilesystemSpace> {
    let stats = fs4::statvfs(path)?;
    Ok(FilesystemSpace {
        available: stats.available_space(),
        total: stats.total_space(),
    })
}

/// Queries the destination directory or its closest existing ancestor on a blocking worker.
///
/// # Errors
/// Returns an error when the destination cannot be resolved or queried.
pub async fn download_disk_space(path: PathBuf) -> io::Result<FilesystemSpace> {
    tokio::task::spawn_blocking(move || {
        for ancestor in path.ancestors() {
            let ancestor = if ancestor.as_os_str().is_empty() {
                Path::new(".")
            } else {
                ancestor
            };
            match ancestor.metadata() {
                Ok(metadata) if metadata.is_dir() => return filesystem_space(ancestor),
                Ok(_) => return Err(io::ErrorKind::NotADirectory.into()),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        Err(io::ErrorKind::NotFound.into())
    })
    .await
    .map_err(io::Error::other)?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn uses_the_destination_filesystem_for_a_missing_directory() {
        let dir = tempfile::tempdir().unwrap();
        let direct = filesystem_space(dir.path()).unwrap();
        let nested = download_disk_space(dir.path().join("not/yet/created"))
            .await
            .unwrap();
        assert_eq!(nested.total, direct.total);
        assert!(nested.available <= nested.total && nested.total > 0);
    }

    #[tokio::test]
    async fn a_file_is_not_a_download_directory() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let error = download_disk_space(file.path().to_path_buf())
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotADirectory);
    }
}
