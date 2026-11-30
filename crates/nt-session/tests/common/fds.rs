//! Which files this process holds open (Linux and macOS): by identity (device and inode, which still
//! works for a deleted file) and by path (which tells the old and the new location of a
//! moved file apart).

use std::fs::File;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

fn fd_numbers() -> Vec<String> {
    std::fs::read_dir("/dev/fd")
        .unwrap()
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .collect()
}

/// `(dev, ino)` of a file, to be taken while it exists.
pub fn identity(path: &Path) -> (u64, u64) {
    let m = std::fs::metadata(path).unwrap();
    (m.dev(), m.ino())
}

/// How many descriptors of this process refer to the file with this identity. (The probe's
/// own descriptor of the directory listing never matches a regular file.)
pub fn open_handles(id: (u64, u64)) -> usize {
    fd_numbers()
        .into_iter()
        .filter(|n| {
            // Opening /dev/fd/N duplicates the descriptor; `fstat` of the copy names the file
            // (also a deleted one).
            File::open(format!("/dev/fd/{n}"))
                .and_then(|f| f.metadata())
                .is_ok_and(|m| (m.dev(), m.ino()) == id)
        })
        .count()
}

/// The paths of the regular files this process holds open.
pub fn open_paths() -> Vec<PathBuf> {
    fd_numbers()
        .into_iter()
        .filter_map(|n| fd_path(&n))
        .collect()
}

#[cfg(target_os = "linux")]
fn fd_path(n: &str) -> Option<PathBuf> {
    std::fs::read_link(format!("/dev/fd/{n}")).ok()
}

#[cfg(target_os = "macos")]
fn fd_path(n: &str) -> Option<PathBuf> {
    use nix::fcntl::{FcntlArg, fcntl};
    let file = File::open(format!("/dev/fd/{n}")).ok()?;
    let mut path = PathBuf::new();
    fcntl(&file, FcntlArg::F_GETPATH(&mut path)).ok()?;
    Some(path)
}

/// Open files under `dir`.
pub fn open_under(dir: &Path) -> Vec<PathBuf> {
    let dir = std::fs::canonicalize(dir).unwrap();
    open_paths()
        .into_iter()
        .filter(|p| p.starts_with(&dir))
        .collect()
}
