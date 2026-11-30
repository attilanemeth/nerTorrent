use std::fs::File;
use std::io;

/// How bound storage grows a payload that is shorter than its declared length.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum Preallocation {
    /// Set the logical length on first write, leaving holes where supported.
    #[default]
    Sparse,
    /// Reserve disk space up to the declared length on first write. Use
    /// [`Self::Sparse`] if the platform or filesystem does not support reservation.
    ///
    /// Linux uses `fallocate`, and macOS uses `F_PREALLOCATE` through rustix.
    /// Windows uses `File::set_len`, which reserves space for normal NTFS files.
    /// Windows sparse and compressed files use the fallback.
    Full,
    /// Grow the file only as positional writes reach beyond its current end.
    /// Reads beyond the current end report `UnexpectedEof`.
    None,
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(super) fn allocate_full(file: &File, len: u64) -> io::Result<()> {
    use rustix::fs::{FallocateFlags, fallocate};

    if len > i64::MAX as u64 {
        return Err(io::ErrorKind::FileTooLarge.into());
    }
    // On macOS rustix uses F_PREALLOCATE with F_ALLOCATEALL, then sets EOF.
    rustix::io::retry_on_intr(|| fallocate(file, FallocateFlags::empty(), 0, len))
        .map_err(Into::into)
}

#[cfg(windows)]
pub(super) fn allocate_full(file: &File, len: u64) -> io::Result<()> {
    use std::os::windows::fs::MetadataExt as _;

    const FILE_ATTRIBUTE_SPARSE_FILE: u32 = 0x0200;
    const FILE_ATTRIBUTE_COMPRESSED: u32 = 0x0800;
    if file.metadata()?.file_attributes() & (FILE_ATTRIBUTE_SPARSE_FILE | FILE_ATTRIBUTE_COMPRESSED)
        != 0
    {
        return Err(io::ErrorKind::Unsupported.into());
    }
    file.set_len(len)
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
pub(super) fn allocate_full(_file: &File, _len: u64) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

pub(super) fn allocation_unsupported(error: &io::Error) -> bool {
    #[cfg(unix)]
    {
        use rustix::io::Errno;
        if [Errno::OPNOTSUPP, Errno::NOSYS, Errno::INVAL]
            .into_iter()
            .any(|errno| error.raw_os_error() == Some(errno.raw_os_error()))
        {
            return true;
        }
    }
    error.kind() == io::ErrorKind::Unsupported
}
