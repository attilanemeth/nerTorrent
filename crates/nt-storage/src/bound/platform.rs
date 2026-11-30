use super::{Access, FileIdentity, FileInfo};

#[cfg(unix)]
pub(super) use unix::{
    create_dir, directory_identity, file_info, open_dir, open_file, open_root, remove_dir,
    remove_file, sparse_files_supported, stable_file_index,
};
#[cfg(windows)]
pub(super) use windows::{
    create_dir, directory_identity, entry_identity, file_info, open_dir, open_file,
    open_link_entry, open_root, remove_dir, remove_file, sparse_files_supported, stable_file_index,
};

/// Filesystem type names (as `statfs` reports them on macOS) whose file inode numbers are
/// not stable.
#[cfg_attr(not(target_vendor = "apple"), allow(dead_code))]
fn fat_family(fstypename: &[u8]) -> bool {
    matches!(fstypename, b"msdos" | b"exfat")
}

/// Whether a macOS filesystem type name (`f_fstypename`) has sparse files. HFS+, exFAT and
/// FAT zero-fill the gap when a write lands past the end of a file.
#[cfg_attr(not(target_vendor = "apple"), allow(dead_code))]
fn sparse_by_name(fstypename: &[u8]) -> bool {
    !matches!(fstypename, b"hfs" | b"exfat" | b"msdos")
}

/// Whether a Linux `statfs` `f_type` magic has sparse files (false for FAT, exFAT, HFS and HFS+).
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn sparse_by_magic(f_type: u64) -> bool {
    const MSDOS_SUPER_MAGIC: u64 = 0x4d44;
    const EXFAT_SUPER_MAGIC: u64 = 0x2011_BAB0;
    const HFS_SUPER_MAGIC: u64 = 0x4244;
    const HFSPLUS_SUPER_MAGIC: u64 = 0x482b;
    !matches!(
        f_type,
        MSDOS_SUPER_MAGIC | EXFAT_SUPER_MAGIC | HFS_SUPER_MAGIC | HFSPLUS_SUPER_MAGIC
    )
}

/// Whether a Windows volume filesystem name has sparse files. Unknown names default to yes.
#[cfg(any(windows, test))]
fn sparse_by_windows_name(name: &str) -> bool {
    !["FAT", "FAT32", "exFAT"]
        .iter()
        .any(|fat| name.eq_ignore_ascii_case(fat))
}

#[cfg(test)]
mod tests {
    #[test]
    fn sparse_classification() {
        assert!(!super::sparse_by_name(b"hfs"));
        assert!(!super::sparse_by_name(b"exfat"));
        assert!(!super::sparse_by_name(b"msdos"));
        assert!(super::sparse_by_name(b"apfs"));
        assert!(super::sparse_by_name(b"nfs"));
        assert!(super::sparse_by_name(b""));
        for magic in [0x4d44, 0x2011_BAB0, 0x4244, 0x482b] {
            assert!(!super::sparse_by_magic(magic));
        }
        assert!(super::sparse_by_magic(0xEF53)); // ext4
        assert!(super::sparse_by_magic(0x5846_5342)); // xfs
        assert!(super::sparse_by_magic(0));
    }

    #[test]
    fn windows_sparse_classification() {
        for name in ["FAT", "FAT32", "exFAT", "fat", "fat32", "EXFAT"] {
            assert!(!super::sparse_by_windows_name(name), "{name}");
        }
        for name in ["NTFS", "ReFS", "FAT64", "", "unknown"] {
            assert!(super::sparse_by_windows_name(name), "{name}");
        }
    }

    #[test]
    fn fat_family_names() {
        assert!(super::fat_family(b"exfat"));
        assert!(super::fat_family(b"msdos"));
        assert!(!super::fat_family(b"apfs"));
        assert!(!super::fat_family(b"hfs"));
        assert!(!super::fat_family(b""));
    }
}

#[cfg(unix)]
mod unix {
    use std::ffi::OsStr;
    use std::fs::{File, Metadata};
    use std::io;
    use std::os::unix::fs::MetadataExt as _;
    use std::path::Path;

    use rustix::fs::{AtFlags, Mode, OFlags, mkdirat, open, openat, unlinkat};

    use super::{Access, FileIdentity, FileInfo};

    const DIRECTORY: OFlags = OFlags::RDONLY
        .union(OFlags::DIRECTORY)
        .union(OFlags::NOFOLLOW)
        .union(OFlags::CLOEXEC);

    pub(crate) fn open_root(path: &Path) -> io::Result<File> {
        #[cfg(feature = "bench-counters")]
        crate::bench_counters::record(|c| &mut c.root_opens);
        Ok(open(path, DIRECTORY, Mode::empty())?.into())
    }

    pub(crate) fn open_dir(parent: &File, name: &OsStr) -> io::Result<File> {
        #[cfg(feature = "bench-counters")]
        crate::bench_counters::record(|c| &mut c.dir_opens);
        Ok(openat(parent, name, DIRECTORY, Mode::empty())?.into())
    }

    pub(crate) fn create_dir(parent: &File, name: &OsStr) -> io::Result<()> {
        Ok(mkdirat(parent, name, Mode::from_bits_truncate(0o777))?)
    }

    pub(crate) fn remove_dir(parent: &File, name: &OsStr) -> io::Result<()> {
        Ok(unlinkat(parent, name, AtFlags::REMOVEDIR)?)
    }

    pub(crate) fn remove_file(parent: &File, name: &OsStr) -> io::Result<()> {
        Ok(unlinkat(parent, name, AtFlags::empty())?)
    }

    pub(crate) fn open_file(parent: &File, name: &OsStr, access: Access) -> io::Result<File> {
        #[cfg(feature = "bench-counters")]
        crate::bench_counters::record(|c| &mut c.file_opens);
        // NONBLOCK allows fstat to reject a FIFO without blocking a disk worker.
        let flags = match access {
            Access::Inspect | Access::Read => OFlags::RDONLY,
            Access::Write => OFlags::RDWR,
            Access::Create => OFlags::RDWR | OFlags::CREATE | OFlags::EXCL,
        } | OFlags::NOFOLLOW
            | OFlags::CLOEXEC
            | OFlags::NONBLOCK;
        Ok(openat(parent, name, flags, Mode::from_bits_truncate(0o666))?.into())
    }

    fn identity(metadata: &Metadata) -> FileIdentity {
        FileIdentity {
            volume: metadata.dev(),
            index: metadata.ino(),
        }
    }

    /// Whether the inode number of a regular file on this filesystem identifies it. macOS
    /// FAT-family drivers (`msdos`, `exfat`: typical external drives) give an empty file a
    /// fresh placeholder inode on every look and a real one, derived from its first cluster,
    /// once it holds data.
    #[cfg(target_vendor = "apple")]
    pub(crate) fn stable_file_index(file: &File) -> bool {
        rustix::fs::fstatfs(file).map_or(true, |fs| {
            let name: Vec<u8> = fs
                .f_fstypename
                .iter()
                .take_while(|&&c| c != 0)
                .map(|&c| c as u8)
                .collect();
            !super::fat_family(&name)
        })
    }

    /// Linux keeps FAT inode numbers stable while the volume is mounted.
    #[cfg(not(target_vendor = "apple"))]
    pub(crate) fn stable_file_index(_file: &File) -> bool {
        true
    }

    /// Whether the filesystem holding `file` has sparse files. Unknown or error means yes.
    #[cfg(target_vendor = "apple")]
    pub(crate) fn sparse_files_supported(file: &File) -> bool {
        rustix::fs::fstatfs(file).map_or(true, |fs| {
            let name: Vec<u8> = fs
                .f_fstypename
                .iter()
                .take_while(|&&c| c != 0)
                .map(|&c| c as u8)
                .collect();
            super::sparse_by_name(&name)
        })
    }

    // `f_type` is signed or unsigned depending on the libc, so convert with `try_from`.
    #[cfg(target_os = "linux")]
    #[allow(clippy::unnecessary_fallible_conversions)]
    pub(crate) fn sparse_files_supported(file: &File) -> bool {
        rustix::fs::fstatfs(file).map_or(true, |fs| {
            super::sparse_by_magic(u64::try_from(fs.f_type).unwrap_or_default())
        })
    }

    #[cfg(not(any(target_vendor = "apple", target_os = "linux")))]
    pub(crate) fn sparse_files_supported(_file: &File) -> bool {
        true
    }

    pub(crate) fn directory_identity(file: &File) -> io::Result<FileIdentity> {
        #[cfg(feature = "bench-counters")]
        crate::bench_counters::record(|c| &mut c.metadata);
        Ok(identity(&file.metadata()?))
    }

    pub(crate) fn file_info(file: &File) -> io::Result<FileInfo> {
        #[cfg(feature = "bench-counters")]
        crate::bench_counters::record(|c| &mut c.metadata);
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "output is not a regular file",
            ));
        }
        Ok(FileInfo {
            identity: identity(&metadata),
            links: metadata.nlink(),
            len: metadata.len(),
            modified: metadata.modified().ok(),
        })
    }
}

#[cfg(windows)]
mod windows {
    use std::ffi::OsStr;
    use std::fs::{File, OpenOptions};
    use std::io;
    use std::os::windows::fs::OpenOptionsExt as _;
    use std::path::{Component, Path, Prefix};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use fs_at::os::windows::OpenOptionsExt as _;
    use fs_at::{OpenOptions as AtOptions, OpenOptionsWriteMode};
    use sysinfo::{DiskRefreshKind, Disks};
    use winapi_util::{HandleRef, file};

    use super::{Access, FileIdentity, FileInfo};

    const FILE_ATTRIBUTE_DIRECTORY: u64 = 0x0010;
    const FILE_ATTRIBUTE_REPARSE_POINT: u64 = 0x0400;
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
    const FILE_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
    const FILE_DIRECTORY_FILE: u32 = 0x0001;
    const FILE_NON_DIRECTORY_FILE: u32 = 0x0040;
    const FILE_READ_ATTRIBUTES: u32 = 0x0080;
    const DIRECTORY_ACCESS: u32 = FILE_READ_ATTRIBUTES | 0x0020 | 0x0001;
    const OBJ_CASE_INSENSITIVE: u32 = 0x0040;

    pub(crate) fn open_root(path: &Path) -> io::Result<File> {
        #[cfg(feature = "bench-counters")]
        crate::bench_counters::record(|c| &mut c.root_opens);
        OpenOptions::new()
            .access_mode(DIRECTORY_ACCESS)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
    }

    fn directory_options() -> AtOptions {
        let mut options = AtOptions::default();
        options
            .desired_access(DIRECTORY_ACCESS)
            .create_options(FILE_OPEN_REPARSE_POINT | FILE_DIRECTORY_FILE)
            .object_attributes(OBJ_CASE_INSENSITIVE);
        options
    }

    pub(crate) fn open_dir(parent: &File, name: &OsStr) -> io::Result<File> {
        #[cfg(feature = "bench-counters")]
        crate::bench_counters::record(|c| &mut c.dir_opens);
        let directory = directory_options().open_at(parent, name)?;
        directory_identity(&directory)?;
        Ok(directory)
    }

    pub(crate) fn create_dir(parent: &File, name: &OsStr) -> io::Result<()> {
        directory_options().create_new(true).open_at(parent, name)?;
        Ok(())
    }

    pub(crate) fn remove_dir(parent: &File, name: &OsStr) -> io::Result<()> {
        AtOptions::default()
            .object_attributes(OBJ_CASE_INSENSITIVE)
            .rmdir_at(parent, name)
    }

    pub(crate) fn remove_file(parent: &File, name: &OsStr) -> io::Result<()> {
        AtOptions::default()
            .object_attributes(OBJ_CASE_INSENSITIVE)
            .unlink_at(parent, name)
    }

    pub(crate) fn open_link_entry(parent: &File, name: &OsStr) -> io::Result<File> {
        AtOptions::default()
            .desired_access(FILE_READ_ATTRIBUTES)
            .object_attributes(OBJ_CASE_INSENSITIVE)
            .open_path_at(parent, name)
    }

    pub(crate) fn entry_identity(entry: &File) -> io::Result<FileIdentity> {
        file::information(HandleRef::from_file(entry)).map(|info| identity(&info))
    }

    pub(crate) fn open_file(parent: &File, name: &OsStr, access: Access) -> io::Result<File> {
        #[cfg(feature = "bench-counters")]
        crate::bench_counters::record(|c| &mut c.file_opens);
        let mut options = AtOptions::default();
        options
            .create_options(FILE_OPEN_REPARSE_POINT | FILE_NON_DIRECTORY_FILE)
            .object_attributes(OBJ_CASE_INSENSITIVE);
        match access {
            Access::Inspect => options
                .desired_access(FILE_READ_ATTRIBUTES)
                .open_at(parent, name),
            Access::Read => options.read(true).open_at(parent, name),
            Access::Write | Access::Create => options
                .create_new(access == Access::Create)
                .read(true)
                .write(OpenOptionsWriteMode::Write)
                .open_at(parent, name),
        }
    }

    fn information(file: &File) -> io::Result<file::Information> {
        #[cfg(feature = "bench-counters")]
        crate::bench_counters::record(|c| &mut c.metadata);
        let info = file::information(HandleRef::from_file(file))?;
        if info.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "reparse point in output path",
            ));
        }
        Ok(info)
    }

    /// NTFS, ReFS and FAT file indexes are stable while the volume is mounted.
    pub(crate) fn stable_file_index(_file: &File) -> bool {
        true
    }

    /// Look up the save directory's volume once at open time. Probe failures mean yes.
    pub(crate) fn sparse_files_supported(path: &Path) -> bool {
        let Ok(path) = path.canonicalize() else {
            return true;
        };
        // Enumerate mount points and filesystem names without refreshing disk usage or capacity.
        let Ok(disks) = Disks::new_with_refreshed_list_specifics(DiskRefreshKind::nothing()) else {
            return true;
        };
        disks
            .iter()
            .filter_map(|disk| Some((mount_depth(&path, disk.mount_point())?, disk)))
            .max_by_key(|&(depth, _)| depth)
            .and_then(|(_, disk)| disk.file_system().to_str())
            .is_none_or(super::sparse_by_windows_name)
    }

    /// Count the matching mount components so a mounted folder wins over its drive root.
    fn mount_depth(path: &Path, mount: &Path) -> Option<usize> {
        if !mount.is_absolute() {
            return None;
        }
        let mut path = path.components();
        let mut depth = 0;
        for mount_component in mount.components() {
            let matches = match (path.next()?, mount_component) {
                (Component::Prefix(path), Component::Prefix(mount)) => {
                    match (path.kind(), mount.kind()) {
                        (
                            Prefix::Disk(a) | Prefix::VerbatimDisk(a),
                            Prefix::Disk(b) | Prefix::VerbatimDisk(b),
                        ) => a.eq_ignore_ascii_case(&b),
                        (
                            Prefix::UNC(a, b) | Prefix::VerbatimUNC(a, b),
                            Prefix::UNC(c, d) | Prefix::VerbatimUNC(c, d),
                        ) => a.eq_ignore_ascii_case(c) && b.eq_ignore_ascii_case(d),
                        _ => path == mount,
                    }
                }
                (path, mount) => path == mount,
            };
            if !matches {
                return None;
            }
            depth += 1;
        }
        Some(depth)
    }

    fn identity(info: &file::Information) -> FileIdentity {
        FileIdentity {
            volume: info.volume_serial_number(),
            index: info.file_index(),
        }
    }

    pub(crate) fn directory_identity(file: &File) -> io::Result<FileIdentity> {
        let info = information(file)?;
        if info.file_attributes() & FILE_ATTRIBUTE_DIRECTORY == 0 {
            return Err(io::ErrorKind::NotADirectory.into());
        }
        Ok(identity(&info))
    }

    fn filetime(ticks: u64) -> Option<SystemTime> {
        // Windows FILETIME counts 100 ns intervals since 1601-01-01 UTC.
        const TICKS_PER_SECOND: u64 = 10_000_000;
        const EPOCH_OFFSET: Duration = Duration::from_secs(11_644_473_600);
        let elapsed = Duration::new(
            ticks / TICKS_PER_SECOND,
            (ticks % TICKS_PER_SECOND) as u32 * 100,
        );
        UNIX_EPOCH.checked_sub(EPOCH_OFFSET)?.checked_add(elapsed)
    }

    pub(crate) fn file_info(file: &File) -> io::Result<FileInfo> {
        let info = information(file)?;
        if info.file_attributes() & FILE_ATTRIBUTE_DIRECTORY != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "output is not a regular file",
            ));
        }
        Ok(FileInfo {
            identity: identity(&info),
            links: info.number_of_links(),
            len: info.file_size(),
            modified: info.last_write_time().and_then(filetime),
        })
    }

    #[cfg(test)]
    mod tests {
        use super::{Path, mount_depth};

        #[test]
        fn mounted_folder_is_a_more_specific_prefix_than_the_drive() {
            let save = Path::new(r"\\?\c:\volumes\fat\downloads");
            assert_eq!(mount_depth(save, Path::new(r"C:\")), Some(2));
            assert_eq!(mount_depth(save, Path::new(r"C:\volumes\fat\")), Some(4));
            assert_eq!(mount_depth(save, Path::new(r"C:\volumes\fa\")), None);
            assert_eq!(mount_depth(save, Path::new(r"D:\volumes\fat\")), None);
            assert_eq!(mount_depth(save, Path::new(r"C:volumes\fat")), None);
        }

        #[test]
        fn verbatim_unc_paths_match_the_same_server_and_share() {
            let save = Path::new(r"\\?\UNC\Server\Share\downloads");
            assert_eq!(mount_depth(save, Path::new(r"\\server\share\")), Some(2));
            assert_eq!(mount_depth(save, Path::new(r"\\server\other\")), None);
        }
    }
}
