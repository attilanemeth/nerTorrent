use super::claim::EntryIdentity;
use super::{
    Access, FileIdentity, FileInfo, OutputMutationOutcome, RemovalAttempt, RemovalEvidence,
    RemovalKind, reservation_changed,
};

#[cfg(unix)]
pub(super) use unix::{
    claim_entry_identity, create_dir, directory_identity, entry_evidence, file_info,
    open_claim_dir, open_claim_root, open_dir, open_file, open_root, remove_dir, remove_file,
    sparse_files_supported, stable_file_index,
};
#[cfg(windows)]
pub(super) use windows::{
    claim_entry_identity, create_dir, directory_identity, entry_evidence, entry_identity,
    file_info, filesystem_name, open_claim_root, open_dir, open_dir as open_claim_dir, open_file,
    open_link_entry, open_root, remove_dir, remove_file, stable_file_index,
};

#[derive(Debug)]
pub(super) struct RemovalError {
    pub(super) error: std::io::Error,
    pub(super) outcome: OutputMutationOutcome,
}

impl RemovalError {
    /// Evidence could not be read, so the resulting namespace is unknown.
    fn inspection(error: std::io::Error) -> Self {
        Self {
            error,
            outcome: OutputMutationOutcome::Uncertain,
        }
    }

    /// Current evidence was read and validation refused the unlink before any
    /// mutation. The resulting namespace is known and remains unchanged.
    fn refused(error: std::io::Error) -> Self {
        Self {
            error,
            outcome: OutputMutationOutcome::Applied,
        }
    }

    /// The atomic remove syscall itself failed. Only its documented no-change
    /// errors are Applied; everything else remains uncertain.
    fn mutation(error: std::io::Error) -> Self {
        let outcome = super::mutation::outcome_for_error(
            &error,
            &[
                std::io::ErrorKind::NotFound,
                std::io::ErrorKind::DirectoryNotEmpty,
            ],
        );
        Self { error, outcome }
    }
}

pub(super) fn remove_payload(
    parent: &std::fs::File,
    name: &std::ffi::OsStr,
    expected: Option<RemovalEvidence>,
    attempt: RemovalAttempt,
) -> Result<bool, RemovalError> {
    #[cfg(test)]
    super::mutation::remove_payload_hook().map_err(RemovalError::inspection)?;
    let Some(current) = entry_evidence(parent, name).map_err(RemovalError::inspection)? else {
        return Ok(false);
    };
    let Some(expected) = expected else {
        return Err(RemovalError::refused(reservation_changed()));
    };
    if let Err(error) = expected.verify(current, attempt) {
        return Err(RemovalError::refused(error));
    }
    let result = if current.kind == RemovalKind::DirectorySymlink {
        remove_dir(parent, name)
    } else {
        remove_file(parent, name)
    };
    match result {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(RemovalError::mutation(error)),
    }
}

/// Whether a claim parent directory is on a FAT-family filesystem.
///
/// Claim probes cache a successful answer on the exact bound directory handle.
/// Errors are returned instead of being frozen as false, so the caller can
/// retain the historical retry-on-next-leaf behavior.
#[cfg(target_os = "linux")]
#[allow(clippy::unnecessary_fallible_conversions)]
pub(crate) fn claim_parent_is_fat(parent: &std::fs::File) -> std::io::Result<bool> {
    let fs = rustix::fs::fstatfs(parent)?;
    Ok(fat_by_magic(u64::try_from(fs.f_type).unwrap_or_default()))
}

#[cfg(target_vendor = "apple")]
pub(crate) fn claim_parent_is_fat(parent: &std::fs::File) -> std::io::Result<bool> {
    let fs = rustix::fs::fstatfs(parent)?;
    let name: Vec<u8> = fs
        .f_fstypename
        .iter()
        .take_while(|&&c| c != 0)
        .map(|&c| c as u8)
        .collect();
    Ok(fat_family(&name))
}

#[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
pub(crate) fn claim_parent_is_fat(_parent: &std::fs::File) -> std::io::Result<bool> {
    Ok(false)
}

// These stat layouts expose a filesystem generation. Zero supplies no evidence.
#[cfg(any(target_vendor = "apple", target_os = "freebsd", target_os = "netbsd"))]
#[allow(
    clippy::useless_conversion,
    reason = "stat field types vary by Unix target"
)]
pub(super) fn directory_generation(file: &std::fs::File) -> Option<u64> {
    rustix::fs::fstat(file)
        .ok()
        .map(|stat| u64::from(stat.st_gen))
}

#[cfg(not(any(target_vendor = "apple", target_os = "freebsd", target_os = "netbsd")))]
pub(super) fn directory_generation(_file: &std::fs::File) -> Option<u64> {
    None
}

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
    const HFS_SUPER_MAGIC: u64 = 0x4244;
    const HFSPLUS_SUPER_MAGIC: u64 = 0x482b;
    !fat_by_magic(f_type) && !matches!(f_type, HFS_SUPER_MAGIC | HFSPLUS_SUPER_MAGIC)
}

fn fat_by_magic(f_type: u64) -> bool {
    const MSDOS_SUPER_MAGIC: u64 = 0x4d44;
    const EXFAT_SUPER_MAGIC: u64 = 0x2011_BAB0;
    matches!(f_type, MSDOS_SUPER_MAGIC | EXFAT_SUPER_MAGIC)
}

/// Whether a Windows volume filesystem name has sparse files. Unknown names default to yes.
#[cfg(any(windows, test))]
pub(super) fn sparse_by_windows_name(name: &str) -> bool {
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

    use super::{Access, EntryIdentity, FileIdentity, FileInfo, RemovalEvidence, RemovalKind};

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

    #[cfg(target_os = "linux")]
    const CLAIM_DIRECTORY: OFlags = DIRECTORY.union(OFlags::PATH);
    #[cfg(target_vendor = "apple")]
    const CLAIM_DIRECTORY: OFlags = DIRECTORY.union(OFlags::from_bits_retain(libc::O_SEARCH as _));
    #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
    const CLAIM_DIRECTORY: OFlags = DIRECTORY;

    fn open_for_claim(
        open: impl Fn(OFlags) -> rustix::io::Result<std::os::fd::OwnedFd>,
    ) -> io::Result<File> {
        let result = open(CLAIM_DIRECTORY);
        #[cfg(target_vendor = "apple")]
        let result = match result {
            Err(rustix::io::Errno::INVAL | rustix::io::Errno::OPNOTSUPP) => open(DIRECTORY),
            result => result,
        };
        Ok(result?.into())
    }

    pub(crate) fn open_claim_root(path: &Path) -> io::Result<File> {
        #[cfg(feature = "bench-counters")]
        crate::bench_counters::record(|c| &mut c.root_opens);
        open_for_claim(|flags| open(path, flags, Mode::empty()))
    }

    pub(crate) fn open_claim_dir(parent: &File, name: &OsStr) -> io::Result<File> {
        #[cfg(feature = "bench-counters")]
        crate::bench_counters::record(|c| &mut c.dir_opens);
        open_for_claim(|flags| openat(parent, name, flags, Mode::empty()))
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

    pub(crate) fn entry_evidence(
        parent: &File,
        name: &OsStr,
    ) -> io::Result<Option<RemovalEvidence>> {
        use rustix::fs::statat;

        #[cfg(target_os = "linux")]
        {
            use rustix::fs::{StatxFlags, makedev, statx};
            use std::time::{Duration, UNIX_EPOCH};

            let required = StatxFlags::TYPE | StatxFlags::INO | StatxFlags::SIZE;
            match statx(
                parent,
                name,
                AtFlags::SYMLINK_NOFOLLOW,
                required | StatxFlags::BTIME,
            ) {
                Ok(stat) if StatxFlags::from_bits_retain(stat.stx_mask).contains(required) => {
                    let created = StatxFlags::from_bits_retain(stat.stx_mask)
                        .contains(StatxFlags::BTIME)
                        .then(|| {
                            UNIX_EPOCH.checked_add(Duration::new(
                                u64::try_from(stat.stx_btime.tv_sec).ok()?,
                                stat.stx_btime.tv_nsec,
                            ))
                        })
                        .flatten();
                    let identity = FileIdentity {
                        volume: makedev(stat.stx_dev_major, stat.stx_dev_minor),
                        index: stat.stx_ino,
                    };
                    return leaf_evidence(
                        parent,
                        stat.stx_mode.into(),
                        identity,
                        stat.stx_size,
                        created,
                        None,
                    )
                    .map(Some);
                }
                Ok(_) | Err(rustix::io::Errno::NOSYS) => {}
                Err(rustix::io::Errno::NOENT) => return Ok(None),
                Err(error) => return Err(error.into()),
            }
        }

        let stat = match statat(parent, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => stat,
            Err(rustix::io::Errno::NOENT) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        #[allow(
            clippy::unnecessary_cast,
            reason = "stat field types vary by Unix target"
        )]
        let identity = FileIdentity {
            volume: stat.st_dev as u64,
            index: stat.st_ino as u64,
        };
        #[cfg(any(target_vendor = "apple", target_os = "freebsd", target_os = "netbsd"))]
        let created = u64::try_from(stat.st_birthtime).ok().and_then(|seconds| {
            let nanos = u32::try_from(stat.st_birthtime_nsec).ok()?;
            std::time::UNIX_EPOCH.checked_add(std::time::Duration::new(seconds, nanos))
        });
        #[cfg(not(any(target_vendor = "apple", target_os = "freebsd", target_os = "netbsd")))]
        let created = None;
        #[cfg(any(target_vendor = "apple", target_os = "freebsd", target_os = "netbsd"))]
        #[allow(
            clippy::useless_conversion,
            reason = "stat field types vary by Unix target"
        )]
        let generation = Some(u64::from(stat.st_gen));
        #[cfg(not(any(target_vendor = "apple", target_os = "freebsd", target_os = "netbsd")))]
        let generation = None;
        #[allow(
            clippy::useless_conversion,
            reason = "stat field types vary by Unix target"
        )]
        leaf_evidence(
            parent,
            stat.st_mode.into(),
            identity,
            stat.st_size.try_into().map_err(io::Error::other)?,
            created,
            generation,
        )
        .map(Some)
    }

    fn leaf_evidence(
        parent: &File,
        mode: rustix::fs::RawMode,
        identity: FileIdentity,
        len: u64,
        created: Option<std::time::SystemTime>,
        generation: Option<u64>,
    ) -> io::Result<RemovalEvidence> {
        use rustix::fs::FileType;

        let kind = match FileType::from_raw_mode(mode) {
            FileType::RegularFile if len != 0 || stable_file_index(parent) => RemovalKind::File,
            FileType::RegularFile => {
                return Err(io::Error::other(
                    "empty payload has no stable filesystem identity",
                ));
            }
            FileType::Symlink => RemovalKind::Symlink,
            FileType::Directory => return Err(io::ErrorKind::IsADirectory.into()),
            _ => return Err(io::ErrorKind::InvalidData.into()),
        };
        RemovalEvidence::new(identity, kind, len, created, generation)
    }

    pub(crate) fn claim_entry_identity(
        parent: &File,
        parent_id: FileIdentity,
        name: &OsStr,
        is_fat: impl FnOnce(&File) -> bool,
    ) -> io::Result<EntryIdentity> {
        let stat = rustix::fs::statat(parent, name, AtFlags::SYMLINK_NOFOLLOW)?;
        Ok(claim_entry_from_stat(
            parent, parent_id, name, &stat, is_fat,
        ))
    }

    #[allow(clippy::unnecessary_cast)] // stat fields differ across Unix platforms
    fn claim_entry_from_stat(
        parent: &File,
        parent_id: FileIdentity,
        name: &OsStr,
        stat: &rustix::fs::Stat,
        is_fat: impl FnOnce(&File) -> bool,
    ) -> EntryIdentity {
        use rustix::fs::FileType;
        let regular = FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile;
        let id = FileIdentity {
            volume: stat.st_dev as u64,
            index: stat.st_ino as u64,
        };
        #[cfg(any(target_vendor = "apple", target_os = "linux"))]
        if regular
            && (cfg!(target_os = "linux") || stat.st_size == 0 || id.index == 0)
            && id.volume == parent_id.volume
            && is_fat(parent)
        {
            // Linux can reassign an evicted FAT inode even for non-empty files.
            // FAT has no hard links, so the verified parent's entry name suffices.
            return EntryIdentity::FatFile(fat_entry_name(parent, name, id.volume).ok().flatten());
        }
        #[cfg(not(any(target_vendor = "apple", target_os = "linux")))]
        let _ = (parent, parent_id, name, is_fat);
        EntryIdentity::Stable { id, regular }
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux"))]
    fn fat_entry_name(
        parent: &File,
        name: &OsStr,
        volume: u64,
    ) -> io::Result<Option<std::ffi::OsString>> {
        use std::os::unix::ffi::OsStrExt as _;

        #[cfg(target_vendor = "apple")]
        let file = open_file(parent, name, Access::Inspect);
        #[cfg(target_os = "linux")]
        let file = openat(
            parent,
            name,
            OFlags::PATH | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map(File::from);
        let file = file.ok();
        let metadata = file.as_ref().map(File::metadata).transpose()?;
        if metadata
            .as_ref()
            .is_some_and(|metadata| !metadata.is_file() || metadata.dev() != volume)
        {
            return Ok(None);
        }

        #[cfg(target_vendor = "apple")]
        let matches = {
            use rustix::fs::getpath;

            // Confirm the returned spelling in the bound directory. A path
            // the kernel reports with an alias is insufficient by itself.
            let file_name = file.as_ref().and_then(|file| {
                let path = getpath(file).ok()?;
                let path = Path::new(OsStr::from_bytes(path.to_bytes()));
                let directory = getpath(parent).ok()?;
                if path.parent() != Some(Path::new(OsStr::from_bytes(directory.to_bytes()))) {
                    return None;
                }
                path.file_name().map(OsStr::to_owned)
            });
            move |entry: &rustix::fs::DirEntry| {
                file_name.as_deref() == Some(OsStr::from_bytes(entry.file_name().to_bytes()))
            }
        };
        #[cfg(target_os = "linux")]
        let matches = |entry: &rustix::fs::DirEntry| {
            // The open handle pins the in-memory inode during enumeration.
            metadata
                .as_ref()
                .is_some_and(|metadata| metadata.ino() != 0 && entry.ino() == metadata.ino())
        };
        // The probe's parent may only be open for traversal. Enumeration is
        // needed here for FAT names, so request listing access on that handle.
        let listing = openat(parent, ".", DIRECTORY, Mode::empty())?;
        for entry in rustix::fs::Dir::new(listing)? {
            let entry = entry?;
            let spelling = entry.file_name().to_bytes();
            if matches!(spelling, b"." | b"..") {
                continue;
            }
            let spelling = OsStr::from_bytes(spelling);
            // An exact directory entry also verifies the name when the file
            // cannot be opened, for example if it is unreadable.
            if spelling == name || matches(&entry) {
                return Ok(Some(spelling.to_owned()));
            }
        }
        Ok(None)
    }

    #[cfg(all(test, any(target_vendor = "apple", target_os = "linux")))]
    #[test]
    fn fat_entry_name_reads_the_spelling_in_the_bound_parent() {
        use std::os::unix::fs::PermissionsExt as _;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let parent = open_claim_root(&root).unwrap();
        let volume = directory_identity(&parent).unwrap().volume;
        let name = OsStr::new("On-Disk Name");
        File::create(root.join(name)).unwrap();
        assert_eq!(
            fat_entry_name(&parent, name, volume).unwrap().as_deref(),
            Some(name)
        );
        assert_eq!(fat_entry_name(&parent, name, volume ^ 1).unwrap(), None);
        std::fs::set_permissions(root.join(name), std::fs::Permissions::from_mode(0o000)).unwrap();
        assert_eq!(
            fat_entry_name(&parent, name, volume).unwrap().as_deref(),
            Some(name)
        );
    }

    #[cfg(all(test, target_os = "linux"))]
    #[test]
    fn nonempty_fat_file_uses_its_name_across_inode_changes() {
        let temp = tempfile::tempdir().unwrap();
        let parent = open_claim_root(temp.path()).unwrap();
        let parent_id = directory_identity(&parent).unwrap();
        let name = OsStr::new("Actual Name.bin");
        std::fs::write(temp.path().join(name), b"payload").unwrap();
        let mut stat = rustix::fs::statat(&parent, name, AtFlags::SYMLINK_NOFOLLOW).unwrap();
        assert!(stat.st_size > 0);
        for magic in [0x4d44, 0x2011_BAB0] {
            for inode in [41, 96] {
                stat.st_ino = inode;
                let observed = claim_entry_from_stat(&parent, parent_id, name, &stat, |_| {
                    super::fat_by_magic(magic)
                });
                assert!(matches!(observed, EntryIdentity::FatFile(Some(actual)) if actual == name));
            }
        }
    }

    pub(crate) fn open_file(parent: &File, name: &OsStr, access: Access) -> io::Result<File> {
        #[cfg(feature = "bench-counters")]
        crate::bench_counters::record(|c| &mut c.file_opens);
        // NONBLOCK allows fstat to reject a FIFO without blocking a disk worker.
        let flags = match access {
            // Metadata inspection needs a pinned entry, not a payload read handle.
            // On CIFS a read open can require a slow server-side open/close even
            // when the caller only needs fstat. file_info still rejects non-files.
            #[cfg(target_os = "linux")]
            Access::Inspect => OFlags::PATH,
            #[cfg(not(target_os = "linux"))]
            Access::Inspect => OFlags::RDONLY,
            Access::Read => OFlags::RDONLY,
            Access::Write => OFlags::RDWR,
            Access::Create => OFlags::RDWR | OFlags::CREATE | OFlags::EXCL,
        } | OFlags::NOFOLLOW
            | OFlags::CLOEXEC
            | OFlags::NONBLOCK;
        Ok(openat(parent, name, flags, Mode::from_bits_truncate(0o666))?.into())
    }

    #[cfg(all(test, target_os = "linux"))]
    #[test]
    fn inspection_pins_metadata_without_opening_payload_for_reads() {
        use std::os::unix::fs::FileExt;

        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("payload");
        std::fs::write(&path, b"data").unwrap();
        std::fs::hard_link(&path, temp.path().join("alias")).unwrap();
        let parent = open_claim_root(temp.path()).unwrap();
        let file = open_file(&parent, OsStr::new("payload"), Access::Inspect).unwrap();
        let info = file_info(&file).unwrap();
        assert_eq!(info.len, 4);
        assert_eq!(info.links, 2);
        let mut bytes = [0; 4];
        assert_eq!(
            file.read_at(&mut bytes, 0).unwrap_err().raw_os_error(),
            Some(rustix::io::Errno::BADF.raw_os_error())
        );
        let readable = open_file(&parent, OsStr::new("payload"), Access::Read).unwrap();
        assert_eq!(readable.read_at(&mut bytes, 0).unwrap(), 4);
        assert_eq!(&bytes, b"data");
        assert_eq!(file_info(&readable).unwrap().identity, info.identity);

        // The metadata-only handle remains bound to its original inode.
        std::fs::rename(&path, temp.path().join("old")).unwrap();
        std::fs::write(&path, b"replacement").unwrap();
        assert_eq!(file_info(&file).unwrap().identity, info.identity);
        assert_eq!(file_info(&file).unwrap().len, 4);

        std::os::unix::fs::symlink("old", temp.path().join("symlink")).unwrap();
        let link = open_file(&parent, OsStr::new("symlink"), Access::Inspect).unwrap();
        assert_eq!(
            file_info(&link).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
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

    /// Keep inode checks for bound payload I/O. Claim probes compare FAT entry
    /// names separately on Linux, where inode eviction can change file numbers.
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

    use super::{Access, EntryIdentity, FileIdentity, FileInfo, RemovalEvidence, RemovalKind};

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

    pub(crate) fn open_claim_root(path: &Path) -> io::Result<File> {
        const ERROR_INVALID_DRIVE: i32 = 15;
        const ERROR_NOT_READY: i32 = 21;
        open_root(path).map_err(|error| {
            if matches!(
                error.raw_os_error(),
                Some(ERROR_INVALID_DRIVE | ERROR_NOT_READY)
            ) {
                io::ErrorKind::NotFound.into()
            } else {
                error
            }
        })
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
        let directory = directory_options()
            .open_at(parent, name)
            .map_err(crate::save_directory::fs_at_not_a_directory)?;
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

    pub(crate) fn entry_evidence(
        parent: &File,
        name: &OsStr,
    ) -> io::Result<Option<RemovalEvidence>> {
        use std::os::windows::fs::{FileTypeExt as _, MetadataExt as _};

        let entry = match open_link_entry(parent, name) {
            Ok(entry) => entry,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let metadata = entry.metadata()?;
        let kind = metadata.file_type();
        let kind = if kind.is_symlink_dir() {
            RemovalKind::DirectorySymlink
        } else if kind.is_symlink_file() {
            RemovalKind::Symlink
        } else if kind.is_file()
            && u64::from(metadata.file_attributes()) & FILE_ATTRIBUTE_REPARSE_POINT == 0
        {
            RemovalKind::File
        } else {
            return Err(if kind.is_dir() {
                io::ErrorKind::IsADirectory
            } else {
                io::ErrorKind::InvalidData
            }
            .into());
        };

        RemovalEvidence::new(
            entry_identity(&entry)?,
            kind,
            metadata.len(),
            metadata.created().ok(),
            None,
        )
        .map(Some)
    }

    pub(crate) fn open_link_entry(parent: &File, name: &OsStr) -> io::Result<File> {
        AtOptions::default()
            .desired_access(FILE_READ_ATTRIBUTES)
            .object_attributes(OBJ_CASE_INSENSITIVE)
            .open_path_at(parent, name)
    }

    pub(crate) fn claim_entry_identity(
        parent: &File,
        _: FileIdentity,
        name: &OsStr,
        _is_fat: impl FnOnce(&File) -> bool,
    ) -> io::Result<EntryIdentity> {
        let entry = open_link_entry(parent, name)?;
        let info = file::information(HandleRef::from_file(&entry))?;
        Ok(EntryIdentity::Stable {
            id: identity(&info),
            regular: info.file_attributes()
                & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT)
                == 0,
        })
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

    /// Keep the file index for live bound I/O. Persistent copy evidence also
    /// checks the filesystem because ReFS needs the 128-bit file ID.
    pub(crate) fn stable_file_index(_file: &File) -> bool {
        true
    }

    /// Look up the save directory's volume once at open time.
    pub(crate) fn filesystem_name(path: &Path) -> Option<String> {
        let path = path.canonicalize().ok()?;
        // Enumerate mount points and filesystem names without refreshing disk usage or capacity.
        let disks = Disks::new_with_refreshed_list_specifics(DiskRefreshKind::nothing()).ok()?;
        disks
            .iter()
            .filter_map(|disk| Some((mount_depth(&path, disk.mount_point())?, disk)))
            .max_by_key(|&(depth, _)| depth)
            .and_then(|(_, disk)| disk.file_system().to_str())
            .map(str::to_owned)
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
