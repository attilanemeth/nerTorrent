//! Handle-bound filesystem storage for session-level output reservations.
//!
//! On a disk worker, open a [`SaveDirectory`] and prepare a validated layout with
//! [`StorageLayout::output_path_keys_in`]. The session should compare and reserve all
//! [`PreparedLayout::keys`] atomically before constructing [`BoundFileStorage`],
//! for both added torrents and resolved magnets. A reservation must outlive every
//! queued or running storage job. Use [`OutputPathKey::conflicts_with`] for pairwise
//! comparisons or [`OutputPathKey::ordered`] for indexed lookups.
//! Reservation only inspects existing entries. A missing payload is created
//! exclusively on its first write, so a newly assigned alias cannot be adopted.
//!
//! A local actor with write access to the save directory is outside the threat
//! model. In particular, moving an open payload elsewhere on the same filesystem
//! leaves its descriptor writable. Flush checks that changed files still resolve
//! to their reserved identities, but cannot undo writes made before that check.
//! Use this API for every filesystem-backed torrent sharing the reservation table,
//! and flush on a disk worker before releasing the reservation.

mod claim;
mod create;
mod directory;
mod link;
mod mutation;
mod ordered;
mod owned_links;
mod partial;
mod platform;
mod pool;
mod preallocation;
mod relocate;
mod removal;
pub(crate) mod root;
#[cfg(unix)]
mod shared;
mod storage;
mod symlinks;

use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::hash::{Hash, Hasher};
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::SystemTime;

use nt_metainfo::path::component_key;

use crate::StorageLayout;

pub use crate::layout::SymlinkPolicy;
pub use claim::{ClaimPath, ClaimProbe};
pub use mutation::{
    ObservedMutationScope, OutputMutationEvent, OutputMutationGuard, OutputMutationOutcome,
    OutputMutationPhase, OutputMutationRoot, OutputMutationScope, OutputMutationTracker,
    OutputRecoveryToken,
};
pub use ordered::OrderedPathKey;
pub use owned_links::{OwnedLinks, OwnedLinksError};
pub use partial::partial_file_path;
pub use pool::BoundFilePool;
pub use preallocation::Preallocation;
pub use relocate::{
    OffLengthCopies, RelocateError, RelocateJournal, RelocateRecovery, RelocateVerification,
};
#[cfg(feature = "test-relocate")]
#[doc(hidden)]
pub use relocate::{Step as RelocateStep, with_relocate_hook};
pub use removal::{OwnedDirectory, PayloadRemoval, RemovalAttempt, RemovalEvidence, RemovalKind};
pub use storage::{BoundFileStorage, PrepareFileError};
pub use symlinks::{SymlinkCreation, SymlinkRemoval};

/// A filesystem object identifier from a bound lookup or an open handle.
///
/// On Unix this is the device and inode. On Windows it is the volume serial and
/// file index. These IDs survive a process restart on filesystems with stable
/// file indices on the same mounted volume. Filesystems can recycle IDs after
/// deletion, and some (such as FAT) can change them across lookups or remounts.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct FileIdentity {
    volume: u64,
    index: u64,
}

impl FileIdentity {
    fn for_claim(self) -> io::Result<Self> {
        if self.index == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "filesystem returned no usable entry identity",
            ));
        }
        Ok(self)
    }
}

/// Metadata from a payload file opened relative to the bound save directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileStat {
    /// File length in bytes.
    pub len: u64,
    /// Last modification time, if available.
    pub modified: Option<SystemTime>,
}

#[derive(Debug)]
struct FileInfo {
    identity: FileIdentity,
    links: u64,
    len: u64,
    modified: Option<SystemTime>,
}

/// An open save root. Cloning keeps the same directory bound even if its pathname
/// or a parent pathname is subsequently renamed.
#[derive(Debug, Clone)]
pub struct SaveDirectory {
    handle: Arc<File>,
    identity: FileIdentity,
    confined_path: Option<PathBuf>,
    path: PathBuf,
    allowed_root: Option<PathBuf>,
    output_mutations: Option<OutputMutationTracker>,
    #[cfg(windows)]
    sparse_fs: bool,
    #[cfg(windows)]
    refs: bool,
    // Number of ancestor entries to sync if binding created the root.
    new_root_depth: usize,
}

type ParentCheck<'a> = dyn Fn(&SaveDirectory, &Path) -> io::Result<()> + 'a;

fn absolute_root_path(path: &Path) -> io::Result<PathBuf> {
    let path = if path.as_os_str().is_empty() {
        Path::new(".")
    } else {
        path
    };
    std::path::absolute(path.components().collect::<PathBuf>())
}

impl SaveDirectory {
    /// Verifies that the live handle and a fresh, non-creating open of the
    /// configured path still identify the directory originally bound.
    /// Call on a blocking worker, with the original confinement.
    ///
    /// # Errors
    /// Returns an open or inspection error, or an error if the directories or mounts differ.
    pub fn verify_root(&self, path: &Path, allowed_root: Option<&Path>) -> io::Result<()> {
        let live = platform::directory_identity(&self.handle)?;
        let path = absolute_root_path(path)?;
        let (fresh, _) = match allowed_root {
            Some(allowed) => root::open_confined(&path, allowed, false, &|_, _| Ok(()))?,
            None => root::open_local(&path, false)?,
        };
        // Inspect before the Unix handle pool can substitute an older handle
        // or a Windows bind can enumerate disks.
        if live != self.identity || platform::directory_identity(&fresh)? != live {
            return Err(io::Error::other("save directory identity changed"));
        }
        #[cfg(unix)]
        if shared::mount_of(&self.handle)? != shared::mount_of(&fresh)? {
            return Err(io::Error::other("save directory mount changed"));
        }
        Ok(())
    }

    /// Explains a generic I/O error of an operation under this directory. A volume that is
    /// force-unmounted or unplugged makes reads of open files fail with a plain `EIO`, which
    /// also means "bad sector". If the bound directory itself can no longer be inspected,
    /// the volume is gone: that error (e.g. `EBADF`, `ENXIO`) is returned instead, so the
    /// caller can tell a lost save location from a damaged file. Other errors are returned
    /// unchanged. Call on a disk worker.
    #[must_use]
    pub fn explain_io_error(&self, error: io::Error) -> io::Error {
        #[cfg(unix)]
        const EIO: i32 = 5;
        #[cfg(not(unix))]
        const EIO: i32 = -1;
        if error.raw_os_error() == Some(EIO)
            && let Err(root) = self.handle.metadata()
        {
            return root;
        }
        error
    }

    /// Volume identity captured from this directory handle at bind time.
    ///
    /// This is the Unix device number or the Windows volume serial.
    #[must_use]
    pub fn volume_id(&self) -> u64 {
        self.identity.volume
    }

    /// Finds the highest ancestor on this open directory's Unix device.
    /// Call on a blocking worker.
    ///
    /// # Errors
    /// Returns an error if the path no longer names this directory or an ancestor cannot be read.
    #[cfg(unix)]
    pub fn mount_root(&self, path: &Path) -> io::Result<PathBuf> {
        use std::os::unix::fs::MetadataExt;

        let resolved = path.canonicalize()?;
        let mount = root::mount_root(&resolved, self.volume_id(), |path| {
            std::fs::metadata(path).map(|metadata| metadata.dev())
        })?;
        root::verify_directory(&resolved, &resolved, &self.handle)?;
        Ok(mount.to_path_buf())
    }

    /// Whether both handles are bound to the same directory (however its path is spelled).
    #[must_use]
    pub fn same_directory(&self, other: &Self) -> bool {
        self.identity == other.identity
    }

    /// Bind a caller-selected directory, creating it if needed. Call on a disk
    /// worker. An empty path selects the current directory.
    ///
    /// # Errors
    /// Returns filesystem errors, including a final component that is a symlink
    /// or Windows reparse point.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_within(path.as_ref(), None, true)
    }

    /// Binds a path for storage use. A recorded allowed root requires both paths
    /// to use their canonical absolute spelling, with a suffix for missing directories.
    /// Set `create` to false for removals, where a missing root must stay missing.
    ///
    /// # Errors
    /// Returns an error for an escaped path, a symlink or reparse point in the
    /// confined chain, or a filesystem failure.
    pub fn open_within(path: &Path, allowed_root: Option<&Path>, create: bool) -> io::Result<Self> {
        Self::open_within_tracked(path, allowed_root, create, None)
    }

    /// Binds a path and optionally reports root creation and subsequent payload
    /// namespace mutations to `output_mutations`. Call on a disk worker.
    ///
    /// # Errors
    /// Returns the same errors as [`Self::open_within`], or an error when the
    /// pre-mutation structure cannot be observed.
    pub fn open_within_tracked(
        path: &Path,
        allowed_root: Option<&Path>,
        create: bool,
        output_mutations: Option<OutputMutationTracker>,
    ) -> io::Result<Self> {
        Self::open_within_inner(path, allowed_root, create, None, output_mutations)
    }

    /// Attaches a mutation tracker to an already bound root, including a
    /// read-only root used for offline removal or link maintenance.
    #[must_use]
    pub fn with_output_mutations(mut self, tracker: OutputMutationTracker) -> Self {
        self.output_mutations = Some(tracker);
        self
    }

    /// The bound root's filesystem identity.
    #[must_use]
    pub fn identity(&self) -> FileIdentity {
        self.identity
    }

    /// The recorded absolute save-root spelling.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The recorded confinement root, if this is a confined binding.
    #[must_use]
    pub fn allowed_root(&self) -> Option<&Path> {
        self.allowed_root.as_deref()
    }

    /// The tracker attached to this root, if any.
    #[must_use]
    pub fn output_mutations(&self) -> Option<&OutputMutationTracker> {
        self.output_mutations.as_ref()
    }

    /// Describes one root-relative path for a mutation notification.
    #[must_use]
    pub fn mutation_scope(&self, relative: Option<&Path>) -> OutputMutationScope {
        OutputMutationScope::new(
            OutputMutationRoot::new(
                Some(self.identity),
                self.path.clone(),
                self.allowed_root
                    .clone()
                    .unwrap_or_else(|| self.path.clone()),
            ),
            relative.map(Path::to_path_buf),
        )
    }

    /// Like [Self::open_within], with a check on the bound parent before mkdir.
    ///
    /// # Errors
    /// Returns any open or validation error.
    pub fn open_within_checking_parent(
        path: &Path,
        allowed_root: Option<&Path>,
        create: bool,
        check_parent: impl Fn(&Self, &Path) -> io::Result<()>,
    ) -> io::Result<Self> {
        Self::open_within_checking_parent_tracked(path, allowed_root, create, check_parent, None)
    }

    /// Like [`Self::open_within_tracked`], with a check on the bound parent
    /// before mkdir.
    ///
    /// # Errors
    /// Returns any open, validation, or mutation-observation error.
    pub fn open_within_checking_parent_tracked(
        path: &Path,
        allowed_root: Option<&Path>,
        create: bool,
        check_parent: impl Fn(&Self, &Path) -> io::Result<()>,
        output_mutations: Option<OutputMutationTracker>,
    ) -> io::Result<Self> {
        Self::open_within_inner(
            path,
            allowed_root,
            create,
            Some(&check_parent),
            output_mutations,
        )
    }

    fn open_within_inner(
        path: &Path,
        allowed_root: Option<&Path>,
        create: bool,
        check_parent: Option<&ParentCheck<'_>>,
        output_mutations: Option<OutputMutationTracker>,
    ) -> io::Result<Self> {
        let path = absolute_root_path(path)?;
        let check = |path: &Path, handle: &File| {
            if let Some(check_parent) = check_parent {
                check_parent(
                    &Self::from_handle(handle.try_clone()?, path, None, 0, None)?,
                    path,
                )?;
            }
            Ok(())
        };
        let mutation = if create {
            output_mutations
                .as_ref()
                .map(|tracker| {
                    tracker.guard(vec![OutputMutationScope::whole_root(
                        &path,
                        allowed_root.unwrap_or(&path),
                    )])
                })
                .transpose()?
        } else {
            None
        };
        let result = match allowed_root {
            Some(allowed) => root::open_confined(&path, allowed, create, &check),
            None => root::open_local_checking_parent(&path, create, &check),
        };
        if let Some(guard) = mutation {
            let outcome = if result.is_ok() {
                OutputMutationOutcome::Applied
            } else {
                OutputMutationOutcome::Uncertain
            };
            if let Err(error) = guard.finish(outcome) {
                tracing::warn!(%error, "could not observe a save-root mutation");
            }
        }
        let (handle, new_root_depth) = result?;
        Self::from_handle(
            handle,
            &path,
            allowed_root,
            new_root_depth,
            output_mutations,
        )
    }

    fn from_handle(
        handle: File,
        path: &Path,
        allowed_root: Option<&Path>,
        new_root_depth: usize,
        output_mutations: Option<OutputMutationTracker>,
    ) -> io::Result<Self> {
        let identity = platform::directory_identity(&handle)?;
        // Windows has no per-process descriptor limit to save, so handles stay per bind.
        #[cfg(unix)]
        let handle = shared::root_handle(handle, identity, path);
        #[cfg(not(unix))]
        let handle = Arc::new(handle);
        #[cfg(windows)]
        let filesystem = platform::filesystem_name(path);
        Ok(Self {
            handle,
            identity,
            confined_path: allowed_root.map(|_| path.to_path_buf()),
            path: path.to_path_buf(),
            allowed_root: allowed_root.map(Path::to_path_buf),
            output_mutations,
            #[cfg(windows)]
            sparse_fs: filesystem
                .as_deref()
                .is_none_or(platform::sparse_by_windows_name),
            #[cfg(windows)]
            refs: filesystem
                .as_deref()
                .is_some_and(|name| name.eq_ignore_ascii_case("ReFS")),
            new_root_depth,
        })
    }

    /// Inspect a relative file through this directory handle without creating
    /// anything. Returns `None` if the file or a parent is missing. Call on a disk
    /// worker.
    ///
    /// # Errors
    /// Returns `InvalidInput` for paths without a file name or with a parent,
    /// root or prefix component. Symlinks and Windows reparse points are refused.
    pub fn stat(&self, rel_path: &Path) -> io::Result<Option<FileStat>> {
        let path = rel_path.strip_prefix(".").unwrap_or(rel_path);
        if path.as_os_str().is_empty()
            || path
                .components()
                .any(|component| !matches!(component, Component::Normal(_)))
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        optional_file_stat(
            self.open_file(path, Access::Inspect)
                .and_then(|file| platform::file_info(&file)),
        )
    }

    fn existing_directory(&self, relative: &Path) -> io::Result<(Option<File>, usize)> {
        let mut directory = None;
        let mut depth = 0;
        for component in relative.components() {
            let parent = directory.as_ref().unwrap_or(self.handle.as_ref());
            match platform::open_dir(parent, component.as_os_str()) {
                Ok(child) => directory = Some(child),
                Err(error) if error.kind() == io::ErrorKind::NotFound => break,
                Err(error) => return Err(error),
            }
            depth += 1;
        }
        Ok((directory, depth))
    }

    fn prepare_entry(&self, path: &Path, payload: bool) -> io::Result<OutputPathKey> {
        let relative = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
        let (parent, depth) = self.existing_directory(relative)?;
        let parent = parent.as_ref().unwrap_or(self.handle.as_ref());
        let components: Vec<_> = path
            .components()
            .map(|part| component_key(&part.as_os_str().to_string_lossy()))
            .collect();
        // Only payloads are accessed through these identity keys. Links reserve
        // their names and keep a separate record of owned link identities.
        let identity = if payload && depth + 1 == components.len() {
            let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
            self.check_payload_parent(path.parent().ok_or(io::ErrorKind::InvalidInput)?, parent)?;
            match platform::open_file(parent, name, Access::Inspect) {
                Ok(file) => Some(platform::file_info(&file)?.identity),
                Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                Err(error) => return Err(error),
            }
        } else {
            None
        };
        Ok(OutputPathKey {
            location: OutputLocation {
                root: self.identity,
                anchor: platform::directory_identity(parent)?,
                depth,
                components,
            },
            identity: Arc::new(IdentityCell::new(identity)),
        })
    }

    fn check_payload_parent(&self, relative: &Path, parent: &File) -> io::Result<()> {
        let Some(root) = &self.confined_path else {
            // Local storage uses the caller's bound directory as its save root.
            return Ok(());
        };
        root::verify_directory(&root.join(relative), root, parent)
    }

    fn open_file(&self, path: &Path, access: Access) -> io::Result<File> {
        let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
        let directory = self.open_parent(path)?;
        platform::open_file(
            directory.as_ref().unwrap_or(self.handle.as_ref()),
            name,
            access,
        )
    }

    fn open_parent(&self, path: &Path) -> io::Result<Option<File>> {
        let parents = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
        let mut directory = None;
        for component in parents.components() {
            let parent = directory.as_ref().unwrap_or(self.handle.as_ref());
            directory = Some(platform::open_dir(parent, component.as_os_str())?);
        }
        let parent = directory.as_ref().unwrap_or(self.handle.as_ref());
        self.check_payload_parent(parents, parent)?;
        Ok(directory)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Access {
    Inspect,
    Read,
    Write,
    Create,
}

/// Reservation key for a payload path, including empty and absent files.
/// Equality, ordering and hashing use the location captured at reservation time.
#[derive(Debug, Clone)]
pub struct OutputPathKey {
    location: OutputLocation,
    identity: Arc<IdentityCell>,
}

/// Identity and durability of a reserved payload. An exclusive create publishes
/// its identity before Finish for admission, but remains non-durable until the
/// file and directory barriers complete. Other opens wait on the creation mutex
/// while it is non-durable, preserving the original creation serialization.
#[derive(Debug, Default)]
struct IdentityState {
    identity: Option<FileIdentity>,
    durable: bool,
}

/// The identity of a reserved payload: unknown until the file exists, then set once, except
/// that [`Self::refresh`] may replace it where the filesystem changes a file's inode number
/// (see `platform::stable_file_index`).
#[derive(Debug, Default)]
pub(crate) struct IdentityCell(Mutex<IdentityState>);

impl IdentityCell {
    pub(crate) fn new(identity: Option<FileIdentity>) -> Self {
        Self(Mutex::new(IdentityState {
            identity,
            durable: identity.is_some(),
        }))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, IdentityState> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn get(&self) -> Option<FileIdentity> {
        self.lock().identity
    }

    /// The identity, set to `init()` first if it is still unknown. Callers use
    /// this for existing or fully published files, not the early create path.
    pub(crate) fn get_or_init(&self, init: impl FnOnce() -> FileIdentity) -> FileIdentity {
        let mut state = self.lock();
        let identity = *state.identity.get_or_insert_with(init);
        state.durable = true;
        identity
    }

    /// Publishes an exclusive-create identity while its durability barriers are
    /// still running. Other opens continue to wait on the creation mutex.
    fn publish_creating(&self, identity: FileIdentity) {
        let mut state = self.lock();
        debug_assert!(state.identity.is_none());
        state.identity = Some(identity);
        state.durable = false;
    }

    fn mark_durable(&self) {
        let mut state = self.lock();
        state.durable = state.identity.is_some();
    }

    fn is_durable(&self) -> bool {
        self.lock().durable
    }

    /// Replaces the identity of a file whose inode number changed under the filesystem.
    fn refresh(&self, identity: FileIdentity) {
        self.lock().identity = Some(identity);
    }

    /// Clears an identity published for a create whose durability subsequently
    /// failed and whose compensating cleanup is about to run.
    fn clear(&self) {
        *self.lock() = IdentityState::default();
    }
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Clone)]
struct OutputLocation {
    root: FileIdentity,
    anchor: FileIdentity,
    depth: usize,
    components: Vec<String>,
}

impl OutputLocation {
    fn tail(&self) -> &[String] {
        &self.components[self.depth..]
    }
}

impl OutputPathKey {
    /// The identity of an existing payload, or of the file created once storage
    /// starts. Clones of a reservation key observe the same identity. For indexed
    /// alias detection, see [`Self::ordered`].
    #[must_use]
    pub fn file_identity(&self) -> Option<FileIdentity> {
        let identity = self.identity.get();
        #[cfg(feature = "bench-counters")]
        if identity.is_none() {
            crate::bench_counters::record(|counts| &mut counts.pending_identity_reads);
        }
        identity
    }

    /// True for an aliased file, the same destination, or overlapping file and
    /// directory paths.
    #[must_use]
    pub fn conflicts_with(&self, other: &Self) -> bool {
        self.file_identity()
            .is_some_and(|identity| Some(identity) == other.file_identity())
            || (self.location.anchor == other.location.anchor
                && paths_overlap(self.location.tail(), other.location.tail()))
            || (self.location.root == other.location.root
                && paths_overlap(&self.location.components, &other.location.components))
    }
}

impl PartialEq for OutputPathKey {
    fn eq(&self, other: &Self) -> bool {
        self.location == other.location
    }
}

impl Eq for OutputPathKey {}

impl PartialOrd for OutputPathKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OutputPathKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.location.cmp(&other.location)
    }
}

impl Hash for OutputPathKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.location.hash(state);
    }
}

fn paths_overlap(a: &[String], b: &[String]) -> bool {
    a.starts_with(b) || b.starts_with(a)
}

/// A layout bound to its root and the reservations for its payloads.
#[derive(Debug)]
pub struct PreparedLayout {
    root: SaveDirectory,
    layout: StorageLayout,
    keys: Vec<Option<OutputPathKey>>,
    partial: Option<partial::PartialPaths>,
    creation: Mutex<CreationState>,
}

type CreatedDirectories = BTreeMap<PathBuf, CreatedDirectory>;

#[derive(Debug, Clone, Copy)]
struct CreatedDirectory {
    identity: FileIdentity,
    created: Option<SystemTime>,
}

impl CreatedDirectory {
    fn of(directory: &File) -> io::Result<Self> {
        Ok(Self {
            identity: platform::directory_identity(directory)?,
            created: directory
                .metadata()
                .ok()
                .and_then(|meta| meta.created().ok()),
        })
    }
}

#[derive(Debug, Default)]
struct CreationState {
    directories: CreatedDirectories,
    symlinks: BTreeMap<usize, FileIdentity>,
    // Normally a retry can use the layout length. Keep the actual identity
    // and length for partial or overlong files copied during this relocation.
    off_length_copies: OffLengthCopies,
}

impl PreparedLayout {
    /// Logical payload and enabled link reservations in layout order, followed
    /// by incomplete-name reservations when partial-file storage is enabled.
    pub fn keys(&self) -> impl Iterator<Item = &OutputPathKey> {
        self.keys.iter().flatten().chain(
            self.partial
                .iter()
                .flat_map(|partial| partial.keys.iter().flatten()),
        )
    }

    fn open_file(&self, index: usize, access: Access) -> io::Result<(File, FileInfo)> {
        let _paths = self
            .partial
            .as_ref()
            .map(|partial| partial.gate.read().unwrap_or_else(PoisonError::into_inner));
        let key = self
            .keys
            .get(index)
            .and_then(Option::as_ref)
            .ok_or(io::ErrorKind::InvalidInput)?;
        self.check_alternate_absent(index)?;
        let path = self.physical_path(index);
        let open = || {
            let file = self.root.open_file(path, access)?;
            let info = platform::file_info(&file)?;
            #[cfg(feature = "bench-counters")]
            crate::bench_counters::record(|c| &mut c.identity_checks);
            if Some(info.identity) != key.file_identity() {
                // On a filesystem whose inode numbers are not stable (macOS exFAT and FAT: an
                // empty file gets a new placeholder number on every look and a real one with
                // its first data) only the volume can be checked. These filesystems have no
                // hard or symbolic links, and the bound directory handles still pin the path.
                let same_volume = key
                    .file_identity()
                    .is_some_and(|id| id.volume == info.identity.volume);
                if !(same_volume && !platform::stable_file_index(&file)) {
                    return Err(reservation_changed());
                }
                key.identity.refresh(info.identity);
            }
            Ok((file, info))
        };
        let result = if key.file_identity().is_some() && key.identity.is_durable() {
            open()
        } else {
            // Publish lazy identities for admission before Finish, but keep other
            // opens behind the creation mutex until the durability barriers finish.
            let mut creation = self.creation.lock().unwrap_or_else(PoisonError::into_inner);
            if key.file_identity().is_none() && access == Access::Write {
                self.root
                    .create_file_with_publication(
                        path,
                        &mut creation.directories,
                        |info| {
                            key.identity.publish_creating(info.identity);
                        },
                        || key.identity.clear(),
                    )
                    .map(|(file, info)| {
                        key.identity.mark_durable();
                        (file, info)
                    })
            } else {
                open()
            }
        };
        result.map_err(|error| output_error(path, error))
    }
}

fn reservation_changed() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "output no longer matches its reservation",
    )
}

fn optional_file_stat(info: io::Result<FileInfo>) -> io::Result<Option<FileStat>> {
    match info {
        Ok(info) => Ok(Some(FileStat {
            len: info.len,
            modified: info.modified,
        })),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

impl FileInfo {
    fn check_write(&self) -> io::Result<()> {
        if self.links != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "payload writes require exactly one hard link",
            ));
        }
        Ok(())
    }
}

impl StorageLayout {
    /// Prepare this layout and obtain its reservations from the same directory
    /// handle that will serve I/O. Call on a disk worker.
    ///
    /// Existing files are checked for aliases. Missing payloads and their parent
    /// directories are created lazily during writes or explicit empty-file creation.
    ///
    /// # Errors
    /// Returns filesystem errors or `InvalidData` if two entries name the same
    /// filesystem object. Only payloads and enabled link paths are reserved.
    pub fn output_path_keys_in(self, root: &SaveDirectory) -> io::Result<PreparedLayout> {
        let is_output = |(index, file): &(usize, &crate::LayoutFile)| {
            !file.pad || self.symlinks.reserves(*index)
        };
        if self
            .files()
            .iter()
            .enumerate()
            .filter(is_output)
            .any(|(_, file)| {
                file.path
                    .components()
                    .any(|part| part.as_os_str().as_encoded_bytes().starts_with(b"."))
            })
            && let Some(home) = std::env::home_dir()
            && let Ok(home) = platform::open_root(&home)
            && platform::directory_identity(&home).is_ok_and(|id| id == root.identity)
        {
            tracing::warn!("Torrent output includes a dot-prefixed path under the home directory");
        }
        let mut keys = Vec::with_capacity(self.files().len());
        let mut seen = HashMap::new();
        for (index, file) in self.files().iter().enumerate() {
            if !is_output(&(index, file)) {
                keys.push(None);
                continue;
            }
            let prepared = root
                .prepare_entry(&file.path, !file.pad)
                .map_err(|error| output_error(&file.path, error))?;
            if let Some(identity) = prepared.file_identity()
                && let Some(first) = seen.insert(identity, &file.path)
            {
                return Err(conflicting_outputs(first, &file.path));
            }
            keys.push(Some(prepared));
        }

        // Different spellings of an existing directory can lead to the same
        // missing destination. Layout validation already checks the root-relative spelling.
        let mut anchored: Vec<_> = keys
            .iter()
            .zip(self.files())
            .filter_map(|(prepared, file)| Some((&prepared.as_ref()?.location, &file.path)))
            .collect();
        anchored.sort_unstable_by_key(|(key, _)| (key.anchor, key.tail()));
        for ((first, first_path), (second, second_path)) in
            anchored.iter().zip(anchored.iter().skip(1))
        {
            if first.anchor == second.anchor && second.tail().starts_with(first.tail()) {
                return Err(conflicting_outputs(first_path, second_path));
            }
        }

        Ok(PreparedLayout {
            root: root.clone(),
            layout: self,
            keys,
            partial: None,
            creation: Mutex::default(),
        })
    }
}

fn conflicting_outputs(first: &Path, second: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("output entries {first:?} and {second:?} conflict"),
    )
}

fn output_error(path: &Path, error: io::Error) -> io::Error {
    if error.raw_os_error().is_some() {
        return error;
    }
    io::Error::new(error.kind(), format!("output {path:?}: {error}"))
}

#[cfg(test)]
mod tests;
