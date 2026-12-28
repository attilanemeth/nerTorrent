use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs::File;
use std::io;
use std::path::PathBuf;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use bytes::{Bytes, BytesMut};
use nt_core::PieceIndex;

use crate::file_pool::FileState;
use crate::file_storage::read_exact_at;
use crate::piece_write::{BlockCursor, PositionalWriter};
use crate::read_batch::cache::CachedRead;
use crate::read_batch::{ReadBatch, ReadSpan};
use crate::{DEFAULT_SYNC_THRESHOLD, Storage, StorageLayout};

use super::pool::{BorrowedHandle, Handle};
use super::preallocation::{allocate_full, allocation_unsupported};
use super::{
    Access, BoundFilePool, FileInfo, FileStat, OutputMutationScope, OutputPathKey, Preallocation,
    PreparedLayout, RelocateError, RelocateJournal, SaveDirectory, optional_file_stat, platform,
};

/// Path and original I/O error for a failed full payload preparation.
#[derive(Debug)]
pub struct PrepareFileError {
    path: PathBuf,
    source: io::Error,
}

impl PrepareFileError {
    /// The failing path relative to the save directory.
    #[must_use]
    pub fn path(&self) -> &std::path::Path {
        &self.path
    }

    /// The original error, including any OS error code.
    #[must_use]
    pub fn io_error(&self) -> &io::Error {
        &self.source
    }
}

impl fmt::Display for PrepareFileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "output {:?}: {}", self.path, self.source)
    }
}

impl std::error::Error for PrepareFileError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

#[derive(Debug)]
struct WritebackFailure {
    error: io::Error,
    files: Mutex<BTreeSet<usize>>,
}

/// Plain-file backend with a bound root and lazily created payloads.
/// Every opened handle is checked against the reservation. Writes check the
/// current link count even on a cached handle. Rechecks can read hard links.
/// Dirty cached descriptors are retained until synced. When the cache has no
/// usable slot, successful writes sync their temporary descriptor before returning.
/// Call [`Storage::flush`] on a disk worker for durability before dropping storage.
/// A writeback error remains visible to flush for the life of the storage.
#[derive(Debug)]
pub struct BoundFileStorage {
    read_only: bool,
    pub(super) prepared: Arc<PreparedLayout>,
    pool: Arc<BoundFilePool>,
    id: u64,
    read_generation: AtomicU64,
    #[cfg(test)]
    payload_opens: AtomicUsize,
    #[cfg(test)]
    pub(super) read_bytes: AtomicU64,
    #[cfg(test)]
    pub(super) read_calls: AtomicU64,
    // Synced payloads whose names still need verification at an explicit flush.
    sync: Mutex<BTreeSet<usize>>,
    // Skipped boundary files may stay short, but may not lose an observed or written extent.
    skipped_lengths: Mutex<BTreeMap<usize, u64>>,
    writeback_error: OnceLock<WritebackFailure>,
    #[cfg(any(test, feature = "test-writeback"))]
    fail_sync_data: Mutex<Option<io::Error>>,
    dirty_bytes: AtomicU64,
    write_calls: AtomicU64,
    write_call_bytes: AtomicU64,
    sync_threshold: u64,
    // Whether the save directory's filesystem has sparse files, detected at bind time.
    sparse_fs: bool,
    sparse_notice: AtomicBool,
    preallocation: Preallocation,
    preallocation_fallbacks: AtomicU64,
    #[cfg(any(test, feature = "test-preallocation"))]
    allocate_full: fn(&File, u64) -> io::Result<()>,
}

impl BoundFileStorage {
    /// Consume the prepared layout after the session has accepted its reservations.
    /// Share the pool across storages to apply a common handle and upload cache budget.
    #[must_use]
    pub fn new(prepared: PreparedLayout, pool: Arc<BoundFilePool>) -> Self {
        Self::from_prepared(Arc::new(prepared), pool)
    }

    fn from_prepared(prepared: Arc<PreparedLayout>, pool: Arc<BoundFilePool>) -> Self {
        let id = pool.uploads.register();
        #[cfg(unix)]
        let sparse_fs = platform::sparse_files_supported(&prepared.root.handle);
        #[cfg(windows)]
        let sparse_fs = prepared.root.sparse_fs;
        Self {
            read_only: false,
            prepared,
            pool,
            id,
            read_generation: AtomicU64::new(0),
            #[cfg(test)]
            payload_opens: AtomicUsize::new(0),
            #[cfg(test)]
            read_bytes: AtomicU64::new(0),
            #[cfg(test)]
            read_calls: AtomicU64::new(0),
            sync: Mutex::default(),
            skipped_lengths: Mutex::default(),
            writeback_error: OnceLock::new(),
            #[cfg(any(test, feature = "test-writeback"))]
            fail_sync_data: Mutex::new(None),
            dirty_bytes: AtomicU64::new(0),
            write_calls: AtomicU64::new(0),
            write_call_bytes: AtomicU64::new(0),
            sync_threshold: DEFAULT_SYNC_THRESHOLD,
            sparse_fs,
            sparse_notice: AtomicBool::new(false),
            preallocation: Preallocation::default(),
            preallocation_fallbacks: AtomicU64::new(0),
            #[cfg(any(test, feature = "test-preallocation"))]
            allocate_full,
        }
    }

    /// Whether a data sync has failed on this binding.
    #[must_use]
    pub fn has_writeback_error(&self) -> bool {
        self.writeback_error.get().is_some()
    }

    /// Restrict this binding to existing payload reads. Call before sharing it.
    #[must_use]
    pub fn with_read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// Whether this binding prohibits payload mutation.
    #[must_use]
    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    pub(super) fn require_writable(&self) -> io::Result<()> {
        if self.read_only {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "seed-only storage cannot modify payload files",
            ));
        }
        Ok(())
    }

    /// Prepare fresh payload reservations on the same verified root for a full recheck.
    /// Call on a blocking worker after draining I/O. Reserve the returned keys before
    /// using the new layout. The old binding retains any sticky writeback error.
    ///
    /// # Errors
    /// A dirty or previously failed payload cannot be synced, or inspecting the new
    /// paths fails.
    pub fn prepare_for_recheck(&self) -> io::Result<PreparedLayout> {
        self.sync_for_recheck()?;
        self.close_handles();
        let mut prepared = self.prepared.prepare_in(self.save_directory())?;
        // This is the same directory and layout. Preserve exact ownership evidence
        // for removal, including links created without a persistent state directory.
        let old = self
            .prepared
            .creation
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let fresh = prepared
            .creation
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        fresh.directories.clone_from(&old.directories);
        fresh.symlinks.clone_from(&old.symlinks);
        Ok(prepared)
    }

    fn sync_for_recheck(&self) -> io::Result<()> {
        self.sync_dirty(
            &mut self.sync.lock().unwrap_or_else(PoisonError::into_inner),
            File::sync_data,
        )?;
        if let Some(failure) = self.writeback_error.get() {
            let files = failure.files.lock().unwrap_or_else(PoisonError::into_inner);
            for &index in files.iter() {
                // A failed sync can have used a temporary descriptor. Open the reserved
                // file to require a successful data sync before clearing the writeback error.
                match self.prepared.open_file(index, Access::Write) {
                    Ok((file, _)) => file.sync_data()?,
                    // A deleted file has nothing left to sync. The full recheck that
                    // follows reads every piece, so none of its data stays trusted.
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e),
                }
            }
        }
        self.prepared.sync_publications()?;
        Ok(())
    }

    /// Starts fresh I/O state for a full recheck, preserving the verified root, path
    /// reservations and file ownership. Call on a blocking worker once old I/O is drained
    /// and the caller has verified that the save path still names this mount.
    ///
    /// # Errors
    /// A retry on a dirty handle fails, or a previously failed payload cannot be
    /// reopened or synced.
    pub fn reopen_for_recheck(&self) -> io::Result<Self> {
        self.sync_for_recheck()?;
        let storage = Self::from_prepared(Arc::clone(&self.prepared), Arc::clone(&self.pool))
            .with_sync_threshold(self.sync_threshold)
            .with_sparse_support(self.sparse_fs)
            .with_preallocation(self.preallocation)
            .with_read_only(self.read_only);
        #[cfg(any(test, feature = "test-preallocation"))]
        let storage = {
            let mut storage = storage;
            storage.allocate_full = self.allocate_full;
            storage
        };
        Ok(storage)
    }

    /// Injects an error at the next data sync in tests of the real writeback path.
    #[cfg(any(test, feature = "test-writeback"))]
    #[doc(hidden)]
    pub fn fail_next_sync_data(&self, error: io::Error) {
        *self
            .fail_sync_data
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(error);
    }

    /// The save root this storage's payloads are bound to.
    #[must_use]
    pub fn save_directory(&self) -> &SaveDirectory {
        &self.prepared.root
    }

    /// Reserved payload paths for a logical ownership invalidation.
    ///
    /// This performs no I/O and includes canonical and incomplete-name reservations. Unique
    /// candidates receive exact path scopes. A candidate for which `conflicts` reports an
    /// existing ownership conflict retains a conservative whole-root scope, preserving alias
    /// exclusion. Real filesystem mutations must use their actual mutation scopes instead.
    #[must_use]
    pub fn logical_invalidation_scopes(
        &self,
        mut conflicts: impl FnMut(&OutputPathKey) -> bool,
    ) -> Vec<OutputMutationScope> {
        let root = &self.prepared.root;
        let mut scopes = Vec::new();
        for (index, key) in self.prepared.keys.iter().enumerate() {
            if let Some(key) = key {
                if conflicts(key) {
                    scopes.push(root.mutation_scope(None));
                } else {
                    scopes
                        .push(root.mutation_scope(Some(&self.prepared.layout.files()[index].path)));
                }
            }
        }
        if let Some(partial) = &self.prepared.partial {
            for (path, key) in partial.paths.iter().zip(&partial.keys) {
                if let Some(key) = key {
                    if conflicts(key) {
                        scopes.push(root.mutation_scope(None));
                    } else {
                        scopes.push(root.mutation_scope(Some(path)));
                    }
                }
            }
        }
        scopes
    }

    /// Positioned payload write calls (including errors) and the bytes they reported written.
    /// The totals are sampled independently and can lag while a file slice is being written.
    #[must_use]
    pub fn write_counts(&self) -> (u64, u64) {
        (
            self.write_calls.load(Ordering::Relaxed),
            self.write_call_bytes.load(Ordering::Relaxed),
        )
    }

    /// Bytes written before an incremental sync. Zero disables the byte threshold.
    #[must_use]
    pub fn with_sync_threshold(mut self, bytes: u64) -> Self {
        self.sync_threshold = bytes;
        self
    }

    /// Overrides the detected sparse-file support of the save directory's filesystem.
    /// Without it, writes sync incrementally only at the byte threshold; see
    /// [`Self::with_sync_threshold`].
    #[must_use]
    pub fn with_sparse_support(mut self, sparse: bool) -> Self {
        self.sparse_fs = sparse;
        self
    }

    /// Bytes written before an incremental sync, or 0 for none. Filesystems without
    /// sparse files (HFS+, exFAT, FAT) zero-fill the unwritten gap again on every sync of a
    /// preallocated-by-`set_len` file, so there only checkpoint and completion flushes sync,
    /// unless full preallocation already wrote the whole file.
    fn effective_sync_threshold(&self) -> u64 {
        if self.sparse_fs || self.preallocation == Preallocation::Full {
            return self.sync_threshold;
        }
        if self.sync_threshold != 0 && !self.sparse_notice.swap(true, Ordering::Relaxed) {
            tracing::info!("filesystem without sparse files: syncing at checkpoints only");
        }
        0
    }

    /// Choose how writes extend short payloads. Call [`Self::prepare_files_except`]
    /// to reserve space before the first write in Full mode. Payloads already at
    /// their declared length are left as-is.
    ///
    /// With [`Preallocation::None`], a flush can sync partial files.
    /// [`Storage::verify_file_lengths`] checks their final lengths.
    #[must_use]
    pub fn with_preallocation(mut self, mode: Preallocation) -> Self {
        self.preallocation = mode;
        self
    }

    /// Overrides native full allocation for tests in dependent crates.
    #[cfg(feature = "test-preallocation")]
    #[doc(hidden)]
    #[must_use]
    pub fn with_test_full_allocator(mut self, allocate: fn(&File, u64) -> io::Result<()>) -> Self {
        self.allocate_full = allocate;
        self
    }

    /// Creates an empty payload file at the given layout index, or verifies that
    /// the existing file is empty. Runs on a disk or blocking thread.
    ///
    /// # Errors
    /// The index does not name a zero-length payload, the path cannot be opened
    /// safely, an existing file is not empty, or creation or sync fails.
    pub fn create_empty_file(&self, index: usize) -> io::Result<()> {
        if !self
            .layout()
            .files()
            .get(index)
            .is_some_and(|file| !file.pad && file.length == 0)
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        if self.read_only {
            return self.verify_length(index, false);
        }
        match self.verify_length(index, false) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let (descriptor, info) = self.prepared.open_file(index, Access::Write)?;
                check_length(info.len, 0)?;
                self.sync_temporary(index, &descriptor)
            }
            result => result,
        }
    }

    /// Creates missing wanted empty payloads on a disk or blocking thread.
    /// The skip mask follows layout order. Missing entries are treated as wanted.
    ///
    /// # Errors
    /// A wanted empty file cannot be created, verified or synced.
    pub fn create_empty_files_except(&self, skipped: &[bool]) -> io::Result<()> {
        for (index, file) in self.layout().files().iter().enumerate() {
            if !file.pad && file.length == 0 && !skipped.get(index).copied().unwrap_or(false) {
                self.create_empty_file(index)?;
            }
        }
        Ok(())
    }

    /// Prepares wanted files on a disk worker. Full mode creates and reserves space
    /// for missing or short payloads. Files at or above their declared length are
    /// left to normal length verification. Other modes only prepare empty files.
    ///
    /// # Errors
    /// A wanted file cannot be opened, created, allocated or synced. In full
    /// mode the error contains a [`PrepareFileError`] with the path and original cause.
    pub fn prepare_files_except(&self, skipped: &[bool]) -> io::Result<()> {
        if self.read_only {
            return self.verify_file_lengths_except(skipped);
        }
        if self.preallocation != Preallocation::Full {
            return self.create_empty_files_except(skipped);
        }
        for (index, file) in self.layout().files().iter().enumerate() {
            if file.pad || skipped.get(index).copied().unwrap_or(false) {
                continue;
            }
            let prepared = if file.length == 0 {
                self.create_empty_file(index)
            } else {
                self.preallocate_file(index, file.length)
            };
            prepared.map_err(|source| {
                io::Error::new(
                    source.kind(),
                    PrepareFileError {
                        path: file.path.clone(),
                        source,
                    },
                )
            })?;
        }
        Ok(())
    }

    fn preallocate_file(&self, index: usize, len: u64) -> io::Result<()> {
        self.require_writable()?;
        if self.file_stat(index)?.is_some_and(|stat| stat.len >= len) {
            return Ok(());
        }
        // A preparation pass can touch the entire layout. Sync each allocation
        // through its own descriptor instead of filling the shared cache with dirty handles.
        let (file, _) = self.prepared.open_file(index, Access::Write)?;
        self.extend_payload(&file, len)?;
        self.sync_temporary(index, &file)
    }

    /// Verifies every wanted payload path and its exact length on a disk or blocking thread.
    /// The skip mask follows layout order. Missing entries are treated as wanted.
    ///
    /// # Errors
    /// A wanted file is missing, has the wrong length, or cannot be opened safely.
    pub fn verify_file_lengths_except(&self, skipped: &[bool]) -> io::Result<()> {
        // Selection changes revoke old short-file exceptions even if validation fails.
        self.skipped_lengths
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|index, _| skipped.get(*index).copied().unwrap_or(false));
        for (index, file) in self.layout().files().iter().enumerate() {
            if !file.pad && !skipped.get(index).copied().unwrap_or(false) {
                self.verify_length(index, false)?;
            }
        }
        Ok(())
    }

    /// Number of successful sparse extensions after full allocation was
    /// unavailable, accumulated for the life of this storage.
    #[must_use]
    pub fn preallocation_fallbacks(&self) -> u64 {
        self.preallocation_fallbacks.load(Ordering::Relaxed)
    }

    /// Move payloads and owned links on a blocking disk worker and
    /// return a freshly prepared layout.
    /// Prepare `destination` from the same layout bound to `new_root`.
    /// Quiesce all I/O on this storage and keep both sets of keys reserved until
    /// the caller installs the returned layout and retires this storage. The
    /// reservation must exclude overlaps with a different source payload. After
    /// a partial failure, retry with the same destination while still quiesced.
    ///
    /// Missing payloads stay missing. A destination-only file is accepted at its
    /// declared length or if it matches a file already moved by this operation.
    /// If both names exist, identical contents allow a retry to finish a
    /// cross-device move interrupted before source removal.
    /// A destination link with the same expected target inherits ownership
    /// from the source link. Rollback preserves a pre-existing destination link.
    /// Cross-device staging files use `.nt-relocate-*.tmp` in the destination
    /// parent. A process crash can leave an orphan for later cleanup.
    /// Directory ownership is tracked for the lifetime of the prepared layouts.
    ///
    /// # Errors
    /// Reports the number of moved or previously completed files and stops at
    /// the first error. Completed moves are retained. On Windows the rename
    /// uses checked absolute paths because the platform backend has no renameat.
    pub fn relocate(
        &self,
        new_root: &SaveDirectory,
        destination: &PreparedLayout,
    ) -> io::Result<PreparedLayout> {
        self.relocate_with_journal(new_root, destination)
            .map_err(|error| error.source)
    }

    /// Move payloads under the same requirements as [Self::relocate], with a
    /// journal on failure that can undo the changes made by this attempt.
    ///
    /// # Errors
    /// Returns the underlying relocation error and the journal for rollback.
    pub fn relocate_with_journal(
        &self,
        new_root: &SaveDirectory,
        destination: &PreparedLayout,
    ) -> Result<PreparedLayout, RelocateError> {
        self.relocate_reversibly(new_root, destination)
            .map(|(fresh, _)| fresh)
    }

    /// Move payloads as in [Self::relocate], retaining the journal on success.
    /// Keep both paths reserved and payload I/O paused until committing the move
    /// (by discarding the journal) or undoing it with [RelocateJournal::undo].
    ///
    /// # Errors
    /// Returns the relocation error and the journal of any changes already made.
    pub fn relocate_reversibly(
        &self,
        new_root: &SaveDirectory,
        destination: &PreparedLayout,
    ) -> Result<(PreparedLayout, RelocateJournal), RelocateError> {
        self.relocate_reversibly_with_recovery(new_root, destination, None)
    }

    /// Like [Self::relocate_reversibly], using the supplied ownership evidence.
    /// Journaled moves persist identities at every length before renaming payloads
    /// or removing copied sources. With recovery enabled, destination-only payloads
    /// require matching evidence; their expected length alone does not establish ownership.
    ///
    /// # Errors
    /// Returns the relocation error and journal, including on persistence failures.
    pub fn relocate_reversibly_with_recovery(
        &self,
        new_root: &SaveDirectory,
        destination: &PreparedLayout,
        recovery: Option<&mut super::RelocateRecovery>,
    ) -> Result<(PreparedLayout, RelocateJournal), RelocateError> {
        super::relocate::relocate(
            &self.prepared,
            new_root,
            destination,
            || {
                self.require_writable()?;
                self.flush()?;
                self.close_handles();
                Ok(())
            },
            recovery,
        )
    }

    /// Closes the pooled file handles of this storage that no operation is using and that
    /// hold no unsynced writes. Unlike [`Self::close_handles`] it may be called while
    /// operations are in flight; what they hold or reopen stays open.
    pub fn close_idle_handles(&self) {
        self.pool.close_idle(self.id);
    }

    /// Closes every pooled file handle and upload read-cache entry of this storage. Later
    /// operations reopen what they need, so this is also how a torrent lets go of
    /// descriptors into a save location that has been replaced.
    pub fn close_handles(&self) {
        self.pool.close_storage(self.id);
        self.pool.uploads.read_cache.close_storage(self.id);
    }

    /// Inspect a file by its index in the storage layout, checking its reservation.
    /// Returns `None` for padding, symlink entries or if the file or a parent is missing.
    /// Call on a disk worker. This opens a temporary handle without creating files
    /// or directories.
    ///
    /// # Errors
    /// Returns `InvalidInput` for an out-of-range index and propagates filesystem
    /// and reservation errors.
    pub fn file_stat(&self, index: usize) -> io::Result<Option<FileStat>> {
        let entry = self
            .layout()
            .files()
            .get(index)
            .ok_or(io::ErrorKind::InvalidInput)?;
        if entry.pad {
            return Ok(None);
        }
        optional_file_stat(
            self.prepared
                .open_file(index, Access::Inspect)
                .map(|(_, info)| info),
        )
    }

    /// The current physical payload path relative to the bound root.
    ///
    /// # Errors
    /// The index lies outside the logical layout.
    pub fn physical_file_path(&self, index: usize) -> io::Result<PathBuf> {
        self.layout()
            .files()
            .get(index)
            .ok_or(io::ErrorKind::InvalidInput)?;
        Ok(self.prepared.physical_path(index).to_path_buf())
    }

    fn handle(&self, index: usize, access: Access) -> io::Result<BorrowedHandle<'_>> {
        if access == Access::Write {
            self.require_writable()?;
        }
        let key = (self.id, index);
        let writable = access == Access::Write;
        if let Some(handle) = self.pool.get(key, writable) {
            #[cfg(feature = "bench-counters")]
            crate::bench_counters::record(|c| &mut c.hits);
            return Ok(handle);
        }
        #[cfg(feature = "bench-counters")]
        crate::bench_counters::record(|c| &mut c.misses);
        let (file, _) = self.prepared.open_file(index, access)?;
        #[cfg(test)]
        self.payload_opens.fetch_add(1, Ordering::Relaxed);
        Ok(self.pool.insert(
            key,
            Handle {
                file,
                writable,
                dirty: false.into(),
                #[cfg(target_os = "linux")]
                read_advice: Default::default(),
            },
        ))
    }

    fn write_handle(&self, index: usize) -> io::Result<(BorrowedHandle<'_>, FileInfo)> {
        {
            let _paths = self
                .prepared
                .partial
                .as_ref()
                .map(|partial| partial.gate.read().unwrap_or_else(PoisonError::into_inner));
            self.prepared.check_alternate_absent(index)?;
        }
        let handle = self.handle(index, Access::Write)?;
        let info = platform::file_info(&handle.file)?;
        info.check_write()
            .map_err(|error| super::output_error(&self.layout().files()[index].path, error))?;
        Ok((handle, info))
    }

    fn extend_payload(&self, file: &File, len: u64) -> io::Result<()> {
        match self.preallocation {
            Preallocation::Sparse => return file.set_len(len),
            Preallocation::None => return Ok(()),
            Preallocation::Full => {}
        }

        // Several queued writes can see the same short length. Recheck under
        // the creation lock so only one of them reserves disk space.
        let _creation = self
            .prepared
            .creation
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let info = platform::file_info(file)?;
        info.check_write()?;
        if info.len >= len {
            return check_length(info.len, len);
        }

        #[cfg(not(any(test, feature = "test-preallocation")))]
        let result = allocate_full(file, len);
        #[cfg(any(test, feature = "test-preallocation"))]
        let result = (self.allocate_full)(file, len);
        match result {
            Err(error) if allocation_unsupported(&error) => {
                file.set_len(len)?;
                self.preallocation_fallbacks.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            result => result,
        }
    }

    fn sync_file(
        &self,
        index: usize,
        file: &File,
        sync: impl FnOnce(&File) -> io::Result<()>,
    ) -> io::Result<()> {
        #[cfg(any(test, feature = "test-writeback"))]
        let injected = self
            .fail_sync_data
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        #[cfg(not(any(test, feature = "test-writeback")))]
        let injected: Option<io::Error> = None;
        injected
            .map_or_else(|| sync(file), Err)
            .inspect_err(|error| {
                // Some systems report a writeback error only once per descriptor.
                // A successful retry cannot establish that the failed data was written.
                let failure = self.writeback_error.get_or_init(|| WritebackFailure {
                    error: copy_error(error),
                    files: Mutex::default(),
                });
                failure
                    .files
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(index);
            })
    }

    fn finish_write(
        &self,
        index: usize,
        handle: &BorrowedHandle<'_>,
        result: io::Result<()>,
    ) -> io::Result<()> {
        if handle.is_cached() {
            // A partial write can leave data that still needs a later flush.
            handle.dirty.store(true, Ordering::Release);
            result
        } else {
            // A sync on a failing device could hang and hide the write error.
            result.and_then(|()| self.sync_temporary(index, &handle.file))
        }
    }

    fn sync_temporary(&self, index: usize, file: &File) -> io::Result<()> {
        self.sync_file(index, file, File::sync_data)?;
        self.sync
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(index);
        Ok(())
    }

    // Sync passes are serialized. A concurrent write which finishes during a
    // pass marks its descriptor dirty again for the next pass.
    fn sync_dirty(
        &self,
        synced: &mut BTreeSet<usize>,
        sync: impl Fn(&File) -> io::Result<()>,
    ) -> io::Result<()> {
        self.dirty_bytes.store(0, Ordering::Relaxed);
        let mut first_error = None;
        for (index, handle) in self.pool.dirty(self.id) {
            handle.dirty.store(false, Ordering::Release);
            match self.sync_file(index, &handle.file, &sync) {
                Ok(()) => {
                    synced.insert(index);
                }
                Err(error) => {
                    handle.dirty.store(true, Ordering::Release);
                    first_error.get_or_insert(error);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    fn note_written(&self, bytes: u32) {
        let threshold = self.effective_sync_threshold();
        if threshold == 0 || bytes == 0 {
            return;
        }
        let total = self
            .dirty_bytes
            .fetch_add(u64::from(bytes), Ordering::Relaxed)
            .saturating_add(u64::from(bytes));
        if total >= threshold
            && let Ok(mut synced) = self.sync.try_lock()
        {
            // Explicit flushes report the sticky writeback error.
            let _ = self.sync_dirty(&mut synced, File::sync_data);
        }
    }

    fn verify_length(&self, index: usize, allow_short: bool) -> io::Result<()> {
        let (_, info) = self.prepared.open_file(index, Access::Inspect)?;
        let file = &self.layout().files()[index];
        if allow_short && info.len < file.length {
            return Ok(());
        }
        check_length(info.len, file.length).map_err(|error| super::output_error(&file.path, error))
    }

    fn read_range<B: AsMut<[u8]>>(
        &self,
        piece: PieceIndex,
        offset: u32,
        len: u32,
        make_buffer: impl FnOnce() -> B,
        mut record_cached: impl FnMut(bool),
    ) -> io::Result<B> {
        let mut slices = self
            .layout()
            .slices(piece, offset, len)
            .ok_or_else(out_of_range)?
            .scan(0, |pos, slice| {
                let start = *pos;
                *pos += slice.len as usize;
                Some((start, slice))
            })
            .filter(|(_, slice)| !slice.pad);
        let Some((start, first)) = slices.next() else {
            return Ok(make_buffer());
        };
        // A missing first file should fail before allocating any read buffer.
        let handle = self.handle(first.file, Access::Read)?;
        let mut buffer = make_buffer();
        let reads =
            std::iter::once(Ok((start, first, handle))).chain(slices.map(|(start, slice)| {
                self.handle(slice.file, Access::Read)
                    .map(|handle| (start, slice, handle))
            }));
        for read in reads {
            let (start, slice, handle) = read?;
            let end = start + slice.len as usize;
            record_cached(handle.is_cached());
            #[cfg(target_os = "linux")]
            handle
                .read_advice
                .before_read(&handle.file, || self.layout().files()[slice.file].length);
            read_exact_at(
                &handle.file,
                &mut buffer.as_mut()[start..end],
                slice.file_offset,
            )?;
            #[cfg(test)]
            self.read_bytes
                .fetch_add(u64::from(slice.len), Ordering::Relaxed);
            #[cfg(test)]
            self.read_calls.fetch_add(1, Ordering::Relaxed);
        }
        Ok(buffer)
    }

    /// Reads a piece range directly into the caller's buffer, including zero-filled padding.
    pub fn read_into(&self, piece: PieceIndex, offset: u32, out: &mut [u8]) -> io::Result<()> {
        let len = u32::try_from(out.len()).map_err(|_| out_of_range())?;
        self.read_range(
            piece,
            offset,
            len,
            || {
                out.fill(0);
                out
            },
            |_| {},
        )?;
        Ok(())
    }

    fn read_cached(
        &self,
        piece: PieceIndex,
        span: ReadSpan,
        read_state: &FileState,
    ) -> io::Result<(CachedRead, bool)> {
        let mut retained = true;
        let data = self
            .read_range(
                piece,
                span.start,
                span.len(),
                || BytesMut::zeroed(span.len() as usize),
                |cached| retained &= cached,
            )?
            .freeze();
        // An eviction during the read invalidates this token and any prior reads
        // from the same storage, including reads still being filled.
        Ok((
            CachedRead::new(span, data, vec![read_state.clone()]),
            retained,
        ))
    }

    /// Writes a piece range without extending skipped files beyond the written range.
    /// The skip flags are indexed by layout file. Missing flags use normal allocation.
    ///
    /// # Errors
    /// Returns an error if the range is invalid or a payload cannot be written.
    pub fn write_with_skipped(
        &self,
        piece: PieceIndex,
        offset: u32,
        blocks: &[Bytes],
        skipped: &[bool],
    ) -> io::Result<()> {
        let total = blocks
            .iter()
            .try_fold(0u32, |sum, block| {
                sum.checked_add(block.len().try_into().ok()?)
            })
            .ok_or_else(out_of_range)?;
        let slices = self
            .layout()
            .slices(piece, offset, total)
            .ok_or_else(out_of_range)?;
        if total == 0 {
            return Ok(());
        }
        let _cache_write = self
            .pool
            .uploads
            .read_cache
            .begin_write((self.id, piece), &self.read_generation);
        let mut chunks = BlockCursor::new(blocks);
        for slice in slices {
            let len = slice.len as usize;
            if slice.pad {
                chunks.skip(len)?;
                continue;
            }
            let (handle, info) = self.write_handle(slice.file)?;
            let file = &handle.file;
            let expected = self.layout().files()[slice.file].length;
            if info.len > expected {
                return check_length(info.len, expected);
            }
            let mut writer = PositionalWriter {
                file,
                offset: slice.file_offset,
                calls: 0,
            };
            let result = (|| {
                if info.len < expected && !skipped.get(slice.file).copied().unwrap_or(false) {
                    self.extend_payload(file, expected)?;
                }
                writer.write_slice(&mut chunks, len)
            })();
            if writer.calls != 0 {
                self.write_calls.fetch_add(writer.calls, Ordering::Relaxed);
                self.write_call_bytes
                    .fetch_add(writer.offset - slice.file_offset, Ordering::Relaxed);
            }
            {
                let mut lengths = self
                    .skipped_lengths
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if skipped.get(slice.file).copied().unwrap_or(false) {
                    let minimum = info.len.max(writer.offset);
                    lengths
                        .entry(slice.file)
                        .and_modify(|length| *length = (*length).max(minimum))
                        .or_insert(minimum);
                } else {
                    lengths.remove(&slice.file);
                }
            }
            self.finish_write(slice.file, &handle, result)?;
        }
        self.note_written(total);
        Ok(())
    }
}

impl Storage for BoundFileStorage {
    fn layout(&self) -> &StorageLayout {
        &self.prepared.layout
    }

    fn write(&self, piece: PieceIndex, offset: u32, blocks: &[Bytes]) -> io::Result<()> {
        self.write_with_skipped(piece, offset, blocks, &[])
    }

    fn read(&self, piece: PieceIndex, offset: u32, len: u32) -> io::Result<Bytes> {
        self.read_range(
            piece,
            offset,
            len,
            || BytesMut::zeroed(len as usize),
            |_| {},
        )
        .map(BytesMut::freeze)
    }

    fn read_blocks(&self, batch: &ReadBatch) -> io::Result<Vec<Bytes>> {
        let piece_len = batch.piece_len(self.layout())?;
        let piece = batch.piece();
        let read = |span: ReadSpan| self.read(piece, span.start, span.len());
        let cache = &self.pool.uploads.read_cache;
        let limit = cache.config.max_bytes;
        if limit == 0 {
            return batch.read_with(read);
        }

        let key = (self.id, piece);
        let Some(read_state) = self.pool.read_state(self.id) else {
            return batch.read_with(read);
        };
        let generation = self.read_generation.load(Ordering::Relaxed);
        let mut local_read = None;
        let (cached, ticket) = cache.get_or_read_ahead(
            key,
            batch.span(),
            &self.read_generation,
            |demand| batch.read_ahead(piece_len, cache.config, demand),
            |span| {
                let (entry, retained) = self.read_cached(piece, span, &read_state)?;
                local_read = Some((span.start, entry.data.clone()));
                if retained {
                    Ok(entry)
                } else {
                    Err(io::Error::other("upload used an uncached payload handle"))
                }
            },
        );
        if let Some((start, data)) = local_read {
            // The shared entry is this read unless the handle was not retained.
            if let Some(cached) = &cached
                && cached.data.as_ptr() == data.as_ptr()
            {
                cached.note_served(batch.requested_bytes());
            }
            return Ok(batch.slice(&data, start));
        }
        let cached = cached.filter(|_| {
            read_state.is_current() && generation == self.read_generation.load(Ordering::Relaxed)
        });
        if let Some(cached) = &cached
            && cached.span.covers(batch.span())
        {
            cached.note_served(batch.requested_bytes());
            return Ok(batch.slice(&cached.data, cached.span.start));
        }
        let Some(ticket) = ticket else {
            return batch.read_with(read);
        };

        let mut candidate: Option<CachedRead> = None;
        let blocks = batch.read_with(|span| {
            if let Some(cached) = &cached
                && cached.span.covers(span)
            {
                let start = (span.start - cached.span.start) as usize;
                return Ok(cached.data.slice(start..start + span.len() as usize));
            }
            if span.len() as usize <= limit
                && candidate
                    .as_ref()
                    .is_none_or(|best| best.span.len() < span.len())
            {
                let (entry, retained) = self.read_cached(piece, span, &read_state)?;
                if retained {
                    // The extent is a merged run of requests served from this read.
                    entry.note_served(span.len() as usize);
                    let data = entry.data.clone();
                    candidate = Some(entry);
                    return Ok(data);
                }
                return Ok(entry.data);
            }
            read(span)
        })?;
        if let Some(candidate) = candidate {
            cache.insert(key, candidate, &self.read_generation, ticket);
        }
        Ok(blocks)
    }

    fn invalidate_piece(&self, piece: PieceIndex) {
        self.pool
            .uploads
            .read_cache
            .invalidate((self.id, piece), &self.read_generation);
    }

    fn flush(&self) -> io::Result<()> {
        let mut synced = self.sync.lock().unwrap_or_else(PoisonError::into_inner);
        self.sync_dirty(&mut synced, File::sync_data)?;

        // A fresh open checks the reserved path and length, while sync_data
        // above always uses the descriptor which accepted the write.
        if let Some(failure) = self.writeback_error.get() {
            return Err(copy_error(&failure.error));
        }
        // Without preallocation, checkpoints can sync a partial payload
        // before later writes reach its declared end.
        let allow_short = self.preallocation == Preallocation::None;
        let skipped = self
            .skipped_lengths
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for &index in synced.iter() {
            if let Some(&minimum) = skipped.get(&index) {
                let (_, info) = self.prepared.open_file(index, Access::Inspect)?;
                let file = &self.layout().files()[index];
                if info.len < minimum {
                    return Err(super::output_error(
                        &file.path,
                        io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            format!(
                                "expected at least {minimum} written bytes, found {}",
                                info.len
                            ),
                        ),
                    ));
                }
                if info.len > file.length {
                    return check_length(info.len, file.length)
                        .map_err(|error| super::output_error(&file.path, error));
                }
            } else {
                self.verify_length(index, allow_short)?;
            }
        }
        self.prepared.sync_publications()?;
        synced.clear();
        Ok(())
    }

    fn create_empty_files(&self) -> io::Result<()> {
        self.create_empty_files_except(&[])
    }

    fn prepare_files(&self) -> io::Result<()> {
        self.prepare_files_except(&[])
    }

    fn verify_file_lengths(&self) -> io::Result<()> {
        self.verify_file_lengths_except(&[])
    }

    fn partial_file_indices(&self) -> Vec<usize> {
        self.prepared
            .partial
            .as_ref()
            .map_or_else(Vec::new, |partial| {
                partial
                    .active
                    .iter()
                    .enumerate()
                    .filter_map(|(index, active)| {
                        (active.load(Ordering::Acquire)
                            && self.prepared.keys[index]
                                .as_ref()
                                .is_some_and(|key| key.file_identity().is_some()))
                        .then_some(index)
                    })
                    .collect()
            })
    }

    fn publish_verified_files(&self, indices: &[usize]) -> io::Result<()> {
        if self.read_only || self.prepared.partial.is_none() || indices.is_empty() {
            return Ok(());
        }
        for &index in indices {
            if self.layout().files().get(index).is_none_or(|file| file.pad) {
                return Err(io::ErrorKind::InvalidInput.into());
            }
        }
        self.flush()?;
        self.close_idle_handles();
        for &index in indices {
            self.verify_length(index, false)?;
            // Restarted .part files may have no dirty cached descriptor. Sync
            // the actual file even when this binding has never written to it.
            let (file, info) = self.prepared.open_file(index, Access::Write)?;
            info.check_write()?;
            self.sync_file(index, &file, File::sync_data)?;
            drop(file);
            self.prepared.publish_file(index)?;
        }
        Ok(())
    }
}

impl Drop for BoundFileStorage {
    fn drop(&mut self) {
        self.close_handles();
    }
}

fn copy_error(error: &io::Error) -> io::Error {
    error.raw_os_error().map_or_else(
        || io::Error::new(error.kind(), error.to_string()),
        io::Error::from_raw_os_error,
    )
}

fn check_length(actual: u64, expected: u64) -> io::Result<()> {
    use std::cmp::Ordering;
    let kind = match actual.cmp(&expected) {
        Ordering::Less => io::ErrorKind::UnexpectedEof,
        Ordering::Equal => return Ok(()),
        Ordering::Greater => io::ErrorKind::InvalidData,
    };
    Err(io::Error::new(
        kind,
        format!("expected {expected} bytes, found {actual}"),
    ))
}

fn out_of_range() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, "range outside piece")
}

#[cfg(test)]
#[path = "preallocation_tests.rs"]
mod preallocation_tests;

#[cfg(test)]
#[path = "sync_tests.rs"]
mod sync_tests;
