use std::fs::File;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use bytes::{Bytes, BytesMut};
use nt_core::PieceIndex;

use crate::file_pool::OpenFile;
use crate::piece_write::BlockCursor;
#[cfg(unix)]
use crate::piece_write::PositionalWriter;
use crate::read_batch::cache::CachedRead;
use crate::read_batch::{ReadBatch, ReadSpan};
use crate::save_directory::{Access, SaveDirectory};
use crate::{FilePool, FileSlice, StorageLayout};

/// Synchronous storage backend, called from disk threads.
pub trait Storage: Send + Sync {
    /// The layout this storage serves.
    fn layout(&self) -> &StorageLayout;

    /// Writes `blocks` (concatenated) at `offset` within `piece`.
    ///
    /// # Errors
    /// `InvalidInput` if the range lies outside the piece; otherwise I/O errors.
    fn write(&self, piece: PieceIndex, offset: u32, blocks: &[Bytes]) -> io::Result<()>;

    /// Reads `len` bytes at `offset` within `piece`. Padding files read as zeros.
    /// The returned buffer's backing allocation is exactly `len` bytes, which is the
    /// amount reserved by the verification pipeline.
    ///
    /// # Errors
    /// `InvalidInput` if out of range; `NotFound`/`UnexpectedEof` if the data is not on disk.
    fn read(&self, piece: PieceIndex, offset: u32, len: u32) -> io::Result<Bytes>;

    /// Reads a batch in request order on a disk thread. Adjacent or overlapping blocks
    /// are slices of the same buffer. [`FileStorage`] also supports configurable caching
    /// and read-ahead through its [`FilePool`].
    ///
    /// # Errors
    /// `InvalidInput` for a piece or block range outside the layout; otherwise as
    /// [`Storage::read`].
    fn read_blocks(&self, batch: &ReadBatch) -> io::Result<Vec<Bytes>> {
        batch.piece_len(self.layout())?;
        batch.read_with(|span| self.read(batch.piece(), span.start, span.len()))
    }

    /// Drops cached upload data after a piece fails verification. Already returned
    /// buffers remain valid; the caller owns the verified state and upload eligibility.
    fn invalidate_piece(&self, _piece: PieceIndex) {}

    /// Reads a whole piece (for hashing / recheck).
    ///
    /// # Errors
    /// As [`Storage::read`].
    fn read_piece(&self, piece: PieceIndex) -> io::Result<Bytes> {
        let len = self.layout().piece_len(piece).ok_or_else(out_of_range)?;
        self.read(piece, 0, len)
    }

    /// Makes all written data durable (`fdatasync` / `FlushFileBuffers`).
    ///
    /// # Errors
    /// I/O errors from syncing.
    fn flush(&self) -> io::Result<()>;

    /// Creates any absent zero-length payload files. Call on a disk thread before
    /// checking or downloading. Backends with no filesystem layout need no preparation.
    ///
    /// # Errors
    /// I/O errors or a pre-existing nonempty file at a zero-length output path.
    fn create_empty_files(&self) -> io::Result<()> {
        Ok(())
    }

    /// Prepares payload files on a disk thread before downloading or seeding.
    ///
    /// # Errors
    /// A payload cannot be created, allocated or synced.
    fn prepare_files(&self) -> io::Result<()> {
        self.create_empty_files()
    }

    /// Verifies the existence and exact length of all real files. Call on a disk
    /// thread after all writes or piece checks, before declaring completion.
    /// Backends with no filesystem layout need no file verification.
    ///
    /// # Errors
    /// An output file is absent, has the wrong length, or cannot be opened safely.
    fn verify_file_lengths(&self) -> io::Result<()> {
        Ok(())
    }

    /// Existing payload indices stored under incomplete physical names. These files
    /// require fresh piece verification rather than resume-only trust before publication.
    fn partial_file_indices(&self) -> Vec<usize> {
        Vec::new()
    }

    /// Publish files whose every covering piece the caller has freshly verified.
    /// Call on a disk worker after those piece writes finish. Empty files may be
    /// included explicitly. Implementations must make data durable before publication.
    /// An error can follow a successful rename whose directory sync failed.
    /// Retain and retry the submitted indices until success, even if they no longer
    /// appear in [`Self::partial_file_indices`].
    ///
    /// # Errors
    /// A file cannot be synced or safely published without replacing another entry.
    fn publish_verified_files(&self, _indices: &[usize]) -> io::Result<()> {
        Ok(())
    }

    /// Runs the backend's BEP 47 symlink work on a disk thread (creating,
    /// persisting or removing links, as the owner of the storage decided).
    /// Backends with no links have nothing to do.
    ///
    /// # Errors
    /// Whatever the link work reports.
    fn process_symlinks(&self) -> io::Result<()> {
        Ok(())
    }
}

/// Target buffer size for coalescing adjacent blocks on Windows.
pub const COALESCE_BYTES: usize = 256 * 1024;

fn out_of_range() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, "range outside piece")
}

#[cfg(unix)]
pub(crate) fn read_exact_at(f: &File, buf: &mut [u8], off: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(f, buf, off)
}

#[cfg(windows)]
fn write_all_at(f: &File, mut buf: &[u8], mut off: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = f.seek_write(buf, off)?;
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        buf = &buf[n..];
        off += n as u64;
    }
    Ok(())
}

#[cfg(windows)]
pub(crate) fn read_exact_at(f: &File, mut buf: &mut [u8], mut off: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = f.seek_read(buf, off)?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        let rest = buf;
        buf = &mut rest[n..];
        off += n as u64;
    }
    Ok(())
}

/// Positional-I/O backend over plain files under a download root.
#[derive(Debug)]
pub struct FileStorage {
    layout: StorageLayout,
    root: SaveDirectory,
    pool: Arc<FilePool>,
    id: u64,
    read_generation: AtomicU64,
    flush_lock: Mutex<()>,
    /// Bytes written since the last sync started (see [`Self::with_sync_threshold`]).
    dirty_bytes: AtomicU64,
    /// Dirty bytes that trigger a background `fdatasync` (0: never).
    sync_threshold: u64,
    /// Syncs triggered by the threshold.
    background_syncs: AtomicU64,
    /// First writeback failure, reported by every later [`Storage::flush`] on this binding.
    /// Retrying the sync is not enough: after a failed `fsync` some kernels drop the dirty
    /// pages, so a later successful sync would not prove the data reached the disk.
    sync_error: Mutex<Option<io::Error>>,
    #[cfg(test)]
    fail_sync: Mutex<Option<io::Error>>,
}

/// Default for [`FileStorage::with_sync_threshold`]: 128 MiB of unsynced writes.
pub const DEFAULT_SYNC_THRESHOLD: u64 = 128 * 1024 * 1024;

impl FileStorage {
    /// Storage rooted at the caller-selected `root`, bound to a directory handle
    /// on the first filesystem operation. Output paths are relative to that handle.
    #[must_use]
    pub fn new(root: impl Into<PathBuf>, layout: StorageLayout, pool: Arc<FilePool>) -> Self {
        let has_hidden_paths = layout.files().iter().filter(|f| !f.pad).any(|f| {
            f.path
                .components()
                .any(|c| c.as_os_str().as_encoded_bytes().starts_with(b"."))
        });
        let root = SaveDirectory::new(root.into(), has_hidden_paths);
        let id = pool.register();
        Self {
            layout,
            root,
            pool,
            id,
            read_generation: AtomicU64::new(0),
            flush_lock: Mutex::new(()),
            dirty_bytes: AtomicU64::new(0),
            sync_threshold: DEFAULT_SYNC_THRESHOLD,
            background_syncs: AtomicU64::new(0),
            sync_error: Mutex::new(None),
            #[cfg(test)]
            fail_sync: Mutex::new(None),
        }
    }

    /// Sets how many written bytes trigger an incremental `fdatasync` (default
    /// [`DEFAULT_SYNC_THRESHOLD`], 0 disables). Without it the page cache piles up dirty data
    /// during a download and the final flush at completion pays for all of it at once.
    #[must_use]
    pub fn with_sync_threshold(mut self, bytes: u64) -> Self {
        self.sync_threshold = bytes;
        self
    }

    /// Number of syncs the write path started on its own because the threshold was reached.
    #[must_use]
    pub fn background_syncs(&self) -> u64 {
        self.background_syncs.load(Ordering::Relaxed)
    }

    /// Bytes written since the last sync began.
    #[must_use]
    pub fn dirty_bytes(&self) -> u64 {
        self.dirty_bytes.load(Ordering::Relaxed)
    }

    /// Counts `n` written bytes and, when the threshold is crossed, syncs on this (disk)
    /// thread. If a sync is already running, the next write retries: the running one only
    /// covers what was dirty when it started, so the counter keeps growing meanwhile.
    fn note_written(&self, n: u64) {
        if self.sync_threshold == 0 {
            return;
        }
        let total = self.dirty_bytes.fetch_add(n, Ordering::Relaxed) + n;
        if total < self.sync_threshold {
            return;
        }
        let Ok(_sync) = self.flush_lock.try_lock() else {
            return;
        };
        // Bytes written during the sync are counted again by the next round.
        self.dirty_bytes.swap(0, Ordering::Relaxed);
        self.background_syncs.fetch_add(1, Ordering::Relaxed);
        // A successful retry cannot establish that an earlier failed writeback survived.
        let _ = self.sync_storage();
    }

    fn sync_storage(&self) -> io::Result<()> {
        self.pool
            .sync_storage_with(self.id, &self.root, &self.layout, |file| {
                self.sync_file(file)
            })?;
        self.sync_error
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map_or(Ok(()), |error| Err(copy_sync_error(error)))
    }

    fn sync_file(&self, file: &File) -> io::Result<()> {
        #[cfg(test)]
        let injected = self
            .fail_sync
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        #[cfg(not(test))]
        let injected: Option<io::Error> = None;
        let result = injected.map_or_else(|| file.sync_data(), Err);
        let mut failure = self
            .sync_error
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Err(error) = result {
            failure.get_or_insert_with(|| copy_sync_error(&error));
            return Err(error);
        }
        Ok(())
    }

    /// Flushes pending writes, then releases this storage's payload handles and cached
    /// upload data. Later I/O reopens files on demand. Call this off async workers.
    ///
    /// # Errors
    /// If syncing fails, the handles remain available. A writeback error stays latched
    /// until the caller opens a new storage and revalidates the payload.
    pub fn close_files(&mut self) -> io::Result<()> {
        self.flush()?;
        self.pool.close_storage(self.id);
        Ok(())
    }

    fn handle(&self, s: &FileSlice, write: bool) -> io::Result<Arc<OpenFile>> {
        let idx = u32::try_from(s.file).map_err(|_| out_of_range())?;
        let file = self.layout.files().get(s.file).ok_or_else(out_of_range)?;
        self.pool.acquire(self.id, idx, &self.root, file, write)
    }

    fn read_range(
        &self,
        piece: PieceIndex,
        offset: u32,
        len: u32,
        mut record_handle: impl FnMut(&OpenFile),
    ) -> io::Result<Bytes> {
        let slices = self
            .layout
            .slices(piece, offset, len)
            .ok_or_else(out_of_range)?;
        let mut buf = BytesMut::zeroed(len as usize);
        let mut pos = 0usize;
        for s in slices {
            let n = s.len as usize;
            if !s.pad {
                let h = self.handle(&s, false)?;
                record_handle(&h);
                #[cfg(target_os = "linux")]
                h.read_advice
                    .before_read(&h.file, || self.layout.files()[s.file].length);
                read_exact_at(&h.file, &mut buf[pos..pos + n], s.file_offset)?;
            }
            pos += n;
        }
        Ok(buf.freeze())
    }

    fn read_cached(&self, piece: PieceIndex, span: ReadSpan) -> io::Result<CachedRead> {
        let mut files = Vec::new();
        let data = self.read_range(piece, span.start, span.len(), |handle| {
            files.push(handle.state.clone());
        })?;
        Ok(CachedRead::new(span, data, files))
    }
}

impl Drop for FileStorage {
    fn drop(&mut self) {
        // Best effort: only explicit flush or close can report a durability error.
        let _ = self.flush();
        self.pool.close_storage(self.id);
    }
}

/// Merges adjacent chunks bound for the same file into few positional writes.
#[cfg(windows)]
struct Coalescer<'a, 's> {
    st: &'s FileStorage,
    scratch: Vec<u8>,
    /// A single chunk not yet written (written without copying if nothing merges into it).
    one: Option<(FileSlice, &'a [u8])>,
    /// Location of the data accumulated in `scratch` (valid while `scratch` is non-empty).
    many: Option<(FileSlice, u64)>,
}

#[cfg(windows)]
impl<'a, 's> Coalescer<'a, 's> {
    fn new(st: &'s FileStorage) -> Self {
        Self {
            st,
            scratch: Vec::new(),
            one: None,
            many: None,
        }
    }

    fn write_out(&self, slice: &FileSlice, off: u64, data: &[u8]) -> io::Result<()> {
        let h = self.st.handle(slice, true)?;
        let result = write_all_at(&h.file, data, off);
        self.st.pool.mark_dirty(&h);
        result
    }

    fn flush_many(&mut self) -> io::Result<()> {
        if let Some((s, off)) = self.many.take() {
            let r = self.write_out(&s, off, &self.scratch);
            self.scratch.clear();
            r?;
        }
        Ok(())
    }

    fn flush_one(&mut self) -> io::Result<()> {
        if let Some((s, data)) = self.one.take() {
            self.write_out(&s, s.file_offset, data)?;
        }
        Ok(())
    }

    /// `slice.file_offset` is the file offset of `chunk`.
    fn push(&mut self, slice: FileSlice, chunk: &'a [u8]) -> io::Result<()> {
        if let Some((ms, moff)) = self.many {
            let end = moff + self.scratch.len() as u64;
            if ms.file == slice.file && end == slice.file_offset {
                self.scratch.extend_from_slice(chunk);
                if self.scratch.len() >= COALESCE_BYTES {
                    self.flush_many()?;
                }
                return Ok(());
            }
            self.flush_many()?;
        }
        if let Some((os, odata)) = self.one {
            if os.file == slice.file && os.file_offset + odata.len() as u64 == slice.file_offset {
                self.one = None;
                self.scratch.clear();
                self.scratch.extend_from_slice(odata);
                self.scratch.extend_from_slice(chunk);
                self.many = Some((os, os.file_offset));
                if self.scratch.len() >= COALESCE_BYTES {
                    self.flush_many()?;
                }
                return Ok(());
            }
            self.flush_one()?;
        }
        if chunk.len() >= COALESCE_BYTES {
            self.write_out(&slice, slice.file_offset, chunk)
        } else {
            self.one = Some((slice, chunk));
            Ok(())
        }
    }

    fn finish(mut self) -> io::Result<()> {
        self.flush_many()?;
        self.flush_one()
    }
}

impl Storage for FileStorage {
    fn layout(&self) -> &StorageLayout {
        &self.layout
    }

    fn write(&self, piece: PieceIndex, offset: u32, blocks: &[Bytes]) -> io::Result<()> {
        let total = blocks
            .iter()
            .try_fold(0u32, |sum, block| {
                sum.checked_add(block.len().try_into().ok()?)
            })
            .ok_or_else(out_of_range)?;
        let slices = self
            .layout
            .slices(piece, offset, total)
            .ok_or_else(out_of_range)?;
        let _cache_write = if total == 0 {
            None
        } else {
            self.pool
                .read_cache
                .begin_write((self.id, piece), &self.read_generation)
        };
        let mut chunks = BlockCursor::new(blocks);
        #[cfg(windows)]
        let mut co = Coalescer::new(self);
        for slice in slices {
            let len = slice.len as usize;
            if slice.pad {
                chunks.skip(len)?;
                continue;
            }
            #[cfg(unix)]
            {
                let handle = self.handle(&slice, true)?;
                let mut writer = PositionalWriter {
                    file: &handle.file,
                    offset: slice.file_offset,
                    calls: 0,
                };
                let result = writer.write_slice(&mut chunks, len);
                self.pool.mark_dirty(&handle);
                result?;
            }
            #[cfg(windows)]
            {
                let mut remaining = len;
                let mut file_offset = slice.file_offset;
                while remaining != 0 {
                    let chunk = chunks.take(&mut remaining)?;
                    co.push(
                        FileSlice {
                            file_offset,
                            len: chunk.len() as u32,
                            ..slice
                        },
                        chunk,
                    )?;
                    file_offset += chunk.len() as u64;
                }
            }
        }
        #[cfg(windows)]
        co.finish()?;
        self.note_written(u64::from(total));
        Ok(())
    }

    fn read(&self, piece: PieceIndex, offset: u32, len: u32) -> io::Result<Bytes> {
        self.read_range(piece, offset, len, |_| {})
    }

    fn read_blocks(&self, batch: &ReadBatch) -> io::Result<Vec<Bytes>> {
        let piece_len = batch.piece_len(&self.layout)?;
        let piece = batch.piece();
        let read = |span: ReadSpan| self.read(piece, span.start, span.len());
        let cache = &self.pool.read_cache;
        let limit = cache.config.max_bytes;
        if limit == 0 {
            return batch.read_with(read);
        }

        let key = (self.id, piece);
        let (cached, ticket) = cache.get_or_read_ahead(
            key,
            batch.span(),
            &self.read_generation,
            |demand| batch.read_ahead(piece_len, cache.config, demand),
            |span| self.read_cached(piece, span),
        );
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
                let entry = self.read_cached(piece, span)?;
                // The extent is a merged run of requests served from this read.
                entry.note_served(span.len() as usize);
                let data = entry.data.clone();
                candidate = Some(entry);
                return Ok(data);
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
            .read_cache
            .invalidate((self.id, piece), &self.read_generation);
    }

    fn flush(&self) -> io::Result<()> {
        let _sync = self
            .flush_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        self.dirty_bytes.store(0, Ordering::Relaxed);
        self.sync_storage()
    }

    fn create_empty_files(&self) -> io::Result<()> {
        for file in self
            .layout
            .files()
            .iter()
            .filter(|f| !f.pad && f.length == 0)
        {
            match self.root.open_payload(&file.path, 0, Access::Read) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    self.root.open_payload(&file.path, 0, Access::Write)?;
                }
                result => {
                    result?;
                    // Reads tolerate over-long files; an "empty" output must really be empty.
                    self.root.verify_payload(&file.path, 0)?;
                }
            }
        }
        Ok(())
    }

    fn verify_file_lengths(&self) -> io::Result<()> {
        for file in self.layout.files().iter().filter(|f| !f.pad) {
            // Reopen the current output path instead of consulting the handle pool.
            self.root.verify_payload(&file.path, file.length)?;
        }
        Ok(())
    }
}

fn copy_sync_error(error: &io::Error) -> io::Error {
    error.raw_os_error().map_or_else(
        || io::Error::new(error.kind(), error.to_string()),
        io::Error::from_raw_os_error,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::LayoutFile;

    fn pattern(n: usize, seed: u8) -> Vec<u8> {
        (0..n)
            .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
            .collect()
    }

    fn lf(name: &str, length: u64, pad: bool) -> LayoutFile {
        LayoutFile {
            path: name.into(),
            length,
            pad,
        }
    }

    #[test]
    fn one_shot_writeback_failure_stays_visible_after_successful_syncs() {
        for threshold in [0, 1] {
            let temp = tempfile::tempdir().unwrap();
            let storage = FileStorage::new(
                temp.path(),
                StorageLayout::new(vec![lf("payload", 4, false)], 4).unwrap(),
                Arc::new(FilePool::new(1)),
            )
            .with_sync_threshold(threshold);
            *storage.fail_sync.lock().unwrap() = Some(io::Error::other("writeback failed once"));
            storage
                .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
                .unwrap();
            for _ in 0..3 {
                assert_eq!(
                    storage.flush().unwrap_err().to_string(),
                    "writeback failed once"
                );
            }
            assert_eq!(std::fs::read(temp.path().join("payload")).unwrap(), b"data");
        }
    }

    /// Writes the whole payload piece by piece (blocks of `blk` bytes) and reads it back.
    fn round_trip(
        dir: &std::path::Path,
        files: Vec<LayoutFile>,
        piece_len: u32,
        blk: usize,
        pool_cap: usize,
    ) {
        let layout = StorageLayout::new(files.clone(), piece_len).unwrap();
        let total = layout.total_length() as usize;
        let data = pattern(total, 7);
        let st = FileStorage::new(dir, layout, Arc::new(FilePool::new(pool_cap)));
        for p in 0..st.layout().num_pieces() {
            let piece = PieceIndex(p);
            let plen = st.layout().piece_len(piece).unwrap() as usize;
            let start = p as usize * piece_len as usize;
            let blocks: Vec<Bytes> = data[start..start + plen]
                .chunks(blk)
                .map(Bytes::copy_from_slice)
                .collect();
            st.write(piece, 0, &blocks).unwrap();
        }
        st.flush().unwrap();
        for p in 0..st.layout().num_pieces() {
            let piece = PieceIndex(p);
            let plen = st.layout().piece_len(piece).unwrap() as usize;
            let start = p as usize * piece_len as usize;
            let got = st.read_piece(piece).unwrap();
            let mut want = data[start..start + plen].to_vec();
            // Pad bytes read back as zeros regardless of what was "written".
            let mut pos = 0u64;
            for f in st.layout().files() {
                if f.pad {
                    let (a, b) = (
                        pos.max(start as u64),
                        (pos + f.length).min((start + plen) as u64),
                    );
                    if a < b {
                        want[(a as usize - start)..(b as usize - start)].fill(0);
                    }
                }
                pos += f.length;
            }
            assert_eq!(&got[..], &want[..], "piece {p}");
        }
        // Files on disk match, pad files do not exist.
        let mut pos = 0usize;
        for f in &files {
            let path = dir.join(&f.path);
            if f.pad {
                assert!(!path.exists());
            } else if f.length > 0 {
                let on_disk = std::fs::read(&path).unwrap();
                assert_eq!(on_disk, &data[pos..pos + f.length as usize]);
            }
            pos += f.length as usize;
        }
    }

    #[test]
    fn dirty_threshold_triggers_background_sync_and_flush_covers_the_rest() {
        let d = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(vec![lf("f", 10 * 1024, false)], 1024).unwrap();
        let st = FileStorage::new(d.path(), layout, Arc::new(FilePool::new(2)))
            .with_sync_threshold(3 * 1024);
        let block = vec![Bytes::from(vec![1u8; 1024])];
        for p in 0..2 {
            st.write(PieceIndex(p), 0, &block).unwrap();
        }
        assert_eq!(st.background_syncs(), 0);
        assert_eq!(st.dirty_bytes(), 2048);
        st.write(PieceIndex(2), 0, &block).unwrap();
        assert_eq!(st.background_syncs(), 1, "threshold reached");
        assert_eq!(st.dirty_bytes(), 0);
        for p in 3..5 {
            st.write(PieceIndex(p), 0, &block).unwrap();
        }
        assert_eq!(st.background_syncs(), 1);
        assert_eq!(
            st.dirty_bytes(),
            2048,
            "only the tail is left for the final flush"
        );
        st.flush().unwrap();
        assert_eq!(st.dirty_bytes(), 0);
        assert_eq!(st.background_syncs(), 1);
    }

    #[test]
    fn zero_threshold_disables_background_sync() {
        let d = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(vec![lf("f", 4096, false)], 1024).unwrap();
        let st =
            FileStorage::new(d.path(), layout, Arc::new(FilePool::new(2))).with_sync_threshold(0);
        for p in 0..4 {
            st.write(PieceIndex(p), 0, &[Bytes::from(vec![1u8; 1024])])
                .unwrap();
        }
        assert_eq!(st.background_syncs(), 0);
    }

    #[test]
    fn multi_file_round_trip_small() {
        let d = tempfile::tempdir().unwrap();
        // Piece 0 spans a, b, pad and d; last piece is short.
        let files = vec![
            lf("a", 10, false),
            lf("sub/dir/b", 3, false),
            lf(".pad/2", 2, true),
            lf("empty", 0, false),
            lf("d", 40, false),
        ];
        round_trip(d.path(), files, 16, 5, 512);
    }

    #[test]
    fn large_pieces_coalesce_and_tiny_handle_pool() {
        let d = tempfile::tempdir().unwrap();
        let files = vec![
            lf("x/a", 400_000, false),
            lf("x/b", 400_000, false),
            lf("c", 123_457, false),
        ];
        // 600 KiB pieces with 16 KiB blocks; pool of 1 forces constant eviction/reopen.
        round_trip(d.path(), files, 600 * 1024, 16 * 1024, 1);
    }

    #[test]
    fn partial_piece_write_and_errors() {
        let d = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(vec![lf("a", 32, false)], 16).unwrap();
        let st = FileStorage::new(d.path(), layout, Arc::new(FilePool::default()));
        st.write(PieceIndex(1), 4, &[Bytes::from_static(b"hello")])
            .unwrap();
        assert_eq!(&st.read(PieceIndex(1), 4, 5).unwrap()[..], b"hello");
        assert_eq!(
            st.write(PieceIndex(1), 14, &[Bytes::from_static(b"xyz")])
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            st.read(PieceIndex(2), 0, 1).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        // File was created sparse at full length.
        assert_eq!(std::fs::metadata(d.path().join("a")).unwrap().len(), 32);
    }

    #[test]
    fn more_files_than_handles_syncs_only_on_flush() {
        let d = tempfile::tempdir().unwrap();
        let files: Vec<LayoutFile> = (0..300)
            .map(|i| lf(&format!("d{}/f{i}", i % 7), 5_000 + i, false))
            .collect();
        // 300 files through a pool of 8 handles.
        round_trip(d.path(), files, 16 * 1024, 4096, 8);
        let pool = Arc::new(FilePool::new(8));
        let layout = StorageLayout::new(vec![lf("a", 10, false), lf("b", 10, false)], 20).unwrap();
        let st = FileStorage::new(d.path().join("x"), layout, Arc::clone(&pool));
        st.write(PieceIndex(0), 0, &[Bytes::from_static(&[1; 20])])
            .unwrap();
        st.flush().unwrap();
        assert!(pool.open_files() <= 8);
    }

    #[test]
    fn read_of_missing_file_is_not_found() {
        let d = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(vec![lf("a", 32, false)], 16).unwrap();
        let st = FileStorage::new(d.path(), layout, Arc::new(FilePool::default()));
        assert_eq!(
            st.read(PieceIndex(0), 0, 16).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
    }
}

#[cfg(test)]
mod security_tests;
