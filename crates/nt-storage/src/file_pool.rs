use std::collections::HashMap;
use std::fs::File;
use std::io;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

#[cfg(target_os = "linux")]
use crate::read_advice::ReadAdvice;
use crate::read_batch::ReadCacheConfig;
use crate::read_batch::cache::ReadCache;
use crate::save_directory::{Access, SaveDirectory};
use crate::{LayoutFile, StorageLayout};

/// An open file plus bookkeeping.
#[derive(Debug)]
pub(crate) struct OpenFile {
    pub(crate) file: File,
    pub(crate) state: FileState,
    #[cfg(target_os = "linux")]
    pub(crate) read_advice: ReadAdvice,
    key: Key,
    writable: bool,
}

const DIRTY: u8 = 1;
const EVICTED: u8 = 2;

/// Cache fills track this token without keeping the descriptor open.
#[derive(Clone, Debug, Default)]
pub(crate) struct FileState(Arc<AtomicU8>);

impl FileState {
    pub(crate) fn is_current(&self) -> bool {
        self.0.load(Ordering::Acquire) & EVICTED == 0
    }

    // One atomic orders eviction and write completion. Whichever happens second
    // observes both flags and records the write for the next flush.
    pub(crate) fn evict(&self) -> bool {
        self.0.fetch_or(EVICTED, Ordering::AcqRel) & DIRTY != 0
    }

    fn mark_dirty(&self) -> bool {
        self.0.fetch_or(DIRTY, Ordering::AcqRel) & EVICTED != 0
    }

    fn take_dirty(&self) -> bool {
        self.0.fetch_and(!DIRTY, Ordering::AcqRel) & DIRTY != 0
    }
}

type Key = (u64, u32);

#[derive(Debug)]
struct Entry {
    file: Arc<OpenFile>,
    last_used: u64,
}

#[derive(Debug, Default)]
struct Inner {
    map: HashMap<Key, Entry>,
    /// Evicted handles that may hold unsynced writes, synced (after reopening) by the next
    /// `sync_storage`. Evicting never syncs: with more files than handles that would turn
    /// every piece write into open + fdatasync + close.
    unsynced: HashMap<Key, Unsynced>,
    tick: u64,
}

impl Inner {
    fn record_unsynced(&mut self, file: &OpenFile) {
        self.tick += 1;
        self.unsynced
            .insert(file.key, Unsynced { version: self.tick });
    }
}

#[derive(Clone, Debug)]
struct Unsynced {
    version: u64,
}

/// Global LRU of open file handles, shared by all torrents' [`crate::FileStorage`]s.
///
/// Files are opened read-only for reads and read-write (creating parent directories and
/// extending the file sparsely to its full length) for writes; a read-only handle is
/// transparently reopened read-write when a write needs it. A file longer than its layout
/// entry is an error and its bytes are preserved. Evicting a handle that has
/// unsynced writes is remembered and `fdatasync`ed by the next flush, not at eviction.
#[derive(Debug)]
pub struct FilePool {
    cap: usize,
    next_id: AtomicU64,
    inner: Mutex<Inner>,
    pub(crate) read_cache: ReadCache,
}

/// Default number of cached handles (ARCHITECTURE.md §6).
pub const DEFAULT_MAX_OPEN_FILES: usize = 512;

impl Default for FilePool {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_OPEN_FILES)
    }
}

impl FilePool {
    /// Pool caching at most `cap` handles (min 1).
    #[must_use]
    pub fn new(cap: usize) -> Self {
        Self::with_read_cache(cap, ReadCacheConfig::default())
    }

    /// Sets the handle limit and the upload cache budget shared by this pool's storages.
    #[must_use]
    pub fn with_read_cache(cap: usize, config: ReadCacheConfig) -> Self {
        Self {
            cap: cap.max(1),
            next_id: AtomicU64::new(0),
            inner: Mutex::default(),
            read_cache: ReadCache::new(config),
        }
    }

    /// Payload bytes retained by this pool's shared upload read cache.
    #[must_use]
    pub fn upload_read_cache_bytes(&self) -> usize {
        self.read_cache.bytes()
    }

    /// Number of currently cached handles.
    #[must_use]
    pub fn open_files(&self) -> usize {
        self.lock().map.len()
    }

    pub(crate) fn register(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Gets a handle for `(storage, file)`, opening it if needed.
    pub(crate) fn acquire(
        &self,
        storage: u64,
        file: u32,
        root: &SaveDirectory,
        layout: &LayoutFile,
        write: bool,
    ) -> io::Result<Arc<OpenFile>> {
        let key = (storage, file);
        {
            let mut g = self.lock();
            g.tick += 1;
            let tick = g.tick;
            if let Some(e) = g.map.get_mut(&key)
                && (e.file.writable || !write)
            {
                #[cfg(feature = "bench-counters")]
                crate::bench_counters::record(|c| &mut c.hits);
                e.last_used = tick;
                return Ok(Arc::clone(&e.file));
            }
        }
        #[cfg(feature = "bench-counters")]
        crate::bench_counters::record(|c| &mut c.misses);
        // Open outside the lock (may touch the disk).
        let access = if write { Access::Write } else { Access::Read };
        let opened = Arc::new(OpenFile {
            file: root.open_payload(&layout.path, layout.length, access)?,
            state: FileState::default(),
            #[cfg(target_os = "linux")]
            read_advice: ReadAdvice::default(),
            key,
            writable: write,
        });
        let removed = {
            let mut g = self.lock();
            g.tick += 1;
            let tick = g.tick;
            // Another thread may have raced us; keep a usable existing handle.
            if let Some(e) = g.map.get_mut(&key)
                && (e.file.writable || !write)
            {
                e.last_used = tick;
                return Ok(Arc::clone(&e.file));
            }
            let replaced = g.map.insert(
                key,
                Entry {
                    file: Arc::clone(&opened),
                    last_used: tick,
                },
            );
            let removed = if g.map.len() > self.cap {
                let victim = g
                    .map
                    .iter()
                    .filter(|(k, _)| **k != key)
                    .min_by_key(|(_, e)| e.last_used)
                    .map(|(k, _)| *k);
                victim.and_then(|k| g.map.remove(&k))
            } else {
                replaced
            };
            if let Some(entry) = &removed
                && entry.file.state.evict()
            {
                g.record_unsynced(&entry.file);
            }
            removed
        };
        drop(removed);
        Ok(opened)
    }

    pub(crate) fn mark_dirty(&self, file: &OpenFile) {
        if file.state.mark_dirty() {
            self.lock().record_unsynced(file);
        }
    }

    fn sync_if_dirty(
        &self,
        file: &OpenFile,
        sync: impl FnOnce(&File) -> io::Result<()>,
    ) -> io::Result<()> {
        if file.state.take_dirty()
            && let Err(error) = sync(&file.file)
        {
            self.mark_dirty(file);
            return Err(error);
        }
        Ok(())
    }

    /// `fdatasync`s every file of `storage` written since the last sync: cached handles,
    /// and evicted ones (reopened for the purpose).
    #[cfg(test)]
    fn sync_storage(
        &self,
        storage: u64,
        root: &SaveDirectory,
        layout: &StorageLayout,
    ) -> io::Result<()> {
        self.sync_storage_with(storage, root, layout, File::sync_data)
    }

    pub(crate) fn sync_storage_with(
        &self,
        storage: u64,
        root: &SaveDirectory,
        layout: &StorageLayout,
        sync: impl Fn(&File) -> io::Result<()>,
    ) -> io::Result<()> {
        let (files, evicted): (Vec<Arc<OpenFile>>, Vec<(Key, Unsynced)>) = {
            let g = self.lock();
            let files = g
                .map
                .iter()
                .filter(|(k, _)| k.0 == storage)
                .map(|(_, e)| Arc::clone(&e.file))
                .collect();
            let evicted = g
                .unsynced
                .iter()
                .filter(|(k, _)| k.0 == storage)
                .map(|(k, p)| (*k, p.clone()))
                .collect();
            (files, evicted)
        };
        let mut first_err = None;
        for f in files {
            if let Err(e) = self.sync_if_dirty(&f, &sync) {
                first_err.get_or_insert(e);
            }
        }
        for (k, entry) in evicted {
            let r = layout
                .files()
                .get(k.1 as usize)
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "file index outside layout")
                })
                .and_then(|file| root.open_payload(&file.path, file.length, Access::Sync))
                .and_then(|file| sync(&file));
            match r {
                Ok(()) => {
                    let mut g = self.lock();
                    // A write can complete through an evicted handle while we sync.
                    if g.unsynced
                        .get(&k)
                        .is_some_and(|e| e.version == entry.version)
                    {
                        g.unsynced.remove(&k);
                    }
                }
                Err(e) => {
                    first_err.get_or_insert(e);
                }
            }
        }
        first_err.map_or(Ok(()), Err)
    }

    /// Drops handles and bookkeeping after the caller has attempted to sync.
    pub(crate) fn close_storage(&self, storage: u64) {
        self.read_cache.close_storage(storage);
        let removed: Vec<Entry> = {
            let mut g = self.lock();
            g.unsynced.retain(|k, _| k.0 != storage);
            let keys: Vec<Key> = g.map.keys().filter(|k| k.0 == storage).copied().collect();
            keys.into_iter().filter_map(|k| g.map.remove(&k)).collect()
        };
        drop(removed);
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;

    fn layout() -> StorageLayout {
        StorageLayout::new(
            ["payload", "other"]
                .into_iter()
                .map(|path| LayoutFile {
                    path: path.into(),
                    length: 4,
                    pad: false,
                })
                .collect(),
            4,
        )
        .unwrap()
    }

    #[test]
    fn sync_failure_leaves_open_handle_dirty_for_retry() {
        let dir = tempfile::tempdir().unwrap();
        let root = SaveDirectory::new(dir.path().into(), false);
        let layout = layout();
        let pool = FilePool::new(1);
        let file = pool.acquire(0, 0, &root, &layout.files()[0], true).unwrap();
        pool.mark_dirty(&file);

        let error = pool
            .sync_if_dirty(&file, |_| Err(io::Error::other("injected sync failure")))
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Other);
        let mut retried = false;
        pool.sync_if_dirty(&file, |file| {
            retried = true;
            file.sync_data()
        })
        .unwrap();
        assert!(retried);
    }

    #[test]
    fn write_completed_after_handle_eviction_is_flushed() {
        let dir = tempfile::tempdir().unwrap();
        let root = SaveDirectory::new(dir.path().into(), false);
        let layout = layout();
        let pool = FilePool::new(1);
        let path = dir.path().join("payload");
        let writer = pool.acquire(0, 0, &root, &layout.files()[0], true).unwrap();
        let other = dir.path().join("other");
        std::fs::write(&other, b"next").unwrap();
        pool.acquire(0, 1, &root, &layout.files()[1], false)
            .unwrap();
        pool.sync_storage(0, &root, &layout).unwrap();
        (&writer.file).write_all(b"data").unwrap();
        pool.mark_dirty(&writer);
        drop(writer);
        let moved = dir.path().join("moved");
        std::fs::rename(&path, &moved).unwrap();

        assert_eq!(
            pool.sync_storage(0, &root, &layout).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        std::fs::rename(moved, path).unwrap();
        pool.sync_storage(0, &root, &layout).unwrap();
    }
}
