use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::file_pool::FileState;
use crate::{DEFAULT_MAX_OPEN_FILES, FilePool};

type Key = (u64, usize);

/// Session-wide LRU for handle-bound storage. Only idle, clean descriptors can
/// be evicted. Dirty handles stay cached until synced on their original
/// descriptor. I/O uses a temporary handle when no slot is available or when
/// a write needs to upgrade a read-only handle that is still borrowed.
#[derive(Debug)]
pub struct BoundFilePool {
    pub(super) uploads: Arc<FilePool>,
    capacity: usize,
    state: Mutex<PoolState>,
}

impl BoundFilePool {
    /// Supply a shared upload cache and a budget for bound payload handles.
    /// Zero disables bound handle caching.
    #[must_use]
    pub fn new(max_open_files: usize, uploads: Arc<FilePool>) -> Self {
        Self {
            uploads,
            capacity: max_open_files,
            state: Mutex::default(),
        }
    }

    /// Number of payload handles currently held in the shared cache budget.
    #[must_use]
    pub fn open_files(&self) -> usize {
        self.lock().cached
    }

    fn lock(&self) -> MutexGuard<'_, PoolState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn get(&self, key: Key, write: bool) -> Option<BorrowedHandle<'_>> {
        if self.capacity == 0 {
            return None;
        }
        self.lock()
            .borrow(key, write)
            .map(|handle| BorrowedHandle::new(self, Some(key), handle))
    }

    pub(super) fn insert(&self, key: Key, opened: Handle) -> BorrowedHandle<'_> {
        let opened = Arc::new(opened);
        if self.capacity == 0 {
            return BorrowedHandle::new(self, None, opened);
        }
        let evicted = {
            let mut state = self.lock();
            // Another worker can populate this slot while the file is opening.
            if let Some(existing) = state.borrow(key, opened.writable) {
                return BorrowedHandle::new(self, Some(key), existing);
            }

            let victim = match state.entry(key) {
                // A write can upgrade an idle read-only descriptor. While a
                // reader still uses it, the writer gets a temporary descriptor.
                Some(entry) if entry.is_evictable() => Some(key),
                Some(_) => return BorrowedHandle::new(self, None, opened),
                None if state.cached < self.capacity => None,
                None => {
                    let Some((_, &oldest)) = state.idle.first_key_value() else {
                        return BorrowedHandle::new(self, None, opened);
                    };
                    Some(oldest)
                }
            };

            let evicted = victim.map(|victim| state.evict(victim));
            state.insert(key, Arc::clone(&opened));
            evicted
        };
        drop(evicted);
        BorrowedHandle::new(self, Some(key), opened)
    }

    // The token covers this storage's upload reads until its next eviction.
    // Invalidating it is constant time even when the upload cache has many pieces.
    pub(super) fn read_state(&self, storage: u64) -> Option<FileState> {
        if self.capacity == 0 {
            return None;
        }
        let mut state = self.lock();
        if state.cached == self.capacity
            && state.idle.is_empty()
            && !state
                .storages
                .get(&storage)
                .is_some_and(|storage| !storage.entries.is_empty())
        {
            return None;
        }
        Some(
            state
                .storages
                .entry(storage)
                .or_default()
                .read_state
                .get_or_insert_with(FileState::default)
                .clone(),
        )
    }

    pub(super) fn dirty(&self, storage: u64) -> Vec<(usize, BorrowedHandle<'_>)> {
        let mut state = self.lock();
        let Some(handles) = state.storages.get_mut(&storage) else {
            return Vec::new();
        };
        handles
            .entries
            .iter_mut()
            .filter(|(_, entry)| entry.handle.dirty.load(Ordering::Acquire))
            .map(|(&index, entry)| {
                // Keep the descriptor pinned even while sync clears its dirty flag.
                entry.borrowers += 1;
                let handle =
                    BorrowedHandle::new(self, Some((storage, index)), entry.handle.clone());
                (index, handle)
            })
            .collect()
    }

    /// Closes this storage's idle, clean descriptors, as an eviction would. Borrowed or
    /// dirty ones stay cached, so this is safe while operations are in flight (unlike
    /// [`Self::close_storage`], which expects the storage to be quiet).
    pub(super) fn close_idle(&self, storage: u64) {
        let closed: Vec<Entry> = {
            let mut state = self.lock();
            let keys: Vec<Key> = state
                .idle
                .values()
                .filter(|key| key.0 == storage)
                .copied()
                .collect();
            keys.into_iter().map(|key| state.evict(key)).collect()
        };
        drop(closed);
    }

    pub(super) fn close_storage(&self, storage: u64) {
        let removed = {
            let mut state = self.lock();
            let Some(handles) = state.storages.remove(&storage) else {
                return;
            };
            state.cached -= handles.entries.len();
            for entry in handles.entries.values() {
                state.idle.remove(&entry.last_used);
            }
            handles
        };
        drop(removed);
    }
}

impl Default for BoundFilePool {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_OPEN_FILES, Arc::new(FilePool::default()))
    }
}

#[derive(Debug)]
pub(super) struct Handle {
    pub(super) file: File,
    pub(super) writable: bool,
    pub(super) dirty: AtomicBool,
    #[cfg(target_os = "linux")]
    pub(super) read_advice: crate::read_advice::ReadAdvice,
}

/// A cached descriptor cannot leave the pool while any operation borrows it.
pub(super) struct BorrowedHandle<'a> {
    pool: &'a BoundFilePool,
    key: Option<Key>,
    handle: Arc<Handle>,
}

impl<'a> BorrowedHandle<'a> {
    fn new(pool: &'a BoundFilePool, key: Option<Key>, handle: Arc<Handle>) -> Self {
        Self { pool, key, handle }
    }

    pub(super) fn is_cached(&self) -> bool {
        self.key.is_some()
    }
}

impl Deref for BorrowedHandle<'_> {
    type Target = Handle;

    fn deref(&self) -> &Self::Target {
        &self.handle
    }
}

impl Drop for BorrowedHandle<'_> {
    fn drop(&mut self) {
        if let Some(key) = self.key {
            self.pool.lock().release(key);
        }
    }
}

#[derive(Debug)]
struct Entry {
    handle: Arc<Handle>,
    last_used: u64,
    borrowers: usize,
}

impl Entry {
    fn is_evictable(&self) -> bool {
        self.borrowers == 0 && !self.handle.dirty.load(Ordering::Acquire)
    }
}

#[derive(Debug, Default)]
struct StorageHandles {
    entries: HashMap<usize, Entry>,
    read_state: Option<FileState>,
}

#[derive(Debug, Default)]
struct PoolState {
    storages: HashMap<u64, StorageHandles>,
    // Only idle, clean entries are indexed. Acquisition and the last release
    // each change at most one LRU position, regardless of the storage count.
    idle: BTreeMap<u64, Key>,
    cached: usize,
    tick: u64,
}

impl PoolState {
    fn entry(&self, (storage, index): Key) -> Option<&Entry> {
        self.storages.get(&storage)?.entries.get(&index)
    }

    fn borrow(&mut self, (storage, index): Key, write: bool) -> Option<Arc<Handle>> {
        let entry = self.storages.get_mut(&storage)?.entries.get_mut(&index)?;
        if write && !entry.handle.writable {
            return None;
        }
        if entry.is_evictable() {
            self.idle.remove(&entry.last_used);
        }
        self.tick += 1;
        entry.last_used = self.tick;
        entry.borrowers += 1;
        Some(Arc::clone(&entry.handle))
    }

    fn release(&mut self, key @ (storage, index): Key) {
        let entry = self
            .storages
            .get_mut(&storage)
            .and_then(|handles| handles.entries.get_mut(&index))
            .expect("a borrowed handle is retained until its last release");
        entry.borrowers -= 1;
        if entry.is_evictable() {
            self.idle.insert(entry.last_used, key);
        }
    }

    fn evict(&mut self, (storage, index): Key) -> Entry {
        let handles = self
            .storages
            .get_mut(&storage)
            .expect("the victim storage is cached");
        let victim = handles
            .entries
            .remove(&index)
            .expect("the victim is cached");
        debug_assert!(victim.is_evictable());
        self.idle.remove(&victim.last_used);
        if let Some(read_state) = handles.read_state.take() {
            read_state.evict();
        }
        self.cached -= 1;
        victim
    }

    fn insert(&mut self, (storage, index): Key, handle: Arc<Handle>) {
        self.tick += 1;
        self.storages.entry(storage).or_default().entries.insert(
            index,
            Entry {
                handle,
                last_used: self.tick,
                borrowers: 1,
            },
        );
        self.cached += 1;
    }
}

#[cfg(test)]
#[path = "pool_tests.rs"]
mod tests;
