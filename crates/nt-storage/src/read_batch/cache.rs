use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use bytes::Bytes;
use nt_core::PieceIndex;

use super::{ReadCacheConfig, ReadSpan};
use crate::file_pool::FileState;

type Key = (u64, PieceIndex);
/// A cached window: its piece and start offset. Windows of a piece never overlap.
type Slot = (u64, PieceIndex, u32);
type Flight = Arc<OnceLock<Option<Arc<CachedRead>>>>;

/// Most windows cached per piece, so that one piece cannot fill the cache with
/// small scattered windows.
const MAX_WINDOWS_PER_PIECE: usize = 8;
/// Most windows cached in total, bounding the bookkeeping for tiny requests.
const MAX_WINDOWS: usize = 4096;

/// The file pool owns the cache. The mutex protects only the LRU and write bookkeeping;
/// pread, pwrite and file handle operations always happen after releasing it.
pub(crate) struct ReadCache {
    pub(crate) config: ReadCacheConfig,
    state: Mutex<State>,
}

impl fmt::Debug for ReadCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadCache")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

pub(crate) struct CachedRead {
    pub(crate) span: ReadSpan,
    pub(crate) data: Bytes,
    pub(crate) files: Vec<FileState>,
    /// Demand history shared by the cached windows of a piece.
    demand: Arc<Demand>,
}

/// Bytes read from disk and bytes served to peers for one piece while any window of
/// it stays cached. It bounds how far a read-ahead window may grow.
#[derive(Debug, Default)]
pub(crate) struct Demand {
    read: AtomicU64,
    served: AtomicU64,
}

impl Demand {
    pub(crate) fn read(&self) -> u64 {
        self.read.load(Ordering::Relaxed)
    }

    pub(crate) fn served(&self) -> u64 {
        self.served.load(Ordering::Relaxed)
    }
}

impl CachedRead {
    pub(crate) fn new(span: ReadSpan, data: Bytes, files: Vec<FileState>) -> Self {
        Self {
            demand: Arc::new(Demand {
                read: AtomicU64::new(u64::from(span.len())),
                served: AtomicU64::new(0),
            }),
            span,
            data,
            files,
        }
    }

    fn is_current(&self) -> bool {
        self.files.iter().all(FileState::is_current)
    }

    /// Records bytes served to peers from this window.
    pub(crate) fn note_served(&self, bytes: usize) {
        self.demand
            .served
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }
}

struct Entry {
    read: Arc<CachedRead>,
    last_used: u64,
}

#[derive(Default)]
struct State {
    reads: BTreeMap<Slot, Entry>,
    lru: BTreeMap<u64, Slot>,
    used: usize,
    tick: u64,
    writers: HashMap<Key, usize>,
    flights: HashMap<Key, Flight>,
}

fn slot((storage, piece): Key, start: u32) -> Slot {
    (storage, piece, start)
}

impl State {
    fn windows(&self, key: Key) -> impl DoubleEndedIterator<Item = (&Slot, &Entry)> {
        self.reads.range(slot(key, 0)..=slot(key, u32::MAX))
    }

    /// The window containing `offset`, if any.
    fn window_at(&self, key: Key, offset: u32) -> Option<Slot> {
        self.reads
            .range(slot(key, 0)..=slot(key, offset))
            .next_back()
            .filter(|(_, entry)| entry.read.span.end > offset)
            .map(|(&slot, _)| slot)
    }

    fn demand(&self, key: Key) -> Option<Arc<Demand>> {
        self.windows(key)
            .next()
            .map(|(_, entry)| Arc::clone(&entry.read.demand))
    }

    /// The current window containing the start of `requested`, marked as recently used.
    fn touch(&mut self, key: Key, requested: ReadSpan) -> Option<Arc<CachedRead>> {
        let slot = self.window_at(key, requested.start)?;
        let entry = self.reads.get_mut(&slot)?;
        if !entry.read.is_current() {
            self.remove(slot);
            return None;
        }
        if entry.last_used != self.tick {
            self.lru.remove(&entry.last_used);
            self.tick += 1;
            entry.last_used = self.tick;
            self.lru.insert(entry.last_used, slot);
        }
        Some(Arc::clone(&entry.read))
    }

    fn remove(&mut self, slot: Slot) {
        if let Some(entry) = self.reads.remove(&slot) {
            self.lru.remove(&entry.last_used);
            self.used -= entry.read.data.len();
        }
    }

    fn remove_piece(&mut self, key: Key) {
        let slots: Vec<_> = self.windows(key).map(|(&slot, _)| slot).collect();
        for slot in slots {
            self.remove(slot);
        }
    }

    /// Wraps a finished read for sharing. It joins the demand history of the piece's
    /// cached windows so that their growth credit survives window replacement.
    fn adopt(&self, key: Key, mut read: CachedRead) -> Arc<CachedRead> {
        if let Some(demand) = self.demand(key)
            && !Arc::ptr_eq(&demand, &read.demand)
        {
            demand.read.fetch_add(read.demand.read(), Ordering::Relaxed);
            demand
                .served
                .fetch_add(read.demand.served(), Ordering::Relaxed);
            read.demand = demand;
        }
        Arc::new(read)
    }

    fn insert(&mut self, key: Key, read: Arc<CachedRead>, limit: usize) {
        let span = read.span;
        if read.data.is_empty() || read.data.len() > limit || !read.is_current() {
            return;
        }
        if let Some(existing) = self.window_at(key, span.start)
            && let Some(entry) = self.reads.get(&existing)
            && entry.read.span.covers(span)
            && entry.read.is_current()
        {
            return;
        }
        // Keep the windows of a piece disjoint, and their number bounded.
        let overlapping: Vec<_> = self
            .windows(key)
            .filter(|(_, entry)| {
                entry.read.span.start < span.end && entry.read.span.end > span.start
            })
            .map(|(&slot, _)| slot)
            .collect();
        for slot in overlapping {
            self.remove(slot);
        }
        if self.windows(key).count() >= MAX_WINDOWS_PER_PIECE
            && let Some(oldest) = self
                .windows(key)
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(&slot, _)| slot)
        {
            self.remove(oldest);
        }
        while self.used > limit - read.data.len() || self.reads.len() >= MAX_WINDOWS {
            let Some((_, &victim)) = self.lru.first_key_value() else {
                return;
            };
            self.remove(victim);
        }
        self.used += read.data.len();
        self.tick += 1;
        let slot = slot(key, span.start);
        self.lru.insert(self.tick, slot);
        self.reads.insert(
            slot,
            Entry {
                read,
                last_used: self.tick,
            },
        );
    }

    fn remove_flight(&mut self, key: Key, flight: &Flight) -> bool {
        if self
            .flights
            .get(&key)
            .is_some_and(|active| Arc::ptr_eq(active, flight))
        {
            self.flights.remove(&key);
            true
        } else {
            false
        }
    }
}

#[derive(Default)]
struct Lookup {
    cached: Option<Arc<CachedRead>>,
    ticket: Option<u64>,
    flight: Option<(Flight, ReadSpan)>,
}

impl ReadCache {
    pub(crate) fn new(config: ReadCacheConfig) -> Self {
        Self {
            config,
            state: Mutex::default(),
        }
    }

    pub(crate) fn bytes(&self) -> usize {
        self.lock().used
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn lookup(
        &self,
        key: Key,
        requested: ReadSpan,
        generation: &AtomicU64,
        plan: impl FnOnce(Option<&Demand>) -> Option<ReadSpan>,
    ) -> Lookup {
        let mut state = self.lock();
        if state.writers.contains_key(&key) {
            return Lookup::default();
        }
        let cached = state.touch(key, requested);
        let flight = if cached
            .as_ref()
            .is_some_and(|read| read.span.covers(requested))
        {
            None
        } else {
            plan(state.demand(key).as_deref())
                .map(|span| (Arc::clone(state.flights.entry(key).or_default()), span))
        };
        Lookup {
            cached,
            ticket: Some(generation.load(Ordering::Relaxed)),
            flight,
        }
    }

    /// Returns the cached window containing the start of `requested`. On a miss, `plan`
    /// may choose a read-ahead window from the piece's demand history, and `load` reads
    /// it once for all concurrent misses of the piece.
    pub(crate) fn get_or_read_ahead(
        &self,
        key: Key,
        requested: ReadSpan,
        generation: &AtomicU64,
        plan: impl FnOnce(Option<&Demand>) -> Option<ReadSpan>,
        load: impl FnOnce(ReadSpan) -> io::Result<CachedRead>,
    ) -> (Option<Arc<CachedRead>>, Option<u64>) {
        let Lookup {
            cached,
            ticket,
            flight,
        } = self.lookup(key, requested, generation, plan);
        let (Some((flight, span)), Some(ticket)) = (flight, ticket) else {
            return (cached, ticket);
        };

        // Disk workers wait on this piece only. A speculative miss is shared even on
        // failure, then each caller can fall back to its own requested ranges.
        let mut loaded = false;
        let read = flight.get_or_init(|| {
            loaded = true;
            let mut guard = FlightGuard {
                cache: self,
                key,
                flight: &flight,
                finished: false,
            };
            let read = load(span).ok();
            let mut state = self.lock();
            let read = read.map(|read| state.adopt(key, read));
            if state.remove_flight(key, &flight)
                && generation.load(Ordering::Relaxed) == ticket
                && let Some(read) = &read
            {
                state.insert(key, Arc::clone(read), self.config.max_bytes);
            }
            guard.finished = true;
            read
        });
        // The worker that read from a descriptor may finish its read after eviction.
        // Other workers must check the descriptor before using its result.
        let shared = read.as_ref().filter(|read| loaded || read.is_current());
        (
            shared
                .cloned()
                .or_else(|| cached.filter(|read| read.is_current())),
            Some(ticket),
        )
    }

    pub(crate) fn insert(&self, key: Key, read: CachedRead, generation: &AtomicU64, ticket: u64) {
        let mut state = self.lock();
        if generation.load(Ordering::Relaxed) == ticket {
            let read = state.adopt(key, read);
            state.insert(key, read, self.config.max_bytes);
        }
    }

    pub(crate) fn invalidate(&self, key: Key, generation: &AtomicU64) {
        if self.config.max_bytes != 0 {
            let mut state = self.lock();
            generation.fetch_add(1, Ordering::Relaxed);
            state.remove_piece(key);
            state.flights.remove(&key);
        }
    }

    pub(crate) fn close_storage(&self, id: u64) {
        if self.config.max_bytes != 0 {
            let mut state = self.lock();
            state.flights.retain(|&(storage, _), _| storage != id);
            let State {
                reads, lru, used, ..
            } = &mut *state;
            reads.retain(|&(storage, _, _), entry| {
                if storage == id {
                    lru.remove(&entry.last_used);
                    *used -= entry.read.data.len();
                    false
                } else {
                    true
                }
            });
        }
    }

    pub(crate) fn begin_write(&self, key: Key, generation: &AtomicU64) -> Option<WriteGuard<'_>> {
        if self.config.max_bytes == 0 {
            return None;
        }
        let mut state = self.lock();
        generation.fetch_add(1, Ordering::Relaxed);
        state.remove_piece(key);
        state.flights.remove(&key);
        *state.writers.entry(key).or_default() += 1;
        Some(WriteGuard { cache: self, key })
    }
}

/// Removes a flight whose initializer unwound, allowing later jobs to start a fresh one.
struct FlightGuard<'a> {
    cache: &'a ReadCache,
    key: Key,
    flight: &'a Flight,
    finished: bool,
}

impl Drop for FlightGuard<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.cache.lock().remove_flight(self.key, self.flight);
        }
    }
}

/// The storage generation rejects reads started before invalidation, and active writers
/// prevent reads started during a write from publishing a cache entry. Failed writes
/// also release their guard because they may have modified only part of the piece.
pub(crate) struct WriteGuard<'a> {
    cache: &'a ReadCache,
    key: Key,
}

impl Drop for WriteGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.cache.lock();
        if let std::collections::hash_map::Entry::Occupied(mut entry) =
            state.writers.entry(self.key)
        {
            *entry.get_mut() -= 1;
            if *entry.get() == 0 {
                entry.remove();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    use proptest::prelude::*;

    use super::*;

    fn read(len: u32) -> CachedRead {
        CachedRead::new(
            ReadSpan { start: 0, end: len },
            Bytes::from(vec![0; len as usize]),
            Vec::new(),
        )
    }

    #[test]
    fn concurrent_cold_misses_share_one_read_and_buffer() {
        let cache = ReadCache::new(ReadCacheConfig::default());
        let generation = AtomicU64::new(0);
        let reads = AtomicU64::new(0);
        let key = (0, PieceIndex(0));
        let timeout = Duration::from_secs(5);
        let (started, wait_started) = mpsc::channel();
        let (release, wait_release) = mpsc::channel();

        std::thread::scope(|scope| {
            let cache = &cache;
            let generation = &generation;
            let reads = &reads;
            let leader = scope.spawn(move || {
                let requested = ReadSpan { start: 0, end: 1 };
                cache
                    .get_or_read_ahead(
                        key,
                        requested,
                        generation,
                        |_| {
                            Some(ReadSpan {
                                start: 0,
                                end: 256 * 1024,
                            })
                        },
                        |_| {
                            reads.fetch_add(1, Ordering::Relaxed);
                            started.send(()).unwrap();
                            wait_release.recv_timeout(timeout).unwrap();
                            Ok(read(256 * 1024))
                        },
                    )
                    .0
                    .unwrap()
            });
            wait_started.recv_timeout(timeout).unwrap();
            let followers: Vec<_> = (1..4)
                .map(|offset| {
                    scope.spawn(move || {
                        let requested = ReadSpan {
                            start: offset,
                            end: offset + 1,
                        };
                        cache
                            .get_or_read_ahead(
                                key,
                                requested,
                                generation,
                                |_| {
                                    Some(ReadSpan {
                                        start: 0,
                                        end: 256 * 1024,
                                    })
                                },
                                |_| {
                                    reads.fetch_add(1, Ordering::Relaxed);
                                    Ok(read(256 * 1024))
                                },
                            )
                            .0
                            .unwrap()
                    })
                })
                .collect();
            let deadline = Instant::now() + timeout;
            // Hold the read until all four workers have joined the flight.
            while Arc::strong_count(&cache.lock().flights[&key]) < 5 {
                assert!(
                    Instant::now() < deadline,
                    "followers did not join the in-flight read"
                );
                std::thread::yield_now();
            }
            release.send(()).unwrap();
            let result = leader.join().unwrap();
            for follower in followers {
                assert!(Arc::ptr_eq(&result, &follower.join().unwrap()));
            }
        });
        assert_eq!(reads.load(Ordering::Relaxed), 1);
        assert!(cache.lock().flights.is_empty());
    }

    #[test]
    fn invalidation_and_writes_prevent_in_flight_cache_fills() {
        let cache = ReadCache::new(ReadCacheConfig::default());
        let generation = AtomicU64::new(0);
        let key = (0, PieceIndex(0));
        let lookup = || cache.lookup(key, ReadSpan { start: 0, end: 10 }, &generation, |_| None);
        let before_write = lookup().ticket;
        let writer = cache.begin_write(key, &generation);
        let second_writer = cache.begin_write(key, &generation);
        assert_eq!(lookup().ticket, None);
        drop(writer);
        assert_eq!(lookup().ticket, None);
        drop(second_writer);
        if let Some(ticket) = before_write {
            cache.insert(key, read(10), &generation, ticket);
        }
        let before_invalidation = lookup();
        assert!(before_invalidation.cached.is_none());
        cache.invalidate(key, &generation);
        if let Some(ticket) = before_invalidation.ticket {
            cache.insert(key, read(10), &generation, ticket);
        }
        let current = lookup();
        assert!(current.cached.is_none());
        if let Some(ticket) = current.ticket {
            cache.insert(key, read(10), &generation, ticket);
        }
        assert!(lookup().cached.is_some());
    }

    proptest! {
        #[test]
        fn retained_payload_never_exceeds_the_byte_limit(
            max_bytes in 0usize..512,
            operations in prop::collection::vec(
                (0u8..5, 0usize..3, 0u32..4, 0u32..400, 0u32..300),
                0..150,
            ),
        ) {
            let cache = ReadCache::new(ReadCacheConfig { max_bytes, read_ahead: true });
            let generations = [const { AtomicU64::new(0) }; 3];
            for (action, storage, piece, start, len) in operations {
                let key = (storage as u64, PieceIndex(piece));
                let generation = &generations[storage];
                let span = ReadSpan { start, end: start + len };
                let lookup = || cache.lookup(key, span, generation, |_| None);
                match action {
                    0 | 1 => {
                        if let Some(ticket) = lookup().ticket {
                            let data = Bytes::from(vec![0; len as usize]);
                            cache.insert(key, CachedRead::new(span, data, Vec::new()), generation, ticket);
                        }
                    }
                    2 => { lookup(); }
                    3 => cache.invalidate(key, generation),
                    _ => cache.close_storage(key.0),
                }
                let state = cache.lock();
                let actual = state.reads.values().map(|entry| entry.read.data.len()).sum::<usize>();
                prop_assert_eq!(state.used, actual);
                prop_assert!(state.used <= max_bytes);
                prop_assert_eq!(state.reads.len(), state.lru.len());
                prop_assert!(state.reads.len() <= MAX_WINDOWS);
                // Windows of a piece are keyed by their start, disjoint and bounded in number.
                for storage in 0..3u64 {
                    for piece in 0..4 {
                        let windows: Vec<_> = state
                            .windows((storage, PieceIndex(piece)))
                            .map(|(slot, entry)| (slot.2, entry.read.span))
                            .collect();
                        prop_assert!(windows.len() <= MAX_WINDOWS_PER_PIECE);
                        for (start, span) in &windows {
                            prop_assert_eq!(*start, span.start);
                        }
                        for pair in windows.windows(2) {
                            prop_assert!(pair[0].1.end <= pair[1].1.start);
                        }
                    }
                }
            }
        }
    }
}
