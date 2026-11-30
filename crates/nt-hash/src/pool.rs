use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread::JoinHandle;

use bytes::Bytes;
use crossbeam_channel::{Receiver, Sender, bounded};
use nt_metainfo::MAX_PIECE_LENGTH;

use crate::v2::{V2QueueFull, VerificationJob};
use crate::{HashAlgo, HashOutput, Hasher, RustCryptoHasher};

// Admit at least one maximum-size piece with its reference leaf hashes.
const V2_QUEUE_BYTES: usize = MAX_PIECE_LENGTH as usize + 1024 * 1024;

#[derive(Debug)]
struct V2Permit {
    used: Arc<AtomicUsize>,
    bytes: usize,
}

impl Drop for V2Permit {
    fn drop(&mut self) {
        self.used.fetch_sub(self.bytes, Ordering::Release);
    }
}

enum Work {
    Hash(HashJob),
    Verify(VerificationJob, V2Permit),
}

impl Work {
    fn into_hash_error(self) -> PoolFull {
        match self {
            Self::Hash(job) => PoolFull(job),
            _ => unreachable!("only hash jobs are submitted by this method"),
        }
    }

    fn into_v2_error(self) -> V2QueueFull {
        match self {
            Self::Verify(job, _) => V2QueueFull(job),
            _ => unreachable!("only v2 jobs are submitted by this method"),
        }
    }
}

/// Callback invoked on a hasher thread with the result.
pub type HashCallback = Box<dyn FnOnce(HashOutput) + Send + 'static>;

/// A unit of hashing work: the concatenation of `data` under `algo`.
pub struct HashJob {
    /// Chunks (e.g. the blocks of a piece), hashed in order without concatenation.
    pub data: Vec<Bytes>,
    /// Algorithm to use.
    pub algo: HashAlgo,
    /// Called on a pool thread when done. Keep it short (e.g. send into a channel).
    pub on_done: HashCallback,
}

impl fmt::Debug for HashJob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HashJob")
            .field("chunks", &self.data.len())
            .field("algo", &self.algo)
            .finish_non_exhaustive()
    }
}

/// Returned by [`HasherPool::submit`] when the queue is full or the pool is unusable;
/// hands the job back so the caller can retry or apply back-pressure.
#[derive(Debug)]
pub struct PoolFull(pub HashJob);

impl fmt::Display for PoolFull {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("hasher pool queue is full")
    }
}

impl std::error::Error for PoolFull {}

/// Fixed set of `std::thread`s hashing jobs from a bounded queue. Joined on drop
/// (queued jobs are completed first).
#[derive(Debug)]
pub struct HasherPool {
    tx: Option<Sender<Work>>,
    threads: Vec<JoinHandle<()>>,
    v2_queued_bytes: Arc<AtomicUsize>,
}

impl HasherPool {
    /// Pool with the default RustCrypto backend. `threads` and `queue_cap` are clamped to >= 1.
    #[must_use]
    pub fn new(threads: usize, queue_cap: usize) -> Self {
        Self::with_hasher(threads, queue_cap, Arc::new(RustCryptoHasher))
    }

    /// Pool with a custom backend.
    #[must_use]
    pub fn with_hasher(threads: usize, queue_cap: usize, hasher: Arc<dyn Hasher>) -> Self {
        let (tx, rx): (Sender<Work>, Receiver<Work>) = bounded(queue_cap.max(1));
        let threads = (0..threads.max(1))
            .filter_map(|i| {
                let rx = rx.clone();
                let hasher = Arc::clone(&hasher);
                std::thread::Builder::new()
                    .name(format!("nt-hash-{i}"))
                    .spawn(move || {
                        while let Ok(work) = rx.recv() {
                            // A panicking callback must not kill the worker thread.
                            let _ =
                                std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                                    || match work {
                                        Work::Hash(job) => {
                                            let out = hasher.hash_chunks(job.algo, &job.data);
                                            drop(job.data);
                                            (job.on_done)(out);
                                        }
                                        Work::Verify(job, permit) => {
                                            drop(permit);
                                            job.run();
                                        }
                                    },
                                ));
                        }
                    })
                    .ok()
            })
            .collect();
        Self {
            tx: Some(tx),
            threads,
            v2_queued_bytes: Arc::default(),
        }
    }

    /// Non-blocking submit.
    ///
    /// # Errors
    /// [`PoolFull`] (carrying the job back) if the queue is full or no thread could be spawned.
    pub fn submit(&self, job: HashJob) -> Result<(), PoolFull> {
        let Some(tx) = &self.tx else {
            return Err(PoolFull(job));
        };
        if self.threads.is_empty() {
            return Err(PoolFull(job));
        }
        tx.try_send(Work::Hash(job))
            .map_err(|error| error.into_inner().into_hash_error())
    }

    /// Blocking submit; waits for queue space. For use from non-async threads only.
    ///
    /// # Errors
    /// [`PoolFull`] if the pool has no running threads.
    pub fn submit_blocking(&self, job: HashJob) -> Result<(), PoolFull> {
        let Some(tx) = &self.tx else {
            return Err(PoolFull(job));
        };
        if self.threads.is_empty() {
            return Err(PoolFull(job));
        }
        tx.send(Work::Hash(job))
            .map_err(|error| error.into_inner().into_hash_error())
    }

    /// Queues piece and hash-tree verification on the same workers as digest jobs, without blocking.
    /// The queue applies both the job limit and a 257 MiB verification byte budget. Returns
    /// the job if either limit is reached or there are no workers.
    pub fn try_submit_v2(&self, job: VerificationJob) -> Result<(), V2QueueFull> {
        let Some(tx) = &self.tx else {
            return Err(V2QueueFull(job));
        };
        let bytes = job.queued_bytes();
        if self.threads.is_empty()
            || self
                .v2_queued_bytes
                .try_update(Ordering::AcqRel, Ordering::Relaxed, |used| {
                    used.checked_add(bytes)
                        .filter(|&total| total <= V2_QUEUE_BYTES)
                })
                .is_err()
        {
            return Err(V2QueueFull(job));
        }
        let permit = V2Permit {
            used: Arc::clone(&self.v2_queued_bytes),
            bytes,
        };
        tx.try_send(Work::Verify(job, permit))
            .map_err(|error| error.into_inner().into_v2_error())
    }

    /// Number of jobs currently queued.
    #[must_use]
    pub fn queued(&self) -> usize {
        self.tx.as_ref().map_or(0, Sender::len)
    }

    /// Number of worker threads.
    #[must_use]
    pub fn threads(&self) -> usize {
        self.threads.len()
    }
}

impl Drop for HasherPool {
    fn drop(&mut self) {
        self.tx.take();
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Mutex, mpsc};

    use super::*;
    use crate::v2::FileVerifier;
    use crate::{sha1, sha256};
    use nt_core::BLOCK_SIZE;

    fn job(data: &[&'static [u8]], algo: HashAlgo, tx: mpsc::Sender<HashOutput>) -> HashJob {
        HashJob {
            data: data.iter().map(|d| Bytes::from_static(d)).collect(),
            algo,
            on_done: Box::new(move |o| {
                let _ = tx.send(o);
            }),
        }
    }

    #[test]
    fn pool_hashes() {
        let pool = HasherPool::new(2, 8);
        let (tx, rx) = mpsc::channel();
        pool.submit(job(&[b"a", b"bc"], HashAlgo::Sha1, tx.clone()))
            .unwrap();
        pool.submit(job(&[b"abc"], HashAlgo::Sha256, tx)).unwrap();
        let mut got: Vec<_> = rx.iter().take(2).collect();
        got.sort_by_key(|o| o.as_bytes().len());
        assert_eq!(got[0], HashOutput::Sha1(sha1(b"abc")));
        assert_eq!(got[1], HashOutput::Sha256(sha256(b"abc")));
    }

    #[test]
    fn full_queue_returns_job_and_drop_drains() {
        let done = Arc::new(AtomicUsize::new(0));
        let (gate_tx, gate_rx) = mpsc::channel::<()>();
        let gate_rx = Arc::new(Mutex::new(gate_rx));
        let pool = HasherPool::new(1, 1);
        let mk = |done: Arc<AtomicUsize>, gate: Option<Arc<Mutex<mpsc::Receiver<()>>>>| HashJob {
            data: vec![Bytes::from_static(b"x")],
            algo: HashAlgo::Sha1,
            on_done: Box::new(move |_| {
                if let Some(g) = gate {
                    let _ = g.lock().unwrap().recv();
                }
                done.fetch_add(1, Ordering::SeqCst);
            }),
        };
        // First job blocks the only worker; further ones fill the queue until rejected.
        pool.submit(mk(done.clone(), Some(gate_rx))).unwrap();
        let mut accepted = 1;
        let mut rejected = false;
        for _ in 0..1000 {
            if pool.submit(mk(done.clone(), None)).is_err() {
                rejected = true;
                break;
            }
            accepted += 1;
            std::thread::yield_now();
        }
        assert!(rejected);
        gate_tx.send(()).unwrap();
        drop(pool);
        assert_eq!(done.load(Ordering::SeqCst), accepted);
    }

    #[test]
    fn v2_budget_returns_job_and_accepts_retry() {
        let pool = HasherPool::new(1, 1);
        let data = Bytes::from_static(b"data");
        let piece = FileVerifier::new(data.len() as u64, BLOCK_SIZE, Some(sha256(&data)), None)
            .unwrap()
            .piece(0)
            .unwrap();
        let (tx, rx) = mpsc::sync_channel(1);
        let job = VerificationJob::piece(piece, data, None, move |result| {
            tx.send(result).unwrap();
        });

        // Simulate queued payload; the job should be returned before queue admission.
        pool.v2_queued_bytes
            .store(V2_QUEUE_BYTES, Ordering::Relaxed);
        let V2QueueFull(job) = pool.try_submit_v2(job).unwrap_err();
        assert_eq!(pool.queued(), 0);
        assert_eq!(pool.v2_queued_bytes.load(Ordering::Relaxed), V2_QUEUE_BYTES);

        pool.v2_queued_bytes.store(0, Ordering::Relaxed);
        pool.try_submit_v2(job).unwrap();
        assert_eq!(
            rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap(),
            Ok(())
        );
        assert_eq!(pool.v2_queued_bytes.load(Ordering::Relaxed), 0);
    }
}
