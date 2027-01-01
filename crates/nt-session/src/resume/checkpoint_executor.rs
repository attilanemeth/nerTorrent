//! Per-session startup checkpoints, admitted before snapshot capture.
//!
//! Two workers serve small records and two serve large records. Each class admits
//! at most 32 jobs INCLUDING reservations, queued jobs and running jobs.
//! Each worker runs the mandatory payload flush and its record continuation;
//! unrelated verification in the shared disk pool cannot hold all reservations.
//! Capacity waiters hold neither snapshots nor storage. Large flushes and fallbacks
//! cannot occupy the small workers; none of these limits constrain verification.
//!
//! Jobs and admission handles retain only a lane, never the executor or Shared.
//! Closing wakes capacity waiters and drains submitted jobs. Drop only closes:
//! it neither blocks an async worker nor risks joining its own worker. Explicit
//! shutdown joins workers off the runtime; detached workers on Drop still drain
//! and exit when their closed queue is empty.

use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::thread;

use nt_core::workq::WorkQueue;
use nt_storage::StorageLayout;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, watch};

use super::CheckpointError;

pub(crate) const WORKERS_PER_CLASS: usize = 2;
pub(crate) const ADMITTED_PER_CLASS: usize = 32;

#[derive(Clone, Copy, Debug)]
pub(crate) enum Class {
    Small,
    Large,
}

impl Class {
    pub(crate) fn for_layout(layout: &StorageLayout) -> Self {
        // Both metadata walks and record bitfields can dominate preparation.
        if layout.files().len() >= 128 || layout.num_pieces() >= 65_536 {
            Self::Large
        } else {
            Self::Small
        }
    }

    fn index(self) -> usize {
        match self {
            Self::Small => 0,
            Self::Large => 1,
        }
    }
}

type Job = Box<dyn FnOnce() + Send>;
type Joined = Option<Result<(), String>>;

#[derive(Debug)]
struct Lane {
    permits: Arc<Semaphore>,
    queue: WorkQueue<Job>,
}

impl Lane {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            permits: Arc::new(Semaphore::new(ADMITTED_PER_CLASS)),
            queue: WorkQueue::new(ADMITTED_PER_CLASS),
        })
    }

    fn close(&self) {
        self.permits.close();
        self.queue.close();
    }
}

#[derive(Debug)]
pub(crate) struct Executor {
    lanes: [Arc<Lane>; 2],
    workers: Mutex<Vec<thread::JoinHandle<()>>>,
    joined: OnceLock<watch::Receiver<Joined>>,
}

impl Executor {
    pub(crate) fn new() -> io::Result<Self> {
        Self::start(|name, run| thread::Builder::new().name(name).spawn(run))
    }

    fn start(
        mut spawn: impl FnMut(String, Job) -> io::Result<thread::JoinHandle<()>>,
    ) -> io::Result<Self> {
        let lanes = [Lane::new(), Lane::new()];
        let mut workers = Vec::new();
        for (class, lane) in lanes.iter().enumerate() {
            for worker in 0..WORKERS_PER_CLASS {
                let lane = Arc::clone(lane);
                let run = Box::new(move || {
                    while let Some(job) = lane.queue.recv() {
                        if catch_unwind(AssertUnwindSafe(job)).is_err() {
                            tracing::warn!("startup checkpoint continuation panicked");
                        }
                    }
                });
                match spawn(format!("nt-checkpoint-{class}-{worker}"), run) {
                    Ok(worker) => workers.push(worker),
                    Err(error) => {
                        for lane in &lanes {
                            lane.close();
                        }
                        // Construction has not exposed the executor, so no job can
                        // be blocked on payload I/O during partial-spawn cleanup.
                        for worker in workers {
                            if worker.join().is_err() {
                                tracing::warn!("startup checkpoint worker panicked during setup");
                            }
                        }
                        return Err(error);
                    }
                }
            }
        }
        Ok(Self {
            lanes,
            workers: Mutex::new(workers),
            joined: OnceLock::new(),
        })
    }

    pub(crate) fn admission(&self, class: Class) -> Admission {
        Admission(Arc::clone(&self.lanes[class.index()]))
    }

    pub(crate) fn close(&self) {
        for lane in &self.lanes {
            lane.close();
        }
    }

    #[cfg(test)]
    pub(crate) fn stopped_probe(&self) -> impl Fn() -> bool + use<> {
        let lanes = self.lanes.each_ref().map(Arc::downgrade);
        move || lanes.iter().all(|lane| lane.strong_count() == 0)
    }

    /// Idempotent and cancellation-safe: every caller observes the same join.
    /// Call after torrent shutdown; otherwise unsubmitted reservations fail
    /// explicitly when their owner tries to submit to the closed queue.
    pub(crate) async fn wait_stopped(&self) -> io::Result<()> {
        self.close();
        let mut joined = self
            .joined
            .get_or_init(|| {
                let workers = std::mem::take(
                    &mut *self.workers.lock().unwrap_or_else(PoisonError::into_inner),
                );
                let (done, joined) = watch::channel(None);
                tokio::task::spawn_blocking(move || {
                    let mut failed = 0;
                    for worker in workers {
                        failed += usize::from(worker.join().is_err());
                    }
                    done.send_replace(Some(if failed == 0 {
                        Ok(())
                    } else {
                        Err(format!(
                            "{failed} startup checkpoint workers failed to join"
                        ))
                    }));
                });
                joined
            })
            .clone();
        joined
            .wait_for(Option::is_some)
            .await
            .map_err(|_| io::Error::other("startup checkpoint worker join was canceled"))?
            .as_ref()
            .expect("join result")
            .clone()
            .map_err(io::Error::other)
    }
}

impl Drop for Executor {
    fn drop(&mut self) {
        self.close();
        // JoinHandles may be detached here. Workers own only their lane, and a
        // closed queue always drains and exits; even final drop on a worker is safe.
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Admission(Arc<Lane>);

impl Admission {
    pub(crate) fn try_reserve(&self) -> Result<Reservation, TryAcquireError> {
        Arc::clone(&self.0.permits)
            .try_acquire_owned()
            .map(|permit| Reservation {
                lane: Arc::clone(&self.0),
                permit,
            })
    }

    pub(crate) async fn reserve(self) -> io::Result<Reservation> {
        let permit = Arc::clone(&self.0.permits)
            .acquire_owned()
            .await
            .map_err(|_| io::Error::other("startup checkpoint executor closed"))?;
        Ok(Reservation {
            lane: self.0,
            permit,
        })
    }
}

#[derive(Debug)]
pub(crate) struct Reservation {
    lane: Arc<Lane>,
    permit: OwnedSemaphorePermit,
}

impl Reservation {
    pub(crate) fn submit(self, run: impl FnOnce() + Send + 'static) {
        let Self { lane, permit } = self;
        let job: Job = Box::new(move || {
            run();
            drop(permit);
        });
        // A reservation accounts for this job already; only close can reject it.
        // Dropping a rejected closure runs Completion's error callback.
        drop(lane.queue.try_send(job));
    }
}

type Done = Box<dyn FnOnce(Result<(), CheckpointError>) + Send>;

/// A constructed checkpoint must answer even if its job is rejected or unwinds.
pub(crate) struct Completion(Option<Done>);

impl Completion {
    pub(crate) fn new(done: impl FnOnce(Result<(), CheckpointError>) + Send + 'static) -> Self {
        Self(Some(Box::new(done)))
    }

    pub(crate) fn finish(mut self, result: Result<(), CheckpointError>) {
        if let Some(done) = self.0.take() {
            done(result);
        }
    }
}

impl Drop for Completion {
    fn drop(&mut self) {
        if let Some(done) = self.0.take() {
            done(Err(CheckpointError::Record(io::Error::other(
                "startup checkpoint continuation canceled before completion",
            ))));
        }
    }
}

#[cfg(test)]
mod tests;
