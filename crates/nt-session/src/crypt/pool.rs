use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::thread;

use nt_core::workq::WorkQueue;
use tokio::sync::{Semaphore, oneshot, watch};

type Job = Box<dyn FnOnce() + Send>;
const MAX_WORKERS: usize = 64;

/// Session-wide pool for MSE Diffie-Hellman work. Workers start as concurrent
/// handshakes arrive. The semaphore bounds queued and running jobs together,
/// and each production job carries only bounded handshake buffers.
#[derive(Debug)]
pub struct MsePool {
    slots: usize,
    limit: Arc<Semaphore>,
    queue: Arc<WorkQueue<Job>>,
    // Serializing registration with close prevents a late submission from starting a worker.
    workers: Mutex<Vec<thread::JoinHandle<()>>>,
    // All shutdown callers observe the same join, even if an earlier wait timed out.
    joined: OnceLock<watch::Receiver<bool>>,
}

impl MsePool {
    /// Creates an empty pool. Zero selects one worker.
    ///
    /// # Errors
    /// Returns an invalid-input error if the requested limit exceeds 64.
    pub fn new(slots: usize) -> io::Result<Self> {
        if slots > MAX_WORKERS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("max_concurrent_mse must be at most {MAX_WORKERS}"),
            ));
        }
        let slots = slots.max(1);
        Ok(Self {
            slots,
            limit: Arc::new(Semaphore::new(slots)),
            queue: Arc::new(WorkQueue::new(slots)),
            workers: Mutex::new(Vec::new()),
            joined: OnceLock::new(),
        })
    }

    /// Runs one step with a permit held through the computation. A cancelled
    /// waiter leaves the permit with the job. The worker skips abandoned jobs
    /// before starting and returns the permit even if the computation panics.
    /// Returns `None` if the job could not run to completion.
    pub async fn offload<T: Send + 'static>(
        &self,
        run: impl FnOnce() -> T + Send + 'static,
    ) -> Option<T> {
        let permit = Arc::clone(&self.limit).acquire_owned().await.ok()?;
        let (reply, result) = oneshot::channel();
        self.submit(Box::new(move || {
            if !reply.is_closed() {
                let value = run();
                drop(permit);
                let _ = reply.send(value);
            }
        }))?;
        result.await.ok()
    }

    fn submit(&self, job: Job) -> Option<()> {
        let mut workers = self.workers.lock().unwrap_or_else(PoisonError::into_inner);
        if self.limit.is_closed() {
            return None;
        }
        let started = workers.len();
        let admitted = self.slots - self.limit.available_permits();
        if started < admitted {
            let queue = Arc::clone(&self.queue);
            let spawn = thread::Builder::new()
                .name(format!("nt-mse-{started}"))
                .spawn(move || {
                    while let Some(job) = queue.recv() {
                        let _ = catch_unwind(AssertUnwindSafe(job));
                    }
                });
            match spawn {
                Ok(worker) => workers.push(worker),
                Err(error) => {
                    tracing::warn!(%error, started, "could not start an MSE worker");
                    if started == 0 {
                        return None;
                    }
                }
            }
        }
        self.queue.try_send(job).ok()
    }

    /// Rejects new steps, wakes permit waiters and lets workers drain admitted jobs.
    pub(crate) fn close(&self) {
        let _workers = self.workers.lock().unwrap_or_else(PoisonError::into_inner);
        self.limit.close();
        self.queue.close();
    }

    /// Joins every worker, including its thread-local destructors, after close.
    /// Cancelling a waiter leaves the blocking join running for subsequent waiters.
    pub(crate) async fn wait_stopped(&self) {
        debug_assert!(self.limit.is_closed());
        let mut joined = self
            .joined
            .get_or_init(|| {
                let handles = std::mem::take(
                    &mut *self.workers.lock().unwrap_or_else(PoisonError::into_inner),
                );
                let (done, joined) = watch::channel(handles.is_empty());
                if !handles.is_empty() {
                    tokio::task::spawn_blocking(move || {
                        for worker in handles {
                            let _ = worker.join();
                        }
                        done.send_replace(true);
                    });
                }
                joined
            })
            .clone();
        if joined.wait_for(|&done| done).await.is_err() {
            tracing::warn!("MSE worker join task ended before reporting completion");
        }
    }
}

impl Drop for MsePool {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::{Bytes, BytesMut};
    use nt_core::Id20;
    use nt_wire::mse::{Initiator, Policy};
    use std::collections::HashSet;
    use std::future::{Future, poll_fn};
    use std::sync::mpsc;
    use std::task::Poll;
    use std::time::Duration;
    use tokio::time::timeout;

    const TIMEOUT: Duration = Duration::from_secs(5);

    #[tokio::test]
    async fn concurrent_offloads_use_only_the_configured_workers_and_return_results() {
        const WORKERS: usize = 4;
        const OFFLOADS: usize = 64;
        let pool = MsePool::new(WORKERS).unwrap();
        assert_eq!(pool.workers.lock().unwrap().len(), 0);
        let mut offloads = Vec::new();
        let mut releases = Vec::new();
        let mut starts = Vec::new();
        for index in 0..OFFLOADS {
            // Hold the first work on each thread so the initial burst saturates the pool.
            let gate = (index < WORKERS).then(|| {
                let (started, entered) = oneshot::channel();
                let (release, wait) = mpsc::channel::<()>();
                starts.push(entered);
                releases.push(release);
                (started, wait)
            });
            let mut work = Box::pin(pool.offload(move || {
                if let Some((started, wait)) = gate {
                    let _ = started.send(());
                    let _ = wait.recv_timeout(TIMEOUT);
                }
                let worker = thread::current();
                let mut out = BytesMut::new();
                Initiator::start(
                    Policy::Forced,
                    [0x13; 20],
                    Id20([0x41; 20]),
                    &[],
                    Bytes::new(),
                    Bytes::new(),
                    &mut out,
                )
                .unwrap();
                (index, worker.id(), worker.name().unwrap().to_owned(), out)
            }));
            assert!(poll_fn(|cx| Poll::Ready(work.as_mut().poll(cx).is_pending())).await);
            assert_eq!(pool.workers.lock().unwrap().len(), (index + 1).min(WORKERS));
            offloads.push(work);
        }
        for started in starts {
            timeout(TIMEOUT, started).await.unwrap().unwrap();
        }
        assert_eq!(pool.limit.available_permits(), 0);
        drop(releases);

        let mut ids = HashSet::new();
        let mut names = HashSet::new();
        for (index, offload) in offloads.into_iter().enumerate() {
            let (result, id, name, key) = timeout(TIMEOUT, offload).await.unwrap().unwrap();
            assert_eq!(result, index);
            assert_eq!(key.len(), super::super::DH_KEY_LEN);
            ids.insert(id);
            names.insert(name);
        }
        assert_eq!(ids.len(), WORKERS);
        assert_eq!(names, (0..WORKERS).map(|i| format!("nt-mse-{i}")).collect());
    }

    #[tokio::test]
    async fn panic_releases_the_only_slot_and_the_worker_serves_the_next_job() {
        let pool = MsePool::new(1).unwrap();
        let worker = pool.offload(|| thread::current().id()).await.unwrap();
        let failed: Option<()> = timeout(TIMEOUT, pool.offload(|| panic!("test job")))
            .await
            .unwrap();
        assert_eq!(failed, None);
        assert_eq!(
            timeout(TIMEOUT, pool.offload(|| thread::current().id()))
                .await
                .unwrap(),
            Some(worker)
        );
    }

    #[tokio::test]
    async fn close_between_first_admission_and_submission_prevents_startup() {
        let pool = MsePool::new(1).unwrap();
        // Pause the first offload after its permit acquisition, just before submission.
        let permit = Arc::clone(&pool.limit).acquire_owned().await.unwrap();
        let mut waiting = Box::pin(pool.offload(|| 42));
        assert!(poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx).is_pending())).await);
        pool.close();
        assert!(pool.submit(Box::new(move || drop(permit))).is_none());
        assert_eq!(timeout(TIMEOUT, waiting).await.unwrap(), None);
        assert_eq!(pool.workers.lock().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn shutdown_reaps_only_its_own_workers_while_the_session_is_held() {
        use crate::{Session, SessionConfig, UtpPolicy};
        use std::cell::Cell;
        use tokio::sync::Notify;

        struct ExitGate {
            entered: Arc<Notify>,
            release: mpsc::Receiver<()>,
            // Drops after the destructor returns.
            _exited: oneshot::Sender<()>,
        }

        impl Drop for ExitGate {
            fn drop(&mut self) {
                self.entered.notify_one();
                let _ = self.release.recv_timeout(TIMEOUT);
            }
        }

        thread_local! {
            static ON_EXIT: Cell<Option<ExitGate>> = const { Cell::new(None) };
        }
        let cfg = SessionConfig {
            listen_addr: None,
            utp: UtpPolicy::Disabled,
            enable_trackers: false,
            enable_dht: false,
            enable_portmap: false,
            max_concurrent_mse: 1,
            disk_threads: 1,
            hasher_threads: 1,
            ..SessionConfig::default()
        };
        let first = Session::new(cfg.clone()).await.unwrap();
        let second = Session::new(cfg).await.unwrap();
        let entered = Arc::new(Notify::new());
        let (release, wait) = mpsc::channel();
        let (on_exit, mut exited) = oneshot::channel();
        let gate = ExitGate {
            entered: Arc::clone(&entered),
            release: wait,
            _exited: on_exit,
        };
        first
            .shared
            .mse
            .offload(move || ON_EXIT.set(Some(gate)))
            .await
            .unwrap();
        let other_worker = second
            .shared
            .mse
            .offload(|| thread::current().id())
            .await
            .unwrap();
        tokio::join!(
            async {
                first.shutdown().await;
                assert_eq!(exited.try_recv(), Err(oneshot::error::TryRecvError::Closed));
            },
            async {
                timeout(TIMEOUT, entered.notified()).await.unwrap();
                // Even if the first waiter is cancelled, the next waiter must still
                // observe the outstanding join while the worker is in its TLS destructor.
                for _ in 0..2 {
                    let mut join = Box::pin(first.shared.mse.wait_stopped());
                    assert!(poll_fn(|cx| Poll::Ready(join.as_mut().poll(cx).is_pending())).await);
                }
                release.send(()).unwrap();
            },
        );
        assert_eq!(first.shared.mse.offload(|| 42).await, None);
        first.shutdown().await;
        assert_eq!(
            second.shared.mse.offload(|| thread::current().id()).await,
            Some(other_worker)
        );
        second.shutdown().await;
    }

    #[tokio::test]
    async fn disabled_accepts_plaintext_and_rejects_an_mse_opener_without_a_permit() {
        use crate::EncryptionPolicy;
        use crate::crypt::{SkeyLookup, accept};
        use crate::transport::Transport;
        use crate::utp::UtpStream;
        use nt_wire::Handshake;

        let pool = MsePool::new(1).unwrap();
        let _held = pool.limit.acquire().await.unwrap();
        let lookup: SkeyLookup = Arc::new(|_| panic!("disabled policy looked up a key"));
        let handshake = Handshake {
            reserved: Default::default(),
            info_hash: Id20([1; 20]),
            peer_id: Id20([2; 20]),
        };
        for (input, expected) in [
            (
                Bytes::copy_from_slice(&handshake.to_bytes()),
                Some(handshake),
            ),
            (Bytes::from_static(&[0x55; super::super::DH_KEY_LEN]), None),
        ] {
            let mut stream = Transport::Utp(UtpStream::with_test_input([input]));
            let done = timeout(
                TIMEOUT,
                accept(&mut stream, EncryptionPolicy::Disabled, &pool, &lookup),
            )
            .await
            .expect("disabled policy waited on the pool");
            assert_eq!(done.map(|done| done.remote), expected);
        }
        assert_eq!(pool.workers.lock().unwrap().len(), 0);
    }

    #[test]
    fn limits_bound_resources_before_allocating_the_queue() {
        assert_eq!(MsePool::new(0).unwrap().slots, 1);
        assert_eq!(MsePool::new(MAX_WORKERS).unwrap().slots, MAX_WORKERS);
        assert_eq!(
            MsePool::new(usize::MAX).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[tokio::test]
    async fn cancelling_running_work_holds_the_slot_until_completion() {
        let pool = MsePool::new(1).unwrap();
        let (started, entered) = oneshot::channel();
        let (release, wait) = mpsc::channel::<()>();
        let mut running = Box::pin(pool.offload(move || {
            let _ = started.send(());
            let _ = wait.recv_timeout(TIMEOUT);
        }));
        assert!(poll_fn(|cx| Poll::Ready(running.as_mut().poll(cx).is_pending())).await);
        timeout(TIMEOUT, entered).await.unwrap().unwrap();
        drop(running);
        assert_eq!(pool.limit.available_permits(), 0);

        let mut waiting = Box::pin(pool.offload(|| 0));
        assert!(poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx).is_pending())).await);
        assert_eq!(pool.limit.available_permits(), 0);
        drop(waiting);
        drop(release);
        assert_eq!(
            timeout(TIMEOUT, pool.offload(|| 42)).await.unwrap(),
            Some(42)
        );
    }

    #[tokio::test]
    async fn cancelling_queued_work_skips_it_and_returns_the_slot() {
        let pool = MsePool::new(1).unwrap();
        assert_eq!(pool.offload(|| ()).await, Some(()));
        // Hold the worker just long enough for an admitted job to be cancelled in the FIFO.
        let (started, entered) = oneshot::channel();
        let (release, wait) = mpsc::channel::<()>();
        assert!(
            pool.queue
                .try_send(Box::new(move || {
                    let _ = started.send(());
                    let _ = wait.recv_timeout(TIMEOUT);
                }))
                .is_ok()
        );
        timeout(TIMEOUT, entered).await.unwrap().unwrap();

        let (ran, mut was_run) = oneshot::channel();
        let mut queued = Box::pin(pool.offload(move || ran.send(())));
        assert!(poll_fn(|cx| Poll::Ready(queued.as_mut().poll(cx).is_pending())).await);
        assert_eq!(pool.queue.queued(), 1);
        drop(queued);
        drop(release);
        assert_eq!(
            timeout(TIMEOUT, pool.offload(|| 42)).await.unwrap(),
            Some(42)
        );
        assert_eq!(
            was_run.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        );
    }
}
