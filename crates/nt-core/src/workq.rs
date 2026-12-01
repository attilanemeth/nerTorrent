//! Bounded work queue for dedicated blocking workers.

use std::collections::VecDeque;
use std::fmt;
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};

/// A bounded FIFO shared by multiple producers and workers.
///
/// Only the queue state is accessed under the mutex. Workers take ownership of
/// each job before running it. The owner must call [`close`](Self::close) before
/// joining its workers.
pub struct WorkQueue<T> {
    capacity: usize,
    state: Mutex<State<T>>,
    work_available: Condvar,
    space_available: Condvar,
}

struct State<T> {
    jobs: VecDeque<T>,
    closed: bool,
    sleeping_workers: usize,
    // One notification is outstanding until a waiter reacquires the mutex.
    wake_pending: bool,
    waiting_producers: usize,
    #[cfg(test)]
    worker_notifies: usize,
}

impl<T> WorkQueue<T> {
    /// Creates an empty queue. The capacity is clamped to at least one job.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            capacity,
            state: Mutex::new(State {
                jobs: VecDeque::with_capacity(capacity),
                closed: false,
                sleeping_workers: 0,
                wake_pending: false,
                waiting_producers: 0,
                #[cfg(test)]
                worker_notifies: 0,
            }),
            work_available: Condvar::new(),
            space_available: Condvar::new(),
        }
    }

    /// Enqueues a job without waiting for capacity.
    ///
    /// # Errors
    /// Returns the job if the queue is full or closed.
    pub fn try_send(&self, job: T) -> Result<(), T> {
        let mut state = self.lock();
        if state.closed || state.jobs.len() == self.capacity {
            return Err(job);
        }
        self.push(&mut state, job);
        Ok(())
    }

    /// Enqueues a job, waiting for capacity if necessary. For blocking producers.
    ///
    /// # Errors
    /// Returns the job if the queue has closed.
    pub fn send(&self, job: T) -> Result<(), T> {
        let mut state = self.lock();
        if !state.closed && state.jobs.len() == self.capacity {
            state.waiting_producers += 1;
            state = self
                .space_available
                .wait_while(state, |state| {
                    !state.closed && state.jobs.len() == self.capacity
                })
                .unwrap_or_else(PoisonError::into_inner);
            state.waiting_producers -= 1;
        }
        if state.closed {
            return Err(job);
        }
        self.push(&mut state, job);
        Ok(())
    }

    /// Takes the oldest job, sleeping if the queue is open and empty.
    /// Returns `None` once the queue is closed and drained.
    pub fn recv(&self) -> Option<T> {
        let mut state = self.lock();
        while !state.closed && state.jobs.is_empty() {
            state.sleeping_workers += 1;
            state = self
                .work_available
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
            state.sleeping_workers -= 1;
            // Even if another worker took the job, this wake has been consumed.
            state.wake_pending = false;
        }
        let job = state.jobs.pop_front()?;
        if !state.jobs.is_empty() {
            self.wake_worker(&mut state);
        }
        let producer_waiting = state.waiting_producers != 0;
        drop(state);
        if producer_waiting {
            self.space_available.notify_one();
        }
        Some(job)
    }

    /// Number of jobs currently in the queue.
    #[must_use]
    pub fn queued(&self) -> usize {
        self.lock().jobs.len()
    }

    /// Rejects new submissions and unblocks waiters. Workers can drain queued jobs.
    pub fn close(&self) {
        let mut state = self.lock();
        if !state.closed {
            state.closed = true;
            drop(state);
            self.work_available.notify_all();
            self.space_available.notify_all();
        }
    }

    fn lock(&self) -> MutexGuard<'_, State<T>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn push(&self, state: &mut State<T>, job: T) {
        let was_empty = state.jobs.is_empty();
        state.jobs.push_back(job);
        if was_empty {
            self.wake_worker(state);
        }
    }

    fn wake_worker(&self, state: &mut State<T>) {
        if !state.closed && state.sleeping_workers != 0 && !state.wake_pending {
            state.wake_pending = true;
            #[cfg(test)]
            {
                state.worker_notifies += 1;
            }
            self.work_available.notify_one();
        }
    }
}

impl<T> fmt::Debug for WorkQueue<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkQueue")
            .field("capacity", &self.capacity)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests;
