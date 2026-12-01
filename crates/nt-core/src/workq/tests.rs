use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use super::*;

const TIMEOUT: Duration = Duration::from_secs(10);

fn wait_for<T>(queue: &WorkQueue<T>, deadline: Instant, ready: impl Fn(&State<T>) -> bool) {
    while !ready(&queue.lock()) {
        assert!(
            Instant::now() < deadline,
            "queue did not reach expected state"
        );
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn queue_bound_returns_job_and_close_drains() {
    let queue = Arc::new(WorkQueue::new(2));
    queue.try_send(1).unwrap();
    queue.try_send(2).unwrap();
    assert_eq!(queue.queued(), 2);
    assert_eq!(queue.try_send(3), Err(3));

    let (done, result) = mpsc::channel();
    let producer = thread::spawn({
        let queue = Arc::clone(&queue);
        move || done.send(queue.send(4)).unwrap()
    });
    wait_for(&queue, Instant::now() + TIMEOUT, |state| {
        state.waiting_producers == 1
    });

    queue.close();
    assert_eq!(result.recv_timeout(TIMEOUT).unwrap(), Err(4));
    producer.join().unwrap();
    assert_eq!(queue.try_send(5), Err(5));
    assert_eq!(queue.recv(), Some(1));
    assert_eq!(queue.recv(), Some(2));
    assert_eq!(queue.recv(), None);
}

#[test]
fn fifo_per_producer() {
    const JOBS: usize = 64;
    let queue = Arc::new(WorkQueue::new(7));
    let producers: Vec<_> = (0..2)
        .map(|producer| {
            let queue = Arc::clone(&queue);
            thread::spawn(move || {
                for sequence in 0..JOBS {
                    queue.send((producer, sequence)).unwrap();
                }
            })
        })
        .collect();
    let (done, result) = mpsc::channel();
    let consumer = thread::spawn({
        let queue = Arc::clone(&queue);
        move || {
            for _ in 0..2 * JOBS {
                done.send(queue.recv().unwrap()).unwrap();
            }
        }
    });

    let deadline = Instant::now() + TIMEOUT;
    let mut next = [0; 2];
    for _ in 0..2 * JOBS {
        let (producer, sequence) = result
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .unwrap();
        assert_eq!(sequence, next[producer]);
        next[producer] += 1;
    }
    assert_eq!(next, [JOBS; 2]);
    for producer in producers {
        producer.join().unwrap();
    }
    consumer.join().unwrap();
}

#[test]
fn idle_burst_notifies_once_then_workers_hand_off() {
    const WORKERS: usize = 4;
    const BURST: usize = 32;
    let queue = Arc::new(WorkQueue::new(BURST));
    let (done, result) = mpsc::channel();
    let workers: Vec<_> = (0..WORKERS)
        .map(|_| {
            let (queue, done) = (Arc::clone(&queue), done.clone());
            thread::spawn(move || done.send(queue.recv().unwrap()).unwrap())
        })
        .collect();
    let deadline = Instant::now() + TIMEOUT;
    wait_for(&queue, deadline, |state| state.sleeping_workers == WORKERS);
    {
        // Keep all workers from reacquiring the mutex until the producer's burst ends.
        let mut state = queue.lock();
        for job in 0..BURST {
            queue.push(&mut state, job);
        }
        assert_eq!(state.worker_notifies, 1);
    }
    let mut picked_up: Vec<_> = (0..WORKERS)
        .map(|_| {
            result
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap()
        })
        .collect();
    picked_up.sort_unstable();
    assert_eq!(picked_up, (0..WORKERS).collect::<Vec<_>>());
    assert_eq!(queue.queued(), BURST - WORKERS);
    for worker in workers {
        worker.join().unwrap();
    }
}

#[test]
fn randomized_mpmc_bursts_do_not_lose_wakes_or_jobs() {
    for capacity in [1, 7, 64] {
        stress(capacity);
    }
}

fn stress(capacity: usize) {
    const WORKERS: usize = 4;
    const PRODUCERS: usize = 4;
    const ROUNDS: usize = 32;
    const JOBS: usize = 24;
    let queue = Arc::new(WorkQueue::new(capacity));
    let (done, result) = mpsc::channel();
    let workers: Vec<_> = (0..WORKERS)
        .map(|_| {
            let (queue, done) = (Arc::clone(&queue), done.clone());
            thread::spawn(move || {
                while let Some(job) = queue.recv() {
                    if done.send(job).is_err() {
                        return;
                    }
                }
            })
        })
        .collect();
    drop(done);

    let producers: Vec<_> = (0..PRODUCERS)
        .map(|producer| {
            let (start, ready) = mpsc::sync_channel(1);
            let queue = Arc::clone(&queue);
            let handle = thread::spawn(move || {
                let mut rng = (producer + 1) as u32;
                for round in 0..ROUNDS {
                    if ready.recv_timeout(TIMEOUT).is_err() {
                        return;
                    }
                    for sequence in 0..JOBS {
                        // Repeatable jitter around empty and full queue transitions.
                        rng = rng.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                        if rng >> 29 == 0 {
                            thread::sleep(Duration::from_micros(u64::from(rng & 127)));
                        }
                        let job = (round, producer, sequence);
                        if rng & 256 != 0 {
                            queue.send(job).unwrap();
                        } else if let Err(job) = queue.try_send(job) {
                            queue.send(job).unwrap();
                        }
                    }
                }
            });
            (start, handle)
        })
        .collect();

    let deadline = Instant::now() + TIMEOUT;
    for round in 0..ROUNDS {
        wait_for(&queue, deadline, |state| state.sleeping_workers == WORKERS);
        for (start, _) in &producers {
            start.try_send(()).unwrap();
        }
        let mut seen = [[false; JOBS]; PRODUCERS];
        for _ in 0..PRODUCERS * JOBS {
            let (received_round, producer, sequence) = result
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap();
            assert_eq!(received_round, round);
            assert!(!std::mem::replace(&mut seen[producer][sequence], true));
        }
    }
    // All jobs must arrive before shutdown so close's broadcast cannot hide a lost wake.
    queue.close();
    assert_eq!(
        result.recv_timeout(deadline.saturating_duration_since(Instant::now())),
        Err(mpsc::RecvTimeoutError::Disconnected)
    );
    for (_, producer) in producers {
        producer.join().unwrap();
    }
    for worker in workers {
        worker.join().unwrap();
    }
}

#[test]
fn blocked_worker_does_not_starve_later_jobs() {
    const WORKERS: usize = 3;
    const LATER: usize = 40;
    type Job = Box<dyn FnOnce() + Send>;
    let queue: Arc<WorkQueue<Job>> = Arc::new(WorkQueue::new(8));
    let workers: Vec<_> = (0..WORKERS)
        .map(|_| {
            let queue = Arc::clone(&queue);
            thread::spawn(move || {
                while let Some(job) = queue.recv() {
                    job();
                }
            })
        })
        .collect();
    let deadline = Instant::now() + TIMEOUT;
    wait_for(&queue, deadline, |state| state.sleeping_workers == WORKERS);

    let (release, gate) = mpsc::channel::<()>();
    let (started, blocked) = mpsc::channel();
    let first: Job = Box::new(move || {
        started.send(()).unwrap();
        gate.recv_timeout(TIMEOUT).unwrap();
    });
    assert!(queue.try_send(first).is_ok());
    blocked.recv_timeout(TIMEOUT).unwrap();

    // One worker is stuck in job 1. Later jobs, submitted one by one and in bursts,
    // must still be picked up by the remaining workers.
    let (done, finished) = mpsc::channel();
    for job in 0..LATER {
        let done = done.clone();
        let boxed: Job = Box::new(move || done.send(job).unwrap());
        assert!(queue.send(boxed).is_ok());
        if job % 2 == 0 {
            // Let the workers go back to sleep so the next push is an idle wake.
            wait_for(&queue, deadline, |state| {
                state.jobs.is_empty() && state.sleeping_workers == WORKERS - 1
            });
        }
    }
    let mut seen: Vec<_> = (0..LATER)
        .map(|_| {
            finished
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .expect("later job starved behind a blocked worker")
        })
        .collect();
    seen.sort_unstable();
    assert_eq!(seen, (0..LATER).collect::<Vec<_>>());

    release.send(()).unwrap();
    queue.close();
    for worker in workers {
        worker.join().unwrap();
    }
}
