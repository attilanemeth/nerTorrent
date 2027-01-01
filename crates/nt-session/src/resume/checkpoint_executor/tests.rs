use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Condvar, mpsc};
use std::time::Duration;
use tokio::sync::oneshot;

const TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Gate {
    open: Mutex<bool>,
    changed: Condvar,
}

impl Gate {
    fn wait(&self) {
        let _guard = self
            .changed
            .wait_while(self.open.lock().unwrap(), |open| !*open)
            .unwrap();
    }

    fn open(&self) {
        *self.open.lock().unwrap() = true;
        self.changed.notify_all();
    }
}

struct OpenOnDrop(Arc<Gate>);

impl Drop for OpenOnDrop {
    fn drop(&mut self) {
        self.0.open();
    }
}

#[tokio::test]
async fn bounded_large_queue_cannot_occupy_small_workers_or_block_runtime() {
    let executor = Executor::new().unwrap();
    let large = executor.admission(Class::Large);
    let gate = Arc::new(Gate::default());
    let _release = OpenOnDrop(Arc::clone(&gate));
    let running = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let finished = Arc::new(AtomicUsize::new(0));
    let (started, starts) = mpsc::channel();
    for _ in 0..ADMITTED_PER_CLASS {
        let (gate, running, peak, finished, started) = (
            Arc::clone(&gate),
            Arc::clone(&running),
            Arc::clone(&peak),
            Arc::clone(&finished),
            started.clone(),
        );
        large.try_reserve().unwrap().submit(move || {
            let active = running.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(active, Ordering::SeqCst);
            started.send(()).unwrap();
            gate.wait();
            running.fetch_sub(1, Ordering::SeqCst);
            finished.fetch_add(1, Ordering::SeqCst);
        });
    }
    for _ in 0..WORKERS_PER_CLASS {
        starts.recv_timeout(TIMEOUT).unwrap();
    }
    assert!(matches!(
        large.try_reserve(),
        Err(TryAcquireError::NoPermits)
    ));
    let mut waiting = Box::pin(large.reserve());
    tokio::select! {
        result = &mut waiting => panic!("saturated admission unexpectedly completed: {result:?}"),
        () = tokio::task::yield_now() => {}
    }
    let (done, reply) = oneshot::channel();
    executor
        .admission(Class::Small)
        .try_reserve()
        .unwrap()
        .submit(move || {
            done.send(()).unwrap();
        });
    tokio::time::timeout(TIMEOUT, reply).await.unwrap().unwrap();
    assert_eq!(finished.load(Ordering::SeqCst), 0);
    executor.close();
    assert!(waiting.await.is_err());
    gate.open();
    executor.wait_stopped().await.unwrap();
    assert_eq!(finished.load(Ordering::SeqCst), ADMITTED_PER_CLASS);
    assert_eq!(peak.load(Ordering::SeqCst), WORKERS_PER_CLASS);
}

#[tokio::test]
async fn canceling_capacity_wait_does_not_consume_a_slot() {
    let executor = Executor::new().unwrap();
    let admission = executor.admission(Class::Small);
    let held: Vec<_> = (0..ADMITTED_PER_CLASS)
        .map(|_| admission.try_reserve().unwrap())
        .collect();
    let waiting = tokio::spawn(admission.clone().reserve());
    tokio::task::yield_now().await;
    waiting.abort();
    assert!(waiting.await.unwrap_err().is_cancelled());
    drop(held);
    let held: Vec<_> = (0..ADMITTED_PER_CLASS)
        .map(|_| admission.try_reserve().unwrap())
        .collect();
    assert!(matches!(
        admission.try_reserve(),
        Err(TryAcquireError::NoPermits)
    ));
    drop(held);
    executor.wait_stopped().await.unwrap();
}

#[tokio::test]
async fn closed_executor_answers_reserved_job_instead_of_stranding_callback() {
    let executor = Executor::new().unwrap();
    let reservation = executor.admission(Class::Small).try_reserve().unwrap();
    let (done, reply) = oneshot::channel();
    let completion = Completion::new(move |result| {
        let _ = done.send(result);
    });
    executor.close();
    reservation.submit(move || completion.finish(Ok(())));
    let error = reply.await.unwrap().unwrap_err();
    assert!(error.to_string().contains("canceled before completion"));
    executor.wait_stopped().await.unwrap();
}

#[tokio::test]
async fn panic_answers_callback_and_worker_handles_the_next_job() {
    let executor = Executor::new().unwrap();
    let (done, reply) = oneshot::channel();
    let completion = Completion::new(move |result| {
        let _ = done.send(result);
    });
    executor
        .admission(Class::Small)
        .try_reserve()
        .unwrap()
        .submit(move || {
            let _completion = completion;
            panic!("injected checkpoint preparation panic");
        });
    assert!(
        tokio::time::timeout(TIMEOUT, reply)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    let (done, reply) = oneshot::channel();
    executor
        .admission(Class::Small)
        .try_reserve()
        .unwrap()
        .submit(move || {
            done.send(()).unwrap();
        });
    tokio::time::timeout(TIMEOUT, reply).await.unwrap().unwrap();
    executor.wait_stopped().await.unwrap();
}

#[test]
fn partial_spawn_failure_closes_and_joins_every_started_worker() {
    for fail_after in 0..2 * WORKERS_PER_CLASS {
        let exited = Arc::new(AtomicUsize::new(0));
        let mut started = 0;
        let result = Executor::start(|name, run| {
            if started == fail_after {
                return Err(io::Error::other("injected spawn failure"));
            }
            started += 1;
            let exited = Arc::clone(&exited);
            thread::Builder::new().name(name).spawn(move || {
                run();
                exited.fetch_add(1, Ordering::SeqCst);
            })
        });
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("injected spawn failure")
        );
        assert_eq!(exited.load(Ordering::SeqCst), fail_after);
    }
}

#[tokio::test]
async fn failed_worker_join_does_not_skip_other_workers_or_hide_errors() {
    let exited = Arc::new(AtomicUsize::new(0));
    let mut started = 0;
    let executor = Executor::start(|name, run| {
        started += 1;
        let fail = started <= 2;
        let exited = Arc::clone(&exited);
        thread::Builder::new().name(name).spawn(move || {
            if fail {
                drop(run);
                exited.fetch_add(1, Ordering::SeqCst);
                panic!("injected worker failure outside the job catch");
            }
            run();
            exited.fetch_add(1, Ordering::SeqCst);
        })
    })
    .unwrap();
    assert!(
        executor
            .wait_stopped()
            .await
            .unwrap_err()
            .to_string()
            .contains("2 startup checkpoint workers")
    );
    assert_eq!(exited.load(Ordering::SeqCst), 4);
    assert!(
        executor.wait_stopped().await.is_err(),
        "later callers must observe the same error"
    );
}

#[tokio::test]
async fn canceled_join_waiter_does_not_cancel_worker_drain() {
    let executor = Arc::new(Executor::new().unwrap());
    let gate = Arc::new(Gate::default());
    let _release = OpenOnDrop(Arc::clone(&gate));
    let blocked = Arc::clone(&gate);
    let (started, waiting) = oneshot::channel();
    executor
        .admission(Class::Small)
        .try_reserve()
        .unwrap()
        .submit(move || {
            let _ = started.send(());
            blocked.wait();
        });
    waiting.await.unwrap();
    let pool = Arc::clone(&executor);
    let joining = tokio::spawn(async move { pool.wait_stopped().await });
    tokio::task::yield_now().await;
    joining.abort();
    assert!(joining.await.unwrap_err().is_cancelled());
    gate.open();
    tokio::time::timeout(TIMEOUT, executor.wait_stopped())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn last_executor_drop_on_its_worker_closes_without_self_join() {
    let executor = Arc::new(Executor::new().unwrap());
    let stopped = executor.stopped_probe();
    let (done, reply) = oneshot::channel();
    let reservation = executor.admission(Class::Small).try_reserve().unwrap();
    let last = Arc::clone(&executor);
    drop(executor);
    reservation.submit(move || {
        drop(last);
        done.send(()).unwrap();
    });
    tokio::time::timeout(TIMEOUT, reply).await.unwrap().unwrap();
    tokio::time::timeout(TIMEOUT, async {
        while !stopped() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
