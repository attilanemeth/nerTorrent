use super::*;
use crate::testutil::TestDaemon;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::oneshot;

const WATCHDOG: Duration = Duration::from_secs(5);

fn capacity() -> FilesystemSpace {
    FilesystemSpace {
        available: 123,
        total: 456,
    }
}

#[tokio::test]
async fn timed_out_and_cancelled_queries_keep_slots_until_the_worker_finishes() {
    let slots = Arc::new(Semaphore::new(MAX_QUERIES));
    let mut releases = Vec::new();
    let mut jobs = Vec::new();
    for _ in 0..MAX_QUERIES {
        let (entered, waiting) = oneshot::channel();
        let (release, proceed) = oneshot::channel::<()>();
        releases.push(release);
        jobs.push(tokio::spawn(run_query(Arc::clone(&slots), move || {
            let _ = entered.send(());
            let _ = proceed.blocking_recv();
            Ok(capacity())
        })));
        tokio::time::timeout(WATCHDOG, waiting)
            .await
            .unwrap()
            .unwrap();
    }
    // Both request cancellation and deadline expiry must leave the worker bound.
    jobs.pop().unwrap().abort();
    let expired = jobs.pop().unwrap().await.unwrap();
    assert_eq!(expired.unwrap_err(), UNAVAILABLE);
    assert_eq!(slots.available_permits(), 0);

    let calls = Arc::new(AtomicUsize::new(0));
    let mut queued = Vec::new();
    for _ in 0..4 {
        let calls = Arc::clone(&calls);
        queued.push(tokio::spawn(run_query(Arc::clone(&slots), move || {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(capacity())
        })));
    }
    for job in queued {
        assert_eq!(job.await.unwrap().unwrap_err(), UNAVAILABLE);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(slots.available_permits(), 0);

    // Dropping release senders also frees the workers if a preceding assertion fails.
    drop(releases);
    let all = tokio::time::timeout(
        WATCHDOG,
        Arc::clone(&slots).acquire_many_owned(MAX_QUERIES as u32),
    )
    .await
    .expect("finished workers return their permits")
    .unwrap();
    drop(all);
    let result = run_query(slots, || Ok(capacity())).await.unwrap();
    assert_eq!(result.available, 123);
    assert_eq!(result.total, 456);
}

#[tokio::test]
async fn local_capacity_is_real_and_errors_do_not_become_successful_values() {
    let daemon = TestDaemon::start_without_sockets();
    let root = daemon.download_dir();
    let expected = filesystem_space(&root).unwrap();
    let result = query(daemon.context(), root.join("not-created/child"))
        .await
        .unwrap();
    assert_eq!(result.total, expected.total);
    assert!(result.total > 0 && result.available <= result.total);
    assert!(!root.join("not-created").exists());
    let error = run_query(Arc::new(Semaphore::new(1)), || {
        Err("filesystem query failed".to_owned())
    })
    .await
    .unwrap_err();
    assert_eq!(error, "filesystem query failed");
    let rejected = query(daemon.context(), daemon.state_dir())
        .await
        .unwrap_err();
    assert!(rejected.contains("outside"), "{rejected}");
    let relative = query(daemon.context(), PathBuf::from("relative"))
        .await
        .unwrap_err();
    assert!(relative.contains("absolute"), "{relative}");
    daemon.stop().await;
}

#[cfg(unix)]
#[tokio::test]
async fn each_capacity_query_reauthorizes_a_changed_symlink() {
    let daemon = TestDaemon::start_without_sockets();
    let link = daemon.download_dir().join("link");
    let inside = daemon.download_dir().join("inside");
    std::fs::create_dir(&inside).unwrap();
    std::os::unix::fs::symlink(&inside, &link).unwrap();
    assert!(query(daemon.context(), link.clone()).await.is_ok());
    std::fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink(daemon.state_dir(), &link).unwrap();
    let rejected = query(daemon.context(), link).await.unwrap_err();
    assert!(rejected.contains("outside"), "{rejected}");
    daemon.stop().await;
}
