use super::*;
use crate::resume::checkpoint_executor::{ADMITTED_PER_CLASS, Class, WORKERS_PER_CLASS};
use std::sync::Condvar;

mod lifecycle;

const TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Gate {
    opened: Mutex<bool>,
    changed: Condvar,
}

impl Gate {
    fn wait(&self) {
        let _guard = self
            .changed
            .wait_while(self.opened.lock().unwrap(), |opened| !*opened)
            .unwrap();
    }

    fn open(&self) {
        *self.opened.lock().unwrap() = true;
        self.changed.notify_all();
    }
}

struct Release(Arc<Gate>);

impl Drop for Release {
    fn drop(&mut self) {
        self.0.open();
    }
}

#[tokio::test]
async fn restored_checkpoint_finishes_while_payload_disk_workers_are_busy() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(SessionConfig {
        disk_threads: 1,
        ..config(state.path())
    })
    .await
    .unwrap();
    let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
    let gate = Arc::new(Gate::default());
    let _release = Release(Arc::clone(&gate));
    let blocked = Arc::clone(&gate);
    let (started, waiting) = oneshot::channel();
    // Model an unrelated many-file length scan occupying the payload disk pool.
    // Holding it, rather than sleeping, makes the scheduling dependency deterministic.
    assert!(session.shared.disk.submit_maintenance(0, move || {
        let _ = started.send(());
        blocked.wait();
    }));
    waiting.await.unwrap();
    actor.ckpt.restored_evidence = true;
    actor.ctx.uploaded.store(123, Ordering::Relaxed);
    actor.dispatch_checkpoint(now());
    let completed = tokio::time::timeout(TIMEOUT, async {
        while actor.ckpt.in_flight || actor.ckpt.continuation_wait.is_some() {
            actor.on_io(io.recv().await.unwrap());
        }
    })
    .await;
    gate.open();
    while actor.ckpt.in_flight || actor.ckpt.continuation_wait.is_some() {
        actor.on_io(io.recv().await.unwrap());
    }
    completed.expect("startup checkpoint flush queued behind unrelated payload work");
    let saved = record(state.path(), &meta).unwrap();
    assert!(saved.data.have.is_full());
    assert_eq!(saved.data.stats.uploaded, 123);
}

fn many_files(root: &Path, name: &str) -> Arc<Metainfo> {
    let count = 128;
    fs::create_dir(root.join(name)).unwrap();
    let files = (0..count)
        .map(|file| {
            let name = format!("file-{file}");
            OwnedValue::dict()
                .with("path", OwnedValue::List(vec![name.as_str().into()]))
                .with("length", PIECE as i64)
        })
        .collect();
    for file in 0..count {
        fs::File::create(root.join(name).join(format!("file-{file}")))
            .unwrap()
            .set_len(PIECE as u64)
            .unwrap();
    }
    let hash = nt_hash::sha1(&vec![0; PIECE]);
    let pieces: Vec<_> = (0..count).flat_map(|_| hash.0).collect();
    let info = OwnedValue::dict()
        .with("name", name)
        .with("piece length", PIECE as i64)
        .with("files", OwnedValue::List(files))
        .with("pieces", pieces);
    Arc::new(Metainfo::from_bytes(&OwnedValue::dict().with("info", info).to_bytes()).unwrap())
}

#[tokio::test]
async fn large_startup_flushes_leave_small_checkpoints_responsive() {
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let (small, data) = two_files();
    write_payload(root.path(), &data);
    let session = Session::new(SessionConfig {
        disk_threads: 1,
        ..config(state.path())
    })
    .await
    .unwrap();
    let (mut small_actor, mut small_io) =
        seeded_checkpoint(&session, root.path(), Arc::clone(&small)).await;
    let mut large = Vec::new();
    let mut gates = Vec::new();
    // Both large workers are held in the mandatory flush; the next large job
    // queues behind them. Neither the payload pool nor small workers may block.
    for index in 0..=WORKERS_PER_CLASS {
        let meta = many_files(root.path(), &format!("flush-{index}"));
        let (mut actor, io) = seeded_checkpoint(&session, root.path(), meta).await;
        actor.ckpt.restored_evidence = true;
        let (entered, waiting) = oneshot::channel();
        let (release, gate) = std::sync::mpsc::channel();
        let ctx = Arc::get_mut(&mut actor.ctx).unwrap();
        ctx.storage = Arc::new(stats::GatedFlush {
            inner: Arc::clone(&ctx.storage),
            gate: Mutex::new(Some((entered, gate))),
        });
        gates.push((waiting, release));
        large.push((actor, io));
    }
    for (actor, _) in &mut large {
        actor.dispatch_checkpoint(now());
    }
    for (waiting, _) in gates.iter_mut().take(WORKERS_PER_CLASS) {
        tokio::time::timeout(TIMEOUT, waiting)
            .await
            .unwrap()
            .unwrap();
    }
    assert_eq!(
        large[0]
            .0
            .ckpt
            .startup_progress
            .as_ref()
            .unwrap()
            .phase_name(),
        "payload_flush"
    );
    small_actor.ckpt.restored_evidence = true;
    small_actor.ctx.uploaded.store(456, Ordering::Relaxed);
    small_actor.dispatch_checkpoint(now());
    let completed = tokio::time::timeout(TIMEOUT, async {
        while small_actor.ckpt.in_flight {
            small_actor.on_io(small_io.recv().await.unwrap());
        }
    })
    .await;
    let only_two_running = matches!(
        gates.last_mut().unwrap().0.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    );
    for (_, release) in &gates {
        release.send(()).unwrap();
    }
    for (actor, io) in &mut large {
        while actor.ckpt.in_flight {
            actor.on_io(io.recv().await.unwrap());
        }
    }
    completed.expect("small checkpoint waited for large payload flushes");
    assert!(
        only_two_running,
        "large flushes exceeded their worker budget"
    );
    assert_eq!(
        record(state.path(), &small).unwrap().data.stats.uploaded,
        456
    );
}

#[tokio::test]
async fn several_large_fallbacks_leave_small_restore_and_checkpoint_responsive() {
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let (small, data) = two_files();
    write_payload(root.path(), &data);
    {
        let session = Session::new(config(state.path())).await.unwrap();
        let (_actor, _io) = seeded_checkpoint(&session, root.path(), Arc::clone(&small)).await;
    }
    let session = Session::new(SessionConfig {
        disk_threads: 1,
        ..config(state.path())
    })
    .await
    .unwrap();
    let mut large = Vec::new();
    let mut gates = Vec::new();
    for index in 0..6 {
        let meta = many_files(root.path(), &format!("large-{index}"));
        let (mut actor, io) = seeded_checkpoint(&session, root.path(), meta).await;
        actor.ckpt.restored_evidence = true;
        actor.sequential = !actor.sequential; // Full-inspection fallback, despite restore eligibility.
        gates.push(hold_first_stat(&mut actor));
        large.push((actor, io));
    }
    for (actor, _) in &mut large {
        actor.dispatch_checkpoint(now());
    }
    for (waiting, _) in gates.iter_mut().take(WORKERS_PER_CLASS) {
        tokio::time::timeout(TIMEOUT, waiting)
            .await
            .unwrap()
            .unwrap();
    }
    let (mut small_actor, _, mut small_io, _) = actor_with_metainfo(&session, root.path(), small);
    small_actor.start_check();
    let small_finished = tokio::time::timeout(TIMEOUT, async {
        while small_actor.state == TorrentState::Checking || small_actor.ckpt.in_flight {
            small_actor.on_io(small_io.recv().await.unwrap());
        }
    })
    .await;
    let only_two_running = gates
        .iter_mut()
        .skip(WORKERS_PER_CLASS)
        .all(|(waiting, _)| matches!(waiting.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
    for (_, release) in &gates {
        release.send(Ok(())).unwrap();
    }
    for (actor, io) in &mut large {
        while actor.ckpt.in_flight {
            actor.on_io(io.recv().await.unwrap());
        }
    }
    small_finished.expect("small restored checkpoint was blocked by large fallback work");
    assert!(
        only_two_running,
        "large continuation concurrency exceeded its own budget"
    );
    assert_eq!(small_actor.pieces_resumed, 4);
    assert_eq!(small_actor.pieces_rechecked, 0);
    session
        .shared
        .startup_checkpoints
        .wait_stopped()
        .await
        .unwrap();
}

#[tokio::test]
async fn saturated_capacity_does_not_block_control_settings_or_shutdown_replies() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, mut rx, mut io, _) =
        actor_with_metainfo(&session, root.path(), Arc::clone(&meta));
    for piece in 0..actor.ctx.num_pieces {
        actor.mark_checked_piece(piece);
    }
    actor.ctx.storage.verify_file_lengths().unwrap();
    actor.lengths_ok = true;
    actor.set_state(TorrentState::Seeding);
    actor.dispatch_checkpoint(now());
    actor.on_io(io.recv().await.unwrap());
    let admission = session.shared.startup_checkpoints.admission(Class::Small);
    let held: Vec<_> = (0..ADMITTED_PER_CLASS)
        .map(|_| admission.try_reserve().unwrap())
        .collect();
    actor.ckpt.restored_evidence = true;
    actor.ckpt.dirty = true;
    actor.dispatch_checkpoint(now());
    assert!(actor.ckpt.continuation_wait.is_some());
    assert!(!actor.ckpt.in_flight);
    let tx = actor.ctx.events.clone();
    let task = tokio::spawn(async move {
        let reply = actor.run_maintenance_loop(&mut rx, &mut io).await.unwrap();
        let result = actor.stop(&mut io).await;
        reply.complete(result, Vec::new());
        actor
    });
    for command in [Ctl::Pause, Ctl::Resume] {
        let (reply, received) = oneshot::channel();
        tx.send(TorrentMsg::Control(command, reply)).await.unwrap();
        tokio::time::timeout(TIMEOUT, received)
            .await
            .unwrap()
            .unwrap();
    }
    let (reply, received) = oneshot::channel();
    tx.send(TorrentMsg::Stream(StreamCmd::Sequential(true), reply))
        .await
        .unwrap();
    tokio::time::timeout(TIMEOUT, received)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let (reply, received) = oneshot::channel();
    tx.send(TorrentMsg::Shutdown(ShutdownRequest::Plain(reply)))
        .await
        .unwrap();
    tokio::time::timeout(TIMEOUT, received)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let actor = task.await.unwrap();
    assert!(actor.ckpt.continuation_wait.is_none());
    assert!(record(state.path(), &meta).unwrap().data.sequential);
    drop((held, actor));
    session
        .shared
        .startup_checkpoints
        .wait_stopped()
        .await
        .unwrap();
}

#[tokio::test]
async fn actor_cancel_and_final_session_drop_keep_queued_guard_then_exit_workers() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let shared = Arc::downgrade(&session.shared);
    let stopped = session.shared.startup_checkpoints.stopped_probe();
    let (mut actor, io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
    let gate = Arc::new(Gate::default());
    let _release = Release(Arc::clone(&gate));
    for _ in 0..WORKERS_PER_CLASS {
        let blocked = Arc::clone(&gate);
        let (started, waiting) = oneshot::channel();
        session
            .shared
            .startup_checkpoints
            .admission(Class::Small)
            .try_reserve()
            .unwrap()
            .submit(move || {
                let _ = started.send(());
                blocked.wait();
            });
        tokio::time::timeout(TIMEOUT, waiting)
            .await
            .unwrap()
            .unwrap();
    }
    actor.ckpt.restored_evidence = true;
    let mut released = actor.released.take().unwrap();
    let (done, reply) = oneshot::channel();
    let job = actor
        .checkpoint_job(now(), move |result| {
            let _ = done.send(result);
        })
        .unwrap();
    actor.submit_checkpoint_job(job);
    let actor_task = tokio::spawn(async move {
        let _actor = actor;
        std::future::pending::<()>().await;
    });
    actor_task.abort();
    assert!(actor_task.await.unwrap_err().is_cancelled());
    drop((session, io));
    tokio::time::timeout(TIMEOUT, async {
        while shared.upgrade().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("queued continuation retained Shared/executor");
    assert!(matches!(
        released.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert!(!stopped(), "queued work must retain its lane until drained");
    gate.open();
    tokio::time::timeout(TIMEOUT, reply)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(TIMEOUT, released)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(TIMEOUT, async {
        while !stopped() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("checkpoint workers leaked after final session drop");
    assert!(record(state.path(), &meta).unwrap().data.have.is_full());
}

#[tokio::test]
async fn capacity_wait_keeps_original_checkpoint_stall_deadline_visible() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), meta).await;
    let admission = session.shared.startup_checkpoints.admission(Class::Small);
    let mut held: Vec<_> = (0..ADMITTED_PER_CLASS)
        .map(|_| admission.try_reserve().unwrap())
        .collect();
    actor.ckpt.restored_evidence = true;
    let submitted = now();
    actor.dispatch_checkpoint(submitted);
    assert!(!actor.ckpt.in_flight && actor.ckpt.continuation_wait.is_some());
    assert_eq!(actor.disk_stall.checkpoint, Some(submitted));
    let log = Log::default();
    log.capture(|| actor.probe_stalled_disk(submitted + Duration::from_secs(20)));
    let output = log.output();
    assert!(
        output.contains("sync checkpoint")
            && output.contains("WARN")
            && output.contains("checkpoint_phase=\"queue_capacity\""),
        "{output}"
    );
    drop(held.pop());
    tokio::time::timeout(TIMEOUT, async {
        while !actor.ckpt.in_flight {
            actor.on_io(io.recv().await.unwrap());
        }
    })
    .await
    .unwrap();
    assert_eq!(
        actor.disk_stall.checkpoint,
        Some(submitted),
        "admission must not restart the warning clock"
    );
    while actor.ckpt.in_flight {
        actor.on_io(io.recv().await.unwrap());
    }
    assert!(actor.disk_stall.checkpoint.is_none());
    drop(held);
    session
        .shared
        .startup_checkpoints
        .wait_stopped()
        .await
        .unwrap();
}
