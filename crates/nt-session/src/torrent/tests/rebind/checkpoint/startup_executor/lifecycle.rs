use super::*;
use nt_storage::{Storage, StorageLayout};

struct WriteGate {
    inner: Arc<dyn Storage>,
    entered: Mutex<Option<oneshot::Sender<()>>>,
    gate: Arc<Gate>,
}

impl Storage for WriteGate {
    fn layout(&self) -> &StorageLayout {
        self.inner.layout()
    }

    fn read(&self, piece: PieceIndex, offset: u32, len: u32) -> io::Result<Bytes> {
        self.inner.read(piece, offset, len)
    }

    fn write(&self, piece: PieceIndex, offset: u32, blocks: &[Bytes]) -> io::Result<()> {
        if let Some(entered) = self.entered.lock().unwrap().take() {
            let _ = entered.send(());
            self.gate.wait();
        }
        self.inner.write(piece, offset, blocks)
    }

    fn flush(&self) -> io::Result<()> {
        self.inner.flush()
    }
}

#[tokio::test]
async fn startup_checkpoint_overtakes_pending_write_without_recording_its_block() {
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let block_size = nt_core::BLOCK_SIZE;
    let piece_len = 4 * block_size;
    let data = vec![7; piece_len as usize];
    let info = OwnedValue::dict()
        .with("name", "partial.bin")
        .with("length", i64::from(piece_len))
        .with("piece length", i64::from(piece_len))
        .with("pieces", nt_hash::sha1(&data).0.to_vec());
    let meta =
        Arc::new(Metainfo::from_bytes(&OwnedValue::dict().with("info", info).to_bytes()).unwrap());
    let mut payload = vec![0; piece_len as usize];
    payload[..block_size as usize].fill(7);
    fs::write(root.path().join("partial.bin"), payload).unwrap();
    let session = Session::new(SessionConfig {
        disk_threads: 1,
        ..config(state.path())
    })
    .await
    .unwrap();
    let (mut actor, _, mut io, _) = actor_with_metainfo(&session, root.path(), Arc::clone(&meta));
    actor.set_state(TorrentState::Downloading);
    let mut landed = Bitfield::new(4);
    landed.set(0);
    actor
        .picker
        .restore_partial(PieceIndex(0), &landed)
        .unwrap();
    actor
        .pieces
        .insert(0, PieceState::Spill(SpillPiece::restored(landed.clone())));
    actor.dispatch_checkpoint(now());
    actor.on_io(io.recv().await.unwrap());
    let before = record(state.path(), &meta).unwrap();
    assert_eq!(before.data.partial_pieces[&PieceIndex(0)], landed);

    let gate = Arc::new(Gate::default());
    let _release = Release(Arc::clone(&gate));
    let (entered, waiting) = oneshot::channel();
    let ctx = Arc::get_mut(&mut actor.ctx).unwrap();
    ctx.storage = Arc::new(WriteGate {
        inner: Arc::clone(&ctx.storage),
        entered: Mutex::new(Some(entered)),
        gate: Arc::clone(&gate),
    });
    let block = BlockRef {
        piece: PieceIndex(0),
        offset: block_size,
        len: block_size,
    };
    assert_eq!(
        actor.picker.on_block_received(block),
        nt_picker::BlockOutcome::Accepted
    );
    let PieceState::Spill(spill) = actor.pieces.get_mut(&0).unwrap() else {
        unreachable!();
    };
    spill.queued(false);
    let job_id = actor
        .disk_stall
        .submit_write("write spill", actor.storage_generation);
    let payload = actor.ctx.disk_payload();
    let reply = actor.ctx.io.clone();
    actor.submit_disk(DiskJob::Write {
        storage: Arc::clone(&actor.ctx.storage),
        piece: block.piece,
        offset: block.offset,
        blocks: vec![Bytes::from(vec![7; block_size as usize])],
        permit: None,
        on_done: Box::new(move |result| {
            let _ = reply.send(IoEvent::BlocksWritten {
                job_id,
                blocks: vec![block],
                result: result.map_err(|error| {
                    payload.range_error(
                        "write spill",
                        block.piece,
                        block.offset,
                        block.len,
                        &error,
                        false,
                    )
                }),
            });
        }),
    });
    waiting.await.unwrap();
    actor.ckpt.restored_evidence = true;
    actor.dispatch_checkpoint(now());
    let completed = tokio::time::timeout(TIMEOUT, async {
        while actor.ckpt.in_flight {
            actor.on_io(io.recv().await.unwrap());
        }
        record(state.path(), &meta).unwrap()
    })
    .await;
    gate.open();
    let saved = completed.expect("startup checkpoint waited for an uncaptured write");
    assert!(saved.data.have.none());
    assert_eq!(saved.data.partial_pieces[&PieceIndex(0)], landed);
    let written = tokio::time::timeout(TIMEOUT, io.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        written,
        IoEvent::BlocksWritten { result: Ok(()), .. }
    ));
    actor.on_io(written);
    actor.dispatch_checkpoint(now());
    while actor.ckpt.in_flight {
        actor.on_io(io.recv().await.unwrap());
    }
    let saved = record(state.path(), &meta).unwrap();
    assert!(saved.data.have.none());
    assert_eq!(saved.data.partial_pieces[&PieceIndex(0)].count_ones(), 2);
}

#[tokio::test]
async fn canceled_actor_keeps_active_startup_flush_guard_until_worker_exits() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let shared = Arc::downgrade(&session.shared);
    let stopped = session.shared.startup_checkpoints.stopped_probe();
    let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
    let (entered, waiting) = oneshot::channel();
    let (release, gate) = std::sync::mpsc::channel();
    let ctx = Arc::get_mut(&mut actor.ctx).unwrap();
    ctx.storage = Arc::new(stats::GatedFlush {
        inner: Arc::clone(&ctx.storage),
        gate: Mutex::new(Some((entered, gate))),
    });
    actor.ckpt.restored_evidence = true;
    let mut released = actor.released.take().unwrap();
    actor.dispatch_checkpoint(now());
    tokio::time::timeout(TIMEOUT, waiting)
        .await
        .unwrap()
        .unwrap();
    let task = tokio::spawn(async move {
        let _actor = actor;
        std::future::pending::<()>().await;
    });
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    drop(session);
    assert!(shared.upgrade().is_none(), "active flush retained Shared");
    assert!(matches!(
        released.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert!(!stopped());
    release.send(()).unwrap();
    assert!(matches!(
        tokio::time::timeout(TIMEOUT, io.recv()).await.unwrap(),
        Some(IoEvent::Checkpointed(Ok(())))
    ));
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
    .unwrap();
    assert!(record(state.path(), &meta).unwrap().data.have.is_full());
}

struct PanicFlush(Arc<dyn Storage>);

impl Storage for PanicFlush {
    fn layout(&self) -> &StorageLayout {
        self.0.layout()
    }

    fn read(&self, piece: PieceIndex, offset: u32, len: u32) -> io::Result<Bytes> {
        self.0.read(piece, offset, len)
    }

    fn write(&self, piece: PieceIndex, offset: u32, blocks: &[Bytes]) -> io::Result<()> {
        self.0.write(piece, offset, blocks)
    }

    fn flush(&self) -> io::Result<()> {
        panic!("injected startup flush panic");
    }
}

#[tokio::test]
async fn startup_flush_panic_replies_and_releases_admission() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
    let before = record(state.path(), &meta).unwrap();
    let storage = Arc::clone(&actor.ctx.storage);
    Arc::get_mut(&mut actor.ctx).unwrap().storage = Arc::new(PanicFlush(Arc::clone(&storage)));
    actor.ckpt.restored_evidence = true;
    actor.dispatch_checkpoint(now());
    let event = tokio::time::timeout(TIMEOUT, io.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        event,
        IoEvent::Checkpointed(Err(resume::CheckpointError::Record(_)))
    ));
    actor.on_io(event);
    assert!(!actor.ckpt.in_flight && actor.ckpt.dirty);
    assert_eq!(record(state.path(), &meta), Some(before));
    // Completion runs during unwind; reacquiring every permit waits for cleanup.
    let admission = session.shared.startup_checkpoints.admission(Class::Small);
    let held = tokio::time::timeout(TIMEOUT, async {
        let mut held = Vec::new();
        for _ in 0..ADMITTED_PER_CLASS {
            held.push(admission.clone().reserve().await.unwrap());
        }
        held
    })
    .await
    .expect("panicking flush leaked admission");
    drop(held);
    Arc::get_mut(&mut actor.ctx).unwrap().storage = storage;
    actor.ckpt.restored_evidence = true;
    actor.ctx.uploaded.store(789, Ordering::Relaxed);
    actor.dispatch_checkpoint(now());
    while actor.ckpt.in_flight {
        actor.on_io(io.recv().await.unwrap());
    }
    assert_eq!(
        record(state.path(), &meta).unwrap().data.stats.uploaded,
        789
    );
}

#[tokio::test]
async fn shutdown_and_recheck_drain_queued_and_flushing_startup_checkpoints() {
    for queued in [false, true] {
        for recheck in [false, true] {
            let (meta, data) = two_files();
            let state = tempfile::tempdir().unwrap();
            let root = tempfile::tempdir().unwrap();
            write_payload(root.path(), &data);
            let session = Session::new(config(state.path())).await.unwrap();
            let (mut actor, mut io) =
                seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
            let before = record(state.path(), &meta).unwrap();
            let gate = Arc::new(Gate::default());
            let _release = Release(Arc::clone(&gate));
            let mut flush_release = None;
            if queued {
                for _ in 0..WORKERS_PER_CLASS {
                    let blocked = Arc::clone(&gate);
                    let (entered, waiting) = oneshot::channel();
                    session
                        .shared
                        .startup_checkpoints
                        .admission(Class::Small)
                        .try_reserve()
                        .unwrap()
                        .submit(move || {
                            let _ = entered.send(());
                            blocked.wait();
                        });
                    waiting.await.unwrap();
                }
            } else {
                let (entered, waiting) = oneshot::channel();
                let (release, flush_gate) = std::sync::mpsc::channel();
                let ctx = Arc::get_mut(&mut actor.ctx).unwrap();
                ctx.storage = Arc::new(stats::GatedFlush {
                    inner: Arc::clone(&ctx.storage),
                    gate: Mutex::new(Some((entered, flush_gate))),
                });
                flush_release = Some((waiting, release));
            }
            actor.ckpt.restored_evidence = true;
            actor.dispatch_checkpoint(now());
            if let Some((waiting, _)) = &mut flush_release {
                tokio::time::timeout(TIMEOUT, waiting)
                    .await
                    .unwrap()
                    .unwrap();
            }
            let storage = Arc::clone(&actor.ctx.storage);
            let release = || {
                gate.open();
                if let Some((_, release)) = &flush_release {
                    release.send(()).unwrap();
                }
            };
            if recheck {
                actor.recheck();
                actor.restart_check();
                assert!(actor.recheck_drain && actor.ckpt.in_flight);
                assert!(Arc::ptr_eq(&storage, &actor.ctx.storage));
                assert_eq!(record(state.path(), &meta), Some(before));
                release();
                finish_recheck(&mut actor, &mut io).await;
                assert_eq!(actor.state, TorrentState::Seeding);
                assert_eq!(actor.pieces_rechecked, 4);
            } else {
                actor.ctx.uploaded.store(42, Ordering::Relaxed);
                let mut stopping = Box::pin(actor.stop(&mut io));
                tokio::select! {
                    biased;
                    result = &mut stopping => panic!("shutdown bypassed startup checkpoint: {result:?}"),
                    () = tokio::task::yield_now() => {}
                }
                assert_eq!(record(state.path(), &meta), Some(before));
                release();
                tokio::time::timeout(TIMEOUT, stopping)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(record(state.path(), &meta).unwrap().data.stats.uploaded, 42);
            }
        }
    }
}
