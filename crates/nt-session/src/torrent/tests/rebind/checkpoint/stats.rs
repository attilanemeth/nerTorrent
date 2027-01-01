use super::*;
use nt_storage::{Storage, StorageLayout};

pub(super) fn count_inspections(actor: &mut Actor) -> Arc<AtomicUsize> {
    let inspected = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&inspected);
    let ctx = Arc::get_mut(&mut actor.ctx).unwrap();
    let stat = Arc::clone(&ctx.stat);
    ctx.stat = Arc::new(move |file| {
        calls.fetch_add(1, Ordering::Relaxed);
        stat(file)
    });
    inspected
}

#[tokio::test]
async fn stats_shutdown_falls_back_when_saved_evidence_is_unusable() {
    for kind in [
        "missing",
        "corrupt",
        "path",
        "volume",
        "progress",
        "invalidated",
        "loss_marker",
    ] {
        let (meta, data) = two_files();
        let state = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        write_payload(root.path(), &data);
        let session = Session::new(config(state.path())).await.unwrap();
        let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
        actor.queue_stats.set_seeding(false);
        let before = record(state.path(), &meta).unwrap();
        let path = checkpoint_path(state.path());
        match kind {
            "missing" => fs::remove_file(path).unwrap(),
            "corrupt" => fs::write(path, b"broken").unwrap(),
            _ => {
                let mut changed = before.clone();
                match kind {
                    "path" => changed.data.save_path.push("other"),
                    "volume" => changed.data.save_volume = None,
                    "progress" => {
                        changed.data.have.clear(0);
                    }
                    "invalidated" => changed.data.have = Bitfield::new(0),
                    "loss_marker" => changed.data.needs_revalidation = true,
                    _ => unreachable!(),
                }
                nt_resume::write_atomic(
                    &resume::dir(state.path()),
                    meta.info_hash,
                    &changed.encode().unwrap(),
                )
                .unwrap();
            }
        }
        assert!(!actor.ckpt.dirty);
        actor.ctx.uploaded.fetch_add(1, Ordering::Relaxed);
        let inspected = count_inspections(&mut actor);
        actor.stop(&mut io).await.unwrap();
        assert_eq!(inspected.load(Ordering::Relaxed), 2, "{kind}");
        let after = record(state.path(), &meta).unwrap();
        assert_eq!(after.data.have, before.data.have, "{kind}");
        assert_eq!(after.data.files, before.data.files, "{kind}");
        assert!(!after.data.needs_revalidation, "{kind}");
        assert_eq!(
            after.data.stats.uploaded,
            before.data.stats.uploaded + 1,
            "{kind}"
        );
    }
}

#[tokio::test]
async fn stats_shutdown_retains_old_mtimes_so_restart_still_rechecks_changed_files() {
    for mapped in [false, true] {
        assert_stats_shutdown_retains_old_mtimes(mapped).await;
    }
}

async fn assert_stats_shutdown_retains_old_mtimes(mapped: bool) {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let (meta, changed_path) = if mapped {
        let mut meta = (*meta).clone();
        meta.set_storage_path_mappings(vec![("a".into(), "nested/renamed.part".into())])
            .unwrap();
        fs::create_dir(root.path().join("pay/nested")).unwrap();
        let path = root.path().join("pay/nested/renamed.part");
        fs::rename(root.path().join("pay/a"), &path).unwrap();
        (Arc::new(meta), path)
    } else {
        (meta, root.path().join("pay/a"))
    };
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
    let before = record(state.path(), &meta).unwrap();
    // Deliberately change an observation to prove that counter persistence cannot
    // bless newer file evidence, even when the actor's have-set has not changed.
    fs::File::options()
        .write(true)
        .open(&changed_path)
        .unwrap()
        .set_modified(mtime() + Duration::from_secs(60))
        .unwrap();
    actor.ctx.uploaded.fetch_add(1, Ordering::Relaxed);
    let inspected = count_inspections(&mut actor);
    actor.stop(&mut io).await.unwrap();
    assert_eq!(inspected.load(Ordering::Relaxed), 0);
    assert_eq!(
        record(state.path(), &meta).unwrap().data.files,
        before.data.files
    );
    let loaded = resume::load(
        &resume::dir(state.path()),
        &meta,
        actor.ctx.storage.layout(),
        root.path(),
        &actor.ctx.stat,
        false,
    )
    .restored
    .unwrap();
    assert_eq!(loaded.trusted.count_ones(), 2);
    assert!(loaded.recheck.get(0) && loaded.recheck.get(1));
    if mapped {
        assert!(!root.path().join("pay/a").exists());
        assert!(!root.path().join("pay/nested/renamed.part.part").exists());
    }
}

#[tokio::test]
async fn dirty_progress_and_partial_changes_take_full_checkpoints() {
    for change in ["verified", "partial"] {
        let state = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let piece_len = 2 * nt_core::BLOCK_SIZE;
        let data = vec![3; 3 * piece_len as usize];
        let info = OwnedValue::dict()
            .with("name", "literal.part")
            .with("length", data.len() as i64)
            .with("piece length", i64::from(piece_len))
            .with(
                "pieces",
                data.chunks(piece_len as usize)
                    .flat_map(|p| nt_hash::sha1(p).0)
                    .collect::<Vec<_>>(),
            );
        let meta = Arc::new(
            Metainfo::from_bytes(&OwnedValue::dict().with("info", info).to_bytes()).unwrap(),
        );
        fs::write(root.path().join("literal.part"), &data).unwrap();
        let session = Session::new(config(state.path())).await.unwrap();
        let (mut actor, _, mut io, _) =
            actor_with_metainfo(&session, root.path(), Arc::clone(&meta));
        actor.set_state(TorrentState::Downloading);
        actor.mark_checked_piece(0);
        actor.dispatch_checkpoint(now());
        actor.on_io(io.recv().await.unwrap());
        assert!(!actor.ckpt.dirty);
        let inspected = count_inspections(&mut actor);
        if change == "verified" {
            actor.mark_checked_piece(1);
        } else {
            let mut landed = Bitfield::new(2);
            landed.set(0);
            actor
                .picker
                .restore_partial(PieceIndex(1), &landed)
                .unwrap();
            actor
                .pieces
                .insert(1, PieceState::Spill(SpillPiece::restored(landed)));
        }
        actor.ckpt.dirty = true;
        let have = actor.picker.we_have().clone();
        let partial = actor.partial_snapshot();
        actor.stop(&mut io).await.unwrap();
        assert_eq!(inspected.load(Ordering::Relaxed), 1, "{change}");
        let saved = record(state.path(), &meta).unwrap();
        assert_eq!(saved.data.have, have);
        assert_eq!(saved.data.partial_pieces, partial);
        assert_eq!(
            saved.data.partial_pieces.len(),
            usize::from(change == "partial")
        );
        assert!(root.path().join("literal.part").is_file());
        assert!(!root.path().join("literal.part.part").exists());
    }
}

pub(super) struct GatedFlush {
    pub(super) inner: Arc<dyn Storage>,
    pub(super) gate: Mutex<Option<(oneshot::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
}

impl Storage for GatedFlush {
    fn layout(&self) -> &StorageLayout {
        self.inner.layout()
    }
    fn read(&self, piece: PieceIndex, offset: u32, len: u32) -> io::Result<Bytes> {
        self.inner.read(piece, offset, len)
    }
    fn write(&self, piece: PieceIndex, offset: u32, blocks: &[Bytes]) -> io::Result<()> {
        self.inner.write(piece, offset, blocks)
    }
    fn flush(&self) -> io::Result<()> {
        if let Some((entered, release)) = self.gate.lock().unwrap().take() {
            entered.send(()).unwrap();
            release.recv_timeout(Duration::from_secs(10)).unwrap();
        }
        self.inner.flush()
    }
}

#[tokio::test]
async fn stats_shutdown_loads_evidence_only_after_the_mandatory_flush() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
    let before = record(state.path(), &meta).unwrap();
    actor.ctx.uploaded.fetch_add(1, Ordering::Relaxed);
    let inspected = count_inspections(&mut actor);
    let (entered, waiting) = oneshot::channel();
    let (release, gate) = std::sync::mpsc::channel();
    let ctx = Arc::get_mut(&mut actor.ctx).unwrap();
    ctx.storage = Arc::new(GatedFlush {
        inner: Arc::clone(&ctx.storage),
        gate: Mutex::new(Some((entered, gate))),
    });
    let mut stopping = Box::pin(actor.stop(&mut io));
    tokio::select! {
        result = &mut stopping => panic!("shutdown bypassed flush: {result:?}"),
        result = waiting => result.unwrap(),
    }
    assert_eq!(record(state.path(), &meta), Some(before));
    assert_eq!(inspected.load(Ordering::Relaxed), 0);
    // A cached record loaded before the flush would now incorrectly avoid inspection.
    fs::remove_file(checkpoint_path(state.path())).unwrap();
    release.send(()).unwrap();
    stopping.await.unwrap();
    assert_eq!(inspected.load(Ordering::Relaxed), 2);
    assert_eq!(record(state.path(), &meta).unwrap().data.stats.uploaded, 1);
}

#[tokio::test]
async fn stats_shutdown_still_refuses_a_failed_payload_flush() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
    let before = record(state.path(), &meta).unwrap();
    actor.ctx.uploaded.fetch_add(1, Ordering::Relaxed);
    inject_completion_fault(&mut actor, BAD_HANDLE);
    let inspected = count_inspections(&mut actor);
    actor.stop(&mut io).await.unwrap();
    assert!(actor.file_error && actor.storage_lost.is_none());
    assert_eq!(inspected.load(Ordering::Relaxed), 0);
    assert_eq!(record(state.path(), &meta), Some(before));
}

#[tokio::test]
async fn shutdown_drains_an_in_flight_full_checkpoint_before_saving_new_counters() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
    let inspected = count_inspections(&mut actor);
    let (waiting, release) = hold_first_stat(&mut actor);
    actor.dispatch_checkpoint(now());
    waiting.await.unwrap();
    actor.ctx.uploaded.fetch_add(1, Ordering::Relaxed);
    let mut stopping = Box::pin(actor.stop(&mut io));
    tokio::select! {
        biased;
        result = &mut stopping => panic!("shutdown bypassed pending checkpoint: {result:?}"),
        () = tokio::task::yield_now() => {}
    }
    release.send(Ok(())).unwrap();
    stopping.await.unwrap();
    // Both the pending periodic checkpoint and the final one inspect the files.
    assert_eq!(inspected.load(Ordering::Relaxed), 4);
    assert_eq!(record(state.path(), &meta).unwrap().data.stats.uploaded, 1);
}

#[tokio::test]
async fn delayed_stats_job_cannot_overwrite_a_newer_checkpoint_or_loss_marker() {
    for marker in [false, true] {
        let (meta, data) = two_files();
        let state = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        write_payload(root.path(), &data);
        let session = Session::new(config(state.path())).await.unwrap();
        let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
        actor.ctx.uploaded.store(1, Ordering::Relaxed);
        let (done, finished) = oneshot::channel();
        let old = actor
            .checkpoint_job_observed(now(), None, true, move |result| {
                let _ = done.send(result);
            })
            .unwrap();
        if marker {
            actor.fail_storage_unavailable(&lost("read"));
            assert!(marker_reply(&mut actor, &mut io).await);
        } else {
            actor.ctx.uploaded.store(2, Ordering::Relaxed);
            actor.dispatch_checkpoint(now());
            actor.on_io(io.recv().await.unwrap());
        }
        let latest = record(state.path(), &meta).unwrap();
        assert_eq!(latest.data.needs_revalidation, marker);
        assert!(actor.shared.disk.try_submit(old).is_ok());
        finished.await.unwrap().unwrap();
        assert_eq!(record(state.path(), &meta), Some(latest));
    }
}

#[tokio::test]
async fn already_prepared_stats_record_cannot_clear_a_later_loss_marker() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
    let before = record(state.path(), &meta).unwrap();
    let snapshot = Snapshot {
        info_hash: meta.info_hash,
        save_path: before.data.save_path.clone(),
        save_volume: before.data.save_volume.clone(),
        have: before.data.have.clone(),
        hybrid_verified: before.data.hybrid_verified,
        bans: actor.banned.snapshot(),
        stats: before.data.stats.saturating_add_counters(1, 0, 0, 0),
        partial: before.data.partial_pieces.clone(),
        paused: before.data.paused,
        file_priorities: before.data.file_priorities.clone(),
        sequential: before.data.sequential,
    };
    // Reproduce the worker's exact ordering, pausing between preparation and commit.
    let old_write = actor.ckpt.next_write();
    actor.ctx.storage.flush().unwrap();
    let prepared = resume::prepare_stats_checkpoint(
        &resume::dir(state.path()),
        actor.ctx.storage.layout(),
        &snapshot,
        actor.ctx.storage_check.as_deref(),
    )
    .unwrap()
    .unwrap();
    actor.fail_storage_unavailable(&lost("read"));
    assert!(marker_reply(&mut actor, &mut io).await);
    let marked = record(state.path(), &meta).unwrap();
    assert!(marked.data.needs_revalidation);
    let wrote = AtomicBool::new(false);
    old_write
        .commit(|| {
            wrote.store(true, Ordering::Relaxed);
            prepared.write(&resume::dir(state.path()), &actor.ckpt.unreadable_warned)
        })
        .unwrap();
    assert!(!wrote.load(Ordering::Relaxed));
    assert_eq!(record(state.path(), &meta), Some(marked));
}

#[tokio::test]
async fn stats_shutdown_keeps_diverted_file_evidence_untrusted_and_does_not_publish_over_it() {
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let meta = boundary_files();
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, _, mut io, _) = actor_with_metainfo(&session, root.path(), Arc::clone(&meta));
    actor.check_deferred = true;
    actor.queue_select(vec![Priority::Normal, Priority::Skip], None);
    while actor.selecting() {
        actor.on_io(io.recv().await.unwrap());
    }
    actor
        .ctx
        .storage
        .write(PieceIndex(0), 0, &[Bytes::from(vec![1; PIECE])])
        .unwrap();
    actor.mark_checked_piece(0);
    actor.ctx.storage.verify_file_lengths().unwrap();
    actor.lengths_ok = true;
    actor.set_state(TorrentState::Finished);
    actor.dispatch_checkpoint(now());
    let reply = io.recv().await.unwrap();
    assert!(matches!(reply, IoEvent::Checkpointed(Ok(()))), "{reply:?}");
    actor.on_io(reply);
    let before = record(state.path(), &meta).unwrap();
    assert!(before.data.have.is_full());
    assert_eq!(before.data.files[1], nt_resume::FileState::default());
    assert!(!root.path().join("boundary/b").exists());
    // A real file can coexist with diverted bytes. It must not be blessed or overwritten.
    let foreign = vec![2; PIECE / 2];
    fs::write(root.path().join("boundary/b"), &foreign).unwrap();
    actor.ctx.uploaded.fetch_add(1, Ordering::Relaxed);
    let inspected = count_inspections(&mut actor);
    actor.stop(&mut io).await.unwrap();
    assert_eq!(inspected.load(Ordering::Relaxed), 0);
    assert_eq!(
        record(state.path(), &meta).unwrap().data.files,
        before.data.files
    );
    assert_eq!(fs::read(root.path().join("boundary/b")).unwrap(), foreign);
    let loaded = resume::load(
        &resume::dir(state.path()),
        &meta,
        actor.ctx.storage.layout(),
        root.path(),
        &actor.ctx.stat,
        false,
    )
    .restored
    .unwrap();
    assert!(loaded.trusted.none());
    assert!(loaded.recheck.get(0));
}

#[cfg(unix)]
#[tokio::test]
async fn stats_shutdown_detects_a_renamed_or_replaced_root_without_file_stats() {
    for replacement in [false, true] {
        let (meta, data) = two_files();
        let state = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let save = root.path().join("save");
        write_payload(&save, &data);
        let session = Session::new(config(state.path())).await.unwrap();
        let (mut actor, mut io) = seeded_checkpoint(&session, &save, Arc::clone(&meta)).await;
        let mut before = record(state.path(), &meta).unwrap();
        actor.ctx.uploaded.fetch_add(1, Ordering::Relaxed);
        let inspected = count_inspections(&mut actor);
        fs::rename(&save, root.path().join("away")).unwrap();
        if replacement {
            fs::create_dir(&save).unwrap();
        }
        actor.stop(&mut io).await.unwrap();
        assert_eq!(inspected.load(Ordering::Relaxed), 0);
        assert!(actor.storage_lost.is_some());
        before.data.needs_revalidation = true;
        assert_eq!(record(state.path(), &meta), Some(before));
        assert_eq!(save.exists(), replacement);
    }
}
