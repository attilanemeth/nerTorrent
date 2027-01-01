use super::*;

/// Exercise resume validation and the first ordinary checkpoint separately: both
/// inspected the same files on x19, even when no piece was read or written.
#[tokio::test]
async fn restored_startup_checkpoint_reuses_evidence_after_validation() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    {
        let session = Session::new(config(state.path())).await.unwrap();
        let (_actor, _io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
    }
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, _, mut io, _) = actor_with_metainfo(&session, root.path(), Arc::clone(&meta));
    let inspected = stats::count_inspections(&mut actor);
    actor.start_check();
    let loaded = io.recv().await.unwrap();
    assert!(matches!(loaded, IoEvent::ResumeLoaded(_)));
    let load_calls = inspected.swap(0, Ordering::Relaxed);
    actor.on_io(loaded);
    while actor.state == TorrentState::Checking {
        let event = io.recv().await.unwrap();
        actor.on_io(event);
    }
    assert_eq!(actor.pieces_resumed, 4);
    assert_eq!(actor.pieces_rechecked, 0);
    if !actor.ckpt.in_flight {
        actor.dispatch_checkpoint(now());
    }
    while actor.ckpt.in_flight {
        actor.on_io(io.recv().await.unwrap());
    }
    let checkpoint_calls = inspected.load(Ordering::Relaxed);
    eprintln!(
        "STARTUP_CHECKPOINT load_stat_calls={load_calls} checkpoint_stat_calls={checkpoint_calls} record_writes=1"
    );
    assert_eq!(load_calls, 2);
    assert_eq!(checkpoint_calls, 0);
    inspected.store(0, Ordering::Relaxed);
    actor.dispatch_checkpoint(now());
    actor_checkpoint_reply(&mut actor, &mut io).await;
    assert_eq!(inspected.load(Ordering::Relaxed), 2, "reuse is one-shot");
}

#[tokio::test]
async fn startup_checkpoint_preserves_changed_mapped_file_evidence() {
    let (meta, data) = two_files();
    let mut meta = (*meta).clone();
    meta.set_storage_path_mappings(vec![("a".into(), "nested/literal.part".into())])
        .unwrap();
    let meta = Arc::new(meta);
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    fs::create_dir(root.path().join("pay/nested")).unwrap();
    let path = root.path().join("pay/nested/literal.part");
    fs::rename(root.path().join("pay/a"), &path).unwrap();
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
    let before = record(state.path(), &meta).unwrap();
    actor.ckpt.restored_evidence = true;
    actor.ctx.uploaded.store(7, Ordering::Relaxed);
    fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(mtime() + Duration::from_secs(60))
        .unwrap();
    let mut permissions = fs::metadata(&path).unwrap().permissions();
    permissions.set_readonly(true);
    fs::set_permissions(&path, permissions).unwrap();
    let inspected = stats::count_inspections(&mut actor);
    actor.dispatch_checkpoint(now());
    actor.on_io(io.recv().await.unwrap());
    assert_eq!(inspected.load(Ordering::Relaxed), 0);
    let after = record(state.path(), &meta).unwrap();
    assert_eq!(after.data.files, before.data.files);
    assert_eq!(after.data.stats.uploaded, 7);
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
    assert!(!root.path().join("pay/nested/literal.part.part").exists());
    assert!(!root.path().join("pay/a").exists());
    assert_eq!(fs::read(path).unwrap(), data[0]);
}

#[tokio::test]
async fn changed_files_and_loss_markers_disable_startup_evidence_reuse() {
    for marked in [false, true] {
        let (meta, data) = two_files();
        let state = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        write_payload(root.path(), &data);
        {
            let session = Session::new(config(state.path())).await.unwrap();
            let (_actor, _io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
        }
        if marked {
            resume::mark_storage_loss(&resume::dir(state.path()), meta.info_hash, root.path())
                .unwrap();
        } else {
            fs::File::options()
                .write(true)
                .open(root.path().join("pay/a"))
                .unwrap()
                .set_modified(mtime() + Duration::from_secs(60))
                .unwrap();
        }
        let session = Session::new(config(state.path())).await.unwrap();
        let (mut actor, _, mut io, _) =
            actor_with_metainfo(&session, root.path(), Arc::clone(&meta));
        let inspected = stats::count_inspections(&mut actor);
        actor.start_check();
        let loaded = io.recv().await.unwrap();
        assert!(matches!(loaded, IoEvent::ResumeLoaded(_)));
        inspected.store(0, Ordering::Relaxed);
        actor.on_io(loaded);
        assert!(!actor.ckpt.restored_evidence);
        while actor.state == TorrentState::Checking || actor.ckpt.in_flight {
            actor.on_io(io.recv().await.unwrap());
        }
        assert_eq!(actor.pieces_rechecked, if marked { 4 } else { 2 });
        assert_eq!(inspected.load(Ordering::Relaxed), 2);
        assert!(!record(state.path(), &meta).unwrap().data.needs_revalidation);
    }
}

#[tokio::test]
async fn startup_reuse_preserves_actual_seed_only_sharing_and_literal_part_payload() {
    let data = content(9);
    let make_meta = |source: &str| {
        let info = OwnedValue::dict()
            .with("name", "shared.part")
            .with("source", source)
            .with("length", data.len() as i64)
            .with("piece length", PIECE as i64)
            .with(
                "pieces",
                data.chunks(PIECE)
                    .flat_map(|piece| nt_hash::sha1(piece).0)
                    .collect::<Vec<_>>(),
            );
        Metainfo::from_bytes(&OwnedValue::dict().with("info", info).to_bytes()).unwrap()
    };
    let metas = [make_meta("first reader"), make_meta("second reader")];
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("shared.part"), &data).unwrap();
    let options = || crate::AddTorrentOptions {
        seed_only: true,
        ..Default::default()
    };
    {
        let session = Session::new(config(state.path())).await.unwrap();
        for meta in &metas {
            let mut handle = session
                .add_torrent_with_options(meta.clone(), root.path(), options())
                .unwrap();
            let stats = tokio::time::timeout(Duration::from_secs(5), handle.wait_complete())
                .await
                .unwrap();
            assert_eq!(stats.state, TorrentState::Seeding);
        }
        session.try_shutdown().await.unwrap();
    }
    let originals: Vec<_> = metas
        .iter()
        .map(|meta| {
            let mut saved = record(state.path(), meta).unwrap();
            saved.data.stats.completed_at = None;
            nt_resume::write_atomic(
                &resume::dir(state.path()),
                meta.info_hash,
                &saved.encode().unwrap(),
            )
            .unwrap();
            saved
        })
        .collect();
    let session = Session::new(config(state.path())).await.unwrap();
    for (meta, before) in metas.iter().zip(&originals) {
        let mut handle = session
            .add_torrent_with_options(meta.clone(), root.path(), options())
            .unwrap();
        let stats = tokio::time::timeout(Duration::from_secs(5), handle.wait_complete())
            .await
            .unwrap();
        assert_eq!(stats.pieces_resumed, 2);
        assert_eq!(stats.pieces_rechecked, 0);
        // A newly persisted completion time proves the ordinary startup checkpoint
        // wrote; no pause/settings change is used to force its fallback path.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let after = record(state.path(), meta).unwrap();
                if after.data.stats.completed_at.is_some() {
                    assert_eq!(after.data.files, before.data.files);
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
    assert!(
        session
            .add_torrent(make_meta("writer"), root.path())
            .is_err()
    );
    session.try_shutdown().await.unwrap();
    assert_eq!(fs::read(root.path().join("shared.part")).unwrap(), data);
    assert!(!root.path().join("shared.part.part").exists());
}

#[tokio::test]
async fn startup_checkpoint_falls_back_for_missing_changed_or_invalid_records() {
    for kind in [
        "missing", "corrupt", "path", "volume", "progress", "marker", "settings",
    ] {
        let (meta, data) = two_files();
        let state = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        write_payload(root.path(), &data);
        let session = Session::new(config(state.path())).await.unwrap();
        let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
        let before = record(state.path(), &meta).unwrap();
        let mut changed = before.clone();
        match kind {
            "missing" => fs::remove_file(checkpoint_path(state.path())).unwrap(),
            "corrupt" => fs::write(checkpoint_path(state.path()), b"bad").unwrap(),
            _ => {
                match kind {
                    "path" => changed.data.save_path.push("different"),
                    "volume" => changed.data.save_volume = None,
                    "progress" => {
                        changed.data.have.clear(0);
                    }
                    "marker" => changed.data.needs_revalidation = true,
                    "settings" => changed.data.sequential = !changed.data.sequential,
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
        actor.ckpt.restored_evidence = true;
        actor.ctx.uploaded.store(7, Ordering::Relaxed);
        let inspected = stats::count_inspections(&mut actor);
        actor.dispatch_checkpoint(now());
        actor.on_io(io.recv().await.unwrap());
        assert_eq!(inspected.load(Ordering::Relaxed), 2, "{kind}");
        let after = record(state.path(), &meta).unwrap();
        assert_eq!(after.data.files, before.data.files, "{kind}");
        assert_eq!(after.data.have, before.data.have, "{kind}");
        assert!(!after.data.needs_revalidation, "{kind}");
        assert_eq!(after.data.stats.uploaded, 7, "{kind}");
    }
}

#[tokio::test]
async fn startup_checkpoint_still_rejects_flush_and_root_failures() {
    for root_failure in [false, true] {
        let (meta, data) = two_files();
        let state = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        write_payload(root.path(), &data);
        let session = Session::new(config(state.path())).await.unwrap();
        let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
        let mut before = record(state.path(), &meta).unwrap();
        actor.ckpt.restored_evidence = true;
        if root_failure {
            fail_root_check(&actor);
        } else {
            inject_completion_fault(&mut actor, BAD_HANDLE);
        }
        let inspected = stats::count_inspections(&mut actor);
        actor.dispatch_checkpoint(now());
        let reply = io.recv().await.unwrap();
        assert!(matches!(
            reply,
            IoEvent::Checkpointed(Err(resume::CheckpointError::Payload(_)))
        ));
        actor.on_io(reply);
        assert_eq!(inspected.load(Ordering::Relaxed), 0);
        if root_failure {
            assert!(actor.storage_lost.is_some());
            assert!(marker_reply(&mut actor, &mut io).await);
            before.data.needs_revalidation = true;
        } else {
            assert!(actor.file_error);
        }
        assert_eq!(record(state.path(), &meta), Some(before));
    }
}

#[tokio::test]
async fn startup_checkpoint_sequence_cannot_clear_a_newer_loss_marker() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
    actor.ckpt.restored_evidence = true;
    let (done, finished) = oneshot::channel();
    let job = actor
        .checkpoint_job(now(), move |result| {
            let _ = done.send(result);
        })
        .unwrap();
    actor.fail_storage_unavailable(&lost("read"));
    assert!(marker_reply(&mut actor, &mut io).await);
    let marked = record(state.path(), &meta).unwrap();
    assert!(marked.data.needs_revalidation);
    actor.submit_checkpoint_job(job);
    finished.await.unwrap().unwrap();
    assert_eq!(record(state.path(), &meta), Some(marked));
}

/// One held metadata operation models the tail of a many-file fallback checkpoint.
/// A single disk worker deliberately rules out "another disk thread happened to help".
#[tokio::test]
async fn small_restore_finishes_while_large_startup_checkpoint_inspection_waits() {
    let (large, data) = two_files();
    let (small, _) = named_two_files("small");
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    fs::rename(root.path().join("pay"), root.path().join("small")).unwrap();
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
    let (mut large_actor, mut large_io) =
        seeded_checkpoint(&session, root.path(), Arc::clone(&large)).await;
    // Prepare the small torrent before blocking the large one, then let its actual
    // resume load and mandatory length gate run while the large checkpoint is held.
    let (mut small_actor, _, mut small_io, _) =
        actor_with_metainfo(&session, root.path(), Arc::clone(&small));
    let before = record(state.path(), &large).unwrap();
    large_actor.ckpt.restored_evidence = true;
    large_actor.sequential = !large_actor.sequential;
    let (waiting, release) = hold_first_stat(&mut large_actor);
    large_actor.dispatch_checkpoint(now());
    waiting.await.unwrap();
    small_actor.start_check();
    let completed = tokio::time::timeout(Duration::from_secs(5), async {
        while small_actor.state == TorrentState::Checking || small_actor.ckpt.in_flight {
            small_actor.on_io(small_io.recv().await.unwrap());
        }
    })
    .await;
    // Always release the held worker, including when a regression causes the timeout.
    release.send(Ok(())).unwrap();
    actor_checkpoint_reply(&mut large_actor, &mut large_io).await;
    completed.expect("small restore was held behind post-flush checkpoint inspection");
    assert_eq!(small_actor.state, TorrentState::Seeding);
    assert_eq!(small_actor.pieces_resumed, 4);
    assert_eq!(small_actor.pieces_rechecked, 0);
    assert_eq!(
        record(state.path(), &large).unwrap().data.have,
        before.data.have
    );
}

async fn actor_checkpoint_reply(actor: &mut Actor, io: &mut mpsc::UnboundedReceiver<IoEvent>) {
    while actor.ckpt.in_flight {
        actor.on_io(io.recv().await.unwrap());
    }
}

#[tokio::test]
async fn already_prepared_startup_continuation_cannot_clear_a_later_marker() {
    use crate::torrent::write_gate::{self, Point};
    let (meta, data) = named_two_files("startup-prepared-marker");
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    fs::rename(
        root.path().join("pay"),
        root.path().join("startup-prepared-marker"),
    )
    .unwrap();
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
    actor.ckpt.restored_evidence = true;
    let gate = write_gate::install(Point::CheckpointPrepared, meta.info_hash.wire_id());
    actor.dispatch_checkpoint(now());
    let waiting = tokio::time::timeout(Duration::from_secs(5), async {
        while gate.entered() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    if waiting.is_err() {
        gate.open();
    }
    waiting.unwrap();
    actor.fail_storage_unavailable(&lost("read"));
    let marked =
        tokio::time::timeout(Duration::from_secs(5), marker_reply(&mut actor, &mut io)).await;
    gate.open();
    assert!(marked.unwrap());
    let before = record(state.path(), &meta).unwrap();
    assert!(before.data.needs_revalidation);
    actor_checkpoint_reply(&mut actor, &mut io).await;
    assert_eq!(record(state.path(), &meta), Some(before));
}

#[tokio::test]
async fn startup_checkpoint_reloads_evidence_after_the_mandatory_flush() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
    let before = record(state.path(), &meta).unwrap();
    actor.ckpt.restored_evidence = true;
    actor.ctx.uploaded.store(7, Ordering::Relaxed);
    let inspected = stats::count_inspections(&mut actor);
    let (entered, waiting) = oneshot::channel();
    let (release, gate) = std::sync::mpsc::channel();
    let ctx = Arc::get_mut(&mut actor.ctx).unwrap();
    ctx.storage = Arc::new(stats::GatedFlush {
        inner: Arc::clone(&ctx.storage),
        gate: Mutex::new(Some((entered, gate))),
    });
    actor.dispatch_checkpoint(now());
    waiting.await.unwrap();
    assert_eq!(record(state.path(), &meta), Some(before));
    assert_eq!(inspected.load(Ordering::Relaxed), 0);
    fs::remove_file(checkpoint_path(state.path())).unwrap();
    release.send(()).unwrap();
    actor_checkpoint_reply(&mut actor, &mut io).await;
    assert_eq!(inspected.load(Ordering::Relaxed), 2);
    assert_eq!(record(state.path(), &meta).unwrap().data.stats.uploaded, 7);
}

#[tokio::test]
async fn startup_continuation_holds_output_release_until_its_record_finishes() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
    actor.ckpt.restored_evidence = true;
    fs::remove_file(checkpoint_path(state.path())).unwrap();
    let (waiting, release) = hold_first_stat(&mut actor);
    actor.dispatch_checkpoint(now());
    waiting.await.unwrap();
    let mut released = actor.released.take().unwrap();
    drop(actor);
    assert!(matches!(
        released.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    release.send(Ok(())).unwrap();
    assert!(matches!(
        io.recv().await,
        Some(IoEvent::Checkpointed(Ok(())))
    ));
    tokio::time::timeout(Duration::from_secs(5), released)
        .await
        .unwrap()
        .unwrap();
    assert!(record(state.path(), &meta).unwrap().data.have.is_full());
}
