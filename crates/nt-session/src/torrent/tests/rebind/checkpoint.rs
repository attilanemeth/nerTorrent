use std::io;
use std::sync::Mutex;

use super::completion::{DEVICE_LOST, inject_completion_fault};
use super::*;

mod startup;
mod startup_executor;
mod stats;

#[derive(Clone, Copy)]
enum Fault {
    Flush,
    Stat,
}

#[tokio::test]
async fn legacy_checkpoint_stat_failure_logs_the_cause_and_keeps_waiting() {
    assert_legacy_checkpoint_stat_failure(true).await;
}

#[tokio::test]
async fn legacy_checkpoint_stat_failure_on_a_healthy_root_logs_the_file_error() {
    assert_legacy_checkpoint_stat_failure(false).await;
}

async fn assert_legacy_checkpoint_stat_failure(lose_root: bool) {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(SessionConfig {
        test_legacy_stat: Some(|index| match index {
            0 => Ok(Some(nt_storage::bound::FileStat {
                len: FILE as u64,
                modified: Some(mtime()),
            })),
            1 => Err(io::Error::from_raw_os_error(DEVICE_LOST)),
            _ => panic!("unexpected file index {index}"),
        }),
        test_legacy_root_error: if lose_root { BAD_HANDLE } else { 0 },
        ..config(state.path())
    })
    .await
    .unwrap();
    let (mut actor, _, mut io, stats) =
        actor_with_metainfo(&session, root.path(), Arc::clone(&meta));
    save_initial_checkpoint(&mut actor, &mut io).await;
    let mut legacy = record(state.path(), &meta).unwrap();
    legacy.data.save_volume = None;
    nt_resume::write_atomic(
        &resume::dir(state.path()),
        meta.info_hash,
        &legacy.encode().unwrap(),
    )
    .unwrap();
    let log = Log::default();
    let added = log.capture(|| {
        crate::session::bind_new_add(&session.shared, &meta, root.path(), Default::default())
    });
    if !lose_root {
        let Err(crate::AddTorrentError::Output(error)) = added else {
            panic!("a stat failure on a healthy root must surface as an output error");
        };
        assert!(error.to_string().contains("file 1"), "{error}");
        assert_eq!(record(state.path(), &meta), Some(legacy));
        let output = log.output();
        assert!(!output.contains("nt_session::storage_loss"), "{output}");
        assert!(output.contains("outcome=\"root_verified\""), "{output}");
        assert!(
            output.contains(&format!("os_error=Some({DEVICE_LOST})")),
            "{output}"
        );
        return;
    }
    let add = added.unwrap();
    assert!(matches!(
        add.binding,
        crate::session::SaveBinding::Waiting { expected: None, .. }
    ));

    log.capture(|| {
        actor.start_save_binding(add.binding, super::super::super::rebind::BindingStart::File);
    });
    assert_eq!(actor.state, TorrentState::Error);
    assert!(actor.probe_schedule().is_some());
    assert_eq!(
        stats.borrow().error.as_deref(),
        Some(
            format!(
                "Save location unavailable: {} (the checkpoint has no matching payload evidence on this volume). Waiting for it to come back.",
                root.path().display()
            )
            .as_str()
        )
    );
    assert!(marker_reply(&mut actor, &mut io).await);
    legacy.data.needs_revalidation = true;
    assert_eq!(record(state.path(), &meta), Some(legacy));

    let output = log.output();
    let warning = output
        .lines()
        .find(|line| line.contains("WARN nt_session::storage_loss:"))
        .expect("storage loss WARN");
    assert!(warning.contains("operation=\"stat\""), "{warning}");
    assert!(
        warning.contains(&format!("raw_os_error={DEVICE_LOST}")),
        "{warning}"
    );
    let cause = io::Error::from_raw_os_error(DEVICE_LOST);
    assert!(warning.contains(&format!("file 1: {cause}")), "{warning}");
}

async fn with_checkpoint(
    fault: Fault,
) -> (
    Session,
    tempfile::TempDir,
    tempfile::TempDir,
    Actor,
    mpsc::UnboundedReceiver<IoEvent>,
) {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, io) = seeded_checkpoint(&session, root.path(), meta).await;
    match fault {
        Fault::Flush => inject_completion_fault(&mut actor, DEVICE_LOST),
        Fault::Stat => {
            fail_root_check(&actor);
            inject_stat_fault(&mut actor, DEVICE_LOST);
        }
    }
    (session, state, root, actor, io)
}

async fn seeded_checkpoint(
    session: &Session,
    root: &Path,
    meta: Arc<Metainfo>,
) -> (Actor, mpsc::UnboundedReceiver<IoEvent>) {
    let (mut actor, _, mut io, _) = actor_with_metainfo(session, root, meta);
    for piece in 0..actor.ctx.num_pieces {
        actor.mark_checked_piece(piece);
    }
    // A complete checkpoint fixture must satisfy the production length gate, not bypass it.
    actor.ctx.storage.verify_file_lengths().unwrap();
    actor.lengths_ok = true;
    actor.set_state(TorrentState::Seeding);
    actor.dispatch_checkpoint(now());
    let reply = io.recv().await.unwrap();
    assert!(matches!(reply, IoEvent::Checkpointed(Ok(()))));
    actor.on_io(reply);
    (actor, io)
}

#[tokio::test]
async fn shutdown_reuses_saved_traffic_but_persists_new_counters_and_settings() {
    for change in ["none", "upload", "download", "seed_time", "settings"] {
        let (meta, data) = two_files();
        let state = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        write_payload(root.path(), &data);
        let session = Session::new(config(state.path())).await.unwrap();
        let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
        actor.queue_stats.set_seeding(false);
        actor.ctx.uploaded.store(1234, Ordering::Relaxed);
        actor.ctx.downloaded.store(5678, Ordering::Relaxed);
        actor.dispatch_checkpoint(now());
        actor.on_io(io.recv().await.unwrap());
        let before = record(state.path(), &meta).unwrap();
        let inspected = Arc::new(AtomicUsize::new(0));
        let calls = Arc::clone(&inspected);
        let ctx = Arc::get_mut(&mut actor.ctx).unwrap();
        let stat = Arc::clone(&ctx.stat);
        ctx.stat = Arc::new(move |file| {
            calls.fetch_add(1, Ordering::Relaxed);
            stat(file)
        });
        match change {
            "upload" => {
                actor.ctx.uploaded.fetch_add(1, Ordering::Relaxed);
            }
            "download" => {
                actor.ctx.downloaded.fetch_add(1, Ordering::Relaxed);
            }
            "settings" => {
                actor.sequential = true;
                actor.ckpt.dirty = true;
            }
            "seed_time" => {
                actor.ckpt.base.seeding_secs += 1;
                actor.ckpt.base.active_secs += 1;
            }
            _ => {}
        }
        actor.stop(&mut io).await.unwrap();
        let after = record(state.path(), &meta).unwrap();
        if change == "none" {
            assert_eq!(after, before);
            assert_eq!(inspected.load(Ordering::Relaxed), 0);
        } else {
            assert_eq!(inspected.load(Ordering::Relaxed) > 0, change == "settings");
            assert_eq!(after.data.files, before.data.files);
            assert_eq!(
                after.data.stats.uploaded,
                1234 + u64::from(change == "upload")
            );
            assert_eq!(
                after.data.stats.downloaded,
                5678 + u64::from(change == "download")
            );
            assert_eq!(after.data.sequential, change == "settings");
            assert_eq!(
                after.data.stats.seeding_secs,
                before.data.stats.seeding_secs + u64::from(change == "seed_time")
            );
        }
    }
}

#[tokio::test]
async fn stats_only_shutdown_detects_a_lost_root_without_payload_inspection() {
    let (_session, state, _root, mut actor, mut io) = with_checkpoint(Fault::Stat).await;
    actor.queue_stats.set_seeding(false);
    actor.ctx.uploaded.fetch_add(1, Ordering::Relaxed);
    assert!(!actor.ckpt.dirty);
    let meta = Arc::clone(actor.meta.as_ref().unwrap());
    actor.stop(&mut io).await.unwrap();
    assert!(actor.storage_lost.is_some());
    assert!(record(state.path(), &meta).unwrap().data.needs_revalidation);
}

#[tokio::test]
async fn stats_only_shutdown_reports_record_write_failure() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
    let before = record(state.path(), &meta).unwrap();
    actor.ctx.uploaded.fetch_add(1, Ordering::Relaxed);
    let _blocker = block_checkpoint_write(state.path());
    assert!(actor.stop(&mut io).await.is_err());
    assert_eq!(record(state.path(), &meta), Some(before));
}

#[tokio::test]
async fn unchanged_shutdown_still_flushes_and_detects_storage_loss() {
    let (_session, state, _root, mut actor, mut io) = with_checkpoint(Fault::Flush).await;
    actor.queue_stats.set_seeding(false);
    actor.ckpt.recorded_stats = actor.record_stats();
    actor.ckpt.dirty = false;
    let meta = Arc::clone(actor.meta.as_ref().unwrap());
    actor.stop(&mut io).await.unwrap();
    assert!(actor.storage_lost.is_some());
    assert!(record(state.path(), &meta).unwrap().data.needs_revalidation);
}

#[tokio::test]
async fn shutdown_reports_final_record_write_failure_and_preserves_previous_record() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
    let before = record(state.path(), &meta).unwrap();
    let _blocker = block_checkpoint_write(state.path());
    actor.ckpt.dirty = true;
    assert!(actor.stop(&mut io).await.is_err());
    assert!(actor.storage_lost.is_none());
    assert_eq!(record(state.path(), &meta), Some(before));
}

#[tokio::test]
async fn shutdown_timeout_distinguishes_queued_work_from_payload_inspection() {
    use tracing::instrument::WithSubscriber;

    for phase in ["queued", "payload_inspection"] {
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
        let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), meta).await;
        actor.ckpt.dirty = true;
        let (entered, release) = if phase == "payload_inspection" {
            hold_first_stat(&mut actor)
        } else {
            let (started, entered) = oneshot::channel();
            let (release, gate) = std::sync::mpsc::channel::<io::Result<()>>();
            assert!(session.shared.disk.submit_maintenance(0, move || {
                let _ = started.send(());
                let _ = gate.recv_timeout(Duration::from_secs(10));
            }));
            (entered, release)
        };
        let log = Log::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(log.clone())
            .with_ansi(false)
            .finish();
        let mut stopping = Box::pin(actor.stop(&mut io).with_subscriber(subscriber));
        tokio::select! {
            _ = entered => {}
            result = &mut stopping => panic!("shutdown finished before the gate: {result:?}"),
        }
        // Poll once even if the worker entered before shutdown was first polled.
        tokio::select! {
            biased;
            result = &mut stopping => panic!("shutdown finished while gated: {result:?}"),
            () = tokio::task::yield_now() => {}
        }
        tokio::time::pause();
        advance(Duration::from_secs(31)).await;
        let result = stopping.await;
        tokio::time::resume();
        release.send(Ok(())).unwrap();
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
        let output = log.output();
        assert!(output.contains("outcome=\"timed_out\""), "{output}");
        assert!(output.contains(&format!("phase=\"{phase}\"")), "{output}");
    }
}

fn inject_stat_fault(actor: &mut Actor, code: i32) {
    let ctx = Arc::get_mut(&mut actor.ctx).unwrap();
    let stat = Arc::clone(&ctx.stat);
    let fail = AtomicBool::new(true);
    ctx.stat = Arc::new(move |i| {
        if fail.swap(false, Ordering::Relaxed) {
            Err(io::Error::from_raw_os_error(code))
        } else {
            stat(i)
        }
    });
}

/// Stops immediately before the first stat and can supply its error independently
/// of the real directory opened by the root check.
fn hold_first_stat(
    actor: &mut Actor,
) -> (
    oneshot::Receiver<()>,
    std::sync::mpsc::Sender<io::Result<()>>,
) {
    let (entered, waiting) = oneshot::channel();
    let (release, result) = std::sync::mpsc::channel();
    let gate = Mutex::new(Some((entered, result)));
    let ctx = Arc::get_mut(&mut actor.ctx).unwrap();
    let stat = Arc::clone(&ctx.stat);
    ctx.stat = Arc::new(move |i| {
        let gate = gate.lock().unwrap().take();
        if let Some((entered, result)) = gate {
            entered.send(()).unwrap();
            result.recv().unwrap()?;
        }
        stat(i)
    });
    (waiting, release)
}

#[tokio::test]
async fn damaged_descendant_keeps_the_checkpoint_clean_and_allows_recheck() {
    for replace_parent in [true, false] {
        let (meta, data) = two_files();
        let state = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        write_payload(root.path(), &data);
        let session = Session::new(config(state.path())).await.unwrap();
        let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
        let checkpoint = checkpoint_path(state.path());
        let before = fs::read(&checkpoint).unwrap();
        let (waiting, release) = hold_first_stat(&mut actor);
        actor.dispatch_checkpoint(now());
        waiting.await.unwrap();
        if replace_parent {
            fs::rename(root.path().join("pay"), root.path().join("displaced")).unwrap();
            fs::write(root.path().join("pay"), b"not a directory").unwrap();
        } else {
            fs::remove_file(root.path().join("pay/a")).unwrap();
        }
        release.send(Ok(())).unwrap();
        actor.on_io(io.recv().await.unwrap());

        assert_eq!(actor.state, TorrentState::Error);
        let error = actor.error.as_deref().unwrap();
        assert!(
            error.contains(&format!("{:?}", Path::new("pay").join("a"))),
            "{error}"
        );
        assert!(actor.file_error);
        assert!(actor.storage_lost.is_none());
        assert!(!checkpoint.with_extension("resume.recovery").exists());
        assert_eq!(fs::read(&checkpoint).unwrap(), before);
        assert!(!record(state.path(), &meta).unwrap().data.needs_revalidation);
        actor.recheck();
        assert_eq!(actor.state, TorrentState::Checking);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn checkpoint_checks_the_current_root_path_after_rename() {
    for replacement in [false, true] {
        let (meta, data) = two_files();
        let state = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let save = root.path().join("save");
        let displaced = root.path().join("displaced");
        write_payload(&save, &data);
        let session = Session::new(config(state.path())).await.unwrap();
        let (mut actor, mut io) = seeded_checkpoint(&session, &save, Arc::clone(&meta)).await;
        let mut before = record(state.path(), &meta).unwrap();
        let (waiting, release) = hold_first_stat(&mut actor);
        actor.dispatch_checkpoint(now());
        waiting.await.unwrap();
        fs::rename(&save, &displaced).unwrap();
        if replacement {
            fs::create_dir(&save).unwrap();
        }
        release
            .send(Err(io::Error::from_raw_os_error(BAD_HANDLE)))
            .unwrap();
        actor.on_io(io.recv().await.unwrap());

        assert_eq!(actor.state, TorrentState::Error);
        assert!(actor.storage_lost.is_some());
        assert!(marker_reply(&mut actor, &mut io).await);
        before.data.needs_revalidation = true;
        assert_eq!(record(state.path(), &meta).unwrap(), before);
        assert_eq!(save.exists(), replacement);

        if replacement {
            fs::remove_dir(&save).unwrap();
        }
        fs::rename(&displaced, &save).unwrap();
        actor.resume();
        actor.storage_tick(now());
        let probed = probe_reply(&mut io).await.unwrap();
        actor.on_io(IoEvent::StorageProbed(Box::new(Ok(probed))));
        while actor.state == TorrentState::Checking {
            actor.on_io(io.recv().await.unwrap());
        }
        assert_eq!(actor.state, TorrentState::Seeding);
        assert_eq!(actor.pieces_rechecked, 4);
        assert_eq!(actor.pieces_resumed, 0);
    }
}

#[cfg(unix)]
pub(super) const BAD_HANDLE: i32 = 9;
#[cfg(windows)]
pub(super) const BAD_HANDLE: i32 = 6;

#[tokio::test]
async fn shutdown_payload_errors_keep_two_torrents_eligible_for_fast_resume() {
    for queued_checkpoint in [true, false] {
        let (first, data) = two_files();
        let (second, _) = named_two_files("other");
        let state = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        write_payload(root.path(), &data);
        fs::rename(root.path().join("pay"), root.path().join("other")).unwrap();
        write_payload(root.path(), &data);
        let session = Session::new(config(state.path())).await.unwrap();
        let (mut a, mut a_io) = seeded_checkpoint(&session, root.path(), Arc::clone(&first)).await;
        let (mut b, mut b_io) = seeded_checkpoint(&session, root.path(), Arc::clone(&second)).await;
        let records = [
            record(state.path(), &first).unwrap(),
            record(state.path(), &second).unwrap(),
        ];
        inject_stat_fault(&mut a, BAD_HANDLE);
        a.ckpt.dirty = true;
        if queued_checkpoint {
            inject_stat_fault(&mut b, BAD_HANDLE);
            b.dispatch_checkpoint(now());
            // The worker has sent its reply, but the actor observes it during shutdown.
            let reply = b_io.recv().await.unwrap();
            assert!(matches!(
                reply,
                IoEvent::Checkpointed(Err(resume::CheckpointError::Payload(_)))
            ));
            b.ctx.io.send(reply).unwrap();
        } else {
            inject_completion_fault(&mut b, BAD_HANDLE);
            b.ckpt.dirty = false;
            b.queue_stats.set_seeding(false);
            b.ckpt.recorded_stats = b.record_stats();
        }

        let (a_stopped, b_stopped) = tokio::join!(a.stop(&mut a_io), b.stop(&mut b_io));
        a_stopped.unwrap();
        b_stopped.unwrap();
        assert!(a.storage_lost.is_none());
        assert!(b.storage_lost.is_none());
        assert!(a.file_error && b.file_error);
        for (meta, before) in [&first, &second].into_iter().zip(records) {
            let after = record(state.path(), meta).unwrap();
            assert_eq!(after, before);
            assert!(!after.data.needs_revalidation);
        }
        drop((a, b, a_io, b_io, session));

        let restarted = Session::new(config(state.path())).await.unwrap();
        for meta in [first, second] {
            let mut handle = restarted
                .add_torrent_async((*meta).clone(), root.path())
                .await
                .unwrap();
            let stats = tokio::time::timeout(Duration::from_secs(10), handle.wait_complete())
                .await
                .unwrap();
            assert_eq!(stats.state, TorrentState::Seeding, "{stats:?}");
            assert_eq!(stats.pieces_resumed, 4);
            assert_eq!(stats.pieces_rechecked, 0);
        }
        restarted.try_shutdown().await.unwrap();
    }
}

async fn assert_checkpoint_marks_loss(fault: Fault) {
    let (_session, state, _root, mut actor, mut io) = with_checkpoint(fault).await;
    let meta = Arc::clone(actor.meta.as_ref().unwrap());
    let mut before = record(state.path(), &meta).unwrap();
    assert!(!before.data.needs_revalidation);
    actor.dispatch_checkpoint(now());
    let reply = io.recv().await.unwrap();
    let log = Log::default();
    log.capture(|| {
        actor.on_io(reply);
        actor.fail_storage_unavailable(&lost("write"));
    });
    let output = log.output();
    let mut warnings = output
        .lines()
        .filter(|line| line.contains("WARN nt_session::storage_loss:"));
    let warning = warnings.next().expect("storage loss WARN");
    assert!(warnings.next().is_none(), "{output}");
    let operation = match fault {
        Fault::Flush => "checkpoint flush",
        Fault::Stat => "checkpoint stat",
    };
    assert!(
        warning.contains(&format!("operation=\"{operation}\"")),
        "{warning}"
    );
    assert!(
        warning.contains(&format!("raw_os_error={DEVICE_LOST}")),
        "{warning}"
    );
    assert!(
        warning.contains(&io::Error::from_raw_os_error(DEVICE_LOST).to_string()),
        "{warning}"
    );
    assert!(warning.contains("name=pay"), "{warning}");
    assert!(
        warning.contains(&format!("path={}", actor.save_dir.display())),
        "{warning}"
    );
    assert_eq!(actor.state, TorrentState::Error);
    assert!(actor.probe_schedule().is_some());
    assert!(marker_reply(&mut actor, &mut io).await);
    before.data.needs_revalidation = true;
    assert_eq!(record(state.path(), &meta).unwrap(), before);

    actor.resume();
    actor.storage_tick(now());
    let probed = probe_reply(&mut io).await.unwrap();
    actor.on_io(IoEvent::StorageProbed(Box::new(Ok(probed))));
    while actor.state == TorrentState::Checking {
        actor.on_io(io.recv().await.unwrap());
    }
    assert_eq!(actor.state, TorrentState::Seeding);
    assert_eq!(actor.pieces_rechecked, 4);
    assert_eq!(actor.pieces_resumed, 0);
}

#[tokio::test]
async fn checkpoint_flush_loss_marks_the_record_and_recovers() {
    assert_checkpoint_marks_loss(Fault::Flush).await;
}

#[tokio::test]
async fn checkpoint_stat_loss_marks_the_record_and_recovers() {
    assert_checkpoint_marks_loss(Fault::Stat).await;
}

async fn assert_shutdown_marks_loss(fault: Fault, checkpoint_in_flight: bool) {
    let (_session, state, _root, mut actor, mut io) = with_checkpoint(fault).await;
    let meta = Arc::clone(actor.meta.as_ref().unwrap());
    let mut before = record(state.path(), &meta).unwrap();
    assert!(!before.data.needs_revalidation);
    actor.ckpt.dirty = true;
    if checkpoint_in_flight {
        actor.dispatch_checkpoint(now());
        // The disk reply is ready, but shutdown wins the race to the actor's mailbox.
        let reply = io.recv().await.unwrap();
        actor.ctx.io.send(reply).unwrap();
    }
    actor.stop(&mut io).await.unwrap();
    before.data.needs_revalidation = true;
    assert_eq!(record(state.path(), &meta).unwrap(), before);
}

#[tokio::test]
async fn final_checkpoint_flush_loss_is_marked_before_shutdown_returns() {
    assert_shutdown_marks_loss(Fault::Flush, false).await;
}

#[tokio::test]
async fn final_checkpoint_stat_loss_is_marked_before_shutdown_returns() {
    assert_shutdown_marks_loss(Fault::Stat, false).await;
}

#[tokio::test]
async fn shutdown_preserves_the_checkpoint_for_recovery_if_a_final_flush_loss_cannot_be_marked() {
    let (_session, state, _root, mut actor, mut io) = with_checkpoint(Fault::Flush).await;
    let meta = Arc::clone(actor.meta.as_ref().unwrap());
    let mut before = record(state.path(), &meta).unwrap();
    assert!(before.data.have.is_full());
    assert!(!before.data.needs_revalidation);
    let checkpoint = checkpoint_path(state.path());
    let _blocker = block_checkpoint_write(state.path());
    actor.ckpt.dirty = true;

    actor.stop(&mut io).await.unwrap();

    assert!(actor.storage_lost.is_some());
    assert!(!checkpoint.exists());
    assert!(checkpoint.with_extension("resume.recovery").is_file());
    before.data.needs_revalidation = true;
    assert_eq!(record(state.path(), &meta), Some(before));
}

#[tokio::test]
async fn shutdown_reports_when_a_final_flush_loss_cannot_be_marked_or_preserved() {
    let (_session, state, _root, mut actor, mut io) = with_checkpoint(Fault::Flush).await;
    let meta = Arc::clone(actor.meta.as_ref().unwrap());
    let before = record(state.path(), &meta).unwrap();
    let lock = checkpoint_path(state.path()).with_extension("resume.lock");
    fs::remove_file(&lock).unwrap();
    fs::create_dir(&lock).unwrap();
    actor.ckpt.dirty = true;

    let error = actor.stop(&mut io).await.unwrap_err().to_string();

    assert!(error.contains("marker write failed"), "{error}");
    assert!(
        error.contains("checkpoint recovery rename failed"),
        "{error}"
    );
    assert_eq!(record(state.path(), &meta), Some(before));
}

#[tokio::test]
async fn shutdown_observes_a_loss_from_an_unhandled_checkpoint_reply() {
    assert_shutdown_marks_loss(Fault::Stat, true).await;
}

#[tokio::test(start_paused = true)]
async fn shutdown_observes_a_pending_deferred_move_invalidation() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    let destination = root.path().join("destination");
    write_payload(&source, &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, _, mut io, _) = actor_with_metainfo(&session, &source, Arc::clone(&meta));
    actor.pause();
    actor.check_deferred = true;
    let (reply, _moved) = oneshot::channel();
    actor.start_move(destination.clone(), None, None, false, None, reply);
    loop {
        assert!(
            actor.mv.is_some(),
            "move ended without invalidating the record"
        );
        let event = io.recv().await.unwrap();
        if let IoEvent::MoveResumeInvalidated { result, .. } = &event {
            assert!(result.is_ok(), "{result:?}");
            assert!(actor.ckpt.in_flight);
            actor.ctx.io.send(event).unwrap();
            break;
        }
        actor.on_io(event);
        actor.advance_move();
    }

    // The durability deadline must follow the external disk worker's real clock.
    tokio::time::resume();
    actor.stop(&mut io).await.unwrap();

    assert!(!actor.ckpt.in_flight);
    let saved = record(state.path(), &meta).unwrap().data;
    assert_eq!(saved.save_path, resume::absolute(&destination));
    assert!(saved.have.none());
}

#[tokio::test]
async fn unavailable_resume_record_does_not_trigger_a_payload_probe() {
    let (_session, _state, _root, mut actor, _io) = with_checkpoint(Fault::Stat).await;
    actor.on_io(IoEvent::Checkpointed(Err(resume::CheckpointError::Record(
        io::Error::from_raw_os_error(DEVICE_LOST),
    ))));
    assert_eq!(actor.state, TorrentState::Seeding);
    assert!(actor.ckpt.dirty);
    assert!(actor.probe_schedule().is_none());
}

#[tokio::test]
async fn shutdown_observes_a_device_loss_queued_by_the_completion_flush() {
    for checkpoint_pending in [false, true] {
        let (_session, state, _root, mut actor, mut io) = with_checkpoint(Fault::Flush).await;
        let meta = Arc::clone(actor.meta.as_ref().unwrap());
        let before = record(state.path(), &meta).unwrap();
        actor.submit_complete_flush();
        let flushed = io.recv().await.unwrap();
        assert!(matches!(
            &flushed,
            IoEvent::CompleteSynced { error: Some(error), .. } if error.unavailable()
        ));
        actor.ctx.io.send(flushed).unwrap();
        if checkpoint_pending {
            actor.dispatch_checkpoint(now());
        }
        // Only the completion flush fails. Any later flush on this storage can succeed.
        actor.ctx.storage.flush().unwrap();

        actor.stop(&mut io).await.unwrap();

        assert!(actor.storage_lost.is_some());
        let after = record(state.path(), &meta).unwrap();
        assert_eq!(after.data.have, before.data.have);
        assert!(after.data.needs_revalidation);
    }
}

#[tokio::test]
async fn recheck_waiting_on_a_checkpoint_continues_after_a_file_stat_error() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
    let before = record(state.path(), &meta).unwrap();
    let (waiting, release) = hold_first_stat(&mut actor);
    actor.dispatch_checkpoint(now());
    waiting.await.unwrap();
    actor.recheck();
    assert!(actor.recheck_drain);
    release
        .send(Err(io::Error::from_raw_os_error(BAD_HANDLE)))
        .unwrap();
    let event = io.recv().await.unwrap();
    assert!(matches!(
        event,
        IoEvent::Checkpointed(Err(resume::CheckpointError::Payload(_)))
    ));
    actor.on_io(event);

    assert_eq!(actor.state, TorrentState::Checking);
    assert!(actor.recheck_drain);
    assert_eq!(record(state.path(), &meta), Some(before));
    finish_recheck(&mut actor, &mut io).await;
    assert_eq!(actor.state, TorrentState::Seeding);
    assert_eq!(actor.pieces_rechecked, 4);
}

#[tokio::test]
async fn recheck_recovers_checkpointing_after_sticky_writeback_failure() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), Arc::clone(&meta)).await;
    let old = Arc::clone(&actor.bound.as_ref().unwrap().storage);
    actor
        .ctx
        .storage
        .write(
            PieceIndex(0),
            0,
            &[Bytes::copy_from_slice(&data[0][..PIECE])],
        )
        .unwrap();
    old.fail_next_sync_data(io::Error::from_raw_os_error(BAD_HANDLE));
    actor.dispatch_checkpoint(now());
    let event = io.recv().await.unwrap();
    assert!(matches!(
        event,
        IoEvent::Checkpointed(Err(resume::CheckpointError::Payload(_)))
    ));
    actor.on_io(event);
    assert!(old.has_writeback_error());
    assert_eq!(old.flush().unwrap_err().raw_os_error(), Some(BAD_HANDLE));
    assert!(actor.file_error && actor.storage_lost.is_none());
    actor.recheck();
    finish_recheck(&mut actor, &mut io).await;

    assert_eq!(actor.state, TorrentState::Seeding);
    assert_eq!(actor.pieces_rechecked, 4);
    actor.dispatch_checkpoint(now());
    let event = io.recv().await.unwrap();
    assert!(matches!(event, IoEvent::Checkpointed(Ok(()))), "{event:?}");
    actor.on_io(event);
    let saved = record(state.path(), &meta).unwrap().data;
    assert!(saved.have.is_full());
    assert!(!saved.needs_revalidation);
}

#[tokio::test]
async fn recheck_sync_failure_replies_to_queued_file_priority_and_range_read() {
    use crate::torrent::selection::Change;

    #[cfg(unix)]
    const DISK_FULL: i32 = 28; // ENOSPC
    #[cfg(windows)]
    const DISK_FULL: i32 = 112; // ERROR_DISK_FULL

    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, mut io) = seeded_checkpoint(&session, root.path(), meta).await;
    let storage = Arc::clone(&actor.bound.as_ref().unwrap().storage);
    actor
        .ctx
        .storage
        .write(
            PieceIndex(0),
            0,
            &[Bytes::copy_from_slice(&data[0][..PIECE])],
        )
        .unwrap();
    storage.fail_next_sync_data(io::Error::from_raw_os_error(DISK_FULL));
    actor.dispatch_checkpoint(now());
    let event = io.recv().await.unwrap();
    assert!(
        matches!(
            &event,
            IoEvent::Checkpointed(Err(resume::CheckpointError::Payload(error)))
                if error.kind == io::ErrorKind::StorageFull
        ),
        "{event:?}"
    );
    actor.on_io(event);
    assert!(storage.has_writeback_error());
    assert!(actor.file_error && actor.storage_lost.is_none());

    actor.pause();
    assert!(actor.user_paused && actor.paused);
    storage.fail_next_sync_data(io::Error::from_raw_os_error(DISK_FULL));
    actor.recheck();
    actor.restart_check();
    assert!(actor.recheck_drain && actor.recheck_invalidating);
    let (reply, mut result) = oneshot::channel();
    actor.on_select(Change::One(0, Priority::High), reply);
    assert!(matches!(
        result.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert!(actor.picker.have(PieceIndex(0)));
    let (reply, mut read) = oneshot::channel();
    let (ack, queued) = oneshot::channel();
    actor.on_stream(
        StreamCmd::Read {
            file: 0,
            offset: 0,
            len: 1,
            reply,
        },
        ack,
    );
    queued.await.unwrap().unwrap();
    assert_eq!(actor.readers.len(), 1);
    assert_eq!(actor.range_reads, 0);

    let event = tokio::time::timeout(Duration::from_secs(10), io.recv())
        .await
        .expect("recheck storage I/O should finish")
        .unwrap();
    assert!(
        matches!(
            &event,
            IoEvent::RecheckStorage(Err(error)) if error.kind == io::ErrorKind::StorageFull
        ),
        "{event:?}"
    );
    actor.on_io(event);

    assert_eq!(actor.state, TorrentState::Error);
    let result = result.try_recv();
    assert!(
        matches!(&result, Ok(Err(crate::FilePriorityError::Storage(reason)))
            if Some(reason.as_str()) == actor.error.as_deref()),
        "expected the recheck storage error, got {result:?}"
    );
    let read = read.try_recv();
    assert!(
        matches!(&read, Ok(Err(crate::StreamError::Io(reason)))
            if Some(reason.as_str()) == actor.error.as_deref()),
        "expected the recheck storage error for the queued read, got {read:?}"
    );
}

pub(super) async fn finish_recheck(actor: &mut Actor, io: &mut mpsc::UnboundedReceiver<IoEvent>) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while actor.state == TorrentState::Checking {
            if actor.recheck_drain {
                actor.restart_check();
            }
            if actor.state == TorrentState::Checking {
                actor.on_io(io.recv().await.unwrap());
            }
        }
    })
    .await
    .expect("recheck finished");
}

#[tokio::test]
async fn pending_checkpoint_does_not_keep_the_session_alive_through_its_disk_pool() {
    let (_session, _state, _root, mut actor, _io) = with_checkpoint(Fault::Stat).await;
    let owners = Arc::strong_count(&actor.ctx);
    let job = actor.checkpoint_job(now(), |_| {}).unwrap();
    assert_eq!(Arc::strong_count(&actor.ctx), owners);
    drop(job);
}
