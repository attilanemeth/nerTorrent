use std::io;

use super::completion::{DEVICE_LOST, inject_completion_fault};
use super::*;

#[derive(Clone, Copy)]
enum Fault {
    Flush,
    Stat,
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
    let (mut actor, _, mut io, _) = actor_with_metainfo(&session, root.path(), meta);
    for piece in 0..actor.ctx.num_pieces {
        actor.mark_checked_piece(piece);
    }
    actor.set_state(TorrentState::Seeding);
    actor.dispatch_checkpoint(now());
    let reply = io.recv().await.unwrap();
    assert!(matches!(reply, IoEvent::Checkpointed(Ok(()))));
    actor.on_io(reply);

    match fault {
        Fault::Flush => inject_completion_fault(&mut actor, DEVICE_LOST),
        Fault::Stat => {
            // The payload flush succeeds. Only the first checkpoint stat sees the loss.
            let ctx = Arc::get_mut(&mut actor.ctx).unwrap();
            let stat = Arc::clone(&ctx.stat);
            let fail = AtomicBool::new(true);
            ctx.stat = Arc::new(move |i| {
                if fail.swap(false, Ordering::Relaxed) {
                    Err(io::Error::from_raw_os_error(DEVICE_LOST))
                } else {
                    stat(i)
                }
            });
        }
    }
    (session, state, root, actor, io)
}

async fn assert_checkpoint_marks_loss(fault: Fault) {
    let (_session, state, _root, mut actor, mut io) = with_checkpoint(fault).await;
    let meta = Arc::clone(actor.meta.as_ref().unwrap());
    let mut before = record(state.path(), &meta).unwrap();
    assert!(!before.data.needs_revalidation);
    actor.dispatch_checkpoint(now());
    let reply = io.recv().await.unwrap();
    actor.on_io(reply);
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
