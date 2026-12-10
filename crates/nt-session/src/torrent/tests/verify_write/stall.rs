use tokio::time::advance;

use super::*;
use crate::torrent::disk_stall::DISK_STALL_PROBE_AFTER;
use crate::torrent::maintenance::now;

#[cfg(unix)]
const DEVICE_LOST: i32 = 6; // ENXIO
#[cfg(windows)]
const DEVICE_LOST: i32 = 433; // ERROR_NO_SUCH_DEVICE
const SECOND: Duration = Duration::from_secs(1);

fn root_fault(actor: &Actor, code: i32) {
    actor
        .ctx
        .storage_check
        .as_ref()
        .unwrap()
        .fault
        .store(code, Ordering::Relaxed);
}

fn assert_waiting_for_storage(actor: &Actor) {
    assert!(actor.storage_lost.is_some());
    assert!(
        actor
            .error
            .as_ref()
            .unwrap()
            .contains("Waiting for it to come back")
    );
    assert_eq!(actor.disk_errors, 0);
}

async fn tick(actor: &mut Actor, elapsed: Duration) {
    advance(elapsed).await;
    actor.on_tick(now());
}

#[tokio::test(start_paused = true)]
async fn stalled_write_enters_storage_wait_and_revalidates_after_drain() {
    let session = single_worker_session().await;
    let dir = tempfile::tempdir().unwrap();
    let data = vec![b'x'; BLOCK_SIZE as usize + 1];
    std::fs::write(dir.path().join("payload"), &data).unwrap();
    let meta = single_file(BLOCK_SIZE, &data);
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, dir.path(), meta);
    start_downloading(&mut actor);
    actor.mark_checked_piece(0);

    let (writing, allow_write) = gate_next_write(&mut actor, None);
    let permit = actor.shared.store.try_reserve(1).unwrap();
    actor.pieces.insert(1, PieceState::Writing);
    actor.write_piece(1, vec![Bytes::from_static(b"x")], permit);
    root_fault(&actor, DEVICE_LOST);

    let log = Log::default();
    advance(DISK_STALL_PROBE_AFTER - SECOND).await;
    log.capture(|| actor.on_tick(now()));
    assert!(!log.output().contains("disk job stalled"));
    assert_eq!(actor.state, TorrentState::Downloading);
    tick(&mut actor, SECOND).await;
    let event = next_disk_event(&mut io).await;
    assert!(
        matches!(&event, IoEvent::DiskStallProbed { error: Some(error), .. } if error.unavailable())
    );
    log.capture(|| actor.on_io(event));
    assert_waiting_for_storage(&actor);
    assert!(log.output().contains("the save location is unavailable"));
    writing.await.unwrap();

    root_fault(&actor, 0);
    assert!(actor.probe_storage_now(false));
    actor.on_tick(now());
    let event = next_disk_event(&mut io).await;
    assert!(matches!(&event, IoEvent::StorageProbed(result) if result.is_ok()));
    actor.on_io(event);
    assert_waiting_for_storage(&actor);
    assert_eq!(actor.storage_generation, 0);

    allow_write.send(()).unwrap();
    let event = next_disk_event(&mut io).await;
    assert!(matches!(
        event,
        IoEvent::PieceWritten { result: Ok(()), .. }
    ));
    actor.on_io(event);
    actor.on_tick(now());
    assert_eq!(actor.storage_generation, 1);
    assert_eq!(actor.state, TorrentState::Checking);
    while actor.state == TorrentState::Checking {
        actor.on_io(next_disk_event(&mut io).await);
    }
    assert_eq!(actor.state, TorrentState::Downloading);
    assert!(actor.storage_lost.is_none());
    assert!(actor.error.is_none());
    assert!(
        actor.picker.have(PIECE),
        "the pre-loss have-set was revalidated"
    );
    assert!(!actor.picker.have(PieceIndex(1)));
}

#[tokio::test(start_paused = true)]
async fn stalled_verify_write_on_healthy_root_limits_probes_and_keeps_downloading() {
    let session = single_worker_session().await;
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _rx, mut io, _) = actor(&session, dir.path());
    start_downloading(&mut actor);
    let (writing, allow_write) = gate_next_write(&mut actor, None);
    receive_piece(&mut actor, 0, b"x");
    tick(&mut actor, DISK_STALL_PROBE_AFTER).await;
    let reply = next_disk_event(&mut io).await;
    assert!(matches!(
        reply,
        IoEvent::DiskStallProbed { error: None, .. }
    ));
    writing.await.unwrap();

    // The actor still owns the probe slot until it consumes the reply (or the probe expires).
    let log = Log::default();
    advance(DISK_STALL_PROBE_AFTER - SECOND).await;
    log.capture(|| actor.on_tick(now()));
    assert!(!log.output().contains("disk job stalled"));
    log.capture(|| actor.on_io(reply));
    assert_eq!(actor.state, TorrentState::Downloading);
    assert!(actor.storage_lost.is_none());
    assert!(actor.error.is_none());

    advance(DISK_STALL_PROBE_AFTER - SECOND).await;
    log.capture(|| actor.on_tick(now()));
    assert!(!log.output().contains("disk job stalled"));
    advance(SECOND).await;
    log.capture(|| actor.on_tick(now()));
    let reply = next_disk_event(&mut io).await;
    assert!(matches!(
        reply,
        IoEvent::DiskStallProbed { error: None, .. }
    ));
    actor.on_io(reply);
    let output = log.output();
    assert_eq!(output.matches("disk job stalled").count(), 1, "{output}");
    assert!(output.contains("verify and write piece"), "{output}");
    assert!(output.contains("age_secs="), "{output}");
    assert_eq!(actor.state, TorrentState::Downloading);

    allow_write.send(()).unwrap();
    let event = next_disk_event(&mut io).await;
    assert!(matches!(
        event,
        IoEvent::VerifyWritten {
            outcome: Outcome::Written(Ok(())),
            ..
        }
    ));
    actor.on_io(event);
    assert!(actor.picker.have(PIECE));
}

#[tokio::test(start_paused = true)]
async fn device_loss_write_error_enters_storage_wait_on_first_failure() {
    let session = single_worker_session().await;
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _rx, mut io, _) = actor(&session, dir.path());
    start_downloading(&mut actor);
    let (writing, allow_write) =
        gate_next_write(&mut actor, Some(io::Error::from_raw_os_error(DEVICE_LOST)));
    root_fault(&actor, DEVICE_LOST);

    receive_piece(&mut actor, 0, b"x");
    allow_write.send(()).unwrap();
    let event = next_disk_event(&mut io).await;
    writing.await.unwrap();
    assert!(
        matches!(&event, IoEvent::VerifyWritten { outcome: Outcome::Written(Err(error)), .. } if error.unavailable())
    );
    actor.on_io(event);
    assert_waiting_for_storage(&actor);
    assert!(!actor.picker.have(PIECE));
}

/// Starts a stalled verify-write and its root probe, returns the probe's reply held back:
/// holding it stands in for a root check that hangs (removed device) or queues behind
/// writeback (slow healthy disk).
async fn held_probe_reply(
    actor: &mut Actor,
    io: &mut mpsc::UnboundedReceiver<IoEvent>,
    root_code: i32,
) -> IoEvent {
    root_fault(actor, root_code);
    tick(actor, DISK_STALL_PROBE_AFTER).await;
    let reply = next_disk_event(io).await;
    assert!(matches!(reply, IoEvent::DiskStallProbed { .. }));
    root_fault(actor, 0);
    reply
}

fn assert_no_storage_decision(actor: &Actor, io: &mut mpsc::UnboundedReceiver<IoEvent>) {
    assert!(actor.storage_lost.is_none());
    assert!(actor.error.is_none());
    assert_eq!(actor.state, TorrentState::Downloading);
    // A storage-loss decision would also write the revalidation marker.
    while let Ok(event) = io.try_recv() {
        assert!(!matches!(event, IoEvent::StorageLossRecorded { .. }));
    }
}

#[tokio::test(start_paused = true)]
async fn slow_root_probe_only_warns_and_its_error_reply_still_decides() {
    let session = single_worker_session().await;
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _rx, mut io, _) = actor(&session, dir.path());
    start_downloading(&mut actor);
    let (writing, allow_write) = gate_next_write(&mut actor, None);
    receive_piece(&mut actor, 0, b"x");
    let late = held_probe_reply(&mut actor, &mut io, DEVICE_LOST).await;

    let log = Log::default();
    advance(DISK_STALL_PROBE_AFTER).await;
    log.capture(|| actor.on_tick(now()));
    advance(DISK_STALL_PROBE_AFTER * 3).await;
    log.capture(|| actor.on_tick(now()));
    let output = log.output();
    assert_eq!(
        output.matches("storage check did not finish").count(),
        1,
        "{output}"
    );
    assert!(
        !output.contains("disk job stalled"),
        "one probe at a time: {output}"
    );
    assert_no_storage_decision(&actor, &mut io);
    assert!(
        actor.disk_stall.probe.is_some(),
        "the slow probe keeps its slot"
    );

    // The check finally returns the device-loss error: that, not the delay, decides.
    actor.on_io(late);
    assert_waiting_for_storage(&actor);
    assert!(actor.disk_stall.probe.is_none());

    allow_write.send(()).unwrap();
    writing.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn slow_healthy_root_probe_rearms_without_side_effects() {
    let session = single_worker_session().await;
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _rx, mut io, _) = actor(&session, dir.path());
    start_downloading(&mut actor);
    let (writing, allow_write) = gate_next_write(&mut actor, None);
    receive_piece(&mut actor, 0, b"x");
    let late = held_probe_reply(&mut actor, &mut io, 0).await;
    tick(&mut actor, DISK_STALL_PROBE_AFTER * 2).await;
    assert_no_storage_decision(&actor, &mut io);

    actor.on_io(late);
    assert_no_storage_decision(&actor, &mut io);
    assert!(actor.disk_stall.probe.is_none());
    // Re-armed: no new probe before another full interval, one right after it.
    tick(&mut actor, DISK_STALL_PROBE_AFTER - SECOND).await;
    assert!(actor.disk_stall.probe.is_none());
    tick(&mut actor, SECOND).await;
    assert!(actor.disk_stall.probe.is_some());
    let reply = next_disk_event(&mut io).await;
    actor.on_io(reply);
    assert_no_storage_decision(&actor, &mut io);

    allow_write.send(()).unwrap();
    writing.await.unwrap();
}
