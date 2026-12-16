use tokio::time::advance;

use super::*;
use crate::torrent::disk_stall::DISK_STALL_PROBE_AFTER;
use crate::torrent::maintenance::now;

#[cfg(unix)]
const DEVICE_LOST: i32 = 6; // ENXIO
#[cfg(windows)]
const DEVICE_LOST: i32 = 433; // ERROR_NO_SUCH_DEVICE
const SECOND: Duration = Duration::from_secs(1);
const SLOW_DISK: &str = "disk job slow";
const STALL_CLEARED: &str = "disk stall cleared";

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

async fn logged_tick(actor: &mut Actor, elapsed: Duration, log: &Log) {
    advance(elapsed).await;
    log.capture(|| actor.on_tick(now()));
}

async fn accept_healthy_probe(actor: &mut Actor, io: &mut mpsc::UnboundedReceiver<IoEvent>) {
    assert!(actor.disk_stall.probe.is_some());
    let reply = next_disk_event(io).await;
    assert!(matches!(
        reply,
        IoEvent::DiskStallProbed { error: None, .. }
    ));
    actor.on_io(reply);
}

fn assert_stall_logs(log: &Log, warnings: usize, cleared: usize) {
    let output = log.output();
    for (message, level, count) in [
        (SLOW_DISK, " WARN ", warnings),
        (STALL_CLEARED, " INFO ", cleared),
    ] {
        let lines: Vec<_> = output
            .lines()
            .filter(|line| line.contains(message))
            .collect();
        assert_eq!(lines.len(), count, "{output}");
        assert!(lines.iter().all(|line| line.contains(level)), "{output}");
    }
}

fn multi_piece_metainfo() -> Arc<Metainfo> {
    single_file(BLOCK_SIZE, &vec![b'x'; 2 * BLOCK_SIZE as usize + 1])
}

// Let the worker finish while the actor still sees the write as pending.
async fn hold_piece_write(
    actor: &mut Actor,
    io: &mut mpsc::UnboundedReceiver<IoEvent>,
    piece: u32,
) -> IoEvent {
    let len = actor.ctx.piece_len(piece) as usize;
    let permit = actor.shared.store.try_reserve(len).unwrap();
    actor.pieces.insert(piece, PieceState::Writing);
    actor.write_piece(piece, vec![Bytes::from(vec![b'x'; len])], permit);
    let reply = next_disk_event(io).await;
    assert!(
        matches!(reply, IoEvent::PieceWritten { piece: written, result: Ok(()), .. } if written == piece)
    );
    reply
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
    logged_tick(&mut actor, DISK_STALL_PROBE_AFTER - SECOND, &log).await;
    assert_stall_logs(&log, 0, 0);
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

    let log = Log::default();
    logged_tick(&mut actor, DISK_STALL_PROBE_AFTER, &log).await;
    assert_stall_logs(&log, 1, 0);
    accept_healthy_probe(&mut actor, &mut io).await;

    for _ in 1..5 {
        logged_tick(&mut actor, DISK_STALL_PROBE_AFTER - SECOND, &log).await;
        assert!(actor.disk_stall.probe.is_none());
        logged_tick(&mut actor, SECOND, &log).await;
        accept_healthy_probe(&mut actor, &mut io).await;
        assert_no_storage_decision(&actor, &mut io);
    }
    assert_stall_logs(&log, 1, 0);
    let output = log.output();
    assert!(
        output.contains("operation=\"verify and write piece\""),
        "{output}"
    );
    assert!(output.contains("name=payload"), "{output}");
    assert!(output.contains("age_secs=20"), "{output}");
    assert!(output.contains("large file is being prepared"), "{output}");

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
    writing.await.unwrap();
    assert!(actor.picker.have(PIECE));
}

#[tokio::test(start_paused = true)]
async fn stall_warning_rearms_after_progress() {
    let session = single_worker_session().await;
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _rx, mut io, _) =
        actor_with_metainfo(&session, dir.path(), multi_piece_metainfo());
    start_downloading(&mut actor);
    let log = Log::default();

    let first = hold_piece_write(&mut actor, &mut io, 0).await;
    logged_tick(&mut actor, DISK_STALL_PROBE_AFTER, &log).await;
    accept_healthy_probe(&mut actor, &mut io).await;
    assert_stall_logs(&log, 1, 0);

    let second = hold_piece_write(&mut actor, &mut io, 1).await;
    actor.on_io(first);
    logged_tick(&mut actor, SECOND, &log).await;
    assert_stall_logs(&log, 1, 1);
    assert!(actor.disk_stall.probe.is_none());

    logged_tick(&mut actor, DISK_STALL_PROBE_AFTER - SECOND, &log).await;
    accept_healthy_probe(&mut actor, &mut io).await;
    assert_stall_logs(&log, 2, 1);

    actor.on_io(second);
    logged_tick(&mut actor, SECOND, &log).await;
    logged_tick(&mut actor, DISK_STALL_PROBE_AFTER, &log).await;
    assert_stall_logs(&log, 2, 2);
}

#[tokio::test(start_paused = true)]
async fn overlapping_stalled_writes_share_one_warning() {
    let session = single_worker_session().await;
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _rx, mut io, _) =
        actor_with_metainfo(&session, dir.path(), multi_piece_metainfo());
    start_downloading(&mut actor);
    let log = Log::default();

    let first = hold_piece_write(&mut actor, &mut io, 0).await;
    advance(SECOND).await;
    let second = hold_piece_write(&mut actor, &mut io, 1).await;
    logged_tick(&mut actor, DISK_STALL_PROBE_AFTER - SECOND, &log).await;
    accept_healthy_probe(&mut actor, &mut io).await;
    assert_stall_logs(&log, 1, 0);

    // Both writes have reached the threshold when the first reply is handled.
    advance(SECOND).await;
    actor.on_io(first);
    log.capture(|| actor.on_tick(now()));
    logged_tick(&mut actor, DISK_STALL_PROBE_AFTER - SECOND, &log).await;
    accept_healthy_probe(&mut actor, &mut io).await;
    assert_stall_logs(&log, 1, 0);

    actor.on_io(second);
    logged_tick(&mut actor, SECOND, &log).await;
    assert_stall_logs(&log, 1, 1);
}

#[tokio::test(start_paused = true)]
async fn healthy_probes_do_not_hide_later_device_loss() {
    let session = single_worker_session().await;
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _rx, mut io, _) = actor(&session, dir.path());
    start_downloading(&mut actor);
    let (writing, allow_write) = gate_next_write(&mut actor, None);
    receive_piece(&mut actor, 0, b"x");
    let log = Log::default();

    for _ in 0..3 {
        logged_tick(&mut actor, DISK_STALL_PROBE_AFTER, &log).await;
        accept_healthy_probe(&mut actor, &mut io).await;
        assert_no_storage_decision(&actor, &mut io);
    }

    root_fault(&actor, DEVICE_LOST);
    logged_tick(&mut actor, DISK_STALL_PROBE_AFTER, &log).await;
    let reply = next_disk_event(&mut io).await;
    assert!(
        matches!(&reply, IoEvent::DiskStallProbed { error: Some(error), .. } if error.unavailable())
    );
    actor.on_io(reply);
    assert_waiting_for_storage(&actor);
    assert_stall_logs(&log, 1, 0);

    allow_write.send(()).unwrap();
    writing.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn new_storage_generation_can_report_a_new_stall() {
    let session = single_worker_session().await;
    let dir = tempfile::tempdir().unwrap();
    let new_dir = tempfile::tempdir().unwrap();
    let (mut actor, _rx, mut io, _) =
        actor_with_metainfo(&session, dir.path(), multi_piece_metainfo());
    start_downloading(&mut actor);
    let log = Log::default();

    let first = hold_piece_write(&mut actor, &mut io, 0).await;
    root_fault(&actor, DEVICE_LOST);
    let old_generation = actor.storage_generation;
    logged_tick(&mut actor, DISK_STALL_PROBE_AFTER, &log).await;
    let stale = next_disk_event(&mut io).await;
    assert!(
        matches!(&stale, IoEvent::DiskStallProbed { storage_generation, error: Some(error), .. }
        if *storage_generation == old_generation && error.unavailable())
    );
    assert_stall_logs(&log, 1, 0);
    actor.on_io(first);

    let old = actor.bound.clone().unwrap();
    let root = SaveDirectory::open(new_dir.path()).unwrap();
    let prepared = actor
        .ctx
        .storage
        .layout()
        .clone()
        .output_path_keys_in(&root)
        .unwrap();
    let storage = actor.shared.bound_storage(prepared, actor.preallocation);
    actor.swap_storage(&old, storage, new_dir.path().to_path_buf());
    assert_ne!(actor.storage_generation, old_generation);

    let second = hold_piece_write(&mut actor, &mut io, 1).await;
    logged_tick(&mut actor, DISK_STALL_PROBE_AFTER, &log).await;
    assert_stall_logs(&log, 2, 0);

    // The old reply releases the slot without deciding the new binding's fate.
    actor.on_io(stale);
    assert_no_storage_decision(&actor, &mut io);
    log.capture(|| actor.on_tick(now()));
    accept_healthy_probe(&mut actor, &mut io).await;
    assert_stall_logs(&log, 2, 0);

    actor.on_io(second);
    logged_tick(&mut actor, SECOND, &log).await;
    assert_stall_logs(&log, 2, 1);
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
    assert!(!output.contains(SLOW_DISK), "one probe at a time: {output}");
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
