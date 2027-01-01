//! A save location that disappears and comes back (`torrent/rebind.rs`).

#[cfg(any(unix, windows))]
mod checkpoint;
#[cfg(any(unix, windows))]
mod completion;

use std::fs;
use std::path::Path;
use std::time::SystemTime;

use tokio::time::advance;

use super::super::maintenance::now;
use super::*;

const PIECE: usize = 16384;
/// Two files of two pieces each: pieces 0-1 are `a`, pieces 2-3 are `b`.
const FILE: usize = 2 * PIECE;
fn lost(operation: &'static str) -> DiskErr {
    DiskErr::root_error(operation, std::io::Error::other("save device disconnected"))
}

#[cfg(any(unix, windows))]
fn fail_root_check(actor: &Actor) {
    actor
        .ctx
        .storage_check
        .as_ref()
        .unwrap()
        .fault
        .store(completion::DEVICE_LOST, Ordering::Relaxed);
}

#[cfg(any(unix, windows))]
fn simulated_loss(actor: &Actor) -> DiskErr {
    fail_root_check(actor);
    actor.ctx.disk_payload().error(
        "read range",
        None,
        &std::io::Error::from_raw_os_error(completion::DEVICE_LOST),
        true,
    )
}

fn content(seed: u8) -> Vec<u8> {
    (0..FILE)
        .map(|i| (i as u8).wrapping_mul(seed) ^ seed)
        .collect()
}

fn two_files() -> (Arc<Metainfo>, [Vec<u8>; 2]) {
    named_two_files("pay")
}

fn named_two_files(name: &str) -> (Arc<Metainfo>, [Vec<u8>; 2]) {
    let data = [content(3), content(7)];
    let all: Vec<u8> = data.iter().flatten().copied().collect();
    let pieces: Vec<u8> = all.chunks(PIECE).flat_map(|c| nt_hash::sha1(c).0).collect();
    let file = |name: &str| {
        OwnedValue::dict()
            .with("path", OwnedValue::List(vec![name.into()]))
            .with("length", FILE as i64)
    };
    let info = OwnedValue::dict()
        .with("name", name)
        .with("piece length", PIECE as i64)
        .with("pieces", pieces)
        .with("files", OwnedValue::List(vec![file("a"), file("b")]));
    let bytes = OwnedValue::dict().with("info", info).to_bytes();
    (
        Arc::new(Metainfo::from_bytes(&bytes).expect("metainfo")),
        data,
    )
}

fn mtime() -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000)
}

/// Writes the payload under `save/pay` with a fixed mtime (what a remounted copy of the
/// same volume looks like).
fn write_payload(save: &Path, data: &[Vec<u8>; 2]) {
    fs::create_dir_all(save.join("pay")).unwrap();
    for (name, bytes) in ["a", "b"].iter().zip(data) {
        let path = save.join("pay").join(name);
        fs::write(&path, bytes).unwrap();
        fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(mtime())
            .unwrap();
    }
}

fn tampered_payload(data: &[Vec<u8>; 2]) -> [Vec<u8>; 2] {
    let mut tampered = data.clone();
    tampered[0][5] ^= 0xff;
    tampered
}

fn config(state: &Path) -> SessionConfig {
    SessionConfig {
        state_dir: Some(state.to_path_buf()),
        checkpoint_interval: Duration::from_secs(1),
        ..session_config()
    }
}

/// Lets blocking jobs and virtual time move until `done` holds.
async fn until(
    stats: &watch::Receiver<TorrentStats>,
    what: &str,
    done: impl Fn(&TorrentStats) -> bool,
) {
    for _ in 0..800 {
        if done(&stats.borrow()) {
            return;
        }
        advance(Duration::from_millis(250)).await;
        std::thread::sleep(Duration::from_millis(2));
        tokio::task::yield_now().await;
    }
    panic!("never reached: {what}: {:?}", stats.borrow());
}

fn record(state: &Path, meta: &Metainfo) -> Option<nt_resume::ResumeRecord> {
    nt_resume::load_record(&resume::dir(state), meta.info_hash).unwrap()
}

struct Run {
    io: mpsc::UnboundedSender<IoEvent>,
    tx: mpsc::Sender<TorrentMsg>,
    stats: watch::Receiver<TorrentStats>,
    join: tokio::task::JoinHandle<Actor>,
}

impl Run {
    fn start(
        mut actor: Actor,
        mut rx: mpsc::Receiver<TorrentMsg>,
        mut io_rx: mpsc::UnboundedReceiver<IoEvent>,
        stats: watch::Receiver<TorrentStats>,
    ) -> Self {
        let tx = actor.ctx.events.clone();
        let io = actor.ctx.io.clone();
        actor.start_check();
        let join = tokio::spawn(async move {
            if let Some(reply) = actor.run_maintenance_loop(&mut rx, &mut io_rx).await {
                reply.complete(actor.stop(&mut io_rx).await, Vec::new());
            }
            actor
        });
        Self {
            io,
            tx,
            stats,
            join,
        }
    }

    async fn stop(self) -> Actor {
        // These fixtures use virtual time for recovery. The external disk worker
        // needs real time to finish the final checkpoint before its deadline.
        tokio::time::resume();
        let (reply, stopped) = oneshot::channel();
        self.tx
            .send(TorrentMsg::Shutdown(ShutdownRequest::Plain(reply)))
            .await
            .unwrap();
        let result = stopped.await.unwrap();
        let actor = self.join.await.unwrap();
        tokio::time::pause();
        result.unwrap();
        actor
    }
}

/// A seeding torrent over `save`, its record on disk, then the volume "goes away": the
/// error that a vanished volume produces is reported to the actor.
async fn seeding_then_lost(
    save: &Path,
    state: &Path,
    meta: &Arc<Metainfo>,
) -> (Run, Session, nt_resume::ResumeRecord) {
    let session = Session::new(config(state)).await.unwrap();
    let (actor, rx, io_rx, stats) = actor_with_metainfo(&session, save, Arc::clone(meta));
    let error = simulated_loss(&actor);
    let loss_message = error.msg.clone();
    let run = Run::start(actor, rx, io_rx, stats);
    until(&run.stats, "seeding", |s| s.state == TorrentState::Seeding).await;
    for _ in 0..400 {
        if record(state, meta).is_some() {
            break;
        }
        advance(Duration::from_millis(250)).await;
        std::thread::sleep(Duration::from_millis(2));
    }
    let before = record(state, meta).expect("record written");
    assert_eq!(before.data.have.count_ones(), 4);
    run.io
        .send(IoEvent::RangeReadFailed {
            generation: 0,
            error,
        })
        .unwrap();
    until(&run.stats, "error", |s| s.state == TorrentState::Error).await;
    let message = run.stats.borrow().error.clone().unwrap();
    assert!(
        message.starts_with("Save location unavailable: "),
        "{message}"
    );
    assert!(message.contains(&save.display().to_string()), "{message}");
    assert!(
        message.contains(&loss_message) && message.contains("come back"),
        "{message}"
    );
    (run, session, before)
}

fn assert_rehashed(stats: &TorrentStats) {
    assert_eq!(stats.state, TorrentState::Downloading);
    assert_eq!(stats.pieces_have, 3);
    assert_eq!(stats.pieces_rechecked, 4);
    assert_eq!(stats.pieces_resumed, 0);
    assert_eq!(stats.error, None);
}

fn assert_recovered_checkpoint(state: &Path, meta: &Metainfo, missing: u32) {
    let after = record(state, meta).unwrap().data;
    assert!(!after.needs_revalidation);
    assert_eq!(after.have.count_ones(), 3);
    assert!(!after.have.get(missing));
    assert!(
        after
            .files
            .iter()
            .all(|f| f.size == FILE as u64 && f.mtime.is_some())
    );
}

/// The volume is replaced: the old directory is gone from its name and a new one (another
/// inode, as after a remount) holds copies with the same sizes and mtimes.
fn remount(save: &Path, data: &[Vec<u8>; 2]) {
    let away = save.with_extension("old");
    rename_when_released(save, &away);
    write_payload(save, data);
}

/// Moves the lost save directory away. The torrent closes its files there on a blocking
/// thread right after the loss; until then Windows refuses to rename a directory with a file
/// open under it, so this waits for that (and fails if the handles are never released).
fn rename_when_released(from: &Path, to: &Path) {
    for _ in 0..500 {
        match fs::rename(from, to) {
            Ok(()) => return,
            Err(error) if cfg!(windows) && error.kind() == std::io::ErrorKind::PermissionDenied => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(error) => panic!("rename {}: {error}", from.display()),
        }
    }
    panic!(
        "{} is still in use: the torrent kept its files open",
        from.display()
    );
}

#[tokio::test(start_paused = true)]
async fn a_remounted_volume_rehashes_pieces_with_unchanged_mtimes() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let save = root.path().join("save");
    write_payload(&save, &data);
    let (run, _session, mut before) = seeding_then_lost(&save, state.path(), &meta).await;

    // Gone for a while: probes fail. Only the marker changes in the record.
    rename_when_released(&save, &save.with_extension("old"));
    until(&run.stats, "resume record marked", |_| {
        record(state.path(), &meta).unwrap().data.needs_revalidation
    })
    .await;
    advance(Duration::from_secs(70)).await;
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(run.stats.borrow().state, TorrentState::Error);
    before.data.needs_revalidation = true;
    assert_eq!(record(state.path(), &meta).unwrap(), before);

    fs::remove_dir_all(save.with_extension("old")).unwrap_or(());
    // The replacement has the recorded file lengths and mtimes, with one corrupt piece.
    write_payload(&save, &tampered_payload(&data));
    until(&run.stats, "check finished", |s| {
        matches!(s.state, TorrentState::Downloading | TorrentState::Seeding)
    })
    .await;
    assert_rehashed(&run.stats.borrow());
    until(&run.stats, "new checkpoint", |_| {
        !record(state.path(), &meta).unwrap().data.needs_revalidation
    })
    .await;
    let actor = run.stop().await;
    assert!(actor.storage_lost.is_none());
    assert_recovered_checkpoint(state.path(), &meta, 0);
}

#[tokio::test(start_paused = true)]
async fn files_with_changed_and_unchanged_mtimes_are_both_rechecked() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let save = root.path().join("save");
    write_payload(&save, &data);
    let (run, _session, _) = seeding_then_lost(&save, state.path(), &meta).await;

    let mut changed = data.clone();
    changed[1][100] ^= 0xff;
    remount(&save, &changed);
    // The new mtime of `b` differs from the record's; `a` is as before.
    fs::File::options()
        .write(true)
        .open(save.join("pay/b"))
        .unwrap()
        .set_modified(mtime() + Duration::from_secs(60))
        .unwrap();
    until(&run.stats, "downloading again", |s| {
        s.state == TorrentState::Downloading
    })
    .await;
    assert_eq!(
        run.stats.borrow().pieces_have,
        3,
        "the flipped byte fails piece 2 only"
    );
    assert_rehashed(&run.stats.borrow());
    until(&run.stats, "new checkpoint", |_| {
        !record(state.path(), &meta).unwrap().data.needs_revalidation
    })
    .await;
    run.stop().await;
    assert_recovered_checkpoint(state.path(), &meta, 2);
}

#[tokio::test(start_paused = true)]
async fn a_recheck_while_the_location_is_gone_probes_at_once_and_checks_everything() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let save = root.path().join("save");
    write_payload(&save, &data);
    let (run, _session, _) = seeding_then_lost(&save, state.path(), &meta).await;
    remount(&save, &data);
    let (reply, _done) = oneshot::channel();
    run.tx
        .send(TorrentMsg::Control(Ctl::Recheck, reply))
        .await
        .unwrap();
    until(&run.stats, "seeding again", |s| {
        s.state == TorrentState::Seeding
    })
    .await;
    let actor = run.stop().await;
    assert_eq!(actor.pieces_rechecked, 4, "the usual full recheck");
}

#[tokio::test(start_paused = true)]
async fn storage_loss_publishes_waiting_on_first_error() {
    let (meta, _) = two_files();
    let root = tempfile::tempdir().unwrap();
    let session = session().await;
    let (mut actor, _rx, _io, mut stats) = actor_with_metainfo(&session, root.path(), meta);
    actor.set_state(TorrentState::Seeding);
    actor.durable = true;
    actor.publish();
    assert_eq!(stats.borrow_and_update().state, TorrentState::Seeding);

    actor.fail_storage_unavailable(&lost("flush"));

    assert!(stats.has_changed().unwrap());
    let stats = stats.borrow_and_update();
    assert_eq!(stats.state, TorrentState::Error);
    assert!(stats.waiting_for_storage);
    assert!(!stats.is_terminal_error());
    assert!(!stats.durable);
}

#[tokio::test(start_paused = true)]
async fn fatal_error_clears_storage_wait() {
    let (meta, _) = two_files();
    let root = tempfile::tempdir().unwrap();
    let session = session().await;
    let (mut actor, _rx, _io, stats) = actor_with_metainfo(&session, root.path(), meta);
    actor.fail_storage_unavailable(&lost("read"));
    assert!(stats.borrow().waiting_for_storage);
    assert!(actor.probe_schedule().is_some());

    actor.fail("payload file is corrupt".to_owned());

    assert!(!stats.borrow().waiting_for_storage);
    assert!(stats.borrow().is_terminal_error());
    assert!(actor.probe_schedule().is_none());
}

#[tokio::test(start_paused = true)]
async fn probes_back_off_from_five_to_sixty_seconds() {
    let (meta, _) = two_files();
    let root = tempfile::tempdir().unwrap();
    let save = root.path().join("never-created");
    fs::create_dir_all(&save).unwrap();
    let session = session().await;
    let (mut actor, _rx, mut io_rx, _stats) = actor_with_metainfo(&session, &save, meta);
    let t0 = now();
    actor.fail_storage_unavailable(&lost("read"));
    let (due, interval, probing) = actor.probe_schedule().unwrap();
    assert_eq!(
        (due - t0, interval, probing),
        (Duration::from_secs(5), Duration::from_secs(5), false)
    );

    // Not due yet: nothing is started.
    actor.storage_tick(t0 + Duration::from_secs(4));
    assert!(!actor.probe_schedule().unwrap().2);
    // The save path does not exist (and is never created by a probe): every probe fails.
    fs::remove_dir_all(&save).unwrap();
    let mut gaps = Vec::new();
    for _ in 0..6 {
        let (due, _, _) = actor.probe_schedule().unwrap();
        advance(due.saturating_duration_since(now())).await;
        actor.storage_tick(now());
        assert!(actor.probe_schedule().unwrap().2, "probing");
        let Some(IoEvent::StorageProbed(result)) = io_rx.recv().await else {
            panic!("a probe result");
        };
        assert!(result.is_err());
        actor.on_storage_probed(*result);
        gaps.push(actor.probe_schedule().unwrap().0 - now());
    }
    assert_eq!(gaps, [10, 20, 40, 60, 60, 60].map(Duration::from_secs));
    assert!(!save.exists(), "a probe never creates the save path");
    // `resume` and `recheck` probe at the next tick.
    actor.resume();
    actor.storage_tick(now());
    assert!(actor.probe_schedule().unwrap().2);
}

#[tokio::test(start_paused = true)]
async fn range_reads_fail_while_waiting_even_with_a_pre_loss_have_bit() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    let save = root.path().join("save");
    write_payload(&save, &data);
    let session = session().await;
    let (mut actor, _rx, _io, _stats) = actor_with_metainfo(&session, &save, meta);
    actor.mark_checked_piece(0);
    actor.set_state(TorrentState::Downloading);
    let error = simulated_loss(&actor);
    actor.on_io(IoEvent::RangeReadFailed {
        generation: 0,
        error,
    });
    assert_eq!(actor.state, TorrentState::Error);
    assert!(actor.storage_lost.is_some());
    assert!(
        actor
            .error
            .as_deref()
            .unwrap()
            .contains("Waiting for it to come back")
    );
    assert!(actor.picker.have(PieceIndex(0)));
    assert_eq!(
        queue_piece_read(&mut actor, 0).await.await.unwrap(),
        Err(crate::StreamError::storage_unavailable())
    );
    assert_eq!(actor.range_reads, 0);
}

#[tokio::test(start_paused = true)]
async fn range_read_refuses_completed_bytes_after_storage_loss() {
    assert_stale_range_read_rejected(true).await;
}

#[tokio::test(start_paused = true)]
async fn range_read_refuses_completed_bytes_from_an_old_storage_generation() {
    assert_stale_range_read_rejected(false).await;
}

async fn assert_stale_range_read_rejected(lose_storage: bool) {
    let (meta, data) = two_files();
    let dir = tempfile::tempdir().unwrap();
    write_payload(dir.path(), &data);
    let session = session().await;
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, dir.path(), meta);
    actor.mark_checked_piece(0);
    actor.set_state(TorrentState::Downloading);

    let mut read = queue_piece_read(&mut actor, 0).await;
    let complete = io.recv().await.unwrap();
    assert!(matches!(
        &complete,
        IoEvent::RangeReadDone { result: Ok(bytes), .. } if bytes == &data[0][..8]
    ));
    assert_eq!(read.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    if lose_storage {
        actor.fail_storage_unavailable(&lost("read"));
        assert!(actor.storage_lost.is_some());
    } else {
        // Isolate the generation check from the storage-lost state.
        actor.storage_generation += 1;
    }
    assert_eq!(actor.range_reads, 1);
    assert_eq!(session.shared.store.reserved_bytes(), 8);

    actor.on_io(complete);
    assert_eq!(
        read.try_recv().unwrap(),
        Err(crate::StreamError::storage_unavailable())
    );
    assert_eq!(actor.range_reads, 0);
    assert_eq!(session.shared.store.reserved_bytes(), 0);
}

#[tokio::test(start_paused = true)]
async fn chunk_completions_are_fenced_by_loss_and_storage_generation() {
    for lose_storage in [false, true] {
        let (meta, data) = two_files();
        let dir = tempfile::tempdir().unwrap();
        write_payload(dir.path(), &data);
        let session = session().await;
        let (mut actor, mut mailbox, mut io, _) = actor_with_metainfo(&session, dir.path(), meta);
        actor.mark_checked_piece(0);
        actor.set_state(TorrentState::Downloading);
        let payload = Arc::new(tokio::sync::Semaphore::new(2 * crate::MAX_READ_CHUNK));
        let reader =
            open_verified_reader(&mut actor, &mut mailbox, Arc::clone(&payload), None).await;
        let mut read = std::pin::pin!(reader.pull(0, 8));
        dispatch_reader_request(&mut actor, &mut mailbox, read.as_mut()).await;
        let complete = next_disk_event(&mut io).await;
        assert!(matches!(complete, IoEvent::ChunkDone(_)));
        assert_eq!(actor.range_reads, 1);
        assert_eq!(session.shared.store.reserved_bytes(), 8);

        if lose_storage {
            actor.fail_storage_unavailable(&lost("read"));
        } else {
            actor.storage_generation += 1;
        }
        actor.on_io(complete);
        assert_eq!(read.await, Err(crate::ReaderError::StorageUnavailable));
        assert_eq!(actor.range_reads, 0);
        assert_eq!(session.shared.store.reserved_bytes(), 0);
        assert_eq!(payload.available_permits(), 2 * crate::MAX_READ_CHUNK);
    }
}

#[tokio::test(start_paused = true)]
async fn a_missing_save_root_is_not_created_and_rehashes_saved_pieces_on_return() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let save = root.path().join("save");
    write_payload(&save, &data);
    // A first run leaves a record that trusts all four pieces.
    {
        let session = Session::new(config(state.path())).await.unwrap();
        let handle = session.add_torrent((*meta).clone(), &save).unwrap();
        for _ in 0..800 {
            if handle.stats().state == TorrentState::Seeding
                && record(state.path(), &meta).is_some()
            {
                break;
            }
            advance(Duration::from_millis(250)).await;
            std::thread::sleep(Duration::from_millis(2));
        }
        // Shutdown's timeout must give the dedicated disk worker real time to finish.
        tokio::time::resume();
        handle.try_shutdown().await.unwrap();
        session.try_shutdown().await.unwrap();
        tokio::time::pause();
    }
    let mut before = record(state.path(), &meta).unwrap();
    assert!(before.data.have.is_full());
    assert!(!before.data.needs_revalidation);
    before.data.needs_revalidation = true;

    // The volume is not there at the next start.
    let away = root.path().join("away");
    fs::rename(&save, &away).unwrap();
    let session = Session::new(config(state.path())).await.unwrap();
    let handle = session.add_torrent((*meta).clone(), &save).unwrap();
    assert!(!save.exists(), "the save root is not created");
    for _ in 0..40 {
        if handle.stats().state == TorrentState::Error {
            break;
        }
        advance(Duration::from_millis(250)).await;
        std::thread::sleep(Duration::from_millis(2));
    }
    let stats = handle.stats();
    assert_eq!(stats.state, TorrentState::Error);
    assert!(stats.waiting_for_storage);
    assert!(!stats.is_terminal_error());
    let message = stats.error.unwrap();
    assert!(
        message.starts_with("Save location unavailable: "),
        "{message}"
    );
    assert!(message.contains("come back"), "{message}");
    for _ in 0..400 {
        if record(state.path(), &meta).unwrap().data.needs_revalidation {
            break;
        }
        advance(Duration::from_millis(250)).await;
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(!save.exists(), "probes never create it either");
    assert_eq!(record(state.path(), &meta).unwrap(), before);

    // One byte changed while the volume was away. Sizes and mtimes still match.
    fs::rename(&away, &save).unwrap();
    write_payload(&save, &tampered_payload(&data));
    for _ in 0..800 {
        if matches!(
            handle.stats().state,
            TorrentState::Downloading | TorrentState::Seeding
        ) {
            break;
        }
        advance(Duration::from_millis(250)).await;
        std::thread::sleep(Duration::from_millis(2));
    }
    assert_rehashed(&handle.stats());
    // The rehash can finish before the checkpoint. A paused clock can jump to
    // the shutdown deadline while the disk worker is still writing the record.
    tokio::time::resume();
    handle.try_shutdown().await.unwrap();
    assert_recovered_checkpoint(state.path(), &meta, 0);
    session.try_shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn restarting_after_shutdown_while_unplugged_rehashes_the_marked_checkpoint() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let save = root.path().join("save");
    write_payload(&save, &data);
    let (run, session, mut before) = seeding_then_lost(&save, state.path(), &meta).await;
    rename_when_released(&save, &save.with_extension("old"));
    run.stop().await;
    session.try_shutdown().await.unwrap();
    before.data.needs_revalidation = true;
    assert_eq!(record(state.path(), &meta).unwrap(), before);

    // The volume is already present at startup, so the record alone requires the rehash.
    write_payload(&save, &tampered_payload(&data));
    let session = Session::new(config(state.path())).await.unwrap();
    let handle = session.add_torrent((*meta).clone(), &save).unwrap();
    for _ in 0..800 {
        if matches!(
            handle.stats().state,
            TorrentState::Downloading | TorrentState::Seeding
        ) {
            break;
        }
        advance(Duration::from_millis(250)).await;
        std::thread::sleep(Duration::from_millis(2));
    }
    assert_rehashed(&handle.stats());
    // Keep the final checkpoint's timeout on the real clock, as above.
    tokio::time::resume();
    handle.try_shutdown().await.unwrap();
    assert_recovered_checkpoint(state.path(), &meta, 0);
    session.try_shutdown().await.unwrap();
}

async fn queue_piece_read(
    actor: &mut Actor,
    offset: u64,
) -> oneshot::Receiver<Result<Bytes, crate::StreamError>> {
    let (reply, data) = oneshot::channel();
    let (ack, queued) = oneshot::channel();
    actor
        .on_msg(TorrentMsg::Stream(
            StreamCmd::Read {
                file: 0,
                offset,
                len: 8,
                reply,
            },
            ack,
        ))
        .await;
    queued.await.unwrap().unwrap();
    data
}

#[tokio::test(start_paused = true)]
async fn storage_wait_clears_after_rebind() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    let save = root.path().join("save");
    write_payload(&save, &data);
    let session = session().await;
    let (mut actor, _rx, mut io, stats) = actor_with_metainfo(&session, &save, meta);
    actor.fail_storage_unavailable(&lost("read"));
    assert!(stats.borrow().waiting_for_storage);

    let (due, _, _) = actor.probe_schedule().unwrap();
    advance(due.saturating_duration_since(now())).await;
    actor.storage_tick(now());
    let probed = probe_reply(&mut io).await;
    assert!(probed.is_ok());
    actor.on_io(IoEvent::StorageProbed(Box::new(probed)));
    assert_eq!(stats.borrow().state, TorrentState::Checking);
    assert!(!stats.borrow().waiting_for_storage);

    while actor.state == TorrentState::Checking {
        actor.on_io(io.recv().await.unwrap());
    }
    assert_eq!(stats.borrow().state, TorrentState::Seeding);
    assert!(!stats.borrow().waiting_for_storage);
}

#[tokio::test(start_paused = true)]
async fn range_reads_wait_for_new_verdicts_after_the_storage_swap() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    let save = root.path().join("save");
    write_payload(&save, &data);
    let session = session().await;
    let (mut actor, _, mut io, stats) = actor_with_metainfo(&session, &save, meta);
    actor.start_check();
    while actor.state == TorrentState::Checking {
        actor.on_io(io.recv().await.unwrap());
    }
    assert_eq!(actor.state, TorrentState::Seeding);

    actor.fail_storage_unavailable(&lost("read"));
    remount(&save, &tampered_payload(&data));
    actor.resume();
    actor.storage_tick(now());
    let probed = probe_reply(&mut io).await;
    assert!(probed.is_ok());
    actor.on_io(IoEvent::StorageProbed(Box::new(probed)));
    assert!(actor.storage_lost.is_none());
    assert_eq!(actor.state, TorrentState::Checking);

    // Keep all real verifier replies in the mailbox until both reads have been queued.
    let mut good = queue_piece_read(&mut actor, PIECE as u64).await;
    let mut bad = queue_piece_read(&mut actor, 0).await;
    assert_eq!(good.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    assert_eq!(bad.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    assert_eq!(actor.range_reads, 0);
    assert!(actor.picker.we_have().none());
    while actor.state == TorrentState::Checking {
        actor.on_io(io.recv().await.unwrap());
    }
    assert_rehashed(&stats.borrow());
    while actor.range_reads != 0 {
        actor.on_io(io.recv().await.unwrap());
    }
    assert_eq!(
        &good.await.unwrap().unwrap()[..],
        &data[0][PIECE..PIECE + 8]
    );
    assert_eq!(bad.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    assert!(!actor.picker.have(PieceIndex(0)));
}

#[tokio::test(start_paused = true)]
async fn a_second_loss_keeps_the_original_check_mask_including_skipped_pieces() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = session().await;
    let (mut actor, _, mut io, _) = actor_with_metainfo(&session, root.path(), meta);
    actor.start_check();
    while actor.state == TorrentState::Checking {
        actor.on_io(io.recv().await.unwrap());
    }
    let (reply, selected) = oneshot::channel();
    actor.on_select(
        super::super::selection::Change::One(1, Priority::Skip),
        reply,
    );
    actor.on_io(io.recv().await.unwrap());
    selected.await.unwrap().unwrap();
    assert!(actor.skip_mask.get(2));
    assert!(actor.picker.we_have().is_full());

    actor.fail_storage_unavailable(&lost("read"));
    actor.resume();
    actor.storage_tick(now());
    let probed = probe_reply(&mut io).await;
    actor.on_io(IoEvent::StorageProbed(Box::new(probed)));
    assert_eq!(actor.state, TorrentState::Checking);
    assert!(actor.picker.we_have().none());
    // Lose the binding again with verification in flight and no new verdicts yet.
    actor.fail_storage_unavailable(&lost("read"));
    while !actor.reads.idle() {
        actor.on_io(io.recv().await.unwrap());
    }
    actor.resume();
    actor.storage_tick(now());
    let probed = probe_reply(&mut io).await;
    actor.on_io(IoEvent::StorageProbed(Box::new(probed)));
    while actor.state == TorrentState::Checking {
        actor.on_io(io.recv().await.unwrap());
    }
    assert_eq!(actor.state, TorrentState::Seeding);
    assert!(actor.picker.we_have().is_full());
    assert_eq!(actor.pieces_rechecked, 4);
    assert_eq!(actor.pieces_resumed, 0);
}

fn boundary_files() -> Arc<Metainfo> {
    let file = |name| {
        OwnedValue::dict()
            .with("path", OwnedValue::List(vec![OwnedValue::from(name)]))
            .with("length", (PIECE / 2) as i64)
    };
    let info = OwnedValue::dict()
        .with("name", "boundary")
        .with("piece length", PIECE as i64)
        .with("pieces", nt_hash::sha1(&[1; PIECE]).0.to_vec())
        .with("files", OwnedValue::List(vec![file("a"), file("b")]));
    Arc::new(Metainfo::from_bytes(&OwnedValue::dict().with("info", info).to_bytes()).unwrap())
}

async fn probe_reply(
    io: &mut mpsc::UnboundedReceiver<IoEvent>,
) -> std::io::Result<super::super::rebind::Probed> {
    let Some(IoEvent::StorageProbed(result)) = io.recv().await else {
        panic!("expected the actual blocking probe result");
    };
    *result
}

async fn marker_reply(actor: &mut Actor, io: &mut mpsc::UnboundedReceiver<IoEvent>) -> bool {
    let Some(IoEvent::StorageLossRecorded { seq, result }) = io.recv().await else {
        panic!("expected the actual loss marker result");
    };
    let ok = result.is_ok();
    actor.on_io(IoEvent::StorageLossRecorded { seq, result });
    ok
}

async fn save_initial_checkpoint(actor: &mut Actor, io: &mut mpsc::UnboundedReceiver<IoEvent>) {
    actor.start_check();
    while actor.state == TorrentState::Checking {
        actor.on_io(io.recv().await.unwrap());
    }
    actor.dispatch_checkpoint(now());
    let checkpointed = io.recv().await.unwrap();
    assert!(matches!(checkpointed, IoEvent::Checkpointed(Ok(()))));
    actor.on_io(checkpointed);
}

fn checkpoint_path(state: &Path) -> std::path::PathBuf {
    fs::read_dir(resume::dir(state))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "resume"))
        .unwrap()
}

fn block_checkpoint_write(state: &Path) -> std::path::PathBuf {
    let blocker = checkpoint_path(state).with_extension("resume.tmp");
    fs::create_dir(&blocker).unwrap();
    blocker
}

#[tokio::test(start_paused = true)]
async fn marker_write_failure_blocks_recovery_and_retry_fences_an_older_checkpoint() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, _, mut io, _) = actor_with_metainfo(&session, root.path(), Arc::clone(&meta));
    save_initial_checkpoint(&mut actor, &mut io).await;
    let mut before = record(state.path(), &meta).unwrap();

    // Hold a real older checkpoint before it can flush or write its snapshot.
    let (done, old_written) = oneshot::channel();
    let old = actor
        .checkpoint_job(now(), move |result| {
            let _ = done.send(result);
        })
        .unwrap();
    let blocker = block_checkpoint_write(state.path());

    actor.fail_storage_unavailable(&lost("read"));
    assert!(!marker_reply(&mut actor, &mut io).await);
    assert_eq!(record(state.path(), &meta).unwrap(), before);
    actor.resume();
    actor.storage_tick(now());
    assert!(!marker_reply(&mut actor, &mut io).await);
    assert_eq!(actor.state, TorrentState::Error);
    assert!(actor.storage_lost.is_some());

    fs::remove_dir(blocker).unwrap();
    actor.resume();
    actor.storage_tick(now());
    assert!(marker_reply(&mut actor, &mut io).await);
    before.data.needs_revalidation = true;
    assert_eq!(record(state.path(), &meta).unwrap(), before);
    actor.submit_checkpoint_job(old);
    old_written.await.unwrap().unwrap();
    assert_eq!(record(state.path(), &meta).unwrap(), before);

    actor.storage_tick(now());
    let probed = probe_reply(&mut io).await;
    actor.on_io(IoEvent::StorageProbed(Box::new(probed)));
    assert_eq!(actor.state, TorrentState::Checking);
}

#[tokio::test(start_paused = true)]
async fn shutdown_preserves_the_binding_when_the_marker_needs_retry_or_recovery() {
    for keep_blocker in [false, true] {
        let (meta, data) = two_files();
        let state = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let save = root.path().join("save");
        write_payload(&save, &data);
        let session = Session::new(config(state.path())).await.unwrap();
        let (mut actor, _, mut io, _) = actor_with_metainfo(&session, &save, Arc::clone(&meta));
        save_initial_checkpoint(&mut actor, &mut io).await;
        let mut before = record(state.path(), &meta).unwrap();
        assert!(before.data.have.is_full());
        assert!(!before.data.needs_revalidation);
        let blocker = block_checkpoint_write(state.path());

        actor.fail_storage_unavailable(&lost("read"));
        assert!(!marker_reply(&mut actor, &mut io).await);
        assert_eq!(record(state.path(), &meta).as_ref(), Some(&before));
        rename_when_released(&save, &save.with_extension("away"));
        if !keep_blocker {
            fs::remove_dir(&blocker).unwrap();
        }
        // Stop immediately, without a tick or a user request that could retry the marker.
        actor.stop(&mut io).await.unwrap();
        drop(actor);
        session.shutdown().await;
        if keep_blocker {
            // Restart through the public add path with no supplied binding and the
            // drive still missing. A discarded checkpoint would create the save directory.
            let session = Session::new(config(state.path())).await.unwrap();
            let handle = session.add_torrent((*meta).clone(), &save).unwrap();
            assert!(!save.exists(), "an unplugged save directory was recreated");
            handle.try_shutdown().await.unwrap();
            session.try_shutdown().await.unwrap();
            fs::remove_dir(&blocker).unwrap();
        }
        before.data.needs_revalidation = true;
        assert_eq!(record(state.path(), &meta), Some(before));

        write_payload(&save, &tampered_payload(&data));
        let session = Session::new(config(state.path())).await.unwrap();
        let (mut actor, _, mut io, stats) = actor_with_metainfo(&session, &save, Arc::clone(&meta));
        actor.start_check();
        while actor.state == TorrentState::Checking {
            actor.on_io(io.recv().await.unwrap());
        }
        assert_rehashed(&stats.borrow());
    }
}

#[tokio::test]
async fn shutdown_reports_when_neither_marker_nor_recovery_can_be_saved() {
    for stop_session in [false, true] {
        let (meta, data) = two_files();
        let state = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let save = root.path().join("save");
        write_payload(&save, &data);
        let session = Session::new(config(state.path())).await.unwrap();
        let (mut actor, _, mut io, _) = actor_with_metainfo(&session, &save, Arc::clone(&meta));
        save_initial_checkpoint(&mut actor, &mut io).await;
        drop(actor);
        session.try_shutdown().await.unwrap();
        let before = record(state.path(), &meta).unwrap();
        assert!(before.data.have.is_full());
        assert!(!before.data.needs_revalidation);
        rename_when_released(&save, &save.with_extension("away"));

        // Both writes must take this lock. A directory in its place rejects both
        // operations while leaving the old checkpoint readable, even when run as root.
        let lock = checkpoint_path(state.path()).with_extension("resume.lock");
        fs::remove_file(&lock).unwrap();
        fs::create_dir(&lock).unwrap();
        let session = Session::new(config(state.path())).await.unwrap();
        let handle = session.add_torrent((*meta).clone(), &save).unwrap();
        let result = if stop_session {
            session.try_shutdown().await
        } else {
            handle.try_shutdown().await
        };
        let error = result.unwrap_err().to_string();
        assert!(error.contains("marker write failed"), "{error}");
        assert!(
            error.contains("checkpoint recovery rename failed"),
            "{error}"
        );
        assert_eq!(record(state.path(), &meta), Some(before));
        assert!(!save.exists());
        session.try_shutdown().await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn torrent_shutdown_reports_a_storage_loss_marker_timeout() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let save = root.path().join("save");
    write_payload(&save, &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, _, mut io, _) = actor_with_metainfo(&session, &save, Arc::clone(&meta));
    save_initial_checkpoint(&mut actor, &mut io).await;
    drop(actor);
    session.try_shutdown().await.unwrap();
    rename_when_released(&save, &save.with_extension("away"));
    let path = checkpoint_path(state.path()).with_extension("resume.lock");
    let (locked, wait_for_lock) = oneshot::channel();
    let (release, wait_for_release) = std::sync::mpsc::channel::<()>();
    let holder = tokio::task::spawn_blocking(move || {
        let lock = fs::File::options().write(true).open(path).unwrap();
        lock.lock().unwrap();
        locked.send(()).unwrap();
        let _ = wait_for_release.recv();
    });
    wait_for_lock.await.unwrap();

    let session = Session::new(config(state.path())).await.unwrap();
    let handle = session.add_torrent((*meta).clone(), &save).unwrap();
    let stopping = handle.try_shutdown();
    tokio::pin!(stopping);
    let mut outcome = None;
    // Blocking jobs suppress Tokio's automatic clock advance. Keep the writer
    // stalled through both the state-writes deadline and the marker deadline.
    for _ in 0..8 {
        tokio::select! {
            biased;
            result = &mut stopping => {
                outcome = Some(result);
                break;
            }
            _ = advance(Duration::from_secs(31)) => {}
        }
    }
    drop(release);
    holder.await.unwrap();
    let error = outcome
        .expect("shutdown returned with the writer still locked")
        .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
    session.try_shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_checkpoint_that_reappears_during_initial_check_recovery_only_supplies_candidates() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join("state");
    let save = root.path().join("save");
    write_payload(&save, &data);
    let session = Session::new(config(&state)).await.unwrap();
    let (mut actor, _, mut io, _) = actor_with_metainfo(&session, &save, Arc::clone(&meta));
    save_initial_checkpoint(&mut actor, &mut io).await;
    let mut before = record(&state, &meta).unwrap();
    before.data.file_priorities = vec![
        crate::select::priority_byte(Priority::Normal),
        crate::select::priority_byte(Priority::Skip),
    ];
    before.data.sequential = true;
    nt_resume::write_atomic(
        &resume::dir(&state),
        meta.info_hash,
        &before.encode().unwrap(),
    )
    .unwrap();
    drop(actor);

    let (mut actor, _, mut io, _) = actor_with_metainfo(&session, &save, Arc::clone(&meta));
    let away = state.with_extension("away");
    fs::rename(&state, &away).unwrap();
    actor.start_check();
    let loaded = io.recv().await.unwrap();
    assert!(matches!(loaded, IoEvent::ResumeLoaded(_)));
    actor.on_io(loaded);
    assert!(actor.check_in_flight > 0);
    actor.fail_storage_unavailable(&lost("read"));
    loop {
        match io.recv().await.unwrap() {
            IoEvent::StorageLossRecorded { seq, result } => {
                assert!(result.is_ok());
                actor.on_storage_loss_recorded(seq, result);
                break;
            }
            event => actor.on_io(event),
        }
    }
    while !actor.reads.idle() {
        actor.on_io(io.recv().await.unwrap());
    }
    assert!(record(&state, &meta).is_none());

    remount(&save, &tampered_payload(&data));
    fs::rename(&away, &state).unwrap();
    assert!(!before.data.needs_revalidation);
    assert_eq!(record(&state, &meta).unwrap(), before);
    actor.resume();
    actor.storage_tick(now());
    let probed = probe_reply(&mut io).await;
    assert!(probed.is_ok());
    actor.on_io(IoEvent::StorageProbed(Box::new(probed)));
    while actor.state == TorrentState::Checking {
        actor.on_io(io.recv().await.unwrap());
    }
    assert_eq!(actor.state, TorrentState::Downloading);
    assert_eq!(actor.pieces_resumed, 0);
    assert_eq!(actor.pieces_rechecked, 4);
    assert!(!actor.picker.have(PieceIndex(0)));
    assert!(
        actor.picker.have(PieceIndex(2)),
        "skipped candidate rehashed"
    );
    assert_eq!(actor.file_prio, [Priority::Normal, Priority::Skip]);
    assert!(actor.sequential);
}

#[tokio::test(start_paused = true)]
async fn save_volume_is_required_by_timer_resume_and_recheck_before_selection_io() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use nt_resume::{FileState, ResumeData, SaveVolume};
    use nt_storage::Preallocation;

    static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);

    for have in [Bitfield::new(1), Bitfield::full(1)] {
        for matching in [false, true] {
            let state = tempfile::tempdir().unwrap();
            let root = tempfile::tempdir().unwrap();
            let meta = boundary_files();
            let session = Session::new(SessionConfig {
                preallocation: Preallocation::Full,
                test_full_allocator: Some(|file, length| {
                    ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
                    file.set_len(length)
                }),
                ..config(state.path())
            })
            .await
            .unwrap();
            let (mut actor, _rx, mut io, _stats) =
                actor_with_metainfo(&session, root.path(), Arc::clone(&meta));
            let actual = actor.save_volume.clone().unwrap();
            let expected = if matching {
                actual.clone()
            } else {
                match &actual {
                    SaveVolume::UnixMount(_) | SaveVolume::Unix(_) => SaveVolume::Windows(u64::MAX),
                    SaveVolume::Windows(id) => SaveVolume::Windows(id ^ (1 << 63)),
                }
            };
            let mut checkpoint = ResumeData::new(
                meta.info_hash,
                resume::absolute(root.path()),
                have.clone(),
                vec![FileState::default(); 2],
            );
            checkpoint.save_volume = Some(expected.clone());
            let dir = resume::dir(state.path());
            fs::create_dir_all(&dir).unwrap();
            let bytes = checkpoint.encode();
            nt_resume::write_atomic(&dir, meta.info_hash, &bytes).unwrap();

            actor.preallocation = Preallocation::Full;
            actor.save_volume = Some(expected.clone());
            actor.stage_initial_priorities(Some(vec![Priority::Normal, Priority::Skip]));
            actor.fail_storage_unavailable(&lost("read"));
            assert!(marker_reply(&mut actor, &mut io).await);
            let (reply, mut result) = oneshot::channel();
            actor.on_select(
                super::super::selection::Change::One(1, Priority::Skip),
                reply,
            );
            assert!(matches!(
                result.try_recv(),
                Ok(Err(crate::FilePriorityError::Storage(_)))
            ));
            assert!(actor.selecting());
            assert!(
                !actor.select.busy,
                "selection must wait for the real binding"
            );

            let before = ALLOCATIONS.load(Ordering::Relaxed);
            let (due, _, _) = actor.probe_schedule().unwrap();
            advance(due.saturating_duration_since(now())).await;
            actor.storage_tick(now());
            let result_from_timer = probe_reply(&mut io).await;
            if matching {
                assert!(result_from_timer.is_ok());
                actor.on_io(IoEvent::StorageProbed(Box::new(result_from_timer)));
                assert!(actor.storage_lost.is_none());
                assert_eq!(actor.save_volume, Some(actual));
                while actor.state == TorrentState::Checking {
                    actor.on_io(io.recv().await.unwrap());
                }
                assert_eq!(actor.state, TorrentState::Downloading);
                assert_eq!(ALLOCATIONS.load(Ordering::Relaxed), before + 1);
            } else {
                assert!(result_from_timer.is_err());
                actor.on_io(IoEvent::StorageProbed(Box::new(result_from_timer)));
                for command in [Ctl::Resume, Ctl::Recheck] {
                    let (reply, result) = oneshot::channel();
                    actor.on_msg(TorrentMsg::Control(command, reply)).await;
                    result.await.unwrap();
                    actor.storage_tick(now());
                    let probed = probe_reply(&mut io).await;
                    assert!(probed.is_err());
                    actor.on_io(IoEvent::StorageProbed(Box::new(probed)));
                }
                assert_eq!(actor.state, TorrentState::Error);
                assert!(actor.storage_lost.is_some());
                assert_eq!(actor.save_volume, Some(expected));
                assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
                assert_eq!(ALLOCATIONS.load(Ordering::Relaxed), before);
                checkpoint.needs_revalidation = true;
                assert_eq!(record(state.path(), &meta).unwrap().data, checkpoint);
            }
            drop(actor);
            session.shutdown().await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn save_volume_legacy_boundary_layout_waits_for_positive_payload_evidence() {
    use nt_resume::{FileState, ResumeData, Timestamp};
    use nt_storage::Preallocation;

    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let meta = boundary_files();
    let dir = resume::dir(state.path());
    fs::create_dir_all(&dir).unwrap();
    let saved = FileState {
        size: (PIECE / 2) as u64,
        mtime: Some(Timestamp {
            seconds: 1_700_000_000,
            nanos: 0,
        }),
    };
    let mut checkpoint = ResumeData::new(
        meta.info_hash,
        resume::absolute(root.path()),
        Bitfield::full(1),
        vec![saved; 2],
    );
    nt_resume::write_atomic(&dir, meta.info_hash, &checkpoint.encode()).unwrap();
    let session = Session::new(SessionConfig {
        preallocation: Preallocation::Full,
        ..config(state.path())
    })
    .await
    .unwrap();
    let (mut actor, _rx, mut io, stats) =
        actor_with_metainfo(&session, root.path(), Arc::clone(&meta));
    actor.preallocation = Preallocation::Full;
    let add = crate::session::bind_new_add(&session.shared, &meta, root.path(), Default::default())
        .unwrap();
    assert!(matches!(
        add.binding,
        crate::session::SaveBinding::Waiting { expected: None, .. }
    ));
    actor.start_save_binding(add.binding, super::super::rebind::BindingStart::File);
    assert_eq!(stats.borrow().state, TorrentState::Error);
    assert!(stats.borrow().waiting_for_storage);
    assert!(!stats.borrow().is_terminal_error());
    assert!(marker_reply(&mut actor, &mut io).await);
    checkpoint.needs_revalidation = true;
    actor.recheck();
    actor.storage_tick(now());
    let probed = probe_reply(&mut io).await;
    assert!(probed.is_err());
    actor.on_io(IoEvent::StorageProbed(Box::new(probed)));
    assert_eq!(actor.state, TorrentState::Error);
    assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
    assert_eq!(record(state.path(), &meta).unwrap().data, checkpoint);

    fs::create_dir(root.path().join("boundary")).unwrap();
    for file in ["a", "b"] {
        let path = root.path().join("boundary").join(file);
        fs::write(&path, [1; PIECE / 2]).unwrap();
        fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(mtime())
            .unwrap();
    }
    let (due, _, _) = actor.probe_schedule().unwrap();
    advance(due.saturating_duration_since(now())).await;
    actor.storage_tick(now());
    let probed = probe_reply(&mut io).await;
    assert!(probed.is_ok());
    actor.on_io(IoEvent::StorageProbed(Box::new(probed)));
    let recorded = io.recv().await.unwrap();
    assert!(matches!(&recorded, IoEvent::BindingRecorded(_, Ok(()))));
    actor.on_io(recorded);
    let pinned = record(state.path(), &meta).unwrap().data;
    assert_eq!(pinned.save_volume, actor.save_volume);
    assert!(pinned.save_volume.is_some());
    assert_eq!(pinned.have, checkpoint.have);
    assert_eq!(pinned.files, checkpoint.files);
    assert!(pinned.needs_revalidation);
}

#[tokio::test(start_paused = true)]
async fn save_volume_recheck_accepts_missing_payload_on_the_expected_volume() {
    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, _rx, mut io, _stats) =
        actor_with_metainfo(&session, root.path(), Arc::clone(&meta));
    save_initial_checkpoint(&mut actor, &mut io).await;
    let expected = actor.save_volume.clone();
    actor.fail_storage_unavailable(&lost("read"));
    assert!(marker_reply(&mut actor, &mut io).await);
    rename_when_released(&root.path().join("pay"), &root.path().join("away"));

    actor.resume();
    actor.storage_tick(now());
    let probed = probe_reply(&mut io).await;
    assert!(
        probed.is_err(),
        "verified files are missing on the expected volume"
    );
    actor.on_io(IoEvent::StorageProbed(Box::new(probed)));
    actor.recheck();
    actor.storage_tick(now());
    let probed = probe_reply(&mut io).await;
    assert!(probed.is_ok());
    actor.on_io(IoEvent::StorageProbed(Box::new(probed)));
    assert!(actor.picker.we_have().none());
    let saved = record(state.path(), &meta).unwrap().data;
    assert!(saved.needs_revalidation);
    assert_eq!(saved.have.count_ones(), meta.num_pieces());
    assert_eq!(saved.save_volume, expected);
    while actor.state == TorrentState::Checking {
        actor.on_io(io.recv().await.unwrap());
    }
    assert_eq!(actor.state, TorrentState::Downloading);
    assert_eq!(actor.picker.we_have().count_ones(), 0);
    assert_eq!(actor.save_volume, expected);
    assert_eq!(actor.pieces_rechecked, 4);
    actor.checkpoint_tick(now());
    let saved = io.recv().await.unwrap();
    assert!(matches!(saved, IoEvent::Checkpointed(Ok(()))));
    let saved = record(state.path(), &meta).unwrap().data;
    assert!(!saved.needs_revalidation);
    assert!(saved.have.none());
    assert_eq!(saved.save_volume, expected);
}

#[tokio::test]
async fn recovery_binding_starts_queued_selection_before_full_recheck() {
    use super::super::rebind::BindingStart;
    use super::super::selection::Change;
    use crate::session::SaveBinding;

    let (meta, data) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, _rx, mut io, _stats) =
        actor_with_metainfo(&session, root.path(), Arc::clone(&meta));
    let volume = actor.save_volume.clone().unwrap();
    actor.start_save_binding(SaveBinding::Unrecorded(volume), BindingStart::Recovery);
    assert!(actor.binding_pending);

    let (reply, mut result) = oneshot::channel();
    actor.on_select(Change::One(0, Priority::Skip), reply);
    assert!(actor.selecting());
    assert!(!actor.select.busy);
    actor.recheck();
    assert!(actor.recheck_drain);

    let recorded = io.recv().await.unwrap();
    assert!(matches!(
        recorded,
        IoEvent::BindingRecorded(BindingStart::Recovery, Ok(()))
    ));
    actor.on_io(recorded);
    assert!(!actor.recheck_drain);
    assert!(actor.full_recheck);
    assert!(
        actor.select.busy,
        "queued selection must start on binding completion"
    );
    assert_eq!(actor.pieces_rechecked, 0);

    while actor.state == TorrentState::Checking {
        actor.on_io(io.recv().await.unwrap());
    }
    assert!(matches!(result.try_recv(), Ok(Ok(()))));
    assert_eq!(actor.file_prio, [Priority::Skip, Priority::Normal]);
    assert_eq!(actor.pieces_rechecked, meta.num_pieces());
    assert_eq!(actor.state, TorrentState::Seeding);
    drop(actor);
    session.shutdown().await;
}

#[tokio::test]
async fn binding_write_failure_replies_to_every_queued_selection() {
    let (meta, _) = two_files();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let session = Session::new(config(state.path())).await.unwrap();
    let (mut actor, _rx, _io, _stats) = actor_with_metainfo(&session, root.path(), meta);
    actor.binding_pending = true;
    let change = || super::super::selection::Change::One(0, Priority::Skip);
    let (first, mut first_result) = oneshot::channel();
    let (second, mut second_result) = oneshot::channel();
    actor.on_select(change(), first);
    actor.on_select(change(), second);
    assert!(matches!(
        first_result.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert!(matches!(
        second_result.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));

    actor.on_binding_recorded(
        super::super::rebind::BindingStart::File,
        Err(std::io::ErrorKind::StorageFull.into()),
    );
    assert!(!actor.binding_pending);
    assert!(!actor.selecting());
    for mut result in [first_result, second_result] {
        assert!(matches!(
            result.try_recv(),
            Ok(Err(crate::FilePriorityError::Storage(_)))
        ));
    }

    let (reply, mut result) = oneshot::channel();
    actor.on_select(change(), reply);
    assert!(matches!(
        result.try_recv(),
        Ok(Err(crate::FilePriorityError::Storage(_)))
    ));
    drop(actor);
    session.shutdown().await;
}

#[tokio::test]
async fn failed_selection_replies_to_running_and_queued_callers() {
    use super::super::selection::Change;

    let root = tempfile::tempdir().unwrap();
    let other_root = tempfile::tempdir().unwrap();
    let session = Session::new(session_config()).await.unwrap();
    let other = session
        .add_torrent_async((*metainfo()).clone(), other_root.path())
        .await
        .unwrap();
    let (mut actor, _rx, mut io, _stats) =
        actor_with_metainfo(&session, root.path(), boundary_files());
    actor.set_state(TorrentState::Downloading);
    let (skip, skipped) = oneshot::channel();
    actor.on_select(Change::One(1, Priority::Skip), skip);
    actor.on_io(io.recv().await.unwrap());
    skipped.await.unwrap().unwrap();
    actor
        .ctx
        .storage
        .write(PieceIndex(0), 0, &[Bytes::from(vec![1; PIECE])])
        .unwrap();
    // A full disk fails the selection without putting the save volume into recovery.
    actor
        .select
        .selection
        .as_ref()
        .unwrap()
        .fail_next_merge_sync(std::io::ErrorKind::StorageFull.into());
    let (running, mut running_result) = oneshot::channel();
    let (queued, mut queued_result) = oneshot::channel();
    actor.on_select(Change::One(1, Priority::Normal), running);
    // The merge first drains and invalidates the old resume trust. Wait until its storage
    // phase is running, then queue the competing edit before delivering the apply result.
    while !actor.select.busy {
        if actor.recheck_drain {
            actor.restart_check();
        }
        if actor.select.busy {
            break;
        }
        let event = tokio::time::timeout(Duration::from_secs(10), io.recv())
            .await
            .expect("merge recheck should reach its storage phase")
            .unwrap();
        actor.on_io(event);
    }
    let event = tokio::time::timeout(Duration::from_secs(10), io.recv())
        .await
        .expect("selection I/O should finish")
        .unwrap();
    assert!(matches!(
        &event,
        IoEvent::SelectionApplied {
            result: Err(error),
            ..
        } if error.kind == std::io::ErrorKind::StorageFull
    ));
    // Handle a priority command before dispatching the completed I/O event.
    actor.on_select(Change::One(0, Priority::High), queued);
    assert!(matches!(
        queued_result.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    actor.on_io(event);

    for result in [&mut running_result, &mut queued_result] {
        assert!(matches!(
            result.try_recv(),
            Ok(Err(crate::FilePriorityError::Storage(_)))
        ));
    }
    assert_eq!(actor.state, TorrentState::Error);
    assert!(actor.probe_schedule().is_none());
    assert!(!actor.selecting());
    // A caller waiting for the queued reply can now issue its next torrent command.
    tokio::time::timeout(Duration::from_secs(10), other.pause())
        .await
        .expect("another torrent's command should finish")
        .unwrap();
    assert_eq!(other.stats().state, TorrentState::Paused);
    drop(actor);
    session.shutdown().await;
}
