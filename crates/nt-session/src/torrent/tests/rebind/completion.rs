use std::io;
use std::sync::mpsc as blocking_channel;

use super::*;
use nt_storage::{Storage, StorageLayout};

#[cfg(unix)]
pub(super) const DEVICE_LOST: i32 = 6; // ENXIO
#[cfg(windows)]
pub(super) const DEVICE_LOST: i32 = 1167; // ERROR_DEVICE_NOT_CONNECTED
#[cfg(unix)]
const FD_EXHAUSTED: i32 = 24; // EMFILE
#[cfg(windows)]
const FD_EXHAUSTED: i32 = 4; // ERROR_TOO_MANY_OPEN_FILES

#[tokio::test]
async fn paused_recheck_keeps_diverted_boundary_bytes_and_directory_ownership() {
    let root = tempfile::tempdir().unwrap();
    let session = session().await;
    let (mut actor, _rx, mut io, stats) =
        actor_with_metainfo(&session, root.path(), boundary_files());
    actor.set_state(TorrentState::Downloading);
    select_file(&mut actor, &mut io, Priority::Skip)
        .await
        .unwrap();
    actor
        .ctx
        .storage
        .write(PieceIndex(0), 0, &[Bytes::from(vec![1; PIECE])])
        .unwrap();
    let directories = actor.bound.as_ref().unwrap().storage.owned_directories();
    actor.recheck();
    super::checkpoint::finish_recheck(&mut actor, &mut io).await;
    assert_eq!(actor.state, TorrentState::Seeding);
    actor.pause();
    fs::remove_file(root.path().join("boundary/a")).unwrap();
    actor.recheck();
    super::checkpoint::finish_recheck(&mut actor, &mut io).await;
    assert_eq!(actor.state, TorrentState::Downloading);
    assert_eq!(stats.borrow().state, TorrentState::Paused);
    assert!(actor.picker.we_have().none());
    assert!(actor.error.is_none());
    assert_eq!(actor.file_prio[1], Priority::Skip);
    assert!(!root.path().join("boundary/b").exists());
    assert_eq!(
        actor.bound.as_ref().unwrap().storage.owned_directories(),
        directories
    );
    assert_eq!(
        actor
            .ctx
            .storage
            .read(PieceIndex(0), (PIECE / 2) as u32, 1)
            .unwrap()[0],
        1
    );
}

fn materialize_files() -> Arc<Metainfo> {
    let file = |name: &str, length: usize| {
        OwnedValue::dict()
            .with("path", OwnedValue::List(vec![OwnedValue::from(name)]))
            .with("length", length as i64)
    };
    let pieces: Vec<u8> = (0..3).flat_map(|_| nt_hash::sha1(&[1; PIECE]).0).collect();
    let info = OwnedValue::dict()
        .with("name", "materialize")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces)
        .with(
            "files",
            OwnedValue::List(vec![
                file("a", PIECE / 2),
                file("b", 2 * PIECE),
                file("c", PIECE / 2),
            ]),
        );
    Arc::new(Metainfo::from_bytes(&OwnedValue::dict().with("info", info).to_bytes()).unwrap())
}

#[tokio::test]
async fn interior_write_invalidates_resume_before_materialize_and_rechecks_boundaries() {
    let root = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let session = Session::new(config(state.path())).await.unwrap();
    let meta = materialize_files();
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, root.path(), Arc::clone(&meta));
    actor.set_state(TorrentState::Downloading);
    select_file(&mut actor, &mut io, Priority::Skip)
        .await
        .unwrap();
    for piece in [0, 2] {
        actor
            .ctx
            .storage
            .write(PieceIndex(piece), 0, &[Bytes::from(vec![1; PIECE])])
            .unwrap();
        actor.mark_checked_piece(piece);
    }
    actor.ctx.storage.flush().unwrap();
    actor.lengths_ok = true;
    actor.durable = true;
    actor.set_state(TorrentState::Finished);
    let payload = root.path().join("materialize/b");
    assert!(!payload.exists());

    let error = actor
        .ctx
        .storage
        .write(PieceIndex(1), 0, &[Bytes::from(vec![1; PIECE])])
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::Interrupted);
    let error = DiskErr::payload(None, "test materialize", None, &error, false);
    actor.disk_error(&error);
    assert!(actor.recheck_drain);
    assert_eq!(actor.state, TorrentState::Checking);

    let mut invalidated = false;
    loop {
        if actor.recheck_drain {
            actor.restart_check();
        }
        if !actor.recheck_drain
            && !actor.full_recheck
            && actor.state != TorrentState::Checking
            && !actor.selecting()
        {
            break;
        }
        let event = io.recv().await.unwrap();
        if matches!(&event, IoEvent::RecordInvalidated) {
            assert!(
                record(state.path(), &meta).unwrap().data.have.none(),
                "the old have-set survived until after the merge"
            );
            assert!(
                !payload.exists(),
                "the merge ran before record invalidation"
            );
            invalidated = true;
        }
        actor.on_io(event);
    }

    assert!(invalidated);
    assert_eq!(actor.pieces_rechecked, 3);
    assert!(actor.picker.have(PieceIndex(0)));
    assert!(!actor.picker.have(PieceIndex(1)));
    assert!(actor.picker.have(PieceIndex(2)));
    assert!(
        !actor
            .select
            .selection
            .as_ref()
            .unwrap()
            .materialize_pending()
    );
    assert!(payload.exists());
    drop(actor);
    session.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn recheck_waits_for_a_missing_or_replaced_save_root() {
    for replace in [false, true] {
        let (meta, data) = two_files();
        let parent = tempfile::tempdir().unwrap();
        let save = parent.path().join("save");
        write_payload(&save, &data);
        let session = session().await;
        let (mut actor, _rx, mut io, stats) = actor_with_metainfo(&session, &save, meta);
        set_have_all(&mut actor);
        actor.set_state(TorrentState::Seeding);
        fs::rename(&save, parent.path().join("displaced")).unwrap();
        if replace {
            fs::create_dir(&save).unwrap();
        }

        actor.recheck();
        super::checkpoint::finish_recheck(&mut actor, &mut io).await;
        assert_eq!(actor.state, TorrentState::Error);
        assert!(stats.borrow().waiting_for_storage);
        assert!(actor.probe_schedule().is_some());
        assert_eq!(save.exists(), replace);
        assert!(!save.join("pay").exists());
    }
}

#[cfg(unix)]
#[tokio::test]
async fn recheck_rejects_foreign_payloads_and_symlinks_until_explicit_retry() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = session().await;
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, root.path(), meta);
    actor.recheck();
    super::checkpoint::finish_recheck(&mut actor, &mut io).await;
    assert_eq!(actor.state, TorrentState::Seeding);
    let generation = actor.storage_generation;
    let path = root.path().join("pay/a");
    let other = root.path().join("other");
    fs::create_dir(&other).unwrap();
    let foreign = other.join("a");
    fs::write(&foreign, &data[0]).unwrap();
    let _owner = session
        .add_torrent((*named_two_files("other").0).clone(), root.path())
        .unwrap();

    fs::remove_file(&path).unwrap();
    std::os::unix::fs::symlink(&foreign, &path).unwrap();
    actor.recheck();
    super::checkpoint::finish_recheck(&mut actor, &mut io).await;
    assert!(actor.file_error && actor.storage_lost.is_none());
    assert_eq!(actor.storage_generation, generation);
    fs::remove_file(&path).unwrap();
    fs::hard_link(&foreign, &path).unwrap();
    actor.recheck();
    super::checkpoint::finish_recheck(&mut actor, &mut io).await;
    assert!(actor.error.as_deref().unwrap().contains("another torrent"));
    assert!(actor.file_error && !actor.recheck_drain);
    assert_eq!(actor.storage_generation, generation);

    fs::remove_file(&path).unwrap();
    actor.pause();
    actor.resume();
    assert_eq!(actor.state, TorrentState::Error);
    actor.recheck();
    super::checkpoint::finish_recheck(&mut actor, &mut io).await;
    assert_eq!(actor.state, TorrentState::Downloading);
    assert_eq!(actor.picker.we_have().count_ones(), 2);
    assert_eq!(fs::read(foreign).unwrap(), data[0]);
}

#[cfg(unix)]
#[tokio::test]
async fn recheck_recovers_after_repeated_payload_directory_write_errors() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    let session = session().await;
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, root.path(), meta);
    actor.set_state(TorrentState::Downloading);
    actor.set_queued(false);
    assert!(actor.ckpt.dir.is_none());

    let obstruction = root.path().join("pay");
    fs::write(&obstruction, b"not a directory").unwrap();
    let block = Bytes::copy_from_slice(&data[0][..PIECE]);
    for attempt in 1..=MAX_DISK_ERRORS {
        assert_eq!(actor.state, TorrentState::Downloading);
        actor.pieces.insert(0, PieceState::Writing);
        let permit = session.shared.store.reserve(block.len()).await;
        actor.write_piece(0, vec![block.clone()], permit);
        let event = io.recv().await.unwrap();
        assert!(
            matches!(&event, IoEvent::PieceWritten { piece: 0, result: Err(error), .. }
                if error.kind == io::ErrorKind::NotADirectory && error.checked_root()
                    && !error.transient && !error.unavailable()),
            "expected a directory error on a verified save root, got {event:?}"
        );
        actor.on_io(event);
        assert_eq!(actor.disk_errors, attempt);
    }
    assert_eq!(actor.state, TorrentState::Error);
    assert!(actor.storage_lost.is_none());

    fs::remove_file(obstruction).unwrap();
    actor.recheck();
    assert_eq!(actor.state, TorrentState::Checking);
    super::checkpoint::finish_recheck(&mut actor, &mut io).await;

    assert_eq!(actor.state, TorrentState::Downloading);
    assert!(actor.error.is_none());
    assert!(!actor.file_error);
    assert!(actor.picker.we_have().none());
}

struct CompletionFaults {
    inner: Arc<dyn Storage>,
    code: i32,
    flush_failed: AtomicBool,
}

impl Storage for CompletionFaults {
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
        if self.flush_failed.swap(true, Ordering::Relaxed) {
            self.inner.flush()
        } else {
            Err(io::Error::from_raw_os_error(self.code))
        }
    }

    fn verify_file_lengths(&self) -> io::Result<()> {
        Err(io::Error::from_raw_os_error(self.code))
    }

    fn prepare_files(&self) -> io::Result<()> {
        self.inner.prepare_files()
    }
}

struct HeldFlush {
    inner: Arc<dyn Storage>,
    gate: Mutex<Option<(oneshot::Sender<()>, blocking_channel::Receiver<()>)>>,
}

impl Storage for HeldFlush {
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
        let gate = self.gate.lock().unwrap().take();
        if let Some((entered, release)) = gate {
            let _ = entered.send(());
            let _ = release.recv();
        }
        self.inner.flush()
    }
}

#[tokio::test(start_paused = true)]
async fn stalled_checkpoint_flush_probes_storage_and_retires_on_completion() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = Session::new(SessionConfig {
        disk_threads: 1,
        ..config(state.path())
    })
    .await
    .unwrap();
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, root.path(), meta);
    let (entered, running) = oneshot::channel();
    let (release, wait) = blocking_channel::channel();
    let ctx = Arc::get_mut(&mut actor.ctx).unwrap();
    ctx.storage = Arc::new(HeldFlush {
        inner: Arc::clone(&ctx.storage),
        gate: Mutex::new(Some((entered, wait))),
    });
    actor.set_queued(false);
    actor.set_state(TorrentState::Downloading);
    actor.dispatch_checkpoint(now());
    let interval = crate::torrent::disk_stall::DISK_STALL_PROBE_AFTER;
    let log = Log::default();
    for _ in 0..5 {
        advance(interval).await;
        log.capture(|| actor.on_tick(now()));
        let event = next_disk_event(&mut io).await;
        assert!(matches!(
            event,
            IoEvent::DiskStallProbed { error: None, .. }
        ));
        actor.on_io(event);
        assert!(actor.ckpt.in_flight);
    }
    running.await.unwrap();
    let output = log.output();
    let mut warnings = output.lines().filter(|line| line.contains("disk job slow"));
    let warning = warnings.next().expect("checkpoint stall warning");
    assert!(
        warning.contains(" WARN ") && warning.contains("sync checkpoint"),
        "{output}"
    );
    assert!(warnings.next().is_none(), "{output}");
    assert!(!output.contains("disk stall cleared"), "{output}");

    release.send(()).unwrap();
    let event = next_disk_event(&mut io).await;
    assert!(matches!(event, IoEvent::Checkpointed(Ok(()))));
    actor.on_io(event);
    assert!(!actor.ckpt.in_flight);
    assert!(actor.disk_stall.checkpoint.is_none());
    log.capture(|| actor.on_tick(now()));
    advance(interval).await;
    log.capture(|| actor.on_tick(now()));
    let output = log.output();
    let mut cleared = output
        .lines()
        .filter(|line| line.contains("disk stall cleared"));
    assert!(
        cleared.next().is_some_and(|line| line.contains(" INFO ")),
        "{output}"
    );
    assert!(cleared.next().is_none(), "{output}");
    assert!(actor.disk_stall.probe.is_none());
}

struct HeldReadFailure {
    inner: Arc<dyn Storage>,
    release: Mutex<Option<blocking_channel::Receiver<()>>>,
}

impl Storage for HeldReadFailure {
    fn layout(&self) -> &StorageLayout {
        self.inner.layout()
    }

    fn read(&self, piece: PieceIndex, offset: u32, len: u32) -> io::Result<Bytes> {
        let release = self.release.lock().unwrap().take();
        if let Some(release) = release {
            release.recv().unwrap();
            return Err(io::Error::from_raw_os_error(super::checkpoint::BAD_HANDLE));
        }
        self.inner.read(piece, offset, len)
    }

    fn write(&self, piece: PieceIndex, offset: u32, blocks: &[Bytes]) -> io::Result<()> {
        self.inner.write(piece, offset, blocks)
    }

    fn flush(&self) -> io::Result<()> {
        self.inner.flush()
    }
}

#[tokio::test]
async fn recheck_waiting_on_a_range_read_continues_after_a_file_error() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = session().await;
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, root.path(), meta);
    let (release, wait) = blocking_channel::channel();
    let ctx = Arc::get_mut(&mut actor.ctx).unwrap();
    ctx.storage = Arc::new(HeldReadFailure {
        inner: Arc::clone(&ctx.storage),
        release: Mutex::new(Some(wait)),
    });
    set_have_all(&mut actor);
    actor.set_state(TorrentState::Seeding);

    let mut read = queue_piece_read(&mut actor, 0).await;
    assert_eq!(actor.range_reads, 1);
    actor.recheck();
    actor.restart_check();
    assert!(actor.recheck_drain);
    release.send(()).unwrap();
    let event = io.recv().await.unwrap();
    assert!(matches!(
        &event,
        IoEvent::RangeReadFailed { error, .. }
            if error.checked_root() && !error.unavailable() && !error.transient
    ));
    actor.on_io(event);
    assert_eq!(actor.range_reads, 1);
    assert_eq!(session.shared.store.reserved_bytes(), 8);
    assert_eq!(read.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    let event = io.recv().await.unwrap();
    assert!(matches!(
        &event,
        IoEvent::RangeReadDone { result: Err(_), .. }
    ));
    actor.on_io(event);
    assert!(matches!(
        read.await.unwrap(),
        Err(crate::StreamError::Io(_))
    ));
    assert_eq!(actor.range_reads, 0);
    assert_eq!(session.shared.store.reserved_bytes(), 0);
    assert!(actor.recheck_drain);
    assert_eq!(actor.state, TorrentState::Checking);

    super::checkpoint::finish_recheck(&mut actor, &mut io).await;
    assert_eq!(actor.state, TorrentState::Seeding);
    assert_eq!(actor.pieces_rechecked, 4);
    assert!(actor.error.is_none());
}

pub(super) fn inject_completion_fault(actor: &mut Actor, code: i32) {
    if code == DEVICE_LOST {
        fail_root_check(actor);
    }
    let ctx = Arc::get_mut(&mut actor.ctx).unwrap();
    ctx.storage = Arc::new(CompletionFaults {
        inner: Arc::clone(&ctx.storage),
        code,
        flush_failed: AtomicBool::new(false),
    });
}

fn set_have_all(actor: &mut Actor) {
    for piece in 0..actor.ctx.num_pieces {
        actor.mark_checked_piece(piece);
    }
}

async fn recover_from_completion_loss(
    actor: &mut Actor,
    io: &mut mpsc::UnboundedReceiver<IoEvent>,
) {
    assert_eq!(actor.state, TorrentState::Error);
    assert!(
        actor
            .error
            .as_deref()
            .unwrap()
            .starts_with("Save location unavailable"),
        "{:?}",
        actor.error
    );
    assert!(!actor.durable);
    assert!(!actor.flush_retry);
    let (due, interval, probing) = actor.probe_schedule().expect("a scheduled probe");
    assert_eq!(due, now() + Duration::from_secs(5));
    assert_eq!(interval, Duration::from_secs(5));
    assert!(!probing);

    advance(interval).await;
    actor.storage_tick(now());
    let probed = probe_reply(io).await;
    assert!(probed.is_ok());
    actor.on_io(IoEvent::StorageProbed(Box::new(probed)));
    assert_eq!(actor.state, TorrentState::Checking);
    assert!(actor.picker.we_have().none());
    assert!(!actor.durable);
    while actor.state == TorrentState::Checking {
        actor.on_io(io.recv().await.unwrap());
    }
    assert_eq!(actor.state, TorrentState::Seeding);
    assert!(actor.durable);
    assert_eq!(actor.pieces_rechecked, 4);
    assert_eq!(actor.pieces_resumed, 0);
    assert!(actor.error.is_none());
}

#[tokio::test(start_paused = true)]
async fn unavailable_completion_flush_waits_and_rechecks_when_the_drive_returns() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = session().await;
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, root.path(), meta);
    inject_completion_fault(&mut actor, DEVICE_LOST);
    set_have_all(&mut actor);
    actor.set_state(TorrentState::Downloading);
    actor.lengths_ok = true;
    actor.on_complete();
    // A previous descriptor failure may have queued a retry for this binding.
    actor.flush_retry = true;
    let reply = io.recv().await.unwrap();
    assert!(matches!(
        reply,
        IoEvent::CompleteSynced { error: Some(_), .. }
    ));
    actor.on_io(reply);
    recover_from_completion_loss(&mut actor, &mut io).await;
}

#[tokio::test(start_paused = true)]
async fn unavailable_length_check_survives_a_selection_change_and_recovers() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = session().await;
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, root.path(), meta);
    inject_completion_fault(&mut actor, DEVICE_LOST);
    set_have_all(&mut actor);
    actor.finish_check();
    assert!(actor.lengths_pending);
    let reply = io.recv().await.unwrap();
    assert!(matches!(
        reply,
        IoEvent::LengthsVerified { result: Err(_), .. }
    ));
    actor.select.generation += 1;
    actor.on_io(reply);
    assert!(!actor.lengths_pending);
    recover_from_completion_loss(&mut actor, &mut io).await;
}

#[tokio::test(start_paused = true)]
async fn unavailable_full_allocation_preserves_the_filename_and_recovers() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    let session = Session::new(SessionConfig {
        preallocation: Preallocation::Full,
        test_full_allocator: Some(|_, _| Err(io::Error::from_raw_os_error(DEVICE_LOST))),
        ..session_config()
    })
    .await
    .unwrap();
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, root.path(), meta);
    actor.prepare_check();
    fail_root_check(&actor);
    assert!(!actor.prepare_files());
    let reply = io.recv().await.unwrap();
    assert!(matches!(
        reply,
        IoEvent::FilesPrepared { result: Err(_), .. }
    ));
    actor.select.generation += 1;
    actor.on_io(reply);
    assert!(matches!(actor.file_preparation, FilePreparation::Ready));
    assert!(
        actor
            .error
            .as_deref()
            .unwrap()
            .contains(&format!("{:?}", Path::new("pay").join("a")))
    );
    // The returned drive has the original files, so full preparation need not extend them.
    write_payload(root.path(), &data);
    recover_from_completion_loss(&mut actor, &mut io).await;
}

fn replace_binding(actor: &mut Actor, save: &Path) {
    let old = actor.bound.clone().unwrap();
    let root = SaveDirectory::open(save).unwrap();
    let layout = actor.ctx.storage.layout().clone();
    let prepared = layout.output_path_keys_in(&root).unwrap();
    let storage = actor.shared.bound_storage(prepared, actor.preallocation);
    actor.swap_storage(&old, storage, save.to_path_buf());
}

async fn assert_stale_flush_is_ignored(code: Option<i32>) {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    let old = root.path().join("old");
    let new = root.path().join("new");
    write_payload(&old, &data);
    write_payload(&new, &data);
    let session = session().await;
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, &old, meta);
    if let Some(code) = code {
        inject_completion_fault(&mut actor, code);
    }
    actor.submit_complete_flush();
    let stale = io.recv().await.unwrap();
    assert!(matches!(stale, IoEvent::CompleteSynced { .. }));
    let old_generation = actor.storage_generation;
    replace_binding(&mut actor, &new);
    set_have_all(&mut actor);
    actor.set_state(TorrentState::Seeding);
    actor.submit_complete_flush();

    actor.on_io(stale);
    actor.on_peer(0, PeerEvent::StorageLost(old_generation, 0));
    assert_eq!(actor.state, TorrentState::Seeding);
    assert!(!actor.durable);
    assert!(!actor.flush_retry);
    assert!(actor.fd_backoff_until.is_none());
    assert!(actor.storage_lost.is_none());
    assert!(actor.error.is_none());
    actor.on_io(io.recv().await.unwrap());
    assert!(actor.durable);
}

#[tokio::test]
async fn stale_successful_flush_cannot_mark_the_new_binding_durable() {
    assert_stale_flush_is_ignored(None).await;
}

#[tokio::test]
async fn stale_unavailable_flush_cannot_fail_the_new_binding() {
    assert_stale_flush_is_ignored(Some(DEVICE_LOST)).await;
}

#[tokio::test]
async fn stale_descriptor_failure_cannot_queue_a_flush_retry_for_the_new_binding() {
    assert_stale_flush_is_ignored(Some(FD_EXHAUSTED)).await;
}

#[tokio::test(start_paused = true)]
async fn a_late_flush_failure_does_not_replace_the_current_storage_loss() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let session = session().await;
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, root.path(), meta);
    inject_completion_fault(&mut actor, 5); // EIO / ERROR_ACCESS_DENIED
    set_have_all(&mut actor);
    actor.set_state(TorrentState::Seeding);
    actor.submit_complete_flush();
    let reply = io.recv().await.unwrap();
    assert!(matches!(
        reply,
        IoEvent::CompleteSynced { error: Some(_), .. }
    ));

    actor.fail_storage_unavailable(&lost("read"));
    let loss = actor.error.clone();
    let schedule = actor.probe_schedule();
    actor.on_io(reply);
    assert_eq!(actor.error, loss);
    assert_eq!(actor.probe_schedule(), schedule);
    assert!(!actor.durable);
    assert!(!actor.flush_retry);
}

#[tokio::test]
async fn moving_a_partial_seed_waits_for_its_completion_flush() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    let old = root.path().join("old");
    let new = root.path().join("new");
    write_payload(&old, &data);
    let session = session().await;
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, &old, meta);
    actor.file_prio[1] = nt_picker::Priority::Skip;
    actor.apply_piece_priorities();
    actor.mark_checked_piece(0);
    actor.mark_checked_piece(1);
    assert!(actor.picker.is_complete());
    actor.lengths_ok = true;
    actor.on_complete();
    assert_eq!(actor.state, TorrentState::Finished);
    let flushed = io.recv().await.unwrap();
    assert!(matches!(
        flushed,
        IoEvent::CompleteSynced { error: None, .. }
    ));

    let (reply, result) = oneshot::channel();
    actor.start_move(new.clone(), None, None, false, None, reply);
    assert!(actor.mv.is_some());
    assert!(
        !actor.move_io_busy(),
        "move started before the flush verdict"
    );
    actor.on_io(flushed);
    actor.advance_move();
    while actor.mv.is_some() {
        actor.on_io(io.recv().await.unwrap());
        actor.advance_move();
    }
    result.await.unwrap().unwrap();
    assert_eq!(actor.save_dir, new);
    assert_eq!(actor.state, TorrentState::Finished);
    assert!(actor.durable);
}

async fn select_file(
    actor: &mut Actor,
    io: &mut mpsc::UnboundedReceiver<IoEvent>,
    priority: Priority,
) -> Result<(), crate::FilePriorityError> {
    let (reply, result) = oneshot::channel();
    actor.on_select(Change::One(1, priority), reply);
    if actor.select.merge_recheck_verified.is_none() {
        let applied = io.recv().await.unwrap();
        assert!(matches!(applied, IoEvent::SelectionApplied { .. }));
        actor.on_io(applied);
        return result.await.unwrap();
    }

    // A diverted merge first drains and invalidates the old resume trust, then applies the
    // edit and finishes its full check. Drive that existing state machine rather than assuming
    // SelectionApplied is the next event.
    let mut applied = false;
    loop {
        if actor.state == TorrentState::Error
            || (applied
                && !actor.full_recheck
                && actor.state != TorrentState::Checking
                && !actor.selecting())
        {
            break;
        }
        if actor.recheck_drain {
            actor.restart_check();
        }
        let event = io.recv().await.unwrap();
        applied |= matches!(&event, IoEvent::SelectionApplied { .. });
        actor.on_io(event);
    }
    result.await.unwrap()
}

async fn start_partial_completion(actor: &mut Actor, io: &mut mpsc::UnboundedReceiver<IoEvent>) {
    actor.set_state(TorrentState::Downloading);
    select_file(actor, io, Priority::Skip).await.unwrap();
    actor.mark_checked_piece(0);
    actor.mark_checked_piece(1);
    actor.lengths_ok = true;
    actor.on_complete();
    assert_eq!(actor.state, TorrentState::Finished);
}

#[tokio::test]
async fn moving_after_selecting_a_missing_file_still_drains_the_completion_flush() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    let old = root.path().join("old");
    let new = root.path().join("new");
    // Keep b on disk: this test isolates completion-flush generations from the diverted-merge
    // recheck, which has its own integration coverage.
    write_payload(&old, &data);
    let session = session().await;
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, &old, meta);
    let (entered, running) = oneshot::channel();
    let (release, wait) = blocking_channel::channel();
    let ctx = Arc::get_mut(&mut actor.ctx).unwrap();
    ctx.storage = Arc::new(HeldFlush {
        inner: Arc::clone(&ctx.storage),
        gate: Mutex::new(Some((entered, wait))),
    });
    start_partial_completion(&mut actor, &mut io).await;
    running.await.unwrap();

    select_file(&mut actor, &mut io, Priority::Normal)
        .await
        .unwrap();
    assert_eq!(actor.state, TorrentState::Downloading);
    let (reply, result) = oneshot::channel();
    actor.start_move(new.clone(), None, None, false, None, reply);
    assert!(actor.mv.is_some());
    assert!(
        !actor.move_io_busy(),
        "move started while the disk worker was held"
    );

    release.send(()).unwrap();
    let flushed = io.recv().await.unwrap();
    assert!(matches!(
        flushed,
        IoEvent::CompleteSynced { error: None, .. }
    ));
    actor.on_io(flushed);
    actor.advance_move();
    while actor.mv.is_some() {
        actor.on_io(io.recv().await.unwrap());
        actor.advance_move();
    }
    result.await.unwrap().unwrap();
    assert_eq!(actor.save_dir, new);
    assert_eq!(actor.state, TorrentState::Downloading);
    assert!(!actor.durable);
    assert_eq!(fs::read(new.join("pay/a")).unwrap(), data[0]);
}

#[tokio::test]
async fn an_earlier_flush_cannot_make_a_later_completion_durable_on_the_same_binding() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    // An existing skipped file exercises the same completion generation without starting the
    // separate diverted-merge recheck.
    write_payload(root.path(), &data);
    let session = session().await;
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, root.path(), meta);
    start_partial_completion(&mut actor, &mut io).await;
    let earlier = io.recv().await.unwrap();
    assert!(matches!(
        earlier,
        IoEvent::CompleteSynced { error: None, .. }
    ));

    select_file(&mut actor, &mut io, Priority::Normal)
        .await
        .unwrap();
    assert_eq!(actor.state, TorrentState::Downloading);
    for (piece, payload) in (2..).zip(data[1].as_chunks::<PIECE>().0) {
        actor
            .ctx
            .storage
            .write(PieceIndex(piece), 0, &[Bytes::copy_from_slice(payload)])
            .unwrap();
        actor.mark_checked_piece(piece);
    }
    actor.on_complete();
    let lengths = next_disk_event(&mut io).await;
    assert!(matches!(
        lengths,
        IoEvent::LengthsVerified { result: Ok(()), .. }
    ));
    actor.on_io(lengths);
    assert_eq!(actor.state, TorrentState::Seeding);

    actor.on_io(earlier);
    assert!(
        !actor.durable,
        "an earlier flush did not cover the newly completed file"
    );
    let current = next_disk_event(&mut io).await;
    assert!(matches!(
        current,
        IoEvent::CompleteSynced { error: None, .. }
    ));
    actor.on_io(current);
    assert!(actor.durable);
}

#[tokio::test]
async fn initial_skip_survives_storage_loss_applying_the_selection() {
    assert_initial_skip_survives_storage_loss(false).await;
}

#[tokio::test]
async fn initial_skip_survives_storage_loss_when_coalesced_with_a_caller_edit() {
    assert_initial_skip_survives_storage_loss(true).await;
}

async fn assert_initial_skip_survives_storage_loss(coalesce_edit: bool) {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    fs::remove_file(root.path().join("pay/b")).unwrap();
    let session = session().await;
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, root.path(), Arc::clone(&meta));
    let priorities = initial_priorities(
        &meta,
        actor.ctx.storage.layout(),
        &[],
        vec![(1, Priority::Skip)],
        None,
    );
    actor.stage_initial_priorities(priorities);
    fail_root_check(&actor);
    actor
        .select
        .selection
        .as_ref()
        .unwrap()
        .fail_next_selection_stat(io::Error::from_raw_os_error(DEVICE_LOST));
    let edit = if coalesce_edit {
        let (reply, result) = oneshot::channel();
        actor.on_select(Change::One(0, Priority::High), reply);
        Some(result)
    } else {
        actor.pump_select();
        None
    };
    let applied = io.recv().await.unwrap();
    assert!(matches!(
        applied,
        IoEvent::SelectionApplied { result: Err(_), .. }
    ));
    actor.on_io(applied);
    if let Some(result) = edit {
        assert!(matches!(
            result.await.unwrap(),
            Err(crate::FilePriorityError::Storage(_))
        ));
    }
    assert_eq!(actor.state, TorrentState::Error);
    assert_eq!(actor.file_prio[1], Priority::Normal);
    assert!(actor.probe_schedule().is_some());

    actor.resume();
    actor.storage_tick(now());
    let probed = probe_reply(&mut io).await.unwrap();
    actor.on_io(IoEvent::StorageProbed(Box::new(Ok(probed))));
    while actor.state == TorrentState::Checking {
        actor.on_io(io.recv().await.unwrap());
    }
    assert_eq!(actor.file_prio, [Priority::Normal, Priority::Skip]);
    assert_eq!(actor.state, TorrentState::Finished);
    assert_eq!(actor.picker.wanted_count(), 2);
}

#[tokio::test]
async fn selection_merge_sync_loss_recovers_with_the_last_applied_selection() {
    let root = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let session = Session::new(config(state.path())).await.unwrap();
    let meta = boundary_files();
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, root.path(), Arc::clone(&meta));
    let parts =
        crate::select::parts_dir(state.path()).join(format!("{}.parts", meta.info_hash.wire_id()));
    actor.set_state(TorrentState::Downloading);
    select_file(&mut actor, &mut io, Priority::Skip)
        .await
        .unwrap();
    actor
        .ctx
        .storage
        .write(PieceIndex(0), 0, &[Bytes::from(vec![1; PIECE])])
        .unwrap();
    actor.ctx.storage.flush().unwrap();
    assert!(parts.exists());
    actor.mark_checked_piece(0);
    actor.set_state(TorrentState::Finished);
    let selection = actor.select.selection.as_ref().unwrap();
    assert_eq!(selection.diverted(), 1);
    fail_root_check(&actor);
    selection.fail_next_merge_sync(io::Error::from_raw_os_error(DEVICE_LOST));

    let error = select_file(&mut actor, &mut io, Priority::Normal)
        .await
        .unwrap_err();
    assert!(matches!(error, crate::FilePriorityError::Storage(_)));
    assert_eq!(actor.state, TorrentState::Error);
    assert!(actor.probe_schedule().is_some());
    assert_eq!(actor.file_prio[1], Priority::Skip);
    assert!(marker_reply(&mut actor, &mut io).await);
    assert!(parts.exists());

    // The returned file has the expected length, but the merge did not reach disk.
    let payload = root.path().join("boundary/b");
    fs::write(&payload, vec![0; PIECE / 2]).unwrap();

    actor.resume();
    actor.storage_tick(now());
    let probed = probe_reply(&mut io).await.unwrap();
    actor.on_io(IoEvent::StorageProbed(Box::new(Ok(probed))));
    while actor.state == TorrentState::Checking {
        actor.on_io(io.recv().await.unwrap());
    }
    assert_eq!(actor.file_prio[1], Priority::Skip);
    assert!(
        fs::read(payload).unwrap() == vec![1; PIECE / 2],
        "the returned file still contains pre-merge boundary bytes"
    );
    assert!(!parts.exists());
    assert_eq!(actor.state, TorrentState::Seeding);
    assert_eq!(actor.pieces_rechecked, 1);
    assert!(actor.durable);
}

#[tokio::test]
async fn stale_file_jobs_leave_the_new_binding_jobs_pending() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    let old = root.path().join("old");
    let new = root.path().join("new");
    write_payload(&old, &data);
    write_payload(&new, &data);
    let session = session().await;
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, &old, meta);
    inject_completion_fault(&mut actor, DEVICE_LOST);
    actor.verify_lengths();
    let old_lengths = io.recv().await.unwrap();
    assert!(matches!(
        old_lengths,
        IoEvent::LengthsVerified { result: Err(_), .. }
    ));
    actor.file_preparation = FilePreparation::Needed;
    assert!(!actor.prepare_files());
    let old_prepare = io.recv().await.unwrap();
    assert!(matches!(
        old_prepare,
        IoEvent::FilesPrepared { result: Ok(()), .. }
    ));

    // Both workers have finished. The actor can receive their old mailbox replies
    // after binding B has submitted its own jobs.
    replace_binding(&mut actor, &new);
    actor.lengths_pending = false;
    actor.verify_lengths();
    actor.file_preparation = FilePreparation::Needed;
    assert!(!actor.prepare_files());
    actor.on_io(old_lengths);
    actor.on_io(old_prepare);
    assert!(actor.lengths_pending);
    assert!(!actor.lengths_ok);
    assert!(matches!(actor.file_preparation, FilePreparation::Pending));
    assert_eq!(actor.state, TorrentState::Checking);
    assert!(!actor.durable);
    assert!(!actor.flush_retry);
    assert!(actor.error.is_none());
    assert!(actor.storage_lost.is_none());
}

#[tokio::test]
async fn recheck_retries_an_initial_skip_after_a_file_stat_error() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let skipped = root.path().join("pay/b");
    fs::remove_file(&skipped).unwrap();
    let session = Session::new(SessionConfig {
        preallocation: Preallocation::Full,
        ..session_config()
    })
    .await
    .unwrap();
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, root.path(), meta);
    actor.stage_initial_priorities(Some(vec![Priority::Normal, Priority::Skip]));
    actor
        .select
        .selection
        .as_ref()
        .unwrap()
        .fail_next_selection_stat(io::Error::from_raw_os_error(super::checkpoint::BAD_HANDLE));
    actor.pump_select();
    actor.on_io(io.recv().await.unwrap());
    assert_eq!(actor.state, TorrentState::Error);
    assert!(actor.file_error && actor.storage_lost.is_none());

    actor.recheck();
    super::checkpoint::finish_recheck(&mut actor, &mut io).await;

    assert_eq!(actor.state, TorrentState::Finished);
    assert_eq!(actor.file_prio, [Priority::Normal, Priority::Skip]);
    assert!(!skipped.exists());
}

#[tokio::test(start_paused = true)]
async fn selection_retries_after_descriptor_exhaustion_without_losing_edits() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    fs::remove_file(root.path().join("pay/b")).unwrap();
    let session = session().await;
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, root.path(), meta);
    actor.set_state(TorrentState::Downloading);
    actor.stage_initial_priorities(Some(vec![Priority::Normal, Priority::Skip]));
    let check = Arc::clone(actor.ctx.storage_check.as_ref().unwrap());
    check.fault.store(FD_EXHAUSTED, Ordering::Relaxed);
    actor
        .select
        .selection
        .as_ref()
        .unwrap()
        .fail_next_selection_stat(io::Error::from_raw_os_error(super::checkpoint::BAD_HANDLE));
    let (first, mut first_result) = oneshot::channel();
    actor.on_select(Change::One(0, Priority::High), first);
    let (second, mut second_result) = oneshot::channel();
    actor.on_select(Change::One(0, Priority::Low), second);
    let event = io.recv().await.unwrap();
    assert!(matches!(
        &event,
        IoEvent::SelectionApplied { result: Err(error), .. }
            if error.checked_root() && error.transient && !error.unavailable()
    ));
    actor.on_io(event);

    assert_eq!(actor.state, TorrentState::Downloading);
    assert_eq!(actor.file_prio, [Priority::Normal, Priority::Normal]);
    assert!(actor.storage_lost.is_none());
    assert_eq!(
        first_result.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    );
    assert_eq!(
        second_result.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    );
    let deadline = actor.fd_backoff_until.unwrap();
    actor.pump_select();
    actor.retry_pending(now());
    assert!(!actor.select.busy);
    check.fault.store(0, Ordering::Relaxed);
    advance(deadline - now()).await;
    actor.retry_pending(now());
    assert!(actor.select.busy);

    actor.on_io(io.recv().await.unwrap());
    first_result.await.unwrap().unwrap();
    assert_eq!(actor.file_prio, [Priority::High, Priority::Skip]);
    assert_eq!(
        second_result.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    );
    actor.on_io(io.recv().await.unwrap());
    second_result.await.unwrap().unwrap();
    assert_eq!(actor.file_prio, [Priority::Low, Priority::Skip]);
    assert!(!actor.selecting());
    assert!(actor.error.is_none());
}

#[tokio::test]
async fn recheck_repairs_the_storage_selection_after_a_partially_applied_edit() {
    let (meta, data) = two_files();
    let root = tempfile::tempdir().unwrap();
    write_payload(root.path(), &data);
    let skipped = root.path().join("pay/a");
    fs::remove_file(&skipped).unwrap();
    let session = Session::new(SessionConfig {
        preallocation: Preallocation::Full,
        ..session_config()
    })
    .await
    .unwrap();
    let (mut actor, _rx, mut io, _) = actor_with_metainfo(&session, root.path(), meta);
    actor.set_state(TorrentState::Downloading);
    let (reply, result) = oneshot::channel();
    actor.on_select(Change::One(0, Priority::Skip), reply);
    actor.on_io(io.recv().await.unwrap());
    result.await.unwrap().unwrap();

    let selection = actor.select.selection.as_ref().unwrap();
    assert_eq!(selection.diverted(), 1);
    selection.fail_next_selection_stat(io::Error::from_raw_os_error(super::checkpoint::BAD_HANDLE));
    let (reply, result) = oneshot::channel();
    actor.on_select(Change::All(vec![Priority::Normal, Priority::Skip]), reply);
    while !actor.select.busy {
        if actor.recheck_drain {
            actor.restart_check();
        }
        if actor.select.busy {
            break;
        }
        actor.on_io(next_disk_event(&mut io).await);
    }
    let applied = next_disk_event(&mut io).await;
    assert!(matches!(applied, IoEvent::SelectionApplied { .. }));
    actor.on_io(applied);
    assert!(matches!(
        result.await.unwrap(),
        Err(crate::FilePriorityError::Storage(_))
    ));
    assert_eq!(actor.state, TorrentState::Error);
    assert!(actor.file_error && actor.storage_lost.is_none());
    assert_eq!(actor.file_prio, [Priority::Skip, Priority::Normal]);
    assert_eq!(actor.select.selection.as_ref().unwrap().diverted(), 0);

    actor.recheck();
    super::checkpoint::finish_recheck(&mut actor, &mut io).await;

    assert_eq!(actor.state, TorrentState::Finished);
    assert_eq!(actor.file_prio, [Priority::Skip, Priority::Normal]);
    assert_eq!(actor.select.selection.as_ref().unwrap().diverted(), 1);
    assert!(!skipped.exists());
}
