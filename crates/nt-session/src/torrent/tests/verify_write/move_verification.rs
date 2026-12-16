use super::*;
use crate::torrent::streaming::StreamCmd;

#[derive(Clone, Copy)]
enum Move {
    Direct,
    Approve,
    Reject,
}

#[tokio::test]
async fn direct_move_waits_for_destination_verification() {
    move_waits_for_verification(Move::Direct).await;
}

#[tokio::test]
async fn staged_approval_waits_for_destination_verification() {
    move_waits_for_verification(Move::Approve).await;
}

#[tokio::test]
async fn staged_rejection_waits_for_restored_storage_verification() {
    move_waits_for_verification(Move::Reject).await;
}

#[tokio::test]
async fn staged_rename_rechecks_a_same_length_overwrite() {
    let source = tempfile::tempdir().unwrap();
    let destination = tempfile::tempdir().unwrap();
    std::fs::write(source.path().join("payload"), b"yes").unwrap();
    let session = single_worker_session().await;
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, source.path(), single_file(BLOCK_SIZE, b"yes"));
    actor.set_queued(false);
    actor.slot_pending = false;
    actor.start_check();
    while actor.state == TorrentState::Checking {
        step_actor(&mut actor, &mut io).await;
    }
    assert_eq!(actor.state, TorrentState::Seeding);
    let checked = actor.pieces_rechecked;

    let (reply, mut moved) = oneshot::channel();
    let (ready, mut proposed) = oneshot::channel();
    actor.start_move(
        destination.path().to_path_buf(),
        None,
        None,
        false,
        Some(MoveApproval {
            ready,
            recovery: None,
            pinned: None,
        }),
        reply,
    );
    while !actor.awaiting_move_commit() {
        step_actor(&mut actor, &mut io).await;
    }
    let path = destination.path().join("payload");
    std::fs::write(&path, b"bad").unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000))
        .unwrap();
    let (decision, _) = proposed.try_recv().unwrap();
    decision.send(true).unwrap();
    let saved = Actor::move_decision(&mut actor.mv).await;
    actor.settle_move(saved);
    while actor.mv.is_some() {
        step_actor(&mut actor, &mut io).await;
    }
    moved.try_recv().unwrap().unwrap();
    assert!(!actor.picker.have(PIECE));
    assert_eq!(actor.state, TorrentState::Downloading);
    assert_eq!(actor.pieces_rechecked, checked + 1);
}

async fn move_waits_for_verification(kind: Move) {
    let fixture = tempfile::tempdir().unwrap();
    let source = fixture.path().join("source");
    let destination = fixture.path().join("destination");
    let state = fixture.path().join("state");
    let data = b"verified payload";
    for root in [&source, &destination] {
        std::fs::create_dir(root).unwrap();
        std::fs::write(root.join("payload"), data).unwrap();
    }
    let session = Session::new(SessionConfig {
        state_dir: Some(state.clone()),
        disk_threads: 1,
        hasher_threads: 1,
        ..session_config()
    })
    .await
    .unwrap();
    let meta = single_file(BLOCK_SIZE, data);
    let (mut actor, _, mut io, stats) = actor_with_metainfo(&session, &source, Arc::clone(&meta));
    // Use a fixed earlier completion so the test cannot pass within the same clock tick.
    let completed_at = Some(1_700_000_000);
    actor.ckpt.base.completed_at = completed_at;
    actor.set_queued(false);
    actor.slot_pending = false;
    actor.start_check();
    while actor.state == TorrentState::Checking {
        step_actor(&mut actor, &mut io).await;
    }
    assert_eq!(actor.state, TorrentState::Seeding);
    assert!(actor.picker.have(PIECE));

    let (gate, waiting, release) = Gate::new();
    actor.submit_hash(HashJob {
        data: vec![],
        algo: HashAlgo::Sha1,
        on_done: Box::new(move |_| gate.wait()),
    });
    entered(waiting).await;

    let (reply, mut moved) = oneshot::channel();
    let (ready, mut proposed) = oneshot::channel();
    actor.start_move(
        destination.clone(),
        None,
        None,
        false,
        (!matches!(kind, Move::Direct)).then_some(MoveApproval {
            ready,
            recovery: None,
            pinned: None,
        }),
        reply,
    );
    if !matches!(kind, Move::Direct) {
        while !actor.awaiting_move_commit() {
            step_actor(&mut actor, &mut io).await;
        }
        let (decision, binding) = proposed.try_recv().unwrap();
        let root = nt_storage::bound::SaveDirectory::open(&destination).unwrap();
        assert_eq!(
            binding,
            Some((crate::save_volume(&root, &destination).unwrap(), false))
        );
        decision.send(!matches!(kind, Move::Reject)).unwrap();
        let saved = Actor::move_decision(&mut actor.mv).await;
        actor.settle_move(saved);
    }
    let (reply, mut reading) = oneshot::channel();
    let (ack, queued) = oneshot::channel();
    actor.on_stream(
        StreamCmd::Read {
            file: 0,
            offset: 0,
            len: data.len() as u64,
            reply,
        },
        ack,
    );
    queued.await.unwrap().unwrap();

    loop {
        let event = next_io(&mut io).await;
        let submits_hash = matches!(event, IoEvent::CheckRead { result: Ok(_), .. });
        actor.on_io(event);
        actor.advance_move();
        assert!(actor.mv.is_some(), "move settled before verification");
        if submits_hash {
            break;
        }
    }
    assert_eq!(session.memory_stats().hash_job_bytes, data.len() as u64);
    assert!(!actor.picker.have(PIECE));
    assert_eq!(actor.wanted_left, data.len() as u64);
    assert_eq!(actor.state, TorrentState::Checking);
    assert_eq!(actor.range_reads, 0);
    assert!(matches!(
        moved.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert!(matches!(
        reading.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert!(!actor.ckpt.in_flight);
    let record = || {
        nt_resume::load_record(&state.join("resume"), meta.info_hash)
            .unwrap()
            .unwrap()
            .data
    };
    let before = record();
    assert_eq!(before.save_path, source);
    assert_eq!(before.stats.completed_at, completed_at);

    release.send(()).unwrap();
    while actor.mv.is_some() {
        step_actor(&mut actor, &mut io).await;
    }
    moved.try_recv().unwrap().unwrap();
    while actor.range_reads != 0 {
        step_actor(&mut actor, &mut io).await;
    }
    let result = reading.try_recv().unwrap().unwrap();
    assert_eq!(&result[..], data);
    let record = record();
    let winner = if matches!(kind, Move::Reject) {
        source
    } else {
        destination
    };
    assert_eq!(record.save_path, winner);
    assert!(record.have.get(PIECE.0));
    assert!(actor.picker.have(PIECE));
    assert_eq!(record.stats.completed_at, completed_at);
    assert_eq!(stats.borrow().completed_at, completed_at);
}

async fn step_actor(actor: &mut Actor, io: &mut mpsc::UnboundedReceiver<IoEvent>) {
    actor.on_io(next_io(io).await);
    actor.advance_move();
}

#[tokio::test]
async fn diverted_slices_are_verified_from_parts_and_the_checkpoint_distrusts_the_real_file() {
    let fixture = tempfile::tempdir().unwrap();
    let source = fixture.path().join("source");
    let destination = fixture.path().join("destination");
    let state = fixture.path().join("state");
    std::fs::create_dir_all(source.join("payload")).unwrap();
    std::fs::create_dir_all(destination.join("payload")).unwrap();
    std::fs::write(destination.join("payload/skipped"), b"bad").unwrap();
    let session = Session::new(SessionConfig {
        state_dir: Some(state.clone()),
        ..session_config()
    })
    .await
    .unwrap();
    let file = |name| {
        OwnedValue::dict()
            .with("path", vec![OwnedValue::from(name)])
            .with("length", 3)
    };
    let meta = encode(
        OwnedValue::dict()
            .with("name", "payload")
            .with("piece length", BLOCK_SIZE as i64)
            .with("pieces", nt_hash::sha1(b"onetwo").0.to_vec())
            .with("files", vec![file("wanted"), file("skipped")]),
    );
    let (mut actor, _, mut io, _) = actor_with_metainfo(&session, &source, Arc::clone(&meta));
    actor.set_queued(false);
    actor.slot_pending = false;
    actor.check_deferred = true;
    actor.queue_select(
        vec![nt_picker::Priority::Normal, nt_picker::Priority::Skip],
        None,
    );
    while actor.selecting() {
        step_actor(&mut actor, &mut io).await;
    }
    actor
        .ctx
        .storage
        .write(PIECE, 0, &[Bytes::from_static(b"onetwo")])
        .unwrap();
    actor.start_check();
    while actor.state == TorrentState::Checking {
        step_actor(&mut actor, &mut io).await;
    }
    assert!(actor.picker.have(PIECE));
    assert!(!source.join("payload/skipped").exists());
    let before = actor.pieces_rechecked;

    let (reply, mut moved) = oneshot::channel();
    actor.start_move(destination.clone(), None, None, false, None, reply);
    while actor.mv.is_some() {
        step_actor(&mut actor, &mut io).await;
    }
    moved.try_recv().unwrap().unwrap();
    assert!(actor.picker.have(PIECE));
    assert_eq!(
        actor.ctx.storage.read(PIECE, 0, 6).unwrap().as_ref(),
        b"onetwo"
    );
    assert_eq!(
        std::fs::read(destination.join("payload/skipped")).unwrap(),
        b"bad"
    );
    let loaded = resume::load(
        &resume::dir(&state),
        &meta,
        actor.ctx.storage.layout(),
        &destination,
        &actor.ctx.stat,
        false,
    )
    .restored
    .unwrap();
    assert!(!loaded.trusted.get(PIECE.0));
    assert!(loaded.recheck.get(PIECE.0));
    assert_eq!(actor.pieces_rechecked, before + 1);
}

#[tokio::test]
async fn deferred_move_invalidates_destination_resume_bits_before_restart() {
    deferred_move_preserves_sequential(None, false).await;
}

#[tokio::test]
async fn deferred_move_keeps_an_explicit_sequential_override() {
    deferred_move_preserves_sequential(Some(false), false).await;
}

#[tokio::test]
async fn deferred_move_updates_settings_on_a_marked_checkpoint() {
    deferred_move_preserves_sequential(Some(false), true).await;
}

async fn deferred_move_preserves_sequential(
    sequential_override: Option<bool>,
    needs_revalidation: bool,
) {
    let fixture = tempfile::tempdir().unwrap();
    let source = fixture.path().join("source");
    let destination = fixture.path().join("destination");
    let state = fixture.path().join("state");
    std::fs::create_dir(&source).unwrap();
    std::fs::create_dir(&destination).unwrap();
    std::fs::write(destination.join("payload"), b"bad").unwrap();
    let session = Session::new(SessionConfig {
        state_dir: Some(state.clone()),
        ..session_config()
    })
    .await
    .unwrap();
    let meta = single_file(BLOCK_SIZE, b"yes");
    let (mut actor, _, mut io, _) = actor_with_metainfo(&session, &source, Arc::clone(&meta));
    actor.set_queued(false);
    actor.slot_pending = false;
    actor.confirmed_file_selection = true;
    actor.pause();
    actor.check_deferred = true;
    let original_generation = actor.storage_generation;

    let dir = resume::dir(&state);
    std::fs::create_dir_all(&dir).unwrap();
    let path = destination.join("payload");
    let destination_stat: resume::StatFn = Arc::new(move |file| {
        assert_eq!(file, 0);
        let metadata = std::fs::metadata(&path).unwrap();
        Ok(Some(nt_storage::FileStat {
            len: metadata.len(),
            modified: Some(metadata.modified().unwrap()),
        }))
    });
    let mut record = nt_resume::ResumeData::new(
        meta.info_hash,
        destination.clone(),
        Bitfield::full(1),
        resume::file_states(actor.ctx.storage.layout(), &destination_stat),
    );
    record.sequential = true;
    record.needs_revalidation = needs_revalidation;
    // Exercise replacement of the source binding on a single-volume test machine.
    actor.save_volume = Some(crate::SaveVolume::Windows(u64::MAX));
    nt_resume::write_atomic(&dir, meta.info_hash, &record.encode()).unwrap();
    if let Some(enabled) = sequential_override {
        let (reply, result) = oneshot::channel();
        actor.on_stream(StreamCmd::Sequential(enabled), reply);
        result.await.unwrap().unwrap();
    }

    let (reply, mut moved) = oneshot::channel();
    actor.start_move(destination.clone(), None, None, false, None, reply);
    while actor.mv.is_some() {
        step_actor(&mut actor, &mut io).await;
    }
    moved.try_recv().unwrap().unwrap();
    assert!(actor.user_paused && actor.check_deferred);
    assert!(!actor.ckpt.in_flight);
    let expected_sequential = sequential_override.unwrap_or(true);
    let invalidated = nt_resume::load(&dir, meta.info_hash).unwrap().unwrap();
    assert_eq!(invalidated.needs_revalidation, needs_revalidation);
    assert_eq!(invalidated.have.get(PIECE.0), needs_revalidation);
    assert!(invalidated.paused);
    assert_eq!(invalidated.save_path, resume::absolute(&destination));
    let root = nt_storage::bound::SaveDirectory::open(&destination).unwrap();
    assert_eq!(
        invalidated.save_volume,
        Some(crate::save_volume(&root, &destination).unwrap())
    );
    assert_eq!(invalidated.sequential, expected_sequential);
    assert_eq!(actor.sequential, expected_sequential);
    assert_eq!(actor.picker.sequential(), expected_sequential);
    actor.on_io(IoEvent::NothingOnDisk(original_generation));
    assert!(
        actor
            .check_mask
            .as_ref()
            .is_some_and(|mask| mask.get(PIECE.0))
    );

    drop(actor);
    session.shutdown().await;

    let session = Session::new(SessionConfig {
        state_dir: Some(state),
        ..session_config()
    })
    .await
    .unwrap();
    let (mut actor, _, mut io, _) = actor_with_metainfo(&session, &destination, meta);
    actor.set_queued(false);
    actor.slot_pending = false;
    actor.start_check();
    while actor.state == TorrentState::Checking {
        step_actor(&mut actor, &mut io).await;
    }
    assert!(!actor.picker.have(PIECE));
    assert_eq!(actor.pieces_rechecked, 1);
    assert_eq!(actor.pieces_resumed, 0);
    assert_eq!(actor.picker.sequential(), expected_sequential);
}

#[tokio::test]
async fn rename_recreates_a_missing_empty_file_without_hashing() {
    let source = tempfile::tempdir().unwrap();
    let destination = tempfile::tempdir().unwrap();
    let root = source.path().join("payload");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(root.join("data"), b"yes").unwrap();
    std::fs::write(root.join("empty"), []).unwrap();
    let file = |name, length| {
        OwnedValue::dict()
            .with("path", vec![OwnedValue::from(name)])
            .with("length", length)
    };
    let meta = encode(
        OwnedValue::dict()
            .with("name", "payload")
            .with("piece length", BLOCK_SIZE as i64)
            .with("pieces", nt_hash::sha1(b"yes").0.to_vec())
            .with("files", vec![file("data", 3), file("empty", 0)]),
    );
    let session = single_worker_session().await;
    let (mut actor, _, mut io, _) = actor_with_metainfo(&session, source.path(), meta);
    actor.set_queued(false);
    actor.slot_pending = false;
    actor.start_check();
    while actor.state == TorrentState::Checking {
        step_actor(&mut actor, &mut io).await;
    }
    assert_eq!(actor.state, TorrentState::Seeding);
    let checked = actor.pieces_rechecked;
    std::fs::remove_file(root.join("empty")).unwrap();

    let (reply, mut moved) = oneshot::channel();
    actor.start_move(
        destination.path().to_path_buf(),
        None,
        None,
        false,
        None,
        reply,
    );
    while actor.mv.is_some() {
        step_actor(&mut actor, &mut io).await;
    }
    moved.try_recv().unwrap().unwrap();
    assert_eq!(actor.state, TorrentState::Seeding);
    assert_eq!(actor.pieces_rechecked, checked);
    assert_eq!(
        std::fs::metadata(destination.path().join("payload/empty"))
            .unwrap()
            .len(),
        0
    );
}

#[tokio::test]
async fn rename_checks_lengths_even_when_no_pieces_need_hashing() {
    let source = tempfile::tempdir().unwrap();
    let destination = tempfile::tempdir().unwrap();
    let path = source.path().join("payload");
    std::fs::write(&path, b"yes").unwrap();
    let session = single_worker_session().await;
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, source.path(), single_file(BLOCK_SIZE, b"yes"));
    actor.set_queued(false);
    actor.slot_pending = false;
    actor.start_check();
    while actor.state == TorrentState::Checking {
        step_actor(&mut actor, &mut io).await;
    }
    assert_eq!(actor.state, TorrentState::Seeding);
    let checked = actor.pieces_rechecked;
    // The oversized file is unchanged between staging and approval.
    std::fs::write(&path, b"yes and trailing bytes").unwrap();

    let (reply, mut moved) = oneshot::channel();
    actor.start_move(
        destination.path().to_path_buf(),
        None,
        None,
        false,
        None,
        reply,
    );
    while actor.mv.is_some() {
        step_actor(&mut actor, &mut io).await;
    }
    assert!(matches!(
        moved.try_recv().unwrap(),
        Err(MoveError::Verification(_))
    ));
    assert_eq!(actor.state, TorrentState::Error);
    assert_eq!(actor.pieces_rechecked, checked);
}

#[tokio::test]
async fn a_missing_diverted_interior_piece_cannot_keep_its_have_bit() {
    let fixture = tempfile::tempdir().unwrap();
    let source = fixture.path().join("source");
    let destination = fixture.path().join("destination");
    std::fs::create_dir(&source).unwrap();
    std::fs::write(source.join("payload"), b"yes").unwrap();
    let session = single_worker_session().await;
    let (mut actor, _, mut io, _) =
        actor_with_metainfo(&session, &source, single_file(BLOCK_SIZE, b"yes"));
    actor.set_queued(false);
    actor.slot_pending = false;
    actor.start_check();
    while actor.state == TorrentState::Checking {
        step_actor(&mut actor, &mut io).await;
    }
    assert!(actor.picker.have(PIECE));

    std::fs::remove_file(source.join("payload")).unwrap();
    actor.queue_select(vec![nt_picker::Priority::Skip], None);
    while actor.selecting() {
        step_actor(&mut actor, &mut io).await;
    }
    assert!(actor.picker.have(PIECE));
    let checked = actor.pieces_rechecked;

    let (reply, mut moved) = oneshot::channel();
    actor.start_move(destination, None, None, false, None, reply);
    while actor.mv.is_some() {
        step_actor(&mut actor, &mut io).await;
    }
    moved.try_recv().unwrap().unwrap();
    assert!(!actor.picker.have(PIECE));
    assert_eq!(actor.pieces_rechecked, checked);
}

#[tokio::test]
async fn terminal_move_verification_error_settles_without_a_new_checkpoint() {
    let fixture = tempfile::tempdir().unwrap();
    let source = fixture.path().join("source");
    let destination = fixture.path().join("destination");
    let state = fixture.path().join("state");
    std::fs::create_dir(&source).unwrap();
    std::fs::create_dir(&destination).unwrap();
    std::fs::write(source.join("payload"), b"yes").unwrap();
    let session = Session::new(SessionConfig {
        state_dir: Some(state.clone()),
        ..session_config()
    })
    .await
    .unwrap();
    let meta = single_file(BLOCK_SIZE, b"yes");
    let (mut actor, _, mut io, _) = actor_with_metainfo(&session, &source, Arc::clone(&meta));
    actor.set_queued(false);
    actor.slot_pending = false;
    actor.start_check();
    while actor.state == TorrentState::Checking {
        step_actor(&mut actor, &mut io).await;
    }
    actor.dispatch_checkpoint(crate::torrent::maintenance::now());
    while actor.ckpt.in_flight {
        step_actor(&mut actor, &mut io).await;
    }
    // The duplicate's declared prefix hashes correctly, but the length check must fail.
    for root in [&source, &destination] {
        std::fs::write(root.join("payload"), b"yes plus trailing bytes").unwrap();
    }
    let (reply, mut moved) = oneshot::channel();
    actor.start_move(destination.clone(), None, None, false, None, reply);
    while actor.mv.is_some() {
        step_actor(&mut actor, &mut io).await;
    }
    assert!(matches!(
        moved.try_recv().unwrap(),
        Err(MoveError::Verification(_))
    ));
    assert_eq!(actor.state, TorrentState::Error);
    assert_eq!(actor.save_dir, destination);
    let record = nt_resume::load_record(&resume::dir(&state), meta.info_hash)
        .unwrap()
        .unwrap();
    assert_eq!(record.data.save_path, source);
}
