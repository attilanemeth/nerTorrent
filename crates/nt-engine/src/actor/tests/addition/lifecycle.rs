use super::*;
use crate::SaveMatch;

async fn budgeted_add(
    engine: &crate::Engine,
    budget: &Arc<tokio::sync::Semaphore>,
    command: Command,
) -> oneshot::Receiver<CommandResult> {
    let permit = Arc::clone(budget).acquire_owned().await.unwrap();
    let (reply, result) = oneshot::channel();
    engine
        .tx
        .send(QueuedMsg {
            msg: Msg::Command(command, reply),
            _payload_budget: Some(permit),
        })
        .await
        .unwrap();
    result
}

#[tokio::test]
async fn add_queue_is_bounded_and_keeps_budgets_after_reply_cancellation() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("payload");
    let actor = offline_actor(state.clone()).await;
    let (waiting, release) = actor.shared.gate_add_preparation();
    let (engine, task) = run_actor(actor);
    let pending_limit = engine.tx.max_capacity();
    let budget = Arc::new(tokio::sync::Semaphore::new(pending_limit + 2));
    let command = add_command(&root, "new", 1);
    let first = budgeted_add(&engine, &budget, command.clone()).await;
    tokio::time::timeout(WATCHDOG, waiting)
        .await
        .unwrap()
        .unwrap();
    drop(first);
    let mut duplicates = Vec::new();
    for _ in 0..pending_limit {
        duplicates.push(budgeted_add(&engine, &budget, command.clone()).await);
    }
    let overflow = budgeted_add(&engine, &budget, command).await;
    let error = tokio::time::timeout(CONTROL_DEADLINE, overflow)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Busy);
    assert_eq!(
        budget.available_permits(),
        1,
        "active and pending requests retain their byte permits"
    );
    release.send(Ok(())).unwrap();
    for duplicate in duplicates {
        let error = tokio::time::timeout(WATCHDOG, duplicate)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code, CommandErrorCode::Duplicate);
    }
    assert_eq!(budget.available_permits(), pending_limit + 2);
    assert_eq!(engine.snapshot().torrents.len(), 1);
    engine.shutdown().await;
    task.await.unwrap();
    assert_eq!(load_state(&state).unwrap().torrents.len(), 1);
}

#[tokio::test]
async fn pending_add_bytes_count_allocated_metainfo_and_are_released_on_admission() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("payload");
    let actor = offline_actor(work.path().join("state")).await;
    let (waiting, release) = actor.shared.gate_add_preparation();
    let (engine, task) = run_actor(actor);
    let reserved = |name, digest, capacity| {
        let mut command = add_command(&root, name, digest);
        if let Command::AddTorrent {
            source: MetainfoSource::Bytes(bytes),
            ..
        } = &mut command
        {
            bytes.reserve_exact(capacity - bytes.len());
        }
        command
    };
    // The pending-byte cap does not lower the existing limit for an add that
    // starts immediately. Count allocated capacity even for short metainfo.
    let first = enqueue(
        &engine,
        reserved("first", 1, crate::MAILBOX_PAYLOAD_BYTES + 1),
    )
    .await;
    tokio::time::timeout(WATCHDOG, waiting)
        .await
        .unwrap()
        .unwrap();
    let queued = enqueue(&engine, reserved("queued", 2, 9 * 1024 * 1024)).await;
    let overflow = enqueue(&engine, reserved("overflow", 3, 9 * 1024 * 1024)).await;
    assert_eq!(
        tokio::time::timeout(CONTROL_DEADLINE, overflow)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err()
            .code,
        CommandErrorCode::Busy
    );
    release.send(Ok(())).unwrap();
    tokio::time::timeout(WATCHDOG, async {
        first.await.unwrap().unwrap();
        queued.await.unwrap().unwrap();
        engine
            .command(reserved("retry", 3, 9 * 1024 * 1024))
            .await
            .unwrap();
    })
    .await
    .unwrap();
    assert_eq!(engine.snapshot().torrents.len(), 3);
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
async fn failed_metainfo_preparation_releases_the_claim_and_budget() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    fs::create_dir_all(&state).unwrap();
    // Saving metainfo fails after acquiring the output claim.
    fs::write(state.join(TORRENT_DIR), b"not a directory").unwrap();
    let actor = offline_actor(state.clone()).await;
    let outputs = Arc::clone(&actor.outputs);
    let pending = TorrentId(actor.next_id);
    let (engine, task) = run_actor(actor);
    let budget = Arc::new(tokio::sync::Semaphore::new(1));
    let command = add_command(&work.path().join("payload"), "new", 1);
    let result = budgeted_add(&engine, &budget, command.clone()).await;
    assert_eq!(
        tokio::time::timeout(WATCHDOG, result)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err()
            .code,
        CommandErrorCode::Io
    );
    assert_eq!(budget.available_permits(), 1);
    assert!(outputs.layout(pending).is_none());
    assert!(engine.snapshot().torrents.is_empty());
    fs::remove_file(state.join(TORRENT_DIR)).unwrap();
    assert!(
        tokio::time::timeout(WATCHDOG, engine.command(command))
            .await
            .unwrap()
            .is_ok()
    );
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
async fn rejected_add_discards_gated_session_claim_and_created_metainfo() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("payload");
    let actor = offline_actor(state.clone()).await;
    let outputs = Arc::clone(&actor.outputs);
    let session = Arc::clone(&actor.session);
    let pending = TorrentId(actor.next_id);
    let (entered, release) = actor.shared.gate_save(SaveMatch::Addition(pending));
    let mut command = add_command(&root, "new", 1);
    if let Command::AddTorrent { paused, .. } = &mut command {
        *paused = false;
    }
    let hash = Metainfo::from_bytes(&torrent("new", 1))
        .unwrap()
        .info_hash
        .wire_id();
    let (engine, task) = run_actor(actor);
    let added = enqueue(&engine, command).await;
    tokio::time::timeout(WATCHDOG, entered)
        .await
        .unwrap()
        .unwrap();
    assert!(outputs.layout(pending).is_some());
    assert!(!root.join("new").exists());
    release.send(Err(io::Error::other("reject add"))).unwrap();
    assert!(
        tokio::time::timeout(WATCHDOG, added)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert!(outputs.layout(pending).is_none());
    assert!(!session.has_output_reservation(hash));
    assert!(
        fs::read_dir(state.join(TORRENT_DIR))
            .unwrap()
            .next()
            .is_none()
    );
    assert!(!root.join("new").exists());
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
async fn shutdown_discards_active_and_pending_adds_without_publication() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("payload");
    let actor = offline_actor(state.clone()).await;
    let outputs = Arc::clone(&actor.outputs);
    let pending = TorrentId(actor.next_id);
    let (entered, waiting) = oneshot::channel();
    let (release, proceed) = oneshot::channel();
    actor.outputs.after_next_snapshot(move || {
        let _ = entered.send(());
        let _ = proceed.blocking_recv();
    });
    let (engine, task) = run_actor(actor);
    let budget = Arc::new(tokio::sync::Semaphore::new(2));
    let mut command = add_command(&root, "new", 1);
    if let Command::AddTorrent { paused, .. } = &mut command {
        *paused = false;
    }
    let added = budgeted_add(&engine, &budget, command).await;
    tokio::time::timeout(WATCHDOG, waiting)
        .await
        .unwrap()
        .unwrap();
    let queued = budgeted_add(&engine, &budget, add_command(&root, "queued", 2)).await;
    let (reply, stopped) = oneshot::channel();
    engine.tx.send(Msg::Shutdown(reply).into()).await.unwrap();
    tokio::time::timeout(CONTROL_DEADLINE, engine.queries.closed())
        .await
        .unwrap();
    // Shutdown has entered, but it must account for the submitted disk closure
    // until the closure can finish and its provisional resources are discarded.
    assert_eq!(budget.available_permits(), 1);
    assert!(queued.await.is_err());
    release.send(()).unwrap();
    tokio::time::timeout(WATCHDOG, stopped)
        .await
        .unwrap()
        .unwrap();
    task.await.unwrap();
    assert!(added.await.is_err());
    assert_eq!(budget.available_permits(), 2);
    assert!(outputs.layout(pending).is_none());
    assert!(load_state(&state).unwrap().torrents.is_empty());
    assert!(
        fs::read_dir(state.join(TORRENT_DIR))
            .unwrap()
            .next()
            .is_none()
    );
    assert!(!root.join("new").exists());
}

#[tokio::test]
async fn removal_during_add_inspection_is_not_resurrected_by_add_commit() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("payload");
    let mut actor = offline_actor(state.clone()).await;
    let CommandOutcome::Added { id } = actor
        .command(add_command(&root, "existing", 1))
        .await
        .unwrap()
    else {
        panic!("expected add");
    };
    let pending = TorrentId(actor.next_id);
    let (entered, waiting) = oneshot::channel();
    let (release, proceed) = oneshot::channel();
    actor.outputs.after_next_snapshot(move || {
        let _ = entered.send(());
        let _ = proceed.blocking_recv();
    });
    let (engine, task) = run_actor(actor);
    let added = enqueue(&engine, add_command(&root, "new", 2)).await;
    tokio::time::timeout(WATCHDOG, waiting)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(
        CONTROL_DEADLINE,
        engine.command(Command::Remove {
            id,
            delete_files: false,
        }),
    )
    .await
    .unwrap()
    .unwrap();
    release.send(()).unwrap();
    assert!(matches!(
        tokio::time::timeout(WATCHDOG, added).await.unwrap().unwrap(),
        Ok(CommandOutcome::Added { id }) if id == pending
    ));
    engine.shutdown().await;
    task.await.unwrap();
    let saved = load_state(&state).unwrap();
    assert_eq!(saved.torrents.len(), 1);
    assert_eq!(saved.torrents[0].id, pending);
}

#[test]
fn abandoned_list_write_keeps_metainfo_if_it_still_publishes() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let actor = offline_actor(state.clone()).await;
        let pending = TorrentId(actor.next_id);
        let (entered, release) = actor.shared.gate_save(SaveMatch::Addition(pending));
        let (engine, task) = run_actor(actor);
        let added = enqueue(&engine, add_command(&work.path().join("payload"), "new", 1)).await;
        tokio::time::timeout(WATCHDOG, entered)
            .await
            .unwrap()
            .unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(added.await.is_err());
        // The filesystem closure survives cancellation of its actor waiter.
        release.send(Ok(())).unwrap();
    });
    // Runtime shutdown drains all submitted blocking work, including any
    // erroneous cleanup scheduled by dropping the abandoned preparation.
    drop(runtime);
    let saved = load_state(&state).unwrap();
    assert_eq!(saved.torrents.len(), 1);
    let StoredSource::File { path, .. } = &saved.torrents[0].source else {
        panic!("expected persisted metainfo");
    };
    Metainfo::from_bytes(&fs::read(path).unwrap()).unwrap();
}
