use super::*;

const WATCHDOG: Duration = Duration::from_secs(10);

fn add_command(root: &Path, name: &str, digest: u8) -> Command {
    Command::AddTorrent {
        source: MetainfoSource::Bytes(super::removal::torrent(name, digest)),
        root_name: None,
        path_mappings: Vec::new(),
        incomplete_path: None,
        save_path: root.to_owned(),
        paused: true,
        preallocation: None,
        file_priorities: Vec::new(),
        labels: Vec::new(),
    }
}

async fn enqueue(engine: &crate::Engine, command: Command) -> oneshot::Receiver<CommandResult> {
    let (reply, result) = oneshot::channel();
    engine
        .tx
        .send(Msg::Command(command, reply).into())
        .await
        .unwrap();
    result
}

#[tokio::test]
async fn stalled_verification_start_does_not_block_another_check_or_add() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let root = work.path().join("payload");
    // Test disjoint files in an established save root. Creating the shared root
    // itself is a genuine overlapping filesystem mutation and may return Busy.
    std::fs::create_dir(&root).unwrap();
    let mut ids = Vec::new();
    for (name, digest) in [("slow", 1), ("quick", 2)] {
        let CommandOutcome::Added { id } = actor
            .command(add_command(&root, name, digest))
            .await
            .unwrap()
        else {
            panic!("expected addition")
        };
        assert!(actor.entries[actor.find(id).unwrap()].handle.is_none());
        ids.push(id);
    }
    let (waiting, release) = actor.rechecks.gate(ids[0]);
    let (engine, task) = run_actor(actor);
    let slow = enqueue(&engine, Command::Recheck { id: ids[0] }).await;
    tokio::time::timeout(WATCHDOG, waiting)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        engine.snapshot().torrents[&ids[0]].row.verification,
        nt_api::snapshot::VerificationState::Queued
    );
    let quick = enqueue(&engine, Command::Recheck { id: ids[1] }).await;
    let added = enqueue(&engine, add_command(&root, "new", 3)).await;
    let duplicate = enqueue(&engine, Command::Recheck { id: ids[0] }).await;
    let removal = enqueue(
        &engine,
        Command::Remove {
            id: ids[0],
            delete_files: false,
        },
    )
    .await;
    let independent = tokio::time::timeout(Duration::from_secs(2), async {
        quick.await.unwrap().unwrap();
        assert!(matches!(
            added.await.unwrap().unwrap(),
            CommandOutcome::Added { .. }
        ));
        assert_eq!(
            duplicate.await.unwrap().unwrap_err().code,
            CommandErrorCode::Busy
        );
        assert_eq!(
            removal.await.unwrap().unwrap_err().code,
            CommandErrorCode::Busy
        );
        assert!(engine.detail(ids[0]).await.is_some());
        assert!(engine.metainfo(ids[0]).await.unwrap().is_some());
        assert_eq!(
            engine
                .file_table(ids[0], Default::default())
                .await
                .unwrap()
                .count,
            Some(1)
        );
        assert_eq!(
            engine
                .file_status(ids[0], vec![FileIndex(0)])
                .await
                .unwrap()
                .len(),
            1
        );
        engine
            .detail_tables(
                ids[0],
                nt_api::command::DetailParts {
                    files: true,
                    ..Default::default()
                },
                1,
            )
            .await
            .unwrap();
    })
    .await;
    let _ = release.send(());
    tokio::time::timeout(WATCHDOG, slow)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    engine.shutdown().await;
    task.await.unwrap();
    assert!(
        independent.is_ok(),
        "an unrelated operation waited for verification startup"
    );
}

#[tokio::test]
async fn cancelled_reply_keeps_verification_start_owned_until_shutdown_drains_it() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let CommandOutcome::Added { id } = actor
        .command(add_command(work.path(), "slow", 4))
        .await
        .unwrap()
    else {
        panic!("expected addition")
    };
    let (waiting, release) = actor.rechecks.gate(id);
    let (engine, task) = run_actor(actor);
    let reply = enqueue(&engine, Command::Recheck { id }).await;
    tokio::time::timeout(WATCHDOG, waiting)
        .await
        .unwrap()
        .unwrap();
    drop(reply);
    let duplicate = enqueue(&engine, Command::Recheck { id }).await;
    assert_eq!(
        duplicate.await.unwrap().unwrap_err().code,
        CommandErrorCode::Busy
    );
    let (done, stopped) = oneshot::channel();
    engine.tx.send(Msg::Shutdown(done).into()).await.unwrap();
    let _ = release.send(());
    tokio::time::timeout(WATCHDOG, stopped)
        .await
        .unwrap()
        .unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn verification_startup_is_not_limited_to_four_torrents() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let mut ids = Vec::new();
    let mut gates = Vec::new();
    for digest in 1..=6 {
        let CommandOutcome::Added { id } = actor
            .command(add_command(
                work.path(),
                &format!("payload-{digest}"),
                digest,
            ))
            .await
            .unwrap()
        else {
            panic!("expected addition")
        };
        ids.push(id);
        if digest < 6 {
            gates.push(actor.rechecks.gate(id));
        }
    }
    let (engine, task) = run_actor(actor);
    let mut pending = Vec::new();
    let mut releases = Vec::new();
    for (id, (waiting, release)) in ids.iter().zip(gates) {
        pending.push(enqueue(&engine, Command::Recheck { id: *id }).await);
        tokio::time::timeout(WATCHDOG, waiting)
            .await
            .unwrap()
            .unwrap();
        releases.push(release);
    }
    let sixth = enqueue(&engine, Command::Recheck { id: ids[5] }).await;
    let progressed = tokio::time::timeout(Duration::from_secs(2), sixth).await;
    for release in releases {
        let _ = release.send(());
    }
    for reply in pending {
        tokio::time::timeout(WATCHDOG, reply)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    assert!(
        engine
            .snapshot()
            .torrents
            .values()
            .all(|torrent| torrent.row.state == nt_api::snapshot::TorrentState::Paused)
    );
    engine.shutdown().await;
    task.await.unwrap();
    progressed
        .expect("five pending startups blocked the sixth")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn paused_recheck_starts_paused_before_any_control_request() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let CommandOutcome::Added { id } = actor
        .command(add_command(work.path(), "missing", 8))
        .await
        .unwrap()
    else {
        panic!("expected addition")
    };
    let (waiting, release) = actor.rechecks.gate_started(id);
    let (engine, task) = run_actor(actor);
    let reply = enqueue(&engine, Command::Recheck { id }).await;
    let initial = tokio::time::timeout(WATCHDOG, waiting)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(initial.state, nt_session::TorrentState::Paused);
    assert_eq!(
        (initial.downloaded, initial.peers, initial.connecting),
        (0, 0, 0)
    );
    assert!(!work.path().join("missing").exists());
    let _ = release.send(());
    tokio::time::timeout(WATCHDOG, reply)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        engine.snapshot().torrents[&id].row.state,
        nt_api::snapshot::TorrentState::Paused
    );
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
async fn shutdown_drains_recovery_before_it_can_unfreeze_storage() {
    let work = tempfile::tempdir().unwrap();
    let payload = work.path().join("payload");
    std::fs::write(&payload, b"old").unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let CommandOutcome::Added { id } = actor
        .command(add_command(work.path(), "payload", 9))
        .await
        .unwrap()
    else {
        panic!("expected addition")
    };
    std::fs::write(work.path().join("replacement"), b"new").unwrap();
    std::fs::rename(work.path().join("replacement"), &payload).unwrap();
    assert!(matches!(
        actor.outputs.check_active(id, u32::MAX),
        outputs::CheckOutcome::Frozen(_)
    ));
    let outputs = Arc::clone(&actor.outputs);
    let (entered, waiting) = oneshot::channel();
    let (release, proceed) = oneshot::channel();
    outputs.after_next_recovery(move || {
        let _ = entered.send(());
        let _ = proceed.blocking_recv();
    });
    let (engine, task) = run_actor(actor);
    let reply = enqueue(&engine, Command::Recheck { id }).await;
    tokio::time::timeout(WATCHDOG, waiting)
        .await
        .unwrap()
        .unwrap();
    let (done, mut stopped) = oneshot::channel();
    engine.tx.send(Msg::Shutdown(done).into()).await.unwrap();
    let still_draining = tokio::time::timeout(Duration::from_millis(100), &mut stopped)
        .await
        .is_err();
    let still_frozen = outputs.is_frozen(id);
    let _ = release.send(());
    tokio::time::timeout(WATCHDOG, stopped)
        .await
        .unwrap()
        .unwrap();
    task.await.unwrap();
    assert!(still_draining && still_frozen);
    assert!(
        !outputs.is_frozen(id),
        "recovery must finish before shutdown returns"
    );
    assert_eq!(
        reply.await.unwrap().unwrap_err().code,
        CommandErrorCode::Busy
    );
}

#[tokio::test]
async fn shutdown_cancels_read_only_activation_without_waiting_for_its_probe() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let CommandOutcome::Added { id } = actor
        .command(add_command(work.path(), "slow", 7))
        .await
        .unwrap()
    else {
        panic!("expected addition")
    };
    let (waiting, _never_release) = actor.rechecks.gate(id);
    let (engine, task) = run_actor(actor);
    let reply = enqueue(&engine, Command::Recheck { id }).await;
    tokio::time::timeout(WATCHDOG, waiting)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), engine.shutdown())
        .await
        .unwrap();
    task.await.unwrap();
    assert_eq!(
        reply.await.unwrap().unwrap_err().code,
        CommandErrorCode::Busy
    );
    assert!(engine.snapshot().torrents[&id].row.error.is_some());
}
