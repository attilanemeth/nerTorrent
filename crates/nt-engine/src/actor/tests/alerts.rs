use nt_api::snapshot::TorrentState;

use super::*;

fn take_alerts(actor: &mut Actor) -> Vec<Alert> {
    std::iter::from_fn(|| actor.alerts.pop()).collect()
}

#[test]
fn zero_capacity_counts_every_alert() {
    let mut alerts = AlertQueue::with_capacity(0);
    push_alert(&mut alerts, Alert::TorrentRemoved { id: TorrentId(1) });
    push_alert(&mut alerts, Alert::TorrentRemoved { id: TorrentId(2) });
    assert_eq!(alerts.dropped(), 2);
    assert!(alerts.pop().is_none());
}

#[tokio::test]
async fn completed_torrent_emits_finished_once_and_reports_state_changes() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let (id, _) = add_seeding(&mut actor, work.path(), 40).await;

    actor.publish();
    assert_eq!(
        take_alerts(&mut actor),
        [Alert::TorrentStateChanged {
            id,
            state: TorrentState::Checking
        }]
    );
    actor.sample_entries();
    actor.publish();
    assert_eq!(
        take_alerts(&mut actor),
        [
            Alert::TorrentFinished { id },
            Alert::TorrentStateChanged {
                id,
                state: TorrentState::Seeding
            },
        ]
    );

    actor.command(Command::Pause { id }).await.unwrap();
    actor.sample_entries();
    actor.publish();
    actor.command(Command::Resume { id }).await.unwrap();
    let handle = actor.entries[0].handle.as_mut().unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        while handle.stats().queued {
            assert!(handle.changed().await);
        }
    })
    .await
    .unwrap();
    actor.sample_entries();
    actor.publish();
    assert_eq!(
        take_alerts(&mut actor),
        [
            Alert::TorrentStateChanged {
                id,
                state: TorrentState::Paused
            },
            Alert::TorrentStateChanged {
                id,
                state: TorrentState::Seeding
            },
        ]
    );
    actor.stop().await;
}

#[tokio::test]
async fn observed_torrent_error_is_reported_once() {
    let work = tempfile::tempdir().unwrap();
    let src = work.path().join("src");
    let built = data::build(&src, "payload", &Layout::uniform(1, 100), 16 * 1024, 41).unwrap();
    let path = src
        .join("payload")
        .join(Layout::path(0).iter().collect::<PathBuf>());
    fs::OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap()
        .set_len(101)
        .unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let CommandOutcome::Added { id } = actor
        .command(Command::AddTorrent {
            source: MetainfoSource::Bytes(built.torrent),
            save_path: src,
            paused: false,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    actor.publish();
    take_alerts(&mut actor);

    let handle = actor.entries[0].handle.as_mut().unwrap();
    let stats = tokio::time::timeout(Duration::from_secs(20), handle.wait_complete())
        .await
        .unwrap();
    assert_eq!(stats.state, nt_session::TorrentState::Error);
    actor.sample_entries();
    actor.publish();
    // An equal heartbeat is a new observation and still shares the previous error.
    actor.entries[0].apply_stats(stats, &mut actor.alerts);
    actor.publish();
    assert_eq!(
        take_alerts(&mut actor),
        [
            Alert::TorrentError {
                id,
                code: CommandErrorCode::Internal
            },
            Alert::TorrentStateChanged {
                id,
                state: TorrentState::Error
            },
        ]
    );
    actor.stop().await;
}

#[tokio::test]
async fn storage_moves_report_state_changes_and_typed_failures() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let (id, _) = add_seeding(&mut actor, work.path(), 42).await;
    actor.command(Command::Pause { id }).await.unwrap();
    actor.sample_entries();
    actor.publish();
    take_alerts(&mut actor);
    let file = work.path().join("file");
    fs::write(&file, b"file").unwrap();

    for (path, fails) in [(file, true), (work.path().join("dst"), false)] {
        let (tx, rx) = oneshot::channel();
        actor
            .handle(Msg::Command(
                Command::MoveStorage {
                    id,
                    save_path: path.clone(),
                },
                tx,
            ))
            .await;
        let result = await_command_reply(&mut actor, rx).await;
        let mut expected = vec![Alert::TorrentStateChanged {
            id,
            state: TorrentState::Moving,
        }];
        if fails {
            assert_eq!(result.unwrap_err().code, CommandErrorCode::Io);
            expected.push(Alert::TorrentError {
                id,
                code: CommandErrorCode::Io,
            });
        } else {
            assert_eq!(result.unwrap(), CommandOutcome::Accepted);
            assert_eq!(actor.shared.snapshot().torrents[&id].row.save_path, path);
        }
        expected.push(Alert::TorrentStateChanged {
            id,
            state: TorrentState::Paused,
        });
        assert_eq!(take_alerts(&mut actor), expected);
    }
    actor.stop().await;
}

#[tokio::test]
async fn persistent_session_error_is_reported_once_until_a_save_succeeds() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    fs::write(&state, b"file in place of the state directory").unwrap();
    let mut actor = offline_actor(state.clone()).await;
    let error = Alert::SessionError {
        code: CommandErrorCode::Io,
    };

    assert!(actor.try_persist().await.is_err());
    assert!(actor.try_persist().await.is_err());
    assert_eq!(take_alerts(&mut actor), [error]);
    fs::remove_file(&state).unwrap();
    actor.try_persist().await.unwrap();
    actor.state_dir = state.join("torrents.json");
    assert!(actor.try_persist().await.is_err());
    assert_eq!(take_alerts(&mut actor), [error]);
    actor.state_dir = state;
    actor.stop().await;
}

#[tokio::test]
async fn alert_reads_share_a_fifo_and_overflow_is_counted_in_snapshots() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    actor.alerts = AlertQueue::with_capacity(2);
    let (tx, rx) = mpsc::channel(8);
    let (done, stopped) = tokio::sync::watch::channel(());
    let engine = crate::Engine {
        _stop_on_drop: oneshot::channel().0,
        stopped,
        tx,
        mailbox_payload: Arc::new(tokio::sync::Semaphore::new(crate::MAILBOX_PAYLOAD_BYTES)),
        shared: Arc::clone(&actor.shared),
        state_dir: actor.state_dir.clone(),
        runtime: tokio::runtime::Handle::current(),
    };
    let task = tokio::spawn(async move {
        actor.run(rx).await;
        drop(done);
    });

    let add = |hash: u8| Command::AddMagnet {
        uri: format!("magnet:?xt=urn:btih:{hash:040x}"),
        save_path: work.path().join("downloads"),
        paused: true,
        preallocation: None,
        select_files_before_download: false,
        file_priorities: Vec::new(),
        labels: Vec::new(),
    };
    let CommandOutcome::Added { id: first } = engine.command(add(1)).await.unwrap() else {
        panic!("expected Added");
    };
    engine
        .command(Command::Remove {
            id: first,
            delete_files: false,
        })
        .await
        .unwrap();
    assert_eq!(engine.snapshot().session.alerts_dropped, 0);

    let CommandOutcome::Added { id: second } = engine.command(add(2)).await.unwrap() else {
        panic!("expected Added");
    };
    let session = &engine.snapshot().session;
    assert_eq!(session.alerts_dropped, 1);
    assert_eq!(session.memory.alert_queue_len, 2);
    assert_eq!(
        session.memory.alert_queue_bytes,
        (2 * size_of::<Alert>()) as u64
    );
    assert!(session.memory.store_limit_bytes > 0);
    assert!(engine.drain_alerts(0).await.is_empty());
    assert_eq!(
        engine.pop_alert().await,
        Some(Alert::TorrentRemoved { id: first })
    );
    assert_eq!(
        engine.drain_alerts(1).await,
        [Alert::TorrentStateChanged {
            id: second,
            state: TorrentState::Paused
        }]
    );
    assert_eq!(engine.pop_alert().await, None);
    assert!(engine.drain_alerts(usize::MAX).await.is_empty());
    assert_eq!(engine.snapshot().session.alerts_dropped, 1);

    let CommandOutcome::Added { id: third } = engine.command(add(3)).await.unwrap() else {
        panic!("expected Added");
    };
    engine
        .command(Command::Remove {
            id: third,
            delete_files: false,
        })
        .await
        .unwrap();
    assert_eq!(
        engine.drain_alerts(usize::MAX).await,
        [
            Alert::TorrentStateChanged {
                id: third,
                state: TorrentState::Paused
            },
            Alert::TorrentRemoved { id: third },
        ]
    );
    assert_eq!(engine.snapshot().session.alerts_dropped, 1);
    engine.shutdown().await;
    assert_eq!(engine.pop_alert().await, None);
    assert!(engine.drain_alerts(1).await.is_empty());
    task.await.unwrap();
}
