use super::removal::{add_paused, torrent};
use super::*;
use crate::SaveMatch;

const WATCHDOG: Duration = Duration::from_secs(10);

fn add_command(root: &Path, name: &str, digest: u8) -> Command {
    Command::AddTorrent {
        source: MetainfoSource::Bytes(torrent(name, digest)),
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

async fn reads(engine: &crate::Engine, id: TorrentId) {
    engine.session_network_status().await.unwrap();
    assert!(engine.detail(id).await.is_some());
    assert_eq!(
        engine
            .file_table(id, Default::default())
            .await
            .unwrap()
            .count,
        Some(1),
    );
    assert_eq!(
        engine
            .file_status(id, vec![FileIndex(0)])
            .await
            .unwrap()
            .len(),
        1
    );
    engine
        .detail_tables(
            id,
            nt_api::command::DetailParts {
                files: true,
                ..Default::default()
            },
            1,
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn add_claim_worker_serves_reads_before_release_and_keeps_commands_ordered() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("payload");
    let mut actor = offline_actor(work.path().join("state")).await;
    let CommandOutcome::Added { id } = add_paused(&mut actor, &root, torrent("existing", 1))
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    actor.publish_command_effects();
    let pending = TorrentId(actor.next_id);
    let (entered, waiting) = oneshot::channel();
    let (release, proceed) = oneshot::channel();
    actor.outputs.after_next_snapshot(move || {
        let _ = entered.send(());
        let _ = proceed.blocking_recv();
    });
    let (engine, task) = run_actor(actor);
    let command = add_command(&root, "new", 2);
    let mut added = enqueue(&engine, command.clone()).await;
    tokio::time::timeout(WATCHDOG, waiting)
        .await
        .unwrap()
        .unwrap();
    let mut duplicate = enqueue(&engine, command).await;
    tokio::time::timeout(WATCHDOG, reads(&engine, id))
        .await
        .unwrap();
    assert!(!engine.snapshot().torrents.contains_key(&pending));
    assert!(matches!(
        added.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    // The duplicate is either still queued or already rejected as a duplicate of
    // the in-flight add; it must never be admitted before the first is released.
    let duplicate_already_rejected = match duplicate.try_recv() {
        Ok(Ok(_)) => panic!("the duplicate was admitted while its twin was in flight"),
        Ok(Err(_)) | Err(oneshot::error::TryRecvError::Closed) => true,
        Err(oneshot::error::TryRecvError::Empty) => false,
    };
    release.send(()).unwrap();
    assert!(matches!(
        tokio::time::timeout(WATCHDOG, added).await.unwrap().unwrap(),
        Ok(CommandOutcome::Added { id }) if id == pending
    ));
    if !duplicate_already_rejected {
        assert!(
            tokio::time::timeout(WATCHDOG, duplicate)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
    }
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
async fn add_commit_serves_reads_without_publishing_the_proposal() {
    for (rejected, paused) in [(false, true), (true, true), (false, false), (true, false)] {
        let work = tempfile::tempdir().unwrap();
        let state = work.path().join("state");
        let root = work.path().join("payload");
        let mut actor = offline_actor(state.clone()).await;
        let CommandOutcome::Added { id } = add_paused(&mut actor, &root, torrent("existing", 1))
            .await
            .unwrap()
        else {
            panic!("expected Added");
        };
        actor.publish_command_effects();
        let pending = TorrentId(actor.next_id);
        let outputs = Arc::clone(&actor.outputs);
        let (entered, release) = actor.shared.gate_save(SaveMatch::Addition(pending));
        let (engine, task) = run_actor(actor);
        let mut command = add_command(&root, "new", 2);
        if let Command::AddTorrent { paused: value, .. } = &mut command {
            *value = paused;
        }
        let mut added = enqueue(&engine, command).await;
        tokio::time::timeout(WATCHDOG, entered)
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(WATCHDOG, reads(&engine, id))
            .await
            .unwrap();
        assert!(outputs.layout(pending).is_some());
        assert!(!engine.snapshot().torrents.contains_key(&pending));
        assert_eq!(load_state(&state).unwrap().torrents.len(), 1);
        assert!(
            !root.join("new").exists(),
            "payload gate must remain closed before commit"
        );
        assert!(matches!(
            added.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        release
            .send(if rejected {
                Err(io::Error::other("held add rejected"))
            } else {
                Ok(())
            })
            .unwrap();
        let result = tokio::time::timeout(WATCHDOG, added)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.is_err(), rejected);
        assert_eq!(outputs.layout(pending).is_none(), rejected);
        assert_eq!(engine.snapshot().torrents.contains_key(&pending), !rejected);
        assert_eq!(
            load_state(&state).unwrap().torrents.len(),
            if rejected { 1 } else { 2 }
        );
        engine.shutdown().await;
        task.await.unwrap();
    }
}

#[tokio::test]
async fn slow_forwarded_queries_do_not_hold_add_completion_or_other_reads() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = start_goals_actor(&work.path().join("state"), None).await;
    let (slow, _) = add_seeding(&mut actor, work.path(), 89).await;
    let handle = actor
        .running_handle(actor.find(slow).unwrap())
        .unwrap()
        .clone();
    // This is the real torrent-actor barrier, not a delayed fake response.
    let hold = handle.prepare_payload_removal().await.unwrap();
    let root = work.path().join("other");
    let CommandOutcome::Added { id: other } = add_paused(&mut actor, &root, torrent("existing", 1))
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    let pending = TorrentId(actor.next_id);
    let (entered, release) = actor.shared.gate_save(SaveMatch::Addition(pending));
    let (engine, task) = run_actor(actor);
    let added = enqueue(&engine, add_command(&root, "new", 2)).await;
    tokio::time::timeout(WATCHDOG, entered)
        .await
        .unwrap()
        .unwrap();
    let (file_reply, mut file) = oneshot::channel();
    let (status_reply, mut status) = oneshot::channel();
    let (detail_reply, mut detail) = oneshot::channel();
    engine
        .queries
        .send(Query::FileTable(slow, Default::default(), file_reply).into())
        .await
        .unwrap();
    engine
        .queries
        .send(Query::FileStatus(slow, vec![FileIndex(0)].into(), status_reply).into())
        .await
        .unwrap();
    engine
        .queries
        .send(
            Query::DetailTables {
                id: slow,
                include: nt_api::command::DetailParts {
                    files: true,
                    ..Default::default()
                },
                max_files: 1,
                reply: detail_reply,
            }
            .into(),
        )
        .await
        .unwrap();
    tokio::time::timeout(WATCHDOG, reads(&engine, other))
        .await
        .unwrap();
    assert!(matches!(
        file.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert!(matches!(
        status.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert!(matches!(
        detail.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    release.send(Ok(())).unwrap();
    assert!(
        tokio::time::timeout(WATCHDOG, added)
            .await
            .unwrap()
            .unwrap()
            .is_ok()
    );
    drop(hold);
    tokio::time::timeout(WATCHDOG, async {
        file.await.unwrap().unwrap();
        status.await.unwrap().unwrap();
        detail.await.unwrap().unwrap();
    })
    .await
    .unwrap();
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
async fn failed_add_save_does_not_schedule_a_removal_retry() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let pending = TorrentId(actor.next_id);
    let (entered, release) = actor.shared.gate_save(SaveMatch::Addition(pending));
    let command = add_command(work.path(), "new", 2);
    let task = tokio::spawn(async move {
        let result = actor.command(command).await;
        (actor, result)
    });
    tokio::time::timeout(WATCHDOG, entered)
        .await
        .unwrap()
        .unwrap();
    release.send(Err(io::Error::other("save failed"))).unwrap();
    let (mut actor, result) = tokio::time::timeout(WATCHDOG, task).await.unwrap().unwrap();
    assert!(result.is_err());
    assert!(actor.list_dirty);
    assert!(!actor.retry_removal_save);
    actor.stop().await;
}

#[tokio::test]
async fn add_save_keeps_observations_dirty_after_the_saved_image() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = start_goals_actor(&state, None).await;
    let (id, _) = add_seeding(&mut actor, work.path(), 91).await;
    actor.publish_command_effects();
    let handle = actor
        .running_handle(actor.find(id).unwrap())
        .unwrap()
        .clone();
    let pending = TorrentId(actor.next_id);
    let (entered, release) = actor.shared.gate_save(SaveMatch::Addition(pending));
    let (queries, rx) = mpsc::channel(1);
    actor.queries = rx;
    let command = add_command(&work.path().join("other"), "new", 2);
    let task = tokio::spawn(async move {
        let result = actor.command(command).await;
        (actor, result)
    });
    tokio::time::timeout(WATCHDOG, entered)
        .await
        .unwrap()
        .unwrap();
    handle.pause().await.unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(2)).await;
    let (reply, result) = oneshot::channel();
    queries
        .send(Query::SessionNetworkStatus(reply).into())
        .await
        .unwrap();
    // The biased wait samples a ready tick before answering this query.
    result.await.unwrap();
    tokio::time::resume();
    release.send(Ok(())).unwrap();
    let (mut actor, result) = tokio::time::timeout(WATCHDOG, task).await.unwrap().unwrap();
    assert!(result.is_ok());
    assert!(actor.entries[actor.find(id).unwrap()].paused);
    assert!(
        actor.list_dirty,
        "the newer observation must survive the completed write"
    );
    assert!(!actor.retry_removal_save);
    assert!(
        !load_state(&state)
            .unwrap()
            .torrents
            .iter()
            .find(|entry| entry.id == id)
            .unwrap()
            .paused
    );
    actor.on_tick().await;
    assert!(
        load_state(&state)
            .unwrap()
            .torrents
            .iter()
            .find(|entry| entry.id == id)
            .unwrap()
            .paused
    );
    actor.stop().await;
}

#[tokio::test]
async fn forwarded_queries_bound_admission_and_release_budgets_on_cancel_and_shutdown() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = start_goals_actor(&work.path().join("state"), None).await;
    let (id, _) = add_seeding(&mut actor, work.path(), 90).await;
    let handle = actor
        .running_handle(actor.find(id).unwrap())
        .unwrap()
        .clone();
    let hold = handle.prepare_payload_removal().await.unwrap();
    let limit = queries::MAX_FORWARDED_QUERIES;
    let budget = Arc::new(tokio::sync::Semaphore::new(limit));
    let mut results = Vec::new();
    for _ in 0..limit {
        let permit = Arc::clone(&budget).acquire_owned().await.unwrap();
        let (reply, result) = oneshot::channel();
        tokio::time::timeout(
            WATCHDOG,
            actor.handle_query(QueuedMsg {
                msg: Query::FileTable(id, Default::default(), reply),
                _payload_budget: Some(permit),
            }),
        )
        .await
        .unwrap();
        results.push(result);
    }
    assert_eq!(budget.available_permits(), 0);
    let (reply, result) = oneshot::channel();
    actor
        .handle_query(Query::FileTable(id, Default::default(), reply).into())
        .await;
    assert_eq!(
        result.await.unwrap().unwrap_err().code,
        CommandErrorCode::Busy
    );
    let (reply, result) = oneshot::channel();
    actor
        .handle_query(Query::SessionNetworkStatus(reply).into())
        .await;
    tokio::time::timeout(WATCHDOG, result)
        .await
        .unwrap()
        .unwrap();

    drop(results.pop());
    let permit = tokio::time::timeout(WATCHDOG, Arc::clone(&budget).acquire_owned())
        .await
        .unwrap()
        .unwrap();
    let (reply, mut replacement) = oneshot::channel();
    actor
        .handle_query(QueuedMsg {
            msg: Query::FileStatus(id, vec![FileIndex(0)].into(), reply),
            _payload_budget: Some(permit),
        })
        .await;
    assert!(matches!(
        replacement.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    tokio::time::timeout(WATCHDOG, actor.query_replies.shutdown())
        .await
        .unwrap();
    assert!(replacement.await.is_err());
    for result in results {
        assert!(result.await.is_err());
    }
    assert_eq!(budget.available_permits(), limit);
    drop(hold);
    actor.stop().await;
}
