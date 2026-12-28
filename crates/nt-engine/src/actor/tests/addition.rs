use super::removal::torrent;
use super::*;

mod lifecycle;

const WATCHDOG: Duration = Duration::from_secs(10);
const CONTROL_DEADLINE: Duration = Duration::from_secs(2);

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

#[tokio::test]
async fn pause_and_recheck_finish_while_add_ownership_is_blocked() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("new-payload");
    let mut actor = offline_actor(state.clone()).await;
    let (id, _) = add_seeding(&mut actor, work.path(), 92).await;
    actor.publish_command_effects();
    let pending = TorrentId(actor.next_id);
    let (entered, waiting) = oneshot::channel();
    let (release, proceed) = oneshot::channel();
    actor.outputs.after_next_snapshot(move || {
        let _ = entered.send(());
        let _ = proceed.blocking_recv();
    });
    let (engine, task) = run_actor(actor);
    let mut added = enqueue(&engine, add_command(&root, "new", 2)).await;
    tokio::time::timeout(WATCHDOG, waiting)
        .await
        .unwrap()
        .unwrap();
    let paused = enqueue(&engine, Command::Pause { id }).await;
    let rechecked = enqueue(&engine, Command::Recheck { id }).await;
    let controls = tokio::time::timeout(CONTROL_DEADLINE, async {
        engine.session_network_status().await.unwrap();
        assert!(engine.detail(id).await.is_some());
        paused.await.unwrap().unwrap();
        rechecked.await.unwrap().unwrap();
    })
    .await;
    let unpublished = !engine.snapshot().torrents.contains_key(&pending);
    let still_pending = matches!(added.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    // Release before asserting, so this also fails cleanly against the old actor.
    release.send(()).unwrap();
    assert!(matches!(
        tokio::time::timeout(WATCHDOG, added).await.unwrap().unwrap(),
        Ok(CommandOutcome::Added { id }) if id == pending
    ));
    engine.shutdown().await;
    task.await.unwrap();
    assert!(
        controls.is_ok(),
        "pause/recheck waited behind add ownership inspection"
    );
    assert!(unpublished && still_pending);
    let saved = load_state(&state).unwrap();
    assert!(saved.torrents.iter().any(|entry| entry.id == pending));
    assert!(
        saved
            .torrents
            .iter()
            .find(|entry| entry.id == id)
            .unwrap()
            .paused,
        "the add must not overwrite a pause committed during preparation"
    );
}
