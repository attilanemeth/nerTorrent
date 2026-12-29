use nt_api::command::SessionSettings;
use nt_api::snapshot::TorrentState;

use crate::TorrentSettingsUpdate;
use crate::store::STATE_FILE;

use super::*;

async fn run_command(actor: &mut Actor, command: Command) -> CommandResult {
    let (tx, rx) = oneshot::channel();
    actor.handle(Msg::Command(command, tx)).await;
    await_command_reply(actor, rx).await
}

fn fail_sync(_: &Path) -> io::Result<()> {
    Err(io::Error::other("injected directory sync failure"))
}

#[tokio::test]
async fn paused_file_and_unresolved_magnet_commit_volume_and_add_time_without_a_checkpoint() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = start_goals_actor(&state, None).await;
    let built = data::build(
        work.path(),
        "payload",
        &Layout::uniform(1, 100),
        16 * 1024,
        19,
    )
    .unwrap();
    let file_root = work.path().join("file");
    let magnet_root = work.path().join("magnet");
    for command in [
        Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(built.torrent),
            incomplete_path: None,
            save_path: file_root.clone(),
            paused: true,
            preallocation: Some(Preallocation::Full),
            file_priorities: Vec::new(),
            labels: Vec::new(),
        },
        Command::AddMagnet {
            uri: "magnet:?xt=urn:btih:0000000000000000000000000000000000000041".into(),
            incomplete_path: None,
            save_path: magnet_root.clone(),
            paused: false,
            preallocation: Some(Preallocation::Full),
            select_files_before_download: false,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        },
    ] {
        run_command(&mut actor, command).await.unwrap();
    }

    let stored = load_state(&state).unwrap();
    assert_eq!(stored.torrents.len(), 2);
    for (entry, path) in stored.torrents.iter().zip([file_root, magnet_root]) {
        let root = nt_storage::bound::SaveDirectory::open_within(work.path(), None, false).unwrap();
        assert_eq!(entry.save_path, path);
        assert_eq!(
            entry.save_volume,
            Some(nt_session::save_volume(&root, work.path()).unwrap())
        );
        assert!(entry.create_save_root);
        assert!(!path.exists());
        assert!(entry.totals.added_at.is_some());
        assert_eq!(
            actor.shared.snapshot().torrents[&entry.id].row.added_at,
            entry.totals.added_at
        );
    }
    assert_eq!(count_files(&state.join("resume")), 0);
    actor.stop().await;

    // Use fixed historical times to detect a fresh clock read during restoration.
    let mut stored = load_state(&state).unwrap();
    for (entry, added_at) in stored
        .torrents
        .iter_mut()
        .zip([1_700_000_000, 1_700_000_001])
    {
        entry.totals.added_at = Some(added_at);
    }
    save_state(&state, &stored).unwrap();

    let mut restored = start_goals_actor(&state, None).await;
    let snapshot = restored.shared.snapshot();
    for (entry, expected_state) in stored
        .torrents
        .iter()
        .zip([TorrentState::Paused, TorrentState::FetchingMetadata])
    {
        let row = &snapshot.torrents[&entry.id].row;
        assert_eq!(row.state, expected_state);
        assert_eq!(row.added_at, entry.totals.added_at);
    }
    restored.stop().await;
}

#[tokio::test]
async fn same_root_move_preserves_paused_magnet_volume() {
    assert_same_root_magnet_move_keeps_volume(true).await;
}

#[tokio::test]
async fn same_root_move_preserves_fetching_magnet_volume() {
    assert_same_root_magnet_move_keeps_volume(false).await;
}

async fn assert_same_root_magnet_move_keeps_volume(paused: bool) {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let save_path = work.path().join("downloads");
    let built = data::build(
        work.path(),
        "same-root",
        &Layout::uniform(1, 100),
        16 * 1024,
        42,
    )
    .unwrap();
    let meta = Metainfo::from_bytes(&built.torrent).unwrap();
    let hash = meta.info_hash.wire_id();
    let mut actor = start_goals_actor(&state, None).await;
    let CommandOutcome::Added { id } = run_command(
        &mut actor,
        Command::AddMagnet {
            uri: format!("magnet:?xt=urn:btih:{}", hash.to_hex()),
            incomplete_path: None,
            save_path: save_path.clone(),
            paused,
            preallocation: Some(Preallocation::Full),
            select_files_before_download: false,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        },
    )
    .await
    .unwrap() else {
        panic!("expected Added");
    };
    actor.stop().await;
    let mut list = load_state(&state).unwrap();
    let entry = &mut list.torrents[0];
    assert!(entry.create_save_root);
    // The missing drive leaves an empty directory backed by the system disk.
    fs::create_dir(&save_path).unwrap();
    let missing_volume = match entry.save_volume.as_ref().unwrap() {
        nt_session::SaveVolume::UnixMount(_) | nt_session::SaveVolume::Unix(_) => {
            nt_session::SaveVolume::UnixMount(save_path.join("lost-mount"))
        }
        nt_session::SaveVolume::Windows(serial) => nt_session::SaveVolume::Windows(serial ^ 1),
    };
    entry.save_volume = Some(missing_volume.clone());
    save_state(&state, &list).unwrap();

    let mut actor = start_goals_actor(&state, None).await;
    assert_eq!(actor.entries[0].handle.is_none(), paused);
    let alias = save_path.join(".");
    run_command(
        &mut actor,
        Command::MoveStorage {
            id,
            save_path: alias.clone(),
        },
    )
    .await
    .unwrap();
    let saved = load_state(&state).unwrap();
    assert_eq!(saved.torrents[0].save_path.as_os_str(), alias.as_os_str());
    assert_eq!(saved.torrents[0].save_volume, Some(missing_volume.clone()));
    assert!(saved.torrents[0].create_save_root);
    assert_eq!(actor.entries[0].save_volume, Some(missing_volume));
    assert!(actor.entries[0].create_save_root);
    if paused {
        // Supply the metadata cache just before resuming the offline magnet.
        let resume = state.join("resume");
        fs::create_dir_all(&resume).unwrap();
        fs::write(resume.join(format!("{hash}.info")), meta.raw_info()).unwrap();
        run_command(&mut actor, Command::Resume { id })
            .await
            .unwrap();
        let mut handle = actor.running_handle(0).unwrap().clone();
        let stats = tokio::time::timeout(Duration::from_secs(10), handle.wait_complete())
            .await
            .expect("the resumed magnet should report its missing volume");
        assert_eq!(stats.state, nt_session::TorrentState::Error, "{stats:?}");
        assert!(stats.error.unwrap().contains("different volume"));
    }
    assert_eq!(count_files(&save_path), 0);
    actor.stop().await;
}

#[tokio::test]
async fn restored_missing_volume_refuses_file_priority_without_blocking_other_commands() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = start_goals_actor(&state, None).await;
    let built = data::build(
        work.path(),
        "payload",
        &Layout::uniform(1, 100),
        16 * 1024,
        20,
    )
    .unwrap();
    let save_path = work.path().join("downloads");
    let CommandOutcome::Added { id } = run_command(
        &mut actor,
        Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(built.torrent),
            incomplete_path: None,
            save_path: save_path.clone(),
            paused: true,
            preallocation: Some(Preallocation::Full),
            file_priorities: Vec::new(),
            labels: Vec::new(),
        },
    )
    .await
    .unwrap() else {
        panic!("expected Added");
    };
    let other = add_empty(&mut actor, work.path(), 51).await;
    actor.stop().await;
    let mut list = load_state(&state).unwrap();
    let entry = list
        .torrents
        .iter_mut()
        .find(|entry| entry.id == id)
        .unwrap();
    entry.paused = false;
    // Simulate a mountpoint now backed by the system disk. No session checkpoint exists.
    fs::create_dir(&save_path).unwrap();
    let root = nt_storage::bound::SaveDirectory::open_within(&save_path, None, false).unwrap();
    let actual = nt_session::save_volume(&root, &save_path).unwrap();
    entry.save_volume = Some(match actual {
        nt_session::SaveVolume::UnixMount(_) | nt_session::SaveVolume::Unix(_) => {
            nt_session::SaveVolume::UnixMount(save_path.join("lost-mount"))
        }
        nt_session::SaveVolume::Windows(serial) => nt_session::SaveVolume::Windows(serial ^ 1),
    });
    save_state(&state, &list).unwrap();

    let actor = start_goals_actor(&state, None).await;
    let (tx, rx) = mpsc::channel(8);
    let task = tokio::spawn(actor.run(rx));
    let timeout = Duration::from_secs(10);
    let (priority_tx, priority_rx) = oneshot::channel();
    tx.send(
        Msg::Command(
            Command::SetFilePriority {
                id,
                file_index: FileIndex(0),
                priority: FilePriority::Skip,
            },
            priority_tx,
        )
        .into(),
    )
    .await
    .unwrap();
    let (label_tx, label_rx) = oneshot::channel();
    tx.send(
        Msg::Command(
            Command::SetLabels {
                id: other,
                labels: vec!["available".into()],
            },
            label_tx,
        )
        .into(),
    )
    .await
    .unwrap();
    let (priority, label) = tokio::time::timeout(timeout, async {
        (priority_rx.await.unwrap(), label_rx.await.unwrap())
    })
    .await
    .expect("a selection on unavailable storage held up engine commands");
    assert_eq!(priority.unwrap_err().code, CommandErrorCode::Io);
    label.unwrap();
    assert_eq!(count_files(&save_path), 0);
    drop(tx);
    task.await.unwrap();
}

#[tokio::test]
async fn move_commits_the_destination_binding_before_replacing_the_old_checkpoint() {
    fn check_publish(dir: &Path, state: &StoredState) -> io::Result<()> {
        let entry = &state.torrents[0];
        if entry.interrupted_move.is_some() {
            // The pre-move intent journal: the destination binding is not committed yet.
            return publish_state(dir, state);
        }
        let target = &entry.save_path;
        let root = nt_storage::bound::SaveDirectory::open_within(target, None, false)?;
        assert_eq!(
            entry.save_volume,
            Some(nt_session::save_volume(&root, target)?)
        );
        let StoredSource::File { path, .. } = &entry.source else {
            panic!("expected kept metainfo");
        };
        let meta = Metainfo::from_bytes(&fs::read(path)?).unwrap();
        let checkpoint = nt_resume::load(&dir.join("resume"), meta.info_hash)
            .unwrap()
            .unwrap();
        assert_ne!(checkpoint.save_path, *target);
        publish_state(dir, state)
    }

    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = start_goals_actor(&state, None).await;
    let (id, _) = add_seeding(&mut actor, work.path(), 52).await;
    // Exercise replacement of the library binding even on a single-device test machine.
    actor.entries[0].save_volume = None;
    actor.publish_state = check_publish;
    let target = work.path().join("moved");
    run_command(
        &mut actor,
        Command::MoveStorage {
            id,
            save_path: target.clone(),
        },
    )
    .await
    .unwrap();
    actor.publish_state = publish_state;
    assert_eq!(load_state(&state).unwrap().torrents[0].save_path, target);
    actor.stop().await;
}

#[tokio::test]
async fn library_commit_and_rollback_preserve_pending_seed_time_migration() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = start_goals_actor(&state, None).await;
    // Restore leaves this false if an eligible torrent's checkpoint cannot be migrated.
    actor.seed_time_migrated = false;
    save_state(
        &state,
        &StoredState {
            seed_time_migrated: false,
            ..StoredState::default()
        },
    )
    .unwrap();

    let goals = SeedingGoals {
        seed_time_secs: Some(60),
        ..SeedingGoals::default()
    };
    let command = Command::SetSessionSettings {
        settings: SessionSettings {
            seeding_goals: Some(goals),
            ..SessionSettings::default()
        },
    };
    actor.sync_state_dir = fail_sync;
    let error = run_command(&mut actor, command.clone()).await.unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Io);
    let rolled_back = load_state(&state).unwrap();
    assert_eq!(rolled_back.seeding_goals, None);
    assert!(!rolled_back.seed_time_migrated);

    actor.sync_state_dir = sync_state_dir;
    run_command(&mut actor, command).await.unwrap();
    let committed = load_state(&state).unwrap();
    assert_eq!(committed.seeding_goals, Some(goals));
    assert!(!committed.seed_time_migrated);
    actor.stop().await;
}

#[tokio::test]
async fn file_add_with_failed_list_publish_preserves_files_and_can_be_retried() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let dest = work.path().join("downloads");
    let obstruction = state.join(STATE_FILE);
    let mut actor = start_goals_actor(&state, None).await;
    fs::create_dir(&obstruction).unwrap();
    fs::create_dir(&dest).unwrap();
    fs::write(dest.join("unrelated"), b"keep").unwrap();
    let built = data::build(
        work.path(),
        "payload",
        &Layout::uniform(2, 100),
        16 * 1024,
        7,
    )
    .unwrap();
    // Applying an initial priority with no diverted files can remove existing parts.
    // A failed add must leave those files untouched.
    let meta = Metainfo::from_bytes(&built.torrent).unwrap();
    let key = meta.info_hash.wire_id().to_hex();
    let parts_dir = state.join("parts");
    fs::create_dir(&parts_dir).unwrap();
    let parts = parts_dir.join(format!("{key}.parts"));
    let index = parts_dir.join(format!("{key}.idx"));
    fs::write(&parts, b"saved parts").unwrap();
    fs::write(&index, b"saved index").unwrap();
    let file_priorities = vec![(FileIndex(0), FilePriority::High)];
    let add = Command::AddTorrent {
        root_name: None,
        path_mappings: Vec::new(),
        source: MetainfoSource::Bytes(built.torrent),
        incomplete_path: None,
        save_path: dest.clone(),
        paused: false,
        preallocation: Some(Preallocation::Full),
        file_priorities: file_priorities.clone(),
        labels: Vec::new(),
    };

    let error = run_command(&mut actor, add.clone()).await.unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Io);
    assert!(actor.shared.snapshot().torrents.is_empty());
    assert_eq!(count_files(&dest), 1);
    assert_eq!(fs::read(dest.join("unrelated")).unwrap(), b"keep");
    assert_eq!(fs::read(&parts).unwrap(), b"saved parts");
    assert_eq!(fs::read(&index).unwrap(), b"saved index");
    assert_eq!(count_files(&state), 2);

    fs::remove_dir(obstruction).unwrap();
    let CommandOutcome::Added { id } = run_command(&mut actor, add).await.unwrap() else {
        panic!("expected Added");
    };
    assert!(actor.shared.snapshot().torrents.contains_key(&id));
    assert_eq!(
        load_state(&state).unwrap().torrents[0].file_priorities,
        file_priorities
    );
    // Shut down only the session. The engine gets no tick or shutdown save after Added.
    actor.session.shutdown().await;
    drop(actor);

    let mut restored = start_goals_actor(&state, None).await;
    assert!(restored.shared.snapshot().torrents.contains_key(&id));
    assert!(restored.entries[0].handle.is_some());
    restored.stop().await;
}

#[tokio::test]
async fn failed_add_preserves_a_preexisting_metainfo_file() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = start_goals_actor(&state, None).await;
    let built = data::build(
        work.path(),
        "payload",
        &Layout::uniform(1, 100),
        16 * 1024,
        7,
    )
    .unwrap();
    let meta = Metainfo::from_bytes(&built.torrent).unwrap();
    let key = meta.info_hash.wire_id().to_hex();
    let kept = state.join(TORRENT_DIR).join(format!("{key}.torrent"));
    fs::create_dir_all(kept.parent().unwrap()).unwrap();
    fs::create_dir(state.join(STATE_FILE)).unwrap();

    fs::write(&kept, &built.torrent).unwrap();
    let add = |source| Command::AddTorrent {
        root_name: None,
        path_mappings: Vec::new(),
        source,
        incomplete_path: None,
        save_path: work.path().join("dest"),
        paused: false,
        preallocation: None,
        file_priorities: Vec::new(),
        labels: Vec::new(),
    };
    let error = run_command(&mut actor, add(MetainfoSource::Path(kept.clone())))
        .await
        .unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Io);
    assert_eq!(fs::read(&kept).unwrap(), built.torrent);

    fs::write(&kept, b"previous contents").unwrap();
    let error = run_command(&mut actor, add(MetainfoSource::Bytes(built.torrent)))
        .await
        .unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Io);
    assert_eq!(fs::read(&kept).unwrap(), b"previous contents");
    assert_eq!(count_files(kept.parent().unwrap()), 1);
    assert!(actor.shared.snapshot().torrents.is_empty());
}

#[tokio::test]
async fn file_add_with_oversized_priorities_preserves_the_saved_list_and_can_be_retried() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let dest = work.path().join("downloads");
    let mut actor = start_goals_actor(&state, None).await;
    let existing = add_empty(&mut actor, work.path(), 9).await;
    let list = state.join(STATE_FILE);
    let original_list = fs::read(&list).unwrap();
    let built = data::build(
        work.path(),
        "payload",
        &Layout::uniform(2, 100),
        16 * 1024,
        7,
    )
    .unwrap();
    let meta = Metainfo::from_bytes(&built.torrent).unwrap();
    let key = meta.info_hash.wire_id().to_hex();
    let kept = state.join(TORRENT_DIR).join(format!("{key}.torrent"));
    let priority = (FileIndex(0), FilePriority::High);
    let add = |file_priorities| Command::AddTorrent {
        root_name: None,
        path_mappings: Vec::new(),
        source: MetainfoSource::Bytes(built.torrent.clone()),
        incomplete_path: None,
        save_path: dest.clone(),
        paused: false,
        preallocation: Some(Preallocation::Full),
        file_priorities,
        labels: Vec::new(),
    };

    // Each pair is valid and repeated indices are allowed. The pretty-printed pairs
    // alone occupy over 64 MiB inside the library entry.
    let err = run_command(&mut actor, add(vec![priority; 1_500_000]))
        .await
        .unwrap_err();
    assert_eq!(err.code, CommandErrorCode::Io);
    assert!(err.message.contains("torrent list is too large"), "{err:?}");
    let snapshot = actor.shared.snapshot();
    assert_eq!(snapshot.torrents.len(), 1);
    assert!(snapshot.torrents.contains_key(&existing));
    assert_eq!(fs::read(&list).unwrap(), original_list);
    assert!(!kept.exists());
    assert_eq!(count_files(&dest), 0);

    let CommandOutcome::Added { id } = run_command(&mut actor, add(vec![priority])).await.unwrap()
    else {
        panic!("expected Added");
    };
    let saved = load_state(&state).unwrap();
    assert_eq!(saved.torrents[1].id, id);
    assert_eq!(saved.torrents[1].file_priorities, [priority]);
    actor.stop().await;
}

#[tokio::test]
async fn magnet_add_rolls_back_after_rename_when_the_directory_sync_fails() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let dest = work.path().join("downloads");
    let mut actor = start_goals_actor(&state, None).await;
    let file_priorities = vec![(FileIndex(0), FilePriority::Skip)];
    let add = Command::AddMagnet {
        uri: "magnet:?xt=urn:btih:0000000000000000000000000000000000000001".into(),
        incomplete_path: None,
        save_path: dest.clone(),
        paused: false,
        preallocation: Some(Preallocation::Full),
        select_files_before_download: false,
        file_priorities: file_priorities.clone(),
        labels: Vec::new(),
    };
    actor.sync_state_dir = fail_sync;
    let error = run_command(&mut actor, add.clone()).await.unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Io);
    assert!(actor.shared.snapshot().torrents.is_empty());
    assert!(load_state(&state).unwrap().torrents.is_empty());
    assert!(!dest.exists());

    actor.sync_state_dir = sync_state_dir;
    let CommandOutcome::Added { id } = run_command(&mut actor, add).await.unwrap() else {
        panic!("expected Added");
    };
    assert_eq!(
        load_state(&state).unwrap().torrents[0].file_priorities,
        file_priorities
    );
    actor.session.shutdown().await;
    drop(actor);
    let mut restored = start_goals_actor(&state, None).await;
    assert!(restored.shared.snapshot().torrents.contains_key(&id));
    assert!(restored.entries[0].handle.is_some());
    restored.stop().await;
}

#[tokio::test]
async fn magnet_add_retries_rollback_and_retains_the_entry_if_republish_fails_twice() {
    for transient in [true, false] {
        let work = tempfile::tempdir().unwrap();
        let state = work.path().join("state");
        let mut actor = start_goals_actor(&state, None).await;
        fs::write(state.join("fail-republish"), []).unwrap();
        actor.publish_state = if transient {
            |dir, state| {
                if state.torrents.is_empty() && fs::remove_file(dir.join("fail-republish")).is_ok()
                {
                    return Err(io::Error::other("injected first rollback publish failure"));
                }
                publish_state(dir, state)
            }
        } else {
            |dir, state| {
                if state.torrents.is_empty() {
                    return Err(io::Error::other(
                        "injected persistent rollback publish failure",
                    ));
                }
                publish_state(dir, state)
            }
        };
        actor.sync_state_dir = fail_sync;
        let error = run_command(
            &mut actor,
            Command::AddMagnet {
                uri: "magnet:?xt=urn:btih:0000000000000000000000000000000000000001".into(),
                incomplete_path: None,
                save_path: work.path().join("dest"),
                paused: false,
                preallocation: None,
                select_files_before_download: false,
                file_priorities: Vec::new(),
                labels: Vec::new(),
            },
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, CommandErrorCode::Io);
        assert_eq!(error.message.contains("remains in the library"), !transient);
        let expected = usize::from(!transient);
        assert_eq!(actor.shared.snapshot().torrents.len(), expected);
        assert_eq!(load_state(&state).unwrap().torrents.len(), expected);

        actor.session.shutdown().await;
        drop(actor);
        let mut restored = start_goals_actor(&state, None).await;
        assert_eq!(restored.shared.snapshot().torrents.len(), expected);
        restored.stop().await;
    }
}

#[tokio::test]
async fn failed_setting_saves_keep_the_current_library_and_session_settings() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = start_goals_actor(&state, None).await;
    let id = add_empty(&mut actor, work.path(), 9).await;
    let i = actor.find(id).unwrap();
    let original = load_state(&state).unwrap();
    let limits = Limits {
        download: Some(123),
        ..Limits::default()
    };
    let goals = SeedingGoals {
        seed_time_secs: Some(900),
        ..SeedingGoals::default()
    };
    actor.sync_state_dir = fail_sync;
    for command in [
        Command::Pause { id },
        Command::SetLabels {
            id,
            labels: vec!["tag".into()],
        },
        Command::SetLimits {
            scope: LimitScope::Torrent { id },
            limits,
        },
        Command::SetSeedingGoals { id, goals },
        Command::ClearSeedingGoals { id },
        Command::SetSequential { id, enabled: true },
        Command::SetSessionSettings {
            settings: SessionSettings {
                active_downloads: Some(0),
                seeding_goals: Some(goals),
                ..SessionSettings::default()
            },
        },
    ] {
        assert_eq!(
            run_command(&mut actor, command).await.unwrap_err().code,
            CommandErrorCode::Io
        );
    }
    let update = Box::new(move |_, _| TorrentSettingsUpdate {
        limits: Some(limits),
        seeding_goals: Some(Some(goals)),
    });
    assert_eq!(
        actor
            .edit_torrent_settings(id, update)
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::Io
    );

    let entry = &actor.entries[i];
    assert!(!entry.paused);
    assert!(entry.labels.is_empty());
    assert_eq!(entry.limits, Limits::default());
    assert_eq!(entry.seeding_override, None);
    assert_eq!(entry.sequential_override, None);
    assert!(!actor.running_handle(i).unwrap().stats().sequential);
    assert_eq!(actor.session_seeding_goals, None);
    assert_eq!(
        actor.queue.active_downloads,
        SessionConfig::default().queue.active_downloads
    );
    let stored = load_state(&state).unwrap();
    assert_eq!(stored.torrents[0].labels, original.torrents[0].labels);
    assert_eq!(stored.torrents[0].limits, original.torrents[0].limits);
    assert_eq!(stored.torrents[0].seeding_override, None);
    assert_eq!(stored.torrents[0].sequential_override, None);
    assert!(!stored.torrents[0].paused);
    assert_eq!(stored.seeding_goals, None);

    actor.sync_state_dir = sync_state_dir;
    run_command(&mut actor, Command::Pause { id })
        .await
        .unwrap();
    actor.sync_state_dir = fail_sync;
    assert_eq!(
        run_command(&mut actor, Command::Resume { id })
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::Io
    );
    assert!(actor.entries[i].paused);
    assert!(load_state(&state).unwrap().torrents[0].paused);
    actor.sync_state_dir = sync_state_dir;
    actor.stop().await;
}

#[tokio::test]
async fn failed_move_save_returns_payload_to_the_original_path() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = start_goals_actor(&state, None).await;
    let (id, src) = add_seeding(&mut actor, work.path(), 22).await;
    let files = count_files(&src);
    assert!(files > 0);
    let dst = work.path().join("dst");
    let command = Command::MoveStorage {
        id,
        save_path: dst.clone(),
    };

    actor.sync_state_dir = fail_sync;
    let err = run_command(&mut actor, command.clone()).await.unwrap_err();
    assert_eq!(err.code, CommandErrorCode::Io, "{err:?}");
    assert!(err.message.contains("torrent list"), "{err:?}");
    assert_eq!(count_files(&src), files);
    assert_eq!(count_files(&dst), 0);
    assert_eq!(actor.shared.snapshot().torrents[&id].row.save_path, src);
    assert_eq!(load_state(&state).unwrap().torrents[0].save_path, src);

    actor.sync_state_dir = sync_state_dir;
    assert_eq!(
        run_command(&mut actor, command).await.unwrap(),
        CommandOutcome::Accepted
    );
    assert_eq!(count_files(&src), 0);
    assert_eq!(count_files(&dst), files);
    assert_eq!(load_state(&state).unwrap().torrents[0].save_path, dst);
    actor.stop().await;
}

#[tokio::test]
async fn move_keeps_published_destination_if_republish_fails_twice() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = start_goals_actor(&state, None).await;
    let (id, src) = add_seeding(&mut actor, work.path(), 22).await;
    let files = count_files(&src);
    assert!(files > 0);
    let dst = work.path().join("dst");

    // The durable intent and its relocation journaling must reach stable storage before the
    // move; only the final destination save is allowed to hit the injected sync failure, and
    // only the rollback of that save is rejected, so the published destination is kept.
    actor.sync_state_dir = |dir| {
        if dir.join("final-save-attempted").exists() {
            Err(io::Error::other("injected final sync failure"))
        } else {
            sync_state_dir(dir)
        }
    };
    actor.publish_state = |dir, state| {
        if state.torrents[0].save_path.ends_with("dst") {
            let _ = fs::write(dir.join("final-save-attempted"), []);
            return publish_state(dir, state);
        }
        if dir.join("final-save-attempted").exists() {
            return Err(io::Error::other("injected rollback publish failure"));
        }
        publish_state(dir, state)
    };
    let error = run_command(
        &mut actor,
        Command::MoveStorage {
            id,
            save_path: dst.clone(),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Io);
    assert!(error.message.contains("cannot republish"), "{error:?}");
    assert_eq!(count_files(&src), 0);
    assert_eq!(count_files(&dst), files);
    assert_eq!(actor.shared.snapshot().torrents[&id].row.save_path, dst);
    assert_eq!(load_state(&state).unwrap().torrents[0].save_path, dst);
    assert!(actor.list_dirty);

    // Restart from the visible list before the engine gets another chance to save it.
    actor.session.shutdown().await;
    drop(actor);
    let mut restored = start_goals_actor(&state, None).await;
    assert_eq!(restored.shared.snapshot().torrents[&id].row.save_path, dst);
    let handle = restored.entries[0].handle.as_mut().unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(10), handle.wait_complete())
            .await
            .unwrap()
            .is_durable_complete()
    );
    restored.stop().await;
}

#[tokio::test]
async fn failed_move_save_preserves_the_preexisting_destination_copy() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = start_goals_actor(&state, None).await;
    let (id, src) = add_seeding(&mut actor, work.path(), 22).await;
    let relative = Path::new("payload").join(Layout::path(0).iter().collect::<PathBuf>());
    let dst = work.path().join("dst");
    fs::create_dir_all(dst.join(relative.parent().unwrap())).unwrap();
    fs::copy(src.join(&relative), dst.join(&relative)).unwrap();
    let original = fs::read(src.join(&relative)).unwrap();

    actor.sync_state_dir = fail_sync;
    let err = run_command(
        &mut actor,
        Command::MoveStorage {
            id,
            save_path: dst.clone(),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, CommandErrorCode::Io, "{err:?}");
    assert_eq!(load_state(&state).unwrap().torrents[0].save_path, src);
    assert_eq!(fs::read(src.join(&relative)).unwrap(), original);
    assert_eq!(fs::read(dst.join(&relative)).unwrap(), original);
    assert_eq!(count_files(&src), 2);
    assert_eq!(count_files(&dst), 1);
    actor.stop().await;
}

#[tokio::test]
async fn failed_offline_magnet_move_keeps_the_original_path() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = start_goals_actor(&state, None).await;
    let src = work.path().join("downloads");
    let CommandOutcome::Added { id } = run_command(
        &mut actor,
        Command::AddMagnet {
            uri: "magnet:?xt=urn:btih:0000000000000000000000000000000000000001".into(),
            incomplete_path: None,
            save_path: src.clone(),
            paused: true,
            preallocation: None,
            select_files_before_download: false,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        },
    )
    .await
    .unwrap() else {
        panic!("expected Added");
    };
    actor.sync_state_dir = fail_sync;
    let dst = work.path().join("dst");
    let command = Command::MoveStorage {
        id,
        save_path: dst.clone(),
    };
    assert_eq!(
        run_command(&mut actor, command.clone())
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::Io
    );
    assert_eq!(actor.shared.snapshot().torrents[&id].row.save_path, src);
    assert_eq!(load_state(&state).unwrap().torrents[0].save_path, src);
    assert!(!dst.exists());

    actor.sync_state_dir = sync_state_dir;
    run_command(&mut actor, command).await.unwrap();
    assert_eq!(load_state(&state).unwrap().torrents[0].save_path, dst);
    actor.stop().await;
}

#[tokio::test]
async fn sequential_setting_survives_restart_with_an_older_session_checkpoint() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = start_goals_actor(&state, None).await;
    let (id, _) = add_seeding(&mut actor, work.path(), 22).await;
    run_command(&mut actor, Command::SetSequential { id, enabled: true })
        .await
        .unwrap();
    // Put the old value in the session checkpoint without changing the saved library.
    actor
        .running_handle(0)
        .unwrap()
        .set_sequential(false)
        .await
        .unwrap();
    actor.session.shutdown().await;
    drop(actor);

    let mut restored = start_goals_actor(&state, None).await;
    let mut handle = restored.running_handle(0).unwrap().clone();
    let stats = tokio::time::timeout(Duration::from_secs(20), handle.wait_active_seeding())
        .await
        .unwrap();
    assert!(stats.sequential);
    assert!(restored.shared.snapshot().torrents[&id].row.sequential);
    restored.stop().await;
}
