use super::*;
use crate::{RemovalSavePhase, SaveMatch};

const SAVE_WATCHDOG: Duration = Duration::from_secs(5);

#[cfg(unix)]
#[test]
fn restored_paused_progress_and_removal_use_the_persisted_output_root() {
    use std::os::unix::fs::symlink;

    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let original = work.path().join("original");
    let replacement = work.path().join("replacement");
    let alias = work.path().join("alias");
    fs::create_dir(&original).unwrap();
    symlink(&original, &alias).unwrap();
    let original_payload = original.join("src/payload");
    let [dir, name] = Layout::path(0);
    let replacement_file = replacement.join("src/payload").join(dir).join(name);
    fs::create_dir_all(replacement_file.parent().unwrap()).unwrap();
    fs::write(&replacement_file, b"keep").unwrap();

    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let (id, total) = runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        let (id, _) = add_seeding(&mut actor, &alias, 31).await;
        let total = actor.entries[0].meta.as_ref().unwrap().total_length;
        actor.command(Command::Pause { id }).await.unwrap();
        actor.stop().await;
        (id, total)
    });

    let mut stored = load_state(&state).unwrap();
    let entry = &mut stored.torrents[0];
    let root = entry.output_root.as_ref().unwrap().path.clone();
    assert_eq!(root, original.join("src").canonicalize().unwrap());
    entry.verified_bytes = 0;
    entry.selection = None;
    entry.seeding_goal_reached = Some(true);
    save_state(&state, &stored).unwrap();
    fs::remove_file(&alias).unwrap();
    symlink(&replacement, &alias).unwrap();

    runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        assert!(actor.entries[0].handle.is_none());
        {
            let row = &actor.shared.snapshot_with_status().0.torrents[&id].row;
            assert_eq!(row.verified_bytes, total);
            assert_eq!(row.wanted_verified_bytes, total);
            assert!(row.seeding_goal_reached);
        }
        let _gate = gate_removals(&mut actor);
        actor
            .command(Command::Remove {
                id,
                delete_files: true,
            })
            .await
            .unwrap();
        let saved = load_state(&state).unwrap();
        assert_eq!(saved.pending_deletes[0].roots[0].path, root);
        assert!(original_payload.exists());
    });

    runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        settle_removals(&mut actor).await;
        actor.on_tick().await;
        assert!(load_state(&state).unwrap().pending_deletes.is_empty());
        assert!(!original_payload.exists());
        assert_eq!(fs::read(replacement_file).unwrap(), b"keep");
        actor.stop().await;
    });
}

pub(super) fn torrent(name: &str, digest: u8) -> Vec<u8> {
    let mut bytes = format!(
        "d4:infod6:lengthi1e4:name{}:{name}12:piece lengthi16384e6:pieces20:",
        name.len()
    )
    .into_bytes();
    bytes.extend([digest; 20]);
    bytes.extend(b"ee");
    bytes
}

pub(super) async fn add_paused(actor: &mut Actor, root: &Path, bytes: Vec<u8>) -> CommandResult {
    actor
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(bytes),
            incomplete_path: None,
            save_path: root.to_path_buf(),
            paused: true,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
}

fn remember_test_evidence(record: &mut StoredDelete, meta: &Metainfo) {
    record.evidence = Some(
        record
            .roots
            .iter()
            .map(|root| {
                let save = nt_storage::bound::SaveDirectory::open_within(
                    &root.path,
                    Some(&root.allowed_root),
                    false,
                )
                .unwrap();
                super::super::removal::capture_root(&save, meta, None, &Default::default()).unwrap()
            })
            .collect(),
    );
}

pub(super) fn stored_removal(state: &Path, id: u64, root: &Path, bytes: &[u8]) -> StoredDelete {
    let path = root.canonicalize().unwrap();
    let meta = Metainfo::from_bytes(bytes).unwrap();
    let mut record = StoredDelete {
        root_name: None,
        path_mappings: Vec::new(),
        id: TorrentId(id),
        key: meta.info_hash.wire_id().to_hex(),
        other_key: None,
        roots: vec![DeleteRoot {
            path: path.clone(),
            allowed_root: path,
            directories: Vec::new(),
        }],
        evidence: None,
        info_dictionary: false,
    };
    remember_test_evidence(&mut record, &meta);
    write_state_file(&record.metadata_path(state).unwrap(), bytes).unwrap();
    record
}

#[tokio::test]
async fn legacy_seed_time_migration_preserves_pending_deletions() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = start_goals_actor(&state, None).await;
    let (id, _) = add_seeding(&mut actor, work.path(), 32).await;
    actor.command(Command::Pause { id }).await.unwrap();
    actor.stop().await;

    let mut stored = load_state(&state).unwrap();
    let entry = &mut stored.torrents[0];
    let root = entry.output_root.take().unwrap();
    entry.seeding_goal_reached = Some(true);
    entry.totals.active_secs = 75;
    entry.totals.seeding_secs = 60;
    // Only the durable checkpoint shows that the wanted data is complete.
    entry.verified_bytes = 0;
    entry.selection = None;
    stored.seed_time_migrated = false;
    stored.seeding_goals = Some(SeedingGoals {
        seed_time_secs: Some(60),
        ..SeedingGoals::default()
    });
    let removed = work.path().join("removed");
    fs::create_dir(&removed).unwrap();
    let payload = removed.join("payload");
    fs::write(&payload, b"x").unwrap();
    let pending = stored_removal(&state, stored.next_id, &removed, &torrent("payload", 1));
    stored.next_id += 1;
    stored.pending_deletes.push(pending.clone());
    save_state(&state, &stored).unwrap();

    let mut actor = start_goals_actor(&state, None).await;
    let migrated = load_state(&state).unwrap();
    assert!(migrated.seed_time_migrated);
    assert_eq!(migrated.pending_deletes, [pending]);
    let entry = &migrated.torrents[0];
    assert_eq!(entry.output_root.as_ref(), Some(&root));
    assert_eq!(entry.totals.transfer_seconds(), (15, 61));

    settle_removals(&mut actor).await;
    actor.on_tick().await;
    assert!(!payload.exists());
    assert!(load_state(&state).unwrap().pending_deletes.is_empty());

    actor
        .command(Command::SetSeedingGoals {
            id,
            goals: SeedingGoals::default(),
        })
        .await
        .unwrap();
    actor.command(Command::Resume { id }).await.unwrap();
    let mut handle = actor.running_handle(0).unwrap().clone();
    let stats = tokio::time::timeout(Duration::from_secs(5), handle.wait_active_seeding())
        .await
        .unwrap();
    assert!(stats.seeding_secs >= 61);
    actor.stop().await;
}

#[test]
fn replay_removes_a_preexisting_multifile_payload_directory() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let root = runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        let (id, root) = add_seeding(&mut actor, work.path(), 7).await;
        fs::write(root.join("keep"), b"unrelated").unwrap();
        let _gate = gate_removals(&mut actor);
        actor
            .command(Command::Remove {
                id,
                delete_files: true,
            })
            .await
            .unwrap();
        assert!(root.join("payload").exists());
        assert_eq!(load_state(&state).unwrap().pending_deletes.len(), 1);
        root
    });

    runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        settle_removals(&mut actor).await;
        actor.on_tick().await;
        assert!(!root.join("payload").exists());
        assert_eq!(fs::read(root.join("keep")).unwrap(), b"unrelated");
        assert!(load_state(&state).unwrap().pending_deletes.is_empty());
        actor.stop().await;
    });
}

#[tokio::test]
async fn queued_recovery_reserves_the_second_root_before_parsing_its_metainfo() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let first = work.path().join("first");
    let second = work.path().join("second");
    for root in [&first, &second] {
        fs::create_dir(root).unwrap();
        fs::write(root.join("payload"), b"x").unwrap();
    }
    let pending_deletes = vec![
        stored_removal(&state, 1, &first, &torrent("payload", 1)),
        stored_removal(&state, 2, &second, &torrent("payload", 2)),
    ];
    save_state(
        &state,
        &StoredState {
            pending_deletes,
            ..StoredState::default()
        },
    )
    .unwrap();

    let mut actor = start_goals_actor(&state, None).await;
    assert_eq!(actor.recovery.front().unwrap().id, TorrentId(2));
    let competing = torrent("payload", 3);
    assert_eq!(
        add_paused(&mut actor, &second, competing.clone())
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::Busy
    );
    assert!(second.join("payload").exists());
    settle_removals(&mut actor).await;
    actor.on_tick().await;
    assert!(!first.join("payload").exists());
    assert!(!second.join("payload").exists());
    assert!(add_paused(&mut actor, &second, competing).await.is_ok());
    actor.stop().await;
}

#[tokio::test]
async fn remove_with_data_retries_after_a_queued_root_reservation_narrows() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let first = work.path().join("first");
    let shared = work.path().join("shared");
    fs::create_dir(&first).unwrap();
    fs::create_dir(&shared).unwrap();
    fs::write(shared.join("active"), b"x").unwrap();
    fs::write(shared.join("pending"), b"x").unwrap();
    let mut actor = start_goals_actor(&state, None).await;
    let CommandOutcome::Added { id } = add_paused(&mut actor, &shared, torrent("active", 1))
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    actor.stop().await;
    drop(actor);

    let mut stored = load_state(&state).unwrap();
    stored.pending_deletes = vec![
        stored_removal(&state, id.0 + 1, &first, &torrent("pending", 2)),
        stored_removal(&state, id.0 + 2, &shared, &torrent("pending", 3)),
    ];
    save_state(&state, &stored).unwrap();
    let mut actor = start_goals_actor(&state, None).await;
    let remove = Command::Remove {
        id,
        delete_files: true,
    };
    assert_eq!(
        actor.command(remove.clone()).await.unwrap_err().code,
        CommandErrorCode::Busy
    );
    assert!(actor.find(id).is_some());
    assert_eq!(load_state(&state).unwrap(), stored);
    assert!(shared.join("active").exists());
    settle_removals(&mut actor).await;
    assert!(!shared.join("pending").exists());
    assert_eq!(
        actor.command(remove).await.unwrap(),
        CommandOutcome::Accepted
    );
    settle_removals(&mut actor).await;
    actor.on_tick().await;
    assert!(!shared.join("active").exists());
    assert!(load_state(&state).unwrap().pending_deletes.is_empty());
    actor.stop().await;
}

#[tokio::test]
async fn cached_restored_magnet_can_confirm_its_claim_during_queued_recovery() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let first = work.path().join("first");
    let shared = work.path().join("shared");
    fs::create_dir(&first).unwrap();
    fs::create_dir(&shared).unwrap();
    let payload = shared.join("active");
    fs::write(&payload, b"x").unwrap();
    fs::write(shared.join("pending"), b"x").unwrap();
    let created = build_torrent(
        BuildInput::Path(payload.clone()),
        BuildOptions::default(),
        &CancellationToken::default(),
        |_| {},
    )
    .unwrap();
    let meta = Metainfo::from_bytes(created.torrent.bytes()).unwrap();
    let key = meta.info_hash.wire_id();
    let mut actor = start_goals_actor(&state, None).await;
    let CommandOutcome::Added { id } = actor
        .command(Command::AddMagnet {
            uri: format!("magnet:?xt=urn:btih:{key}"),
            incomplete_path: None,
            save_path: shared.clone(),
            paused: true,
            preallocation: None,
            select_files_before_download: false,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    actor.stop().await;
    drop(actor);

    write_state_file(
        &state.join("resume").join(format!("{key}.info")),
        meta.raw_info(),
    )
    .unwrap();
    let mut stored = load_state(&state).unwrap();
    stored.torrents[0].paused = false;
    stored.pending_deletes = vec![
        stored_removal(&state, id.0 + 1, &first, &torrent("pending", 2)),
        stored_removal(&state, id.0 + 2, &shared, &torrent("pending", 3)),
    ];
    save_state(&state, &stored).unwrap();
    let mut actor = start_goals_actor(&state, None).await;
    let mut handle = actor.entries[actor.find(id).unwrap()]
        .handle
        .clone()
        .unwrap();
    let stats = tokio::time::timeout(Duration::from_secs(5), handle.wait_active_seeding())
        .await
        .unwrap();
    assert_eq!(stats.state, nt_session::TorrentState::Seeding, "{stats:?}");
    settle_removals(&mut actor).await;
    actor.on_tick().await;
    assert_eq!(fs::read(payload).unwrap(), b"x");
    assert!(!shared.join("pending").exists());
    assert!(load_state(&state).unwrap().pending_deletes.is_empty());
    actor.stop().await;
}

#[tokio::test]
async fn keeping_files_for_an_unresolved_hybrid_magnet_preserves_its_shared_checkpoint() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    fs::create_dir(&root).unwrap();
    let v1 = nt_core::Id20([1; 20]);
    let v2 = nt_core::Id32([2; 32]);
    let exclusive_v1 = nt_core::Id20([3; 20]);
    let mut actor = start_goals_actor(&state, None).await;
    let mut ids = Vec::new();
    for uri in [
        format!("magnet:?xt=urn:btih:{v1}"),
        format!("magnet:?xt=urn:btmh:1220{v2}"),
    ] {
        let CommandOutcome::Added { id } = actor
            .command(Command::AddMagnet {
                uri,
                incomplete_path: None,
                save_path: root.clone(),
                paused: true,
                preallocation: None,
                select_files_before_download: false,
                file_priorities: Vec::new(),
                labels: Vec::new(),
            })
            .await
            .unwrap()
        else {
            panic!("expected Added");
        };
        ids.push(id);
    }
    actor.stop().await;
    drop(actor);
    let resume = state.join("resume");
    fs::create_dir_all(&resume).unwrap();
    let [v1_id, v2_id] = ids.try_into().unwrap();
    let shared = resume.join(format!("hybrid-{v1}-{v2}.resume"));
    let shared_tmp = resume.join(format!("hybrid-{v1}-{v2}.resume.tmp"));
    let exclusive = resume.join(format!("hybrid-{exclusive_v1}-{v2}.resume"));
    let single = resume.join(format!("v2-{v2}.resume"));
    for path in [&shared, &shared_tmp, &exclusive, &single] {
        fs::write(path, b"checkpoint").unwrap();
    }

    let mut actor = start_goals_actor(&state, None).await;
    let removed = &actor.entries[actor.find(v2_id).unwrap()];
    assert!(removed.handle.is_none() && removed.meta.is_none());
    assert_eq!(
        actor
            .command(Command::Remove {
                id: v2_id,
                delete_files: false
            })
            .await
            .unwrap(),
        CommandOutcome::Accepted
    );
    settle_removals(&mut actor).await;
    assert!(actor.find(v1_id).is_some());
    assert_eq!(fs::read(shared).unwrap(), b"checkpoint");
    assert_eq!(fs::read(shared_tmp).unwrap(), b"checkpoint");
    assert!(!exclusive.exists());
    assert!(!single.exists());
    actor.stop().await;
}

#[tokio::test]
async fn transfer_seconds_remains_available_with_a_full_command_budget_during_removal() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = start_goals_actor(&state, None).await;
    let CommandOutcome::Added { id: removed } =
        add_paused(&mut actor, work.path(), torrent("removed", 1))
            .await
            .unwrap()
    else {
        panic!("expected Added");
    };
    let CommandOutcome::Added { id } = add_paused(&mut actor, work.path(), torrent("other", 2))
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    let index = actor.find(id).unwrap();
    let entry = &mut actor.entries[index];
    entry.totals.active_secs = 75;
    entry.totals.seeding_secs = 60;
    let (entered, release) = actor
        .shared
        .gate_save(SaveMatch::Removal(removed, RemovalSavePhase::Publish));
    let (engine, task) = run_actor(actor);

    let remove = engine.command(Command::Remove {
        id: removed,
        delete_files: false,
    });
    tokio::pin!(remove);
    tokio::select! {
        result = &mut remove => panic!("remove replied before publication: {result:?}"),
        result = tokio::time::timeout(SAVE_WATCHDOG, entered) => result.unwrap().unwrap(),
    }

    let files =
        Vec::with_capacity(crate::MAILBOX_PAYLOAD_BYTES / size_of::<(FileIndex, FilePriority)>());
    let edit = engine.command(Command::SetFilePriorities { id, files });
    tokio::pin!(edit);
    tokio::select! {
        biased;
        result = &mut edit => panic!("edit replied before the held removal save: {result:?}"),
        () = std::future::ready(()) => {}
    }
    assert_eq!(engine.mailbox_payload.available_permits(), 0);
    assert_eq!(engine.tx.max_capacity() - engine.tx.capacity(), 1);
    assert_eq!(
        tokio::time::timeout(SAVE_WATCHDOG, engine.transfer_seconds([id]))
            .await
            .expect("transfer time during the held removal save"),
        [(id, (15, 60))].into(),
    );

    release.send(Ok(())).unwrap();
    let (removed, edited) =
        tokio::time::timeout(SAVE_WATCHDOG, async { tokio::join!(remove, edit) })
            .await
            .unwrap();
    assert!(removed.is_ok(), "{removed:?}");
    assert!(edited.is_ok(), "{edited:?}");
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
async fn running_removal_responds_to_reads_and_restores_after_a_rejected_save() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = start_goals_actor(&state, None).await;
    let (id, root) = add_seeding(&mut actor, work.path(), 68).await;
    let [directory, name] = Layout::path(0);
    let payload = root.join("payload").join(directory).join(name);
    let contents = fs::read(&payload).unwrap();
    let handle = actor
        .running_handle(actor.find(id).unwrap())
        .unwrap()
        .clone();
    let running = handle.stats().state;
    actor.publish_command_effects();
    assert!(handle.stats().seeding_clock.started_at.is_some());
    let inspecting = handle.clone();
    let (observed, inspection_state) = oneshot::channel();
    actor.outputs.after_next_snapshot(move || {
        let _ = observed.send(inspecting.stats().seeding_clock.started_at);
    });
    let (entered, release) = actor
        .shared
        .gate_save(SaveMatch::Removal(id, RemovalSavePhase::Publish));
    let (engine, task) = run_actor(actor);

    let remove = engine.command(Command::Remove {
        id,
        delete_files: true,
    });
    tokio::pin!(remove);
    tokio::select! {
        result = &mut remove => panic!("remove replied before publication: {result:?}"),
        result = tokio::time::timeout(SAVE_WATCHDOG, entered) => result.unwrap().unwrap(),
    }
    assert_eq!(
        inspection_state.await.unwrap(),
        None,
        "payload transfers must stop before ownership inspection",
    );
    let read = async {
        assert_eq!(
            engine
                .file_table(id, Default::default())
                .await
                .unwrap_err()
                .code,
            CommandErrorCode::Busy,
        );
        assert_eq!(
            engine
                .command(Command::GetTorrentDetail {
                    id,
                    include: nt_api::command::DetailParts {
                        peers: true,
                        ..Default::default()
                    },
                })
                .await
                .unwrap_err()
                .code,
            CommandErrorCode::Busy,
        );
        assert!(!engine.drain_alerts(usize::MAX).await.iter().any(|alert| {
            matches!(alert, Alert::TorrentRemoved { id: removed } if *removed == id)
        }));
    };
    tokio::time::timeout(SAVE_WATCHDOG, read)
        .await
        .expect("file table, detail command and alert drain while publication is held");
    assert!(engine.snapshot().torrents.contains_key(&id));

    release
        .send(Err(io::Error::other("injected pre-rename error")))
        .unwrap();
    let error = tokio::time::timeout(SAVE_WATCHDOG, remove)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Io);
    assert!(error.message.contains("injected pre-rename error"));
    assert_eq!(
        engine.snapshot().torrents[&id].row.state,
        nt_api::snapshot::TorrentState::Seeding
    );
    assert_eq!(handle.stats().state, running);
    assert!(handle.stats().seeding_clock.started_at.is_some());
    assert_eq!(fs::read(payload).unwrap(), contents);
    let stored = load_state(&state).unwrap();
    assert_eq!(stored.torrents[0].id, id);
    assert!(!stored.torrents[0].paused);
    assert!(stored.pending_deletes.is_empty());
    assert_eq!(
        tokio::time::timeout(SAVE_WATCHDOG, engine.file_table(id, Default::default()))
            .await
            .unwrap()
            .unwrap()
            .count,
        Some(2),
    );
    tokio::time::timeout(SAVE_WATCHDOG, engine.shutdown())
        .await
        .unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn running_removal_restores_transfers_after_ownership_inspection_fails() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = start_goals_actor(&state, None).await;
    let (id, root) = add_seeding(&mut actor, work.path(), 69).await;
    let handle = actor
        .running_handle(actor.find(id).unwrap())
        .unwrap()
        .clone();
    let running = handle.stats().state;
    assert!(handle.stats().seeding_clock.started_at.is_some());
    let [directory, name] = Layout::path(0);
    let payload = root.join("payload").join(directory).join(name);
    let contents = fs::read(&payload).unwrap();
    // Fail the deleting candidate's probe without changing any live payload.
    // Unrelated owners are represented by the authoritative index, not rescanned.
    actor
        .outputs
        .fail_next_removal_observation(io::Error::other("injected candidate observation failure"));
    let inspecting = handle.clone();
    let (observed, inspection_state) = oneshot::channel();
    actor.outputs.after_next_snapshot(move || {
        let _ = observed.send(inspecting.stats().seeding_clock.started_at);
    });

    let error = actor
        .command(Command::Remove {
            id,
            delete_files: true,
        })
        .await
        .unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Io);
    assert!(
        error
            .message
            .contains("injected candidate observation failure")
    );
    assert_eq!(inspection_state.await.unwrap(), None);
    assert_eq!(handle.stats().state, running);
    assert!(handle.stats().seeding_clock.started_at.is_some());
    assert_eq!(fs::read(payload).unwrap(), contents);
    assert!(load_state(&state).unwrap().pending_deletes.is_empty());
    actor.stop().await;
}

#[tokio::test]
async fn published_removal_waits_for_a_durable_list_save() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    let payload = root.join("payload");
    fs::create_dir(&root).unwrap();
    fs::write(&payload, b"x").unwrap();
    let mut actor = start_goals_actor(&state, None).await;
    let bytes = torrent("payload", 1);
    let CommandOutcome::Added { id } = add_paused(&mut actor, &root, bytes.clone()).await.unwrap()
    else {
        panic!("expected Added");
    };

    actor.sync_state_dir = |_| Err(io::Error::other("injected directory sync failure"));
    let result = actor
        .command(Command::Remove {
            id,
            delete_files: true,
        })
        .await;
    assert!(matches!(result, Ok(CommandOutcome::Accepted)), "{result:?}");
    assert!(actor.find(id).is_none());
    let stored = load_state(&state).unwrap();
    assert!(stored.torrents.is_empty());
    assert_eq!(stored.pending_deletes[0].id, id);
    assert_eq!(
        add_paused(&mut actor, &root, bytes).await.unwrap_err().code,
        CommandErrorCode::Busy,
    );

    actor.on_tick().await;
    assert!(actor.list_dirty);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), actor.removals_rx.recv())
            .await
            .is_err()
    );
    assert_eq!(fs::read(&payload).unwrap(), b"x");

    actor.sync_state_dir = sync_state_dir;
    actor.on_tick().await;
    settle_removals(&mut actor).await;
    actor.on_tick().await;
    assert!(!payload.exists());
    assert!(load_state(&state).unwrap().pending_deletes.is_empty());
    actor.stop().await;
}

#[tokio::test]
async fn journal_clear_serves_queries_before_releasing_the_claim() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    let payload = root.join("payload");
    fs::create_dir(&root).unwrap();
    fs::write(&payload, b"x").unwrap();
    let mut actor = offline_actor(state.clone()).await;
    let bytes = torrent("payload", 1);
    let CommandOutcome::Added { id } = add_paused(&mut actor, &root, bytes.clone()).await.unwrap()
    else {
        panic!("expected Added");
    };
    let CommandOutcome::Added { id: other } = add_paused(&mut actor, &root, torrent("other", 2))
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    let gate = gate_removals(&mut actor);
    actor
        .command(Command::Remove {
            id,
            delete_files: true,
        })
        .await
        .unwrap();
    let stored = load_state(&state).unwrap();
    let metainfo = stored.pending_deletes[0].metadata_path(&state).unwrap();
    let kept = fs::read(&metainfo).unwrap();
    let outputs = Arc::clone(&actor.outputs);

    let (entered, release) = actor
        .shared
        .gate_save(SaveMatch::Removal(id, RemovalSavePhase::ClearJournal));
    let (queries, rx) = mpsc::channel(1);
    actor.queries = rx;
    gate.add_permits(1);
    let done = next_removal_done(&mut actor).await;
    let clearing = tokio::spawn(async move {
        actor.on_removals_ready(done).await;
        actor
    });
    tokio::time::timeout(SAVE_WATCHDOG, entered)
        .await
        .unwrap()
        .unwrap();
    assert!(!payload.exists());
    assert_eq!(fs::read(&metainfo).unwrap(), kept);
    assert!(outputs.layout(id).is_some());
    assert_eq!(load_state(&state).unwrap().pending_deletes[0].id, id);

    let (reply, result) = oneshot::channel();
    queries
        .send(Query::FileTable(other, Default::default(), reply).into())
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(SAVE_WATCHDOG, result)
            .await
            .expect("unrelated file table while the journal clear is held")
            .unwrap()
            .unwrap()
            .count,
        Some(1),
    );
    release.send(Ok(())).unwrap();
    let mut actor = tokio::time::timeout(SAVE_WATCHDOG, clearing)
        .await
        .unwrap()
        .unwrap();
    assert!(load_state(&state).unwrap().pending_deletes.is_empty());
    assert!(outputs.layout(id).is_none());
    assert!(!metainfo.exists());
    // No periodic persistence turn ran between the cleanup completion and this add.
    assert!(matches!(
        add_paused(&mut actor, &root, bytes).await,
        Ok(CommandOutcome::Added { .. })
    ));
    actor.stop().await;
}

#[tokio::test]
async fn completed_removal_keeps_its_claim_until_the_journal_clear_is_durable() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    let payload = root.join("payload");
    fs::create_dir(&root).unwrap();
    fs::write(&payload, b"x").unwrap();
    let mut actor = offline_actor(state.clone()).await;
    let bytes = torrent("payload", 1);
    let CommandOutcome::Added { id } = add_paused(&mut actor, &root, bytes.clone()).await.unwrap()
    else {
        panic!("expected Added");
    };
    let gate = gate_removals(&mut actor);
    actor
        .command(Command::Remove {
            id,
            delete_files: true,
        })
        .await
        .unwrap();
    let stored = load_state(&state).unwrap();
    assert_eq!(stored.pending_deletes.len(), 1);
    assert_eq!(stored.pending_deletes[0].id, id);
    let metainfo = stored.pending_deletes[0].metadata_path(&state).unwrap();
    let kept = fs::read(&metainfo).unwrap();

    actor.sync_state_dir = |_| Err(io::Error::other("injected directory sync failure"));
    gate.add_permits(1);
    let done = next_removal_done(&mut actor).await;
    actor.on_removals_ready(done).await;
    assert!(!payload.exists());
    assert!(load_state(&state).unwrap().pending_deletes.is_empty());
    assert!(actor.list_dirty);
    assert_eq!(actor.completed_deletes.len(), 1);
    assert!(actor.outputs.layout(id).is_some());
    assert_eq!(fs::read(&metainfo).unwrap(), kept);
    assert_eq!(
        add_paused(&mut actor, &root, bytes.clone())
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::Busy,
    );

    actor.sync_state_dir = sync_state_dir;
    actor.on_tick().await;
    assert!(!actor.list_dirty);
    assert!(actor.completed_deletes.is_empty());
    assert!(actor.outputs.layout(id).is_none());
    assert!(!metainfo.exists());
    assert!(matches!(
        add_paused(&mut actor, &root, bytes).await,
        Ok(CommandOutcome::Added { .. })
    ));
    actor.stop().await;
}

#[tokio::test]
async fn pending_delete_is_not_committed_if_the_kept_metainfo_directory_disappears() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    fs::create_dir(&root).unwrap();
    fs::write(root.join("payload"), b"x").unwrap();
    let mut actor = start_goals_actor(&state, None).await;
    let CommandOutcome::Added { id } = add_paused(&mut actor, &root, torrent("payload", 1))
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    actor.outputs.freeze_removal(id);
    let plan = super::super::removal::prepare(
        state.clone(),
        Arc::clone(&actor.session),
        Arc::clone(&actor.outputs),
        &actor.entries[actor.find(id).unwrap()],
    )
    .await
    .unwrap()
    .unwrap()
    .plan;
    assert!(!plan.0.info_dictionary);
    let kept = state.join(TORRENT_DIR);
    let moved = state.join("temporarily-unavailable");
    fs::rename(&kept, &moved).unwrap();
    assert_eq!(
        actor
            .try_persist_list(ListSaveMode::Remove(id), Some(&plan))
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::NotFound,
    );
    let stored = load_state(&state).unwrap();
    assert_eq!(stored.torrents[0].id, id);
    assert!(stored.pending_deletes.is_empty());
    assert_eq!(fs::read(root.join("payload")).unwrap(), b"x");
    fs::rename(moved, kept).unwrap();
    actor.stop().await;
}

#[tokio::test]
async fn recovering_a_v2_hybrid_magnet_cleans_only_its_registered_session_files() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let v1_root = work.path().join("v1");
    let v2_root = work.path().join("v2");
    let name = "payload";
    for root in [&v1_root, &v2_root] {
        fs::create_dir(root).unwrap();
        fs::write(root.join(name), b"x").unwrap();
    }
    let created = build_torrent(
        BuildInput::Path(v1_root.join(name)),
        BuildOptions {
            metainfo: nt_metainfo::builder::BuildOptions {
                format: TorrentFormat::Hybrid,
                ..Default::default()
            },
            ..Default::default()
        },
        &CancellationToken::default(),
        |_| {},
    )
    .unwrap();
    let bytes = created.torrent.bytes().to_vec();
    let meta = Metainfo::from_bytes(&bytes).unwrap();
    let nt_core::InfoHash::Hybrid { v1, v2 } = meta.info_hash else {
        panic!("expected hybrid");
    };
    let v2_wire = nt_core::InfoHash::V2(v2).wire_id();
    let mut actor = start_goals_actor(&state, None).await;
    let CommandOutcome::Added { id: v1_id } =
        add_paused(&mut actor, &v1_root, bytes).await.unwrap()
    else {
        panic!("expected Added");
    };
    actor.stop().await;
    drop(actor);

    let mut stored = load_state(&state).unwrap();
    let v2_save = v2_root.canonicalize().unwrap();
    let mut record = StoredDelete {
        root_name: None,
        path_mappings: Vec::new(),
        id: TorrentId(v1_id.0 + 1),
        key: v2_wire.to_hex(),
        other_key: Some(v1.to_hex()),
        roots: vec![DeleteRoot {
            path: v2_save.clone(),
            allowed_root: v2_save,
            directories: Vec::new(),
        }],
        evidence: None,
        info_dictionary: true,
    };
    remember_test_evidence(&mut record, &meta);
    write_state_file(&record.metadata_path(&state).unwrap(), meta.raw_info()).unwrap();
    let resume = state.join("resume");
    let parts = state.join("parts");
    fs::create_dir_all(&resume).unwrap();
    fs::create_dir_all(&parts).unwrap();
    let checkpoint = resume.join(format!("hybrid-{v1}-{v2}.resume"));
    fs::write(&checkpoint, b"shared checkpoint").unwrap();
    let session_files = |wire| {
        [
            resume.join(format!("{wire}.info")),
            resume.join(format!("{wire}.layers")),
            resume.join(format!("{wire}.links")),
            parts.join(format!("{wire}.parts")),
            parts.join(format!("{wire}.idx")),
        ]
    };
    for path in session_files(v1).into_iter().chain(session_files(v2_wire)) {
        fs::write(path, b"session data").unwrap();
    }
    stored.pending_deletes.push(record);
    save_state(&state, &stored).unwrap();

    let mut actor = start_goals_actor(&state, None).await;
    settle_removals(&mut actor).await;
    actor.on_tick().await;
    assert!(!v2_root.join(name).exists());
    assert_eq!(fs::read(v1_root.join(name)).unwrap(), b"x");
    assert!(actor.find(v1_id).is_some());
    for path in session_files(v1) {
        assert_eq!(fs::read(path).unwrap(), b"session data");
    }
    for path in session_files(v2_wire) {
        assert!(!path.exists(), "{path:?}");
    }
    assert_eq!(fs::read(checkpoint).unwrap(), b"shared checkpoint");
    assert!(load_state(&state).unwrap().pending_deletes.is_empty());
    actor.stop().await;
}

#[tokio::test]
async fn recovery_reads_a_kept_byte_add_at_the_parser_limit() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    fs::create_dir(&root).unwrap();
    fs::write(root.join("payload"), b"x").unwrap();

    let limit = metainfo_limit() as usize;
    let unpadded = torrent("payload", 1);
    // Prefix a large ignored top-level string while keeping the info dictionary intact.
    let padding = limit - unpadded.len() - b"1:x00000000:".len();
    let mut bytes = Vec::with_capacity(limit);
    bytes.extend(format!("d1:x{padding}:").bytes());
    bytes.resize(bytes.len() + padding, b'x');
    bytes.extend(&unpadded[1..]);
    assert_eq!(bytes.len(), limit);
    let mut actor = start_goals_actor(&state, None).await;
    let CommandOutcome::Added { id } = add_paused(&mut actor, &root, bytes).await.unwrap() else {
        panic!("expected Added");
    };
    let mut stored = load_state(&state).unwrap();
    let path = root.canonicalize().unwrap();
    let entry = stored.torrents.pop().unwrap();
    let StoredSource::File { path: kept, .. } = entry.source else {
        panic!("expected file");
    };
    let key = kept.file_stem().unwrap().to_str().unwrap().to_owned();
    let mut record = StoredDelete {
        root_name: None,
        path_mappings: Vec::new(),
        id,
        key,
        other_key: None,
        roots: vec![DeleteRoot {
            path: path.clone(),
            allowed_root: path,
            directories: Vec::new(),
        }],
        evidence: None,
        info_dictionary: false,
    };
    let meta = actor.entries[0].meta.as_ref().unwrap();
    remember_test_evidence(&mut record, meta);
    stored.pending_deletes.push(record);
    drop(actor);
    save_state(&state, &stored).unwrap();

    actor = start_goals_actor(&state, None).await;
    settle_removals(&mut actor).await;
    actor.on_tick().await;
    assert!(!root.join("payload").exists());
    assert!(load_state(&state).unwrap().pending_deletes.is_empty());
    actor.stop().await;
}

#[tokio::test]
async fn malformed_recovery_roots_fail_before_metadata_or_payload_access() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().canonicalize().unwrap();
    fs::write(root.join("payload"), b"x").unwrap();
    let mut record = stored_removal(&state, 1, &root, &torrent("payload", 1));
    let valid = record.roots[0].clone();
    let root_at = |name: &str| DeleteRoot {
        path: root.join(name),
        allowed_root: root.clone(),
        directories: Vec::new(),
    };
    for roots in [
        vec![],
        vec![valid.clone(), valid.clone()],
        vec![valid.clone(), root_at("second"), root_at("third")],
        vec![root_at("../outside")],
        vec![DeleteRoot {
            allowed_root: root.join("allowed"),
            ..valid.clone()
        }],
        vec![DeleteRoot {
            path: PathBuf::from("relative"),
            ..valid.clone()
        }],
        vec![root_at(&"x".repeat(128 * 1024))],
        vec![DeleteRoot {
            allowed_root: PathBuf::from(format!("{}{}", root.display(), "/".repeat(128 * 1024))),
            ..valid.clone()
        }],
    ] {
        record.roots = roots;
        save_state(
            &state,
            &StoredState {
                pending_deletes: vec![record.clone()],
                ..StoredState::default()
            },
        )
        .unwrap();
        let mut actor = start_goals_actor(&state, None).await;
        let done = tokio::time::timeout(Duration::from_secs(5), actor.removals_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let Err(ref error) = done.result else {
            panic!("invalid roots were replayed");
        };
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(
            error.to_string().contains("invalid pending deletion roots"),
            "{error}"
        );
        actor.on_removal_done(done);
        assert_eq!(fs::read(root.join("payload")).unwrap(), b"x");
        assert_eq!(
            load_state(&state).unwrap().pending_deletes,
            [record.clone()]
        );
        actor.stop().await;
    }
}

#[test]
fn pending_delete_records_storage_created_directories_for_restart() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    let source = work.path().join("fixture");
    fs::write(&source, b"x").unwrap();
    fs::create_dir_all(root.join("torrent/user")).unwrap();
    let path = root.join("torrent/user/owned/file.part");
    let bytes = build_torrent(
        BuildInput::Files {
            name: "torrent".into(),
            files: vec![TorrentFile {
                path: ["user", "owned", "file"].map(str::to_owned).to_vec(),
                source,
            }],
        },
        BuildOptions {
            metainfo: nt_metainfo::builder::BuildOptions {
                format: TorrentFormat::V1,
                ..Default::default()
            },
            ..Default::default()
        },
        &CancellationToken::default(),
        |_| {},
    )
    .unwrap()
    .torrent
    .into_bytes();
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };

    runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        let CommandOutcome::Added { id } = actor
            .command(Command::AddTorrent {
                root_name: None,
                path_mappings: Vec::new(),
                source: MetainfoSource::Bytes(bytes),
                incomplete_path: None,
                save_path: root.clone(),
                paused: false,
                preallocation: Some(Preallocation::Full),
                file_priorities: Vec::new(),
                labels: Vec::new(),
            })
            .await
            .unwrap()
        else {
            panic!("expected Added");
        };
        let handle = actor.entries[actor.find(id).unwrap()]
            .handle
            .clone()
            .unwrap();
        assert_preallocated(handle, std::slice::from_ref(&path), 1).await;
        let _gate = gate_removals(&mut actor);
        actor
            .command(Command::Remove {
                id,
                delete_files: true,
            })
            .await
            .unwrap();
        let saved = load_state(&state).unwrap();
        let owned = &saved.pending_deletes[0].roots[0].directories;
        assert_eq!(owned.len(), 1);
        assert_eq!(owned[0].0, Path::new("torrent/user/owned"));
        assert!(path.exists());
    });

    runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        settle_removals(&mut actor).await;
        actor.on_tick().await;
        assert!(!path.parent().unwrap().exists());
        assert!(root.join("torrent/user").is_dir());
        assert!(load_state(&state).unwrap().pending_deletes.is_empty());
        actor.stop().await;
    });
}

#[tokio::test]
async fn replay_keeps_a_pending_deletion_aliased_to_a_restored_owner() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    fs::create_dir(&root).unwrap();
    let payload = root.join("payload");
    let alias = root.join("alias");
    fs::write(&payload, b"x").unwrap();
    fs::hard_link(&payload, &alias).unwrap();
    let mut actor = offline_actor(state.clone()).await;
    let CommandOutcome::Added { id: owner } = add_paused(&mut actor, &root, torrent("payload", 1))
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    actor.stop().await;
    let mut saved = load_state(&state).unwrap();
    let record = stored_removal(&state, saved.next_id, &root, &torrent("alias", 2));
    saved.next_id += 1;
    saved.pending_deletes.push(record.clone());
    save_state(&state, &saved).unwrap();

    let mut actor = start_goals_actor(&state, None).await;
    let done = tokio::time::timeout(Duration::from_secs(5), actor.removals_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done.id, record.id);
    assert!(
        done.result
            .as_ref()
            .unwrap_err()
            .to_string()
            .contains("overlaps another torrent")
    );
    actor.on_removal_done(done);
    assert_eq!(load_state(&state).unwrap().pending_deletes, [record]);
    assert!(actor.entries[actor.find(owner).unwrap()].handle.is_none());
    assert_eq!(fs::read(payload).unwrap(), b"x");
    assert_eq!(fs::read(alias).unwrap(), b"x");
    // A different destination in the same root is still blocked by the broad
    // reservation, proving recovery did not narrow it before returning the error.
    assert_eq!(
        add_paused(&mut actor, &root, torrent("sibling", 3))
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::Busy
    );
    actor.stop().await;
}

#[tokio::test]
async fn paused_add_through_an_alias_is_busy_until_detached_cleanup() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    fs::create_dir(&root).unwrap();
    let payload = root.join("payload");
    let alias = root.join("alias");
    fs::write(&payload, b"x").unwrap();
    fs::hard_link(&payload, &alias).unwrap();
    let mut actor = offline_actor(state.clone()).await;
    let CommandOutcome::Added { id } = add_paused(&mut actor, &root, torrent("payload", 1))
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    let gate = gate_removals(&mut actor);
    assert_eq!(
        actor
            .command(Command::Remove {
                id,
                delete_files: true
            })
            .await
            .unwrap(),
        CommandOutcome::Accepted
    );
    assert_eq!(load_state(&state).unwrap().pending_deletes.len(), 1);
    let candidate = torrent("alias", 2);
    assert_eq!(
        add_paused(&mut actor, &root, candidate.clone())
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::Busy
    );
    gate.add_permits(1);
    settle_removals(&mut actor).await;
    assert!(!payload.exists());
    assert_eq!(fs::read(alias).unwrap(), b"x");
    assert!(add_paused(&mut actor, &root, candidate).await.is_ok());
    actor.stop().await;
}

#[tokio::test]
async fn remove_with_data_checks_the_extra_root_from_an_uncertain_move() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let owner_root = work.path().join("owner");
    let primary = work.path().join("primary");
    let extra = work.path().join("extra");
    fs::create_dir(&owner_root).unwrap();
    fs::create_dir(&primary).unwrap();
    fs::create_dir(&extra).unwrap();
    let payload = owner_root.join("payload");
    let alias = extra.join("alias");
    fs::write(&payload, b"x").unwrap();
    fs::hard_link(&payload, &alias).unwrap();
    let mut actor = offline_actor(state.clone()).await;
    assert!(
        add_paused(&mut actor, &owner_root, torrent("payload", 1))
            .await
            .is_ok()
    );
    let CommandOutcome::Added { id } = add_paused(&mut actor, &primary, torrent("alias", 2))
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    let extra = capture_output_root(&extra, None).await.unwrap();
    let index = actor.find(id).unwrap();
    actor.entries[index].interrupted_move_root = Some(extra);
    assert_eq!(
        actor
            .command(Command::Remove {
                id,
                delete_files: true,
            })
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::InvalidState
    );
    assert!(actor.find(id).is_some());
    assert!(load_state(&state).unwrap().pending_deletes.is_empty());
    settle_removals(&mut actor).await;
    assert_eq!(fs::read(payload).unwrap(), b"x");
    assert_eq!(fs::read(alias).unwrap(), b"x");
    actor.stop().await;
}

#[cfg(unix)]
#[tokio::test]
async fn remove_with_data_is_retryable_when_a_competing_root_has_no_startup_baseline() {
    use std::os::unix::fs::symlink;

    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let owner_root = work.path().join("owner");
    let candidate = work.path().join("candidate");
    fs::create_dir(&candidate).unwrap();
    let payload = candidate.join("payload");
    fs::write(&payload, b"x").unwrap();
    let mut actor = offline_actor(state.clone()).await;
    let CommandOutcome::Added { id: owner } =
        add_paused(&mut actor, &owner_root, torrent("other", 1))
            .await
            .unwrap()
    else {
        panic!("expected Added");
    };
    let CommandOutcome::Added { id } = add_paused(&mut actor, &candidate, torrent("payload", 2))
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    // External payload changes are supported only while stopped. Startup must
    // retain the competitor's reservation when its baseline cannot be observed.
    actor.stop().await;
    drop(actor);
    symlink(&candidate, &owner_root).unwrap();
    let mut actor = start_goals_actor(&state, None).await;
    assert!(actor.outputs.is_frozen(owner));
    let before = load_state(&state).unwrap();
    let remove = Command::Remove {
        id,
        delete_files: true,
    };
    assert_eq!(
        actor.command(remove.clone()).await.unwrap_err().code,
        CommandErrorCode::Busy
    );
    assert!(actor.find(id).is_some());
    assert_eq!(load_state(&state).unwrap(), before);
    assert_eq!(fs::read(&payload).unwrap(), b"x");
    actor.stop().await;
    drop(actor);
    fs::remove_file(owner_root).unwrap();
    let mut actor = start_goals_actor(&state, None).await;
    assert!(!actor.outputs.is_frozen(owner));
    assert_eq!(
        actor.command(remove).await.unwrap(),
        CommandOutcome::Accepted
    );
    settle_removals(&mut actor).await;
    assert!(!payload.exists());
    actor.stop().await;
}
