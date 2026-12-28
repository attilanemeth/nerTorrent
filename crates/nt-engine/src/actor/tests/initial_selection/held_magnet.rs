use super::*;
use crate::actor::tests::content_warnings::{content_alerts, detail, media_torrent};
use crate::actor::tests::removal::torrent;
use crate::{RemovalSavePhase, SaveMatch};
use nt_api::snapshot::{ContentReason, ContentRisk};

#[tokio::test]
async fn policy_install_evaluates_a_restored_all_danger_magnet_once() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("download");
    let meta = Metainfo::from_bytes(&torrent("movie.mkv.exe", 42)).unwrap();
    cache_metadata(&state, &meta);
    let mut actor = start_goals_actor(&state, None).await;
    let CommandOutcome::Added { id } = actor
        .command_scoped(magnet_add(&meta, &root, true), None, true)
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    wait_for_metadata(&actor, id).await;
    actor.sample_entries();
    assert!(actor.entries[0].meta.is_some());
    actor.stop().await;

    let mut restored = start_goals_actor(&state, None).await;
    wait_for_metadata(&restored, id).await;
    restored.sample_entries();
    assert!(restored.entries[0].meta.is_some());
    let info_hash = meta.info_hash;
    restored.set_magnet_selection_policy(Some(Arc::new(move |meta| {
        assert_eq!(meta.info_hash, info_hash);
        None
    })));
    assert!(restored.auto_confirmation.ready.contains(&id));
    restored.on_tick().await;
    let result = restored.auto_confirmation.jobs.join_next().await.unwrap();
    assert_eq!(result.as_ref().unwrap(), &(id, None));
    restored.finish_auto_confirmation(result).await;

    for _ in 0..3 {
        restored.on_tick().await;
        assert!(restored.auto_confirmation.jobs.is_empty());
    }
    let row = &restored.shared.snapshot().torrents[&id].row;
    assert_eq!(row.content_risk, ContentRisk::Danger);
    assert!(row.awaiting_file_selection);
    assert!(!root.exists());
    restored.stop().await;
}

#[tokio::test]
async fn content_warning_appears_when_held_magnet_receives_metadata() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let meta = Metainfo::from_bytes(&media_torrent(&["exercise.js"])).unwrap();
    let mut actor = start_goals_actor(&state, None).await;
    let id = add(
        &mut actor,
        magnet_add(&meta, &work.path().join("download"), true),
    )
    .await;
    actor.publish_command_effects();
    assert_eq!(
        actor.shared.snapshot().torrents[&id].row.content_risk,
        ContentRisk::None
    );
    assert!(detail(&actor, id).await.content_warning.is_none());
    assert!(content_alerts(&mut actor).is_empty());

    // Let the session deliver verified metadata from its cache to a fresh handle
    // for the same engine entry. The normal observer sees the arrival without peers.
    let entry = &mut actor.entries[0];
    entry.stop().await;
    assert!(entry.meta.is_none());
    cache_metadata(&state, &meta);
    entry
        .start(&actor.session, Arc::clone(&actor.outputs), None)
        .await
        .unwrap();
    wait_for_metadata(&actor, id).await;
    actor.publish_command_effects();
    assert_eq!(
        actor.shared.snapshot().torrents[&id].row.content_risk,
        ContentRisk::Caution
    );
    let detail = detail(&actor, id).await;
    assert_eq!(detail.content_warning.unwrap().risk, ContentRisk::Caution);
    assert_eq!(detail.files[1].flag, Some(ContentReason::ScriptInMedia));
    assert_eq!(
        content_alerts(&mut actor),
        [Alert::SuspiciousContent {
            id,
            risk: ContentRisk::Caution
        }]
    );
    actor.publish_command_effects();
    assert!(content_alerts(&mut actor).is_empty());
    actor.stop().await;
}

#[tokio::test]
async fn paused_magnet_with_cached_metadata_warns_only_on_add() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let meta = Metainfo::from_bytes(&media_torrent(&["setup.exe"])).unwrap();
    let mut actor = start_goals_actor(&state, None).await;
    cache_metadata(&state, &meta);
    let mut command = magnet_add(&meta, &work.path().join("download"), false);
    if let Command::AddMagnet { paused, .. } = &mut command {
        *paused = true;
    }
    let id = add(&mut actor, command).await;
    actor.publish_command_effects();
    assert_eq!(
        content_alerts(&mut actor),
        [Alert::SuspiciousContent {
            id,
            risk: ContentRisk::Danger
        }]
    );
    assert_eq!(
        detail(&actor, id).await.content_warning.unwrap().risk,
        ContentRisk::Danger
    );
    assert!(actor.entries[0].handle.is_none());
    let content_size = Some(meta.content_length());
    assert_eq!(
        actor.shared.snapshot().torrents[&id].row.content_size,
        content_size
    );
    actor.stop().await;

    let mut restored = start_goals_actor(&state, None).await;
    assert_eq!(
        restored.shared.snapshot().torrents[&id].row.content_size,
        content_size
    );
    assert_eq!(
        restored.shared.snapshot().torrents[&id].row.content_risk,
        ContentRisk::Danger
    );
    let detail = detail(&restored, id).await;
    assert_eq!(detail.content_warning.unwrap().risk, ContentRisk::Danger);
    assert_eq!(
        detail.files[1].flag,
        Some(ContentReason::InstallerNextToMedia)
    );
    assert!(content_alerts(&mut restored).is_empty());
    restored.stop().await;
}

async fn held_metainfo_request(
    actor: &mut Actor,
    id: TorrentId,
) -> Result<Option<Arc<Metainfo>>, CommandError> {
    let (reply, result) = oneshot::channel();
    actor
        .handle_query(Query::HeldMagnetMetainfo(id, reply).into())
        .await;
    result.await.unwrap()
}

async fn large_held_magnet(work: &Path) -> (Actor, TorrentId, Metainfo) {
    let state = work.join("state");
    let root = work.join("download");
    let built = data::build(
        &work.join("source"),
        "selection",
        &Layout {
            sizes: vec![1; 121],
        },
        16 * 1024,
        8,
    )
    .unwrap();
    let meta = Metainfo::from_bytes(&built.torrent).unwrap();
    let mut actor = start_goals_actor(&state, None).await;
    cache_metadata(&state, &meta);
    let id = add(&mut actor, magnet_add(&meta, &root, true)).await;
    wait_for_metadata(&actor, id).await;
    actor.publish_command_effects();
    (actor, id, meta)
}

#[tokio::test]
async fn direct_detail_requires_paging_for_a_large_held_magnet() {
    let work = tempfile::tempdir().unwrap();
    let (mut actor, id, _) = large_held_magnet(work.path()).await;
    let include = nt_api::command::DetailParts {
        files: true,
        ..Default::default()
    };

    let (reply, result) = oneshot::channel();
    actor
        .handle_query(
            Query::DetailTables {
                id,
                include,
                max_files: usize::MAX,
                reply,
            }
            .into(),
        )
        .await;
    let (detail, count) = result.await.unwrap().unwrap();
    assert_eq!((detail.files.len(), count), (120, 121));
    let response = actor
        .command(Command::GetTorrentDetail { id, include })
        .await;
    match response {
        Ok(CommandOutcome::TorrentDetail(detail)) => {
            panic!(
                "direct detail silently returned {} file rows",
                detail.files.len()
            );
        }
        Err(error) => {
            assert_eq!(error.code, CommandErrorCode::InvalidState);
            assert!(error.message.contains("held_magnet_metainfo"));
        }
        Ok(other) => panic!("unexpected direct detail response: {other:?}"),
    }

    assert!(matches!(
        actor
            .command(Command::GetTorrentDetail { id, include: Default::default() })
            .await,
        Ok(CommandOutcome::TorrentDetail(detail)) if detail.files.is_empty()
    ));
    actor.stop().await;
}

#[tokio::test]
async fn held_magnet_preview_queries_run_during_removal_publication() {
    const WATCHDOG: Duration = Duration::from_secs(5);

    let work = tempfile::tempdir().unwrap();
    let (mut actor, id, meta) = large_held_magnet(work.path()).await;
    let CommandOutcome::Added { id: removed } =
        add_paused(&mut actor, &torrent("removed", 1), work.path())
            .await
            .unwrap()
    else {
        panic!("expected Added");
    };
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
        result = tokio::time::timeout(WATCHDOG, entered) => result.unwrap().unwrap(),
    }

    let shared = tokio::time::timeout(WATCHDOG, engine.held_magnet_metainfo(id))
        .await
        .expect("held metainfo remains readable during the save")
        .unwrap()
        .unwrap();
    assert_eq!(shared.info_hash, meta.info_hash);
    assert_eq!(shared.files.len(), 121);

    let include = nt_api::command::DetailParts {
        files: true,
        ..Default::default()
    };
    let (detail, count) = tokio::time::timeout(WATCHDOG, engine.detail_tables(id, include, 2))
        .await
        .expect("bounded detail remains readable during the save")
        .unwrap();
    assert_eq!((detail.files.len(), count), (2, 121));
    assert_eq!(detail.files[1].index, FileIndex(1));

    let error = tokio::time::timeout(
        WATCHDOG,
        engine.command(Command::GetTorrentDetail { id, include }),
    )
    .await
    .expect("full detail remains readable during the save")
    .unwrap_err();
    assert_eq!(error.code, CommandErrorCode::InvalidState);
    assert!(error.message.contains("held_magnet_metainfo"));
    assert!(!work.path().join("download").exists());

    release.send(Ok(())).unwrap();
    assert_eq!(
        tokio::time::timeout(WATCHDOG, remove)
            .await
            .unwrap()
            .unwrap(),
        CommandOutcome::Accepted
    );
    engine.shutdown().await;
    task.await.unwrap();
}

#[tokio::test]
async fn held_magnet_survives_restart_and_creates_only_selected_files_after_confirmation() {
    let work = tempfile::tempdir().unwrap();
    let source = work.path().join("source");
    let bytes = payload(&source);
    let meta = Metainfo::from_bytes(&bytes).unwrap();
    let hash = meta.info_hash.wire_id();
    let state = work.path().join("state");
    let root = work.path().join("download");
    let start = || {
        offline_actor_session(
            state.clone(),
            None,
            nt_session::SymlinkPolicy::Skip,
            Some(state.clone()),
        )
    };
    let mut actor = start().await;
    let CommandOutcome::Added { id } = actor
        .command(Command::AddMagnet {
            uri: format!("magnet:?xt=urn:btih:{hash}&so=1"),
            incomplete_path: None,
            save_path: root.clone(),
            paused: true,
            preallocation: Some(Preallocation::Full),
            select_files_before_download: true,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    actor.publish_command_effects();
    assert!(
        actor.shared.snapshot().torrents[&id]
            .row
            .awaiting_file_selection
    );
    assert_eq!(
        actor.running_handle(0).unwrap().stats().state,
        nt_session::TorrentState::FetchingMetadata
    );
    assert!(
        held_metainfo_request(&mut actor, id)
            .await
            .unwrap()
            .is_none()
    );
    let unknown = held_metainfo_request(&mut actor, TorrentId(u64::MAX))
        .await
        .unwrap_err();
    assert_eq!(unknown.code, CommandErrorCode::NotFound);
    let error = actor
        .command(Command::ConfirmFileSelection {
            id,
            files: priorities(),
            paused: false,
        })
        .await
        .unwrap_err();
    assert_eq!(error.code, CommandErrorCode::InvalidState);
    actor.stop().await;
    assert!(!root.exists());

    // Restart while the magnet still has no metadata. It must resume discovery
    // even though Start paused was selected for the eventual payload.
    let mut actor = start().await;
    restore(&mut actor, &state).await;
    assert!(actor.running_handle(0).unwrap().metainfo().is_none());
    actor.publish_command_effects();
    assert!(
        actor.shared.snapshot().torrents[&id]
            .row
            .awaiting_file_selection
    );
    actor.stop().await;

    let resume = state.join("resume");
    fs::create_dir_all(&resume).unwrap();
    fs::write(resume.join(format!("{hash}.info")), meta.raw_info()).unwrap();
    let mut actor = start().await;
    restore(&mut actor, &state).await;
    let mut handle = actor.running_handle(0).unwrap().clone();
    tokio::time::timeout(Duration::from_secs(5), handle.wait_metadata())
        .await
        .unwrap()
        .unwrap();
    actor.publish_command_effects();
    let snapshot = actor.shared.snapshot();
    let row = &snapshot.torrents[&id].row;
    assert!(row.awaiting_file_selection);
    assert_eq!(row.pieces_total, 0);
    assert!(actor.entries[0].detail(false).has_metadata);
    let first = held_metainfo_request(&mut actor, id)
        .await
        .unwrap()
        .unwrap();
    let continued = held_metainfo_request(&mut actor, id)
        .await
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(&first, &continued));
    assert!(Arc::ptr_eq(&first, &handle.metainfo().unwrap()));
    assert_eq!(first.info_hash, meta.info_hash);
    assert!(!root.exists());
    let CommandOutcome::TorrentDetail(detail) = actor
        .command(Command::GetTorrentDetail {
            id,
            include: nt_api::command::DetailParts {
                files: true,
                ..Default::default()
            },
        })
        .await
        .unwrap()
    else {
        panic!("expected torrent detail");
    };
    assert_eq!(detail.files.len(), 3);
    assert!(
        detail
            .files
            .iter()
            .all(|f| f.priority == FilePriority::Normal)
    );
    assert!(!root.exists());
    for command in [Command::Resume { id }, Command::Recheck { id }] {
        assert_eq!(
            actor.command(command).await.unwrap_err().code,
            CommandErrorCode::InvalidState
        );
    }

    let mut invalid = priorities();
    invalid.push((FileIndex(3), FilePriority::Low));
    assert_eq!(
        actor
            .command(Command::ConfirmFileSelection {
                id,
                files: invalid,
                paused: false
            })
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::InvalidInput
    );
    assert!(!root.exists());

    // Supply existing wanted data only after proving the hold did no payload I/O.
    fs::create_dir_all(file(&root, 0).parent().unwrap()).unwrap();
    fs::copy(file(&source, 0), file(&root, 0)).unwrap();
    let worker = claim_worker(&actor);
    actor
        .command(Command::ConfirmFileSelection {
            id,
            files: priorities(),
            paused: true,
        })
        .await
        .unwrap();
    assert_claim_worker(worker);
    actor.publish_command_effects();
    let resolved = held_metainfo_request(&mut actor, id).await.unwrap_err();
    assert_eq!(resolved.code, CommandErrorCode::InvalidState);
    assert!(resolved.message.contains("file selection"));
    assert!(
        !actor.shared.snapshot().torrents[&id]
            .row
            .awaiting_file_selection
    );
    assert_eq!(
        actor
            .command(Command::CancelFileSelection { id })
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::InvalidState
    );

    tokio::time::timeout(Duration::from_secs(5), async {
        while handle.stats().pieces_total == 0 {
            assert!(handle.changed().await);
        }
    })
    .await
    .expect("the confirmed paused magnet installs its storage");
    assert_eq!(handle.stats().state, nt_session::TorrentState::Paused);
    assert_eq!(handle.stats().pieces_rechecked, 0);
    actor.command(Command::Resume { id }).await.unwrap();
    assert_wanted_complete(&actor, &root).await;
    assert_eq!(
        load_state(&state).unwrap().torrents[0].file_priorities,
        priorities()
    );
    actor.stop().await;
}

#[tokio::test]
async fn restoring_held_magnet_with_cached_metadata_does_not_claim_output_paths() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("download");
    let meta = Metainfo::from_bytes(&payload(&work.path().join("magnet-source"))).unwrap();
    let hash = meta.info_hash.wire_id();
    let other = data::build(
        &work.path().join("file-source"),
        "selection",
        &Layout {
            sizes: vec![16 * 1024, 32 * 1024, 0],
        },
        16 * 1024,
        8,
    )
    .unwrap();

    let mut actor = start_goals_actor(&state, None).await;
    actor
        .command(Command::AddMagnet {
            uri: format!("magnet:?xt=urn:btih:{hash}"),
            incomplete_path: None,
            save_path: root.clone(),
            paused: true,
            preallocation: None,
            select_files_before_download: true,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap();
    actor.stop().await;
    drop(actor);

    let resume = state.join("resume");
    fs::create_dir_all(&resume).unwrap();
    fs::write(resume.join(format!("{hash}.info")), meta.raw_info()).unwrap();
    let mut stored = load_state(&state).unwrap();
    stored.seed_time_migrated = false;
    save_state(&state, &stored).unwrap();

    let mut actor = start_goals_actor(&state, None).await;
    let mut handle = actor.running_handle(0).unwrap().clone();
    tokio::time::timeout(Duration::from_secs(5), handle.wait_metadata())
        .await
        .unwrap()
        .unwrap();
    assert!(actor.entries[0].awaiting_file_selection());
    assert!(!root.exists());
    actor
        .command(add_torrent(other.torrent, &root, true))
        .await
        .expect("a held magnet must leave overlapping paths available until confirmation");
    actor.stop().await;
}

#[tokio::test]
async fn held_magnet_can_be_cancelled_without_deleting_existing_payload() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("download");
    let hash = Metainfo::from_bytes(&payload(&root))
        .unwrap()
        .info_hash
        .wire_id();
    let state = work.path().join("state");
    let mut actor = offline_actor(state.clone()).await;
    let CommandOutcome::Added { id } = actor
        .command(Command::AddMagnet {
            uri: format!("magnet:?xt=urn:btih:{hash}"),
            incomplete_path: None,
            save_path: root.clone(),
            paused: false,
            preallocation: Some(Preallocation::Full),
            select_files_before_download: true,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    actor
        .command(Command::CancelFileSelection { id })
        .await
        .unwrap();
    settle_removals(&mut actor).await;
    let removed = held_metainfo_request(&mut actor, id).await.unwrap_err();
    assert_eq!(removed.code, CommandErrorCode::NotFound);
    assert!(load_state(&state).unwrap().torrents.is_empty());
    assert!(file(&root, 0).exists());
    actor.stop().await;
}

#[tokio::test]
async fn confirming_before_metadata_restores_all_files_instead_of_the_magnet_so_list() {
    let work = tempfile::tempdir().unwrap();
    let meta = Metainfo::from_bytes(&payload(&work.path().join("source"))).unwrap();
    let hash = meta.info_hash.wire_id();
    let state = work.path().join("state");
    let root = work.path().join("download");
    let start = || {
        offline_actor_session(
            state.clone(),
            None,
            nt_session::SymlinkPolicy::Skip,
            Some(state.clone()),
        )
    };
    let mut actor = start().await;
    let CommandOutcome::Added { id } = actor
        .command(Command::AddMagnet {
            uri: format!("magnet:?xt=urn:btih:{hash}&so=0"),
            incomplete_path: None,
            save_path: root.clone(),
            paused: false,
            preallocation: Some(Preallocation::Full),
            select_files_before_download: true,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    actor
        .command(Command::ConfirmFileSelection {
            id,
            files: Vec::new(),
            paused: true,
        })
        .await
        .unwrap();
    actor.stop().await;
    assert!(!root.exists());

    let resume = state.join("resume");
    fs::create_dir_all(&resume).unwrap();
    fs::write(resume.join(format!("{hash}.info")), meta.raw_info()).unwrap();
    let mut actor = start().await;
    restore(&mut actor, &state).await;
    actor.publish_command_effects();
    let snapshot = actor.shared.snapshot();
    let row = &snapshot.torrents[&id].row;
    assert!(!row.awaiting_file_selection);
    assert_eq!(row.state, nt_api::snapshot::TorrentState::Paused);
    assert!(actor.entries[0].handle.is_none());
    assert!(!root.exists());

    actor.command(Command::Resume { id }).await.unwrap();
    let stats = wait_for_check(&actor).await;
    assert_eq!(stats.state, nt_session::TorrentState::Downloading);
    assert_eq!(stats.wanted_bytes, 48 * 1024);
    assert_eq!(
        fs::metadata(nt_storage::partial_file_path(&file(&root, 1)))
            .unwrap()
            .len(),
        32 * 1024
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        while !file(&root, 2).exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("verified empty file publication finishes");
    assert_eq!(fs::metadata(file(&root, 2)).unwrap().len(), 0);
    actor.stop().await;
}

fn cache_metadata(state: &Path, meta: &Metainfo) {
    let dir = state.join("resume");
    fs::create_dir_all(&dir).unwrap();
    fs::write(
        dir.join(format!("{}.info", meta.info_hash.wire_id())),
        meta.raw_info(),
    )
    .unwrap();
}

fn magnet_add(meta: &Metainfo, root: &Path, held: bool) -> Command {
    Command::AddMagnet {
        uri: format!("magnet:?xt=urn:btih:{}", meta.info_hash.wire_id()),
        incomplete_path: None,
        save_path: root.to_path_buf(),
        paused: held,
        preallocation: Some(Preallocation::Full),
        select_files_before_download: held,
        file_priorities: Vec::new(),
        labels: Vec::new(),
    }
}

async fn add(actor: &mut Actor, command: Command) -> TorrentId {
    let CommandOutcome::Added { id } = actor.command(command).await.unwrap() else {
        panic!("expected Added");
    };
    id
}

async fn wait_for_metadata(actor: &Actor, id: TorrentId) -> nt_session::TorrentHandle {
    let mut handle = actor
        .running_handle(actor.find(id).unwrap())
        .unwrap()
        .clone();
    tokio::time::timeout(Duration::from_secs(5), handle.wait_metadata())
        .await
        .unwrap()
        .unwrap();
    handle
}

fn fail_sync(_: &Path) -> io::Result<()> {
    Err(io::Error::other("injected directory sync failure"))
}

#[tokio::test]
async fn move_storage_before_the_initial_check_of_a_restarted_paused_torrent() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let source = work.path().join("source");
    let destination = work.path().join("destination");
    let meta = Metainfo::from_bytes(&payload(&source)).unwrap();
    let wanted = fs::read(file(&source, 0)).unwrap();

    let mut actor = start_goals_actor(&state, None).await;
    cache_metadata(&state, &meta);
    let id = add(&mut actor, magnet_add(&meta, &source, true)).await;
    wait_for_metadata(&actor, id).await;
    actor
        .command(Command::ConfirmFileSelection {
            id,
            files: priorities(),
            paused: true,
        })
        .await
        .unwrap();
    actor.stop().await;
    drop(actor);

    let mut actor = start_goals_actor(&state, None).await;
    let mut handle = actor.started_handle(actor.find(id).unwrap()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while handle.stats().pieces_total == 0 {
            assert!(handle.changed().await);
        }
    })
    .await
    .expect("the restarted paused torrent binds cached metadata");
    let before = handle.stats();
    assert_eq!(before.state, nt_session::TorrentState::Paused);
    assert_eq!(before.pieces_rechecked, 0);
    assert_eq!(before.pieces_have, 0);

    let (reply, result) = oneshot::channel();
    actor
        .handle(Msg::Command(
            Command::MoveStorage {
                id,
                save_path: destination.clone(),
            },
            reply,
        ))
        .await;
    assert_eq!(
        await_command_reply(&mut actor, result).await.unwrap(),
        CommandOutcome::Accepted
    );
    let moved = handle.stats();
    assert_eq!(moved.state, nt_session::TorrentState::Paused);
    assert_eq!(moved.pieces_rechecked, 0);
    assert_eq!(moved.pieces_have, 0);
    assert!(!file(&source, 0).exists());
    assert_eq!(fs::read(file(&destination, 0)).unwrap(), wanted);

    actor.command(Command::Resume { id }).await.unwrap();
    assert_wanted_complete(&actor, &destination).await;
    actor.stop().await;
}

#[tokio::test]
async fn held_add_requires_a_durable_list_save() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("download");
    let meta = Metainfo::from_bytes(&payload(&work.path().join("source"))).unwrap();
    let mut actor = start_goals_actor(&state, None).await;
    cache_metadata(&state, &meta);
    let command = magnet_add(&meta, &root, true);
    actor.sync_state_dir = fail_sync;
    let error = actor.command(command.clone()).await.unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Io);
    assert!(actor.entries.is_empty());
    assert!(load_state(&state).unwrap().torrents.is_empty());

    actor.sync_state_dir = sync_state_dir;
    let id = add(&mut actor, command).await;
    assert!(actor.entries[0].awaiting_file_selection());
    wait_for_metadata(&actor, id).await;
    assert!(!root.exists());
    actor.stop().await;
}

#[tokio::test]
async fn confirmation_requires_a_durable_list_save() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("download");
    let meta = Metainfo::from_bytes(&payload(&work.path().join("source"))).unwrap();
    let mut actor = start_goals_actor(&state, None).await;
    cache_metadata(&state, &meta);
    let id = add(&mut actor, magnet_add(&meta, &root, true)).await;
    let handle = wait_for_metadata(&actor, id).await;
    let confirm = Command::ConfirmFileSelection {
        id,
        files: priorities(),
        paused: false,
    };
    actor.sync_state_dir = fail_sync;
    let error = actor.command(confirm.clone()).await.unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Io);
    assert!(actor.entries[0].awaiting_file_selection());
    assert_eq!(
        load_state(&state).unwrap().torrents[0].magnet_selection,
        MagnetSelection::Awaiting
    );
    assert!(actor.outputs.layout(id).is_none());
    assert_eq!(handle.stats().pieces_total, 0);
    assert!(!root.exists());

    actor.sync_state_dir = sync_state_dir;
    actor.command(confirm).await.unwrap();
    assert!(!actor.entries[0].awaiting_file_selection());
    assert_eq!(wait_for_check(&actor).await.wanted_bytes, 16 * 1024);
    actor.stop().await;
}

#[tokio::test]
async fn confirmation_keeps_published_selection_if_republish_fails_twice() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("download");
    let meta = Metainfo::from_bytes(&payload(&root)).unwrap();
    let mut actor = start_goals_actor(&state, None).await;
    cache_metadata(&state, &meta);
    let id = add(&mut actor, magnet_add(&meta, &root, true)).await;
    wait_for_metadata(&actor, id).await;

    actor.sync_state_dir = fail_sync;
    actor.publish_state = |dir, state| {
        if state.torrents[0].magnet_selection == MagnetSelection::Awaiting {
            return Err(io::Error::other("injected rollback publication failure"));
        }
        publish_state(dir, state)
    };
    let (reply, result) = oneshot::channel();
    actor
        .handle(Msg::Command(
            Command::ConfirmFileSelection {
                id,
                files: priorities(),
                paused: false,
            },
            reply,
        ))
        .await;
    let error = result.await.unwrap().unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Io);
    assert!(error.message.contains("cannot republish"), "{error:?}");
    let saved = load_state(&state).unwrap().torrents.remove(0);
    assert_eq!(saved.magnet_selection, MagnetSelection::Confirmed);
    assert_eq!(saved.file_priorities, priorities());
    assert!(!saved.paused);
    let entry = &actor.entries[0];
    assert_eq!(entry.magnet_selection, saved.magnet_selection);
    assert_eq!(entry.file_priorities, saved.file_priorities);
    assert_eq!(entry.paused, saved.paused);
    assert!(
        !actor.shared.snapshot().torrents[&id]
            .row
            .awaiting_file_selection
    );
    assert!(actor.outputs.layout(id).is_some());
    assert!(actor.list_dirty);
    assert_wanted_complete(&actor, &root).await;

    actor.sync_state_dir = sync_state_dir;
    actor.on_tick().await;
    assert!(!actor.list_dirty);
    let retried = load_state(&state).unwrap().torrents.remove(0);
    assert_eq!(retried.magnet_selection, saved.magnet_selection);
    assert_eq!(retried.file_priorities, saved.file_priorities);
    assert_eq!(retried.paused, saved.paused);
    actor.stop().await;
}

async fn confirmed_paused_magnet(
    state: &Path,
    root: &Path,
) -> (Actor, TorrentId, nt_session::TorrentHandle, Metainfo) {
    let meta = Metainfo::from_bytes(&payload(root)).unwrap();
    let mut actor = start_goals_actor(state, None).await;
    cache_metadata(state, &meta);
    let id = add(&mut actor, magnet_add(&meta, root, true)).await;
    let mut handle = wait_for_metadata(&actor, id).await;
    actor
        .command(Command::ConfirmFileSelection {
            id,
            files: priorities(),
            paused: true,
        })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while handle.stats().pieces_total == 0 {
            assert!(handle.changed().await);
        }
    })
    .await
    .unwrap();
    assert_eq!(handle.stats().state, nt_session::TorrentState::Paused);
    assert_eq!(handle.stats().pieces_rechecked, 0);
    (actor, id, handle, meta)
}

#[tokio::test]
async fn confirmed_start_paused_magnet_can_move_and_then_remove_its_payload() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("download");
    let dst = work.path().join("moved");
    let (mut actor, id, handle, _) = confirmed_paused_magnet(&state, &root).await;
    let (reply, result) = oneshot::channel();
    actor
        .handle(Msg::Command(
            Command::MoveStorage {
                id,
                save_path: dst.clone(),
            },
            reply,
        ))
        .await;
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(5),
            await_command_reply(&mut actor, result)
        )
        .await
        .expect("the move must settle before the initial check")
        .unwrap(),
        CommandOutcome::Accepted
    );
    assert!(!file(&root, 0).exists());
    assert!(file(&dst, 0).exists());
    assert_eq!(handle.stats().state, nt_session::TorrentState::Paused);
    assert_eq!(handle.stats().pieces_rechecked, 0);
    assert_eq!(load_state(&state).unwrap().torrents[0].save_path, dst);

    actor
        .command(Command::Remove {
            id,
            delete_files: true,
        })
        .await
        .unwrap();
    actor.stop().await;
    assert!(!file(&dst, 0).exists());
    assert!(load_state(&state).unwrap().torrents.is_empty());
}

#[tokio::test]
async fn deferred_move_reports_a_failed_resume_invalidation() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("download");
    let dst = work.path().join("moved");
    let (mut actor, id, handle, _) = confirmed_paused_magnet(&state, &root).await;
    actor.publish_state = |dir, proposed| {
        if proposed.torrents[0].interrupted_move.is_some() {
            // The pre-move intent journal: the staged move has not drained the binding yet.
            return publish_state(dir, proposed);
        }
        let StoredSource::Magnet { uri } = &proposed.torrents[0].source else {
            panic!("expected a magnet");
        };
        let hash = nt_metainfo::Magnet::parse(uri).unwrap().info_hash.wire_id();
        let lock = dir.join("resume").join(format!("v1-{hash}.resume.lock"));
        // The staged move drained the initial binding write. Fail the next resume write.
        fs::remove_file(&lock)?;
        fs::create_dir(lock)?;
        publish_state(dir, proposed)
    };
    let (reply, result) = oneshot::channel();
    actor
        .handle(Msg::Command(
            Command::MoveStorage {
                id,
                save_path: dst.clone(),
            },
            reply,
        ))
        .await;
    let error = tokio::time::timeout(
        Duration::from_secs(5),
        await_command_reply(&mut actor, result),
    )
    .await
    .expect("the move must settle before the initial check")
    .unwrap_err();
    actor.publish_state = publish_state;
    assert_eq!(error.code, CommandErrorCode::Io);
    assert!(
        error.message.contains("invalidate the resume record"),
        "{error:?}"
    );
    assert!(!file(&root, 0).exists());
    assert!(file(&dst, 0).exists());
    assert_eq!(load_state(&state).unwrap().torrents[0].save_path, dst);
    assert_eq!(handle.stats().state, nt_session::TorrentState::Paused);
    assert_eq!(handle.stats().pieces_rechecked, 0);
    actor.stop().await;
}

fn overlapping_metainfo(root: &Path) -> Metainfo {
    let existing = data::build(
        root,
        "selection",
        &Layout {
            sizes: vec![16 * 1024, 32 * 1024, 0],
        },
        16 * 1024,
        8,
    )
    .unwrap();
    Metainfo::from_bytes(&existing.torrent).unwrap()
}

#[tokio::test]
async fn rejected_output_claim_keeps_the_existing_magnet_runnable_after_restart() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("download");
    let candidate = Metainfo::from_bytes(&payload(&work.path().join("candidate"))).unwrap();
    let existing = overlapping_metainfo(&root);
    let mut actor = start_goals_actor(&state, None).await;
    cache_metadata(&state, &candidate);
    cache_metadata(&state, &existing);
    let candidate_id = add(&mut actor, magnet_add(&candidate, &root, true)).await;
    wait_for_metadata(&actor, candidate_id).await;
    let existing_id = add(&mut actor, magnet_add(&existing, &root, false)).await;
    let mut existing_handle = wait_for_metadata(&actor, existing_id).await;
    assert!(
        tokio::time::timeout(
            Duration::from_secs(10),
            existing_handle.wait_active_seeding()
        )
        .await
        .unwrap()
        .is_durable_complete()
    );

    let error = actor
        .command(Command::ConfirmFileSelection {
            id: candidate_id,
            files: priorities(),
            paused: false,
        })
        .await
        .unwrap_err();
    assert_eq!(error.code, CommandErrorCode::InvalidState);
    drop(existing_handle);
    actor.stop().await;
    drop(actor);

    let mut actor = start_goals_actor(&state, None).await;
    assert!(actor.entries[0].awaiting_file_selection());
    assert!(actor.outputs.layout(candidate_id).is_none());
    let mut existing_handle = wait_for_metadata(&actor, existing_id).await;
    assert!(
        tokio::time::timeout(
            Duration::from_secs(10),
            existing_handle.wait_active_seeding()
        )
        .await
        .unwrap()
        .is_durable_complete()
    );
    actor.stop().await;
}

#[tokio::test]
async fn early_confirmation_cannot_restore_an_unchecked_claim() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("download");
    let candidate = Metainfo::from_bytes(&payload(&work.path().join("candidate"))).unwrap();
    let existing = overlapping_metainfo(&root);
    let mut actor = start_goals_actor(&state, None).await;
    let candidate_id = add(&mut actor, magnet_add(&candidate, &root, true)).await;
    actor
        .command(Command::ConfirmFileSelection {
            id: candidate_id,
            files: Vec::new(),
            paused: false,
        })
        .await
        .unwrap();
    cache_metadata(&state, &existing);
    let existing_id = add(&mut actor, magnet_add(&existing, &root, false)).await;
    wait_for_metadata(&actor, existing_id).await;
    actor.stop().await;
    drop(actor);
    cache_metadata(&state, &candidate);

    let mut actor = start_goals_actor(&state, None).await;
    assert!(actor.outputs.layout(candidate_id).is_none());
    assert_eq!(
        wait_for_check(&actor).await.state,
        nt_session::TorrentState::Error
    );
    let mut existing_handle = wait_for_metadata(&actor, existing_id).await;
    assert!(
        tokio::time::timeout(
            Duration::from_secs(10),
            existing_handle.wait_active_seeding()
        )
        .await
        .unwrap()
        .is_durable_complete()
    );
    actor.stop().await;
}

#[tokio::test]
async fn edits_while_start_paused_survive_shutdown_before_the_first_check() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("download");
    let meta = Metainfo::from_bytes(&payload(&root)).unwrap();
    let mut actor = start_goals_actor(&state, None).await;
    cache_metadata(&state, &meta);

    let id = add(&mut actor, magnet_add(&meta, &root, true)).await;
    let mut handle = wait_for_metadata(&actor, id).await;
    actor
        .command(Command::ConfirmFileSelection {
            id,
            files: Vec::new(),
            paused: true,
        })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while handle.stats().pieces_total == 0 {
            assert!(handle.changed().await);
        }
    })
    .await
    .unwrap();
    assert_eq!(handle.stats().pieces_rechecked, 0);
    actor
        .command(Command::SetFilePriorities {
            id,
            files: priorities(),
        })
        .await
        .unwrap();
    assert_eq!(handle.stats().pieces_rechecked, 0);
    actor.stop().await;
    drop(actor);

    let mut actor = start_goals_actor(&state, None).await;
    assert_eq!(actor.entries[0].sample().wanted_bytes, 16 * 1024);
    actor.command(Command::Resume { id }).await.unwrap();
    assert_wanted_complete(&actor, &root).await;
    actor.stop().await;
}

#[tokio::test]
async fn a_stale_checkpoint_cannot_override_the_confirmed_selection_after_restart() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("download");
    let bytes = payload(&root);
    let meta = Metainfo::from_bytes(&bytes).unwrap();

    // Leave a checkpoint from a previous add of the same metainfo and save path.
    let mut older = offline_actor_session(
        work.path().join("old-library"),
        None,
        nt_session::SymlinkPolicy::Skip,
        Some(state.clone()),
    )
    .await;
    let mut old_add = add_torrent(bytes, &root, false);
    if let Command::AddTorrent {
        preallocation,
        file_priorities,
        ..
    } = &mut old_add
    {
        *preallocation = Some(Preallocation::None);
        file_priorities[1].1 = FilePriority::High;
    }
    add(&mut older, old_add).await;
    wait_for_check(&older).await;
    older.stop().await;
    drop(older);
    assert!(!file(&root, 1).exists());

    let mut actor = start_goals_actor(&state, None).await;
    let saved = actor
        .session
        .stopped_selection(&meta, &root, &[], &[])
        .unwrap();
    assert_eq!(saved.file_priorities[1], nt_session::FilePriority::High);
    cache_metadata(&state, &meta);
    let id = add(&mut actor, magnet_add(&meta, &root, true)).await;
    wait_for_metadata(&actor, id).await;
    actor
        .command(Command::ConfirmFileSelection {
            id,
            files: priorities(),
            paused: true,
        })
        .await
        .unwrap();
    // Stop only the session. The confirmed library entry is already durable.
    actor.session.shutdown().await;
    drop(actor);

    let mut actor = start_goals_actor(&state, None).await;
    let offline_wanted = actor.entries[0].sample().wanted_bytes;
    actor.command(Command::Resume { id }).await.unwrap();
    assert_wanted_complete(&actor, &root).await;
    assert_eq!(offline_wanted, 16 * 1024);
    actor.stop().await;
}
