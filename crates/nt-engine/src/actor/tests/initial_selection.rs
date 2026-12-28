use super::*;

mod held_magnet;

fn payload(root: &Path) -> Vec<u8> {
    let built = data::build(
        root,
        "selection",
        &Layout {
            sizes: vec![16 * 1024, 32 * 1024, 0],
        },
        16 * 1024,
        7,
    )
    .unwrap();
    // Only the first file is already on disk. Full preallocation must leave both skipped
    // paths absent, including the empty file that preparation would ordinarily create.
    for index in 1..=2 {
        fs::remove_file(file(root, index)).unwrap();
    }
    built.torrent
}

fn file(root: &Path, index: usize) -> PathBuf {
    let [dir, name] = Layout::path(index);
    root.join("selection").join(dir).join(name)
}

fn priorities() -> Vec<(FileIndex, FilePriority)> {
    vec![
        (FileIndex(0), FilePriority::High),
        (FileIndex(1), FilePriority::Skip),
        (FileIndex(2), FilePriority::Skip),
    ]
}

fn add_torrent(torrent: Vec<u8>, root: &Path, paused: bool) -> Command {
    Command::AddTorrent {
        root_name: None,
        path_mappings: Vec::new(),
        source: MetainfoSource::Bytes(torrent),
        incomplete_path: None,
        save_path: root.to_path_buf(),
        paused,
        preallocation: Some(Preallocation::Full),
        file_priorities: priorities(),
        labels: Vec::new(),
    }
}

async fn wait_for_check(actor: &Actor) -> nt_session::TorrentStats {
    let handle = actor.running_handle(0).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let stats = handle.stats();
            if !matches!(
                stats.state,
                nt_session::TorrentState::Checking | nt_session::TorrentState::FetchingMetadata
            ) {
                return stats;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("initial check finishes")
}

async fn assert_wanted_complete(actor: &Actor, root: &Path) {
    let stats = wait_for_check(actor).await;
    assert_eq!(stats.state, nt_session::TorrentState::Finished, "{stats:?}");
    assert_eq!(stats.pieces_remaining, 0);
    assert!(!file(root, 1).exists());
    assert!(!file(root, 2).exists());
    let mut handle = actor.running_handle(0).unwrap().clone();
    let done = tokio::time::timeout(Duration::from_secs(10), handle.wait_complete())
        .await
        .unwrap();
    assert!(done.is_durable_finished());
}

async fn restore(actor: &mut Actor, state: &Path) {
    for entry in load_state(state).unwrap().torrents {
        actor.restore(entry, false).await.unwrap();
    }
    actor.outputs.initialize_index().unwrap();
    actor.start_restored(0).await;
}

#[tokio::test]
async fn initial_selection_precedes_check_and_full_preallocation() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("download");
    let bytes = payload(&root);
    let mut actor = offline_actor(work.path().join("state")).await;
    actor
        .command(add_torrent(bytes, &root, false))
        .await
        .unwrap();
    assert_wanted_complete(&actor, &root).await;
    actor.stop().await;
}

#[cfg(unix)]
#[test]
fn paused_selection_and_removal_replay_use_the_persisted_output_root() {
    use std::os::unix::fs::symlink;

    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let original = work.path().join("original/download");
    let replacement = work.path().join("replacement/download");
    let alias = work.path().join("alias");
    let bytes = payload(&original);
    let replacement_file = file(&replacement, 0);
    fs::create_dir_all(replacement_file.parent().unwrap()).unwrap();
    fs::write(&replacement_file, b"keep").unwrap();
    symlink(original.parent().unwrap(), &alias).unwrap();

    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let id = runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        let CommandOutcome::Added { id } = actor
            .command(add_torrent(bytes, &alias.join("download"), false))
            .await
            .unwrap()
        else {
            panic!("expected Added");
        };
        assert_wanted_complete(&actor, &original).await;
        actor
            .command(Command::SetFilePriority {
                id,
                file_index: FileIndex(0),
                priority: FilePriority::Low,
            })
            .await
            .unwrap();
        actor.command(Command::Pause { id }).await.unwrap();
        actor.stop().await;
        id
    });

    // Require restoration from the checkpoint rather than the library's progress summary.
    let mut stored = load_state(&state).unwrap();
    stored.torrents[0].verified_bytes = 0;
    stored.torrents[0].selection = None;
    save_state(&state, &stored).unwrap();
    fs::remove_file(&alias).unwrap();
    symlink(replacement.parent().unwrap(), &alias).unwrap();

    runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        assert!(actor.entries[0].handle.is_none());
        let sample = actor.entries[0].sample();
        assert_eq!(sample.wanted_bytes, 16 * 1024);
        assert_eq!(sample.wanted_verified_bytes, 16 * 1024);
        let (detail, _) = actor
            .torrent_detail(
                id,
                nt_api::command::DetailParts {
                    files: true,
                    ..Default::default()
                },
                usize::MAX,
            )
            .await
            .unwrap();
        assert_eq!(
            detail.files.iter().map(|f| f.priority).collect::<Vec<_>>(),
            [FilePriority::Low, FilePriority::Skip, FilePriority::Skip],
        );

        let _gate = gate_removals(&mut actor);
        actor
            .command(Command::Remove {
                id,
                delete_files: true,
            })
            .await
            .unwrap();
        let saved = load_state(&state).unwrap();
        assert_eq!(saved.pending_deletes.len(), 1);
        assert_eq!(
            saved.pending_deletes[0].roots[0].path,
            original.canonicalize().unwrap()
        );
        assert!(file(&original, 0).is_file());
    });

    runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        settle_removals(&mut actor).await;
        actor.on_tick().await;
        assert!(load_state(&state).unwrap().pending_deletes.is_empty());
        assert!(!file(&original, 0).exists());
        assert_eq!(fs::read(replacement_file).unwrap(), b"keep");
        actor.stop().await;
    });
}

#[tokio::test]
async fn legacy_seed_stop_migrates_with_the_saved_file_selection() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("download");
    let bytes = payload(&root);
    let mut actor = start_goals_actor(&state, None).await;
    let CommandOutcome::Added { id } = actor
        .command(add_torrent(bytes, &root, false))
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    assert_wanted_complete(&actor, &root).await;
    actor
        .command(Command::SetFilePriority {
            id,
            file_index: FileIndex(0),
            priority: FilePriority::Low,
        })
        .await
        .unwrap();
    actor.command(Command::Pause { id }).await.unwrap();
    actor.stop().await;

    let mut stored = load_state(&state).unwrap();
    let entry = &mut stored.torrents[0];
    entry.seeding_goal_reached = Some(true);
    entry.totals.active_secs = 75;
    entry.totals.seeding_secs = 60;
    entry.verified_bytes = 0;
    entry.selection = None;
    stored.seed_time_migrated = false;
    stored.seeding_goals = Some(SeedingGoals {
        seed_time_secs: Some(60),
        ..SeedingGoals::default()
    });
    save_state(&state, &stored).unwrap();

    let mut actor = start_goals_actor(&state, None).await;
    let entry = &actor.entries[0];
    assert_eq!(entry.totals.transfer_seconds(), (15, 61));
    let sample = entry.sample();
    assert_eq!(sample.wanted_bytes, 16 * 1024);
    assert_eq!(sample.wanted_verified_bytes, sample.wanted_bytes);
    let (detail, _) = actor
        .torrent_detail(
            id,
            nt_api::command::DetailParts {
                files: true,
                ..Default::default()
            },
            usize::MAX,
        )
        .await
        .unwrap();
    assert_eq!(detail.files[0].priority, FilePriority::Low);

    actor
        .command(Command::SetSeedingGoals {
            id,
            goals: SeedingGoals::default(),
        })
        .await
        .unwrap();
    actor.command(Command::Resume { id }).await.unwrap();
    let mut handle = actor.running_handle(0).unwrap().clone();
    let active = tokio::time::timeout(Duration::from_secs(10), handle.wait_active_seeding())
        .await
        .unwrap();
    assert_eq!(active.state, nt_session::TorrentState::Finished);
    assert!(active.seeding_secs >= 61);

    actor.command(Command::Recheck { id }).await.unwrap();
    let rechecked = wait_for_check(&actor).await;
    assert_eq!(rechecked.state, nt_session::TorrentState::Finished);
    assert_eq!(rechecked.pieces_rechecked, rechecked.pieces_total);
    assert_eq!(rechecked.pieces_resumed, 0);
    assert!(rechecked.seeding_secs >= active.seeding_secs);
    actor.stop().await;
}

#[tokio::test]
async fn initial_check_hashes_shared_boundary_but_omits_skipped_only_pieces() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("download");
    let built = data::build(
        &root,
        "selection",
        &Layout {
            sizes: vec![20_000, 48_000, 0],
        },
        16 * 1024,
        7,
    )
    .unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let CommandOutcome::Added { id } = actor
        .command(add_torrent(built.torrent, &root, false))
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    let initial = wait_for_check(&actor).await;
    assert_eq!(initial.state, nt_session::TorrentState::Finished);
    assert_eq!(initial.pieces_rechecked, 2);
    assert_eq!(initial.pieces_have, 2);

    actor.command(Command::Recheck { id }).await.unwrap();
    let rechecked = wait_for_check(&actor).await;
    assert_eq!(rechecked.state, nt_session::TorrentState::Seeding);
    assert_eq!(rechecked.pieces_rechecked, rechecked.pieces_total);
    actor.stop().await;
}

#[tokio::test]
async fn initial_selection_downloads_wanted_file_without_creating_shared_boundary_file() {
    let work = tempfile::tempdir().unwrap();
    let seed_root = work.path().join("seed");
    let root = work.path().join("download");
    let built = data::build(
        &seed_root,
        "selection",
        &Layout {
            sizes: vec![20_000, 48_000, 0],
        },
        16 * 1024,
        7,
    )
    .unwrap();
    let seed = Session::new(SessionConfig {
        listen_addr: Some(std::net::SocketAddr::from(([127, 0, 0, 1], 0))),
        utp: UtpPolicy::Disabled,
        enable_trackers: false,
        enable_dht: false,
        enable_lsd: false,
        enable_portmap: false,
        ..SessionConfig::default()
    })
    .await
    .unwrap();
    let mut seeder = seed
        .add_torrent_async(Metainfo::from_bytes(&built.torrent).unwrap(), &seed_root)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), seeder.wait_active_seeding())
        .await
        .unwrap();

    let mut actor = offline_actor(work.path().join("state")).await;
    actor
        .command(add_torrent(built.torrent, &root, false))
        .await
        .unwrap();
    let mut handle = actor.running_handle(0).unwrap().clone();
    handle.add_peers(vec![seed.local_addr().unwrap()]).await;
    let done = tokio::time::timeout(Duration::from_secs(30), handle.wait_complete())
        .await
        .unwrap();
    assert_eq!(done.state, nt_session::TorrentState::Finished, "{done:?}");
    assert_eq!(
        fs::read(file(&root, 0)).unwrap(),
        fs::read(file(&seed_root, 0)).unwrap()
    );
    assert!(!file(&root, 1).exists());
    assert!(!file(&root, 2).exists());
    actor.stop().await;
    seed.shutdown().await;
}

#[tokio::test]
async fn paused_add_selection_survives_restart_before_first_checkpoint() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("download");
    let bytes = payload(&root);
    let state = work.path().join("state");
    let mut actor = offline_actor_session(
        state.clone(),
        None,
        nt_session::SymlinkPolicy::Skip,
        Some(state.clone()),
    )
    .await;
    let CommandOutcome::Added { id } = actor
        .command(add_torrent(bytes, &root, true))
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    assert_eq!(
        load_state(&state).unwrap().torrents[0].file_priorities,
        priorities()
    );
    assert!(actor.entries[0].handle.is_none());
    actor.stop().await;
    assert!(!state.join("resume").exists());

    let mut restarted = offline_actor_session(
        state.clone(),
        None,
        nt_session::SymlinkPolicy::Skip,
        Some(state.clone()),
    )
    .await;
    restore(&mut restarted, &state).await;
    let sample = restarted.entries[0].sample();
    assert_eq!(sample.wanted_bytes, 16 * 1024);
    assert_eq!(sample.wanted_verified_bytes, 0);
    let (detail, _) = restarted
        .torrent_detail(
            id,
            nt_api::command::DetailParts {
                files: true,
                ..Default::default()
            },
            usize::MAX,
        )
        .await
        .unwrap();
    assert_eq!(
        detail
            .files
            .iter()
            .map(|f| (f.index, f.priority))
            .collect::<Vec<_>>(),
        priorities(),
    );
    restarted.command(Command::Resume { id }).await.unwrap();
    assert_wanted_complete(&restarted, &root).await;
    // Once a checkpoint exists, the live edit takes precedence over the add-time value.
    restarted
        .command(Command::SetFilePriority {
            id,
            file_index: FileIndex(0),
            priority: FilePriority::Low,
        })
        .await
        .unwrap();
    restarted.stop().await;

    let mut checkpointed = offline_actor_session(
        state.clone(),
        None,
        nt_session::SymlinkPolicy::Skip,
        Some(state.clone()),
    )
    .await;
    restore(&mut checkpointed, &state).await;
    assert_wanted_complete(&checkpointed, &root).await;
    let (detail, _) = checkpointed
        .torrent_detail(
            id,
            nt_api::command::DetailParts {
                files: true,
                ..Default::default()
            },
            usize::MAX,
        )
        .await
        .unwrap();
    assert_eq!(detail.files[0].priority, FilePriority::Low);
    checkpointed.stop().await;
}

#[tokio::test]
async fn paused_detail_uses_the_edited_checkpoint_after_restart() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("download");
    let state = work.path().join("state");
    let mut actor = offline_actor_session(
        state.clone(),
        None,
        nt_session::SymlinkPolicy::Skip,
        Some(state.clone()),
    )
    .await;
    let CommandOutcome::Added { id } = actor
        .command(add_torrent(payload(&root), &root, false))
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    assert_wanted_complete(&actor, &root).await;
    actor
        .command(Command::SetFilePriority {
            id,
            file_index: FileIndex(0),
            priority: FilePriority::Low,
        })
        .await
        .unwrap();
    actor.command(Command::Pause { id }).await.unwrap();
    actor.stop().await;

    let mut restarted = offline_actor_session(
        state.clone(),
        None,
        nt_session::SymlinkPolicy::Skip,
        Some(state.clone()),
    )
    .await;
    restore(&mut restarted, &state).await;
    assert!(restarted.entries[0].handle.is_none());
    let (detail, _) = restarted
        .torrent_detail(
            id,
            nt_api::command::DetailParts {
                files: true,
                ..Default::default()
            },
            usize::MAX,
        )
        .await
        .unwrap();
    assert_eq!(detail.files[0].priority, FilePriority::Low);
    assert_eq!(detail.files[1].priority, FilePriority::Skip);
    restarted.stop().await;
}

#[tokio::test]
async fn initial_selection_rejects_an_invalid_index_even_when_added_paused() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("download");
    let bytes = payload(&root);
    let state = work.path().join("state");
    let mut actor = offline_actor(state.clone()).await;
    for paused in [true, false] {
        let mut command = add_torrent(bytes.clone(), &root, paused);
        if let Command::AddTorrent {
            file_priorities, ..
        } = &mut command
        {
            file_priorities.push((FileIndex(3), FilePriority::Skip));
        }
        let error = actor.command(command).await.unwrap_err();
        assert_eq!(error.code, CommandErrorCode::InvalidInput);
        assert!(actor.entries.is_empty());
        assert!(!state.join("torrents").exists());
    }
    actor.stop().await;
}

#[tokio::test]
async fn magnet_selection_survives_restart_before_metadata_and_overrides_so() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("download");
    let meta = Metainfo::from_bytes(&payload(&root)).unwrap();
    let hash = meta.info_hash.wire_id();
    let state = work.path().join("state");
    let mut actor = offline_actor_session(
        state.clone(),
        None,
        nt_session::SymlinkPolicy::Skip,
        Some(state.clone()),
    )
    .await;
    actor
        .command(Command::AddMagnet {
            uri: format!("magnet:?xt=urn:btih:{hash}&so=1"),
            incomplete_path: None,
            save_path: root.clone(),
            paused: false,
            preallocation: Some(Preallocation::Full),
            // The last file remains skipped by so= alone.
            select_files_before_download: false,
            file_priorities: priorities()[..2].to_vec(),
            labels: Vec::new(),
        })
        .await
        .unwrap();
    assert_eq!(
        actor.running_handle(0).unwrap().stats().state,
        nt_session::TorrentState::FetchingMetadata
    );
    assert_eq!(
        load_state(&state).unwrap().torrents[0].file_priorities,
        &priorities()[..2]
    );
    actor.stop().await;

    let resume = state.join("resume");
    fs::create_dir_all(&resume).unwrap();
    fs::write(resume.join(format!("{hash}.info")), meta.raw_info()).unwrap();
    let mut restarted = offline_actor_session(
        state.clone(),
        None,
        nt_session::SymlinkPolicy::Skip,
        Some(state.clone()),
    )
    .await;
    restore(&mut restarted, &state).await;
    assert_wanted_complete(&restarted, &root).await;
    restarted.stop().await;
}

#[tokio::test]
async fn invalid_magnet_priority_reports_invalid_input_when_metadata_becomes_known() {
    let work = tempfile::tempdir().unwrap();
    let meta = Metainfo::from_bytes(&payload(work.path())).unwrap();
    let hash = meta.info_hash.wire_id();
    let root = work.path().join("download");
    let state = work.path().join("state");
    let add = Command::AddMagnet {
        uri: format!("magnet:?xt=urn:btih:{hash}"),
        incomplete_path: None,
        save_path: root.clone(),
        paused: false,
        preallocation: Some(Preallocation::Full),
        select_files_before_download: false,
        file_priorities: vec![(FileIndex(3), FilePriority::Skip)],
        labels: Vec::new(),
    };
    let mut actor = offline_actor_session(
        state.clone(),
        None,
        nt_session::SymlinkPolicy::Skip,
        Some(state.clone()),
    )
    .await;
    let CommandOutcome::Added { id } = actor.command(add.clone()).await.unwrap() else {
        panic!("expected Added before the metadata is known");
    };
    actor.stop().await;

    let resume = state.join("resume");
    fs::create_dir_all(&resume).unwrap();
    fs::write(resume.join(format!("{hash}.info")), meta.raw_info()).unwrap();
    let mut restarted = offline_actor_session(
        state.clone(),
        None,
        nt_session::SymlinkPolicy::Skip,
        Some(state.clone()),
    )
    .await;
    assert_eq!(
        restarted.command(add).await.unwrap_err().code,
        CommandErrorCode::InvalidInput
    );
    restore(&mut restarted, &state).await;
    let stats = wait_for_check(&restarted).await;
    assert_eq!(stats.state, nt_session::TorrentState::Error);
    assert_eq!(stats.invalid_file_index, Some(3));
    restarted.sample_entries();
    assert!(
        std::iter::from_fn(|| restarted.alerts.pop()).any(|alert| alert
            == Alert::TorrentError {
                id,
                code: CommandErrorCode::InvalidInput,
            })
    );
    assert!(!root.exists());
    restarted.stop().await;
}

#[cfg(unix)]
#[tokio::test]
async fn initial_selection_skips_enabled_symlinks() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("download");
    let content = root.join("shared");
    fs::create_dir_all(content.join("data")).unwrap();
    fs::write(content.join("data/payload"), b"data").unwrap();
    let torrent = link_torrent();
    let meta = Metainfo::from_bytes(&torrent).unwrap();
    let link_index = meta.files.iter().position(|f| f.is_symlink()).unwrap();
    let mut actor = offline_actor_config(
        work.path().join("state"),
        None,
        nt_session::SymlinkPolicy::Create,
    )
    .await;
    let CommandOutcome::Added { id } = actor
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(torrent),
            incomplete_path: None,
            save_path: root,
            paused: false,
            preallocation: None,
            file_priorities: vec![(FileIndex(link_index as u64), FilePriority::Skip)],
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    let counts = wait_for_symlink_counts(&mut actor, id).await;
    assert_eq!(counts.skipped, 1);
    assert!(!content.join("alias").exists());
    actor
        .command(Command::SetFilePriority {
            id,
            file_index: FileIndex(link_index as u64),
            priority: FilePriority::Normal,
        })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !fs::symlink_metadata(content.join("alias/link")).is_ok_and(|m| m.is_symlink()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("unskipping creates the link");
    actor.stop().await;
}
