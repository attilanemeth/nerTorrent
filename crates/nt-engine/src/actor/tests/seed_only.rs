use super::*;

fn torrent(source: u8) -> Vec<u8> {
    let mut bytes =
        b"d4:infod6:lengthi4e4:name10:shared.bin12:piece lengthi16384e6:pieces20:".to_vec();
    bytes.extend(nt_hash::sha1(b"data").0);
    bytes.extend_from_slice(b"6:source1:");
    bytes.push(source);
    bytes.extend_from_slice(b"ee");
    bytes
}

fn add(source: u8, root: &Path) -> Command {
    Command::AddSeed {
        root_name: None,
        path_mappings: Vec::new(),
        source: MetainfoSource::Bytes(torrent(source)),
        save_path: root.to_path_buf(),
        paused: true,
        labels: vec!["archive".into()],
    }
}

async fn run(actor: &mut Actor, command: Command) -> CommandResult {
    let (tx, rx) = oneshot::channel();
    actor.handle(Msg::Command(command, tx)).await;
    await_command_reply(actor, rx).await
}

async fn verify(actor: &mut Actor, id: TorrentId) {
    actor.command(Command::Recheck { id }).await.unwrap();
    wait_verified(actor, id).await;
}

async fn wait_verified(actor: &Actor, id: TorrentId) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let entry = actor.entries.iter().find(|entry| entry.id == id).unwrap();
            let stats = entry.handle.as_ref().unwrap().stats();
            assert!(stats.error.is_none(), "{stats:?}");
            if stats.is_durable_complete()
                && stats.state != nt_session::TorrentState::Checking
                && stats.verification == nt_session::VerificationState::Idle
            {
                assert_eq!(stats.downloaded, 0);
                assert!(entry.paused);
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn paused_seed_restore_displays_checkpoint_without_starting_payload_io() {
    const PIECE: u32 = 16_384;
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    let built = data::build(&root, "seed", &Layout::uniform(1, 32_768), PIECE, 17).unwrap();
    let meta = Metainfo::from_bytes(&built.torrent).unwrap();
    let canonical = root.join(meta.storage_file_path(0).join("/"));
    let partial = nt_storage::partial_file_path(&canonical);
    let payload = fs::read(&canonical).unwrap();
    fs::rename(&canonical, &partial).unwrap();
    let mut actor = offline_actor_session(
        state.clone(),
        None,
        nt_session::SymlinkPolicy::Skip,
        Some(state.clone()),
    )
    .await;
    let CommandOutcome::Added { id } = actor
        .command(Command::AddSeed {
            source: MetainfoSource::Bytes(built.torrent),
            root_name: None,
            path_mappings: Vec::new(),
            save_path: root.clone(),
            paused: true,
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected add");
    };
    verify(&mut actor, id).await;
    let hash = actor.entries[0].meta.as_ref().unwrap().info_hash;
    actor.stop().await;
    drop(actor);
    let checkpoint = nt_resume::load_record(&state.join("resume"), hash)
        .unwrap()
        .unwrap();
    assert!(checkpoint.data.have.is_full());
    let mut saved = load_state(&state).unwrap();
    // Older versions erased these counters on every paused seed-only restore.
    saved.torrents[0].verified_bytes = 0;
    saved.torrents[0].selection = None;

    for (case, expected) in [
        ("complete", 32_768),
        ("incomplete", 16_384),
        ("old-skipped-selection", 32_768),
        ("needs-revalidation", 0),
        ("wrong-root", 0),
        ("missing-checkpoint", 0),
    ] {
        let mut record = checkpoint.clone();
        match case {
            "incomplete" => {
                record.data.have.clear(1);
            }
            "old-skipped-selection" => record.data.file_priorities.fill(0),
            "needs-revalidation" => record.data.needs_revalidation = true,
            "wrong-root" => record.data.save_path = work.path().join("different"),
            _ => {}
        }
        nt_resume::write_atomic(&state.join("resume"), hash, &record.encode().unwrap()).unwrap();
        if case == "missing-checkpoint" {
            nt_resume::remove(&state.join("resume"), hash).unwrap();
            // A stale library total must not fabricate a complete read-only checkpoint.
            saved.torrents[0].verified_bytes = 32_768;
        }
        save_state(&state, &saved).unwrap();
        let mut restored = Actor::start(
            state.clone(),
            SessionConfig {
                state_dir: Some(state.clone()),
                listen_addr: None,
                enable_trackers: false,
                enable_dht: false,
                enable_lsd: false,
                enable_portmap: false,
                ..Default::default()
            },
            100,
            Arc::new(Shared::default()),
        )
        .await
        .unwrap();
        assert!(restored.entries[0].handle.is_none(), "{case}");
        let row = &restored.shared.snapshot_with_status().0.torrents[&id].row;
        assert_eq!(row.state, nt_api::snapshot::TorrentState::Paused, "{case}");
        assert_eq!(row.verification, nt_api::snapshot::VerificationState::Idle);
        assert_eq!(row.verified_bytes, expected, "{case}");
        assert_eq!(row.wanted_verified_bytes, expected, "{case}");
        assert_eq!(row.wanted_bytes, 32_768, "{case}");
        assert_eq!(
            u64::from(row.pieces_have),
            expected / u64::from(PIECE),
            "{case}"
        );
        let table = restored
            .file_table(
                id,
                nt_session::FileTableRequest {
                    max_rows: 10,
                    max_bytes: 4096,
                    completed_bytes: true,
                    ..Default::default()
                },
            )
            .unwrap()
            .await
            .unwrap();
        assert_eq!(table.rows[0].completed_bytes, expected, "{case}");
        assert_eq!(table.rows[0].priority, nt_session::FilePriority::Normal);
        assert!(!canonical.exists(), "{case}");
        assert_eq!(fs::read(&partial).unwrap(), payload);
        if case == "complete" {
            run(&mut restored, Command::Resume { id }).await.unwrap();
            let mut handle = restored.entries[0].handle.as_ref().unwrap().clone();
            let stats = tokio::time::timeout(Duration::from_secs(10), handle.wait_active_seeding())
                .await
                .unwrap();
            assert_eq!(stats.pieces_rechecked, 0);
            assert_eq!(stats.pieces_resumed, 2);
            assert_eq!(stats.verified_bytes, 32_768);
            assert_eq!(stats.downloaded, 0);
            assert!(!canonical.exists());
            assert_eq!(fs::read(&partial).unwrap(), payload);
        }
        restored.stop().await;
    }
}

#[tokio::test]
async fn seed_only_convert_share_restart_and_remove_without_payload_changes() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    fs::create_dir(&root).unwrap();
    fs::write(root.join("shared.bin"), b"data").unwrap();
    let mut actor = offline_actor(state.clone()).await;
    let CommandOutcome::Added { id: first } = actor
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(torrent(b'a')),
            save_path: root.clone(),
            incomplete_path: None,
            paused: true,
            preallocation: Some(Preallocation::Full),
            file_priorities: Vec::new(),
            labels: vec!["archive".into()],
        })
        .await
        .unwrap()
    else {
        panic!("expected add");
    };
    assert!(actor.command(add(b'b', &root)).await.is_err());
    assert!(
        actor
            .command(Command::SetSeedOnly { id: first })
            .await
            .is_err()
    );
    assert!(!actor.entries[0].seed_only());
    // Conversion also drains a previously started session handle.
    verify(&mut actor, first).await;
    actor.entries[0].pending_remove = Some(PendingRemove::Publishing { actor_held: true });
    assert!(
        actor
            .command(Command::SetSeedOnly { id: first })
            .await
            .is_err()
    );
    assert!(!actor.entries[0].seed_only());
    actor.entries[0].pending_remove = None;
    actor.entries[0].magnet_selection = MagnetSelection::Awaiting;
    assert!(
        actor
            .command(Command::SetSeedOnly { id: first })
            .await
            .is_err()
    );
    actor.entries[0].magnet_selection = MagnetSelection::Default;
    actor
        .command(Command::SetFilePriority {
            id: first,
            file_index: FileIndex(0),
            priority: FilePriority::Skip,
        })
        .await
        .unwrap();
    assert!(
        actor
            .command(Command::SetSeedOnly { id: first })
            .await
            .is_err()
    );
    actor
        .command(Command::SetFilePriority {
            id: first,
            file_index: FileIndex(0),
            priority: FilePriority::Normal,
        })
        .await
        .unwrap();
    verify(&mut actor, first).await;
    let before = load_state(&state).unwrap().torrents[0].clone();
    actor
        .command(Command::SetSeedOnly { id: first })
        .await
        .unwrap();
    let converted = load_state(&state).unwrap().torrents[0].clone();
    assert_eq!(converted.id, before.id);
    assert_eq!(converted.labels, before.labels);
    assert_eq!(converted.totals.added_at, before.totals.added_at);
    assert!(matches!(converted.source, StoredSource::Seed { .. }));
    let CommandOutcome::Added { id: second } = actor.command(add(b'b', &root)).await.unwrap()
    else {
        panic!("expected add");
    };
    for id in [first, second] {
        verify(&mut actor, id).await;
        assert!(
            run(
                &mut actor,
                Command::Remove {
                    id,
                    delete_files: true
                }
            )
            .await
            .is_err()
        );
        assert!(
            run(
                &mut actor,
                Command::MoveStorage {
                    id,
                    save_path: work.path().join("moved")
                }
            )
            .await
            .is_err()
        );
    }
    assert!(!work.path().join("moved").exists());
    actor.stop().await;
    drop(actor);
    let saved = load_state(&state).unwrap();
    assert_eq!(saved.version, 4);
    let mut actor = Actor::start(
        state.clone(),
        SessionConfig {
            listen_addr: None,
            enable_trackers: false,
            enable_dht: false,
            enable_lsd: false,
            enable_portmap: false,
            ..Default::default()
        },
        100,
        Arc::new(Shared::default()),
    )
    .await
    .unwrap();
    assert!(actor.entries.iter().all(|entry| entry.verified_bytes == 0));
    for id in [first, second] {
        verify(&mut actor, id).await;
    }
    let export = work.path().join("export.torrent");
    actor.save_torrent(second, export.clone()).await.unwrap();
    assert_eq!(fs::read(export).unwrap(), torrent(b'b'));
    for id in [first, second] {
        actor
            .command(Command::Remove {
                id,
                delete_files: false,
            })
            .await
            .unwrap();
        settle_removals(&mut actor).await;
        assert_eq!(fs::read(root.join("shared.bin")).unwrap(), b"data");
    }
    actor.stop().await;
}

#[tokio::test]
async fn mapped_seed_conversion_waits_for_paused_recheck_and_survives_restart() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    let local = "nested/local.bin";
    let mappings = vec![("shared.bin".to_owned(), local.to_owned())];
    fs::create_dir_all(root.join("nested")).unwrap();
    fs::write(root.join(local), b"data").unwrap();
    let mut actor = offline_actor(state.clone()).await;
    let CommandOutcome::Added { id } = actor
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: mappings.clone(),
            source: MetainfoSource::Bytes(torrent(b'm')),
            save_path: root.clone(),
            incomplete_path: None,
            paused: true,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected add");
    };
    verify(&mut actor, id).await;
    let handle = actor.entries[0].handle.as_ref().unwrap().clone();
    let before = fs::read(state.join(crate::store::STATE_FILE)).unwrap();

    // Recheck drains on maintenance ticks. Freeze those ticks while keeping a task
    // runnable so Tokio cannot auto-advance its clock during command round trips.
    tokio::time::pause();
    let clock_hold = tokio::spawn(async {
        loop {
            tokio::task::yield_now().await;
        }
    });
    actor.command(Command::Recheck { id }).await.unwrap();
    let draining = handle.stats();
    assert_eq!(draining.state, nt_session::TorrentState::Paused);
    assert!(
        draining.is_durable_complete(),
        "the old verdict is still present"
    );
    assert_eq!(draining.verification, nt_session::VerificationState::Queued);
    let conversion = actor.command(Command::SetSeedOnly { id }).await;
    clock_hold.abort();
    tokio::time::resume();
    assert_eq!(conversion.unwrap_err().code, CommandErrorCode::InvalidState);
    assert!(!actor.entries[0].seed_only());
    assert!(
        actor.entries[0].handle.is_some(),
        "conversion must not stop the check"
    );
    assert_eq!(
        fs::read(state.join(crate::store::STATE_FILE)).unwrap(),
        before
    );

    wait_verified(&actor, id).await;
    actor.command(Command::SetSeedOnly { id }).await.unwrap();
    let stored = load_state(&state).unwrap();
    assert!(matches!(
        &stored.torrents[0].source,
        StoredSource::Seed { path_mappings, .. } if path_mappings == &mappings
    ));
    actor.stop().await;
    drop(actor);

    let mut actor = Actor::start(
        state,
        SessionConfig {
            listen_addr: None,
            enable_trackers: false,
            enable_dht: false,
            enable_lsd: false,
            enable_portmap: false,
            ..Default::default()
        },
        100,
        Arc::new(Shared::default()),
    )
    .await
    .unwrap();
    assert!(actor.entries[0].seed_only());
    assert_eq!(
        actor.entries[0]
            .meta
            .as_ref()
            .unwrap()
            .storage_file_path(0)
            .join("/"),
        local
    );
    verify(&mut actor, id).await;
    let exported = work.path().join("original.torrent");
    actor.save_torrent(id, exported.clone()).await.unwrap();
    assert_eq!(fs::read(exported).unwrap(), torrent(b'm'));
    assert_eq!(fs::read(root.join(local)).unwrap(), b"data");
    assert!(!root.join("shared.bin").exists());
    actor.stop().await;
}

#[tokio::test]
async fn seed_only_conversion_save_failure_keeps_exclusive_claim() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    fs::create_dir(&root).unwrap();
    fs::write(root.join("shared.bin"), b"data").unwrap();
    let mut actor = offline_actor(state.clone()).await;
    let CommandOutcome::Added { id } = actor
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(torrent(b'a')),
            save_path: root.clone(),
            incomplete_path: None,
            paused: true,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: vec![],
        })
        .await
        .unwrap()
    else {
        panic!("expected add");
    };
    verify(&mut actor, id).await;
    // Replacing the list with a directory deterministically prevents atomic publication.
    fs::remove_file(state.join(crate::store::STATE_FILE)).unwrap();
    fs::create_dir(state.join(crate::store::STATE_FILE)).unwrap();
    assert!(actor.command(Command::SetSeedOnly { id }).await.is_err());
    assert!(!actor.entries[0].seed_only());
    assert!(actor.command(add(b'b', &root)).await.is_err());
    assert_eq!(fs::read(root.join("shared.bin")).unwrap(), b"data");
    fs::remove_dir(state.join(crate::store::STATE_FILE)).unwrap();
    actor.stop().await;
}

#[tokio::test]
async fn seed_only_published_conversion_stays_read_only_when_rollback_fails() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    fs::create_dir(&root).unwrap();
    fs::write(root.join("shared.bin"), b"data").unwrap();
    let mut actor = offline_actor(state.clone()).await;
    let CommandOutcome::Added { id } = actor
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(torrent(b'a')),
            save_path: root.clone(),
            incomplete_path: None,
            paused: true,
            preallocation: None,
            file_priorities: vec![],
            labels: vec![],
        })
        .await
        .unwrap()
    else {
        panic!("expected add");
    };
    verify(&mut actor, id).await;
    actor.sync_state_dir = |_| Err(io::Error::other("injected sync failure"));
    actor.publish_state = |dir, state| {
        if matches!(state.torrents[0].source, StoredSource::File { .. }) {
            return Err(io::Error::other("injected rollback failure"));
        }
        publish_state(dir, state)
    };
    assert!(actor.command(Command::SetSeedOnly { id }).await.is_err());
    assert!(actor.entries[0].seed_only());
    assert!(matches!(
        load_state(&state).unwrap().torrents[0].source,
        StoredSource::Seed { .. }
    ));
    actor.sync_state_dir = sync_state_dir;
    actor.publish_state = publish_state;
    actor.command(add(b'b', &root)).await.unwrap();
    assert!(
        actor
            .command(Command::Remove {
                id,
                delete_files: true
            })
            .await
            .is_err()
    );
    actor.stop().await;
    assert_eq!(fs::read(root.join("shared.bin")).unwrap(), b"data");
}

#[tokio::test]
async fn seed_only_startup_rejects_conflicting_library_before_payload_io() {
    for seed_first in [false, true] {
        for missing_metadata in [false, true] {
            let work = tempfile::tempdir().unwrap();
            let state = work.path().join("state");
            let root = work.path().join("downloads");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("shared.bin"), b"x").unwrap(); // writer would extend this
            let mut actor = offline_actor(state.clone()).await;
            actor.command(add(b'a', &root)).await.unwrap();
            actor.command(add(b'b', &root)).await.unwrap();
            actor.stop().await;
            drop(actor);
            let mut stored = load_state(&state).unwrap();
            let writer = usize::from(seed_first);
            let seed = 1 - writer;
            let StoredSource::Seed {
                path,
                root_name,
                path_mappings,
            } = stored.torrents[writer].source.clone()
            else {
                panic!("expected seed");
            };
            stored.torrents[writer].source = StoredSource::File {
                path,
                root_name,
                path_mappings,
            };
            stored.torrents[writer].paused = false;
            stored.torrents[writer].preallocation = Some(Preallocation::Full);
            if missing_metadata {
                let StoredSource::Seed { path, .. } = &stored.torrents[seed].source else {
                    panic!("expected seed");
                };
                fs::remove_file(path).unwrap();
            }
            save_state(&state, &stored).unwrap();
            let saved = fs::read(state.join(crate::store::STATE_FILE)).unwrap();
            let result = Actor::start(
                state.clone(),
                SessionConfig {
                    listen_addr: None,
                    enable_trackers: false,
                    enable_dht: false,
                    enable_lsd: false,
                    enable_portmap: false,
                    ..Default::default()
                },
                100,
                Arc::new(Shared::default()),
            )
            .await;
            assert!(result.is_err());
            assert_eq!(fs::read(root.join("shared.bin")).unwrap(), b"x");
            assert_eq!(
                fs::read(state.join(crate::store::STATE_FILE)).unwrap(),
                saved
            );
        }
    }
}

#[tokio::test]
async fn seed_only_startup_allows_unrelated_deletion_and_rejects_overlap() {
    for (overlapping, same_root) in [(false, false), (false, true), (true, true)] {
        let work = tempfile::tempdir().unwrap();
        let state = work.path().join("state");
        let root = work.path().join("downloads");
        fs::create_dir(&root).unwrap();
        fs::write(root.join("shared.bin"), b"data").unwrap();
        let mut actor = offline_actor(state.clone()).await;
        actor.command(add(b'a', &root)).await.unwrap();
        actor.stop().await;
        drop(actor);
        let removal_root = if same_root {
            root.clone()
        } else {
            let path = work.path().join("other");
            fs::create_dir(&path).unwrap();
            fs::write(path.join("shared.bin"), b"data").unwrap();
            path
        };
        let mut bytes = torrent(b'z');
        if same_root && !overlapping {
            let start = bytes
                .windows(10)
                .position(|name| name == b"shared.bin")
                .unwrap();
            bytes[start..start + 10].copy_from_slice(b"delete.bin");
            fs::write(root.join("delete.bin"), b"data").unwrap();
        }
        let mut stored = load_state(&state).unwrap();
        stored.pending_deletes.push(super::removal::stored_removal(
            &state,
            99,
            &removal_root,
            &bytes,
        ));
        save_state(&state, &stored).unwrap();
        let result = Actor::start(
            state.clone(),
            SessionConfig {
                listen_addr: None,
                enable_trackers: false,
                enable_dht: false,
                enable_lsd: false,
                enable_portmap: false,
                ..Default::default()
            },
            100,
            Arc::new(Shared::default()),
        )
        .await;
        if overlapping {
            assert!(result.is_err());
        } else {
            let mut actor = result.unwrap();
            actor.stop().await;
        }
        assert_eq!(fs::read(root.join("shared.bin")).unwrap(), b"data");
    }
}
