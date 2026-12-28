use super::*;

const PAYLOAD: &[u8] = b"existing verified payload";

fn fixture(root: &Path) -> Vec<u8> {
    fs::create_dir_all(root).unwrap();
    let path = root.join("wire.bin");
    fs::write(&path, PAYLOAD).unwrap();
    let bytes = build_torrent(
        BuildInput::Path(path.clone()),
        BuildOptions::default(),
        &CancellationToken::default(),
        |_| {},
    )
    .unwrap()
    .torrent
    .bytes()
    .to_vec();
    fs::rename(path, root.join("local.bin.part")).unwrap();
    bytes
}

fn add(bytes: Vec<u8>, root: &Path) -> Command {
    Command::AddTorrent {
        source: MetainfoSource::Bytes(bytes),
        root_name: None,
        path_mappings: vec![("wire.bin".into(), "local.bin".into())],
        save_path: root.to_owned(),
        incomplete_path: None,
        paused: true,
        preallocation: Some(Preallocation::Full),
        file_priorities: Vec::new(),
        labels: Vec::new(),
    }
}

async fn add_id(actor: &mut Actor, command: Command) -> TorrentId {
    let CommandOutcome::Added { id } = actor.command(command).await.unwrap() else {
        panic!("expected Added");
    };
    id
}

async fn recheck(
    actor: &mut Actor,
    id: TorrentId,
    expected_verified_bytes: u64,
) -> nt_session::TorrentStats {
    actor.command(Command::Recheck { id }).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let entry = &actor.entries[actor.find(id).unwrap()];
            let stats = entry.handle.as_ref().unwrap().stats();
            assert!(stats.error.is_none(), "{stats:?}");
            // Paused masks the checking state, and pieces_rechecked counts
            // submissions. Require the fixture's actual verification result;
            // complete fixtures also wait for durable publication.
            if stats.pieces_rechecked == stats.pieces_total
                && stats.verified_bytes == expected_verified_bytes
                && (expected_verified_bytes != stats.total_bytes || stats.durable)
            {
                assert!(entry.paused);
                assert_eq!(stats.downloaded, 0);
                return stats;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("paused verification reaches the expected result")
}

#[tokio::test]
async fn paused_mapped_partial_recovery_requires_verification_before_publication() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("download");
    let state = work.path().join("state");
    let bytes = fixture(&root);
    let original = Metainfo::from_bytes(&bytes).unwrap();
    let mut actor = offline_actor(state.clone()).await;
    let id = add_id(&mut actor, add(bytes, &root)).await;
    assert!(!root.join("local.bin").exists());
    actor.stop().await;
    drop(actor);

    let mut actor = offline_actor(state.clone()).await;
    actor
        .restore(load_state(&state).unwrap().torrents.remove(0), false)
        .await
        .unwrap();
    actor.outputs.initialize_index().unwrap();
    actor.start_restored(0).await;
    assert!(actor.entries[0].handle.is_none());
    assert!(!root.join("local.bin").exists());
    let stats = recheck(&mut actor, id, PAYLOAD.len() as u64).await;
    assert_eq!(stats.verified_bytes, PAYLOAD.len() as u64);
    assert!(stats.is_durable_complete());
    assert_eq!(fs::read(root.join("local.bin")).unwrap(), PAYLOAD);
    assert!(!root.join("local.bin.part").exists());
    let meta = actor.entries[0].meta.as_ref().unwrap();
    assert_eq!(meta.info_hash, original.info_hash);
    assert_eq!(meta.raw_info(), original.raw_info());
    assert_eq!(actor.entries[0].detail(true).files[0].path, "local.bin");
    actor.stop().await;
}

#[tokio::test]
async fn incomplete_partial_moves_with_suffix_and_removes_only_the_selected_payload() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("download");
    let destination = work.path().join("moved");
    let bytes = fixture(&root);
    // Keep the declared length so full preallocation cannot change the
    // comparison bytes while the move drains the unfinished check.
    let mut damaged = PAYLOAD.to_vec();
    damaged[0] ^= 1;
    fs::write(root.join("local.bin.part"), &damaged).unwrap();
    let mut actor = offline_actor(work.path().join("state")).await;
    let id = add_id(&mut actor, add(bytes, &root)).await;
    assert_eq!(recheck(&mut actor, id, 0).await.verified_bytes, 0);
    assert!(!root.join("local.bin").exists());
    let before = fs::read(root.join("local.bin.part")).unwrap();
    let (tx, rx) = oneshot::channel();
    actor
        .handle(Msg::Command(
            Command::MoveStorage {
                id,
                save_path: destination.clone(),
            },
            tx,
        ))
        .await;
    await_command_reply(&mut actor, rx).await.unwrap();
    assert_eq!(
        fs::read(destination.join("local.bin.part")).unwrap(),
        before
    );
    assert!(!destination.join("local.bin").exists());
    assert!(!root.join("local.bin.part").exists());
    fs::write(destination.join("unrelated"), b"keep").unwrap();
    actor
        .command(Command::Remove {
            id,
            delete_files: true,
        })
        .await
        .unwrap();
    settle_removals(&mut actor).await;
    assert!(!destination.join("local.bin.part").exists());
    assert_eq!(fs::read(destination.join("unrelated")).unwrap(), b"keep");
    actor.stop().await;
}

#[tokio::test]
async fn live_partial_removal_uses_logical_mapping_across_v1_v2_and_hybrid_padding() {
    for format in [TorrentFormat::V1, TorrentFormat::V2, TorrentFormat::Hybrid] {
        let work = tempfile::tempdir().unwrap();
        let root = work.path().join("download");
        let payload = root.join("payload");
        fs::create_dir_all(&payload).unwrap();
        for name in ["first", "second"] {
            fs::write(payload.join(name), vec![7; 20_000]).unwrap();
        }
        let bytes = build_torrent(
            BuildInput::Path(payload.clone()),
            BuildOptions {
                metainfo: nt_metainfo::builder::BuildOptions {
                    format,
                    ..Default::default()
                },
                ..Default::default()
            },
            &CancellationToken::default(),
            |_| {},
        )
        .unwrap()
        .torrent
        .bytes()
        .to_vec();
        for name in ["first", "second"] {
            fs::remove_file(payload.join(name)).unwrap();
            fs::write(payload.join(format!("{name}.part")), vec![0; 20_000]).unwrap();
        }
        fs::write(payload.join("unrelated"), b"keep").unwrap();
        let mut actor = offline_actor(work.path().join("state")).await;
        let id = add_id(
            &mut actor,
            Command::AddTorrent {
                source: MetainfoSource::Bytes(bytes),
                root_name: None,
                path_mappings: Vec::new(),
                save_path: root,
                incomplete_path: None,
                paused: true,
                preallocation: None,
                file_priorities: Vec::new(),
                labels: Vec::new(),
            },
        )
        .await;
        recheck(&mut actor, id, 0).await;
        for name in ["first", "second"] {
            assert!(!payload.join(name).exists(), "{format:?}");
            assert!(payload.join(format!("{name}.part")).exists(), "{format:?}");
        }
        actor
            .command(Command::Remove {
                id,
                delete_files: true,
            })
            .await
            .unwrap();
        settle_removals(&mut actor).await;
        for name in ["first", "second"] {
            assert!(!payload.join(format!("{name}.part")).exists(), "{format:?}");
        }
        assert_eq!(fs::read(payload.join("unrelated")).unwrap(), b"keep");
        actor.stop().await;
    }
}

#[tokio::test]
async fn read_only_seed_verifies_partial_without_renaming_it() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("download");
    let bytes = fixture(&root);
    let mut actor = offline_actor(work.path().join("state")).await;
    let id = add_id(
        &mut actor,
        Command::AddSeed {
            source: MetainfoSource::Bytes(bytes),
            root_name: None,
            path_mappings: vec![("wire.bin".into(), "local.bin".into())],
            save_path: root.clone(),
            paused: true,
            labels: Vec::new(),
        },
    )
    .await;
    assert_eq!(
        recheck(&mut actor, id, PAYLOAD.len() as u64)
            .await
            .verified_bytes,
        PAYLOAD.len() as u64
    );
    assert_eq!(fs::read(root.join("local.bin.part")).unwrap(), PAYLOAD);
    assert!(!root.join("local.bin").exists());
    actor.stop().await;
}

#[tokio::test]
async fn paused_restart_retains_verified_partial_progress_and_offline_file_table() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("download");
    let state = work.path().join("state");
    let built = data::build(&root, "progress", &Layout::uniform(1, 32_768), 16_384, 19).unwrap();
    let hash = Metainfo::from_bytes(&built.torrent).unwrap().info_hash;
    let [dir, name] = Layout::path(0);
    let canonical = root.join("progress").join(dir).join(name);
    let partial = nt_storage::partial_file_path(&canonical);
    let mut payload = fs::read(&canonical).unwrap();
    payload[16_384..].fill(0);
    fs::remove_file(&canonical).unwrap();
    fs::write(&partial, &payload).unwrap();
    let start = || {
        offline_actor_session(
            state.clone(),
            None,
            nt_session::SymlinkPolicy::Skip,
            Some(state.clone()),
        )
    };
    let mut actor = start().await;
    let id = add_id(
        &mut actor,
        Command::AddTorrent {
            source: MetainfoSource::Bytes(built.torrent),
            root_name: None,
            path_mappings: Vec::new(),
            save_path: root.clone(),
            incomplete_path: None,
            paused: true,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        },
    )
    .await;
    assert_eq!(recheck(&mut actor, id, 16_384).await.verified_bytes, 16_384);
    assert!(!canonical.exists());
    // The failed piece may still have a callback pending when the good piece
    // becomes visible. A fresh, validated checkpoint is written only after the
    // check settles; do not let shutdown cancel the scan before that point.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if nt_resume::load(&state.join("resume"), hash)
                .unwrap()
                .is_some_and(|checkpoint| {
                    !checkpoint.needs_revalidation && checkpoint.have.count_ones() == 1
                })
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("settled partial check is checkpointed");
    actor.stop().await;
    drop(actor);

    let checkpoint = nt_resume::load(&state.join("resume"), hash)
        .unwrap()
        .unwrap();
    assert_eq!(checkpoint.have.count_ones(), 1);
    assert!(!checkpoint.needs_revalidation);
    assert_eq!(checkpoint.save_path, root.canonicalize().unwrap());
    let mut actor = start().await;
    actor
        .restore(load_state(&state).unwrap().torrents.remove(0), false)
        .await
        .unwrap();
    actor.outputs.initialize_index().unwrap();
    actor.start_restored(0).await;
    assert!(actor.entries[0].handle.is_none());
    assert_eq!(actor.entries[0].verified_bytes, 16_384);
    assert!(actor.entries[0].offline_files.is_some());
    let table = actor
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
    assert_eq!(table.rows[0].completed_bytes, 16_384);
    assert_eq!(fs::read(&partial).unwrap(), payload);
    assert!(!canonical.exists());
    actor.stop().await;
}

#[tokio::test]
async fn ambiguous_offline_removal_preserves_both_names() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("download");
    let bytes = fixture(&root);
    let mut actor = offline_actor(work.path().join("state")).await;
    let id = add_id(&mut actor, add(bytes, &root)).await;
    fs::write(root.join("local.bin"), b"unrelated canonical").unwrap();
    assert!(
        actor
            .command(Command::Remove {
                id,
                delete_files: true
            })
            .await
            .is_err()
    );
    assert_eq!(fs::read(root.join("local.bin.part")).unwrap(), PAYLOAD);
    assert_eq!(
        fs::read(root.join("local.bin")).unwrap(),
        b"unrelated canonical"
    );
    actor.stop().await;
}

#[tokio::test]
async fn live_removal_preserves_a_partial_file_that_appeared_after_binding() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("download");
    let bytes = fixture(&root);
    fs::remove_file(root.join("local.bin.part")).unwrap();
    let mut command = add(bytes, &root);
    if let Command::AddTorrent { preallocation, .. } = &mut command {
        *preallocation = Some(Preallocation::None);
    }
    let mut actor = offline_actor(work.path().join("state")).await;
    let id = add_id(&mut actor, command).await;
    assert_eq!(recheck(&mut actor, id, 0).await.verified_bytes, 0);
    assert!(!root.join("local.bin.part").exists());
    fs::write(root.join("local.bin.part"), b"new unrelated file").unwrap();
    assert!(
        actor
            .command(Command::Remove {
                id,
                delete_files: true
            })
            .await
            .is_err()
    );
    assert_eq!(
        fs::read(root.join("local.bin.part")).unwrap(),
        b"new unrelated file"
    );
    actor.stop().await;
}

#[test]
fn deletion_replay_keeps_new_canonical_and_removes_only_captured_partial() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("download");
    let state = work.path().join("state");
    let bytes = fixture(&root);
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    runtime().block_on(async {
        let mut actor = offline_actor(state.clone()).await;
        let id = add_id(&mut actor, add(bytes, &root)).await;
        let _gate = gate_removals(&mut actor);
        actor
            .command(Command::Remove {
                id,
                delete_files: true,
            })
            .await
            .unwrap();
        let saved = load_state(&state).unwrap();
        assert!(saved.pending_deletes[0].evidence.as_ref().unwrap()[0].entries[0].partial);
    });
    fs::write(root.join("local.bin"), b"new canonical").unwrap();
    runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        settle_removals(&mut actor).await;
        actor.on_tick().await;
        assert!(load_state(&state).unwrap().pending_deletes.is_empty());
        assert!(!root.join("local.bin.part").exists());
        assert_eq!(fs::read(root.join("local.bin")).unwrap(), b"new canonical");
        actor.stop().await;
    });
}
