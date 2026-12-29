use super::*;
use nt_api::command::DetailParts;

const ORIGINAL: &str = "Published folder";
const LOCAL: &str = "Existing folder";

fn fixture(parent: &Path, format: TorrentFormat) -> Vec<u8> {
    let root = parent.join(ORIGINAL);
    fs::create_dir_all(root.join("nested")).unwrap();
    fs::write(root.join("first.bin"), vec![7; 20_000]).unwrap();
    fs::write(root.join("nested/second.bin"), vec![9; 30_000]).unwrap();
    let built = build_torrent(
        BuildInput::Path(root.clone()),
        BuildOptions {
            metainfo: nt_metainfo::builder::BuildOptions {
                format,
                piece_size: nt_metainfo::builder::PieceSize::Bytes(16 * 1024),
                ..Default::default()
            },
            ..Default::default()
        },
        &CancellationToken::default(),
        |_| {},
    )
    .unwrap();
    fs::rename(root, parent.join(LOCAL)).unwrap();
    built.torrent.bytes().to_vec()
}

fn add(bytes: Vec<u8>, parent: &Path, root_name: Option<&str>) -> Command {
    Command::AddTorrent {
        source: MetainfoSource::Bytes(bytes),
        root_name: root_name.map(str::to_owned),
        path_mappings: Vec::new(),
        save_path: parent.to_path_buf(),
        incomplete_path: None,
        paused: true,
        preallocation: Some(Preallocation::Full),
        file_priorities: Vec::new(),
        labels: Vec::new(),
    }
}

async fn recheck(actor: &mut Actor, id: TorrentId) {
    actor.command(Command::Recheck { id }).await.unwrap();
    let handle = actor.running_handle(0).unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let stats = handle.stats();
            if stats.pieces_rechecked == stats.pieces_total
                && stats.verified_bytes == stats.total_bytes
            {
                assert_eq!(stats.downloaded, 0);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("all existing data verifies without downloading");
    assert!(actor.entries[0].paused);
}

#[tokio::test]
async fn renamed_root_checks_restores_exports_and_moves_all_formats() {
    for format in [TorrentFormat::V1, TorrentFormat::V2, TorrentFormat::Hybrid] {
        let work = tempfile::tempdir().unwrap();
        let parent = work.path().join("downloads");
        let state = work.path().join("state");
        let bytes = fixture(&parent, format);
        let original = Metainfo::from_bytes(&bytes).unwrap();
        let mut actor = offline_actor_session(
            state.clone(),
            None,
            nt_session::SymlinkPolicy::Skip,
            Some(state.join("session")),
        )
        .await;
        let CommandOutcome::Added { id } = actor
            .command(add(bytes.clone(), &parent, Some(LOCAL)))
            .await
            .unwrap()
        else {
            panic!("expected Added");
        };
        assert!(actor.entries[0].handle.is_none());
        assert!(!parent.join(ORIGINAL).exists());
        let meta = actor.entries[0].meta.as_ref().unwrap();
        assert_eq!(meta.info_hash, original.info_hash);
        assert_eq!(meta.raw_info(), original.raw_info());
        assert_eq!(meta.name, ORIGINAL);
        assert_eq!(meta.storage_root_name(), LOCAL);
        assert_eq!(actor.entries[0].name(), LOCAL);
        let saved = load_state(&state).unwrap();
        assert_eq!(
            saved.version, 4,
            "old binaries must reject partial-file journals"
        );
        let (detail, _) = actor
            .torrent_detail(
                id,
                DetailParts {
                    files: true,
                    ..Default::default()
                },
                usize::MAX,
            )
            .await
            .unwrap();
        assert!(
            detail
                .files
                .iter()
                .all(|f| f.path.starts_with(&format!("{LOCAL}/")))
        );
        recheck(&mut actor, id).await;
        let export = work.path().join("export.torrent");
        actor.save_torrent(id, export.clone()).await.unwrap();
        assert_eq!(fs::read(&export).unwrap(), bytes);
        actor.stop().await;
        drop(actor);

        let mut actor = offline_actor_session(
            state.clone(),
            None,
            nt_session::SymlinkPolicy::Skip,
            Some(state.join("session")),
        )
        .await;
        let stored = load_state(&state).unwrap().torrents.pop().unwrap();
        assert!(
            matches!(&stored.source, StoredSource::File { root_name: Some(name), .. } if name == LOCAL)
        );
        actor.restore(stored, false).await.unwrap();
        actor.outputs.initialize_index().unwrap();
        actor.start_restored(0).await;
        assert!(actor.entries[0].paused);
        assert!(actor.entries[0].handle.is_none());
        recheck(&mut actor, id).await;
        let (detail, _) = actor
            .torrent_detail(
                id,
                DetailParts {
                    files: true,
                    ..Default::default()
                },
                usize::MAX,
            )
            .await
            .unwrap();
        assert!(
            detail
                .files
                .iter()
                .all(|f| f.path.starts_with(&format!("{LOCAL}/")))
        );
        let destination = work.path().join("moved");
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
            load_state(&state).unwrap().torrents[0].save_path,
            destination
        );
        assert_eq!(
            fs::read(destination.join(LOCAL).join("first.bin")).unwrap(),
            vec![7; 20_000]
        );
        assert_eq!(
            fs::read(destination.join(LOCAL).join("nested/second.bin")).unwrap(),
            vec![9; 30_000]
        );
        assert!(!destination.join(ORIGINAL).exists());
        assert!(!parent.join(ORIGINAL).exists());
        assert!(!parent.join(LOCAL).join("first.bin").exists());
        actor.stop().await;
        drop(actor);
        let mut actor = offline_actor(state.clone()).await;
        actor
            .restore(load_state(&state).unwrap().torrents.pop().unwrap(), false)
            .await
            .unwrap();
        actor.outputs.initialize_index().unwrap();
        recheck(&mut actor, id).await;
        actor
            .command(Command::Remove {
                id,
                delete_files: true,
            })
            .await
            .unwrap();
        settle_removals(&mut actor).await;
        assert!(!destination.join(LOCAL).join("first.bin").exists());
        assert!(!destination.join(LOCAL).join("nested/second.bin").exists());
        actor.stop().await;
    }
}

#[tokio::test]
async fn renamed_root_reserves_local_paths_and_keeps_duplicate_identity() {
    let work = tempfile::tempdir().unwrap();
    let parent = work.path().join("downloads");
    let bytes = fixture(&parent, TorrentFormat::V1);
    let mut actor = offline_actor(work.path().join("state")).await;
    actor
        .command(add(bytes.clone(), &parent, Some(LOCAL)))
        .await
        .unwrap();
    let duplicate = actor
        .command(add(bytes, &parent, Some("Different folder")))
        .await
        .unwrap_err();
    assert_eq!(duplicate.code, CommandErrorCode::Duplicate);

    let other = build_torrent(
        BuildInput::Path(parent.join(LOCAL)),
        BuildOptions::default(),
        &CancellationToken::default(),
        |_| {},
    )
    .unwrap()
    .torrent
    .bytes()
    .to_vec();
    let conflict = actor
        .command(add(other.clone(), &parent, None))
        .await
        .unwrap_err();
    assert_eq!(conflict.code, CommandErrorCode::InvalidState);
    assert!(conflict.message.contains("output path conflicts"));
    // The original wire root is not claimed by the locally mapped torrent.
    actor
        .command(add(other, &parent, Some(ORIGINAL)))
        .await
        .unwrap();
    assert!(!parent.join(ORIGINAL).exists());
    actor.stop().await;
}

#[test]
fn renamed_root_removal_recovery_uses_the_local_name() {
    let work = tempfile::tempdir().unwrap();
    let parent = work.path().join("downloads");
    let state = work.path().join("state");
    let bytes = fixture(&parent, TorrentFormat::Hybrid);
    // Unrelated data at the wire name must survive both live preparation and replay.
    fs::create_dir_all(parent.join(ORIGINAL)).unwrap();
    fs::write(parent.join(ORIGINAL).join("first.bin"), b"keep original").unwrap();
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    runtime().block_on(async {
        let mut actor = offline_actor(state.clone()).await;
        let CommandOutcome::Added { id } = actor
            .command(add(bytes, &parent, Some(LOCAL)))
            .await
            .unwrap()
        else {
            panic!("expected Added");
        };
        let _gate = gate_removals(&mut actor);
        actor
            .command(Command::Remove {
                id,
                delete_files: true,
            })
            .await
            .unwrap();
        let saved = load_state(&state).unwrap();
        assert!(saved.torrents.is_empty());
        assert_eq!(saved.pending_deletes[0].root_name.as_deref(), Some(LOCAL));
        assert!(parent.join(LOCAL).join("first.bin").exists());
    });
    runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        settle_removals(&mut actor).await;
        actor.on_tick().await;
        assert!(load_state(&state).unwrap().pending_deletes.is_empty());
        assert!(!parent.join(LOCAL).join("first.bin").exists());
        assert!(!parent.join(LOCAL).join("nested/second.bin").exists());
        assert_eq!(
            fs::read(parent.join(ORIGINAL).join("first.bin")).unwrap(),
            b"keep original"
        );
        actor.stop().await;
    });
}

#[tokio::test]
async fn renamed_root_rejects_invalid_names_and_single_file_inputs() {
    let work = tempfile::tempdir().unwrap();
    let parent = work.path().join("downloads");
    let bytes = fixture(&parent, TorrentFormat::V1);
    let mut actor = offline_actor(work.path().join("state")).await;
    for name in [
        "", ".", "..", "a/b", "a\\b", "CON", "folder.", "folder ", "a:b",
    ] {
        let error = actor
            .command(add(bytes.clone(), &parent, Some(name)))
            .await
            .unwrap_err();
        assert_eq!(error.code, CommandErrorCode::InvalidInput, "{name}");
    }
    let bytes = build_torrent(
        BuildInput::Path(parent.join(LOCAL).join("first.bin")),
        BuildOptions::default(),
        &CancellationToken::default(),
        |_| {},
    )
    .unwrap()
    .torrent
    .bytes()
    .to_vec();
    let error = actor
        .command(add(bytes, &parent, Some(LOCAL)))
        .await
        .unwrap_err();
    assert_eq!(error.code, CommandErrorCode::InvalidInput);
    assert!(error.message.contains("multi-file"));
    assert!(actor.entries.is_empty());
    assert!(!parent.join(ORIGINAL).exists());
    actor.stop().await;
}

#[cfg(unix)]
#[tokio::test]
async fn renamed_root_bep47_links_survive_restart_and_remove_from_local_paths() {
    let work = tempfile::tempdir().unwrap();
    let parent = work.path().join("downloads");
    let state = work.path().join("state");
    let local = parent.join(LOCAL);
    fs::create_dir_all(local.join("data")).unwrap();
    fs::write(local.join("data/payload"), b"data").unwrap();
    let mut actor = offline_actor_session(
        state.clone(),
        None,
        nt_session::SymlinkPolicy::Create,
        Some(state.join("session")),
    )
    .await;
    let mut command = add(link_torrent(), &parent, Some(LOCAL));
    if let Command::AddTorrent { paused, .. } = &mut command {
        *paused = false;
    }
    let CommandOutcome::Added { id } = actor.command(command).await.unwrap() else {
        panic!("expected Added");
    };
    let handle = actor.entries[0].handle.as_mut().unwrap();
    tokio::time::timeout(Duration::from_secs(20), handle.wait_complete())
        .await
        .unwrap();
    let link = local.join("alias/link");
    tokio::time::timeout(Duration::from_secs(20), async {
        while fs::read_link(&link).is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(fs::read(&link).unwrap(), b"data");
    assert!(!parent.join("shared").exists());
    actor.command(Command::Pause { id }).await.unwrap();
    actor.stop().await;
    drop(actor);
    let mut actor = offline_actor_session(
        state.clone(),
        None,
        nt_session::SymlinkPolicy::Create,
        Some(state.join("session")),
    )
    .await;
    actor
        .restore(load_state(&state).unwrap().torrents.pop().unwrap(), false)
        .await
        .unwrap();
    actor.outputs.initialize_index().unwrap();
    actor
        .command(Command::Remove {
            id,
            delete_files: true,
        })
        .await
        .unwrap();
    settle_removals(&mut actor).await;
    assert!(fs::symlink_metadata(link).is_err());
    assert!(!local.join("data/payload").exists());
    assert!(!parent.join("shared").exists());
    actor.stop().await;
}

#[tokio::test]
async fn renamed_root_completion_reuses_final_data_and_moves_incomplete_data() {
    for already_final in [true, false] {
        let work = tempfile::tempdir().unwrap();
        let final_dir = work.path().join("final");
        let incomplete = work.path().join("incomplete");
        let seed_at = if already_final {
            &final_dir
        } else {
            &incomplete
        };
        let bytes = fixture(seed_at, TorrentFormat::Hybrid);
        let mut actor = offline_actor(work.path().join("state")).await;
        let mut command = add(bytes, &final_dir, Some(LOCAL));
        if let Command::AddTorrent {
            paused,
            incomplete_path,
            ..
        } = &mut command
        {
            *paused = false;
            *incomplete_path = Some(incomplete.clone());
        }
        actor.command(command).await.unwrap();
        assert_eq!(&actor.entries[0].save_path, seed_at);
        let handle = actor.entries[0].handle.as_mut().unwrap();
        let stats = tokio::time::timeout(Duration::from_secs(20), handle.wait_complete())
            .await
            .unwrap();
        assert!(stats.is_durable_complete(), "{stats:?}");
        assert_eq!(stats.downloaded, 0);
        actor.on_tick().await;
        tokio::time::timeout(Duration::from_secs(20), async {
            while actor.entries[0].moving {
                let event = actor.moves_rx.recv().await.unwrap();
                actor.on_move_done(event).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(actor.entries[0].save_path, final_dir);
        assert!(actor.entries[0].completion.is_none());
        assert_eq!(
            fs::read(final_dir.join(LOCAL).join("first.bin")).unwrap(),
            vec![7; 20_000]
        );
        assert!(!final_dir.join(ORIGINAL).exists());
        assert!(!incomplete.join(ORIGINAL).exists());
        actor.stop().await;
    }
}
