//! Regression coverage for output ownership, durable removal and metainfo adds.

use nt_metainfo::builder::PieceSize;

use super::*;

async fn offline(state: &Path) -> Actor {
    Actor::start(
        state.to_owned(),
        SessionConfig {
            state_dir: Some(state.to_owned()),
            listen_addr: None,
            utp: UtpPolicy::Disabled,
            enable_dht: false,
            enable_lsd: false,
            enable_portmap: false,
            enable_trackers: false,
            ..SessionConfig::default()
        },
        32,
        Arc::new(Shared::default()),
    )
    .await
    .unwrap()
}

fn build(path: &Path, name: &str, format: TorrentFormat, source: &str) -> Vec<u8> {
    let mut options = BuildOptions::default();
    options.metainfo.format = format;
    options.metainfo.name = Some(name.into());
    options.metainfo.source = Some(source.into());
    options.metainfo.piece_size = PieceSize::Bytes(16 * 1024);
    build_torrent(
        BuildInput::Path(path.to_owned()),
        options,
        &CancellationToken::default(),
        |_| {},
    )
    .unwrap()
    .torrent
    .into_bytes()
}

fn added(result: CommandResult) -> TorrentId {
    let CommandOutcome::Added { id } = result.unwrap() else {
        panic!("expected Added");
    };
    id
}

#[tokio::test]
async fn rejects_paused_and_running_adds_that_overlap_library_outputs() {
    let work = tempfile::tempdir().unwrap();
    let save = work.path().join("downloads");
    fs::create_dir_all(&save).unwrap();
    let payload = save.join("File.bin");
    fs::write(&payload, b"ownership").unwrap();
    let first = build(&payload, "File.bin", TorrentFormat::V1, "first");
    let second = build(&payload, "file.bin", TorrentFormat::V1, "second");
    let mut actor = offline(&work.path().join("state")).await;
    added(add_paused(&mut actor, &first, &save).await);

    for paused in [false, true] {
        let error = actor
            .command(Command::AddTorrent {
                source: MetainfoSource::Bytes(second.clone()),
                save_path: save.join("."),
                paused,
                preallocation: None,
                labels: Vec::new(),
            })
            .await
            .unwrap_err();
        assert_eq!(error.code, CommandErrorCode::Duplicate);
        assert!(error.message.contains("output path"), "{error:?}");
    }
    assert_eq!(actor.entries.len(), 1);
    added(add_paused(&mut actor, &second, &work.path().join("other")).await);
    assert_eq!(fs::read(payload).unwrap(), b"ownership");
    actor.stop().await;
}

#[tokio::test]
async fn removal_keeps_payload_referenced_by_an_old_library_entry() {
    legacy_removal_preserves_payload(false).await;
    legacy_removal_preserves_payload(true).await;
}

async fn legacy_removal_preserves_payload(owner_is_magnet: bool) {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let save = work.path().join("downloads");
    fs::create_dir_all(&save).unwrap();
    let payload = save.join("file.bin");
    fs::write(&payload, b"ownership").unwrap();
    let first = build(&payload, "file.bin", TorrentFormat::V1, "first");
    let second = build(&payload, "file.bin", TorrentFormat::V1, "second");
    let mut actor = offline(&state).await;
    let owner = added(add_paused(&mut actor, &first, &save).await);

    // Emulate an older library containing an overlapping paused torrent.
    let legacy_file = work.path().join("legacy.torrent");
    fs::write(&legacy_file, second).unwrap();
    let mut old_state = load_state(&state).unwrap();
    if owner_is_magnet {
        let meta = Metainfo::from_bytes(&first).unwrap();
        old_state.torrents[0].source = StoredSource::Magnet {
            uri: format!("magnet:?xt=urn:btih:{}", meta.info_hash.wire_id()),
        };
        // An earlier run may have disabled resume data and written payload without a cache.
    }
    let mut legacy = old_state.torrents[0].clone();
    legacy.id = TorrentId(owner.0 + 1);
    let legacy_id = legacy.id;
    legacy.source = StoredSource::File { path: legacy_file };
    old_state.next_id = legacy_id.0 + 1;
    old_state.torrents.push(legacy);
    actor.stop().await;
    save_state(&state, &old_state).unwrap();

    let mut actor = offline(&state).await;
    actor
        .command(Command::Remove {
            id: legacy_id,
            delete_files: true,
        })
        .await
        .unwrap();
    settle_removals(&mut actor).await;
    assert_eq!(fs::read(payload).unwrap(), b"ownership");
    assert!(actor.find(owner).is_some());
    assert!(actor.find(legacy_id).is_none());
    assert_eq!(load_state(&state).unwrap().torrents.len(), 1);
    actor.stop().await;
}

#[tokio::test]
async fn magnet_rechecks_its_output_when_verified_metadata_arrives() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let save = work.path().join("downloads");
    fs::create_dir_all(&save).unwrap();
    let payload = save.join("file.bin");
    fs::write(&payload, b"ownership").unwrap();
    let first = build(&payload, "file.bin", TorrentFormat::V1, "first");
    let second = build(&payload, "file.bin", TorrentFormat::V1, "second");
    let meta = Metainfo::from_bytes(&second).unwrap();
    let key = meta.info_hash.wire_id().to_hex();

    let mut actor = offline(&state).await;
    let owner = added(add_paused(&mut actor, &first, &save).await);
    let id = added(
        actor
            .command(Command::AddMagnet {
                uri: format!("magnet:?xt=urn:btih:{key}&dn=unrelated"),
                save_path: save,
                paused: true,
                preallocation: None,
                labels: Vec::new(),
            })
            .await,
    );
    // Supply the exact verified info dictionary through the session's usual cache path.
    // Both torrents have been added already, with no peer connection needed.
    write_atomic(
        &state.join("resume").join(format!("{key}.info")),
        meta.raw_info(),
    )
    .unwrap();
    actor.command(Command::Resume { id }).await.unwrap();
    let mut handle = actor.entries[actor.find(id).unwrap()]
        .handle
        .clone()
        .unwrap();
    let stats = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let stats = handle.stats();
            if stats.state != nt_session::TorrentState::FetchingMetadata {
                return stats;
            }
            assert!(handle.changed().await);
        }
    })
    .await
    .unwrap();
    assert_eq!(stats.state, nt_session::TorrentState::Error, "{stats:?}");
    assert!(stats.error.unwrap().contains("output path conflicts"));
    assert!(handle.metainfo().is_none());
    actor
        .command(Command::Remove {
            id,
            delete_files: true,
        })
        .await
        .unwrap();
    settle_removals(&mut actor).await;
    assert!(actor.find(owner).is_some());
    assert_eq!(fs::read(payload).unwrap(), b"ownership");
    actor.stop().await;
}

#[tokio::test]
async fn a_running_magnet_can_change_destination_before_metadata() {
    let work = tempfile::tempdir().unwrap();
    let mut actor = offline(&work.path().join("state")).await;
    let id = added(
        actor
            .command(Command::AddMagnet {
                uri: format!("magnet:?xt=urn:btih:{}", "01".repeat(20)),
                save_path: work.path().join("downloads"),
                paused: false,
                preallocation: None,
                labels: Vec::new(),
            })
            .await,
    );
    let target = work.path().join("new-downloads");
    let (reply, result) = oneshot::channel();
    actor
        .handle(Msg::Command(
            Command::MoveStorage {
                id,
                save_path: target.clone(),
            },
            reply,
        ))
        .await;
    let done = tokio::time::timeout(Duration::from_secs(5), actor.moves_rx.recv())
        .await
        .unwrap()
        .unwrap();
    actor.on_move_done(done).await;
    assert_eq!(result.await.unwrap(), Ok(CommandOutcome::Accepted));
    assert_eq!(
        load_state(&actor.state_dir).unwrap().torrents[0].save_path,
        target
    );
    assert!(!target.exists());
    actor.stop().await;
}

#[tokio::test]
async fn failed_list_save_keeps_torrent_and_payload_until_removal_is_retried() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let mut actor = offline(&state).await;
    let (id, save) = add_seeding(&mut actor, work.path(), 61).await;
    let payload = save
        .join("payload")
        .join(Layout::path(0).iter().collect::<PathBuf>());
    let original = fs::read(&payload).unwrap();
    let list = state.join("torrents.json");
    let saved = fs::read(&list).unwrap();

    // A regular file cannot serve as the state directory. Leave the previous list readable.
    actor.state_dir = list.clone();
    let remove = || Command::Remove {
        id,
        delete_files: true,
    };
    let error = actor.command(remove()).await.unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Io, "{error:?}");
    assert!(error.message.contains("torrent list"));
    assert!(actor.removing.is_empty());
    assert!(actor.entries[actor.find(id).unwrap()].handle.is_some());
    assert_eq!(fs::read(&list).unwrap(), saved);
    assert_eq!(fs::read(&payload).unwrap(), original);

    actor.state_dir = state;
    actor.command(remove()).await.unwrap();
    settle_removals(&mut actor).await;
    assert_eq!(load_state(&actor.state_dir).unwrap().torrents.len(), 0);
    assert!(!payload.exists());
    actor.stop().await;
}

#[tokio::test]
async fn v2_add_checks_piece_layers_on_the_blocking_worker_for_both_sources() {
    let work = tempfile::tempdir().unwrap();
    let file = work.path().join("file.bin");
    fs::write(&file, vec![1; 32 * 1024]).unwrap();
    let good = build(&file, "file.bin", TorrentFormat::V2, "layer-check");
    let meta = Metainfo::from_bytes(&good).unwrap();
    let layer = meta.piece_layer(0).unwrap();
    assert_eq!(layer.len(), 2);
    let mut bad = good.clone();
    let offset = bad
        .windows(64)
        .position(|bytes| bytes[..32] == layer[0].0 && bytes[32..] == layer[1].0)
        .unwrap();
    bad[offset] ^= 1;
    let good_file = work.path().join("good.torrent");
    let bad_file = work.path().join("bad.torrent");
    fs::write(&good_file, &good).unwrap();
    fs::write(&bad_file, &bad).unwrap();
    let add = |source, save_path| Command::AddTorrent {
        source,
        save_path,
        paused: true,
        preallocation: None,
        labels: Vec::new(),
    };
    let mut actor = offline(&work.path().join("state")).await;

    // The test build checks the thread identity at the parser invocation in load_torrent.
    let invalid = [MetainfoSource::Bytes(bad), MetainfoSource::Path(bad_file)];
    for source in invalid {
        let error = actor
            .command(add(source, work.path().join("target")))
            .await
            .unwrap_err();
        assert_eq!(error.code, CommandErrorCode::InvalidInput, "{error:?}");
        assert!(error.message.contains("piece layer"), "{error:?}");
    }
    assert!(actor.entries.is_empty());
    added(
        actor
            .command(add(
                MetainfoSource::Path(good_file),
                work.path().join("target"),
            ))
            .await,
    );
    actor.stop().await;
}

#[cfg(unix)]
#[tokio::test]
async fn remote_paused_add_refuses_a_symlink_planted_before_resume_after_restart() {
    use std::os::unix::fs::symlink;

    let work = tempfile::tempdir().unwrap();
    let root = work.path().canonicalize().unwrap();
    let state = root.join("state");
    let allowed = root.join("allowed");
    let outside = root.join("outside");
    fs::create_dir(&allowed).unwrap();
    fs::create_dir(&outside).unwrap();
    let source = root.join("source");
    fs::write(&source, b"payload").unwrap();
    let torrent = build(&source, "payload.bin", TorrentFormat::V1, "remote");
    let save = allowed.join("missing").join("nested");
    let mut actor = offline(&state).await;
    let (reply, result) = oneshot::channel();
    actor
        .handle(Msg::ScopedCommand(
            Command::AddTorrent {
                source: MetainfoSource::Bytes(torrent),
                save_path: save.clone(),
                paused: true,
                preallocation: None,
                labels: Vec::new(),
            },
            SavePathScope {
                allowed_root: allowed.clone(),
                resolved_path: save.clone(),
            },
            reply,
        ))
        .await;
    let id = added(result.await.unwrap());
    assert!(!save.exists());
    actor.stop().await;

    symlink(&outside, allowed.join("missing")).unwrap();
    let mut actor = offline(&state).await;
    let error = actor.command(Command::Resume { id }).await.unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Io);
    assert!(
        error.message.contains("save directory component"),
        "{error:?}"
    );
    assert!(!outside.join("nested").exists());
    actor.stop().await;
}

#[cfg(unix)]
#[tokio::test]
async fn remote_payload_deletion_refuses_a_swapped_save_path_parent() {
    use std::os::unix::fs::symlink;

    let work = tempfile::tempdir().unwrap();
    let root = work.path().canonicalize().unwrap();
    let allowed = root.join("allowed");
    let parent = allowed.join("parent");
    let save = parent.join("nested");
    let outside = root.join("outside");
    fs::create_dir_all(&save).unwrap();
    fs::create_dir_all(outside.join("nested")).unwrap();
    fs::write(save.join("payload.bin"), b"payload").unwrap();
    let victim = outside.join("nested/payload.bin");
    fs::write(&victim, b"keep this file").unwrap();
    let torrent = build(
        &save.join("payload.bin"),
        "payload.bin",
        TorrentFormat::V1,
        "remote",
    );
    let mut actor = offline(&root.join("state")).await;
    let (reply, result) = oneshot::channel();
    actor
        .handle(Msg::ScopedCommand(
            Command::AddTorrent {
                source: MetainfoSource::Bytes(torrent),
                save_path: save.clone(),
                paused: true,
                preallocation: None,
                labels: Vec::new(),
            },
            SavePathScope {
                allowed_root: allowed.clone(),
                resolved_path: save,
            },
            reply,
        ))
        .await;
    let id = added(result.await.unwrap());
    fs::rename(&parent, allowed.join("old-parent")).unwrap();
    symlink(&outside, &parent).unwrap();

    actor
        .command(Command::Remove {
            id,
            delete_files: true,
        })
        .await
        .unwrap();
    let done = tokio::time::timeout(Duration::from_secs(5), actor.removals_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let error = done.result.as_ref().unwrap_err();
    assert!(
        error.to_string().contains("save directory component"),
        "{error}"
    );
    assert_eq!(fs::read(victim).unwrap(), b"keep this file");
    assert_eq!(
        fs::read(allowed.join("old-parent/nested/payload.bin")).unwrap(),
        b"payload"
    );
    actor.on_removal_done(done);
    actor.stop().await;
}
