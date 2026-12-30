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
                root_name: None,
                path_mappings: Vec::new(),
                source: MetainfoSource::Bytes(second.clone()),
                incomplete_path: None,
                save_path: save.join("."),
                paused,
                preallocation: None,
                file_priorities: Vec::new(),
                labels: Vec::new(),
            })
            .await
            .unwrap_err();
        assert_eq!(error.code, CommandErrorCode::InvalidState);
        assert_eq!(error.existing_id, None);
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
    let (mut actor, owner, legacy_id, payload) =
        restore_overlapping_paused_torrents(work.path(), owner_is_magnet).await;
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
    assert_eq!(
        load_state(&work.path().join("state"))
            .unwrap()
            .torrents
            .len(),
        1
    );
    actor.stop().await;
}

async fn restore_overlapping_paused_torrents(
    work: &Path,
    owner_is_magnet: bool,
) -> (Actor, TorrentId, TorrentId, PathBuf) {
    let state = work.join("state");
    let save = work.join("downloads");
    fs::create_dir_all(&save).unwrap();
    let payload = save.join("file.bin");
    fs::write(&payload, b"ownership").unwrap();
    let first = build(&payload, "file.bin", TorrentFormat::V1, "first");
    let second = build(&payload, "file.bin", TorrentFormat::V1, "second");
    let mut actor = offline(&state).await;
    let owner = added(add_paused(&mut actor, &first, &save).await);

    // Emulate an older library containing an overlapping paused torrent.
    let legacy_file = work.join("legacy.torrent");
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
    legacy.source = StoredSource::File {
        path: legacy_file,
        root_name: None,
        path_mappings: Vec::new(),
    };
    old_state.next_id = legacy_id.0 + 1;
    old_state.torrents.push(legacy);
    actor.stop().await;
    save_state(&state, &old_state).unwrap();

    (offline(&state).await, owner, legacy_id, payload)
}

#[tokio::test]
async fn move_keeps_payload_claimed_by_a_restored_magnet_without_metadata() {
    let work = tempfile::tempdir().unwrap();
    let (mut actor, owner, moving, payload) =
        restore_overlapping_paused_torrents(work.path(), true).await;
    let destination = work.path().join("destination");
    fs::create_dir(&destination).unwrap();
    let error = move_to(&mut actor, moving, destination.clone())
        .await
        .unwrap_err();
    assert_eq!(error.code, CommandErrorCode::InvalidState);
    assert!(error.message.contains(&format!("torrent {}", owner.0)));
    let entry = &actor.entries[actor.find(moving).unwrap()];
    assert!(entry.handle.is_none());
    let magnet_root = payload.parent().unwrap();
    assert_eq!(entry.save_path, magnet_root);
    assert_eq!(fs::read(&payload).unwrap(), b"ownership");
    assert_eq!(fs::read_dir(&destination).unwrap().count(), 0);

    // The same whole-root reservation does not bar admission at the destination.
    let unrelated = destination.join("other.bin");
    fs::write(&unrelated, b"independent").unwrap();
    let meta = build(&unrelated, "other.bin", TorrentFormat::V1, "other");
    let id = added(add_paused(&mut actor, &meta, &destination).await);
    move_to(&mut actor, id, magnet_root.to_owned())
        .await
        .unwrap();
    assert_eq!(
        fs::read(magnet_root.join("other.bin")).unwrap(),
        b"independent"
    );
    assert_eq!(fs::read(&payload).unwrap(), b"ownership");
    actor.stop().await;
}

#[cfg(unix)]
#[tokio::test]
async fn paused_add_can_compare_outputs_below_a_search_only_ancestor() {
    use std::os::unix::fs::PermissionsExt as _;

    let work = tempfile::tempdir().unwrap();
    let ancestor = work.path().join("ancestor");
    let first_root = ancestor.join("first");
    let second_root = work.path().join("second");
    fs::create_dir_all(&first_root).unwrap();
    fs::create_dir(&second_root).unwrap();
    let seed = work.path().join("seed");
    fs::write(&seed, b"ownership").unwrap();
    let first = build(&seed, "file.bin", TorrentFormat::V1, "first");
    let second = build(&seed, "file.bin", TorrentFormat::V1, "second");
    let mut actor = offline(&work.path().join("state")).await;
    added(add_paused(&mut actor, &first, &first_root).await);

    let original = fs::metadata(&ancestor).unwrap().permissions();
    // Drop listing access for the owner too, so no change of user is needed.
    fs::set_permissions(&ancestor, fs::Permissions::from_mode(0o111)).unwrap();
    let listing = fs::read_dir(&ancestor);
    let result = add_paused(&mut actor, &second, &second_root).await;
    fs::set_permissions(&ancestor, original.clone()).unwrap();
    // A privileged runner can bypass Unix mode bits.
    if let Err(error) = listing {
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    }
    let moving = added(result);
    assert_eq!(actor.entries.len(), 2);

    let payload = second_root.join("file.bin");
    fs::write(&payload, b"ownership").unwrap();
    let destination = work.path().join("destination");
    fs::create_dir(&destination).unwrap();
    fs::set_permissions(&ancestor, fs::Permissions::from_mode(0o000)).unwrap();
    let result = move_to(&mut actor, moving, destination.clone()).await;
    fs::set_permissions(&ancestor, original).unwrap();
    result.unwrap();
    assert_eq!(
        fs::read(destination.join("file.bin")).unwrap(),
        b"ownership"
    );
    assert!(!payload.exists());
    actor.stop().await;
}

#[cfg(windows)]
#[tokio::test]
async fn restored_torrent_on_a_missing_drive_allows_unrelated_add_and_move() {
    let Some(missing) = (b'D'..=b'Z')
        .rev()
        .map(|drive| PathBuf::from(format!("{}:\\", char::from(drive))))
        .find(|root| {
            fs::metadata(root).is_err_and(|error| {
                error.kind() == io::ErrorKind::NotFound || error.raw_os_error() == Some(15)
            })
        })
    else {
        return;
    };
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let source = work.path().join("source");
    let destination = work.path().join("destination");
    fs::create_dir(&source).unwrap();
    fs::create_dir(&destination).unwrap();
    let payload = source.join("file.bin");
    fs::write(&payload, b"ownership").unwrap();
    let offline_torrent = build(&payload, "file.bin", TorrentFormat::V1, "offline");
    let local_torrent = build(&payload, "file.bin", TorrentFormat::V1, "local");
    let mut actor = offline(&state).await;
    let owner = added(add_paused(&mut actor, &offline_torrent, &source).await);
    actor.stop().await;
    drop(actor);

    let mut stored = load_state(&state).unwrap();
    stored.torrents[0].save_path = missing.clone();
    stored.torrents[0].output_root = Some(DeleteRoot {
        path: missing.clone(),
        allowed_root: missing.clone(),
        directories: Vec::new(),
    });
    save_state(&state, &stored).unwrap();

    let mut actor = offline(&state).await;
    assert_eq!(actor.entries[actor.find(owner).unwrap()].save_path, missing);
    let local = added(add_paused(&mut actor, &local_torrent, &source).await);
    move_to(&mut actor, local, destination.clone())
        .await
        .unwrap();
    assert_eq!(
        fs::read(destination.join("file.bin")).unwrap(),
        b"ownership"
    );
    assert!(!payload.exists());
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
                incomplete_path: None,
                save_path: save,
                paused: true,
                preallocation: None,
                select_files_before_download: false,
                file_priorities: Vec::new(),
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
                incomplete_path: None,
                save_path: work.path().join("downloads"),
                paused: false,
                preallocation: None,
                select_files_before_download: false,
                file_priorities: Vec::new(),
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
    assert_eq!(
        await_command_reply(&mut actor, result).await,
        Ok(CommandOutcome::Accepted)
    );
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
        root_name: None,
        path_mappings: Vec::new(),
        source,
        incomplete_path: None,
        save_path,
        paused: true,
        preallocation: None,
        file_priorities: Vec::new(),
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
                root_name: None,
                path_mappings: Vec::new(),
                source: MetainfoSource::Bytes(torrent),
                incomplete_path: None,
                save_path: save.clone(),
                paused: true,
                preallocation: None,
                file_priorities: Vec::new(),
                labels: Vec::new(),
            },
            SaveScopes {
                save: SavePathScope {
                    allowed_root: allowed.clone(),
                    resolved_path: save.clone(),
                },
                incomplete: None,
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
        error.message.contains("cannot reconcile output ownership"),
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
                root_name: None,
                path_mappings: Vec::new(),
                source: MetainfoSource::Bytes(torrent),
                incomplete_path: None,
                save_path: save.clone(),
                paused: true,
                preallocation: None,
                file_priorities: Vec::new(),
                labels: Vec::new(),
            },
            SaveScopes {
                save: SavePathScope {
                    allowed_root: allowed.clone(),
                    resolved_path: save,
                },
                incomplete: None,
            },
            reply,
        ))
        .await;
    let id = added(result.await.unwrap());
    let gate = gate_removals(&mut actor);
    actor
        .command(Command::Remove {
            id,
            delete_files: true,
        })
        .await
        .unwrap();
    fs::rename(&parent, allowed.join("old-parent")).unwrap();
    symlink(&outside, &parent).unwrap();
    gate.add_permits(1);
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

#[cfg(unix)]
#[tokio::test]
async fn local_payload_deletion_uses_the_root_captured_at_add() {
    use std::os::unix::fs::symlink;

    let work = tempfile::tempdir().unwrap();
    let root = work.path().canonicalize().unwrap();
    let original = root.join("original/downloads");
    let other = root.join("other/downloads");
    let alias = root.join("alias");
    for save in [&original, &other] {
        fs::create_dir_all(save).unwrap();
    }
    fs::write(original.join("payload.bin"), b"payload").unwrap();
    let victim = other.join("payload.bin");
    fs::write(&victim, b"keep this file").unwrap();
    symlink(original.parent().unwrap(), &alias).unwrap();

    let mut actor = offline(&root.join("state")).await;
    let id = added(
        actor
            .command(Command::AddTorrent {
                root_name: None,
                path_mappings: Vec::new(),
                source: MetainfoSource::Bytes(build(
                    &original.join("payload.bin"),
                    "payload.bin",
                    TorrentFormat::V1,
                    "local",
                )),
                incomplete_path: None,
                save_path: alias.join("downloads"),
                paused: true,
                preallocation: None,
                file_priorities: Vec::new(),
                labels: Vec::new(),
            })
            .await,
    );
    fs::remove_file(&alias).unwrap();
    symlink(other.parent().unwrap(), &alias).unwrap();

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
    assert!(done.result.is_ok(), "{:?}", done.result);
    actor.on_removal_done(done);
    assert!(!original.join("payload.bin").exists());
    assert_eq!(fs::read(victim).unwrap(), b"keep this file");
    actor.stop().await;
}

#[tokio::test]
async fn remove_with_data_keeps_both_names_linked_while_stopped() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let seed = work.path().join("seed");
    fs::write(&seed, b"ownership").unwrap();
    let first = build(&seed, "first.bin", TorrentFormat::V1, "first");
    let second = build(&seed, "second.bin", TorrentFormat::V1, "second");
    let save = work.path().join("downloads");
    fs::create_dir(&save).unwrap();
    let first_path = save.join("first.bin");
    let second_path = save.join("second.bin");
    let mut actor = offline(&state).await;
    let owner = added(add_paused(&mut actor, &first, &save).await);
    let alias = added(add_paused(&mut actor, &second, &save).await);
    assert!(actor.entries.iter().all(|entry| entry.handle.is_none()));
    assert!(!first_path.exists() && !second_path.exists());

    // Startup reconciles external aliases. Creating them while the actor is
    // live would bypass the supported mutation notifications and ownership index.
    actor.stop().await;
    drop(actor);
    fs::write(&first_path, b"ownership").unwrap();
    fs::hard_link(&first_path, &second_path).unwrap();
    let mut actor = offline(&state).await;
    assert!(actor.entries.iter().all(|entry| entry.handle.is_none()));
    assert_eq!(
        actor
            .command(Command::Remove {
                id: alias,
                delete_files: true
            })
            .await
            .unwrap(),
        CommandOutcome::Accepted
    );
    assert!(load_state(&state).unwrap().pending_deletes.is_empty());
    settle_removals(&mut actor).await;
    assert!(actor.find(owner).is_some());
    assert!(actor.find(alias).is_none());
    assert_eq!(fs::read(first_path).unwrap(), b"ownership");
    assert_eq!(fs::read(second_path).unwrap(), b"ownership");
    actor.stop().await;
}

#[tokio::test]
async fn paused_add_rejects_an_existing_hard_link_across_roots() {
    let work = tempfile::tempdir().unwrap();
    let first = work.path().join("first");
    let second = work.path().join("second");
    fs::create_dir(&first).unwrap();
    fs::create_dir(&second).unwrap();
    let existing = first.join("file.bin");
    fs::write(&existing, b"ownership").unwrap();
    fs::hard_link(&existing, second.join("alias.bin")).unwrap();
    let owner = build(&existing, "file.bin", TorrentFormat::V1, "first");
    let alias = build(&existing, "alias.bin", TorrentFormat::V1, "second");
    let mut actor = offline(&work.path().join("state")).await;
    added(add_paused(&mut actor, &owner, &first).await);
    let worker = claim_worker(&actor);
    assert_eq!(
        add_paused(&mut actor, &alias, &second)
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::InvalidState
    );
    assert_claim_worker(worker);
    assert_eq!(actor.entries.len(), 1);
    assert!(actor.entries[0].handle.is_none());
    actor.stop().await;
}

async fn move_to(actor: &mut Actor, id: TorrentId, save_path: PathBuf) -> CommandResult {
    let (reply, result) = oneshot::channel();
    actor
        .handle(Msg::Command(Command::MoveStorage { id, save_path }, reply))
        .await;
    await_command_reply(actor, result).await
}

#[tokio::test]
async fn moving_a_restored_paused_torrent_rejects_a_shared_source_before_starting_it() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let source = work.path().join("source");
    let destination = work.path().join("destination");
    fs::create_dir(&source).unwrap();
    fs::create_dir(&destination).unwrap();
    let seed = work.path().join("seed");
    fs::write(&seed, b"ownership").unwrap();
    let first = build(&seed, "first.bin", TorrentFormat::V1, "first");
    let second = build(&seed, "second.bin", TorrentFormat::V1, "second");
    let mut actor = offline(&state).await;
    let owner = added(add_paused(&mut actor, &first, &source).await);
    let moving = added(add_paused(&mut actor, &second, &source).await);
    actor.stop().await;
    drop(actor);
    fs::write(source.join("first.bin"), b"ownership").unwrap();
    fs::hard_link(source.join("first.bin"), source.join("second.bin")).unwrap();

    let mut actor = offline(&state).await;
    let worker = claim_worker(&actor);
    assert_eq!(
        move_to(&mut actor, moving, destination.clone())
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::InvalidState
    );
    assert_claim_worker(worker);
    for (id, name) in [(owner, "first.bin"), (moving, "second.bin")] {
        let entry = &actor.entries[actor.find(id).unwrap()];
        assert!(entry.handle.is_none());
        assert_eq!(entry.save_path, source);
        assert_eq!(fs::read(source.join(name)).unwrap(), b"ownership");
    }
    assert_eq!(fs::read_dir(destination).unwrap().count(), 0);
    actor.stop().await;
}

#[cfg(windows)]
fn assigned_short_name(root: &Path, long: &str, fixture: &str) -> Option<String> {
    use std::os::windows::process::CommandExt as _;
    let output = std::process::Command::new("cmd.exe")
        .current_dir(root)
        .args(["/D", "/E:ON", "/C"])
        .raw_arg(fixture)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let short = std::str::from_utf8(&output.stdout).unwrap().trim();
    assert!(!short.is_empty());
    if short.eq_ignore_ascii_case(long) {
        eprintln!("Skipping NTFS 8.3 assertions for {long}: test volume assigned no short name");
        return None;
    }
    assert!(root.join(short).exists());
    Some(short.to_owned())
}

#[cfg(windows)]
async fn check_short_name_claims(
    work: &Path,
    seed: &Path,
    owner: (&Path, &str),
    alias: (&Path, &str),
) {
    let (owner_root, owner_name) = owner;
    let (alias_root, alias_name) = alias;
    let state = work.join("state");
    let first = build(seed, owner_name, TorrentFormat::V1, "first");
    let second = build(seed, alias_name, TorrentFormat::V1, "second");
    let mut actor = offline(&state).await;
    let owner = added(add_paused(&mut actor, &first, owner_root).await);
    assert_eq!(
        add_paused(&mut actor, &second, alias_root)
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::InvalidState
    );

    let mut stored = load_state(&state).unwrap();
    let metadata = work.join("legacy.torrent");
    fs::write(&metadata, second).unwrap();
    let mut legacy = stored.torrents[0].clone();
    let alias = TorrentId(stored.next_id);
    legacy.id = alias;
    legacy.source = StoredSource::File {
        path: metadata,
        root_name: None,
        path_mappings: Vec::new(),
    };
    legacy.save_path = alias_root.to_path_buf();
    legacy.output_root = Some(capture_output_root(alias_root, None).await.unwrap());
    stored.next_id += 1;
    stored.torrents.push(legacy);
    actor.stop().await;
    save_state(&state, &stored).unwrap();

    let before = fs::read(owner_root.join(owner_name)).ok();
    let mut actor = offline(&state).await;
    assert_eq!(actor.entries.len(), 2);
    assert!(actor.entries.iter().all(|entry| entry.handle.is_none()));
    assert_eq!(
        move_to(&mut actor, alias, work.join("move-target"))
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::InvalidState
    );
    assert!(actor.entries.iter().all(|entry| entry.handle.is_none()));
    for path in [owner_root.join(owner_name), alias_root.join(alias_name)] {
        assert_eq!(fs::read(path).ok(), before);
    }
    assert_eq!(
        actor
            .command(Command::Remove {
                id: alias,
                delete_files: true
            })
            .await
            .unwrap(),
        CommandOutcome::Accepted
    );
    assert!(load_state(&state).unwrap().pending_deletes.is_empty());
    settle_removals(&mut actor).await;
    assert!(actor.find(owner).is_some());
    assert!(actor.find(alias).is_none());
    for path in [owner_root.join(owner_name), alias_root.join(alias_name)] {
        match &before {
            Some(bytes) => assert_eq!(&fs::read(path).unwrap(), bytes),
            None => assert_eq!(
                fs::metadata(path).unwrap_err().kind(),
                io::ErrorKind::NotFound
            ),
        }
    }
    actor.stop().await;
}

#[cfg(windows)]
#[tokio::test]
async fn ntfs_file_short_name_protects_paused_torrents() {
    let work = tempfile::tempdir().unwrap();
    let long = "Payload Long Name.bin";
    let seed = work.path().join(long);
    fs::write(&seed, b"ownership").unwrap();
    let Some(short) = assigned_short_name(
        work.path(),
        long,
        r#"for %I in ("Payload Long Name.bin") do @echo %~snxI"#,
    ) else {
        eprintln!("skipped: this volume assigns no 8.3 short names");
        return;
    };
    check_short_name_claims(
        work.path(),
        &seed,
        (work.path(), long),
        (work.path(), &short),
    )
    .await;
}

#[cfg(windows)]
#[tokio::test]
async fn ntfs_directory_short_name_protects_missing_children() {
    let work = tempfile::tempdir().unwrap();
    let long = "Payload Long Directory";
    let owner = work.path().join(long);
    fs::create_dir(&owner).unwrap();
    let seed = work.path().join("seed.bin");
    fs::write(&seed, b"ownership").unwrap();
    let Some(short) = assigned_short_name(
        work.path(),
        long,
        r#"for %I in ("Payload Long Directory") do @echo %~snxI"#,
    ) else {
        eprintln!("skipped: this volume assigns no 8.3 short names");
        return;
    };
    let alias = work.path().join(short);
    let name = "missing.bin";
    check_short_name_claims(work.path(), &seed, (&owner, name), (&alias, name)).await;
}
