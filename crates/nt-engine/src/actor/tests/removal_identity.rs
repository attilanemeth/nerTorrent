use crate::store::STATE_FILE;

use super::removal::{add_paused, torrent};
use super::*;

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

async fn journal_removal(actor: &mut Actor, id: TorrentId) -> Arc<tokio::sync::Semaphore> {
    let gate = gate_removals(actor);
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
    gate
}

async fn start_removal_test_actor(state: &Path) -> Actor {
    Actor::start(
        state.to_path_buf(),
        SessionConfig {
            disk_threads: 1,
            ..goals_config(state, None)
        },
        nt_api::alert::DEFAULT_ALERT_CAPACITY,
        Arc::new(Shared::default()),
    )
    .await
    .unwrap()
}

/// Occupy the only disk worker until the test releases it. Dropping the sender also unblocks it.
async fn hold_disk(
    actor: &Actor,
) -> (
    std::sync::mpsc::SyncSender<()>,
    tokio::task::JoinHandle<io::Result<()>>,
) {
    let (entered, waiting) = oneshot::channel();
    let (release, blocked) = std::sync::mpsc::sync_channel(1);
    let session = Arc::clone(&actor.session);
    let job = tokio::spawn(async move {
        session
            .run_disk_maintenance(0, move || {
                let _ = entered.send(());
                let _ = blocked.recv();
                Ok(())
            })
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .unwrap()
        .unwrap();
    (release, job)
}

async fn send_command(
    tx: &mpsc::Sender<QueuedMsg>,
    command: Command,
) -> oneshot::Receiver<CommandResult> {
    let (reply, result) = oneshot::channel();
    tx.send(Msg::Command(command, reply).into()).await.unwrap();
    result
}

#[tokio::test]
async fn payload_removal_preparation_keeps_other_torrent_commands_responsive() {
    for running in [false, true] {
        let work = tempfile::tempdir().unwrap();
        let state = work.path().join("state");
        let mut actor = start_removal_test_actor(&state).await;
        let (first, root) = if running {
            add_seeding(&mut actor, work.path(), 39).await
        } else {
            let root = work.path().join("downloads");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("payload"), b"x").unwrap();
            let CommandOutcome::Added { id } = add_paused(&mut actor, &root, torrent("payload", 1))
                .await
                .unwrap()
            else {
                panic!("expected Added");
            };
            (id, root)
        };
        let second = add_empty(&mut actor, work.path(), 40).await;
        let shared = Arc::clone(&actor.shared);
        let (release, disk) = hold_disk(&actor).await;
        let (tx, rx) = mpsc::channel(1);
        let engine = tokio::spawn(actor.run(rx));

        let mut removed = send_command(
            &tx,
            Command::Remove {
                id: first,
                delete_files: true,
            },
        )
        .await;
        let paused = send_command(&tx, Command::Pause { id: second }).await;
        tokio::time::timeout(Duration::from_secs(10), paused)
            .await
            .expect("another torrent's pause must reply while the disk worker is held")
            .unwrap()
            .unwrap();
        assert!(matches!(
            removed.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(shared.snapshot().torrents.contains_key(&first));
        let stored = load_state(&state).unwrap();
        assert!(stored.pending_deletes.is_empty());
        assert!(
            stored
                .torrents
                .iter()
                .any(|entry| entry.id == second && entry.paused)
        );
        assert_ne!(count_files(&root), 0);

        let same_torrent = send_command(&tx, Command::Pause { id: first }).await;
        let error = tokio::time::timeout(Duration::from_secs(10), same_torrent)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code, CommandErrorCode::Busy);

        if !running {
            let overlap = send_command(
                &tx,
                Command::AddTorrent {
                    root_name: None,
                    path_mappings: Vec::new(),
                    source: MetainfoSource::Bytes(torrent("payload", 2)),
                    incomplete_path: None,
                    save_path: root.clone(),
                    paused: true,
                    preallocation: None,
                    file_priorities: Vec::new(),
                    labels: Vec::new(),
                },
            )
            .await;
            let error = tokio::time::timeout(Duration::from_secs(10), overlap)
                .await
                .unwrap()
                .unwrap()
                .unwrap_err();
            assert_eq!(error.code, CommandErrorCode::Busy);
        }

        release.send(()).unwrap();
        disk.await.unwrap().unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(20), removed)
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            CommandOutcome::Accepted
        );
        assert!(!shared.snapshot().torrents.contains_key(&first));
        drop(tx);
        engine.await.unwrap();
        assert_eq!(count_files(&root), 0);
    }
}

#[tokio::test]
async fn shutdown_cancels_unpublished_payload_removal() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    fs::create_dir(&root).unwrap();
    let payload = root.join("payload");
    fs::write(&payload, b"x").unwrap();
    let mut actor = start_removal_test_actor(&state).await;
    let CommandOutcome::Added { id } = add_paused(&mut actor, &root, torrent("payload", 1))
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    let (release, disk) = hold_disk(&actor).await;
    let (tx, rx) = mpsc::channel(1);
    let engine = tokio::spawn(actor.run(rx));
    let removed = send_command(
        &tx,
        Command::Remove {
            id,
            delete_files: true,
        },
    )
    .await;
    let (reply, stopped) = oneshot::channel();
    tx.send(Msg::Shutdown(reply).into()).await.unwrap();

    tokio::time::timeout(Duration::from_secs(10), stopped)
        .await
        .expect("shutdown must not wait for unpublished removal evidence")
        .unwrap();
    assert!(removed.await.is_err());
    let stored = load_state(&state).unwrap();
    assert_eq!(stored.torrents[0].id, id);
    assert!(stored.pending_deletes.is_empty());
    assert_eq!(fs::read(payload).unwrap(), b"x");
    release.send(()).unwrap();
    disk.await.unwrap().unwrap();
    engine.await.unwrap();
}

fn assert_evidence(state: &Path, roots: usize, lengths: &[Option<u64>]) {
    let bytes = fs::read(state.join(STATE_FILE)).unwrap();
    let journal: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert!(journal.get("pending_deletes").is_none());
    let record = &journal["pending_deletes_v2"][0];
    let evidence = record["evidence"].as_array().unwrap();
    assert_eq!(evidence.len(), roots);
    for root in evidence {
        assert_eq!(root["root"]["kind"], "directory");
        assert_ne!(root["root"]["identity"]["index"].as_u64().unwrap(), 0);
        let entries = root["entries"].as_array().unwrap();
        assert_eq!(entries.len(), lengths.len());
        for (index, (entry, length)) in entries.iter().zip(lengths).enumerate() {
            assert_eq!(entry["index"], index);
            assert_eq!(entry["evidence"]["len"].as_u64(), *length);
        }
    }
}

fn assert_pending_error(actor: &mut Actor, id: TorrentId) {
    let stored = load_state(&actor.state_dir).unwrap();
    let [pending] = stored.pending_deletes.as_slice() else {
        panic!("expected a pending removal");
    };
    assert_eq!(pending.id, id);
    assert!(pending.metadata_path(&actor.state_dir).unwrap().exists());
    assert_eq!(
        std::iter::from_fn(|| actor.alerts.pop())
            .filter(
                |alert| matches!(alert, Alert::TorrentError { id: failed, .. } if *failed == id)
            )
            .count(),
        1
    );
}

#[test]
fn replay_preserves_a_replaced_root_and_its_claim() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    let original = work.path().join("original");
    fs::create_dir(&root).unwrap();
    fs::write(root.join("payload"), b"original").unwrap();
    let bytes = torrent("payload", 1);

    let id = runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        let CommandOutcome::Added { id } =
            add_paused(&mut actor, &root, bytes.clone()).await.unwrap()
        else {
            panic!("expected Added");
        };
        let _gate = journal_removal(&mut actor, id).await;
        assert_evidence(&state, 1, &[Some(8)]);
        assert_eq!(fs::read(root.join("payload")).unwrap(), b"original");
        id
    });

    fs::rename(&root, &original).unwrap();
    fs::create_dir(&root).unwrap();
    fs::write(root.join("payload"), b"sentinel").unwrap();
    runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        settle_removals(&mut actor).await;
        actor.on_tick().await;
        assert_eq!(fs::read(root.join("payload")).unwrap(), b"sentinel");
        assert_eq!(fs::read(original.join("payload")).unwrap(), b"original");
        assert_pending_error(&mut actor, id);
        assert_eq!(
            add_paused(&mut actor, &root, bytes).await.unwrap_err().code,
            CommandErrorCode::Busy
        );
        actor.stop().await;
    });
}

#[test]
fn replay_waits_for_the_original_root_and_accepts_a_previously_unlinked_leaf() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    let offline = work.path().join("offline");
    let first = root.join("shared/first");
    let second = root.join("shared/second");
    fs::create_dir_all(first.parent().unwrap()).unwrap();
    fs::write(&first, b"a").unwrap();
    fs::write(&second, b"bb").unwrap();

    let id = runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        let id = add(&mut actor, &root, &[&["first"], &["second"]]).await;
        actor.command(Command::Pause { id }).await.unwrap();
        let _gate = journal_removal(&mut actor, id).await;
        assert_evidence(&state, 1, &[Some(1), Some(2)]);
        assert!(first.exists() && second.exists());
        id
    });

    fs::rename(&root, &offline).unwrap();
    runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        settle_removals(&mut actor).await;
        actor.on_tick().await;
        assert!(!root.exists());
        assert_pending_error(&mut actor, id);
        actor.stop().await;
    });

    fs::rename(&offline, &root).unwrap();
    fs::remove_file(&first).unwrap();
    runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        settle_removals(&mut actor).await;
        actor.on_tick().await;
        assert!(!first.exists() && !second.exists());
        assert!(load_state(&state).unwrap().pending_deletes.is_empty());
        actor.stop().await;
    });
}

#[test]
fn live_and_replayed_cleanup_preserve_changed_leaves_and_delete_matching_siblings() {
    for replay in [false, true] {
        let work = tempfile::tempdir().unwrap();
        let state = work.path().join("state");
        let root = work.path().join("downloads");
        let content = root.join("shared");
        fs::create_dir_all(&content).unwrap();
        for name in ["appear", "matching", "replace", "resize"] {
            fs::write(content.join(name), b"payload").unwrap();
        }
        let replace = || {
            fs::rename(content.join("replace"), work.path().join("original")).unwrap();
            fs::write(content.join("replace"), b"replace").unwrap();
            fs::write(content.join("resize"), b"resized payload").unwrap();
            fs::write(content.join("appear"), b"new file").unwrap();
        };
        let check = || {
            assert_eq!(fs::read(content.join("replace")).unwrap(), b"replace");
            assert_eq!(fs::read(work.path().join("original")).unwrap(), b"payload");
            assert_eq!(
                fs::read(content.join("resize")).unwrap(),
                b"resized payload"
            );
            assert_eq!(fs::read(content.join("appear")).unwrap(), b"new file");
            assert!(!content.join("matching").exists());
        };

        let id = runtime().block_on(async {
            let mut actor = start_goals_actor(&state, None).await;
            let id = add(
                &mut actor,
                &root,
                &[&["appear"], &["matching"], &["replace"], &["resize"]],
            )
            .await;
            actor.command(Command::Pause { id }).await.unwrap();
            fs::remove_file(content.join("appear")).unwrap();
            let gate = journal_removal(&mut actor, id).await;
            assert_evidence(&state, 1, &[None, Some(7), Some(7), Some(7)]);
            assert_eq!(fs::read(content.join("replace")).unwrap(), b"payload");
            if !replay {
                replace();
                gate.add_permits(1);
                settle_removals(&mut actor).await;
                actor.on_tick().await;
                check();
                assert_pending_error(&mut actor, id);
                actor.stop().await;
            }
            id
        });
        if replay {
            replace();
            runtime().block_on(async {
                let mut actor = start_goals_actor(&state, None).await;
                settle_removals(&mut actor).await;
                actor.on_tick().await;
                check();
                assert_pending_error(&mut actor, id);
                actor.stop().await;
            });
        }
    }
}

async fn record_interrupted_move(actor: &mut Actor, id: TorrentId, destination: &Path) {
    let index = actor.find(id).unwrap();
    let output_root = capture_output_root(destination, None).await.unwrap();
    actor
        .outputs
        .begin_move(id, OutputRoot::from(&output_root))
        .unwrap();
    actor.entries[index].moving = true;
    let (reply, result) = oneshot::channel();
    actor
        .on_move_done(MoveEvent::Done(Box::new(MoveDone {
            id,
            save_path: destination.to_path_buf(),
            save_scope: None,
            output_root: Some(output_root),
            old_root: actor.entries[index].output_root.clone(),
            recovering: false,
            stage: MoveStage::Finished {
                result: Err(nt_session::MoveError::Inconsistent {
                    error: io::Error::other("injected move failure"),
                    rollback: io::Error::other("injected rollback failure"),
                }),
                save: None,
            },
            origin: MoveOrigin::User { reply },
        })))
        .await;
    assert!(result.await.unwrap().is_err());
}

#[tokio::test]
async fn failed_interrupted_move_removal_keeps_both_roots_for_retry_after_restart() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let primary = work.path().join("downloads");
    let destination = work.path().join("destination");
    let offline = work.path().join("offline");
    for root in [&primary, &destination] {
        fs::create_dir(root).unwrap();
        fs::write(root.join("payload"), b"x").unwrap();
    }
    let mut actor = start_goals_actor(&state, None).await;
    let CommandOutcome::Added { id } = add_paused(&mut actor, &primary, torrent("payload", 1))
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    fs::rename(&destination, &offline).unwrap();
    let (reply, result) = oneshot::channel();
    actor.defer_remove(id, true, reply);
    record_interrupted_move(&mut actor, id, &destination).await;

    assert_eq!(
        await_command_reply(&mut actor, result)
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::Io
    );
    assert!(actor.find(id).is_some());
    let stored = load_state(&state).unwrap();
    assert!(stored.pending_deletes.is_empty());
    assert_eq!(
        stored.torrents[0]
            .interrupted_move_root
            .as_ref()
            .unwrap()
            .path,
        super::super::removal::absolute_save_path(&destination).unwrap()
    );
    assert!(primary.join("payload").exists() && offline.join("payload").exists());

    // Restore the exact publication left by the failed command.
    drop(actor);
    let mut actor = start_goals_actor(&state, None).await;
    assert_eq!(
        actor
            .command(Command::Resume { id })
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::InvalidState
    );
    // Restore the volume and create its alias while the engine is stopped.
    // Startup establishes the new physical baseline before either admission.
    actor.stop().await;
    drop(actor);
    fs::rename(&offline, &destination).unwrap();
    let alias = destination.join("alias");
    fs::hard_link(destination.join("payload"), &alias).unwrap();
    let mut actor = start_goals_actor(&state, None).await;
    let conflict = add_paused(&mut actor, &destination, torrent("payload", 2))
        .await
        .unwrap_err();
    assert_eq!(conflict.code, CommandErrorCode::InvalidState);
    let conflict = add_paused(&mut actor, &destination, torrent("alias", 3))
        .await
        .unwrap_err();
    assert_eq!(conflict.code, CommandErrorCode::InvalidState);
    fs::remove_file(alias).unwrap();
    // The destination holds a same-content but distinct-inode file that the simulated
    // move never provably adopted. Delete-with-files is conservatively refused (A1):
    // without journal proof or an inode match the split is ambiguous, and deleting it
    // could erase data this torrent never owned. Remove-without-data stays available.
    let error = actor
        .command(Command::Remove {
            id,
            delete_files: true,
        })
        .await
        .unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Io);
    assert!(
        error.message.contains("refusing delete-with-files"),
        "{error:?}"
    );
    assert!(primary.join("payload").exists() && destination.join("payload").exists());
    actor
        .command(Command::Remove {
            id,
            delete_files: false,
        })
        .await
        .unwrap();
    actor.stop().await;
}

#[test]
fn replay_retains_an_existing_leaf_without_a_birth_time_or_generation() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    let content = root.join("shared");
    fs::create_dir_all(&content).unwrap();
    for file in ["ambiguous", "verified"] {
        fs::write(content.join(file), b"x").unwrap();
    }
    let id = runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        let id = add(&mut actor, &root, &[&["ambiguous"], &["verified"]]).await;
        let _gate = journal_removal(&mut actor, id).await;
        id
    });

    let path = state.join(STATE_FILE);
    let mut journal: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    // Model a capture on a filesystem without either discriminator, where even
    // volume, inode, type and length may all match a replacement.
    let leaf = &mut journal["pending_deletes_v2"][0]["evidence"][0]["entries"][0]["evidence"];
    leaf["created"] = serde_json::Value::Null;
    leaf.as_object_mut().unwrap().remove("generation");
    fs::write(&path, serde_json::to_vec(&journal).unwrap()).unwrap();
    runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        settle_removals(&mut actor).await;
        actor.on_tick().await;
        assert_eq!(fs::read(content.join("ambiguous")).unwrap(), b"x");
        assert!(!content.join("verified").exists());
        assert_pending_error(&mut actor, id);
        actor.stop().await;
    });
}

#[test]
fn replay_verifies_both_interrupted_move_roots_independently() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    let destination = work.path().join("destination");
    let original = work.path().join("original-destination");
    for path in [&root, &destination] {
        fs::create_dir(path).unwrap();
    }
    fs::write(root.join("payload"), b"x").unwrap();
    // The destination holds a hard link to the primary, so live capture can prove the
    // split is ours (A1); replay later replaces the destination and must verify it anew.
    fs::hard_link(root.join("payload"), destination.join("payload")).unwrap();
    let id = runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        let CommandOutcome::Added { id } = add_paused(&mut actor, &root, torrent("payload", 1))
            .await
            .unwrap()
        else {
            panic!("expected Added");
        };
        record_interrupted_move(&mut actor, id, &destination).await;
        let _gate = journal_removal(&mut actor, id).await;
        assert_evidence(&state, 2, &[Some(1)]);
        assert!(root.join("payload").exists() && destination.join("payload").exists());
        id
    });

    fs::rename(&destination, &original).unwrap();
    fs::create_dir(&destination).unwrap();
    fs::write(destination.join("payload"), b"y").unwrap();
    runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        settle_removals(&mut actor).await;
        actor.on_tick().await;
        assert!(!root.join("payload").exists());
        assert_eq!(fs::read(original.join("payload")).unwrap(), b"x");
        assert_eq!(fs::read(destination.join("payload")).unwrap(), b"y");
        assert_pending_error(&mut actor, id);
        actor.stop().await;
    });
}

#[test]
fn legacy_journal_keeps_its_payload_and_claim_alongside_a_healthy_torrent() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    let healthy_root = work.path().join("healthy");
    fs::create_dir(&root).unwrap();
    fs::create_dir(&healthy_root).unwrap();
    fs::write(root.join("payload"), b"keep").unwrap();
    let healthy = runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        let CommandOutcome::Added { id } =
            add_paused(&mut actor, &healthy_root, torrent("healthy", 2))
                .await
                .unwrap()
        else {
            panic!("expected Added");
        };
        actor.stop().await;
        id
    });
    let bytes = torrent("payload", 1);
    let key = Metainfo::from_bytes(&bytes)
        .unwrap()
        .info_hash
        .wire_id()
        .to_hex();
    write_state_file(
        &state.join(TORRENT_DIR).join(format!("{key}.torrent")),
        &bytes,
    )
    .unwrap();
    let id = TorrentId(healthy.0 + 1);
    let path = serde_json::to_string(&root.canonicalize().unwrap()).unwrap();
    let legacy = format!(
        r#"[{{"id":"{}","key":"{key}","roots":[{{"path":{path},"allowed_root":{path}}}],"info_dictionary":false}}]"#,
        id.0
    );
    let mut list: serde_json::Value =
        serde_json::from_slice(&fs::read(state.join(STATE_FILE)).unwrap()).unwrap();
    list["next_id"] = (id.0 + 1).into();
    list["pending_deletes"] = serde_json::from_str(&legacy).unwrap();
    fs::write(state.join(STATE_FILE), list.to_string()).unwrap();

    for _ in 0..2 {
        runtime().block_on(async {
            let mut actor = start_goals_actor(&state, None).await;
            settle_removals(&mut actor).await;
            actor.on_tick().await;
            assert!(actor.find(healthy).is_some());
            assert_eq!(fs::read(root.join("payload")).unwrap(), b"keep");
            assert_pending_error(&mut actor, id);
            assert_eq!(
                add_paused(&mut actor, &root, bytes.clone())
                    .await
                    .unwrap_err()
                    .code,
                CommandErrorCode::Busy
            );
            actor.try_persist(ListSaveMode::Ordered).await.unwrap();
            actor.stop().await;
        });
    }
}

#[cfg(unix)]
fn seed_owned_link(state: &Path, root: &Path) -> PathBuf {
    use nt_storage::bound::{BoundFileStorage, SaveDirectory};
    use nt_storage::{LayoutFile, StorageLayout, SymlinkPolicy};

    let content = root.join("shared");
    fs::create_dir_all(content.join("data")).unwrap();
    fs::write(content.join("data/payload"), b"data").unwrap();
    let meta = Metainfo::from_bytes(&link_torrent()).unwrap();
    let files = meta
        .files
        .iter()
        .map(|file| {
            let path = Path::new("shared").join(file.path.iter().collect::<PathBuf>());
            LayoutFile::from_metainfo(path, file, file.pad)
        })
        .collect();
    let layout = StorageLayout::new(files, meta.piece_length)
        .unwrap()
        .with_symlinks(SymlinkPolicy::Create, &meta, Path::new("shared"))
        .unwrap();
    let save = SaveDirectory::open(root).unwrap();
    let storage = BoundFileStorage::new(
        layout.output_path_keys_in(&save).unwrap(),
        Default::default(),
    );
    assert_eq!(storage.create_symlinks().unwrap().created, 1);
    let path = state
        .join("resume")
        .join(format!("{}.links", meta.info_hash.wire_id()));
    write_state_file(&path, &storage.export_owned_links().unwrap().encode()).unwrap();
    path
}

#[cfg(unix)]
fn journal_owned_link(state: &Path, root: &Path) -> TorrentId {
    runtime().block_on(async {
        let mut actor = start_goals_actor(state, None).await;
        let CommandOutcome::Added { id } =
            add_paused(&mut actor, root, link_torrent()).await.unwrap()
        else {
            panic!("expected Added");
        };
        let _gate = journal_removal(&mut actor, id).await;
        let journal: serde_json::Value =
            serde_json::from_slice(&fs::read(state.join(STATE_FILE)).unwrap()).unwrap();
        let entries = journal["pending_deletes_v2"][0]["evidence"][0]["entries"]
            .as_array()
            .unwrap();
        assert!(
            entries
                .iter()
                .any(|entry| entry["owned_link"] == true && entry["evidence"]["kind"] == "symlink")
        );
        assert_eq!(
            fs::read_link(root.join("shared/alias/link")).unwrap(),
            Path::new("../data/payload")
        );
        id
    })
}

#[cfg(unix)]
#[test]
fn replay_retains_owned_links_when_the_primary_root_is_offline() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    let moved = work.path().join("offline");
    let sidecar = seed_owned_link(&state, &root);
    let owned = fs::read(&sidecar).unwrap();
    let id = journal_owned_link(&state, &root);

    fs::rename(&root, &moved).unwrap();
    runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        settle_removals(&mut actor).await;
        actor.on_tick().await;
        assert!(!root.exists());
        assert_pending_error(&mut actor, id);
        assert_eq!(fs::read(&sidecar).unwrap(), owned);
        actor.stop().await;
    });

    fs::rename(&moved, &root).unwrap();
    runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        settle_removals(&mut actor).await;
        actor.on_tick().await;
        assert!(fs::symlink_metadata(root.join("shared/alias/link")).is_err());
        assert!(!root.join("shared/data/payload").exists());
        assert!(!sidecar.exists());
        assert!(load_state(&state).unwrap().pending_deletes.is_empty());
        actor.stop().await;
    });
}

#[cfg(unix)]
#[test]
fn replay_preserves_a_replaced_owned_link_even_with_identical_target_text() {
    use std::os::unix::fs::symlink;

    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    let link = root.join("shared/alias/link");
    let payload = root.join("shared/data/payload");
    let sidecar = seed_owned_link(&state, &root);
    let owned = fs::read(&sidecar).unwrap();
    let id = journal_owned_link(&state, &root);

    let original = work.path().join("original-link");
    fs::rename(&link, &original).unwrap();
    symlink("../data/payload", &link).unwrap();
    // The target is also a listed payload. Resize it so deletion must preserve
    // it independently of the link's replacement.
    fs::write(&payload, b"resized target").unwrap();
    runtime().block_on(async {
        let mut actor = start_goals_actor(&state, None).await;
        settle_removals(&mut actor).await;
        actor.on_tick().await;
        assert_eq!(fs::read_link(&link).unwrap(), Path::new("../data/payload"));
        assert_eq!(
            fs::read_link(&original).unwrap(),
            Path::new("../data/payload")
        );
        assert_eq!(fs::read(&link).unwrap(), b"resized target");
        assert_pending_error(&mut actor, id);
        assert_eq!(fs::read(&sidecar).unwrap(), owned);
        actor.stop().await;
    });
}

#[cfg(unix)]
#[tokio::test]
async fn publication_and_sync_failures_leave_owned_links_and_payload_untouched() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let root = work.path().join("downloads");
    let link = root.join("shared/alias/link");
    let payload = root.join("shared/data/payload");
    let sidecar = seed_owned_link(&state, &root);
    let owned = fs::read(&sidecar).unwrap();
    let mut actor = start_goals_actor(&state, None).await;
    let CommandOutcome::Added { id } = add_paused(&mut actor, &root, link_torrent()).await.unwrap()
    else {
        panic!("expected Added");
    };
    actor.command(Command::Resume { id }).await.unwrap();
    let running = actor.entries[actor.find(id).unwrap()]
        .handle
        .clone()
        .unwrap();
    let remove = Command::Remove {
        id,
        delete_files: true,
    };
    let verify_untouched = || {
        assert_eq!(fs::read(&payload).unwrap(), b"data");
        assert_eq!(fs::read_link(&link).unwrap(), Path::new("../data/payload"));
        assert_eq!(fs::read(&sidecar).unwrap(), owned);
    };

    actor.publish_state = |_, _| Err(io::Error::other("injected publication failure"));
    assert_eq!(
        actor.command(remove.clone()).await.unwrap_err().code,
        CommandErrorCode::Io
    );
    let index = actor.find(id).unwrap();
    assert!(!actor.entries[index].paused);
    assert_ne!(running.stats().state, nt_session::TorrentState::Paused);
    // A session operation can still use the same actor after the failed publication.
    assert!(
        tokio::time::timeout(Duration::from_secs(5), running.payload_removal_storage())
            .await
            .unwrap()
            .unwrap()
            .is_some()
    );
    assert!(actor.removing.is_empty());
    assert!(load_state(&state).unwrap().pending_deletes.is_empty());
    verify_untouched();

    actor.publish_state = publish_state;
    actor.sync_state_dir = |_| Err(io::Error::other("injected directory sync failure"));
    assert_eq!(
        actor.command(remove).await.unwrap(),
        CommandOutcome::Accepted
    );
    actor.on_tick().await;
    assert!(actor.unsynced_removals.is_some());
    assert!(actor.removals_rx.try_recv().is_err());
    verify_untouched();

    actor.sync_state_dir = sync_state_dir;
    actor.on_tick().await;
    settle_removals(&mut actor).await;
    actor.on_tick().await;
    assert!(!payload.exists());
    assert!(fs::symlink_metadata(link).is_err());
    assert!(!sidecar.exists());
    assert!(load_state(&state).unwrap().pending_deletes.is_empty());
    actor.stop().await;
}

#[cfg(unix)]
#[tokio::test]
async fn prepare_does_not_publish_when_the_live_root_or_reserved_leaf_changes() {
    for replace_root in [false, true] {
        let work = tempfile::tempdir().unwrap();
        let state = work.path().join("state");
        let root = work.path().join("downloads");
        let original = work.path().join("original");
        let payload = root.join("shared/payload");
        fs::create_dir_all(payload.parent().unwrap()).unwrap();
        fs::write(&payload, b"old").unwrap();
        let mut actor = start_goals_actor(&state, None).await;
        let id = add(&mut actor, &root, &[&["payload"]]).await;

        if replace_root {
            fs::rename(&root, &original).unwrap();
            fs::create_dir_all(payload.parent().unwrap()).unwrap();
        } else {
            fs::rename(&payload, &original).unwrap();
        }
        fs::write(&payload, b"new").unwrap();

        let error = actor
            .command(Command::Remove {
                id,
                delete_files: true,
            })
            .await
            .unwrap_err();
        assert_eq!(error.code, CommandErrorCode::Io, "{error:?}");
        assert!(actor.find(id).is_some());
        assert!(load_state(&state).unwrap().pending_deletes.is_empty());
        assert_eq!(fs::read(&payload).unwrap(), b"new");
        actor.stop().await;
    }
}
