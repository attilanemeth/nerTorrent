use nt_session::{MoveGate, SaveVolume};
use nt_storage::bound::RelocateStep;

use super::*;
use crate::store::removal_path;

const PIECE_LEN: u32 = 16 * 1024;
const CRASH_DIR: &str = "NT_TEST_COMPLETION_MOVE_CRASH_DIR";
const CRASH_EXIT: i32 = 74;

// Do not strand a blocking relocation worker if an assertion fails at the gate.
struct OpenGateOnDrop<'a>(&'a MoveGate);

impl Drop for OpenGateOnDrop<'_> {
    fn drop(&mut self) {
        self.0.open();
    }
}

struct LayoutOnDisk {
    state: PathBuf,
    incomplete: PathBuf,
    final_dir: PathBuf,
    files: [PathBuf; 2],
}

impl LayoutOnDisk {
    fn new(work: &Path) -> Self {
        Self {
            state: work.join("state"),
            incomplete: work.join("incomplete"),
            final_dir: work.join("final"),
            files: std::array::from_fn(|i| {
                Path::new("payload").join(Layout::path(i).iter().collect::<PathBuf>())
            }),
        }
    }

    fn build(&self, seed_at: &Path) -> Vec<u8> {
        data::build(
            seed_at,
            "payload",
            &Layout::uniform(2, PIECE_LEN.into()),
            PIECE_LEN,
            382,
        )
        .unwrap()
        .torrent
    }

    fn saved(&self) -> StoredTorrent {
        let [entry] = load_state(&self.state)
            .unwrap()
            .torrents
            .try_into()
            .unwrap();
        entry
    }

    async fn start(&self, move_gate: Option<Arc<MoveGate>>) -> Actor {
        Actor::start(
            self.state.clone(),
            SessionConfig {
                move_gate,
                ..goals_config(&self.state, None)
            },
            nt_api::alert::DEFAULT_ALERT_CAPACITY,
            Arc::new(Shared::default()),
        )
        .await
        .unwrap()
    }

    fn add(
        &self,
        content: Vec<u8>,
        paused: bool,
        file_priorities: Vec<(FileIndex, FilePriority)>,
    ) -> Command {
        let meta = Metainfo::from_bytes(&content).unwrap();
        for (index, path) in self.files.iter().enumerate() {
            assert_eq!(removal_path(&meta, index).unwrap(), *path);
        }
        Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(content),
            save_path: self.final_dir.clone(),
            incomplete_path: Some(self.incomplete.clone()),
            paused,
            preallocation: Some(Preallocation::None),
            file_priorities,
            labels: Vec::new(),
        }
    }

    fn split(&self) {
        let destination = self.final_dir.join(&self.files[0]);
        fs::create_dir_all(destination.parent().unwrap()).unwrap();
        fs::rename(self.incomplete.join(&self.files[0]), destination).unwrap();
    }
}

async fn run_command(actor: &mut Actor, command: Command) -> CommandResult {
    let (reply, result) = oneshot::channel();
    actor.handle(Msg::Command(command, reply)).await;
    await_command_reply(actor, result).await
}

async fn add(actor: &mut Actor, command: Command) -> TorrentId {
    match run_command(actor, command).await.unwrap() {
        CommandOutcome::Added { id } => id,
        result => panic!("expected Added, got {result:?}"),
    }
}

async fn wait_finished(actor: &mut Actor) -> TorrentStats {
    let handle = actor.entries[0].handle.as_mut().unwrap();
    let stats = tokio::time::timeout(Duration::from_secs(10), handle.wait_complete())
        .await
        .unwrap();
    assert!(stats.is_durable_finished());
    stats
}

async fn settle_move(actor: &mut Actor, mut after_event: impl FnMut(&Actor)) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while actor.entries[0].moving {
            let event = actor.moves_rx.recv().await.unwrap();
            actor.on_move_done(event).await;
            after_event(actor);
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn verification_preparation_defers_completion_and_recovering_resume() {
    let work = tempfile::tempdir().unwrap();
    let layout = LayoutOnDisk::new(work.path());
    let content = layout.build(&layout.incomplete);
    let mut actor = layout.start(None).await;
    let id = add(&mut actor, layout.add(content, true, Vec::new())).await;
    let i = actor.find(id).unwrap();
    actor.entries[i].completion.as_mut().unwrap().recovering = true;
    let (waiting, _never_release) = actor.rechecks.gate(id);
    let (reply, result) = oneshot::channel();
    actor.begin_recheck(id, reply);
    waiting.await.unwrap();

    actor.begin_completion_move(i).await;
    assert!(!actor.entries[i].moving);
    assert!(
        actor.entries[i]
            .completion
            .as_ref()
            .unwrap()
            .error
            .is_none()
    );
    assert_eq!(
        actor.resume_with_completion(i).await.unwrap_err().code,
        CommandErrorCode::Busy
    );
    assert!(actor.entries[i].paused);
    assert!(layout.saved().paused);
    actor.stop().await;
    assert!(result.await.unwrap().is_err());
}

#[tokio::test]
async fn durable_wanted_files_move_and_publish_the_new_path_with_the_marker_cleared() {
    let work = tempfile::tempdir().unwrap();
    let layout = LayoutOnDisk::new(work.path());
    let content = layout.build(&layout.incomplete);
    fs::remove_file(layout.incomplete.join(&layout.files[1])).unwrap();
    let gate = Arc::new(MoveGate::default());
    let _release_gate = OpenGateOnDrop(&gate);
    let mut actor = layout.start(Some(gate.clone())).await;
    actor.publish_state = |dir, state| {
        let entry = &state.torrents[0];
        if entry.save_path.ends_with("final") {
            assert!(entry.completion.is_none());
            assert!(entry.output_root.as_ref().unwrap().path.ends_with("final"));
            let previous = &load_state(dir)?.torrents[0];
            assert!(previous.save_path.ends_with("incomplete"));
            assert!(previous.completion.as_ref().unwrap().started);
            assert_eq!(
                entry.save_volume.as_ref(),
                Some(&previous.completion.as_ref().unwrap().volume)
            );
        } else {
            assert!(entry.completion.is_some());
        }
        publish_state(dir, state)
    };
    let id = add(
        &mut actor,
        layout.add(content, false, vec![(FileIndex(1), FilePriority::Skip)]),
    )
    .await;
    let stats = wait_finished(&mut actor).await;
    assert!(!stats.is_durable_complete());
    actor.on_tick().await;
    let pending = layout.saved();
    assert!(pending.completion.unwrap().started);
    assert_eq!(pending.save_path, layout.incomplete);
    let before = actor.shared.snapshot();
    let row = &before.torrents[&id].row;
    assert_eq!(row.save_path, layout.incomplete);
    assert_eq!(row.complete_path.as_ref(), Some(&layout.final_dir));
    assert_eq!(row.state, nt_api::snapshot::TorrentState::Moving);
    assert_eq!(
        run_command(
            &mut actor,
            Command::MoveStorage {
                id,
                save_path: work.path().join("manual")
            }
        )
        .await
        .unwrap_err()
        .code,
        CommandErrorCode::Busy
    );

    gate.open();
    settle_move(&mut actor, |actor| {
        let current = actor.shared.snapshot();
        let row = &current.torrents[&id].row;
        assert_eq!(
            row.complete_path.is_none(),
            layout.saved().completion.is_none()
        );
        if row.complete_path.is_none() {
            assert_eq!(row.save_path, layout.final_dir);
        } else {
            assert_eq!(row.save_path, layout.incomplete);
        }
    })
    .await;
    let row = &actor.shared.snapshot().torrents[&id].row;
    assert_eq!(row.save_path, layout.final_dir);
    assert!(row.complete_path.is_none());
    assert!(row.move_error.is_none());
    assert!(!layout.incomplete.join(&layout.files[0]).exists());
    assert!(layout.final_dir.join(&layout.files[0]).is_file());
    assert!(!layout.final_dir.join(&layout.files[1]).exists());
    assert_eq!(
        wait_finished(&mut actor).await.pieces_rechecked,
        stats.pieces_rechecked
    );
    actor.publish_state = publish_state;
    actor.stop().await;
}

#[tokio::test]
async fn volume_mismatch_keeps_seeding_and_retries_on_tick_or_resume() {
    let work = tempfile::tempdir().unwrap();
    let layout = LayoutOnDisk::new(work.path());
    let mut actor = layout.start(None).await;
    let id = add(
        &mut actor,
        layout.add(layout.build(&layout.incomplete), false, vec![]),
    )
    .await;
    wait_finished(&mut actor).await;
    tokio::time::pause();
    let completion = actor.entries[0].completion.as_mut().unwrap();
    let volume = completion.target.volume.clone();
    completion.target.volume = other_volume(&volume);
    actor.on_tick().await;
    let snapshot = actor.shared.snapshot();
    let row = &snapshot.torrents[&id].row;
    assert_eq!(row.state, nt_api::snapshot::TorrentState::Seeding);
    assert!(row.move_error.as_ref().unwrap().contains("volume"));
    assert!(!layout.final_dir.exists());
    assert!(!layout.saved().completion.unwrap().started);

    // At 30 seconds the target is still absent. The second failure backs off to 60.
    tokio::time::advance(Duration::from_secs(30)).await;
    actor.on_tick().await;
    actor.entries[0].completion.as_mut().unwrap().target.volume = volume;
    tokio::time::advance(Duration::from_secs(30)).await;
    actor.on_tick().await;
    assert!(!actor.entries[0].moving);
    assert!(!layout.final_dir.exists());

    run_command(&mut actor, Command::Resume { id })
        .await
        .unwrap();
    assert!(actor.entries[0].moving);
    tokio::time::resume();
    settle_move(&mut actor, |_| {}).await;
    assert!(
        actor.shared.snapshot().torrents[&id]
            .row
            .move_error
            .is_none()
    );
    assert_eq!(layout.saved().save_path, layout.final_dir);
    actor.stop().await;
}

fn other_volume(volume: &SaveVolume) -> SaveVolume {
    match volume {
        #[cfg(unix)]
        SaveVolume::UnixMount(path) => {
            SaveVolume::UnixMount(path.join("missing-completion-volume"))
        }
        #[cfg(windows)]
        SaveVolume::Windows(serial) => SaveVolume::Windows(serial.wrapping_add(1)),
        #[allow(unreachable_patterns)]
        _ => panic!("unexpected volume for this platform"),
    }
}

#[tokio::test]
async fn existing_files_only_in_the_final_directory_seed_in_place() {
    let work = tempfile::tempdir().unwrap();
    let layout = LayoutOnDisk::new(work.path());
    let mut actor = layout.start(None).await;
    let id = add(
        &mut actor,
        layout.add(layout.build(&layout.final_dir), false, vec![]),
    )
    .await;
    wait_finished(&mut actor).await;
    actor.on_tick().await;
    let row = &actor.shared.snapshot().torrents[&id].row;
    assert_eq!(row.save_path, layout.final_dir);
    assert!(row.complete_path.is_none());
    assert!(layout.saved().completion.is_none());
    assert!(!layout.incomplete.exists());
    actor.stop().await;
}

#[tokio::test]
async fn scoped_magnet_add_requires_and_persists_both_scopes() {
    let work = tempfile::tempdir().unwrap();
    let layout = LayoutOnDisk::new(&work.path().canonicalize().unwrap());
    let mut actor = layout.start(None).await;
    let command = Command::AddMagnet {
        uri: "magnet:?xt=urn:btih:0000000000000000000000000000000000000382".into(),
        save_path: layout.final_dir.clone(),
        incomplete_path: Some(layout.incomplete.clone()),
        paused: true,
        preallocation: None,
        select_files_before_download: false,
        file_priorities: vec![],
        labels: vec![],
    };
    let scope = |path: &Path| SavePathScope {
        allowed_root: layout.state.parent().unwrap().to_path_buf(),
        resolved_path: path.to_path_buf(),
    };
    let save = scope(&layout.final_dir);
    let incomplete = scope(&layout.incomplete);
    for (incomplete_scope, authorized) in [(None, false), (Some(incomplete.clone()), true)] {
        let scopes = SaveScopes {
            save: save.clone(),
            incomplete: incomplete_scope,
        };
        let (reply, result) = oneshot::channel();
        actor
            .handle(Msg::ScopedCommand(command.clone(), scopes, reply))
            .await;
        if authorized {
            assert!(matches!(
                result.await.unwrap(),
                Ok(CommandOutcome::Added { .. })
            ));
        } else {
            assert_eq!(
                result.await.unwrap().unwrap_err().code,
                CommandErrorCode::InvalidInput
            );
        }
    }
    let entry = layout.saved();
    let target = entry.completion.unwrap();
    assert_eq!(entry.save_path, layout.incomplete);
    assert_eq!(entry.save_scope, Some(incomplete));
    assert_eq!(target.path, layout.final_dir);
    assert_eq!(target.scope, Some(save));
    actor.stop().await;
}

#[tokio::test]
async fn rejected_final_list_rolls_back_and_keeps_completion_pending() {
    let work = tempfile::tempdir().unwrap();
    let layout = LayoutOnDisk::new(work.path());
    let mut actor = layout.start(None).await;
    let id = add(
        &mut actor,
        layout.add(layout.build(&layout.incomplete), false, vec![]),
    )
    .await;
    wait_finished(&mut actor).await;
    actor.publish_state = |dir, state| {
        if state.torrents[0].completion.is_none() {
            return Err(io::Error::other("injected final list write failure"));
        }
        publish_state(dir, state)
    };
    actor.on_tick().await;
    assert!(layout.saved().completion.unwrap().started);
    settle_move(&mut actor, |_| {}).await;
    let stored = layout.saved();
    assert_eq!(stored.save_path, layout.incomplete);
    assert!(!stored.completion.unwrap().started);
    let row = &actor.shared.snapshot().torrents[&id].row;
    assert_eq!(row.complete_path.as_ref(), Some(&layout.final_dir));
    assert_eq!(row.state, nt_api::snapshot::TorrentState::Seeding);
    assert!(
        row.move_error
            .as_ref()
            .unwrap()
            .contains("injected final list write failure")
    );
    assert_eq!(count_files(&layout.incomplete), 2);
    assert_eq!(count_files(&layout.final_dir), 0);
    actor.publish_state = publish_state;
    actor.stop().await;
}

#[tokio::test]
async fn manual_move_clears_the_completion_target() {
    let work = tempfile::tempdir().unwrap();
    let layout = LayoutOnDisk::new(work.path());
    let mut actor = layout.start(None).await;
    let id = add(
        &mut actor,
        layout.add(layout.build(&layout.incomplete), true, vec![]),
    )
    .await;
    let manual = work.path().join("manual");
    run_command(
        &mut actor,
        Command::MoveStorage {
            id,
            save_path: manual.clone(),
        },
    )
    .await
    .unwrap();
    let entry = layout.saved();
    assert_eq!(entry.save_path, manual);
    assert!(entry.completion.is_none());
    let row = &actor.shared.snapshot().torrents[&id].row;
    assert_eq!(row.save_path, manual);
    assert!(row.complete_path.is_none());
    assert!(!layout.final_dir.exists());
    assert_eq!(count_files(&manual), 2);
    actor.stop().await;
}

#[tokio::test]
async fn removing_before_the_move_keeps_files_at_the_final_directory() {
    let work = tempfile::tempdir().unwrap();
    let layout = LayoutOnDisk::new(work.path());
    let mut actor = layout.start(None).await;
    let id = add(
        &mut actor,
        layout.add(layout.build(&layout.incomplete), true, vec![]),
    )
    .await;
    // Files at the pending location are outside this torrent's deletion claim.
    layout.build(&layout.final_dir);
    run_command(
        &mut actor,
        Command::Remove {
            id,
            delete_files: true,
        },
    )
    .await
    .unwrap();
    settle_removals(&mut actor).await;
    assert_eq!(count_files(&layout.incomplete), 0);
    assert_eq!(count_files(&layout.final_dir), 2);
    actor.stop().await;
}

#[tokio::test]
async fn removing_a_running_completion_move_waits_for_the_committed_root() {
    let work = tempfile::tempdir().unwrap();
    let layout = LayoutOnDisk::new(work.path());
    let gate = Arc::new(MoveGate::default());
    let _release_gate = OpenGateOnDrop(&gate);
    let mut actor = layout.start(Some(gate.clone())).await;
    let id = add(
        &mut actor,
        layout.add(layout.build(&layout.incomplete), false, vec![]),
    )
    .await;
    wait_finished(&mut actor).await;
    actor.on_tick().await;
    let (reply, mut result) = oneshot::channel();
    actor.begin_remove(id, true, reply).await;
    assert!(matches!(
        actor.entries[0].pending_remove,
        Some(PendingRemove::AfterMove { .. })
    ));
    assert!(result.try_recv().is_err());
    assert!(layout.saved().completion.unwrap().started);
    gate.open();
    await_command_reply(&mut actor, result).await.unwrap();
    settle_removals(&mut actor).await;
    assert_eq!(count_files(&layout.incomplete), 0);
    assert_eq!(count_files(&layout.final_dir), 0);
    actor.stop().await;
}

#[tokio::test]
async fn completion_move_recovers_a_split_layout_before_checking() {
    if let Some(work) = std::env::var_os(CRASH_DIR).map(PathBuf::from) {
        let layout = LayoutOnDisk::new(&work);
        let piece_len = u64::from(PIECE_LEN);
        let built = data::build(
            &layout.incomplete,
            "payload",
            &Layout {
                sizes: vec![piece_len, piece_len - 8, piece_len + 8],
            },
            PIECE_LEN,
            382,
        )
        .unwrap();
        let meta = Metainfo::from_bytes(&built.torrent).unwrap();
        let skipped = layout.incomplete.join(removal_path(&meta, 2).unwrap());
        // Only the first eight bytes of the skipped file are needed, at the end of piece 1.
        // Recreate the parts-store slot that a completed selective download leaves behind.
        let mut slot = vec![0; PIECE_LEN as usize - 8];
        slot.extend_from_slice(&fs::read(&skipped).unwrap()[..8]);
        fs::remove_file(skipped).unwrap();
        let parts = layout.state.join("parts");
        fs::create_dir_all(&parts).unwrap();
        let key = meta.info_hash.wire_id().to_hex();
        fs::write(parts.join(format!("{key}.parts")), slot).unwrap();
        fs::write(parts.join(format!("{key}.idx")), 1_u32.to_le_bytes()).unwrap();

        // Crash after the first payload rename so its identity is journaled and the move
        // leaves a provable split layout (file 0 at final, files 1 and the skipped file 2
        // at incomplete), rather than an out-of-band rename without durable proof.
        let gate = Arc::new(MoveGate::with_relocate_hook({
            let renames = std::sync::atomic::AtomicUsize::new(0);
            move |step| {
                if step == RelocateStep::RenamePayload
                    && renames.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1
                {
                    std::process::exit(CRASH_EXIT);
                }
                Ok(())
            }
        }));
        gate.open();
        let mut actor = layout.start(Some(gate.clone())).await;
        add(
            &mut actor,
            layout.add(
                built.torrent,
                false,
                vec![(FileIndex(2), FilePriority::Skip)],
            ),
        )
        .await;
        wait_finished(&mut actor).await;
        actor.on_tick().await;
        // The completion move renames and journals file 0, then crashes at file 1's rename.
        tokio::time::timeout(Duration::from_secs(10), async {
            while actor.entries[0].moving {
                let event = actor.moves_rx.recv().await.unwrap();
                actor.on_move_done(event).await;
            }
        })
        .await
        .unwrap();
        panic!("the completion move did not crash during the relocation");
    }

    let work = tempfile::tempdir().unwrap();
    let layout = LayoutOnDisk::new(work.path());
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            concat!(
                module_path!(),
                "::completion_move_recovers_a_split_layout_before_checking"
            )
            .trim_start_matches("nt_engine::"),
            "--nocapture",
        ])
        .env(CRASH_DIR, work.path())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(CRASH_EXIT));
    // The crash left file 0 at final (journaled) and file 1 at incomplete.
    let expected: [Vec<u8>; 2] = std::array::from_fn(|i| {
        let root = if i == 0 {
            &layout.final_dir
        } else {
            &layout.incomplete
        };
        fs::read(root.join(&layout.files[i])).unwrap()
    });

    // An unavailable target must leave the interrupted source held even across Resume.
    let saved = load_state(&layout.state).unwrap();
    let mut mismatched = saved.clone();
    let target = mismatched.torrents[0].completion.as_mut().unwrap();
    target.volume = other_volume(&target.volume);
    save_state(&layout.state, &mismatched).unwrap();
    let mut held = layout.start(None).await;
    let id = held.entries[0].id;
    assert!(held.entries[0].handle.is_none());
    run_command(&mut held, Command::Resume { id })
        .await
        .unwrap();
    let row = &held.shared.snapshot().torrents[&id].row;
    assert_eq!(row.state, nt_api::snapshot::TorrentState::Paused);
    assert!(row.move_error.is_some());
    assert!(held.entries[0].handle.is_none());
    assert!(!layout.incomplete.join(&layout.files[0]).exists());
    held.stop().await;
    drop(held);
    save_state(&layout.state, &saved).unwrap();

    let mut actor = layout.start(None).await;
    assert!(actor.entries[0].moving);
    settle_move(&mut actor, |_| {}).await;
    let stats = wait_finished(&mut actor).await;
    assert_eq!(stats.total_downloaded, 0);
    assert!(stats.pieces_rechecked >= 2);
    assert_eq!(layout.saved().save_path, layout.final_dir);
    assert!(layout.saved().completion.is_none());
    assert_eq!(count_files(&layout.incomplete), 0);
    for (file, bytes) in layout.files.iter().zip(expected) {
        assert_eq!(fs::read(layout.final_dir.join(file)).unwrap(), bytes);
    }
    actor.stop().await;
}

#[tokio::test]
async fn removal_after_failed_recovery_refuses_an_unproven_split_root() {
    let work = tempfile::tempdir().unwrap();
    let layout = LayoutOnDisk::new(work.path());
    let mut actor = layout.start(None).await;
    let id = add(
        &mut actor,
        layout.add(layout.build(&layout.incomplete), true, vec![]),
    )
    .await;
    actor.stop().await;
    drop(actor);

    let mut saved = load_state(&layout.state).unwrap();
    saved.torrents[0].completion.as_mut().unwrap().started = true;
    save_state(&layout.state, &saved).unwrap();
    layout.split();
    let gate = Arc::new(MoveGate::with_relocate_hook(|step| {
        if step == RelocateStep::RenamePayload {
            Err(io::ErrorKind::StorageFull.into())
        } else {
            Ok(())
        }
    }));
    gate.open();
    let mut restored = layout.start(Some(gate)).await;
    settle_move(&mut restored, |_| {}).await;
    assert!(
        restored.shared.snapshot().torrents[&id]
            .row
            .move_error
            .is_some()
    );
    assert!(layout.saved().completion.unwrap().started);
    assert_eq!(count_files(&layout.incomplete), 1);
    assert_eq!(count_files(&layout.final_dir), 1);
    // The destination-only file was renamed out-of-band with no journaled identity, so the
    // recovery fails closed and delete-with-files is refused; both roots survive.
    // Let the failed recovery's storage handle drain before testing deletion evidence.
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(done) = restored.ownership.stops.join_next().await {
            restored.on_ownership_stopped(done);
        }
    })
    .await
    .unwrap();
    let error = run_command(
        &mut restored,
        Command::Remove {
            id,
            delete_files: true,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Io);
    assert!(
        error.message.contains("refusing delete-with-files"),
        "{error:?}"
    );
    assert_eq!(count_files(&layout.incomplete), 1);
    assert_eq!(count_files(&layout.final_dir), 1);
    run_command(
        &mut restored,
        Command::Remove {
            id,
            delete_files: false,
        },
    )
    .await
    .unwrap();
    restored.stop().await;
}
