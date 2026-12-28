use nt_storage::bound::RelocateStep;

use super::*;

const PIECE_LEN: u32 = 16 * 1024;
const SHORT_LEN: u64 = PIECE_LEN as u64 + 7;
const CRASH_EXIT: i32 = 73;
const CHILD_WORK_DIR: &str = "NT_TEST_INTERRUPTED_MOVE_DIR";

fn payload(root: &Path) -> PathBuf {
    let [directory, file] = Layout::path(0);
    root.join("payload").join(directory).join(file)
}

async fn start_with_copy_hook(
    state: &Path,
    hook: impl Fn(RelocateStep) -> io::Result<()> + Send + Sync + 'static,
) -> Actor {
    let gate = Arc::new(nt_session::MoveGate::with_relocate_hook(move |step| {
        if step == RelocateStep::RenamePayload {
            return Err(io::ErrorKind::CrossesDevices.into());
        }
        hook(step)
    }));
    gate.open();
    Actor::start(
        state.to_path_buf(),
        SessionConfig {
            move_gate: Some(gate),
            preallocation: nt_session::Preallocation::None,
            ..goals_config(state, None)
        },
        nt_api::alert::DEFAULT_ALERT_CAPACITY,
        Arc::new(Shared::default()),
    )
    .await
    .unwrap()
}

async fn create_short_torrent(work: &Path) -> TorrentId {
    let source = work.join("source");
    let built = data::build(
        &source,
        "payload",
        &Layout::uniform(1, u64::from(PIECE_LEN) * 2),
        PIECE_LEN,
        534,
    )
    .unwrap();
    let state = work.join("state");
    let mut actor = start_goals_actor(&state, None).await;
    let id = match actor
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(built.torrent),
            incomplete_path: None,
            save_path: source.clone(),
            paused: true,
            preallocation: Some(Preallocation::None),
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    {
        CommandOutcome::Added { id } => id,
        result => panic!("expected Added, got {result:?}"),
    };
    actor.stop().await;
    fs::OpenOptions::new()
        .write(true)
        .open(payload(&source))
        .unwrap()
        .set_len(SHORT_LEN)
        .unwrap();
    id
}

async fn move_to_destination(actor: &mut Actor, id: TorrentId, work: &Path) -> CommandResult {
    let (reply, result) = oneshot::channel();
    actor
        .begin_move(id, work.join("destination"), None, reply)
        .await;
    await_command_reply(actor, result).await
}

fn assert_copies_cleared(state: &Path) {
    let saved = load_state(state).unwrap();
    assert!(saved.torrents[0].interrupted_move.is_none());
    assert!(saved.torrents[0].interrupted_move_root.is_none());
}

#[tokio::test]
async fn interrupted_off_length_move_rechecks_destination_after_restart() {
    if let Some(work) = std::env::var_os(CHILD_WORK_DIR).map(PathBuf::from) {
        let state = work.join("state");
        let source = payload(&work.join("source"));
        let destination = payload(&work.join("destination"));
        let recorded_state = state.clone();
        let mut actor = start_with_copy_hook(&state, move |step| {
            if step == RelocateStep::SourceRemoved {
                assert!(!source.exists());
                assert_eq!(fs::metadata(&destination).unwrap().len(), SHORT_LEN);
                let saved = load_state(&recorded_state).unwrap();
                let entry = &saved.torrents[0];
                assert!(entry.interrupted_move_root.is_some());
                let copies = &entry.interrupted_move.as_ref().unwrap().off_length_copies;
                assert_eq!(copies.len(), 1);
                assert_eq!(copies[&0].1, SHORT_LEN);
                // Skip both the in-memory journal's undo and the final library path save.
                std::process::exit(CRASH_EXIT);
            }
            Ok(())
        })
        .await;
        let id = actor.entries[0].id;
        panic!(
            "child move did not stop after source removal: {:?}",
            move_to_destination(&mut actor, id, &work).await
        );
    }

    let work = tempfile::tempdir().unwrap();
    let id = create_short_torrent(work.path()).await;
    let source = payload(&work.path().join("source"));
    let expected = fs::read(&source).unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            concat!(
                module_path!(),
                "::interrupted_off_length_move_rechecks_destination_after_restart"
            )
            .trim_start_matches("nt_engine::"),
            "--nocapture",
        ])
        .env(CHILD_WORK_DIR, work.path())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(CRASH_EXIT));
    assert!(!source.exists());

    let state = work.path().join("state");
    let mut actor = start_goals_actor(&state, None).await;
    tokio::time::timeout(Duration::from_secs(20), async {
        while actor.entries[0].moving {
            let event = actor.moves_rx.recv().await.unwrap();
            actor.on_move_done(event).await;
        }
    })
    .await
    .unwrap();
    let entry = &actor.entries[actor.find(id).unwrap()];
    assert!(entry.error.is_none(), "{:?}", entry.error);
    assert_eq!(entry.save_path, work.path().join("destination"));
    assert_copies_cleared(&state);
    let stats = entry.handle.as_ref().unwrap().stats();
    assert_eq!(stats.state, nt_session::TorrentState::Paused);
    assert_eq!(stats.pieces_have, 1);
    assert!(stats.pieces_rechecked > 0);
    assert!(
        fs::read(payload(&entry.save_path))
            .unwrap()
            .starts_with(&expected)
    );
    actor.stop().await;
}

#[tokio::test]
async fn off_length_move_clears_copy_evidence_after_rollback() {
    fn reject_destination(dir: &Path, state: &StoredState) -> io::Result<()> {
        if state.torrents[0].save_path.ends_with("destination") {
            let saved = load_state(dir)?;
            assert_eq!(
                saved.torrents[0]
                    .interrupted_move
                    .as_ref()
                    .unwrap()
                    .off_length_copies[&0]
                    .1,
                SHORT_LEN
            );
            return Err(io::Error::other("injected final list save failure"));
        }
        publish_state(dir, state)
    }

    let work = tempfile::tempdir().unwrap();
    let id = create_short_torrent(work.path()).await;
    let source = payload(&work.path().join("source"));
    let expected = fs::read(&source).unwrap();
    let state = work.path().join("state");
    let mut actor = start_with_copy_hook(&state, |_| Ok(())).await;
    actor.publish_state = reject_destination;
    let error = move_to_destination(&mut actor, id, work.path())
        .await
        .unwrap_err();
    assert!(
        error.message.contains("injected final list save failure"),
        "{error:?}"
    );
    assert_eq!(fs::read(source).unwrap(), expected);
    assert!(!payload(&work.path().join("destination")).exists());
    assert_copies_cleared(&state);
    actor.stop().await;
}
