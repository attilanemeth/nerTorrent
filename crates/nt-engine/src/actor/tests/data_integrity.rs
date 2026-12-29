//! Regression tests for the data-integrity fixes: fail-closed restore, ambiguous
//! split-root deletion, and the durable manual-move intent.

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use nt_storage::bound::RelocateStep;

use super::removal::{add_paused, torrent};
use super::*;

const PIECE_LEN: u32 = 16 * 1024;
const CRASH_EXIT: i32 = 74;
const CHILD_WORK_DIR: &str = "NT_TEST_MANUAL_INTENT_DIR";

fn payload(root: &Path) -> PathBuf {
    let [directory, file] = Layout::path(0);
    root.join("payload").join(directory).join(file)
}

// M2: a kept metainfo that cannot be loaded must fail startup and leave the list intact,
// never silently drop the entry (which the next save would make permanent).
#[tokio::test]
async fn startup_fails_when_a_kept_metainfo_cannot_be_loaded() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    {
        let mut actor = start_goals_actor(&state, None).await;
        add_empty(&mut actor, work.path(), 11).await;
        actor.stop().await;
    }

    let torrents = state.join("torrents");
    let kept = fs::read_dir(&torrents)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "torrent"))
        .expect("kept metainfo");
    fs::write(&kept, b"not a torrent").unwrap();
    let before = fs::read(state.join("torrents.json")).unwrap();

    let error = Actor::start(
        state.clone(),
        goals_config(&state, None),
        nt_api::alert::DEFAULT_ALERT_CAPACITY,
        Arc::new(Shared::default()),
    )
    .await
    .err()
    .expect("startup must fail on an unreadable kept metainfo");
    assert!(
        error.to_string().contains("cannot restore torrent"),
        "{error}"
    );
    assert_eq!(fs::read(state.join("torrents.json")).unwrap(), before);
}

// M2: an invalid saved magnet must also fail startup (the same fail-closed rule).
#[tokio::test]
async fn startup_fails_when_a_saved_magnet_is_invalid() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    {
        let mut actor = start_goals_actor(&state, None).await;
        actor
            .command(Command::AddMagnet {
                uri: "magnet:?xt=urn:btih:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
                incomplete_path: None,
                save_path: work.path().join("save"),
                paused: true,
                preallocation: None,
                select_files_before_download: false,
                file_priorities: Vec::new(),
                labels: Vec::new(),
            })
            .await
            .unwrap();
        actor.stop().await;
    }

    let mut stored = load_state(&state).unwrap();
    stored.torrents[0].source = StoredSource::Magnet {
        uri: "not a magnet".into(),
    };
    save_state(&state, &stored).unwrap();
    let before = fs::read(state.join("torrents.json")).unwrap();

    let error = Actor::start(
        state.clone(),
        goals_config(&state, None),
        nt_api::alert::DEFAULT_ALERT_CAPACITY,
        Arc::new(Shared::default()),
    )
    .await
    .err()
    .expect("startup must fail on an invalid saved magnet");
    assert!(
        error.to_string().contains("cannot restore magnet"),
        "{error}"
    );
    assert_eq!(fs::read(state.join("torrents.json")).unwrap(), before);
}

// A1: delete-with-files must refuse when an interrupted move left a file at the secondary
// root with no move evidence (the destination could hold data this torrent never owned).
#[tokio::test]
async fn delete_with_files_refuses_an_ambiguous_split_root() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let dst = work.path().canonicalize().unwrap().join("dst");

    let id;
    {
        let mut actor = start_goals_actor(&state, None).await;
        let (added, _) = add_seeding(&mut actor, work.path(), 41).await;
        id = added;
        actor.command(Command::Pause { id }).await.unwrap();
        actor.stop().await;
    }

    // Plant a conflicting file at the same relative path under the destination root.
    let [directory, file] = Layout::path(0);
    let conflicting = dst.join("payload").join(&directory).join(&file);
    fs::create_dir_all(conflicting.parent().unwrap()).unwrap();
    fs::write(&conflicting, b"someone else's data").unwrap();

    // Record the destination as the interrupted move's other root, as a failed completion
    // move leaves it, then restart and try to delete files.
    let mut stored = load_state(&state).unwrap();
    stored.torrents[0].interrupted_move_root = Some(DeleteRoot {
        path: dst.clone(),
        allowed_root: dst.clone(),
        directories: Vec::new(),
    });
    save_state(&state, &stored).unwrap();

    let mut actor = start_goals_actor(&state, None).await;
    let error = actor
        .command(Command::Remove {
            id,
            delete_files: true,
        })
        .await
        .unwrap_err();
    assert!(
        error.message.contains("refusing delete-with-files"),
        "{error:?}"
    );
    assert_eq!(fs::read(&conflicting).unwrap(), b"someone else's data");
    // Remove-without-data must still work.
    actor
        .command(Command::Remove {
            id,
            delete_files: false,
        })
        .await
        .unwrap();
    actor.stop().await;
}

// A1: a leaf present only at the secondary root (a destination-only sentinel the move
// never adopted) must refuse delete-with-files just like a both-roots conflict.
#[tokio::test]
async fn delete_with_files_refuses_a_destination_only_sentinel() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let dst = work.path().canonicalize().unwrap().join("dst");

    let id;
    let source_file_1;
    {
        let mut actor = start_goals_actor(&state, None).await;
        let (added, source) = add_seeding(&mut actor, work.path(), 42).await;
        id = added;
        actor.command(Command::Pause { id }).await.unwrap();
        actor.stop().await;
        let [directory, file] = Layout::path(1);
        source_file_1 = source.join("payload").join(&directory).join(&file);
    }

    // Simulate a move that already took file 1 away from the source without journal proof,
    // then plant an unrelated sentinel at the destination's file-1 path.
    fs::remove_file(&source_file_1).unwrap();
    let [directory, file] = Layout::path(1);
    let sentinel = dst.join("payload").join(&directory).join(&file);
    fs::create_dir_all(sentinel.parent().unwrap()).unwrap();
    fs::write(&sentinel, b"destination-only sentinel").unwrap();

    let mut stored = load_state(&state).unwrap();
    stored.torrents[0].interrupted_move_root = Some(DeleteRoot {
        path: dst.clone(),
        allowed_root: dst.clone(),
        directories: Vec::new(),
    });
    save_state(&state, &stored).unwrap();

    let mut actor = start_goals_actor(&state, None).await;
    let error = actor
        .command(Command::Remove {
            id,
            delete_files: true,
        })
        .await
        .unwrap_err();
    assert!(
        error.message.contains("refusing delete-with-files"),
        "{error:?}"
    );
    assert_eq!(fs::read(&sentinel).unwrap(), b"destination-only sentinel");
    actor
        .command(Command::Remove {
            id,
            delete_files: false,
        })
        .await
        .unwrap();
    actor.stop().await;
}

// A3: a manual move persists its two-root intent before the first payload mutation and
// journals the full-length destination identity, so a restart recovers the interrupted move
// from the recorded proof instead of adopting an unrelated file by length alone.
#[tokio::test]
async fn manual_move_journals_full_length_payload_and_recovers() {
    if let Some(work) = std::env::var_os(CHILD_WORK_DIR).map(PathBuf::from) {
        let state = work.join("state");
        let source = payload(&work.join("source"));
        let destination = payload(&work.join("destination"));
        let destination_root = work.join("destination");
        let recorded_state = state.clone();
        let mut actor = start_with_copy_hook(&state, move |step| {
            if step == RelocateStep::SourceRemoved {
                assert!(!source.exists());
                assert_eq!(
                    fs::metadata(&destination).unwrap().len(),
                    u64::from(PIECE_LEN) * 2
                );
                let saved = load_state(&recorded_state).unwrap();
                let entry = &saved.torrents[0];
                assert!(entry.interrupted_move_root.is_some());
                let copies = &entry.interrupted_move.as_ref().unwrap().off_length_copies;
                assert_eq!(copies.len(), 1, "full-length copy must be journaled");
                let (identity, len) = copies[&0];
                assert_eq!(len, u64::from(PIECE_LEN) * 2);
                // The journaled identity must match the destination file now present.
                let save =
                    nt_storage::bound::SaveDirectory::open_within(&destination_root, None, false)
                        .unwrap();
                let [directory, file] = Layout::path(0);
                let relative = std::path::Path::new("payload").join(&directory).join(&file);
                let evidence = save
                    .removal_entry_evidence(&relative)
                    .unwrap()
                    .expect("destination payload present");
                assert!(evidence.matches_identity(identity));
                assert_eq!(evidence.len, u64::from(PIECE_LEN) * 2);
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
    let id = create_full_torrent(work.path()).await;
    let source = payload(&work.path().join("source"));
    let expected = fs::read(&source).unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            concat!(
                module_path!(),
                "::manual_move_journals_full_length_payload_and_recovers"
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
    assert!(entry.interrupted_move.is_none());
    assert!(entry.interrupted_move_root.is_none());
    assert_eq!(fs::read(payload(&entry.save_path)).unwrap(), expected);
    actor.stop().await;
}

// A3: when the intent save's directory sync fails and both rollback attempts also fail,
// the disk-visible intent must stay reflected in memory and in the claims, and no payload
// may be mutated (the move must not start against an unsynced intent).
#[tokio::test]
async fn manual_move_intent_publish_failure_keeps_the_disk_visible_intent() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let destination = work.path().join("destination");
    let mut actor = start_goals_actor(&state, None).await;
    let (id, source) = add_seeding(&mut actor, work.path(), 43).await;
    let source_payload = payload(&source);

    actor.sync_state_dir = |_| Err(io::Error::other("injected sync failure"));
    actor.publish_state = |dir, st| {
        if st.torrents[0].interrupted_move_root.is_none() {
            return Err(io::Error::other("injected rollback publish failure"));
        }
        publish_state(dir, st)
    };

    let (reply, result) = oneshot::channel();
    actor.begin_move(id, destination.clone(), None, reply).await;
    let error = await_command_reply(&mut actor, result).await.unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Io);

    // The disk-visible intent is retained in memory and on disk.
    let entry = &actor.entries[actor.find(id).unwrap()];
    assert!(entry.interrupted_move_root.is_some());
    assert!(entry.interrupted_move.is_some());
    assert!(!entry.moving);
    let stored = load_state(&state).unwrap();
    assert!(stored.torrents[0].interrupted_move_root.is_some());
    assert!(stored.torrents[0].interrupted_move.is_some());

    // No payload was moved or created.
    assert!(source_payload.exists());
    assert!(!destination.exists());

    // The destination root claim is retained: a single-file "payload" at the destination
    // overlaps the interrupted-move root and must be rejected, not silently reused.
    let conflict = add_paused(&mut actor, &destination, torrent("payload", 99))
        .await
        .unwrap_err();
    assert_eq!(conflict.code, CommandErrorCode::InvalidState);
    actor.stop().await;
}

// A full-length single-file torrent whose payload is entirely present at the source.
async fn create_full_torrent(work: &Path) -> TorrentId {
    let source = work.join("source");
    let built = data::build(
        &source,
        "payload",
        &Layout::uniform(1, u64::from(PIECE_LEN) * 2),
        PIECE_LEN,
        535,
    )
    .unwrap();
    let state = work.join("state");
    let mut actor = start_goals_actor(&state, None).await;
    let CommandOutcome::Added { id } = actor
        .command(Command::AddTorrent {
            source: MetainfoSource::Bytes(built.torrent),
            root_name: None,
            path_mappings: Vec::new(),
            incomplete_path: None,
            save_path: source.clone(),
            paused: true,
            preallocation: Some(Preallocation::None),
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    actor.stop().await;
    id
}

// Mirrors `move_recovery::start_with_copy_hook`: forces a cross-device copy so the move
// stages through the copy path and journals the full-length destination identity.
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

async fn move_to_destination(actor: &mut Actor, id: TorrentId, work: &Path) -> CommandResult {
    let (reply, result) = oneshot::channel();
    actor
        .begin_move(id, work.join("destination"), None, reply)
        .await;
    await_command_reply(actor, result).await
}
