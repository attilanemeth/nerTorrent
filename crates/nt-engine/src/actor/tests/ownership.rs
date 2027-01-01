use super::removal::{add_paused, torrent};
use super::*;
use crate::actor::outputs::CheckOutcome;

async fn paused_fixture(actor: &mut Actor, root: &Path) -> TorrentId {
    fs::create_dir_all(root).unwrap();
    fs::write(root.join("payload"), b"x").unwrap();
    let CommandOutcome::Added { id } = add_paused(actor, root, torrent("payload", 1))
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    id
}

fn replace_payload(root: &Path) {
    // Keep the original inode alive so even filesystems that aggressively reuse
    // identities must give the replacement a distinct one.
    fs::rename(root.join("payload"), root.join("original")).unwrap();
    fs::write(root.join("payload"), b"y").unwrap();
}

#[tokio::test]
async fn host_directory_creation_refreshes_an_existing_paused_claim() {
    let work = tempfile::tempdir().unwrap();
    let base = work.path().canonicalize().unwrap();
    let root = base.join("new").join("payloads");
    let mut actor = offline_actor(base.join("state")).await;
    let CommandOutcome::Added { id } = add_paused(&mut actor, &root, torrent("payload", 1))
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    assert!(!root.exists());
    let (reply, result) = oneshot::channel();
    actor
        .handle(Msg::CreateSaveDirectory(
            SavePathScope {
                allowed_root: base,
                resolved_path: root.clone(),
            },
            reply,
        ))
        .await;
    result.await.unwrap().unwrap();
    assert!(root.is_dir());
    actor.command(Command::Recheck { id }).await.unwrap();
    assert!(!actor.outputs.is_frozen(id));
    assert!(actor.entries[0].paused);
    actor.stop().await;
}

#[tokio::test]
async fn stale_paused_activation_detects_replacement_before_starting_storage() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("payload");
    let mut actor = offline_actor(work.path().join("state")).await;
    let id = paused_fixture(&mut actor, &root).await;
    replace_payload(&root);

    let error = actor.command(Command::Recheck { id }).await.unwrap_err();
    assert_eq!(error.code, CommandErrorCode::InvalidState);
    assert!(actor.outputs.is_frozen(id));
    assert!(actor.entries[0].handle.is_none());
    assert!(actor.entries[0].paused);
    assert_eq!(fs::read(root.join("original")).unwrap(), b"x");
    assert_eq!(fs::read(root.join("payload")).unwrap(), b"y");

    // An explicit retry reconciles ownership before creating a new handle.
    actor.command(Command::Recheck { id }).await.unwrap();
    assert!(!actor.outputs.is_frozen(id));
    assert!(actor.entries[0].handle.is_some());
    assert!(actor.entries[0].paused);
    actor.stop().await;
}

#[tokio::test]
async fn mismatch_drains_old_handle_before_accepting_recovery_or_removal() {
    let work = tempfile::tempdir().unwrap();
    let root = work.path().join("payload");
    let mut actor = offline_actor(work.path().join("state")).await;
    let id = paused_fixture(&mut actor, &root).await;
    actor.command(Command::Recheck { id }).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let stats = actor.entries[0].handle.as_ref().unwrap().stats();
            if stats.verification == nt_session::VerificationState::Idle {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    replace_payload(&root);
    let outcome = actor.outputs.check_active(id, 64);
    assert!(matches!(outcome, CheckOutcome::Frozen(_)));
    actor.on_ownership_checked(Ok((id, outcome)));
    assert!(actor.entries[0].handle.is_none());
    assert!(actor.entries[0].error.is_some());
    assert_eq!(
        actor
            .command(Command::Recheck { id })
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::Busy
    );
    assert_eq!(
        actor
            .command(Command::Remove {
                id,
                delete_files: false
            })
            .await
            .unwrap_err()
            .code,
        CommandErrorCode::Busy
    );
    let stopped = actor.ownership.stops.join_next().await.unwrap();
    actor.on_ownership_stopped(stopped);
    actor.command(Command::Recheck { id }).await.unwrap();
    assert!(!actor.outputs.is_frozen(id));
    assert_eq!(fs::read(root.join("original")).unwrap(), b"x");
    actor.stop().await;
}
