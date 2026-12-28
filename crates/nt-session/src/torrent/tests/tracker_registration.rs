use crate::trackers::Cmd;

use super::*;

async fn tracker_session(state_dir: Option<PathBuf>) -> (Session, mpsc::Receiver<Cmd>) {
    let session = Session::new(SessionConfig {
        state_dir,
        ..session_config()
    })
    .await
    .expect("session without listeners");
    let (trackers, commands) = Trackers::test_channel();
    session.shared.network.send_modify(|current| {
        Arc::get_mut(current.as_mut().expect("offline network"))
            .expect("no socket tasks")
            .trackers = Some(trackers);
    });
    (session, commands)
}

pub(super) fn magnet_actor(
    session: &Session,
    dir: &Path,
    info_hash: Id20,
) -> (Actor, mpsc::UnboundedReceiver<IoEvent>) {
    let magnet = Magnet::parse(&format!(
        "magnet:?xt=urn:btih:{info_hash}&tr=https://one.example/announce&tr=https://two.example/announce"
    ))
    .expect("magnet");
    magnet_actor_for(session, dir, magnet)
}

pub(super) fn magnet_actor_for(
    session: &Session,
    dir: &Path,
    magnet: Magnet,
) -> (Actor, mpsc::UnboundedReceiver<IoEvent>) {
    let shared = &session.shared;
    let placeholder = Arc::new(nt_storage::FileStorage::new(
        dir.to_path_buf(),
        nt_storage::StorageLayout::new(Vec::new(), 1).expect("empty layout"),
        Arc::clone(&shared.files),
    ));
    let (tx, _) = mpsc::channel(8);
    shared
        .register(magnet.info_hash, tx.clone())
        .expect("register magnet");
    let (stats_tx, _) = watch::channel(TorrentStats::new(TorrentState::FetchingMetadata, 0, 0));
    let (meta_tx, _) = watch::channel(None);
    let (actor, io, _) = make_actor(
        Arc::clone(shared),
        Origin::Magnet {
            magnet,
            placeholder,
            preallocation: Preallocation::Sparse,
            symlinks: SymlinkPolicy::Skip,
            output_check: None,
            allowed_save_root: None,
            save_location: Default::default(),
            file_priorities: Vec::new(),
            select_files_before_download: true,
            confirmed_magnet_start_paused: None,
            defer_check_for_move: false,
            tracker_override: None,
            pending_added_at: None,
            output_mutations: None,
        },
        dir.to_path_buf(),
        tx,
        stats_tx,
        meta_tx,
    );
    (actor, io)
}

#[tokio::test]
async fn magnet_registers_with_unknown_privacy_and_syncs_verified_metadata() {
    for private in [false, true] {
        let (session, mut commands) = tracker_session(None).await;
        let dir = tempfile::tempdir().expect("save directory");
        let info = OwnedValue::dict()
            .with("name", "payload")
            .with("length", 1)
            .with("piece length", 16384)
            .with("pieces", nt_hash::sha1(b"x").0.to_vec())
            .with("private", i64::from(private))
            .to_bytes();
        let sha1 = nt_hash::sha1(&info);
        let sha256 = nt_hash::sha256(&info);
        let (mut actor, _) = magnet_actor(&session, dir.path(), sha1);
        actor.start_trackers();
        let Cmd::Add(reg) = commands.try_recv().expect("tracker registration") else {
            panic!("expected tracker registration");
        };
        assert_eq!(reg.info_hash.wire_id(), sha1);
        assert_eq!(reg.ctl.borrow().private, None);

        actor.adopt_saved_metadata(info.into(), sha1, sha256);
        assert_eq!(reg.ctl.borrow().private, Some(private));
        assert!(matches!(commands.try_recv(), Ok(Cmd::SyncRegistration(id)) if id == sha1));
    }
}

#[tokio::test]
async fn tracker_added_to_existing_torrent_requires_the_bound_udp_transport() {
    use nt_tracker::{TrackerClient, TrackerError, TrackerPolicy};

    let session = session().await;
    let cancel = session
        .shared
        .network()
        .expect("offline network")
        .cancel
        .clone();
    let driver = Trackers::spawn(crate::trackers::Params {
        client: TrackerClient::new_with_policy(
            Default::default(),
            TrackerPolicy {
                allow_local_trackers: true,
            },
        )
        .expect("tracker client"),
        udp: Vec::new(),
        block_udp: false,
        shared_udp_only: true,
        http_tasks: None,
        cancel,
        http_dual: false,
        min_interval: Duration::ZERO,
        scrape_interval: Duration::ZERO,
        announce_policy: watch::channel((true, false)).1,
        port: watch::channel(6881).1,
    });
    session.shared.network.send_modify(|current| {
        Arc::get_mut(current.as_mut().expect("offline network"))
            .expect("no socket tasks")
            .trackers = Some(driver.clone());
    });
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, _, _) = actor(&session, dir.path());
    actor.start_trackers();
    let id = actor.ctx.info_hash;
    assert!(driver.query(id).await.is_empty());

    let url = "udp://127.0.0.1:1/announce";
    let (reply, result) = oneshot::channel();
    actor
        .on_msg(TorrentMsg::ReplaceTrackers(
            vec![vec![url.to_owned()]],
            Arc::new(tokio::sync::Semaphore::new(1))
                .try_acquire_owned()
                .unwrap(),
            reply,
        ))
        .await;
    result.await.expect("tracker edit applied");
    let rows = driver.query(id).await;
    assert_eq!(rows.len(), 1, "the active driver must receive the edit");
    assert_eq!(rows[0].url, url);

    let last_error = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Some(error) = driver
                .query(id)
                .await
                .into_iter()
                .find_map(|row| row.last_error)
            {
                break error;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the edited tracker must announce");
    assert_eq!(last_error, TrackerError::NoAddressForFamily.to_string());
}

#[tokio::test]
async fn restored_magnet_confirmed_paused_registers_trackers_after_resume_and_check() {
    let root = tempfile::tempdir().expect("state and save directory");
    let (session, mut commands) = tracker_session(Some(root.path().to_path_buf())).await;
    let meta = metainfo();
    let id = meta.info_hash.wire_id();
    resume::save_info(&resume::dir(root.path()), id, &meta.raw_info_bytes()).expect("saved info");
    let (mut actor, mut io) = magnet_actor(&session, root.path(), id);

    actor.start_saved_metadata();
    actor.on_io(next_io(&mut io).await);
    assert!(actor.held_metadata.is_some());
    assert!(actor.paused);
    assert!(commands.try_recv().is_err());

    actor
        .confirm_file_selection(Vec::new(), true)
        .expect("confirm paused");
    actor.on_io(next_io(&mut io).await);
    assert!(actor.check_deferred);
    assert!(actor.upgrade_peers);
    assert_eq!(actor.state, TorrentState::Checking);
    assert!(commands.try_recv().is_err());

    actor.resume();
    actor.set_queued(false);
    assert!(!actor.paused);
    assert_eq!(actor.state, TorrentState::Checking);
    assert!(commands.try_recv().is_err());
    while actor.state == TorrentState::Checking {
        actor.on_io(next_io(&mut io).await);
    }
    assert_eq!(actor.state, TorrentState::Downloading);
    assert!(actor.queued && commands.try_recv().is_err());
    actor.set_queued(false);
    assert!(matches!(
        commands.try_recv(),
        Ok(Cmd::Add(reg)) if reg.info_hash.wire_id() == id && reg.ctl.borrow().private == Some(false)
    ));
    assert!(commands.try_recv().is_err());
}

pub(super) async fn next_io(io: &mut mpsc::UnboundedReceiver<IoEvent>) -> IoEvent {
    tokio::time::timeout(Duration::from_secs(5), io.recv())
        .await
        .expect("disk work completed")
        .expect("disk event")
}
