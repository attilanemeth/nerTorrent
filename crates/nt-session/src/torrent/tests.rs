use nt_bencode::OwnedValue;
use nt_storage::bound::SaveDirectory;

use super::*;
use crate::session::{layout_for, stat_fn};
use crate::trackers::Trackers;
use crate::{Session, SessionConfig, UtpPolicy};

mod verify_write;

fn metainfo() -> Arc<Metainfo> {
    let info = OwnedValue::dict()
        .with("name", "payload")
        .with("length", 1)
        .with("piece length", 16384)
        .with("pieces", nt_hash::sha1(b"x").0.to_vec());
    let encoded = OwnedValue::dict().with("info", info).to_bytes();
    Arc::new(Metainfo::from_bytes(&encoded).expect("test metainfo"))
}

pub(super) fn session_config() -> SessionConfig {
    SessionConfig {
        listen_addr: None,
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        utp: UtpPolicy::Disabled,
        ..SessionConfig::default()
    }
}

async fn session() -> Session {
    Session::new(session_config())
        .await
        .expect("session without listeners")
}

fn actor(
    session: &Session,
    dir: &Path,
) -> (
    Actor,
    mpsc::Receiver<TorrentMsg>,
    mpsc::UnboundedReceiver<IoEvent>,
    watch::Receiver<TorrentStats>,
) {
    actor_with_metainfo(session, dir, metainfo())
}

pub(super) fn actor_with_metainfo(
    session: &Session,
    dir: &Path,
    meta: Arc<Metainfo>,
) -> (
    Actor,
    mpsc::Receiver<TorrentMsg>,
    mpsc::UnboundedReceiver<IoEvent>,
    watch::Receiver<TorrentStats>,
) {
    let shared = &session.shared;
    let ih = meta.info_hash.wire_id();
    let symlinks = SymlinkPolicy::Skip;
    let preallocation = Preallocation::Sparse;
    let root = SaveDirectory::open(dir).expect("save directory");
    let prepared = layout_for(&meta, symlinks)
        .expect("layout")
        .output_path_keys_in(&root)
        .expect("bound layout");
    let storage = shared.bound_storage(prepared, preallocation);
    let stat = stat_fn(&storage);
    let (guard, released) = shared.output_guard(ih);
    let (selection, selective) = shared.selective(ih, Arc::clone(&storage));
    let bound = Bound {
        storage,
        guard: Arc::clone(&guard),
    };
    let storage = Arc::new(crate::guard::GuardedStorage::new(selective, guard));
    let (tx, rx) = mpsc::channel(8);
    shared
        .register(meta.info_hash, tx.clone())
        .expect("register");
    let (stats_tx, stats_rx) = watch::channel(TorrentStats::new(TorrentState::Checking, 1, 1));
    let (meta_tx, _) = watch::channel(Some(Arc::clone(&meta)));
    let (actor, io_rx, _) = make_actor(
        Arc::clone(shared),
        Origin::Torrent {
            meta,
            storage,
            released,
            stat,
            selection,
            bound,
            preallocation,
            symlinks,
        },
        dir.to_path_buf(),
        tx,
        stats_tx,
        meta_tx,
    );
    (actor, rx, io_rx, stats_rx)
}

fn rates(stats: &watch::Receiver<TorrentStats>) -> (u64, u64) {
    let stats = stats.borrow();
    (stats.download_rate, stats.upload_rate)
}

pub(super) fn spawn_peer_without_transport(actor: &mut Actor) -> u32 {
    let permit = actor.shared.admission.try_conn().expect("peer slot");
    // The empty transport plan reports Disconnected without opening a socket.
    actor.spawn_peer(
        SocketAddr::from(([127, 0, 0, 1], 1)),
        Conn::Outgoing {
            swarm_id: actor.ctx.info_hash,
            plaintext_only: true,
            order: [None, None],
        },
        permit,
        None,
    )
}

#[tokio::test(start_paused = true)]
async fn rate_samples_use_elapsed_time_and_survive_state_publications() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, _, stats) = actor(&session, dir.path());
    let start = tokio::time::Instant::now().into_std();
    actor.ctx.downloaded.store(600, Ordering::Relaxed);
    actor.ctx.uploaded.store(300, Ordering::Relaxed);
    actor.publish_tick(start);
    assert_eq!(rates(&stats), (0, 0));

    let first = start + Duration::from_millis(750);
    actor.publish_tick(first);
    assert_eq!(rates(&stats), (800, 400));
    actor.publish();
    actor.publish();
    assert_eq!(rates(&stats), (800, 400));

    actor.ctx.downloaded.store(800, Ordering::Relaxed);
    actor.ctx.uploaded.store(700, Ordering::Relaxed);
    actor.publish();
    actor.publish_tick(first + Duration::from_millis(249));
    assert_eq!(rates(&stats), (800, 400));
    assert_eq!(stats.borrow().uploaded, 700);

    let second = first + Duration::from_millis(500);
    actor.publish_tick(second);
    assert_eq!(rates(&stats), (400, 800));
    actor.publish_tick(second + Duration::from_secs(1));
    assert_eq!(rates(&stats), (0, 0));
    let quiet = second + Duration::from_secs(10);
    actor.publish_tick(quiet);
    actor.ctx.downloaded.store(875, Ordering::Relaxed);
    actor.ctx.uploaded.store(850, Ordering::Relaxed);
    actor.publish_tick(quiet + Duration::from_millis(250));
    assert_eq!(rates(&stats), (300, 600));
}

#[tokio::test(start_paused = true)]
async fn last_peer_disconnect_publishes_zero_rates_and_final_totals_before_the_tick() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, mut rx, _io_rx, mut stats) = actor(&session, dir.path());
    let ih = actor.ctx.info_hash;
    let key = spawn_peer_without_transport(&mut actor);
    actor.on_peer(
        key,
        PeerEvent::Connected {
            peer_id: crate::generate_peer_id(),
            swarm_id: ih,
            encrypted: false,
            fell_back: false,
            transport: TransportKind::Tcp,
            transport_fell_back: false,
        },
    );
    actor.ctx.downloaded.store(700, Ordering::Relaxed);
    actor.ctx.uploaded.store(500, Ordering::Relaxed);
    let now = tokio::time::Instant::now().into_std();
    actor.publish_tick(now + Duration::from_secs(1));
    assert_eq!(stats.borrow_and_update().peers, 1);
    assert_eq!(rates(&stats), (700, 500));

    actor.ctx.downloaded.store(740, Ordering::Relaxed);
    actor.ctx.uploaded.store(520, Ordering::Relaxed);
    actor.on_msg(rx.recv().await.expect("peer disconnected"));
    assert!(stats.has_changed().expect("actor still alive"));
    let snapshot = stats.borrow_and_update().clone();
    assert_eq!(snapshot.peers, 0);
    assert_eq!((snapshot.downloaded, snapshot.uploaded), (740, 520));
    assert_eq!(
        (snapshot.total_downloaded, snapshot.total_uploaded),
        (740, 520)
    );
    assert_eq!(rates(&stats), (0, 0));

    actor.publish_tick(now + Duration::from_secs(2));
    assert_eq!(rates(&stats), (0, 0));
}

#[tokio::test]
async fn failed_dial_keeps_the_periodic_publication() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, mut rx, _io_rx, mut stats) = actor(&session, dir.path());
    spawn_peer_without_transport(&mut actor);
    actor.on_tick(super::maintenance::now());
    assert_eq!(stats.borrow_and_update().connecting, 1);
    actor.on_msg(rx.recv().await.expect("dial failed"));
    assert!(!stats.has_changed().expect("actor still alive"));
    actor.on_tick(super::maintenance::now());
    assert_eq!(stats.borrow_and_update().connecting, 0);
}

#[tokio::test]
async fn verified_download_notifies_tracker_once_before_the_tick() {
    let mut session = session().await;
    let (trackers, mut completed) = Trackers::capture_completions();
    Arc::get_mut(&mut session.shared)
        .expect("no listeners")
        .trackers = Some(trackers);
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _rx, _io_rx, _) = actor(&session, dir.path());
    let ih = actor.ctx.info_hash;
    actor.set_queued(false);
    actor.set_state(TorrentState::Downloading);
    actor.start_trackers();
    assert_eq!(completed(ih), 0);

    actor.picker.set_have(PieceIndex(0));
    actor.on_complete();
    assert_eq!(completed(ih), 1);
    assert_eq!(actor.ctl_tx.borrow().left, 0);
    actor.lengths_ok = true;
    actor.on_complete();
    actor.on_tick(super::maintenance::now());
    assert_eq!(completed(ih), 0);
}

#[tokio::test]
async fn found_complete_check_releases_the_download_share_before_the_tick() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _rx, _io_rx, stats) = actor(&session, dir.path());
    // A check of a running torrent does not hand its slot back to the queue.
    actor.set_queued(false);
    actor.slot_pending = false;
    assert_eq!(session.shared.downloading_count(), 1);

    actor.picker.set_have(PieceIndex(0));
    actor.lengths_ok = true;
    actor.finish_check();
    assert_eq!(stats.borrow().state, TorrentState::Seeding);
    assert_eq!(session.shared.downloading_count(), 0);
}

#[tokio::test]
async fn changed_reports_watch_closure_after_shutdown() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let mut handle = session
        .add_shared_torrent_async_with_options(
            metainfo(),
            dir.path(),
            crate::AddTorrentOptions::default(),
        )
        .await
        .expect("add torrent");
    handle.shutdown().await;
    // A final unseen publication may still be available after shutdown.
    let changed = tokio::time::timeout(Duration::from_secs(1), async {
        while handle.changed().await {}
    })
    .await;
    assert!(changed.is_ok(), "stats watch stayed open");
}

mod maintenance;

#[tokio::test(start_paused = true)]
async fn completion_and_last_upload_wake_the_queue_after_actor_publication() {
    use crate::queue_task::Msg;

    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, mut rx, _io, stats) = actor(&session, dir.path());
    let ih = actor.ctx.info_hash;
    let queue = session.shared.queue.clone();
    actor.set_queued(false);
    actor.set_state(TorrentState::Downloading);
    actor.publish();
    queue.register(ih, actor.ctx.events.clone(), actor.queue_stats.subscribe());
    assert!(
        queue
            .request(|ack| Msg::ShareRatio(ih, Some(1.0), ack))
            .await
    );
    assert_eq!(
        queue.view(&ih).expect("registered download").position,
        Some(0)
    );
    let start = tokio::time::Instant::now();

    actor.picker.set_have(PieceIndex(0));
    actor.lengths_ok = true;
    actor.on_complete();
    assert_eq!(stats.borrow().state, TorrentState::Seeding);
    // Let the real queue process its notification with the paused clock held in place.
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    assert_eq!(queue.view(&ih).expect("registered seed").position, None);

    let key = spawn_peer_without_transport(&mut actor);
    actor.on_peer(
        key,
        PeerEvent::Connected {
            peer_id: crate::generate_peer_id(),
            swarm_id: ih,
            encrypted: false,
            fell_back: false,
            transport: TransportKind::Tcp,
            transport_fell_back: false,
        },
    );
    actor.ctx.uploaded.store(1, Ordering::Relaxed);
    actor.on_peer(key, PeerEvent::Disconnected);
    assert_eq!(stats.borrow().total_uploaded, 1);
    let mut paused = false;
    for _ in 0..10 {
        tokio::task::yield_now().await;
        while let Ok(msg) = rx.try_recv() {
            if let TorrentMsg::Control(Ctl::Pause, _) = msg {
                paused = true;
            }
        }
    }
    assert!(paused, "last upload did not wake the ratio goal");
    assert_eq!(tokio::time::Instant::now(), start);
    drop(actor);
    queue.close().await;
}
