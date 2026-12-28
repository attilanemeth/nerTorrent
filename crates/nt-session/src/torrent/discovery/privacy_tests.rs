use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use nt_bencode::OwnedValue as V;
use nt_core::{Id20, InfoHash};
use nt_metainfo::{Magnet, Metainfo};
use nt_storage::{FileStorage, Preallocation, StorageLayout, SymlinkPolicy};
use nt_tracker::scheduler::{AnnounceScheduler, SchedulerConfig};
use nt_tracker::{TrackerClient, TrackerError};
use nt_wire::pex::PeerFlags;
use tokio::sync::{mpsc, watch};

use super::super::{Conn, IoEvent, Origin, TorrentMsg, TorrentState, TorrentStats, make_actor};
use super::{ActiveTracker, Actor, Source, TrackerId};
use crate::{Session, dht, lsd, trackers};

const TRACKER: TrackerId = TrackerId::new(0).expect("tracker index");

#[tokio::test]
async fn identical_tracker_edit_waits_for_a_new_driver_ack_after_failure() {
    use std::{
        future::Future,
        pin::pin,
        task::{Context, Waker},
    };

    let session = Session::new(super::super::tests::session_config())
        .await
        .expect("session");
    let (driver, mut commands) = trackers::Trackers::test_channel();
    session.shared.network.send_modify(|current| {
        Arc::get_mut(current.as_mut().expect("offline network"))
            .expect("no socket tasks")
            .trackers = Some(driver);
    });
    let root = tempfile::tempdir().expect("save directory");
    let info = info(true, true, false);
    let mut actor = magnet_actor(&session, root.path(), &info, peer(6881));
    actor.start_trackers();
    let trackers::Cmd::Add(reg) = commands.try_recv().expect("registration") else {
        panic!("expected registration");
    };
    let tiers = vec![vec!["https://updated.example/announce".to_owned()]];
    let swarm = actor.ctx.info_hash;

    for ack in [None, Some(0)] {
        let mut edit = pin!(actor.replace_trackers(tiers.clone()));
        assert!(
            edit.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending(),
            "an unconfirmed edit must wait for the driver"
        );
        let trackers::Cmd::Replace(id, done) = commands.try_recv().expect("tracker edit") else {
            panic!("expected replacement");
        };
        assert_eq!(id, swarm);
        assert_eq!(*reg.tiers.borrow(), (1, tiers.clone()));
        done.send(ack).expect("actor waits for confirmation");
        assert_eq!(edit.await.is_ok(), ack.is_some());
    }

    actor.replace_trackers(tiers).await.expect("confirmed edit");
    assert!(matches!(
        commands.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
}

fn peer(port: u16) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], port))
}

fn info(private: bool, v1: bool, v2: bool) -> Bytes {
    let mut info = V::dict()
        .with("name", "payload")
        .with("piece length", 16384);
    if private {
        info = info.with("private", 1);
    }
    if v1 {
        info = info
            .with("length", 1)
            .with("pieces", nt_hash::sha1(b"x").0.to_vec());
    }
    if v2 {
        let file = V::dict()
            .with("length", 1)
            .with("pieces root", nt_hash::sha256(b"x").0.to_vec());
        info = info.with("meta version", 2).with(
            "file tree",
            V::dict().with("payload", V::dict().with("", file)),
        );
    }
    Bytes::from(info.to_bytes())
}

fn magnet_actor(session: &Session, root: &Path, info: &[u8], x_pe: SocketAddr) -> Actor {
    let hash = nt_hash::sha1(info);
    let magnet = Magnet::parse(&format!("magnet:?xt=urn:btih:{hash}&x.pe={x_pe}")).expect("magnet");
    actor_for_magnet(session, root, magnet)
}

fn actor_for_magnet(session: &Session, root: &Path, magnet: Magnet) -> Actor {
    let placeholder = Arc::new(FileStorage::new(
        root.to_path_buf(),
        StorageLayout::new(Vec::new(), 1).expect("empty layout"),
        Arc::clone(&session.shared.files),
    ));
    let (events, _) = mpsc::channel(8);
    let (stats, _) = watch::channel(TorrentStats::new(TorrentState::FetchingMetadata, 0, 0));
    let (metadata, _) = watch::channel(None);
    let (mut actor, _, _) = make_actor(
        Arc::clone(&session.shared),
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
        root.to_path_buf(),
        events,
        stats,
        metadata,
    );
    actor.paused = false;
    actor.queued = false;
    actor
}

fn existing_dial(actor: &mut Actor, addr: SocketAddr) -> u32 {
    let permit = actor.shared.admission.try_conn().expect("peer slot");
    if let Some(record) = actor.known.get_mut(&addr) {
        record.active = true;
    }
    actor.spawn_peer(
        addr,
        Conn::Outgoing {
            swarm_id: actor.ctx.info_hash,
            plaintext_only: true,
            order: [None, None],
        },
        permit,
        None,
    )
}

#[tokio::test]
async fn cached_private_magnet_does_not_dial_x_pe_or_manual_peers() {
    let session = Session::new(super::super::tests::session_config())
        .await
        .expect("session");
    let root = tempfile::tempdir().expect("save directory");
    let info = info(true, true, false);
    let x_pe = peer(6881);
    let manual = peer(6882);
    let mut actor = magnet_actor(&session, root.path(), &info, x_pe);
    assert_eq!(actor.known.get(&x_pe).expect("x.pe").source, Source::Magnet);
    actor.saved_metadata_pending = true;
    actor.connect_peers(super::super::maintenance::now());
    assert!(
        actor.peers.is_empty(),
        "wait for the cached info dictionary"
    );

    let saved = (info.clone(), nt_hash::sha1(&info), nt_hash::sha256(&info));
    actor.on_io(IoEvent::SavedMetadata {
        info: Some(saved),
        added_at: None,
    });
    assert!(actor.private);
    assert!(actor.known.get(&x_pe).is_none());
    actor.paused = false;
    actor.on_msg(TorrentMsg::AddPeers(vec![manual])).await;
    actor.connect_peers(super::super::maintenance::now());
    assert!(actor.known.get(&manual).is_none());
    assert!(actor.peers.is_empty());
}

#[tokio::test]
async fn finishing_the_cache_check_starts_trackers_if_live_metadata_won_the_race() {
    let session = Session::new(super::super::tests::session_config())
        .await
        .expect("session");
    let (trackers, _commands) = crate::trackers::Trackers::capture_completions();
    session.shared.network.send_modify(|current| {
        Arc::get_mut(current.as_mut().expect("offline network"))
            .expect("no socket tasks")
            .trackers = Some(trackers);
    });
    let root = tempfile::tempdir().expect("save directory");
    let info = info(true, true, false);
    let mut actor = magnet_actor(&session, root.path(), &info, peer(6881));
    actor.saved_metadata_pending = true;
    actor.fetch = None;
    actor.enable_private_discovery();
    actor.state = TorrentState::Downloading;
    actor.start_trackers();
    assert!(!actor.trackers_started);

    actor.on_io(IoEvent::SavedMetadata {
        info: None,
        added_at: None,
    });
    assert!(actor.trackers_started);
    assert_eq!(actor.ctl_tx.borrow().private, Some(true));
}

#[tokio::test]
async fn deferred_v2_magnet_tracker_registration_keeps_its_original_key_after_hybrid_join() {
    let session = Session::new(super::super::tests::session_config())
        .await
        .expect("session");
    let (_, port) = watch::channel(6881);
    let (_, announce_policy) = watch::channel((true, false));
    let driver = trackers::Trackers::spawn(trackers::Params {
        client: TrackerClient::new(Default::default()).expect("tracker client"),
        udp: Vec::new(),
        block_udp: true,
        shared_udp_only: false,
        http_tasks: None,
        cancel: session
            .shared
            .network()
            .expect("offline network")
            .cancel
            .clone(),
        http_dual: false,
        min_interval: Duration::ZERO,
        scrape_interval: Duration::ZERO,
        announce_policy,
        port,
    });
    session.shared.network.send_modify(|current| {
        Arc::get_mut(current.as_mut().expect("offline network"))
            .expect("no socket tasks")
            .trackers = Some(driver.clone());
    });

    let root = tempfile::tempdir().expect("save directory");
    let info = info(true, true, true);
    let v1 = nt_hash::sha1(&info);
    let v2 = nt_hash::sha256(&info);
    let url = "udp://tracker.example:80/announce";
    let magnet = Magnet::parse(&format!("magnet:?xt=urn:btmh:1220{v2}&tr={url}")).expect("magnet");
    let mut actor = actor_for_magnet(&session, root.path(), magnet);
    let key = actor.ctx.info_hash;
    assert_ne!(key, v1);
    actor.saved_metadata_pending = true;
    actor.start_trackers();
    assert!(!actor.trackers_started);
    actor.fetch = None;
    actor.enable_private_discovery();
    actor.join_hybrid_swarm(InfoHash::Hybrid { v1, v2 });
    actor.state = TorrentState::Downloading;
    actor.on_io(IoEvent::SavedMetadata {
        info: None,
        added_at: None,
    });

    let details = driver.query(key).await;
    assert_eq!(details.len(), 1, "registration must use the original v2 ID");
    assert_eq!(details[0].url, url);
    assert!(driver.query(v1).await.is_empty());

    driver.pause(key);
    let paused = driver.query(key).await;
    assert_eq!(paused.len(), 1);
    assert_eq!(paused[0].next_announce_in, None);
    driver.remove(key, actor.tracker_add_pending.take()).await;
    assert!(driver.query(key).await.is_empty());
    assert!(driver.query(v1).await.is_empty());
}

#[tokio::test]
async fn public_magnet_still_dials_manual_and_x_pe_candidates() {
    let session = Session::new(super::super::tests::session_config())
        .await
        .expect("session");
    let root = tempfile::tempdir().expect("save directory");
    let x_pe = peer(6881);
    let manual = peer(6882);
    let mut actor = magnet_actor(&session, root.path(), &info(false, true, false), x_pe);
    actor.on_msg(TorrentMsg::AddPeers(vec![manual])).await;
    actor.connect_peers(super::super::maintenance::now());
    assert!(!actor.private);
    assert!(actor.peers.values().any(|p| p.addr == x_pe && p.outgoing));
    assert!(actor.peers.values().any(|p| p.addr == manual && p.outgoing));
}

#[tokio::test]
async fn private_tracker_peer_batches_from_a_retired_binding_are_ignored() {
    let session = Session::new(super::super::tests::session_config())
        .await
        .expect("session");
    let root = tempfile::tempdir().expect("save directory");
    let info = info(true, true, false);
    let mut actor = magnet_actor(&session, root.path(), &info, peer(6881));
    actor.enable_private_discovery();

    let old = session.shared.network().expect("old network");
    actor.last_tracker = Some(TRACKER);
    let old_peer = peer(6882);
    let swarm_id = actor.ctx.info_hash;
    actor.add_candidates_from(vec![old_peer], Source::Tracker(TRACKER), true, swarm_id);
    assert!(actor.known.get(&old_peer).is_some());

    old.cancel.cancel();
    actor.replace_network(None);
    assert!(actor.known.get(&old_peer).is_none());
    assert!(actor.last_tracker.is_none());

    // Both drivers can call their first turn generation 1 for the same tracker index.
    let (_selection, rx) = watch::channel(Some(ActiveTracker {
        tracker: TRACKER,
        generation: 1,
    }));
    actor.tracker_selection = Some(rx);
    let batch = |network_cancel, tracker_epoch, addr| TorrentMsg::TrackerPeers {
        network_cancel,
        tracker: TRACKER,
        generation: Some(1),
        tracker_epoch,
        swarm_id,
        peers: vec![addr],
        local: true,
    };
    let epoch = actor.tracker_epoch;
    actor
        .on_msg(batch(old.cancel.clone(), epoch, old_peer))
        .await;
    assert!(actor.known.get(&old_peer).is_none());

    let current_cancel = tokio_util::sync::CancellationToken::new();
    actor
        .on_msg(batch(
            current_cancel.clone(),
            epoch.wrapping_sub(1),
            old_peer,
        ))
        .await;
    assert!(actor.known.get(&old_peer).is_none());

    let new_peer = peer(6883);
    actor.on_msg(batch(current_cancel, epoch, new_peer)).await;
    assert!(actor.known.get(&new_peer).is_some());
}

#[tokio::test]
async fn rebind_clears_retained_sightings_after_the_last_tracker_was_removed() {
    let session = Session::new(super::super::tests::session_config())
        .await
        .expect("session");
    let (driver, mut commands) = trackers::Trackers::test_channel();
    session.shared.network.send_modify(|current| {
        Arc::get_mut(current.as_mut().expect("offline network"))
            .expect("no socket tasks")
            .trackers = Some(driver);
    });
    let root = tempfile::tempdir().expect("save directory");
    let mut actor = magnet_actor(&session, root.path(), &info(true, true, false), peer(6881));
    let kept = "https://kept.example/announce".to_owned();
    actor.trackers = vec![vec![
        kept.clone(),
        "https://removed.example/announce".into(),
    ]];
    actor.start_trackers();
    assert!(matches!(commands.recv().await, Some(trackers::Cmd::Add(_))));

    let retained = TRACKER;
    let removed = TrackerId::new(1).expect("tracker index");
    let old_peer = peer(6882);
    let new_peer = peer(6883);
    let swarm = actor.ctx.info_hash;
    actor.on_tracker_peers(retained, None, swarm, vec![old_peer], true);
    actor.on_tracker_peers(removed, None, swarm, vec![peer(6884)], true);
    let (applied, ()) = tokio::join!(actor.replace_trackers(vec![vec![kept]]), async {
        let Some(trackers::Cmd::Replace(_, done)) = commands.recv().await else {
            panic!("expected tracker edit");
        };
        done.send(Some(retained.mask()))
            .expect("actor waits for replacement");
    });
    applied.expect("tracker edit applied");
    assert!(actor.last_tracker.is_none());
    assert!(
        actor
            .known
            .get(&old_peer)
            .is_some_and(|info| info.supplied_by(retained, swarm))
    );

    session
        .shared
        .network()
        .expect("old binding")
        .cancel
        .cancel();
    let rebound = Session::new(super::super::tests::session_config())
        .await
        .expect("new binding");
    actor.replace_network(rebound.shared.network());
    // The new driver assigned the retained endpoint's old index to a different tracker.
    actor.on_tracker_peers(retained, None, swarm, vec![new_peer], true);
    actor.enable_private_discovery();
    assert!(actor.known.get(&old_peer).is_none());
    assert!(
        actor
            .known
            .get(&new_peer)
            .is_some_and(|info| info.supplied_by(retained, swarm))
    );
}

#[tokio::test]
async fn queued_replies_survive_an_unrelated_edit_but_not_source_index_reuse() {
    let session = Session::new(super::super::tests::session_config())
        .await
        .expect("session");
    let (driver, mut commands) = trackers::Trackers::test_channel();
    session.shared.network.send_modify(|current| {
        Arc::get_mut(current.as_mut().expect("offline network"))
            .expect("no socket tasks")
            .trackers = Some(driver);
    });
    let root = tempfile::tempdir().expect("save directory");
    let mut actor = magnet_actor(&session, root.path(), &info(false, true, false), peer(6881));
    let kept = "https://kept.example/announce".to_owned();
    actor.trackers = vec![vec![
        kept.clone(),
        "https://removed.example/announce".into(),
    ]];
    actor.start_trackers();
    let Some(trackers::Cmd::Add(reg)) = commands.recv().await else {
        panic!("expected registration");
    };
    let network = session.shared.network().expect("binding");
    let swarm_id = actor.ctx.info_hash;
    let previous_epoch = actor.tracker_epoch;
    let reused = TrackerId::new(1).expect("tracker index");
    let old_kept_peer = peer(6885);
    let old_removed_peer = peer(6886);
    let new_peer = peer(6887);
    let batch = |tracker, tracker_epoch, addr| TorrentMsg::TrackerPeers {
        network_cancel: network.cancel.clone(),
        tracker,
        tracker_epoch,
        swarm_id,
        generation: None,
        peers: vec![addr],
        local: true,
    };
    let (events, mut queued) = mpsc::channel(3);
    let replacement = vec![vec![kept, "https://replacement.example/announce".into()]];
    let (applied, ()) = tokio::join!(actor.replace_trackers(replacement), async {
        let Some(trackers::Cmd::Replace(_, done)) = commands.recv().await else {
            panic!("expected tracker edit");
        };
        events
            .send(batch(TRACKER, previous_epoch, old_kept_peer))
            .await
            .expect("queued retained reply");
        events
            .send(batch(reused, previous_epoch, old_removed_peer))
            .await
            .expect("queued removed reply");
        let new_epoch = reg.tiers.borrow().0;
        events
            .send(batch(reused, new_epoch, new_peer))
            .await
            .expect("queued new reply");
        done.send(Some(TRACKER.mask()))
            .expect("actor waits for replacement");
    });
    applied.expect("tracker edit applied");
    while let Ok(message) = queued.try_recv() {
        actor.on_msg(message).await;
    }
    assert!(
        actor
            .known
            .get(&old_kept_peer)
            .is_some_and(|info| info.supplied_by(TRACKER, swarm_id))
    );
    assert!(actor.known.get(&old_removed_peer).is_none());
    assert!(
        actor
            .known
            .get(&new_peer)
            .is_some_and(|info| info.supplied_by(reused, swarm_id))
    );
}

#[tokio::test]
async fn resolved_private_magnet_stops_discovery_and_retires_untracked_dials() {
    let session = Session::new(super::super::tests::session_config())
        .await
        .expect("session");
    let (dht, mut dht_commands) = dht::DhtHandle::test_channel();
    let (lsd, mut lsd_commands) = lsd::LsdHandle::test_channel();
    session.shared.network.send_modify(|current| {
        let network =
            Arc::get_mut(current.as_mut().expect("offline network")).expect("no socket tasks");
        network.dhts[0] = Some(dht);
        network.lsd = Some(lsd);
    });

    let root = tempfile::tempdir().expect("save directory");
    let info = info(true, true, false);
    let (x_pe, lsd_addr, pex_addr, tracker_addr) = (peer(6881), peer(6882), peer(6883), peer(6884));
    let dht_addr = SocketAddr::from(([93, 184, 216, 34], 6881));
    let mut actor = magnet_actor(&session, root.path(), &info, x_pe);
    let swarm = actor.ctx.info_hash;
    actor.start_discovery();
    assert!(matches!(dht_commands.try_recv(), Ok(dht::Cmd::Track(..))));
    assert!(matches!(lsd_commands.try_recv(), Ok(lsd::Cmd::Track(..))));

    actor
        .on_msg(TorrentMsg::DhtPeers(swarm, vec![dht_addr]))
        .await;
    actor
        .on_msg(TorrentMsg::LsdPeers(swarm, vec![lsd_addr]))
        .await;
    let dht_peer = existing_dial(&mut actor, dht_addr);
    actor.on_pex_peers(
        dht_peer,
        vec![
            (pex_addr, PeerFlags::default()),
            (tracker_addr, PeerFlags::default()),
        ],
    );
    let pex_peer = existing_dial(&mut actor, pex_addr);
    // A tracker independently returned this address, even though PEX owns its budget slot.
    actor.on_tracker_peers(TRACKER, None, swarm, vec![tracker_addr], true);
    let tracker_peer = existing_dial(&mut actor, tracker_addr);
    let ctx = Arc::clone(&actor.ctx);
    actor.awaiting_file_selection = false;

    actor.adopt_saved_metadata(info.clone(), nt_hash::sha1(&info), nt_hash::sha256(&info));

    assert!(actor.private && ctx.is_private());
    assert!(matches!(dht_commands.try_recv(), Ok(dht::Cmd::Untrack(h)) if h == swarm));
    assert!(matches!(lsd_commands.try_recv(), Ok(lsd::Cmd::Untrack(h)) if h == swarm));
    assert!(actor.peers[&dht_peer].closing && actor.peers[&pex_peer].closing);
    assert!(!actor.peers[&tracker_peer].closing);
    for addr in [dht_addr, lsd_addr, pex_addr, x_pe] {
        assert!(actor.known.get(&addr).is_none());
        assert!(!actor.candidates.contains(&addr));
    }

    actor
        .on_msg(TorrentMsg::DhtPeers(swarm, vec![dht_addr]))
        .await;
    actor
        .on_msg(TorrentMsg::LsdPeers(swarm, vec![lsd_addr]))
        .await;
    actor.on_pex_peers(tracker_peer, vec![(pex_addr, PeerFlags::default())]);
    assert_eq!(actor.known.len(), 1, "late discovery batches were ignored");
}

#[tokio::test]
async fn private_magnet_first_announce_failure_retires_incoming_on_backup_selection() {
    let session = Session::new(super::super::tests::session_config())
        .await
        .expect("session");
    let root = tempfile::tempdir().expect("save directory");
    let info = info(true, true, false);
    let mut actor = magnet_actor(&session, root.path(), &info, peer(6881));
    actor.awaiting_file_selection = false;
    let (selection, rx) = watch::channel(None);
    actor.tracker_selection = Some(rx);

    let mut scheduler = AnnounceScheduler::new(SchedulerConfig::default());
    let now = super::super::maintenance::now();
    let tiers = [
        "https://first.example/announce",
        "https://backup.example/announce",
    ]
    .map(|url| vec![url.parse().expect("tracker URL")])
    .to_vec();
    let swarm = actor.swarm_hash;
    assert!(scheduler.add_torrent_with_privacy(swarm, tiers, None, 0, now));
    let first = scheduler.poll(now).expect("first announce");
    let first_index = first.tracker_index();

    let incoming = existing_dial(&mut actor, peer(6882));
    let inbound = actor.peers.get_mut(&incoming).expect("incoming peer");
    inbound.outgoing = false;
    inbound.connected = true;
    inbound.source = Source::Incoming;
    actor.adopt_saved_metadata(info.clone(), nt_hash::sha1(&info), nt_hash::sha256(&info));
    assert!(actor.private);
    assert!(
        !actor.peers[&incoming].closing,
        "first announce still in flight"
    );

    scheduler.set_privacy(swarm.wire_id(), true, None);
    scheduler.on_response(first, Err(&TrackerError::Timeout), now);
    let backup = scheduler.poll(now).expect("backup announce");
    assert_ne!(first_index, backup.tracker_index());
    selection.send_replace(Some(ActiveTracker {
        tracker: TrackerId::new(backup.tracker_index()).expect("backup index"),
        generation: 1,
    }));
    actor.sync_private_tracker();

    assert!(actor.peers[&incoming].closing, "backup has been selected");
}

#[tokio::test]
async fn private_tracker_failover_clears_all_peers_before_the_replacement_replies() {
    let session = Session::new(super::super::tests::session_config())
        .await
        .expect("session");
    let root = tempfile::tempdir().expect("save directory");
    let meta =
        Arc::new(Metainfo::from_info_bytes(&info(true, true, false)).expect("private metainfo"));
    let (mut actor, _, _, _) =
        super::super::tests::actor_with_metainfo(&session, root.path(), meta);
    let swarm = actor.ctx.info_hash;
    let (selection, rx) = watch::channel(None);
    actor.tracker_selection = Some(rx);

    let mut scheduler = AnnounceScheduler::new(SchedulerConfig::default());
    let now = super::super::maintenance::now();
    let tiers = [
        "https://first.example/announce",
        "https://backup.example/announce",
    ]
    .map(|url| vec![url.parse().expect("tracker URL")])
    .to_vec();
    let incoming_addr = peer(6883);
    let incoming = existing_dial(&mut actor, incoming_addr);
    let inbound = actor.peers.get_mut(&incoming).expect("incoming peer");
    inbound.outgoing = false;
    inbound.connected = true;
    inbound.source = Source::Incoming;

    assert!(scheduler.add_torrent_with_privacy(InfoHash::V1(swarm), tiers, Some(true), 0, now));
    let first = scheduler.poll(now).expect("primary announce");
    scheduler.on_response(
        first.clone(),
        Ok(&nt_tracker::AnnounceResponse {
            interval: 300,
            ..Default::default()
        }),
        now,
    );
    let tracker = TrackerId::new(first.tracker_index()).expect("primary index");
    selection.send_replace(Some(ActiveTracker {
        tracker,
        generation: 1,
    }));
    let old_addr = peer(6881);
    let retry_addr = peer(6882);
    actor.on_tracker_peers(tracker, Some(1), swarm, vec![old_addr, retry_addr], true);
    assert!(!actor.peers[&incoming].closing, "first tracker selection");
    actor.known.set_retry(&retry_addr, now);
    let old = existing_dial(&mut actor, old_addr);

    let now = now + Duration::from_secs(300);
    let regular = scheduler.poll(now).expect("working tracker reannounce");
    assert_eq!(regular.tracker_index(), first.tracker_index());
    scheduler.on_response(regular, Err(&TrackerError::Timeout), now);
    let backup = scheduler.poll(now).expect("fallback announce");
    let next = TrackerId::new(backup.tracker_index()).expect("backup index");
    assert_ne!(tracker, next);
    selection.send_replace(Some(ActiveTracker {
        tracker: next,
        generation: 2,
    }));
    actor.sync_private_tracker();

    assert!(actor.peers[&old].closing);
    assert!(actor.peers[&incoming].closing);
    assert!(actor.admit_incoming(incoming_addr, Id20([3; 20])));
    assert!(actor.known.get(&old_addr).is_none());
    assert!(actor.known.get(&retry_addr).is_none());
    assert!(actor.known.due(now).is_empty());
    assert!(actor.candidates.is_empty());

    actor.on_tracker_peers(tracker, Some(1), swarm, vec![retry_addr], true);
    assert!(actor.known.get(&retry_addr).is_none());
    actor.on_tracker_peers(next, Some(2), swarm, vec![old_addr], true);
    let replacement = existing_dial(&mut actor, old_addr);
    actor
        .on_msg(TorrentMsg::Peer(old, super::super::PeerEvent::Disconnected))
        .await;
    assert!(!actor.peers[&replacement].closing);
    assert!(
        actor
            .known
            .get(&old_addr)
            .expect("replacement address")
            .active
    );
}

#[tokio::test]
async fn private_hybrid_magnet_retires_a_dial_authorized_only_in_the_other_swarm() {
    let session = Session::new(super::super::tests::session_config())
        .await
        .expect("session");
    let root = tempfile::tempdir().expect("save directory");
    let info = info(true, true, true);
    let v1 = nt_hash::sha1(&info);
    let v2 = nt_hash::sha256(&info);
    let v2_swarm = InfoHash::V2(v2).wire_id();
    let magnet = Magnet::parse(&format!("magnet:?xt=urn:btih:{v1}&xt=urn:btmh:1220{v2}"))
        .expect("hybrid magnet");
    let mut actor = actor_for_magnet(&session, root.path(), magnet);
    assert_eq!(actor.ctx.info_hash, v1);
    let addr = SocketAddr::from(([93, 184, 216, 34], 6881));
    actor.on_msg(TorrentMsg::DhtPeers(v1, vec![addr])).await;
    let dial = existing_dial(&mut actor, addr);
    assert_eq!(actor.peers[&dial].source, Source::Dht);
    actor.on_tracker_peers(TRACKER, None, v2_swarm, vec![addr], true);
    actor.awaiting_file_selection = false;

    actor.adopt_saved_metadata(info, v1, v2);

    assert!(actor.private);
    assert!(actor.peers[&dial].closing);
    assert_eq!(actor.peers[&dial].source, Source::Dht);
    let known = actor.known.get(&addr).expect("tracker-supplied v2 address");
    assert_eq!(known.swarm_id, v2_swarm);
    assert!(!known.active);
    actor.connect_peers(super::super::maintenance::now());
    assert!(
        actor
            .peers
            .values()
            .any(|peer| { !peer.closing && peer.addr == addr && peer.swarm_id == v2_swarm })
    );
}

#[tokio::test]
async fn private_flag_applies_to_v2_and_hybrid_torrent_files() {
    let session = Session::new(super::super::tests::session_config())
        .await
        .expect("session");
    let root = tempfile::tempdir().expect("save directory");
    for v1 in [false, true] {
        let meta = Arc::new(Metainfo::from_info_bytes(&info(true, v1, true)).expect("v2 metainfo"));
        assert_eq!(matches!(meta.info_hash, InfoHash::Hybrid { .. }), v1);
        let (mut actor, _, _, _) =
            super::super::tests::actor_with_metainfo(&session, root.path(), meta);
        actor.on_msg(TorrentMsg::AddPeers(vec![peer(6881)])).await;
        assert!(actor.ctx.is_private());
        assert!(actor.candidates.is_empty());
    }
}

#[tokio::test]
async fn replacing_private_trackers_disconnects_peers_only_when_their_tracker_is_removed() {
    use crate::trackers::Cmd;

    let session = Session::new(super::super::tests::session_config())
        .await
        .expect("session");
    let (driver, mut commands) = trackers::Trackers::test_channel();
    session.shared.network.send_modify(|current| {
        Arc::get_mut(current.as_mut().expect("offline network"))
            .expect("no socket tasks")
            .trackers = Some(driver);
    });
    let root = tempfile::tempdir().expect("save directory");
    let meta =
        Arc::new(Metainfo::from_info_bytes(&info(true, true, false)).expect("private metainfo"));
    let (mut actor, _, _, _) =
        super::super::tests::actor_with_metainfo(&session, root.path(), meta);
    let old = "https://old.example/announce".to_owned();
    let new = "https://new.example/announce".to_owned();
    actor.trackers = vec![vec![old.clone()]];
    actor.start_trackers();
    let Cmd::Add(reg) = commands.recv().await.expect("registration") else {
        panic!("expected registration")
    };
    let swarm = actor.ctx.info_hash;
    let turn = ActiveTracker {
        tracker: TRACKER,
        generation: 1,
    };
    reg.active_tracker.send_replace(Some(turn));
    let addr = peer(6881);
    actor.on_tracker_peers(TRACKER, Some(1), swarm, vec![addr], true);
    let connection = existing_dial(&mut actor, addr);

    let (applied, ()) = tokio::join!(
        actor.replace_trackers(vec![vec![new.clone()], vec![old]]),
        async {
            let Cmd::Replace(id, done) = commands.recv().await.expect("driver receives new tiers")
            else {
                panic!("expected replacement")
            };
            assert_eq!(id, swarm);
            done.send(Some(TRACKER.mask()))
                .expect("actor waits for replacement");
        },
    );
    applied.expect("tracker edit applied");
    assert!(!actor.peers[&connection].closing);

    let (applied, ()) = tokio::join!(actor.replace_trackers(vec![vec![new]]), async {
        let Cmd::Replace(_, done) = commands.recv().await.expect("driver receives removal") else {
            panic!("expected replacement")
        };
        reg.active_tracker.send_replace(None);
        done.send(Some(0)).expect("actor waits for replacement");
    },);
    applied.expect("tracker edit applied");
    assert!(actor.peers[&connection].closing);
    assert!(actor.known.get(&addr).is_none());
    let replacement = ActiveTracker {
        tracker: TRACKER,
        generation: 2,
    };
    reg.active_tracker.send_replace(Some(replacement));
    actor.on_tracker_peers(TRACKER, Some(1), swarm, vec![addr], true);
    assert!(
        actor.known.get(&addr).is_none(),
        "late peers from the old URL are ignored"
    );
    actor.on_tracker_peers(TRACKER, Some(2), swarm, vec![peer(6882)], true);
    assert!(actor.known.get(&peer(6882)).is_some());
}

#[tokio::test]
async fn private_metadata_that_fails_validation_still_stops_dht_and_lsd() {
    let session = Session::new(super::super::tests::session_config())
        .await
        .expect("session");
    let (dht, mut dht_commands) = dht::DhtHandle::test_channel();
    let (lsd, mut lsd_commands) = lsd::LsdHandle::test_channel();
    session.shared.network.send_modify(|current| {
        let network =
            Arc::get_mut(current.as_mut().expect("offline network")).expect("no socket tasks");
        network.dhts[0] = Some(dht);
        network.lsd = Some(lsd);
    });
    let root = tempfile::tempdir().expect("save directory");
    let info = info(true, true, false);
    let mut actor = magnet_actor(&session, root.path(), &info, peer(6881));
    let swarm = actor.ctx.info_hash;
    actor.start_discovery();
    assert!(matches!(dht_commands.try_recv(), Ok(dht::Cmd::Track(..))));
    assert!(matches!(lsd_commands.try_recv(), Ok(lsd::Cmd::Track(..))));
    // A magnet file index outside the real file list makes the validation fail.
    actor.magnet_file_priorities = vec![(1_000, crate::torrent::Priority::Normal)];
    actor.awaiting_file_selection = false;

    actor.adopt_saved_metadata(info.clone(), nt_hash::sha1(&info), nt_hash::sha256(&info));

    assert_eq!(actor.state, TorrentState::Error);
    assert!(actor.private && actor.ctx.is_private());
    assert!(matches!(dht_commands.try_recv(), Ok(dht::Cmd::Untrack(h)) if h == swarm));
    assert!(matches!(lsd_commands.try_recv(), Ok(lsd::Cmd::Untrack(h)) if h == swarm));
}
