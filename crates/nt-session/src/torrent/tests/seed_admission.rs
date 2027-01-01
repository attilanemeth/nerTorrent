use super::*;
use crate::trackers::Cmd;
use crate::{dht, lsd};

fn make_seed(actor: &mut Actor) {
    actor.state = TorrentState::Seeding;
    actor.picker.set_have(PieceIndex(0));
    actor.check_deferred = false;
    actor.durable = true;
    actor.lengths_ok = true;
}

#[tokio::test]
async fn standby_preserves_discovery_and_avoids_pause_checkpoint_churn() {
    let session = session().await;
    let (trackers, mut tracker_commands) = Trackers::test_channel();
    let (dht, mut dht_commands) = dht::DhtHandle::test_channel();
    let (lsd, mut lsd_commands) = lsd::LsdHandle::test_channel();
    session.shared.network.send_modify(|current| {
        let network = Arc::get_mut(current.as_mut().unwrap()).unwrap();
        network.trackers = Some(trackers);
        network.dhts[0] = Some(dht);
        network.lsd = Some(lsd);
    });
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _, _, stats) = actor(&session, dir.path());
    make_seed(&mut actor);
    actor.apply_pause();
    assert!(actor.queued && !actor.paused);
    assert!(stats.borrow().is_active_seeding());
    assert!(!actor.payload_upload_allowed());
    assert!(matches!(tracker_commands.try_recv(), Ok(Cmd::Add(_))));
    assert!(matches!(dht_commands.try_recv(), Ok(dht::Cmd::Track(..))));
    assert!(matches!(lsd_commands.try_recv(), Ok(lsd::Cmd::Track(..))));

    actor.ckpt.dirty = false;
    actor.ckpt.urgent = false;
    actor.set_queued(false);
    assert!(actor.payload_upload_allowed());
    actor.set_queued(true);
    assert!(!actor.payload_upload_allowed());
    assert!(actor.trackers_started && actor.dht_tracked && actor.lsd_tracked);
    assert!(tracker_commands.try_recv().is_err());
    assert!(dht_commands.try_recv().is_err());
    assert!(lsd_commands.try_recv().is_err());
    assert!(!actor.ckpt.dirty && !actor.ckpt.urgent);
    assert!(actor.queue_stats.seeding_since().is_some());

    actor.pause();
    assert!(!actor.seed_available());
    assert!(matches!(tracker_commands.try_recv(), Ok(Cmd::Pause(_))));
    assert!(!actor.dht_tracked && !actor.lsd_tracked);
}

#[tokio::test]
async fn standby_demotion_waits_for_peer_ack_and_keeps_the_connection() {
    let session = session().await;
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _, _, _) = actor(&session, dir.path());
    make_seed(&mut actor);
    actor.set_queued(false);
    let key = connect_peer(&mut actor, 7);
    let (tx, commands) = peer_cmd::channel(&actor.shared.memory);
    actor.peers.get_mut(&key).unwrap().tx = tx;
    let generation = actor.queue_generation;
    let (reply, mut ack) = oneshot::channel();
    actor
        .on_msg(TorrentMsg::Control(
            Ctl::Queue {
                held: true,
                generation,
                force: false,
            },
            reply,
        ))
        .await;
    assert!(ack.try_recv().is_err());
    assert!(!actor.peers[&key].closing);
    assert!(
        actor.peers[&key]
            .counters
            .upload_suspended
            .load(Ordering::Acquire)
    );
    let epoch = loop {
        if let Some(PeerCmd::SuspendUploads(epoch)) = commands.recv().await {
            break epoch;
        }
    };
    actor.on_peer(key, PeerEvent::Interested(true));
    assert!(
        !actor.peers[&key].unchoked,
        "racing interest must not reopen a held upload gate"
    );
    actor.on_peer(key, PeerEvent::UploadSuspended(epoch));
    assert!(ack.try_recv().is_ok());
    assert!(actor.peers.contains_key(&key));
    actor.set_queued(false);
    assert!(
        !actor.peers[&key]
            .counters
            .upload_suspended
            .load(Ordering::Acquire)
    );
    assert!(actor.peers[&key].unchoked);
}

#[tokio::test(start_paused = true)]
async fn silent_interest_and_stalled_upload_work_have_no_unbounded_protection() {
    let session = session().await;
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _, _, _) = actor(&session, dir.path());
    make_seed(&mut actor);
    actor.set_queued(false);
    let key = connect_peer(&mut actor, 9);
    actor.on_peer(key, PeerEvent::Interested(true));
    assert!(actor.peers[&key].unchoked);
    let now = super::super::maintenance::now();
    assert!(actor.seed_admission(now).interested);
    assert!(!actor.seed_admission(now).uploading);

    actor.peers[&key]
        .counters
        .upload_work
        .store(1, Ordering::Release);
    actor.sample_seed_activity(now);
    assert!(actor.seed_admission(now).uploading);
    tokio::time::advance(Duration::from_secs(6)).await;
    let later = super::super::maintenance::now();
    actor.sample_seed_activity(later);
    assert!(!actor.seed_admission(later).uploading);
    assert!(actor.seed_admission(later).interested);
}

#[tokio::test]
async fn new_upload_activity_refuses_a_stale_idle_demotion_before_acknowledgement() {
    let session = session().await;
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _, _, _) = actor(&session, dir.path());
    make_seed(&mut actor);
    actor.set_queued(false);
    let key = connect_peer(&mut actor, 10);
    assert!(
        !actor
            .seed_admission(super::super::maintenance::now())
            .uploading
    );
    // Useful work begins after the policy selected this idle victim.
    actor.peers[&key]
        .counters
        .upload_work
        .store(1, Ordering::Release);
    let generation = actor.queue_generation;
    let (reply, mut ack) = oneshot::channel();
    actor
        .on_msg(TorrentMsg::Control(
            Ctl::Queue {
                held: true,
                generation,
                force: false,
            },
            reply,
        ))
        .await;
    assert!(ack.try_recv().is_ok());
    assert!(
        !actor.queued,
        "the current grant remains occupied after refusal"
    );
    assert!(
        actor
            .seed_admission(super::super::maintenance::now())
            .uploading
    );
    assert!(
        !actor.peers[&key]
            .counters
            .upload_suspended
            .load(Ordering::Acquire)
    );
    assert!(actor.seed_hold.is_none());
}

#[tokio::test]
async fn forced_capacity_reduction_drains_productive_seed_and_requires_current_generation() {
    let session = session().await;
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _, _, stats) = actor(&session, dir.path());
    make_seed(&mut actor);
    actor.set_queued(false);
    let queue_stats = actor.queue_stats.subscribe();
    let key = connect_peer(&mut actor, 11);
    let (tx, commands) = peer_cmd::channel(&actor.shared.memory);
    actor.peers.get_mut(&key).unwrap().tx = tx;
    actor.peers[&key]
        .counters
        .upload_work
        .store(1, Ordering::Release);
    assert!(
        actor
            .seed_admission(super::super::maintenance::now())
            .uploading
    );

    let generation = actor.queue_generation;
    let (reply, mut stale_ack) = oneshot::channel();
    actor
        .on_msg(TorrentMsg::Control(
            Ctl::Queue {
                held: true,
                generation: generation.wrapping_sub(1),
                force: true,
            },
            reply,
        ))
        .await;
    assert!(stale_ack.try_recv().is_ok());
    assert!(!actor.queued, "force must not bypass the generation check");
    assert!(actor.payload_upload_allowed());
    assert!(actor.seed_hold.is_none());

    let (reply, mut ack) = oneshot::channel();
    actor
        .on_msg(TorrentMsg::Control(
            Ctl::Queue {
                held: true,
                generation,
                force: true,
            },
            reply,
        ))
        .await;
    assert!(
        actor.queued,
        "capacity reductions apply despite productive uploads"
    );
    let published = *queue_stats.borrow();
    assert_eq!(
        published,
        published.with_queue_hold(true),
        "publish the actual internal hold before acknowledging"
    );
    assert!(!actor.payload_upload_allowed());
    assert!(
        actor.peers[&key]
            .counters
            .upload_suspended
            .load(Ordering::Acquire)
    );
    assert!(
        stats.borrow().is_active_seeding(),
        "standby stays available"
    );
    assert!(
        ack.try_recv().is_err(),
        "held state alone cannot release the seat"
    );
    let epoch = loop {
        if let Some(PeerCmd::SuspendUploads(epoch)) = commands.recv().await {
            break epoch;
        }
    };
    actor.on_peer(key, PeerEvent::UploadSuspended(epoch.wrapping_sub(1)));
    assert!(
        ack.try_recv().is_err(),
        "only the matching barrier can release the seat"
    );
    actor.peers[&key]
        .counters
        .upload_work
        .store(0, Ordering::Release);
    actor.on_peer(key, PeerEvent::UploadSuspended(epoch));
    assert!(ack.try_recv().is_ok());
    assert!(actor.queued && !actor.peers[&key].closing);
}

#[tokio::test(start_paused = true)]
async fn negotiation_is_bounded_and_removal_overrides_standby() {
    let session = session().await;
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _, _, _) = actor(&session, dir.path());
    make_seed(&mut actor);
    actor.set_queued(false);
    let key = connect_peer(&mut actor, 8);
    let first = actor.seed_negotiating_until.unwrap();
    tokio::time::advance(Duration::from_secs(2)).await;
    actor.begin_seed_negotiation();
    assert_eq!(actor.seed_negotiating_until, Some(first));
    tokio::time::advance(Duration::from_secs(4)).await;
    assert!(
        actor
            .seed_admission(super::super::maintenance::now())
            .negotiating_until
            .is_none()
    );

    actor.set_queued(true);
    let (reply, _prepared) = oneshot::channel();
    actor.prepare_payload_removal(reply);
    actor.set_queued(false);
    assert!(actor.paused && !actor.seed_available());
    assert!(!actor.payload_upload_allowed());
    assert!(actor.peers[&key].closing);
    assert!(
        !actor.payload_io_drained(),
        "standby is not deletion quiescence"
    );
    actor.removal.take();
    actor.apply_pause();
    assert!(
        actor.seed_available(),
        "failed removal restores the current grant state"
    );
}
