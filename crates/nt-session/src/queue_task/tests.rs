use super::*;

#[test]
fn restored_ranks_do_not_admit_unbound_entries_or_revoke_running_checks() {
    let mut task = task();
    task.mgr.set_config(QueueConfig {
        active_checking: 1,
        ..QueueConfig::unlimited()
    });
    let hashes = [Id20([1; 20]), Id20([2; 20]), Id20([3; 20])];
    let batch = Arc::new(());
    task.on_msg(
        Msg::ReserveRestoreOrder(hashes.to_vec(), Arc::clone(&batch)),
        &mut Vec::new(),
    );
    assert!(task.entries.is_empty());
    assert!(task.mgr.download_order().is_empty());
    let mut small = register(&mut task, hashes[2], TorrentState::Checking, true);
    let now = task.clock.borrow().at;
    task.step_at(now, Duration::ZERO);
    take_grant(&mut small, 0).send(()).unwrap();
    small.stats.send_modify(|snap| snap.queued = false);
    let mut second = register(&mut task, hashes[1], TorrentState::Checking, true);
    let mut first = register(&mut task, hashes[0], TorrentState::Checking, true);
    task.step_at(now, Duration::ZERO);
    assert!(
        controls(&mut small.rx).is_empty(),
        "late binding revoked an admitted check"
    );
    assert!(controls(&mut first.rx).is_empty());
    assert!(controls(&mut second.rx).is_empty());
    assert_eq!(task.mgr.download_order(), &[QId(0), QId(1), QId(2)]);
    small
        .stats
        .send_modify(|snap| snap.state = TorrentState::Downloading);
    task.step_at(now, Duration::ZERO);
    take_grant(&mut first, 0).send(()).unwrap();
    assert!(
        controls(&mut second.rx).is_empty(),
        "pending checks lost reserved FIFO order"
    );
    task.on_msg(Msg::ReleaseRestoreOrder(batch), &mut Vec::new());
    assert!(task.restore_order.is_empty());
}

#[test]
fn cancelled_restore_ranks_leave_runtime_adds_at_the_tail() {
    let mut task = task();
    let batch = Arc::new(());
    let hashes = [Id20([1; 20]), Id20([2; 20]), Id20([3; 20])];
    task.on_msg(
        Msg::ReserveRestoreOrder(hashes.to_vec(), Arc::clone(&batch)),
        &mut Vec::new(),
    );
    let _ready = register(&mut task, hashes[1], TorrentState::Checking, true);
    task.on_msg(Msg::ReleaseRestoreOrder(batch), &mut Vec::new());
    assert!(task.restore_order.is_empty());
    assert_eq!(task.entries.len(), 1);
    let _retry = register(&mut task, hashes[0], TorrentState::Checking, true);
    let _later = register(&mut task, hashes[2], TorrentState::Checking, true);
    assert_eq!(task.mgr.download_order(), &[QId(1), QId(3), QId(4)]);
}

#[test]
fn readiness_order_does_not_replace_saved_download_positions() {
    let mut task = task();
    let hashes = [Id20([1; 20]), Id20([2; 20]), Id20([3; 20])];
    for (hash, position) in hashes.into_iter().zip([2, 0, 1]) {
        task.saved.insert(
            hash,
            Saved {
                position: Some(position),
                ..Saved::default()
            },
        );
    }
    task.on_msg(
        Msg::ReserveRestoreOrder(hashes.to_vec(), Arc::new(())),
        &mut Vec::new(),
    );
    let _first_ready = register(&mut task, hashes[0], TorrentState::Checking, true);
    let _second_ready = register(&mut task, hashes[2], TorrentState::Checking, true);
    let _last_ready = register(&mut task, hashes[1], TorrentState::Checking, true);
    assert_eq!(task.mgr.download_order(), &[QId(1), QId(2), QId(0)]);
}

#[test]
fn partial_startup_snapshots_preserve_unbound_saved_ranks_until_batch_finishes() {
    let mut task = task();
    let hashes = [Id20([1; 20]), Id20([2; 20])];
    for (hash, position) in hashes.into_iter().zip([0, 7]) {
        task.saved.insert(
            hash,
            Saved {
                position: Some(position),
                ..Saved::default()
            },
        );
    }
    let batch = Arc::new(());
    task.on_msg(
        Msg::ReserveRestoreOrder(hashes.to_vec(), Arc::clone(&batch)),
        &mut Vec::new(),
    );
    let _ready = register(&mut task, hashes[1], TorrentState::Checking, true);
    task.snapshot(Duration::ZERO);
    assert_eq!(task.saved[&hashes[0]].position, Some(0));
    assert_eq!(task.saved[&hashes[1]].position, Some(7));
    task.on_msg(Msg::ReleaseRestoreOrder(batch), &mut Vec::new());
    task.snapshot(Duration::ZERO);
    assert_eq!(task.saved[&hashes[1]].position, Some(0));
}

#[test]
fn interrupted_first_start_does_not_persist_readiness_as_user_order() {
    let mut task = task();
    let hashes = [Id20([1; 20]), Id20([2; 20])];
    let batch = Arc::new(());
    task.on_msg(
        Msg::ReserveRestoreOrder(hashes.to_vec(), Arc::clone(&batch)),
        &mut Vec::new(),
    );
    let _ready = register(&mut task, hashes[1], TorrentState::Checking, true);
    task.snapshot(Duration::ZERO);
    assert!(
        !task.saved.contains_key(&hashes[0]),
        "unbound reservations persisted phantom records"
    );
    assert_eq!(
        task.saved[&hashes[1]].position, None,
        "a crash would put the later ready hash first"
    );
    task.on_msg(Msg::ReleaseRestoreOrder(batch), &mut Vec::new());
    task.snapshot(Duration::ZERO);
    assert_eq!(task.saved[&hashes[1]].position, Some(0));
}

#[test]
fn restored_ready_checks_use_configured_capacity_above_four() {
    let mut task = task();
    task.mgr.set_config(QueueConfig {
        active_checking: 6,
        ..QueueConfig::default()
    });
    let hashes: Vec<_> = (0..9).map(|index| Id20([index; 20])).collect();
    task.on_msg(
        Msg::ReserveRestoreOrder(hashes.clone(), Arc::new(())),
        &mut Vec::new(),
    );
    // The first reserved hash stays unbound. Ready checks still use all six
    // configured slots; neither preparation workers nor reservations cap them.
    let mut ready: Vec<_> = hashes[1..]
        .iter()
        .map(|&hash| register(&mut task, hash, TorrentState::Checking, true))
        .collect();
    let now = task.clock.borrow().at;
    task.step_at(now, Duration::ZERO);
    for (index, torrent) in ready.iter_mut().enumerate() {
        if index < 6 {
            take_grant(torrent, 0).send(()).unwrap();
        } else {
            assert!(controls(&mut torrent.rx).is_empty());
        }
    }
}

#[test]
fn explicit_queue_move_supersedes_an_unfinished_restore_batch() {
    let mut task = task();
    let hashes = [Id20([1; 20]), Id20([2; 20]), Id20([3; 20])];
    task.on_msg(
        Msg::ReserveRestoreOrder(hashes.to_vec(), Arc::new(())),
        &mut Vec::new(),
    );
    let _first = register(&mut task, hashes[0], TorrentState::Downloading, true);
    let _third = register(&mut task, hashes[2], TorrentState::Downloading, true);
    let (reply, _) = oneshot::channel();
    task.on_msg(Msg::Move(hashes[0], Move::Bottom, reply), &mut Vec::new());
    assert!(task.restore_order.is_empty());
    let _late = register(&mut task, hashes[1], TorrentState::Downloading, true);
    assert_eq!(task.mgr.download_order(), &[QId(2), QId(0), QId(3)]);
}

#[tokio::test]
async fn close_ends_the_task_and_later_requests_fail_at_once() {
    let h = spawn(Settings {
        config: QueueConfig::unlimited(),
        share_ratio_limit: None,
        seed_time_limit: None,
        state_dir: None,
    })
    .await;
    h.close().await;
    assert!(h.tx.is_closed());
    assert!(!h.request(|r| Msg::AutoManaged(IH, true, r)).await);
    h.close().await; // a second close returns
}

const IH: Id20 = Id20([7; 20]);

fn settings() -> Settings {
    Settings {
        config: QueueConfig::unlimited(),
        share_ratio_limit: None,
        seed_time_limit: None,
        state_dir: None,
    }
}

fn task() -> Task {
    Task::new(settings(), HashMap::new(), Arc::default(), Arc::default())
}

struct Reg {
    tx: mpsc::Sender<TorrentMsg>,
    rx: mpsc::Receiver<TorrentMsg>,
    stats: watch::Sender<Snap>,
    swarm: watch::Sender<Option<SwarmSource>>,
}

impl Reg {
    fn new(state: TorrentState, queued: bool, capacity: usize) -> (Self, watch::Receiver<Snap>) {
        let (tx, rx) = mpsc::channel(capacity);
        let mut stats = TorrentStats::new(state, 8, 1 << 20);
        stats.queued = queued;
        let mut stats = Snap::from(&stats);
        if matches!(state, TorrentState::Seeding | TorrentState::Finished) && !queued {
            stats.seed.since = Some(Duration::ZERO);
        }
        let (stats, stats_rx) = watch::channel(stats);
        (
            Self {
                tx,
                rx,
                stats,
                swarm: watch::channel(None).0,
            },
            stats_rx,
        )
    }
}

/// Registers a torrent (as the session does) in `state`, held back as a new one is.
fn register(task: &mut Task, ih: Id20, state: TorrentState, queued: bool) -> Reg {
    let (reg, stats) = Reg::new(state, queued, 16);
    task.on_msg(
        Msg::Register {
            ih,
            tx: reg.tx.clone(),
            stats,
            swarm: reg.swarm.subscribe(),
        },
        &mut Vec::new(),
    );
    reg
}

fn controls(rx: &mut mpsc::Receiver<TorrentMsg>) -> Vec<Ctl> {
    let mut out = Vec::new();
    while let Ok(m) = rx.try_recv() {
        if let TorrentMsg::Control(c, reply) = m {
            let _ = reply.send(());
            out.push(c);
        }
    }
    out
}

fn take_grant(reg: &mut Reg, generation: u64) -> oneshot::Sender<()> {
    let TorrentMsg::Control(ctl, ack) = reg.rx.try_recv().expect("expected queue grant") else {
        panic!("expected queue control");
    };
    assert_eq!(
        ctl,
        Ctl::Queue {
            held: false,
            generation,
            force: false,
        }
    );
    ack
}

#[test]
fn incoming_replacement_waits_for_seed_release_without_blocking_a_check() {
    let mut t = task();
    t.mgr.set_config(QueueConfig {
        active_seeds: 1,
        ..QueueConfig::default()
    });
    let mut incumbent = register(&mut t, IH, TorrentState::Seeding, false);
    let mut waiting = register(&mut t, Id20([8; 20]), TorrentState::Seeding, true);
    let now = t.clock.borrow().at;
    t.step_at(now, Duration::ZERO);
    waiting
        .stats
        .send_modify(|snap| snap.seed_admission.incoming = true);
    t.step_at(now, Duration::ZERO);
    let TorrentMsg::Control(Ctl::Queue { held: true, .. }, release) = incumbent
        .rx
        .try_recv()
        .expect("idle seed must be displaced immediately")
    else {
        panic!("expected seed standby control");
    };
    assert!(
        waiting.rx.is_empty(),
        "replacement used a slot before release"
    );

    let mut checking = register(&mut t, Id20([9; 20]), TorrentState::Checking, true);
    t.step_at(now, Duration::ZERO);
    take_grant(&mut checking, 0).send(()).unwrap();
    assert!(waiting.rx.is_empty());

    // Applying the hold closes the upload gate, but previously admitted writes
    // still own the slot until the actor acknowledges that they have drained.
    incumbent.stats.send_modify(|snap| snap.queued = true);
    t.step_at(now, Duration::ZERO);
    assert!(
        waiting.rx.is_empty(),
        "a draining upload still owns its slot"
    );
    release.send(()).unwrap();
    t.step_at(now, Duration::ZERO);
    take_grant(&mut waiting, 0).send(()).unwrap();
}

#[test]
fn an_unrelated_delayed_demotion_does_not_hold_a_free_seed_slot() {
    let mut t = task();
    t.mgr.set_config(QueueConfig {
        active_seeds: 2,
        ..QueueConfig::default()
    });
    let mut stalled = register(&mut t, IH, TorrentState::Seeding, false);
    let mut released = register(&mut t, Id20([8; 20]), TorrentState::Seeding, false);
    let first = register(&mut t, Id20([9; 20]), TorrentState::Seeding, true);
    let mut second = register(&mut t, Id20([10; 20]), TorrentState::Seeding, true);
    let now = t.clock.borrow().at;
    t.step_at(now, Duration::ZERO);
    second
        .stats
        .send_modify(|snap| snap.seed_admission.incoming = true);
    t.step_at(now, Duration::ZERO);
    first
        .stats
        .send_modify(|snap| snap.seed_admission.incoming = true);
    t.step_at(now + Duration::from_secs(1), Duration::ZERO);
    let _delayed_release = stalled.rx.try_recv().unwrap();
    let TorrentMsg::Control(Ctl::Queue { held: true, .. }, release) =
        released.rx.try_recv().unwrap()
    else {
        panic!("expected the other idle seed to be demoted");
    };
    assert!(first.rx.is_empty());
    assert!(second.rx.is_empty());

    released.stats.send_modify(|snap| snap.queued = true);
    release.send(()).unwrap();
    t.step_at(now + Duration::from_secs(1), Duration::ZERO);
    take_grant(&mut second, 0).send(()).unwrap();
    assert!(
        first.rx.is_empty(),
        "the older, higher-ID request must get the free slot"
    );
}

#[test]
fn a_grant_in_flight_reserves_capacity_until_the_actor_releases_it() {
    let mut t = task();
    t.mgr.set_config(QueueConfig {
        active_seeds: 1,
        ..QueueConfig::default()
    });
    let mut first = register(&mut t, IH, TorrentState::Seeding, true);
    let mut waiting = register(&mut t, Id20([8; 20]), TorrentState::Seeding, true);
    let now = t.clock.borrow().at;
    t.step_at(now, Duration::ZERO);
    let first_grant = take_grant(&mut first, 0);
    waiting
        .stats
        .send_modify(|snap| snap.seed_admission.incoming = true);
    t.step_at(now, Duration::ZERO);
    assert!(
        waiting.rx.is_empty(),
        "unapplied grant was double-allocated"
    );
    first.stats.send_modify(|snap| snap.queued = false);
    first_grant.send(()).unwrap();
    t.step_at(now, Duration::ZERO);
    let TorrentMsg::Control(Ctl::Queue { held: true, .. }, release) = first.rx.try_recv().unwrap()
    else {
        panic!("expected the superseded grant to be released");
    };
    assert!(waiting.rx.is_empty());
    first.stats.send_modify(|snap| snap.queued = true);
    release.send(()).unwrap();
    t.step_at(now, Duration::ZERO);
    take_grant(&mut waiting, 0).send(()).unwrap();
}

#[test]
fn sustained_seed_pressure_logs_at_most_once_per_minute() {
    let mut t = task();
    t.mgr.set_config(QueueConfig {
        active_seeds: 1,
        ..QueueConfig::default()
    });
    let incumbent = register(&mut t, IH, TorrentState::Seeding, false);
    let waiting = register(&mut t, Id20([8; 20]), TorrentState::Seeding, true);
    let start = t.clock.borrow().at;
    incumbent
        .stats
        .send_modify(|snap| snap.seed_admission.uploading = true);
    waiting
        .stats
        .send_modify(|snap| snap.seed_admission.incoming = true);
    t.step_at(start, Duration::ZERO);
    assert_eq!(t.last_pressure_log, Some(start));
    for seconds in 1..60 {
        let now = start + Duration::from_secs(seconds);
        t.step_at(now, Duration::ZERO);
        assert_eq!(t.last_pressure_log, Some(start));
    }
    let now = start + PRESSURE_LOG_INTERVAL;
    t.step_at(now, Duration::ZERO);
    assert_eq!(t.last_pressure_log, Some(now));
    let pressure = t.mgr.seed_pressure(now);
    assert_eq!(pressure.configured_slots, 1);
    assert_eq!(pressure.eligible_seeds, 2);
    assert_eq!(pressure.estimated_needed, 2);
}

#[test]
fn delayed_release_cannot_consume_an_unserved_requests_lease_or_fifo_position() {
    let mut t = task();
    t.mgr.set_config(QueueConfig {
        active_seeds: 1,
        ..QueueConfig::default()
    });
    let mut incumbent = register(&mut t, IH, TorrentState::Seeding, false);
    let younger = register(&mut t, Id20([8; 20]), TorrentState::Seeding, true);
    let mut older = register(&mut t, Id20([9; 20]), TorrentState::Seeding, true);
    let start = t.clock.borrow().at;
    t.step_at(start, Duration::ZERO);
    older
        .stats
        .send_modify(|snap| snap.seed_admission.incoming = true);
    t.step_at(start, Duration::ZERO);
    let TorrentMsg::Control(Ctl::Queue { held: true, .. }, release) =
        incumbent.rx.try_recv().unwrap()
    else {
        panic!("expected idle eviction")
    };
    younger
        .stats
        .send_modify(|snap| snap.seed_admission.incoming = true);
    t.step_at(start + Duration::from_secs(1), Duration::ZERO);
    let after_delay = start + Duration::from_secs(61);
    t.step_at(after_delay, Duration::ZERO);
    assert!(
        t.mgr.is_active(QId(2)),
        "the older request has not been served"
    );
    assert!(!t.mgr.seed_is_protected(QId(2), after_delay));
    assert!(older.rx.is_empty());
    assert!(younger.rx.is_empty());
    let pressure = t.seed_pressure(after_delay);
    assert_eq!(
        (pressure.protected_transfers, pressure.pending_requests),
        (1, 2)
    );
    assert_eq!(pressure.estimated_needed, 3);

    incumbent.stats.send_modify(|snap| snap.queued = true);
    release.send(()).unwrap();
    t.step_at(after_delay, Duration::ZERO);
    let grant = take_grant(&mut older, 0);
    assert!(younger.rx.is_empty());
    let applied = after_delay + Duration::from_secs(7);
    t.step_at(applied, Duration::ZERO);
    assert!(!t.mgr.seed_is_protected(QId(2), applied));
    older.stats.send_modify(|snap| {
        snap.queued = false;
        snap.seed_admission.incoming = false;
        snap.seed_admission.interested = true;
    });
    grant.send(()).unwrap();
    t.step_at(applied, Duration::ZERO);
    assert_eq!(
        t.mgr.next_evaluation(),
        Some(applied + crate::queue::SEED_NEGOTIATION_GRACE)
    );
    t.step_at(
        applied + crate::queue::SEED_NEGOTIATION_GRACE,
        Duration::ZERO,
    );
    assert!(matches!(
        older.rx.try_recv().unwrap(),
        TorrentMsg::Control(Ctl::Queue { held: true, .. }, _)
    ));
    assert!(
        younger.rx.is_empty(),
        "the next grant still needs a release ACK"
    );
}

#[test]
fn cancelled_pregrant_demand_does_not_take_a_waiters_turn() {
    let mut t = task();
    t.mgr.set_config(QueueConfig {
        active_seeds: 1,
        ..QueueConfig::default()
    });
    let mut incumbent = register(&mut t, IH, TorrentState::Seeding, false);
    let cancelled = register(&mut t, Id20([8; 20]), TorrentState::Seeding, true);
    let mut waiting = register(&mut t, Id20([9; 20]), TorrentState::Seeding, true);
    let now = t.clock.borrow().at;
    t.step_at(now, Duration::ZERO);
    cancelled
        .stats
        .send_modify(|snap| snap.seed_admission.incoming = true);
    t.step_at(now, Duration::ZERO);
    let TorrentMsg::Control(_, release) = incumbent.rx.try_recv().unwrap() else {
        panic!("expected eviction")
    };
    cancelled
        .stats
        .send_modify(|snap| snap.seed_admission.incoming = false);
    waiting
        .stats
        .send_modify(|snap| snap.seed_admission.incoming = true);
    incumbent.stats.send_modify(|snap| snap.queued = true);
    release.send(()).unwrap();
    t.step_at(now + Duration::from_secs(1), Duration::ZERO);
    assert!(cancelled.rx.is_empty());
    take_grant(&mut waiting, 0).send(()).unwrap();
}

#[test]
fn closed_demotion_reply_is_not_proof_that_live_uploads_drained() {
    let mut t = task();
    t.mgr.set_config(QueueConfig {
        active_seeds: 1,
        ..QueueConfig::default()
    });
    let mut incumbent = register(&mut t, IH, TorrentState::Seeding, false);
    let mut waiting = register(&mut t, Id20([8; 20]), TorrentState::Seeding, true);
    let now = t.clock.borrow().at;
    t.step_at(now, Duration::ZERO);
    waiting
        .stats
        .send_modify(|snap| snap.seed_admission.incoming = true);
    t.step_at(now, Duration::ZERO);
    drop(incumbent.rx.try_recv().unwrap());
    incumbent.stats.send_modify(|snap| snap.queued = true);
    t.step_at(now, Duration::ZERO);
    assert!(waiting.rx.is_empty());
    let TorrentMsg::Control(Ctl::Queue { held: true, .. }, release) =
        incumbent.rx.try_recv().unwrap()
    else {
        panic!("the unacknowledged hold must be retried")
    };
    release.send(()).unwrap();
    t.step_at(now, Duration::ZERO);
    take_grant(&mut waiting, 0).send(()).unwrap();
}

#[test]
fn a_stale_generation_grant_reply_cannot_start_an_admission_lease() {
    let mut t = task();
    t.mgr.set_config(QueueConfig {
        active_seeds: 1,
        ..QueueConfig::default()
    });
    let mut stale = register(&mut t, IH, TorrentState::Seeding, true);
    let mut waiting = register(&mut t, Id20([8; 20]), TorrentState::Seeding, true);
    let now = t.clock.borrow().at;
    stale
        .stats
        .send_modify(|snap| snap.seed_admission.incoming = true);
    t.step_at(now, Duration::ZERO);
    let stale_grant = take_grant(&mut stale, 0);
    stale.stats.send_modify(|snap| {
        snap.generation = 1;
        snap.seed_admission.incoming = false;
    });
    waiting
        .stats
        .send_modify(|snap| snap.seed_admission.incoming = true);
    stale_grant.send(()).unwrap();
    t.step_at(now + Duration::from_secs(1), Duration::ZERO);
    assert!(!t.mgr.seed_is_protected(QId(0), now));
    assert!(stale.rx.is_empty());
    take_grant(&mut waiting, 0).send(()).unwrap();
}

#[test]
fn a_forced_seed_rejoining_management_cannot_overallocate_the_transfer_pool() {
    let mut t = task();
    t.mgr.set_config(QueueConfig {
        active_seeds: 1,
        ..QueueConfig::default()
    });
    let mut forced = register(&mut t, IH, TorrentState::Seeding, false);
    let mut managed = register(&mut t, Id20([8; 20]), TorrentState::Seeding, true);
    t.entries.get_mut(&0).unwrap().set_auto_managed(false);
    managed
        .stats
        .send_modify(|snap| snap.seed_admission.incoming = true);
    let now = t.clock.borrow().at;
    t.step_at(now, Duration::ZERO);
    let grant = take_grant(&mut managed, 0);
    managed.stats.send_modify(|snap| {
        snap.queued = false;
        snap.seed_admission.incoming = false;
        snap.seed_admission.uploading = true;
    });
    grant.send(()).unwrap();
    t.step_at(now, Duration::ZERO);
    t.entries.get_mut(&0).unwrap().set_auto_managed(true);
    let waiting = register(&mut t, Id20([9; 20]), TorrentState::Seeding, true);
    waiting
        .stats
        .send_modify(|snap| snap.seed_admission.incoming = true);
    t.step_at(now, Duration::ZERO);
    assert!(matches!(
        forced.rx.try_recv().unwrap(),
        TorrentMsg::Control(Ctl::Queue { held: true, .. }, _)
    ));
    assert!(waiting.rx.is_empty());
    assert!(
        managed.rx.is_empty(),
        "the useful managed upload must survive"
    );
}

#[test]
fn reducing_seed_slots_to_zero_forces_a_productive_hold_and_waits_for_drain() {
    let mut t = task();
    t.mgr.set_config(QueueConfig {
        active_seeds: 1,
        ..QueueConfig::default()
    });
    let mut uploading = register(&mut t, IH, TorrentState::Seeding, false);
    let mut waiting = register(&mut t, Id20([8; 20]), TorrentState::Seeding, true);
    uploading
        .stats
        .send_modify(|snap| snap.seed_admission.uploading = true);
    waiting
        .stats
        .send_modify(|snap| snap.seed_admission.incoming = true);
    let now = t.clock.borrow().at;
    t.step_at(now, Duration::ZERO);
    t.mgr.set_config(QueueConfig {
        active_seeds: 0,
        ..QueueConfig::default()
    });
    t.step_at(now, Duration::ZERO);
    let TorrentMsg::Control(
        Ctl::Queue {
            held: true,
            force: true,
            ..
        },
        drain,
    ) = uploading.rx.try_recv().unwrap()
    else {
        panic!("an explicit zero must override productive-upload protection")
    };
    uploading.stats.send_modify(|snap| {
        snap.queued = true;
        snap.seed_admission.uploading = false;
    });
    t.step_at(now, Duration::ZERO);
    assert!(
        t.entries[&0].occupies_seed_slot(),
        "the last write is still draining"
    );
    assert!(waiting.rx.is_empty());
    drain.send(()).unwrap();
    t.step_at(now, Duration::ZERO);
    assert!(!t.entries[&0].occupies_seed_slot());
    assert!(
        waiting.rx.is_empty(),
        "zero transfer slots must remain disabled"
    );
    t.mgr.set_config(QueueConfig {
        active_seeds: 1,
        ..QueueConfig::default()
    });
    t.step_at(now, Duration::ZERO);
    take_grant(&mut waiting, 0).send(()).unwrap();
}

#[test]
fn higher_priority_shared_capacity_explicitly_forces_a_seed_hold() {
    let mut t = task();
    t.mgr.set_config(QueueConfig {
        active_limit: 1,
        ..QueueConfig::default()
    });
    let mut uploading = register(&mut t, IH, TorrentState::Seeding, false);
    uploading
        .stats
        .send_modify(|snap| snap.seed_admission.uploading = true);
    let now = t.clock.borrow().at;
    t.step_at(now, Duration::ZERO);
    let mut checking = register(&mut t, Id20([8; 20]), TorrentState::Checking, true);
    t.step_at(now, Duration::ZERO);
    let TorrentMsg::Control(
        Ctl::Queue {
            held: true,
            force: true,
            ..
        },
        drain,
    ) = uploading.rx.try_recv().unwrap()
    else {
        panic!("the shared limit must retain check priority")
    };
    take_grant(&mut checking, 0).send(()).unwrap();
    assert!(t.entries[&0].occupies_seed_slot());
    uploading.stats.send_modify(|snap| {
        snap.queued = true;
        snap.seed_admission.uploading = false;
    });
    drain.send(()).unwrap();
    t.step_at(now, Duration::ZERO);
    assert!(!t.entries[&0].occupies_seed_slot());
}

#[test]
fn a_discarded_checking_grant_retries_after_the_download_slot_is_free() {
    let mut t = task();
    t.mgr.set_config(QueueConfig {
        active_downloads: 1,
        ..QueueConfig::unlimited()
    });
    let b_hash = Id20([8; 20]);
    let b = register(&mut t, b_hash, TorrentState::Downloading, false);
    let mut a = register(&mut t, IH, TorrentState::Checking, true);
    let now = t.clock.borrow().at;
    t.step_at(now, Duration::ZERO);
    assert!(t.mgr.is_active(QId(t.by_hash[&b_hash])));
    let stale = take_grant(&mut a, 0);

    a.stats.send_modify(|s| {
        s.state = TorrentState::Downloading;
        s.generation = 1;
    });
    t.step_at(now, Duration::ZERO);
    assert!(a.rx.is_empty());
    stale.send(()).unwrap();
    t.step_at(now, Duration::ZERO);
    assert!(a.rx.is_empty(), "B still holds the download slot");

    b.stats.send_modify(|s| s.state = TorrentState::Paused);
    t.step_at(now, Duration::ZERO);
    take_grant(&mut a, 1).send(()).unwrap();
}

#[test]
fn a_magnet_handoff_receives_a_hold_even_while_queued() {
    let mut t = task();
    t.mgr.set_config(QueueConfig {
        active_downloads: 1,
        ..QueueConfig::unlimited()
    });
    let b_hash = Id20([8; 20]);
    let b = register(&mut t, b_hash, TorrentState::Downloading, false);
    let mut a = register(&mut t, IH, TorrentState::Checking, false);
    let now = t.clock.borrow().at;
    t.step_at(now, Duration::ZERO);
    assert!(t.mgr.is_active(QId(t.by_hash[&b_hash])));
    assert!(t.mgr.is_active(QId(t.by_hash[&IH])));

    a.stats.send_modify(|s| {
        s.state = TorrentState::Downloading;
        s.queued = true;
        s.generation = 1;
        s.metadata_handoff = true;
    });
    t.step_at(now, Duration::ZERO);
    let TorrentMsg::Control(ctl, ack) = a.rx.try_recv().expect("expected explicit hold") else {
        panic!("expected queue control");
    };
    assert_eq!(
        ctl,
        Ctl::Queue {
            held: true,
            generation: 1,
            force: false,
        }
    );
    a.stats.send_modify(|s| s.metadata_handoff = false);
    ack.send(()).unwrap();
    t.step_at(now, Duration::ZERO);
    assert!(a.rx.is_empty());

    b.stats.send_modify(|s| s.state = TorrentState::Paused);
    t.step_at(now, Duration::ZERO);
    take_grant(&mut a, 1).send(()).unwrap();
}

#[test]
fn a_coalesced_download_resume_loses_its_slow_transfer_exemption() {
    let mut t = task();
    let config = QueueConfig {
        active_downloads: 1,
        active_limit: 2,
        ..QueueConfig::unlimited()
    };
    t.mgr.set_config(config);
    let b_hash = Id20([8; 20]);
    let mut b = register(&mut t, b_hash, TorrentState::Paused, false);
    let mut a = register(&mut t, IH, TorrentState::Downloading, true);
    let start = t.clock.borrow().at;
    t.step_at(start, Duration::ZERO);
    let stale = take_grant(&mut a, 0);

    // B is first in download order. A retains its old grant as a slow transfer.
    b.stats.send_modify(|s| {
        s.state = TorrentState::Downloading;
        s.queued = true;
    });
    let elapsed = config.slow_grace_period;
    let now = start + elapsed;
    t.step_at(now, elapsed);
    let b_ack = take_grant(&mut b, 0);
    b.stats.send_modify(|s| s.queued = false);
    b_ack.send(()).unwrap();
    let a_id = QId(t.by_hash[&IH]);
    assert!(t.mgr.is_active(a_id));

    let before = *a.stats.borrow();
    a.stats.send_modify(|s| {
        s.state = TorrentState::Paused;
        s.queued = false;
    });
    a.stats.send_replace(before.with_generation(1));
    assert!(before.needs_wake(*a.stats.borrow()));
    t.step_at(now, elapsed);
    assert!(a.rx.is_empty());
    stale.send(()).unwrap();
    t.step_at(now, elapsed);
    assert!(
        a.rx.is_empty(),
        "A must wait for B to release the download slot"
    );
    assert_eq!(t.mgr.position(QId(t.by_hash[&b_hash])), Some(0));
    assert_eq!(t.mgr.position(a_id), Some(1));

    b.stats.send_modify(|s| s.state = TorrentState::Paused);
    t.step_at(now, elapsed);
    take_grant(&mut a, 1).send(()).unwrap();
}

#[test]
fn only_changed_watches_feed_the_manager_between_evaluations() {
    let mut t = task();
    let a = register(&mut t, IH, TorrentState::Downloading, false);
    let _b = register(&mut t, Id20([8; 20]), TorrentState::Downloading, false);
    t.step();
    assert_eq!(t.counts.sampled, 2);
    assert_eq!(t.counts.set_state, 2);
    assert_eq!(t.counts.update_stats, 2);
    assert_eq!(t.counts.view_publications, 1);

    t.step();
    assert_eq!(t.counts, StepCounts::default());
    a.stats.send_modify(|s| s.down_rate = 7);
    t.step();
    assert_eq!(
        t.counts,
        StepCounts {
            sampled: 1,
            update_stats: 1,
            ..Default::default()
        }
    );
    assert_eq!(t.entries[&t.by_hash[&IH]].snap.unwrap().down_rate, 7);

    a.stats.send_modify(|s| s.state = TorrentState::Seeding);
    t.step();
    assert_eq!(
        t.counts,
        StepCounts {
            sampled: 1,
            set_state: 1,
            update_stats: 1,
            view_publications: 1,
            ..Default::default()
        }
    );
    assert_eq!(t.view.lock().unwrap()[&IH].position, None);
    t.step();
    assert_eq!(t.counts, StepCounts::default());
}

#[test]
fn the_final_unseen_value_settles_goal_flags_before_retirement() {
    let mut t = task();
    let mut reg = register(&mut t, IH, TorrentState::Seeding, false);
    t.global_ratio = Some(0.0);
    t.step();
    let TorrentMsg::Control(Ctl::PauseForSeedingGoal, reply) = reg.rx.try_recv().unwrap() else {
        panic!("expected the goal pause");
    };
    reg.stats.send_modify(|s| s.state = TorrentState::Paused);
    reply.send(()).unwrap();
    t.step();

    reg.stats.send_modify(|s| s.state = TorrentState::Seeding);
    drop(reg.stats);
    t.step();
    assert_eq!(t.counts.sampled, 1);
    assert_eq!(t.counts.update_stats, 0);
    assert!(!t.entries.contains_key(&0));
    assert!(!t.saved[&IH].goal_paused);
    assert!(t.saved[&IH].goal_waived);
    assert!(!t.view.lock().unwrap()[&IH].registered);
    assert!(controls(&mut reg.rx).is_empty());
    t.step();
    assert_eq!(t.counts, StepCounts::default());
}

async fn recv_control(rx: &mut mpsc::Receiver<TorrentMsg>) -> (Ctl, oneshot::Sender<()>) {
    // A 250 ms retry fits well within the actor's two-second incoming grace.
    match tokio::time::timeout(CONTROL_RETRY * 2, rx.recv())
        .await
        .unwrap()
        .unwrap()
    {
        TorrentMsg::Control(cmd, reply) => (cmd, reply),
        other => panic!("expected control, got {other:?}"),
    }
}

/// The registration of a torrent re-added right after its shutdown must survive the
/// reaping of the old one, and get its own grant.
#[test]
fn a_re_registration_replaces_the_dead_one_and_gets_a_grant() {
    let mut t = task();
    let old = register(&mut t, IH, TorrentState::Downloading, false);
    // The old actor is gone but the task has not stepped since.
    drop(old.stats);
    let mut new = register(&mut t, IH, TorrentState::Checking, true);
    t.step();
    assert_eq!(t.entries.len(), 1, "only the new registration is left");
    let raw = t.by_hash[&IH];
    assert!(t.entries[&raw].tx.same_channel(&new.tx));
    let msgs = controls(&mut new.rx);
    assert!(
        msgs.iter()
            .any(|m| matches!(m, Ctl::Queue { held: false, .. })),
        "the new actor never got a grant: {msgs:?}"
    );
    // A repeat of the same registration changes nothing.
    let (tx, stats) = (new.tx.clone(), new.stats.subscribe());
    t.on_msg(
        Msg::Register {
            ih: IH,
            tx,
            stats,
            swarm: watch::channel(None).1,
        },
        &mut Vec::new(),
    );
    assert_eq!(t.entries.len(), 1);
    assert_eq!(t.by_hash[&IH], raw);
}

/// Forgetting a torrent whose death is not reaped yet must not let the next step write
/// its record back.
#[test]
fn forget_before_the_dead_entry_is_reaped_keeps_the_record_gone() {
    let mut t = task();
    let reg = register(&mut t, IH, TorrentState::Downloading, false);
    t.on_msg(
        Msg::AutoManaged(IH, false, oneshot::channel().0),
        &mut Vec::new(),
    );
    drop(reg.stats);
    t.on_msg(Msg::Forget(IH), &mut Vec::new());
    t.step();
    assert!(t.entries.is_empty());
    assert!(
        !t.saved.contains_key(&IH),
        "the removed torrent's record came back"
    );
    // A later add starts from scratch.
    let _again = register(&mut t, IH, TorrentState::Checking, true);
    let raw = t.by_hash[&IH];
    assert!(t.entries[&raw].auto_managed);
}

/// A seeding torrent whose old time goal is already reached (a user resume waived it).
fn seeding_past_old_time_goal(t: &mut Task) -> Reg {
    let reg = register(t, IH, TorrentState::Seeding, false);
    t.on_msg(
        Msg::SeedTime(IH, Some(Duration::from_secs(10)), oneshot::channel().0),
        &mut Vec::new(),
    );
    let raw = t.by_hash[&IH];
    let e = t.entries.get_mut(&raw).unwrap();
    e.seeded = Duration::from_secs(50);
    e.goal_waived = true;
    reg
}

#[test]
fn time_goal_waits_until_the_reported_second_exceeds_the_limit() {
    let mut t = task();
    let mut reg = register(&mut t, IH, TorrentState::Seeding, false);
    let limit = Duration::from_secs(60);
    t.global_time = Some(limit);
    // The queue and resume records can contain different totals after a restart.
    let restored = 59;
    let raw = t.by_hash[&IH];
    t.entries.get_mut(&raw).unwrap().seeded = Duration::from_secs(70);
    reg.stats
        .send_modify(|snap| *snap = snap.with_seed_base(restored));

    let origin = t.clock.borrow().at;
    let almost = Duration::from_millis(1999);
    t.step_at(origin + almost, almost);
    assert!(!controls(&mut reg.rx).contains(&Ctl::PauseForSeedingGoal));
    t.step_at(origin + Duration::from_secs(2), Duration::from_secs(2));
    assert!(controls(&mut reg.rx).contains(&Ctl::PauseForSeedingGoal));
}

#[test]
fn two_separate_goal_messages_can_pause_in_between() {
    // What the single message exists to prevent: the first of two messages re-arms the
    // goals and the step in between pauses on the old time limit.
    let mut t = task();
    let mut reg = seeding_past_old_time_goal(&mut t);
    t.on_msg(
        Msg::ShareRatio(IH, Some(f64::INFINITY), oneshot::channel().0),
        &mut Vec::new(),
    );
    t.step();
    let msgs = controls(&mut reg.rx);
    assert!(msgs.contains(&Ctl::PauseForSeedingGoal), "{msgs:?}");
}

#[test]
fn both_goals_apply_in_one_message_before_the_policy_looks() {
    let mut t = task();
    let mut reg = seeding_past_old_time_goal(&mut t);
    let (tx, mut rx) = oneshot::channel();
    t.on_msg(
        Msg::SeedingGoals(IH, Some(f64::INFINITY), Some(Duration::MAX), tx),
        &mut Vec::new(),
    );
    t.step();
    let msgs = controls(&mut reg.rx);
    assert!(!msgs.contains(&Ctl::PauseForSeedingGoal), "{msgs:?}");
    for (reply, ok) in t.replies.drain(..) {
        let _ = reply.send(ok);
    }
    assert_eq!(rx.try_recv(), Ok(true));
    let raw = t.by_hash[&IH];
    let e = &t.entries[&raw];
    assert_eq!(
        (e.ratio, e.seed_time),
        (Some(f64::INFINITY), Some(Duration::MAX))
    );
    assert!(!e.goal_paused);
}

#[test]
fn periodic_and_dirty_evaluations_refresh_seed_rank_with_no_new_stats() {
    use crate::queue::{Change, EVALUATION_INTERVAL};

    for dirty in [false, true] {
        let mut t = task();
        let config = QueueConfig {
            active_seeds: 1,
            seed_hysteresis_period: Duration::ZERO,
            ..QueueConfig::unlimited()
        };
        t.mgr.set_config(config);
        let mut a = register(&mut t, IH, TorrentState::Seeding, false);
        let ih_b = Id20([8; 20]);
        let mut b = register(&mut t, ih_b, TorrentState::Seeding, true);
        let a_id = QId(t.by_hash[&IH]);
        let b_id = QId(t.by_hash[&ih_b]);
        t.entries.get_mut(&b_id.0).unwrap().seeded = Duration::from_secs(5);
        let mut eager = QueueManager::new(config);
        for id in [a_id, b_id] {
            eager.add(
                id,
                TorrentInfo {
                    state: QState::Seeding,
                    auto_managed: true,
                },
            );
        }
        let step = |t: &mut Task, eager: &mut QueueManager, now| {
            // Replay the previous eager inputs against the same manager on every step.
            let ids = [a_id, b_id];
            let before = ids.map(|id| t.mgr.is_active(id));
            for id in ids {
                let entry = &t.entries[&id.0];
                let snap = *entry.stats.borrow();
                let time = t.clock.borrow().elapsed_at(now);
                eager.update_stats(id, snap.queue_stats(entry.seeded + snap.seed.elapsed(time)));
            }
            let expected: Vec<_> = eager.evaluate(now).collect();
            let mut seed_now = Duration::ZERO;
            t.clock.send_modify(|clock| seed_now = clock.observe(now));
            t.step_at(now, seed_now);
            let mut actual: Vec<_> = ids
                .into_iter()
                .zip(before)
                .filter_map(|(id, was_active)| {
                    let active = t.mgr.is_active(id);
                    (active != was_active).then_some(Change { id, active })
                })
                .collect();
            actual.sort_by_key(|change| (change.active, change.id));
            assert_eq!(actual, expected);
        };

        let now = t.clock.borrow().at;
        step(&mut t, &mut eager, now);
        assert!(t.mgr.is_active(a_id));
        for i in 1..6 {
            step(&mut t, &mut eager, now + Duration::from_secs(5) * i);
            assert_eq!(t.counts, StepCounts::default());
        }
        let deadline = now + EVALUATION_INTERVAL;
        let just_before = deadline - Duration::from_millis(1);
        if dirty {
            let changed = QueueConfig {
                active_limit: 2,
                ..config
            };
            t.slots.lock().unwrap().config = Some(changed);
            eager.set_config(changed);
        }
        step(&mut t, &mut eager, just_before);
        assert_eq!(t.mgr.is_active(a_id), !dirty);
        if !dirty {
            assert_eq!(t.counts, StepCounts::default());
            // A command arriving on the deadline does not defer the evaluation.
            t.on_msg(
                Msg::AutoManaged(IH, true, oneshot::channel().0),
                &mut Vec::new(),
            );
            step(&mut t, &mut eager, deadline);
        }
        assert!(t.mgr.is_active(b_id));
        assert_eq!(
            controls(&mut a.rx),
            [Ctl::Queue {
                held: true,
                generation: 0,
                force: false,
            }]
        );
        assert!(b.rx.is_empty(), "the old slot has not been released");
        assert_eq!(t.counts.hold_attempts, 1);
        a.stats.send_modify(|snap| snap.queued = true);
        let applied = if dirty { just_before } else { deadline };
        let seed_now = t.clock.borrow().elapsed;
        t.step_at(applied, seed_now);
        assert_eq!(
            controls(&mut b.rx),
            [Ctl::Queue {
                held: false,
                generation: 0,
                force: false,
            }]
        );
        assert_eq!(t.counts.hold_attempts, 1);
    }
}

fn handle(cap: usize) -> (QueueHandle, mpsc::Receiver<Msg>) {
    let (tx, rx) = mpsc::channel(cap);
    (
        QueueHandle {
            join: Arc::default(),
            tx,
            wake: Arc::default(),
            clock: task().clock.subscribe(),
            steps: Arc::default(),
            slots: Arc::default(),
            view: Arc::default(),
        },
        rx,
    )
}

/// Synchronous senders neither block, panic nor lose a message when the channel is full,
/// and wakeups and replaceable settings take no room at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_channel_neither_blocks_nor_loses_registrations() {
    let (h, mut rx) = handle(4);
    for _ in 0..100_000 {
        h.wake.notify_one();
    }
    for i in 0..1000u64 {
        h.set_config(QueueConfig {
            active_downloads: i as usize,
            ..QueueConfig::unlimited()
        });
        h.set_global_goals(Some(1.0), None);
    }
    assert_eq!(h.tx.capacity(), 4, "pokes and settings must not use room");
    let slots = std::mem::take(&mut *h.slots.lock().unwrap());
    assert_eq!(slots.config.unwrap().active_downloads, 999, "latest wins");

    const N: usize = 50;
    for i in 0..N {
        let ih = Id20([u8::try_from(i).unwrap(); 20]);
        let (tx, _rx) = mpsc::channel(1);
        let (_stx, srx) =
            watch::channel(Snap::from(&TorrentStats::new(TorrentState::Checking, 1, 1)));
        h.register(ih, tx, srx, watch::channel(None).1);
        h.forget(ih);
    }
    assert_eq!(h.tx.capacity(), 4, "lifecycle messages must not use room");
    let lane = Vec::from(std::mem::take(&mut h.slots.lock().unwrap().lifecycle));
    assert_eq!(lane.len(), 2 * N);
    // In the order sent: each Register directly before its Forget.
    for (i, pair) in lane.chunks(2).enumerate() {
        let ih = Id20([u8::try_from(i).unwrap(); 20]);
        assert!(matches!(&pair[0], Msg::Register { ih: x, .. } if x == &ih));
        assert!(matches!(&pair[1], Msg::Forget(x) if x == &ih));
    }
    // A request waits for room instead of failing.
    let waiting = {
        let h = h.clone();
        tokio::spawn(async move { h.request(|r| Msg::AutoManaged(IH, true, r)).await })
    };
    let mut requests = 0;
    while requests < 1 {
        match tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap()
        {
            Msg::AutoManaged(_, _, reply) => {
                requests += 1;
                let _ = reply.send(true);
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    assert!(waiting.await.unwrap());
}

/// A torrent removed and re-added at once: the removal is applied before the new
/// registration, however the two reach the task.
#[test]
fn a_forget_then_a_re_registration_keeps_the_new_torrent() {
    let slots: Arc<Mutex<Slots>> = Arc::default();
    let (tx, _rx) = mpsc::channel(4);
    let h = QueueHandle {
        join: Arc::default(),
        tx,
        wake: Arc::default(),
        clock: task().clock.subscribe(),
        steps: Arc::default(),
        slots: Arc::clone(&slots),
        view: Arc::default(),
    };
    let mut t = Task::new(
        Settings {
            config: QueueConfig::unlimited(),
            share_ratio_limit: None,
            seed_time_limit: None,
            state_dir: None,
        },
        HashMap::new(),
        Arc::default(),
        slots,
    );
    let (tx1, _r1) = mpsc::channel(1);
    let (_s1, st1) = watch::channel(Snap::from(&TorrentStats::new(
        TorrentState::Downloading,
        1,
        1,
    )));
    h.register(IH, tx1, st1, watch::channel(None).1);
    t.step();
    h.forget(IH);
    let (tx2, _r2) = mpsc::channel(1);
    let (_s2, st2) = watch::channel(Snap::from(&TorrentStats::new(TorrentState::Checking, 1, 1)));
    h.register(IH, tx2.clone(), st2, watch::channel(None).1);
    t.step();
    assert_eq!(t.entries.len(), 1);
    assert!(t.entries[&t.by_hash[&IH]].tx.same_channel(&tx2));
}

/// One turn applies a bounded batch; the rest waits for the next turn.
#[test]
fn a_turn_applies_a_bounded_batch() {
    let (h, mut rx) = handle(1024);
    for _ in 0..600 {
        h.tx.try_send(Msg::Forget(IH)).unwrap();
    }
    let mut t = task();
    let first = rx.try_recv().unwrap();
    t.on_msg(first, &mut Vec::new());
    let n = t.drain_batch(&mut rx, &mut Vec::new());
    assert_eq!(n + 1, BATCH);
    assert_eq!(rx.len(), 600 - BATCH);
}

mod policy;
mod scheduling;
