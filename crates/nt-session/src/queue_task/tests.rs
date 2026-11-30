use super::*;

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
        (Self { tx, rx, stats }, stats_rx)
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
        },
        &mut Vec::new(),
    );
    reg
}

fn controls(rx: &mut mpsc::Receiver<TorrentMsg>) -> Vec<String> {
    let mut out = Vec::new();
    while let Ok(m) = rx.try_recv() {
        if let TorrentMsg::Control(c, _) = m {
            out.push(format!("{c:?}"));
        }
    }
    out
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
    let TorrentMsg::Control(Ctl::Pause, reply) = reg.rx.try_recv().unwrap() else {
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
        msgs.iter().any(|m| m.contains("Queue(false)")),
        "the new actor never got a grant: {msgs:?}"
    );
    // A repeat of the same registration changes nothing.
    let (tx, stats) = (new.tx.clone(), new.stats.subscribe());
    t.on_msg(Msg::Register { ih: IH, tx, stats }, &mut Vec::new());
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
    assert!(msgs.iter().any(|m| m.contains("Pause")), "{msgs:?}");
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
    assert!(!msgs.iter().any(|m| m.contains("Pause")), "{msgs:?}");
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
        assert_eq!(controls(&mut a.rx), ["Queue(true)"]);
        assert_eq!(controls(&mut b.rx), ["Queue(false)"]);
        assert_eq!(
            t.counts,
            StepCounts {
                hold_attempts: 2,
                ..Default::default()
            }
        );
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
        h.register(ih, tx, srx);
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
    h.register(IH, tx1, st1);
    t.step();
    h.forget(IH);
    let (tx2, _r2) = mpsc::channel(1);
    let (_s2, st2) = watch::channel(Snap::from(&TorrentStats::new(TorrentState::Checking, 1, 1)));
    h.register(IH, tx2.clone(), st2);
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
