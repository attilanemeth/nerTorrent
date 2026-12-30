use std::sync::atomic::Ordering;

use super::*;

const SECOND: Duration = Duration::from_secs(1);
const MILLIS: Duration = Duration::from_millis(1);

struct LiveReg {
    tx: mpsc::Sender<TorrentMsg>,
    rx: mpsc::Receiver<TorrentMsg>,
    publisher: ActorStats,
    stats: TorrentStats,
    incoming: bool,
    swarm: watch::Sender<Option<SwarmSource>>,
}

impl LiveReg {
    fn new(h: &QueueHandle, ih: Id20, state: TorrentState, queued: bool, capacity: usize) -> Self {
        let (tx, rx) = mpsc::channel(capacity);
        let mut stats = TorrentStats::new(state, 8, 1 << 20);
        stats.queued = queued;
        let publisher = h.actor_stats(&stats);
        let (swarm, swarm_rx) = watch::channel(None);
        let mut reg = Self {
            tx,
            rx,
            publisher,
            stats,
            incoming: false,
            swarm,
        };
        reg.publish();
        h.register(ih, reg.tx.clone(), reg.publisher.subscribe(), swarm_rx);
        reg
    }

    fn publish(&mut self) {
        let running = matches!(
            self.stats.state,
            TorrentState::Seeding | TorrentState::Finished
        ) && !self.stats.queued;
        self.publisher.set_seeding(running);
        self.publisher
            .publish(self.publisher.snapshot(&self.stats, self.incoming));
    }

    fn set_state(&mut self, state: TorrentState, queued: bool) {
        self.stats.state = state;
        self.stats.queued = queued;
        self.publish();
    }

    fn fill_mailbox(&self) {
        self.tx
            .try_send(TorrentMsg::Control(Ctl::Reannounce, oneshot::channel().0))
            .unwrap();
    }

    async fn control(&mut self) -> (Ctl, oneshot::Sender<()>) {
        recv_control(&mut self.rx).await
    }
}

fn count(h: &QueueHandle, cause: StepCause) -> u64 {
    h.steps[cause as usize].load(Ordering::Relaxed)
}

fn total(h: &QueueHandle) -> u64 {
    h.steps.iter().map(|n| n.load(Ordering::Relaxed)).sum()
}

async fn until(mut ready: impl FnMut() -> bool) {
    // Keep paused time fixed while a state write can make progress on a real disk worker.
    let deadline = Instant::now() + Duration::from_secs(5);
    while !ready() {
        assert!(Instant::now() < deadline, "queue did not make progress");
        tokio::task::yield_now().await;
    }
}

async fn advance(by: Duration) {
    tokio::time::advance(by).await;
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test(start_paused = true)]
async fn tracker_count_publication_does_not_wake_policy() {
    use crate::queue::{EVALUATION_INTERVAL, SwarmCounts};
    use crate::trackers::swarm::{Observation, Snapshot};

    let h = spawn(settings()).await;
    let reg = LiveReg::new(&h, IH, TorrentState::Seeding, false, 1);
    until(|| h.view(&IH).is_some()).await;
    let steps = total(&h);
    let policies = count(&h, StepCause::Policy);
    let (sender, receiver) = watch::channel(Snapshot::default());
    reg.swarm
        .send_replace(Some(SwarmSource::new(receiver, Default::default())));
    sender.send_replace(Arc::new([Observation::new(
        SwarmCounts {
            seeders: 1,
            leechers: 20,
        },
        tokio::time::Instant::now().into_std(),
    )]));
    advance(EVALUATION_INTERVAL - SECOND).await;
    assert_eq!(total(&h), steps);
    advance(SECOND + MILLIS).await;
    assert_eq!(count(&h, StepCause::Policy), policies + 1);
    h.close().await;
}

#[tokio::test(start_paused = true)]
async fn publication_after_a_consumed_poke_releases_the_check_slot() {
    let mut cfg = settings();
    cfg.config.active_checking = 1;
    let h = spawn(cfg).await;
    let mut a = LiveReg::new(&h, IH, TorrentState::Checking, true, 1);
    let mut b = LiveReg::new(&h, Id20([8; 20]), TorrentState::Checking, true, 1);
    assert!(matches!(
        a.control().await.0,
        Ctl::Queue { held: false, .. }
    ));
    a.set_state(TorrentState::Checking, false);
    advance(Duration::ZERO).await;

    let wakes = count(&h, StepCause::Wake);
    h.wake.notify_one();
    until(|| count(&h, StepCause::Wake) > wakes).await;
    assert!(b.rx.is_empty());

    let now = tokio::time::Instant::now();
    // Initial check completes and the actor self-holds. Both decisions must see the publication.
    a.set_state(TorrentState::Seeding, true);
    assert!(matches!(
        a.control().await.0,
        Ctl::Queue { held: false, .. }
    ));
    assert!(matches!(
        b.control().await.0,
        Ctl::Queue { held: false, .. }
    ));
    assert_eq!(tokio::time::Instant::now(), now);
    h.close().await;
}

#[tokio::test(start_paused = true)]
async fn final_upload_wakes_goal_pause_retries_and_a_coalesced_resume_waives_the_goal() {
    let h = spawn(Settings {
        share_ratio_limit: Some(1.0),
        ..settings()
    })
    .await;
    let mut a = LiveReg::new(&h, IH, TorrentState::Seeding, false, 1);
    a.stats.verified_bytes = a.stats.total_bytes;
    a.stats.peers = 1;
    a.stats.upload_rate = 8;
    a.publish();
    until(|| h.view(&IH).is_some()).await;
    a.fill_mailbox();

    a.stats.total_uploaded = a.stats.total_bytes;
    a.stats.peers = 0;
    a.stats.upload_rate = 0;
    a.publish();
    let now = tokio::time::Instant::now();
    until(|| h.view(&IH).is_some_and(|v| !v.auto_managed)).await;
    assert_eq!(tokio::time::Instant::now(), now);
    assert!(matches!(a.control().await.0, Ctl::Reannounce));
    let (cmd, ack) = a.control().await;
    assert!(matches!(cmd, Ctl::PauseForSeedingGoal));
    assert!(count(&h, StepCause::ControlRetry) > 0);

    advance(CONTROL_RETRY * 2).await;
    assert!(a.rx.is_empty());
    a.set_state(TorrentState::Paused, false);
    ack.send(()).unwrap();
    a.set_state(TorrentState::Seeding, true);
    assert!(matches!(
        a.control().await.0,
        Ctl::Queue { held: false, .. }
    ));
    a.set_state(TorrentState::Seeding, false);
    advance(CONTROL_RETRY * 2).await;
    assert!(a.rx.is_empty());
    h.set_global_goals(Some(1.0), None);
    assert!(matches!(a.control().await.0, Ctl::PauseForSeedingGoal));
    h.close().await;
}

#[tokio::test(start_paused = true)]
async fn incoming_wait_arms_a_deadline_and_full_grant_mailbox_retries_inside_grace() {
    let mut cfg = settings();
    cfg.config.active_seeds = 0;
    let h = spawn(cfg).await;
    let mut a = LiveReg::new(&h, IH, TorrentState::Seeding, true, 1);
    until(|| h.view(&IH).is_some()).await;
    let start = tokio::time::Instant::now();
    a.incoming = true;
    a.publisher.publish_incoming(true);
    advance(Duration::ZERO).await;
    advance(SECOND + MILLIS).await;
    assert_eq!(count(&h, StepCause::Incoming), 1);

    a.fill_mailbox();
    h.set_config(QueueConfig::unlimited());
    advance(Duration::ZERO).await;
    assert!(matches!(a.control().await.0, Ctl::Reannounce));
    assert!(matches!(
        a.control().await.0,
        Ctl::Queue { held: false, .. }
    ));
    assert!(tokio::time::Instant::now() - start < Duration::from_secs(2));
    a.incoming = false;
    a.set_state(TorrentState::Seeding, false);
    advance(Duration::ZERO).await;
    advance(SECOND + MILLIS).await;
    assert_eq!(count(&h, StepCause::Incoming), 1);
    h.close().await;
}

#[tokio::test(start_paused = true)]
async fn goals_fire_without_heartbeats_and_max_disables_the_session_goal() {
    for goal in [Duration::ZERO, 80 * MILLIS, Duration::MAX] {
        let mut cfg = settings();
        cfg.config.active_seeds = 0;
        cfg.seed_time_limit = Some(80 * MILLIS);
        let h = spawn(cfg).await;
        let mut a = LiveReg::new(&h, IH, TorrentState::Finished, true, 1);
        assert!(h.request(|ack| Msg::SeedTime(IH, Some(goal), ack)).await);
        assert!(a.rx.is_empty(), "a held partial seed cannot meet a goal");
        h.set_config(QueueConfig::unlimited());
        assert!(matches!(
            a.control().await.0,
            Ctl::Queue { held: false, .. }
        ));
        a.set_state(TorrentState::Finished, false);
        advance(Duration::ZERO).await;
        if goal == Duration::MAX {
            let steps = total(&h);
            // Observe the seed clock, but do not scan the queue until a policy evaluation.
            for _ in 0..4 {
                advance(4 * SECOND + MILLIS).await;
            }
            assert_eq!(total(&h), steps);
            assert!(a.rx.is_empty());
            assert_eq!(count(&h, StepCause::Goal), 0);
        } else {
            advance(SECOND - 2 * MILLIS).await;
            assert!(a.rx.is_empty());
            advance(4 * MILLIS).await;
            assert_eq!(count(&h, StepCause::Goal), 1);
            assert!(matches!(a.control().await.0, Ctl::PauseForSeedingGoal));
        }
        h.close().await;
    }
}

#[tokio::test(start_paused = true)]
async fn coalesced_pause_and_hold_intervals_preserve_only_applied_seed_time() {
    let h = spawn(Settings {
        seed_time_limit: Some(4 * SECOND),
        ..settings()
    })
    .await;
    let mut a = LiveReg::new(&h, IH, TorrentState::Finished, false, 8);
    assert!(h.request(|ack| Msg::AutoManaged(IH, false, ack)).await);
    advance(SECOND).await;

    // The queue only sees the resumed snapshot, whose state is unchanged.
    a.publisher.set_seeding(false);
    advance(2 * SECOND).await;
    a.set_state(TorrentState::Finished, false);
    advance(SECOND).await;
    a.set_state(TorrentState::Finished, true);
    advance(2 * SECOND).await;
    assert!(
        controls(&mut a.rx)
            .iter()
            .all(|c| matches!(c, Ctl::Queue { held: false, .. }))
    );
    a.set_state(TorrentState::Finished, false);
    advance(Duration::ZERO).await;
    advance(3 * SECOND - 2 * MILLIS).await;
    assert!(a.rx.is_empty());
    advance(4 * MILLIS).await;
    assert!(matches!(a.control().await.0, Ctl::PauseForSeedingGoal));
    h.close().await;
}

#[tokio::test(start_paused = true)]
async fn long_stall_caps_credit_and_rearms_the_goal() {
    let h = spawn(Settings {
        seed_time_limit: Some(5 * SECOND + 100 * MILLIS),
        ..settings()
    })
    .await;
    let mut a = LiveReg::new(&h, IH, TorrentState::Finished, false, 1);
    assert!(h.request(|ack| Msg::AutoManaged(IH, false, ack)).await);
    advance(60 * SECOND).await;
    assert!(a.rx.is_empty());
    advance(SECOND - 2 * MILLIS).await;
    assert!(a.rx.is_empty());
    advance(4 * MILLIS).await;
    assert!(matches!(a.control().await.0, Ctl::PauseForSeedingGoal));
    h.close().await;
}

#[tokio::test(start_paused = true)]
async fn busy_command_lane_cannot_starve_a_due_goal() {
    let deadline = 80 * MILLIS;
    let h = spawn(Settings {
        seed_time_limit: Some(deadline),
        ..settings()
    })
    .await;
    let mut a = LiveReg::new(&h, IH, TorrentState::Seeding, false, 1);
    until(|| h.view(&IH).is_some()).await;
    let commands = count(&h, StepCause::Command);
    let mut replies = Vec::new();
    for _ in 0..(4 * BATCH) {
        let (reply, ack) = oneshot::channel();
        h.tx.try_send(Msg::AutoManaged(Id20([9; 20]), true, reply))
            .unwrap();
        replies.push(ack);
    }
    advance(SECOND + MILLIS).await;
    assert!(matches!(a.control().await.0, Ctl::PauseForSeedingGoal));
    for reply in replies {
        assert!(!reply.await.unwrap());
    }
    assert!(count(&h, StepCause::Command) >= commands + 4);
    h.close().await;
}

#[tokio::test(start_paused = true)]
async fn closure_and_replacement_keep_seed_time_and_restart_restores_whole_seconds() {
    let dir = tempfile::tempdir().unwrap();
    let settings = Settings {
        state_dir: Some(dir.path().to_owned()),
        ..settings()
    };
    let h = spawn(settings.clone()).await;
    let old = LiveReg::new(&h, IH, TorrentState::Seeding, false, 8);
    assert!(
        h.request(|ack| Msg::SeedTime(IH, Some(3 * SECOND), ack))
            .await
    );
    advance(1400 * MILLIS).await;
    drop(old);
    // Same turn as the old watch's closure. The queue has not read its final state.
    let a = LiveReg::new(&h, IH, TorrentState::Finished, false, 8);
    advance(1300 * MILLIS).await;
    assert!(a.rx.is_empty());
    let mut a = a;
    a.publisher.set_seeding(false);
    a.publisher.publish(a.publisher.snapshot(&a.stats, false));
    advance(2 * SECOND).await;
    assert!(a.rx.is_empty(), "teardown did not reach the goal");
    drop(a);
    until(|| h.view(&IH).is_none()).await;
    h.close().await;

    let record = queue_state::load(dir.path())[&IH];
    assert_eq!(record.seeded, 2 * SECOND);
    assert_eq!(record.seed_time, Some(3 * SECOND));
    assert!(!record.goal_paused);

    let h = spawn(settings).await;
    let mut restarted = LiveReg::new(&h, IH, TorrentState::Checking, false, 8);
    advance(2 * SECOND).await;
    assert!(restarted.rx.is_empty());
    restarted.set_state(TorrentState::Seeding, false);
    advance(Duration::ZERO).await;
    advance(2 * SECOND - 10 * MILLIS).await;
    assert!(restarted.rx.is_empty());
    advance(20 * MILLIS).await;
    assert!(matches!(
        restarted.control().await.0,
        Ctl::PauseForSeedingGoal
    ));
    h.close().await;
}

#[tokio::test(start_paused = true)]
async fn a_running_seed_rearms_the_checkpoint_after_the_previous_write() {
    let dir = tempfile::tempdir().unwrap();
    let h = spawn(Settings {
        state_dir: Some(dir.path().to_owned()),
        ..settings()
    })
    .await;
    let _a = LiveReg::new(&h, IH, TorrentState::Seeding, false, 1);
    until(|| count(&h, StepCause::WriteComplete) == 1).await;
    advance(SECOND).await;
    assert!(
        h.request(|ack| Msg::SeedTime(IH, Some(Duration::MAX), ack))
            .await
    );
    until(|| count(&h, StepCause::WriteComplete) == 2).await;
    assert_eq!(queue_state::load(dir.path())[&IH].seeded, SECOND);
    for _ in 0..29 {
        advance(SECOND).await;
    }
    assert_eq!(count(&h, StepCause::WriteComplete), 2);
    advance(SECOND + MILLIS).await;
    until(|| count(&h, StepCause::WriteComplete) == 3).await;
    assert_eq!(count(&h, StepCause::Persistence), 1);
    assert_eq!(queue_state::load(dir.path())[&IH].seeded, 31 * SECOND);
    h.close().await;
}

#[tokio::test(start_paused = true)]
async fn urgent_and_final_writes_follow_an_in_flight_write() {
    for close_first in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (mut h, rx) = handle(CHANNEL_CAP);
        let mut task = Task::new(
            Settings {
                state_dir: Some(dir.path().to_owned()),
                ..settings()
            },
            HashMap::new(),
            Arc::clone(&h.view),
            Arc::clone(&h.slots),
        );
        let (release, stalled) = oneshot::channel();
        let path = dir.path().to_owned();
        task.write = Some(tokio::spawn(async move {
            stalled.await.unwrap();
            tokio::task::spawn_blocking(move || {
                queue_state::save(&path, &queue_state::encode(&HashMap::new())).unwrap();
            })
            .await
            .unwrap();
        }));
        h.clock = task.clock.subscribe();
        h.steps = Arc::clone(&task.steps);
        *h.join.lock().unwrap() = Some(tokio::spawn(task.run(rx, Arc::clone(&h.wake))));
        let _a = LiveReg::new(&h, IH, TorrentState::Paused, false, 1);
        assert!(h.request(|ack| Msg::AutoManaged(IH, false, ack)).await);
        advance(WRITE_INTERVAL + MILLIS).await;
        assert_eq!(count(&h, StepCause::Persistence), 0);
        assert_eq!(count(&h, StepCause::WriteComplete), 0);
        assert!(total(&h) < 8, "a blocked write must not spin");

        if close_first {
            let closer = h.clone();
            let closing = tokio::spawn(async move { closer.close().await });
            until(|| count(&h, StepCause::Shutdown) == 1).await;
            assert!(!closing.is_finished());
            release.send(()).unwrap();
            closing.await.unwrap();
        } else {
            release.send(()).unwrap();
            until(|| count(&h, StepCause::WriteComplete) == 2).await;
            assert_eq!(count(&h, StepCause::Persistence), 0);
        }
        assert!(!queue_state::load(dir.path())[&IH].auto_managed);
        h.close().await;
    }
}

#[tokio::test(start_paused = true)]
async fn periodic_policy_reverses_seed_rank_with_no_new_publications() {
    let mut cfg = settings();
    cfg.config.active_seeds = 1;
    cfg.config.seed_hysteresis_period = Duration::ZERO;
    let h = spawn(cfg).await;
    let held = Id20([8; 20]);
    let mut b = LiveReg::new(&h, held, TorrentState::Seeding, false, 1);
    until(|| h.view(&held).is_some()).await;
    advance(2 * SECOND).await;
    b.set_state(TorrentState::Paused, false);
    advance(Duration::ZERO).await;

    let mut a = LiveReg::new(&h, IH, TorrentState::Seeding, false, 1);
    until(|| h.view(&IH).is_some()).await;
    b.set_state(TorrentState::Seeding, true);
    advance(Duration::ZERO).await;
    for _ in 0..29 {
        advance(SECOND).await;
    }
    assert!(a.rx.is_empty() && b.rx.is_empty());
    let policy = count(&h, StepCause::Policy);
    advance(SECOND + MILLIS).await;
    assert_eq!(count(&h, StepCause::Policy), policy + 1);
    let (control, release) = a.control().await;
    assert!(matches!(control, Ctl::Queue { held: true, .. }));
    a.set_state(TorrentState::Seeding, true);
    release.send(()).unwrap();
    assert!(matches!(
        b.control().await.0,
        Ctl::Queue { held: false, .. }
    ));
    h.close().await;
}
