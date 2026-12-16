use super::*;
use crate::queue::Change;
use crate::queue::SwarmCounts;
use crate::trackers::swarm::{Observation, Snapshot};

#[test]
fn fresh_counts_reach_policy_and_expire_without_actor_publications() {
    let mut task = task();
    task.mgr.set_config(QueueConfig {
        active_seeds: 1,
        ..QueueConfig::unlimited()
    });
    let start = task.clock.borrow().at;
    let a = register(&mut task, IH, TorrentState::Seeding, false);
    let b = register(&mut task, Id20([8; 20]), TorrentState::Seeding, true);
    for (reg, uploaded) in [(&a, 0), (&b, 100)] {
        reg.stats.send_modify(|s| {
            s.up_rate = 4096;
            s.total_uploaded = uploaded;
        });
    }
    task.step_at(start, Duration::ZERO);
    assert!(task.mgr.is_active(QId(0)));

    for (reg, seeders) in [(&a, 50), (&b, 1)] {
        let (sender, receiver) = watch::channel(Snapshot::default());
        reg.swarm
            .send_replace(Some(SwarmSource::new(receiver, Default::default())));
        // The driver publishes independently of the torrent stats watch.
        sender.send_replace(Arc::new([Observation::new(
            SwarmCounts {
                seeders,
                leechers: 10,
            },
            start,
        )]));
    }

    task.step_at(start + Duration::from_secs(30), Duration::from_secs(30));
    assert!(!task.mgr.is_active(QId(1)));
    task.step_at(start + Duration::from_secs(120), Duration::from_secs(120));
    assert!(task.mgr.is_active(QId(1)));
    task.step_at(start + Duration::from_secs(4500), Duration::from_secs(125));
    assert!(task.mgr.is_active(QId(0)));
    assert!(!task.mgr.is_active(QId(1)));
    assert_eq!(task.counts.sampled, 0);
}

struct Replay {
    task: Task,
    eager: QueueManager,
    regs: Vec<Reg>,
    start: Instant,
    active: Vec<bool>,
}

impl Replay {
    fn new(config: QueueConfig) -> Self {
        let mut task = task();
        task.mgr.set_config(config);
        let start = task.clock.borrow().at;
        Self {
            task,
            eager: QueueManager::new(config),
            start,
            regs: Vec::new(),
            active: Vec::new(),
        }
    }

    fn add(&mut self, state: TorrentState, forced: bool, seeded: u64) {
        let raw = u32::try_from(self.regs.len()).unwrap();
        let ih = Id20([u8::try_from(raw).unwrap(); 20]);
        let reg = register(&mut self.task, ih, state, false);
        // This timeline supplies fixed seed times, independently of control messages.
        reg.stats.send_modify(|s| {
            s.seed.since = None;
            s.down_rate = 2305;
            s.up_rate = 2305;
        });
        let e = self.task.entries.get_mut(&raw).unwrap();
        e.set_auto_managed(!forced);
        e.seeded = Duration::from_secs(seeded);
        self.eager.add(
            QId(raw),
            TorrentInfo {
                state: queue_state_of(state).0,
                auto_managed: !forced,
            },
        );
        self.regs.push(reg);
        self.active.push(false);
    }

    fn config(&mut self, config: QueueConfig) {
        self.task.mgr.set_config(config);
        self.eager.set_config(config);
    }

    fn pass(&mut self, elapsed: Duration) -> Vec<Change> {
        let now = self.start + elapsed;
        // The previous loop refreshed every entry and called evaluate on each turn.
        for (&raw, e) in &self.task.entries {
            let id = QId(raw);
            let snap = *e.stats.borrow();
            self.eager.set_state(id, queue_state_of(snap.state).0);
            self.eager.update_stats(id, snap.queue_stats(e.seeded));
        }
        let expected: Vec<_> = self.eager.evaluate(now).collect();
        let mut seed_now = Duration::ZERO;
        self.task
            .clock
            .send_modify(|clock| seed_now = clock.observe(now));
        self.task.step_at(now, seed_now);
        let mut changes = Vec::new();
        for (raw, active) in self.active.iter_mut().enumerate() {
            let id = QId(u32::try_from(raw).unwrap());
            let selected = self.task.mgr.is_active(id);
            if *active != selected {
                changes.push(Change {
                    id,
                    active: selected,
                });
                *active = selected;
            }
            controls(&mut self.regs[raw].rx);
        }
        changes.sort_by_key(|c| (c.active, c.id));
        assert_eq!(changes, expected, "at {elapsed:?}");
        assert_eq!(
            self.task.mgr.next_evaluation(),
            self.eager.next_evaluation()
        );
        changes
    }

    fn at(&mut self, seconds: u64) -> Vec<Change> {
        self.pass(Duration::from_secs(seconds))
    }

    fn rates(&mut self, rate: u64) {
        self.regs[0].stats.send_modify(|s| s.down_rate = rate);
        self.regs[2].stats.send_modify(|s| s.up_rate = rate);
    }
}

fn change(id: u32, active: bool) -> Change {
    Change {
        id: QId(id),
        active,
    }
}

#[test]
fn eager_and_deadline_steps_agree_on_rate_thresholds_state_grace_and_shared_slots() {
    use TorrentState::{Checking, Downloading, Seeding};

    let config = QueueConfig {
        active_downloads: 1,
        active_seeds: 1,
        active_limit: 4,
        seed_hysteresis_period: Duration::ZERO,
        ..QueueConfig::default()
    };
    let mut r = Replay::new(config);
    for state in [Downloading, Downloading, Seeding, Seeding] {
        r.add(state, false, 0);
    }
    r.add(Downloading, true, 0);
    assert_eq!(r.at(0), [change(0, true), change(2, true), change(4, true)]);
    r.rates(2047);
    for t in [30, 60, 90] {
        assert!(r.at(t).is_empty());
    }
    r.rates(2048);
    assert!(r.at(120).is_empty());
    r.rates(2049);
    assert!(r.at(150).is_empty());
    r.rates(2047);
    assert_eq!(r.at(180), [change(1, true), change(3, true)]);
    r.rates(2303);
    assert!(r.at(210).is_empty());
    r.rates(2304);
    assert_eq!(r.at(240), [change(1, false), change(3, false)]);
    r.rates(2305);
    assert!(r.at(270).is_empty());

    r.rates(2047);
    r.config(QueueConfig {
        active_limit: 3,
        ..config
    });
    assert_eq!(
        r.pass(Duration::from_millis(299_999)),
        [change(1, true)],
        "the shared cap keeps the second seed held while the forced download stays active"
    );
    assert!(r.at(300).is_empty());
    r.regs[0].stats.send_modify(|s| s.state = Checking);
    r.at(300);
    r.config(config);
    r.regs[0].stats.send_modify(|s| s.state = Downloading);
    r.at(301);
    assert!(!r.active[1]);
    for t in [331, 361, 391] {
        assert!(r.at(t).is_empty());
    }
    assert_eq!(r.at(421), [change(1, true)]);
}

#[test]
fn eager_and_deadline_steps_agree_on_both_seed_preference_expiries_and_incumbent_ties() {
    let mut r = Replay::new(QueueConfig {
        active_seeds: 2,
        ..QueueConfig::default()
    });
    r.add(TorrentState::Seeding, false, 15);
    assert_eq!(r.at(0), [change(0, true)]);
    r.add(TorrentState::Seeding, false, 30);
    assert_eq!(r.at(30), [change(1, true)]);
    r.add(TorrentState::Seeding, false, 0);
    for t in [60, 90, 119] {
        assert!(r.at(t).is_empty());
    }
    assert_eq!(r.at(120), [change(0, false), change(2, true)]);
    for t in [150, 180, 210, 239] {
        assert!(r.at(t).is_empty());
    }
    assert_eq!(r.at(240), [change(1, false), change(0, true)]);
    r.task.entries.get_mut(&1).unwrap().seeded = Duration::from_secs(15);
    for t in [270, 300, 330, 360] {
        assert!(r.at(t).is_empty());
    }
    assert_eq!(r.active, [true, false, true]);
}
