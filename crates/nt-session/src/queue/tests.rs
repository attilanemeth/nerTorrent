use super::*;
use proptest::prelude::*;
use std::collections::BTreeSet;

use TorrentState::{Checking, Downloading, Paused, Seeding};

fn managed(state: TorrentState) -> TorrentInfo {
    TorrentInfo {
        state,
        auto_managed: true,
    }
}

fn add(queue: &mut QueueManager, id: u32, state: TorrentState) {
    assert!(queue.add(TorrentId(id), managed(state)));
}

fn change(id: u32, active: bool) -> Change {
    Change {
        id: TorrentId(id),
        active,
    }
}

fn changes(queue: &mut QueueManager, now: Instant) -> Vec<Change> {
    let changes: Vec<_> = queue.evaluate(now).collect();
    // Pure-policy fixtures apply controls synchronously; task tests cover delayed
    // grants and release acknowledgements.
    for change in &changes {
        queue.set_seed_admitted(change.id, change.active, now);
    }
    assert!(
        queue.evaluate(now).next().is_none(),
        "applying a grant changed its selection"
    );
    changes
}

#[test]
fn default_class_limits() {
    let now = Instant::now();
    for (state, limit) in [(Checking, 1), (Downloading, 3), (Seeding, 5)] {
        let mut queue = QueueManager::new(QueueConfig::default());
        for id in 0..limit + 3 {
            add(&mut queue, id, state);
        }
        assert_eq!(
            changes(&mut queue, now),
            (0..limit).map(|id| change(id, true)).collect::<Vec<_>>()
        );
    }
}

#[test]
fn total_limit_prioritizes_checking_then_downloading_then_seeding() {
    let now = Instant::now();
    let mut queue = QueueManager::new(QueueConfig {
        active_limit: 2,
        ..QueueConfig::default()
    });
    add(&mut queue, 0, Seeding);
    add(&mut queue, 1, Downloading);
    add(&mut queue, 2, Checking);
    assert_eq!(changes(&mut queue, now), [change(1, true), change(2, true)]);
    assert!(queue.remove(TorrentId(2)));
    assert_eq!(
        changes(&mut queue, now),
        [change(2, false), change(0, true)]
    );
    add(&mut queue, 3, Checking);
    assert_eq!(
        changes(&mut queue, now),
        [change(0, false), change(3, true)]
    );
}

#[test]
fn forced_torrents_use_no_slots_and_paused_torrents_are_inactive() {
    let now = Instant::now();
    let mut queue = QueueManager::new(QueueConfig {
        active_downloads: 0,
        active_seeds: 0,
        active_checking: 0,
        active_limit: 0,
        ..QueueConfig::default()
    });
    for (id, state) in (0..).zip([Checking, Downloading, Seeding, Paused]) {
        queue.add(
            TorrentId(id),
            TorrentInfo {
                state,
                auto_managed: false,
            },
        );
        add(&mut queue, id + 4, state);
    }
    assert_eq!(
        changes(&mut queue, now),
        [change(0, true), change(1, true), change(2, true)]
    );
    assert!(queue.set_state(TorrentId(0), Paused));
    assert!(queue.set_auto_managed(TorrentId(1), true));
    assert!(queue.set_auto_managed(TorrentId(6), false));
    assert_eq!(
        changes(&mut queue, now),
        [change(0, false), change(1, false), change(6, true)]
    );
}

#[test]
fn checking_order_is_fifo_by_entry_even_with_queue_moves() {
    let now = Instant::now();
    let mut queue = QueueManager::new(QueueConfig::default());
    add(&mut queue, 1, Downloading);
    add(&mut queue, 2, Checking);
    add(&mut queue, 0, Checking);
    assert!(queue.set_state(TorrentId(1), Checking));
    // A checking torrent has a queue position too, but checks stay FIFO by entry.
    assert!(queue.move_top(TorrentId(0)));
    assert_eq!(changes(&mut queue, now), [change(2, true)]);
    assert!(queue.set_state(TorrentId(2), Downloading));
    assert_eq!(changes(&mut queue, now), [change(0, true)]);
    assert!(queue.remove(TorrentId(0)));
    assert_eq!(
        changes(&mut queue, now),
        [change(0, false), change(1, true)]
    );
}

#[test]
fn all_four_download_moves_update_priority() {
    let now = Instant::now();
    let mut queue = QueueManager::new(QueueConfig {
        active_downloads: 1,
        ..QueueConfig::default()
    });
    for id in 0..3 {
        add(&mut queue, id, Downloading);
    }
    assert_eq!(changes(&mut queue, now), [change(0, true)]);

    assert!(queue.move_up(TorrentId(1)));
    assert_eq!(
        changes(&mut queue, now),
        [change(0, false), change(1, true)]
    );
    assert!(queue.move_down(TorrentId(1)));
    assert_eq!(
        changes(&mut queue, now),
        [change(1, false), change(0, true)]
    );
    assert!(queue.move_top(TorrentId(2)));
    assert_eq!(
        changes(&mut queue, now),
        [change(0, false), change(2, true)]
    );
    assert!(queue.move_bottom(TorrentId(2)));
    assert_eq!(
        changes(&mut queue, now),
        [change(2, false), change(0, true)]
    );
    assert!(!queue.move_up(TorrentId(0)));
    assert!(!queue.move_bottom(TorrentId(2)));
    assert!(!queue.move_down(TorrentId(3)));
    assert_eq!(queue.next_evaluation(), Some(now + EVALUATION_INTERVAL));
}

#[test]
fn download_position_survives_pause_and_recheck_until_seeding_or_removal() {
    let now = Instant::now();
    let mut queue = QueueManager::new(QueueConfig {
        active_downloads: 1,
        active_checking: 0,
        ..QueueConfig::default()
    });
    add(&mut queue, 1, Downloading);
    add(&mut queue, 0, Downloading);
    assert!(queue.move_up(TorrentId(0)));
    assert_eq!(changes(&mut queue, now), [change(0, true)]);

    for state in [Paused, Checking] {
        assert!(queue.set_state(TorrentId(0), state));
        assert_eq!(
            changes(&mut queue, now),
            [change(0, false), change(1, true)]
        );
        assert!(queue.set_state(TorrentId(0), Downloading));
        assert_eq!(
            changes(&mut queue, now),
            [change(1, false), change(0, true)]
        );
    }

    assert!(queue.set_state(TorrentId(0), Seeding));
    assert_eq!(changes(&mut queue, now), [change(1, true)]);
    assert!(queue.set_state(TorrentId(0), Downloading));
    assert_eq!(changes(&mut queue, now), [change(0, false)]);

    assert!(queue.move_top(TorrentId(0)));
    assert!(queue.set_state(TorrentId(0), Paused));
    assert!(queue.remove(TorrentId(0)));
    add(&mut queue, 0, Downloading);
    assert!(changes(&mut queue, now).is_empty());
    assert!(queue.move_top(TorrentId(0)));
}

#[test]
fn seed_rank_orders_swarm_ratio_share_ratio_and_seeding_time() {
    let now = Instant::now();
    let mut queue = QueueManager::new(QueueConfig {
        active_seeds: 1,
        ..QueueConfig::default()
    });
    for (id, seeds, peers, uploaded, size, time) in [
        (0, 1, 2, 0, 1, 0),
        (1, 2, 10, u64::MAX, u64::MAX, 0),
        (2, 2, 10, u64::MAX - 1, u64::MAX, 20),
        (3, 4, 20, u64::MAX - 1, u64::MAX, 1),
        (4, 0, 0, 1, 0, 0),
    ] {
        add(&mut queue, id, Seeding);
        queue.update_stats(
            TorrentId(id),
            TorrentStats {
                swarm: Some(SwarmCounts {
                    seeders: seeds,
                    leechers: peers,
                }),
                total_uploaded: uploaded,
                total_size: size,
                seeding_time: Duration::from_secs(time),
                ..TorrentStats::default()
            },
        );
    }

    assert_eq!(changes(&mut queue, now), [change(4, true)]);
    for (previous, next) in [(4, 3), (3, 2), (2, 1), (1, 0)] {
        assert!(queue.remove(TorrentId(previous)));
        assert_eq!(
            changes(&mut queue, now),
            [change(previous, false), change(next, true)]
        );
    }
}

#[test]
fn seed_rank_changes_after_minimum_active_time_and_exact_ties_keep_the_incumbent() {
    let now = Instant::now();
    let mut queue = QueueManager::new(QueueConfig {
        active_seeds: 1,
        seed_hysteresis_period: EVALUATION_INTERVAL * 2,
        ..QueueConfig::default()
    });
    add(&mut queue, 9, Seeding);
    add(&mut queue, 0, Seeding);
    queue.update_stats(TorrentId(0), measured_seed(1));
    queue.update_stats(TorrentId(9), measured_seed(1));
    assert_eq!(changes(&mut queue, now), [change(9, true)]);

    queue.update_stats(TorrentId(9), measured_seed(9));
    assert_eq!(queue.next_evaluation(), Some(now + EVALUATION_INTERVAL));
    assert!(changes(&mut queue, now + Duration::from_secs(29)).is_empty());
    assert!(changes(&mut queue, now + EVALUATION_INTERVAL).is_empty());
    assert_eq!(
        changes(&mut queue, now + EVALUATION_INTERVAL * 2),
        [change(9, false), change(0, true)]
    );
    queue.update_stats(TorrentId(9), TorrentStats::default());
    queue.update_stats(TorrentId(0), TorrentStats::default());
    assert!(changes(&mut queue, now + EVALUATION_INTERVAL * 4).is_empty());
}

fn measured_seed(seeders: u32) -> TorrentStats {
    TorrentStats {
        swarm: Some(SwarmCounts {
            seeders,
            leechers: 10,
        }),
        up_rate: RECOVERY_RATE,
        ..TorrentStats::default()
    }
}

fn admission(queue: &mut QueueManager, id: u32, now: Instant, input: SeedAdmission) {
    queue.update_seed_admission(TorrentId(id), input, now);
}

fn incoming() -> SeedAdmission {
    SeedAdmission {
        incoming: true,
        ..SeedAdmission::default()
    }
}

#[test]
fn incoming_immediately_replaces_the_least_recently_useful_idle_seed() {
    let start = Instant::now();
    let mut queue = QueueManager::new(QueueConfig {
        active_seeds: 3,
        ..QueueConfig::default()
    });
    for id in 0..4 {
        add(&mut queue, id, Seeding);
    }
    assert_eq!(
        changes(&mut queue, start),
        [change(0, true), change(1, true), change(2, true)]
    );
    for (id, seconds) in [(0, 3), (1, 1), (2, 2)] {
        admission(
            &mut queue,
            id,
            start,
            SeedAdmission {
                last_activity: Some(start + Duration::from_secs(seconds)),
                ..SeedAdmission::default()
            },
        );
    }
    let now = start + Duration::from_secs(4);
    admission(&mut queue, 3, now, incoming());
    assert_eq!(queue.next_evaluation(), None);
    assert_eq!(
        changes(&mut queue, now),
        [change(1, false), change(3, true)]
    );
    assert_eq!(queue.next_evaluation(), Some(now + SEED_NEGOTIATION_GRACE));
}

#[test]
fn incoming_reclaims_an_idle_seed_without_activity_before_a_used_seed() {
    let start = Instant::now();
    let mut queue = QueueManager::new(QueueConfig {
        active_seeds: 2,
        ..QueueConfig::default()
    });
    for id in 0..3 {
        add(&mut queue, id, Seeding);
    }
    assert_eq!(
        changes(&mut queue, start),
        [change(0, true), change(1, true)]
    );
    admission(
        &mut queue,
        0,
        start,
        SeedAdmission {
            last_activity: Some(start),
            ..SeedAdmission::default()
        },
    );
    let now = start + Duration::from_secs(1);
    admission(&mut queue, 2, now, incoming());
    assert_eq!(
        changes(&mut queue, now),
        [change(1, false), change(2, true)]
    );
}

#[test]
fn simultaneous_incoming_waiters_keep_swarm_order_not_id_or_activity_order() {
    let start = Instant::now();
    let mut queue = QueueManager::new(QueueConfig {
        active_seeds: 1,
        ..QueueConfig::default()
    });
    add(&mut queue, 0, Seeding);
    admission(
        &mut queue,
        0,
        start,
        SeedAdmission {
            uploading: true,
            ..SeedAdmission::default()
        },
    );
    assert_eq!(changes(&mut queue, start), [change(0, true)]);
    let now = start + Duration::from_secs(2);
    for (id, seeders, last_activity) in [(9, 1, start), (1, 20, now)] {
        add(&mut queue, id, Seeding);
        queue.update_stats(TorrentId(id), measured_seed(seeders));
        admission(
            &mut queue,
            id,
            now,
            SeedAdmission {
                last_activity: Some(last_activity),
                ..incoming()
            },
        );
    }
    assert!(changes(&mut queue, now).is_empty());
    admission(&mut queue, 0, now, SeedAdmission::default());
    assert_eq!(
        changes(&mut queue, now),
        [change(0, false), change(9, true)]
    );
}

#[test]
fn live_uploads_are_protected_even_with_zero_sampled_rate() {
    let start = Instant::now();
    let mut queue = QueueManager::new(QueueConfig {
        active_seeds: 1,
        ..QueueConfig::default()
    });
    add(&mut queue, 0, Seeding);
    add(&mut queue, 1, Seeding);
    assert_eq!(changes(&mut queue, start), [change(0, true)]);
    admission(
        &mut queue,
        0,
        start,
        SeedAdmission {
            uploading: true,
            ..SeedAdmission::default()
        },
    );
    admission(&mut queue, 1, start, incoming());
    assert!(changes(&mut queue, start).is_empty());
    let pressure = queue.seed_pressure(start);
    assert_eq!(pressure.configured_slots, 1);
    assert_eq!(pressure.eligible_seeds, 2);
    assert_eq!(pressure.protected_transfers, 1);
    assert_eq!(pressure.pending_requests, 1);
    assert_eq!(pressure.estimated_needed, 2);
    assert_eq!(pressure.additional_slots_needed, 1);

    admission(&mut queue, 0, start, SeedAdmission::default());
    assert_eq!(
        changes(&mut queue, start),
        [change(0, false), change(1, true)]
    );
}

#[test]
fn interest_and_repeated_incoming_do_not_renew_a_negotiation_lease() {
    let start = Instant::now();
    let mut queue = QueueManager::new(QueueConfig {
        active_seeds: 1,
        ..QueueConfig::default()
    });
    for id in 0..3 {
        add(&mut queue, id, Seeding);
    }
    admission(&mut queue, 0, start, incoming());
    assert_eq!(changes(&mut queue, start), [change(0, true)]);
    let first_wait = start + Duration::from_secs(1);
    admission(&mut queue, 1, first_wait, incoming());
    admission(
        &mut queue,
        2,
        first_wait + Duration::from_secs(1),
        incoming(),
    );
    let interested = SeedAdmission {
        interested: true,
        negotiating_until: Some(start + SEED_NEGOTIATION_GRACE),
        ..incoming()
    };
    admission(&mut queue, 0, first_wait, interested);
    assert!(changes(&mut queue, first_wait).is_empty());
    for seconds in 2..SEED_NEGOTIATION_GRACE.as_secs() {
        let now = start + Duration::from_secs(seconds);
        admission(&mut queue, 0, now, interested);
        assert!(changes(&mut queue, now).is_empty());
        assert_eq!(
            queue.next_evaluation(),
            Some(start + SEED_NEGOTIATION_GRACE)
        );
    }
    assert_eq!(
        changes(&mut queue, start + SEED_NEGOTIATION_GRACE),
        [change(0, false), change(1, true)]
    );
    // The displaced silent peer remains interested, but rejoins behind the
    // request that has not had a turn. Its old timestamp cannot monopolize turns.
    assert_eq!(
        changes(&mut queue, start + SEED_NEGOTIATION_GRACE * 2),
        [change(1, false), change(2, true)]
    );
}

#[test]
fn outbound_candidates_are_weaker_than_incoming_demand() {
    let now = Instant::now();
    let mut queue = QueueManager::new(QueueConfig {
        active_seeds: 1,
        ..QueueConfig::default()
    });
    for id in 0..3 {
        add(&mut queue, id, Seeding);
    }
    admission(
        &mut queue,
        1,
        now,
        SeedAdmission {
            candidates: true,
            ..SeedAdmission::default()
        },
    );
    admission(&mut queue, 2, now, incoming());
    assert_eq!(changes(&mut queue, now), [change(2, true)]);
}

#[test]
fn candidate_only_waiters_rotate_at_the_applied_probe_deadline() {
    let start = Instant::now();
    let mut queue = QueueManager::new(QueueConfig {
        active_seeds: 1,
        ..QueueConfig::default()
    });
    let candidates = SeedAdmission {
        candidates: true,
        ..SeedAdmission::default()
    };
    for id in 0..3 {
        add(&mut queue, id, Seeding);
        admission(
            &mut queue,
            id,
            start + Duration::from_secs(u64::from(id)),
            candidates,
        );
    }
    assert_eq!(changes(&mut queue, start), [change(0, true)]);
    for seconds in 1..SEED_NEGOTIATION_GRACE.as_secs() {
        let now = start + Duration::from_secs(seconds);
        admission(&mut queue, 0, now, candidates);
        assert!(changes(&mut queue, now).is_empty());
        assert_eq!(
            queue.next_evaluation(),
            Some(start + SEED_NEGOTIATION_GRACE)
        );
    }
    assert_eq!(
        changes(&mut queue, start + SEED_NEGOTIATION_GRACE),
        [change(0, false), change(1, true)]
    );
    assert_eq!(
        changes(&mut queue, start + SEED_NEGOTIATION_GRACE * 2),
        [change(1, false), change(2, true)]
    );
}

#[test]
fn candidate_probes_cannot_displace_uploads_or_overtake_inbound_demand() {
    let start = Instant::now();
    let mut queue = QueueManager::new(QueueConfig {
        active_seeds: 1,
        ..QueueConfig::default()
    });
    for id in 0..3 {
        add(&mut queue, id, Seeding);
    }
    assert_eq!(changes(&mut queue, start), [change(0, true)]);
    admission(
        &mut queue,
        0,
        start,
        SeedAdmission {
            uploading: true,
            ..SeedAdmission::default()
        },
    );
    admission(
        &mut queue,
        1,
        start,
        SeedAdmission {
            candidates: true,
            ..SeedAdmission::default()
        },
    );
    admission(&mut queue, 2, start, incoming());
    assert!(changes(&mut queue, start + SEED_NEGOTIATION_GRACE).is_empty());
    admission(
        &mut queue,
        0,
        start + SEED_NEGOTIATION_GRACE,
        SeedAdmission::default(),
    );
    assert_eq!(
        changes(&mut queue, start + SEED_NEGOTIATION_GRACE),
        [change(0, false), change(2, true)]
    );
}

#[test]
fn seed_demand_cannot_take_check_download_or_disabled_capacity() {
    let now = Instant::now();
    let mut queue = QueueManager::new(QueueConfig {
        active_limit: 2,
        ..QueueConfig::default()
    });
    add(&mut queue, 0, Checking);
    add(&mut queue, 1, Downloading);
    add(&mut queue, 2, Seeding);
    admission(&mut queue, 2, now, incoming());
    assert_eq!(changes(&mut queue, now), [change(0, true), change(1, true)]);
    assert_eq!(queue.seed_pressure(now).additional_slots_needed, 1);
    queue.set_config(QueueConfig {
        active_seeds: 0,
        ..QueueConfig::default()
    });
    assert!(changes(&mut queue, now).is_empty());
    assert!(!queue.is_active(TorrentId(2)));
    queue.set_auto_managed(TorrentId(2), false);
    assert_eq!(changes(&mut queue, now), [change(2, true)]);
    assert_eq!(queue.seed_pressure(now).eligible_seeds, 0);
}

#[test]
fn scarce_seed_wins_at_first_evaluation_after_incumbent_protection() {
    for (arrival, first_due_after_protection) in [(29, 149), (30, 120)] {
        let start = Instant::now();
        let at = |seconds| start + Duration::from_secs(seconds);
        let mut queue = QueueManager::new(QueueConfig {
            active_seeds: 1,
            ..QueueConfig::default()
        });
        add(&mut queue, 0, Seeding);
        queue.update_stats(TorrentId(0), measured_seed(50));
        assert_eq!(changes(&mut queue, start), [change(0, true)]);
        add(&mut queue, 1, Seeding);
        queue.update_stats(TorrentId(1), measured_seed(1));
        for seconds in (arrival..120).step_by(30) {
            assert!(changes(&mut queue, at(seconds)).is_empty());
        }
        assert!(changes(&mut queue, at(119)).is_empty());
        assert!(queue.is_active(TorrentId(0)));
        assert_eq!(
            queue.next_evaluation(),
            Some(at(first_due_after_protection))
        );
        assert_eq!(
            changes(&mut queue, at(first_due_after_protection)),
            [change(0, false), change(1, true)]
        );
        queue.update_stats(TorrentId(0), measured_seed(0));
        queue.update_stats(TorrentId(1), measured_seed(50));
        assert!(changes(&mut queue, at(first_due_after_protection + 30)).is_empty());
    }
}

#[test]
fn measured_zero_competes_for_known_positions_while_unknown_keeps_its_place() {
    let mut queue = QueueManager::new(QueueConfig {
        active_seeds: 1,
        ..QueueConfig::default()
    });
    for id in 0..3 {
        add(&mut queue, id, Seeding);
    }
    queue.update_stats(TorrentId(0), measured_seed(50));
    queue.update_stats(TorrentId(2), measured_seed(0));
    assert_eq!(changes(&mut queue, Instant::now()), [change(2, true)]);
    assert!(
        queue
            .ranked_seeds
            .iter()
            .map(|seed| seed.id.0)
            .eq([2, 1, 0])
    );
}

#[test]
fn displaced_seed_waits_before_taking_another_incumbents_slot() {
    let start = Instant::now();
    let config = QueueConfig {
        active_seeds: 2,
        ..QueueConfig::default()
    };
    let mut queue = QueueManager::new(config);
    for (id, tick) in [(1, 0), (2, 1), (0, 2)] {
        add(&mut queue, id, Seeding);
        queue.update_stats(
            TorrentId(id),
            TorrentStats {
                up_rate: RECOVERY_RATE,
                seeding_time: Duration::from_secs(u64::from(id) * 15),
                ..TorrentStats::default()
            },
        );
        let delta = changes(&mut queue, start + EVALUATION_INTERVAL * tick);
        if id == 0 {
            assert!(delta.is_empty());
        } else {
            assert_eq!(delta, [change(id, true)]);
        }
    }

    let first_expiry = start + config.seed_hysteresis_period;
    assert_eq!(
        changes(&mut queue, first_expiry),
        [change(1, false), change(0, true)]
    );
    assert!(changes(&mut queue, first_expiry + EVALUATION_INTERVAL).is_empty());
    let second_expiry = first_expiry + config.seed_hysteresis_period;
    assert_eq!(
        changes(&mut queue, second_expiry),
        [change(2, false), change(1, true)]
    );

    assert!(queue.remove(TorrentId(0)));
    assert_eq!(
        changes(&mut queue, second_expiry),
        [change(0, false), change(2, true)]
    );
}

#[test]
fn slow_downloads_expand_but_seed_transfer_capacity_remains_bounded() {
    let start = Instant::now();
    let config = QueueConfig {
        active_downloads: 1,
        active_seeds: 1,
        ..QueueConfig::default()
    };
    let mut queue = QueueManager::new(config);
    for (id, state) in (0..).zip([Downloading, Downloading, Seeding, Seeding]) {
        add(&mut queue, id, state);
    }
    let mut active = BTreeSet::new();
    assert_eq!(
        observe(&mut queue, start, &mut active),
        [change(0, true), change(2, true)]
    );

    for tick in 1..=12 {
        let elapsed = EVALUATION_INTERVAL * tick;
        let delta = observe(&mut queue, start + elapsed, &mut active);
        if elapsed == config.slow_grace_period {
            assert_eq!(delta, [change(1, true)]);
        } else {
            assert!(delta.is_empty(), "tick {tick}: {delta:?}");
        }
    }
}

#[test]
fn download_rate_controls_slow_exemption_but_seed_rate_cannot_expand_capacity() {
    let start = Instant::now();
    let config = QueueConfig {
        active_downloads: 1,
        active_seeds: 1,
        ..QueueConfig::default()
    };
    let mut queue = QueueManager::new(config);
    for (id, state) in (0..).zip([Downloading, Downloading, Seeding, Seeding]) {
        add(&mut queue, id, state);
    }
    for id in [1, 3] {
        queue.update_stats(
            TorrentId(id),
            TorrentStats {
                down_rate: u64::MAX,
                up_rate: u64::MAX,
                ..TorrentStats::default()
            },
        );
    }
    let rates = |queue: &mut QueueManager, rate| {
        // The opposite direction would give the wrong result.
        for (id, down_rate, up_rate) in [(0, rate, u64::MAX), (2, u64::MAX, rate)] {
            queue.update_stats(
                TorrentId(id),
                TorrentStats {
                    down_rate,
                    up_rate,
                    ..TorrentStats::default()
                },
            );
        }
    };
    rates(&mut queue, SLOW_RATE);
    assert_eq!(
        changes(&mut queue, start),
        [change(0, true), change(2, true)]
    );
    rates(&mut queue, SLOW_RATE - 1);
    assert!(changes(&mut queue, start + Duration::from_secs(90)).is_empty());

    let mut now = start + config.slow_grace_period;
    rates(&mut queue, SLOW_RATE);
    assert!(changes(&mut queue, now).is_empty());
    now += EVALUATION_INTERVAL;
    rates(&mut queue, SLOW_RATE - 1);
    assert_eq!(changes(&mut queue, now), [change(1, true)]);

    for rate in [SLOW_RATE + 1, SLOW_RATE - 1, RECOVERY_RATE - 1, SLOW_RATE] {
        now += EVALUATION_INTERVAL;
        rates(&mut queue, rate);
        assert!(changes(&mut queue, now).is_empty());
    }
    now += EVALUATION_INTERVAL;
    rates(&mut queue, RECOVERY_RATE);
    assert_eq!(changes(&mut queue, now), [change(1, false)]);
}

#[test]
fn waiting_and_state_transitions_do_not_age_the_new_grace_period() {
    let start = Instant::now();
    let config = QueueConfig {
        active_downloads: 1,
        active_seeds: 1,
        ..QueueConfig::default()
    };
    let mut queue = QueueManager::new(config);
    for id in 0..3 {
        add(&mut queue, id, Downloading);
    }
    assert_eq!(changes(&mut queue, start), [change(0, true)]);
    // Make the waiting download start at the end of a long wait.
    assert!(queue.remove(TorrentId(0)));
    let now = start + config.slow_grace_period * 2;
    assert_eq!(
        changes(&mut queue, now),
        [change(0, false), change(1, true)]
    );
    assert!(changes(&mut queue, now + EVALUATION_INTERVAL).is_empty());
    let now = now + config.slow_grace_period;
    assert_eq!(changes(&mut queue, now), [change(2, true)]);

    add(&mut queue, 3, Seeding);
    assert!(queue.set_state(TorrentId(1), Seeding));
    assert!(changes(&mut queue, now).is_empty());
    assert!(changes(&mut queue, now + EVALUATION_INTERVAL).is_empty());
    assert!(changes(&mut queue, now + config.slow_grace_period).is_empty());
}

#[test]
fn mutation_batches_publish_only_net_changes() {
    let now = Instant::now();
    let mut queue = QueueManager::new(QueueConfig::default());
    assert_eq!(queue.next_evaluation(), None);
    add(&mut queue, 0, Checking);
    assert_eq!(changes(&mut queue, now), [change(0, true)]);

    assert!(!queue.add(TorrentId(0), managed(Paused)));
    assert!(!queue.set_state(TorrentId(0), Checking));
    assert_eq!(queue.next_evaluation(), Some(now + EVALUATION_INTERVAL));
    assert!(queue.remove(TorrentId(0)));
    assert!(!queue.remove(TorrentId(0)));
    assert!(!queue.update_stats(TorrentId(0), TorrentStats::default()));
    add(&mut queue, 0, Checking);
    assert_eq!(queue.next_evaluation(), None);
    assert!(changes(&mut queue, now).is_empty());

    add(&mut queue, 2, Seeding);
    assert!(queue.remove(TorrentId(2)));
    assert!(changes(&mut queue, now).is_empty());
    assert!(queue.remove(TorrentId(0)));
    assert_eq!(changes(&mut queue, now), [change(0, false)]);
    assert!(changes(&mut queue, now + EVALUATION_INTERVAL).is_empty());
}

fn observe(
    queue: &mut QueueManager,
    now: Instant,
    active: &mut BTreeSet<TorrentId>,
) -> Vec<Change> {
    let delta = changes(queue, now);
    let mut previous_key = None;
    let mut reported = BTreeSet::new();
    for change in &delta {
        let key = (change.active, change.id);
        assert!(previous_key.is_none_or(|last| last < key));
        previous_key = Some(key);
        assert!(reported.insert(change.id), "repeated change: {change:?}");
        if change.active {
            assert!(active.insert(change.id), "duplicate activation: {change:?}");
        } else {
            assert!(
                active.remove(&change.id),
                "spurious deactivation: {change:?}"
            );
        }
    }
    let committed = queue
        .torrents
        .iter()
        .filter_map(|(&id, torrent)| torrent.active.then_some(id));
    assert!(
        active.iter().copied().eq(committed),
        "incomplete activity delta"
    );
    delta
}

#[derive(Clone, Copy, Debug)]
struct SimTorrent {
    info: TorrentInfo,
    stats: TorrentStats,
    started: Option<Instant>,
}

fn check_limits(
    config: QueueConfig,
    torrents: &mut [Option<SimTorrent>],
    active: &BTreeSet<TorrentId>,
    now: Instant,
) -> usize {
    let mut total = 0;
    let mut checking = 0;
    let mut downloading = 0;
    let mut seeding = 0;
    for (id, torrent) in (0..).map(TorrentId).zip(torrents) {
        let is_active = active.contains(&id);
        let Some(torrent) = torrent else {
            assert!(!is_active, "removed torrent {id:?} is active");
            continue;
        };
        if torrent.info.state == Paused || !torrent.info.auto_managed {
            assert_eq!(is_active, torrent.info.state != Paused, "{id:?}");
        }
        if !is_active {
            torrent.started = None;
            continue;
        }
        let started = *torrent.started.get_or_insert(now);
        if !torrent.info.auto_managed {
            continue;
        }
        total += 1;
        let in_grace = now.duration_since(started) < config.slow_grace_period;
        match torrent.info.state {
            Checking => checking += 1,
            Downloading => {
                downloading += usize::from(in_grace || torrent.stats.down_rate >= RECOVERY_RATE)
            }
            Seeding => seeding += 1,
            Paused => unreachable!("paused activity checked above"),
        }
    }
    assert!(total <= config.active_limit, "{total} active");
    assert!(checking <= config.active_checking, "{checking} checking");
    assert!(
        downloading <= config.active_downloads,
        "{downloading} downloads"
    );
    assert!(seeding <= config.active_seeds, "{seeding} seeds");
    total
}

#[test]
fn two_thousand_torrents_preserve_transfer_limits_and_download_progress() {
    let config = QueueConfig {
        active_downloads: 8,
        active_seeds: 20,
        ..QueueConfig::default()
    };
    let mut queue = QueueManager::new(config);
    let mut torrents = Vec::new();
    let mut active = BTreeSet::<TorrentId>::new();
    let start = Instant::now();
    for id in 0..2_000 {
        let state = match id % 10 {
            0 => Checking,
            1 => Paused,
            2..=5 => Downloading,
            _ => Seeding,
        };
        let info = TorrentInfo {
            state,
            auto_managed: id % 79 != 0,
        };
        let fast = id % 251 == 0 || id >= 1_600 || (state == Downloading && id >= 400);
        let rate = if fast { 64 * 1024 } else { 0 };
        queue.add(TorrentId(id), info);
        let stats = TorrentStats {
            down_rate: rate,
            up_rate: rate,
            swarm: Some(SwarmCounts {
                seeders: id,
                leechers: 1,
            }),
            ..TorrentStats::default()
        };
        queue.update_stats(TorrentId(id), stats);
        torrents.push(Some(SimTorrent {
            info,
            stats,
            started: None,
        }));
    }

    for tick in 0..160 {
        let now = start + EVALUATION_INTERVAL * tick;
        for &id in &active {
            if let Some(torrent) = &mut torrents[id.0 as usize]
                && torrent.info.state == Seeding
            {
                torrent.stats.seeding_time += EVALUATION_INTERVAL;
                queue.update_stats(id, torrent.stats);
            }
        }
        observe(&mut queue, now, &mut active);
        let total = check_limits(config, &mut torrents, &active, now);
        if tick >= 140 {
            assert!(total > config.active_downloads + config.active_seeds);
            assert!(active.contains(&TorrentId(2)));
        }
        assert!(observe(&mut queue, now, &mut active).is_empty());
    }

    assert!(queue.set_state(TorrentId(10), Paused));
    assert_eq!(
        changes(&mut queue, start + EVALUATION_INTERVAL * 159),
        [change(10, false), change(20, true)]
    );
}

#[test]
fn every_unfinished_torrent_has_a_position_and_a_seed_has_none() {
    let mut queue = QueueManager::new(QueueConfig::default());
    add(&mut queue, 0, Checking);
    add(&mut queue, 1, Paused);
    add(&mut queue, 2, Downloading);
    add(&mut queue, 3, Seeding);
    assert_eq!(
        [0, 1, 2, 3].map(|id| queue.position(TorrentId(id))),
        [Some(0), Some(1), Some(2), None]
    );
    assert!(queue.set_state(TorrentId(2), Seeding));
    assert_eq!(queue.position(TorrentId(2)), None);
    assert_eq!(queue.download_order(), [TorrentId(0), TorrentId(1)]);
}

#[test]
fn move_to_clamps_and_reports_changes() {
    let mut queue = QueueManager::new(QueueConfig::default());
    for id in 0..4 {
        add(&mut queue, id, Downloading);
    }
    assert!(queue.move_to(TorrentId(3), 1));
    assert_eq!(
        queue.download_order(),
        [TorrentId(0), TorrentId(3), TorrentId(1), TorrentId(2)]
    );
    assert!(!queue.move_to(TorrentId(3), 1));
    assert!(queue.move_to(TorrentId(0), 99));
    assert_eq!(queue.position(TorrentId(0)), Some(3));
    assert!(!queue.move_to(TorrentId(9), 0));
}

#[test]
fn is_active_follows_evaluations_and_config_changes_apply() {
    let now = Instant::now();
    let mut queue = QueueManager::new(QueueConfig {
        active_downloads: 1,
        ..QueueConfig::default()
    });
    add(&mut queue, 0, Downloading);
    add(&mut queue, 1, Downloading);
    assert!(!queue.is_active(TorrentId(0)));
    assert_eq!(changes(&mut queue, now), [change(0, true)]);
    assert!(queue.is_active(TorrentId(0)) && !queue.is_active(TorrentId(1)));
    queue.set_config(QueueConfig {
        active_downloads: usize::MAX,
        ..QueueConfig::default()
    });
    assert_eq!(changes(&mut queue, now), [change(1, true)]);
    assert!(!queue.is_active(TorrentId(7)));
}

#[derive(Clone, Copy, Debug)]
enum Operation {
    Add(TorrentInfo),
    Remove,
    State(TorrentState),
    AutoManaged(bool),
    Stats(TorrentStats),
    MoveUp,
    MoveDown,
    MoveTop,
    MoveBottom,
    Evaluate(u32),
}

fn operations() -> impl Strategy<Value = Operation> {
    let state = proptest::sample::select(&[Checking, Downloading, Seeding, Paused]);
    let rate = prop_oneof![Just(0u64), Just(4096u64)];
    prop_oneof![
        3 => (state.clone(), any::<bool>()).prop_map(|(state, forced)| Operation::Add(TorrentInfo {
            state,
            auto_managed: !forced,
        })),
        1 => Just(Operation::Remove),
        1 => state.prop_map(Operation::State),
        1 => any::<bool>().prop_map(Operation::AutoManaged),
        2 => (rate.clone(), rate, proptest::option::of((0..4u32, 0..4u32)), 0..4u64, 0..4u64, 0..10u64)
            .prop_map(|(down_rate, up_rate, counts, total_uploaded, total_size, tick)| {
                Operation::Stats(TorrentStats {
                    down_rate,
                    up_rate,
                    swarm: counts.map(|(seeders, leechers)| SwarmCounts { seeders, leechers }),
                    total_uploaded,
                    total_size,
                    seeding_time: Duration::from_secs(tick * 15),
                })
            }),
        1 => Just(Operation::MoveUp),
        1 => Just(Operation::MoveDown),
        1 => Just(Operation::MoveTop),
        1 => Just(Operation::MoveBottom),
        4 => (1..=8u32).prop_map(Operation::Evaluate),
    ]
}

fn apply_operation(
    queue: &mut QueueManager,
    id: TorrentId,
    torrent: &mut Option<SimTorrent>,
    op: Operation,
) -> bool {
    match op {
        Operation::Add(info) => {
            let added = queue.add(id, info);
            assert_eq!(added, torrent.is_none());
            torrent.get_or_insert(SimTorrent {
                info,
                stats: TorrentStats::default(),
                started: None,
            });
            added
        }
        Operation::Remove => {
            let removed = torrent.take().is_some();
            assert_eq!(queue.remove(id), removed);
            removed
        }
        Operation::State(state) => {
            let changed = torrent.is_some_and(|t| t.info.state != state);
            assert_eq!(queue.set_state(id, state), changed);
            if let Some(torrent) = torrent.as_mut().filter(|_| changed) {
                torrent.info.state = state;
                torrent.started = None;
            }
            changed
        }
        Operation::AutoManaged(auto_managed) => {
            let changed = torrent.is_some_and(|t| t.info.auto_managed != auto_managed);
            assert_eq!(queue.set_auto_managed(id, auto_managed), changed);
            if let Some(torrent) = torrent {
                torrent.info.auto_managed = auto_managed;
            }
            changed
        }
        Operation::Stats(stats) => {
            assert_eq!(queue.update_stats(id, stats), torrent.is_some());
            torrent
                .as_mut()
                .is_some_and(|torrent| std::mem::replace(&mut torrent.stats, stats) != stats)
        }
        Operation::MoveUp => queue.move_up(id),
        Operation::MoveDown => queue.move_down(id),
        Operation::MoveTop => queue.move_top(id),
        Operation::MoveBottom => queue.move_bottom(id),
        Operation::Evaluate(_) => false,
    }
}

const SIM_TORRENTS: usize = 16;

fn count() -> impl Strategy<Value = u32> {
    prop_oneof![Just(0), Just(u32::MAX), any::<u32>()]
}

fn swarm_counts() -> impl Strategy<Value = SwarmCounts> {
    (count(), count()).prop_map(|(seeders, leechers)| SwarmCounts { seeders, leechers })
}

fn seed_ranks() -> impl Strategy<Value = Vec<SeedRank>> {
    proptest::collection::vec(
        (
            proptest::option::of(swarm_counts()),
            0..4u64,
            0..4u64,
            any::<bool>(),
            0..3u8,
        ),
        1..40,
    )
    .prop_map(|seeds| {
        seeds
            .into_iter()
            .enumerate()
            .map(
                |(position, (swarm, uploaded, time, active, class))| SeedRank {
                    id: TorrentId(position as u32),
                    position,
                    stats: TorrentStats {
                        swarm,
                        total_uploaded: uploaded,
                        total_size: 4,
                        seeding_time: Duration::from_secs(time),
                        ..TorrentStats::default()
                    },
                    active,
                    preference: [
                        SeedPreference::Protected,
                        SeedPreference::Ranked,
                        SeedPreference::RecentlyStopped,
                    ][usize::from(class)],
                },
            )
            .collect()
    })
}

fn rank_of_first(mut ranks: Vec<SeedRank>, counts: SwarmCounts) -> Option<usize> {
    ranks.first_mut()?.stats.swarm = Some(counts);
    order_seeds(&mut ranks, &mut Vec::new());
    ranks.iter().position(|seed| seed.id == TorrentId(0))
}

proptest! {
    #[test]
    fn seed_order_is_deterministic_and_preserves_every_candidate_and_unknown_position(
        mut seeds in seed_ranks(),
    ) {
        let mut baseline = seeds.clone();
        baseline.sort_unstable_by(SeedRank::compare_baseline);
        let mut reversed = seeds.clone();
        reversed.reverse();
        let mut scratch = Vec::new();
        order_seeds(&mut seeds, &mut scratch);
        order_seeds(&mut reversed, &mut scratch);
        prop_assert!(seeds.iter().map(|s| s.id).eq(reversed.iter().map(|s| s.id)));
        let mut ids: Vec<_> = seeds.iter().map(|s| s.id.0).collect();
        ids.sort_unstable();
        prop_assert!(ids.into_iter().eq(0..seeds.len() as u32));
        for (original, ranked) in baseline.iter().zip(&seeds) {
            prop_assert_eq!(original.preference, ranked.preference);
            if original.stats.swarm.is_none() {
                prop_assert_eq!(original.id, ranked.id);
            }
        }
        let known = seeds.iter().filter(|s| s.stats.swarm.is_some());
        prop_assert!(known.is_sorted_by(|a, b| a.compare_known(b) != Ordering::Greater));
    }

    #[test]
    fn increasing_seeders_cannot_improve_rank_and_more_leechers_cannot_worsen_it(
        seeds in seed_ranks(),
        counts in swarm_counts(),
        extra_seeders in count(),
        extra_leechers in count(),
    ) {
        let before = rank_of_first(seeds.clone(), counts).expect("candidate is present");
        let more_seeders = rank_of_first(seeds.clone(), SwarmCounts {
            seeders: counts.seeders.saturating_add(extra_seeders),
            ..counts
        }).expect("candidate is present");
        let more_leechers = rank_of_first(seeds, SwarmCounts {
            leechers: counts.leechers.saturating_add(extra_leechers),
            ..counts
        }).expect("candidate is present");
        prop_assert!(more_seeders >= before);
        prop_assert!(more_leechers <= before);
    }

    #[test]
    fn swarm_ratio_matches_wider_arithmetic_at_u32_extremes(
        a in swarm_counts(),
        b in swarm_counts(),
    ) {
        let numerator = u128::from(a.seeders) * u128::from(b.leechers.max(1));
        let denominator = u128::from(b.seeders) * u128::from(a.leechers.max(1));
        prop_assert_eq!(a.compare_ratio(b), numerator.cmp(&denominator));
    }

    #[test]
    fn arbitrary_operation_sequences_preserve_limits_and_delta_invariants(
        limits in (0..5usize, 0..5usize, 0..4usize, 0..=SIM_TORRENTS),
        times in (1..=4u32, 1..=4u32),
        operations in proptest::collection::vec((0..SIM_TORRENTS, operations()), 1..180),
    ) {
        let config = QueueConfig {
            active_downloads: limits.0,
            active_seeds: limits.1,
            active_checking: limits.2,
            active_limit: limits.3,
            slow_grace_period: EVALUATION_INTERVAL * times.0,
            seed_hysteresis_period: EVALUATION_INTERVAL * times.1,
        };
        let mut queue = QueueManager::new(config);
        let mut torrents = [None; SIM_TORRENTS];
        let mut active = BTreeSet::new();
        let mut last_toggle: [Option<Instant>; SIM_TORRENTS] = [None; SIM_TORRENTS];
        let mut higher_priority_count = 0;
        let mut seed_count = 0;
        let mut now = Instant::now();

        for (index, operation) in operations {
            let id = TorrentId(index as u32);
            let ticks = match operation {
                Operation::Evaluate(ticks) => ticks,
                _ => 1,
            };
            let changed = apply_operation(&mut queue, id, &mut torrents[index], operation);
            for _ in 0..ticks {
                now += EVALUATION_INTERVAL;
                let delta = observe(&mut queue, now, &mut active);
                let total = check_limits(config, &mut torrents, &active, now);
                let expected_grants: BTreeSet<_> = active.iter().copied().filter(|id| {
                    torrents[id.0 as usize].is_some_and(|torrent| {
                        torrent.info.auto_managed && torrent.info.state == Seeding
                    })
                }).collect();
                prop_assert_eq!(
                    queue.seed_grant_order().iter().copied().collect::<BTreeSet<_>>(),
                    expected_grants,
                );
                let higher_priority_before = higher_priority_count;
                higher_priority_count = active.iter().filter(|id| {
                    torrents[id.0 as usize].is_some_and(|torrent| {
                        torrent.info.auto_managed && torrent.info.state != Seeding
                    })
                }).count();
                let seeds_before = seed_count;
                seed_count = total - higher_priority_count;
                prop_assert!(observe(&mut queue, now, &mut active).is_empty());

                if changed {
                    // Start the stability window after the new inputs take effect.
                    last_toggle.fill(None);
                    continue;
                }
                for change in delta {
                    let index = change.id.0 as usize;
                    let seed = torrents[index].is_some_and(|torrent| torrent.info.state == Seeding);
                    // Seed capacity can grow when transfers become slow, and shrink
                    // when higher priority transfers reclaim shared capacity.
                    let capacity_changed = seed && if change.active {
                        seed_count > seeds_before
                    } else {
                        total == config.active_limit && higher_priority_count > higher_priority_before
                    };
                    prop_assert!(
                        capacity_changed || last_toggle[index].is_none_or(|last| {
                            now.duration_since(last) >= config.seed_hysteresis_period
                        }),
                        "repeated automatic toggle for {:?} within {:?}",
                        change.id,
                        config.seed_hysteresis_period
                    );
                    last_toggle[index] = Some(now);
                }
            }
        }
    }
}
