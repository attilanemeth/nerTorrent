use super::*;

fn start(slots: usize, state: TorrentState, count: u32, now: Instant) -> Choker {
    let mut choker = Choker::new(Config {
        slots,
        ..Config::default()
    });
    assert!(choker.add_torrent(TorrentId(0), state));
    for id in 0..count {
        connect(&mut choker, TorrentId(0), PeerId(id), now);
    }
    choker
}

fn connect(choker: &mut Choker, torrent: TorrentId, id: PeerId, now: Instant) {
    assert!(choker.add_peer(torrent, id, now));
    assert!(choker.update_peer(id, interested()));
}

fn interested() -> PeerStats {
    PeerStats {
        interested: true,
        ..PeerStats::default()
    }
}

fn regular(choker: &Choker) -> Vec<PeerId> {
    choker
        .active
        .iter()
        .filter_map(|(&id, slot)| (*slot == Slot::Regular).then_some(id))
        .collect()
}

fn grant(id: u32) -> Decision {
    Decision {
        peer: PeerId(id),
        choke: false,
    }
}

fn revoke(id: u32) -> Decision {
    Decision {
        peer: PeerId(id),
        choke: true,
    }
}

#[test]
fn ranks_downloads_by_bytes_since_last_regular_round() {
    let now = Instant::now();
    let mut choker = start(2, TorrentState::Leeching, 3, now);
    choker.update_peer(
        PeerId(0),
        PeerStats {
            uploaded_to_us_bytes: 1000,
            ..interested()
        },
    );
    choker.tick(now);
    assert_eq!(regular(&choker), [PeerId(0)]);
    let challenger = if choker.active.contains_key(&PeerId(1)) {
        PeerId(2)
    } else {
        PeerId(1)
    };
    choker.update_peer(
        challenger,
        PeerStats {
            uploaded_to_us_bytes: 100,
            ..interested()
        },
    );
    assert_eq!(choker.tick(now + ROUND_INTERVAL).count(), 2);
    assert_eq!(regular(&choker), [challenger]);
}

#[test]
fn protects_two_download_slots_per_torrent_and_redistributes_unused_slots() {
    let now = Instant::now();
    let mut choker = Choker::new(Config {
        slots: 9,
        ..Config::default()
    });
    let demands = [2, 3, 8, 2, 0];
    for (id, count) in (0..).zip(demands) {
        let torrent = TorrentId(id);
        let state = if id < 2 {
            TorrentState::Leeching
        } else {
            TorrentState::Seeding
        };
        assert!(choker.add_torrent(torrent, state));
        for peer in 0..count {
            connect(&mut choker, torrent, PeerId(10 * id + peer), now);
        }
    }
    assert_eq!(choker.tick(now).count(), 9);
    // Six slots go to the floors. The three surplus slots are shared at 1:7:1.
    assert_eq!(active_by_torrent::<5>(&choker), [2, 3, 3, 1, 0]);
    assert_eq!(choker.tick(now + ROUND_INTERVAL).count(), 2);
    assert_eq!(active_by_torrent::<5>(&choker), [2, 2, 4, 1, 0]);
    choker.tick(now + OPTIMISTIC_INTERVAL);
    assert_eq!(active_by_torrent::<5>(&choker), [2, 2, 3, 2, 0]);
}

#[test]
fn rotates_scarce_seed_slots_even_when_torrent_demands_differ() {
    let now = Instant::now();
    let mut choker = start(3, TorrentState::Leeching, 2, now);
    for (torrent, count) in [(1, 8), (2, 1)] {
        assert!(choker.add_torrent(TorrentId(torrent), TorrentState::Seeding));
        for peer in 0..count {
            connect(
                &mut choker,
                TorrentId(torrent),
                PeerId(torrent * 10 + peer),
                now,
            );
        }
    }
    choker.tick(now);
    assert_eq!(active_by_torrent::<3>(&choker), [2, 1, 0]);
    choker.tick(now + ROUND_INTERVAL);
    assert_eq!(active_by_torrent::<3>(&choker), [2, 0, 1]);
}

#[test]
fn scarce_download_slots_rotate_and_give_first_slots_priority() {
    let now = Instant::now();
    let mut choker = Choker::new(Config {
        slots: 4,
        ..Config::default()
    });
    for id in 0..3 {
        let torrent = TorrentId(id);
        assert!(choker.add_torrent(torrent, TorrentState::Leeching));
        for peer in 0..3 {
            connect(&mut choker, torrent, PeerId(10 * id + peer), now);
        }
    }
    let mut grants = [0; 3];
    for round in 0..3 {
        choker.tick(now + ROUND_INTERVAL * round);
        for (total, active) in grants.iter_mut().zip(active_by_torrent::<3>(&choker)) {
            assert!(active >= 1);
            *total += active;
        }
    }
    assert_eq!(grants, [4, 4, 4]);

    let mut choker = Choker::new(Config {
        slots: 1,
        ..Config::default()
    });
    for id in 0..3 {
        assert!(choker.add_torrent(TorrentId(id), TorrentState::Leeching));
        connect(&mut choker, TorrentId(id), PeerId(id), now);
    }
    for round in 0..3 {
        choker.tick(now + ROUND_INTERVAL * round);
        assert_eq!(
            choker.active.keys().copied().collect::<Vec<_>>(),
            [PeerId(round)]
        );
    }
}

#[test]
fn trial_only_wakes_do_not_advance_scarce_regular_slots() {
    let now = Instant::now();
    let mut choker = start(1, TorrentState::Leeching, 1, now);
    for id in 1..3 {
        assert!(choker.add_torrent(TorrentId(id), TorrentState::Leeching));
        connect(&mut choker, TorrentId(id), PeerId(id), now);
    }
    for (seconds, peer) in [
        (0, 0),
        (16, 1),
        (30, 1),
        (31, 2),
        (46, 0),
        (60, 0),
        (61, 1),
        (76, 2),
        (90, 2),
        (91, 0),
    ] {
        let changes = choker.tick(now + Duration::from_secs(seconds));
        if seconds > 0 && seconds % 30 == 0 {
            assert_eq!(changes.count(), 0);
        }
        assert_eq!(regular(&choker), [PeerId(peer)], "at {seconds}s");
    }
}

#[test]
fn rotates_seed_turns_at_piece_quota_or_time_cap() {
    let now = Instant::now();
    let mut choker = start(1, TorrentState::Seeding, 4, now);
    choker.update_peer(
        PeerId(0),
        PeerStats {
            is_seed: true,
            ..interested()
        },
    );
    assert_eq!(choker.tick(now).collect::<Vec<_>>(), [grant(1)]);
    choker.update_peer(
        PeerId(1),
        PeerStats {
            pieces_sent_since_unchoke: SEED_PIECE_QUOTA - 1,
            ..interested()
        },
    );
    assert_eq!(choker.tick(now + ROUND_INTERVAL).count(), 0);
    choker.update_peer(
        PeerId(1),
        PeerStats {
            pieces_sent_since_unchoke: SEED_PIECE_QUOTA,
            ..interested()
        },
    );
    let next_turn = now + ROUND_INTERVAL * 2;
    assert_eq!(
        choker.tick(next_turn).collect::<Vec<_>>(),
        [revoke(1), grant(2)]
    );
    assert_eq!(
        choker
            .tick(next_turn + SEED_TIME_CAP - ROUND_INTERVAL)
            .count(),
        0
    );
    assert_eq!(
        choker.tick(next_turn + SEED_TIME_CAP).collect::<Vec<_>>(),
        [revoke(2), grant(3)]
    );
    assert_eq!(
        choker
            .tick(next_turn + SEED_TIME_CAP * 2)
            .collect::<Vec<_>>(),
        [revoke(3), grant(1)]
    );
}

#[test]
fn new_seed_waiters_join_behind_previously_choked_peers() {
    let now = Instant::now();
    let mut choker = start(1, TorrentState::Seeding, 2, now);
    assert_eq!(choker.tick(now).collect::<Vec<_>>(), [grant(0)]);
    let second_turn = now + SEED_TIME_CAP;
    assert_eq!(
        choker.tick(second_turn).collect::<Vec<_>>(),
        [revoke(0), grant(1)]
    );
    connect(
        &mut choker,
        TorrentId(0),
        PeerId(2),
        second_turn + Duration::from_secs(1),
    );
    assert_eq!(
        choker.tick(second_turn + SEED_TIME_CAP).collect::<Vec<_>>(),
        [revoke(1), grant(0)]
    );
}

#[test]
fn expired_seed_trial_yields_its_slot_to_a_waiting_peer() {
    let now = Instant::now();
    let mut choker = start(2, TorrentState::Seeding, 4, now);
    assert_eq!(choker.tick(now).count(), 2);
    let Some((&trial, _)) = choker
        .active
        .iter()
        .find(|(_, slot)| **slot == Slot::Optimistic)
    else {
        panic!("expected a trial slot");
    };
    choker.update_peer(
        trial,
        PeerStats {
            pieces_sent_since_unchoke: SEED_PIECE_QUOTA,
            ..interested()
        },
    );
    let changes: Vec<_> = choker.tick(now + ROUND_INTERVAL).collect();
    assert_eq!(changes.len(), 2);
    assert_eq!(changes[0], revoke(trial.0));
    assert!(!changes[1].choke);
    assert_eq!(choker.active.len(), 2);
}

#[test]
fn changes_optimistic_peers_every_thirty_seconds() {
    let now = Instant::now();
    let mut choker = start(10, TorrentState::Leeching, 20, now);
    let trials = |choker: &Choker| {
        choker
            .active
            .iter()
            .filter_map(|(&peer, slot)| (*slot == Slot::Optimistic).then_some(peer))
            .collect::<Vec<_>>()
    };
    assert_eq!(choker.next_deadline(), None);
    assert_eq!(choker.tick(now).count(), 10);
    let first = trials(&choker);
    assert_eq!(first.len(), 2);
    assert_eq!(choker.next_deadline(), Some(now + ROUND_INTERVAL));
    assert_eq!(
        choker
            .tick(now + ROUND_INTERVAL - Duration::from_secs(1))
            .count(),
        0
    );
    assert_eq!(choker.tick(now + ROUND_INTERVAL).count(), 0);
    assert_eq!(trials(&choker), first);
    assert_eq!(choker.tick(now + OPTIMISTIC_INTERVAL).count(), 4);
    let second = trials(&choker);
    assert_eq!(second.len(), 2);
    assert!(first.iter().all(|peer| !second.contains(peer)));
}

#[test]
fn single_slot_seed_torrents_share_the_session_trial_budget() {
    let now = Instant::now();
    let mut choker = Choker::new(Config {
        slots: 10,
        ..Config::default()
    });
    for id in 0..10 {
        let torrent = TorrentId(id);
        assert!(choker.add_torrent(torrent, TorrentState::Seeding));
        for peer in 0..3 {
            connect(&mut choker, torrent, PeerId(id * 10 + peer), now);
        }
    }
    for (seconds, expected) in [
        (0, [0, 1]),
        (16, [0, 1]),
        (30, [2, 3]),
        (31, [2, 3]),
        (46, [2, 3]),
        (60, [4, 5]),
        (61, [4, 5]),
    ] {
        choker.tick(now + Duration::from_secs(seconds));
        assert_eq!(active_by_torrent::<10>(&choker), [1; 10]);
        assert_eq!(trial_torrents(&choker), expected, "at {seconds}s");
    }
}

#[test]
fn single_slot_seed_trials_rotate_when_a_multi_slot_seed_also_runs_trials() {
    let now = Instant::now();
    let mut choker = start(10, TorrentState::Seeding, 9, now);
    for id in 1..9 {
        let torrent = TorrentId(id);
        assert!(choker.add_torrent(torrent, TorrentState::Seeding));
        for peer in 0..2 {
            connect(&mut choker, torrent, PeerId(id * 10 + peer), now);
        }
    }
    for round in 0..4 {
        choker.tick(now + OPTIMISTIC_INTERVAL * round);
        assert_eq!(active_by_torrent::<9>(&choker), [2, 1, 1, 1, 1, 1, 1, 1, 1]);
        assert_eq!(trial_torrents(&choker), [0, 1 + round]);
    }
}

fn trial_torrents(choker: &Choker) -> Vec<u32> {
    choker
        .active
        .iter()
        .filter_map(|(&id, &slot)| (slot == Slot::Optimistic).then_some(id.0 / 10))
        .collect()
}

#[test]
fn optimistic_draw_weights_new_connections_three_to_one() {
    let old = Instant::now();
    let now = old + OPTIMISTIC_INTERVAL;
    const DRAWS: u64 = 4096;
    for (state, slots) in [(TorrentState::Leeching, 1), (TorrentState::Seeding, 2)] {
        let mut new_wins = 0;
        for rng_seed in 0..DRAWS {
            let mut choker = Choker::new(Config {
                slots,
                rng_seed,
                ..Config::default()
            });
            let torrent = TorrentId(0);
            assert!(choker.add_torrent(torrent, state));
            connect(&mut choker, torrent, PeerId(0), old);
            connect(&mut choker, torrent, PeerId(1), now);
            if state == TorrentState::Seeding {
                assert!(choker.add_torrent(TorrentId(1), state));
                connect(&mut choker, TorrentId(1), PeerId(2), old);
            }
            choker.tick(now);
            new_wins += u64::from(choker.active.get(&PeerId(1)) == Some(&Slot::Optimistic));
        }
        assert!(
            (DRAWS * 72 / 100..DRAWS * 78 / 100).contains(&new_wins),
            "{state:?}: {new_wins} of {DRAWS} draws picked the new peer",
        );
    }
}

#[test]
fn snubbed_and_silent_peers_do_not_rank_as_fast() {
    let now = Instant::now();
    let round = now + SNUB_TIMEOUT;
    let mut choker = start(2, TorrentState::Leeching, 4, now);
    for (id, bytes, received, snubbed) in [
        (0, 10000, Some(now), false),
        (1, 1000, Some(round), true),
        (2, 100, None, false),
        (3, 1, Some(round), false),
    ] {
        choker.update_peer(
            PeerId(id),
            PeerStats {
                uploaded_to_us_bytes: bytes,
                last_piece_received_at: received,
                snubbed,
                ..interested()
            },
        );
    }
    choker.tick(round);
    assert_eq!(regular(&choker), [PeerId(3)]);
}

#[test]
fn interest_changes_between_rounds_obey_vacancy_setting() {
    let now = Instant::now();
    for fill_free_slots in [false, true] {
        let mut choker = start(1, TorrentState::Seeding, 2, now);
        choker.config.fill_free_slots = fill_free_slots;
        choker.update_peer(PeerId(1), PeerStats::default());
        assert_eq!(choker.tick(now).collect::<Vec<_>>(), [grant(0)]);

        let between = now + Duration::from_secs(1);
        choker.update_peer(PeerId(1), interested());
        assert_eq!(choker.tick(between).count(), 0);
        choker.update_peer(PeerId(0), PeerStats::default());
        assert_eq!(choker.next_deadline(), Some(between));
        let expected = if fill_free_slots {
            vec![revoke(0), grant(1)]
        } else {
            vec![revoke(0)]
        };
        assert_eq!(choker.tick(between).collect::<Vec<_>>(), expected);
        assert_eq!(choker.tick(between).count(), 0);
        assert_eq!(
            choker.tick(now + ROUND_INTERVAL).collect::<Vec<_>>(),
            if fill_free_slots {
                vec![]
            } else {
                vec![grant(1)]
            }
        );
    }
}

#[test]
fn removal_frees_slots_and_peer_ids_can_be_reused() {
    let now = Instant::now();
    let mut choker = start(1, TorrentState::Seeding, 3, now);
    assert_eq!(choker.tick(now).collect::<Vec<_>>(), [grant(0)]);
    assert!(choker.remove_peer(PeerId(0)));
    assert!(!choker.update_peer(PeerId(0), interested()));
    assert_eq!(choker.tick(now).collect::<Vec<_>>(), [grant(1)]);
    assert!(choker.remove_peer(PeerId(2))); // Was moved when peer 0 was removed.
    assert!(choker.add_peer(TorrentId(0), PeerId(0), now));
    assert!(choker.remove_torrent(TorrentId(0)));
    assert!(!choker.remove_peer(PeerId(0)));
    assert!(!choker.remove_peer(PeerId(1)));
    assert_eq!(choker.tick(now + ROUND_INTERVAL).count(), 0);
}

#[test]
fn refill_uses_current_eligibility_and_can_move_to_another_torrent() {
    let now = Instant::now();
    let mut choker = start(1, TorrentState::Leeching, 1, now);
    assert_eq!(choker.tick(now).collect::<Vec<_>>(), [grant(0)]);

    let torrent = TorrentId(1);
    assert!(choker.add_torrent(torrent, TorrentState::Seeding));
    connect(&mut choker, torrent, PeerId(1), now);
    choker.update_peer(
        PeerId(1),
        PeerStats {
            is_seed: true,
            ..interested()
        },
    );
    assert!(choker.remove_peer(PeerId(0)));
    assert_eq!(choker.tick(now).count(), 0);
    assert!(choker.set_torrent_state(torrent, TorrentState::Leeching));
    assert_eq!(choker.tick(now).collect::<Vec<_>>(), [grant(1)]);
}

#[test]
fn moving_to_seed_mode_revokes_slots_held_by_seeds() {
    let now = Instant::now();
    let mut choker = start(1, TorrentState::Leeching, 1, now);
    choker.update_peer(
        PeerId(0),
        PeerStats {
            is_seed: true,
            ..interested()
        },
    );
    assert_eq!(choker.tick(now).collect::<Vec<_>>(), [grant(0)]);
    assert!(choker.set_torrent_state(TorrentId(0), TorrentState::Seeding));
    assert_eq!(choker.tick(now).collect::<Vec<_>>(), [revoke(0)]);
}

fn active_by_torrent<const N: usize>(choker: &Choker) -> [usize; N] {
    let mut by_torrent = [0; N];
    for id in choker.active.keys() {
        by_torrent[id.0 as usize / 10] += 1;
    }
    by_torrent
}

#[test]
fn mixed_session_fills_the_global_budget_and_shares_seed_capacity() {
    const TORRENTS: usize = 50;
    const PEERS: u32 = 40;
    let now = Instant::now();
    let mut choker = Choker::new(Config::default());
    for id in 0..TORRENTS as u32 {
        let torrent = TorrentId(id);
        let state = if id < 25 {
            TorrentState::Leeching
        } else {
            TorrentState::Seeding
        };
        assert!(choker.add_torrent(torrent, state));
        for peer in 0..PEERS {
            connect(&mut choker, torrent, PeerId(id * PEERS + peer), now);
        }
    }
    let mut wire = std::collections::BTreeSet::new();
    let mut service = [0; TORRENTS];
    for round in 0..50 {
        for decision in choker.tick(now + ROUND_INTERVAL * round) {
            if decision.choke {
                assert!(wire.remove(&decision.peer));
            } else {
                assert!(wire.insert(decision.peer));
            }
            assert!(wire.len() <= 64);
        }
        assert_eq!(wire.len(), 64);
        let mut per_torrent = [0; TORRENTS];
        for peer in &wire {
            per_torrent[(peer.0 / PEERS) as usize] += 1;
        }
        assert_eq!(per_torrent[..25], [2; 25]);
        for (total, count) in service.iter_mut().zip(per_torrent) {
            *total += count;
        }
    }
    assert_eq!(service[..25], [100; 25]);
    assert_eq!(service[25..], [28; 25]);
}
