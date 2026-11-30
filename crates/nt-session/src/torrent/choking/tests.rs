use std::time::Duration;

use crate::choker::{Decision, OPTIMISTIC_INTERVAL};

use super::*;

fn interested() -> PeerStats {
    PeerStats {
        interested: true,
        ..PeerStats::default()
    }
}

fn swarm(slots: usize, mode: Mode, count: u32, now: Instant) -> Choker {
    let mut choker = new(slots);
    assert!(choker.set_torrent_state(TORRENT, mode));
    for id in (0..count).map(PeerId) {
        assert!(choker.add_peer(TORRENT, id, now));
        assert!(choker.update_peer(id, interested()));
    }
    choker
}

#[test]
fn fills_regular_slots_and_rotates_one_trial_from_waiting_peers() {
    let t0 = Instant::now();
    let mut choker = swarm(2, Mode::Seeding, 5, t0);
    let initial: Vec<_> = choker.tick(t0).map(|d| d.peer).collect();
    assert_eq!(initial.len(), 3);
    let trials: Vec<_> = initial
        .iter()
        .copied()
        .filter(|&id| choker.is_optimistic(id))
        .collect();
    assert_eq!(trials.len(), 1);
    assert_eq!(choker.tick(t0 + ROUND_INTERVAL).count(), 0);
    assert_eq!(
        choker
            .tick(t0 + OPTIMISTIC_INTERVAL - Duration::from_millis(1))
            .count(),
        0
    );

    let changes: Vec<_> = choker.tick(t0 + OPTIMISTIC_INTERVAL).collect();
    assert_eq!(changes.len(), 2);
    assert_eq!(
        changes[0],
        Decision {
            peer: trials[0],
            choke: true
        }
    );
    assert!(!changes[1].choke && !initial.contains(&changes[1].peer));
    assert!(choker.is_optimistic(changes[1].peer));
}

#[test]
fn interest_after_regular_slots_fill_starts_a_full_optimistic_interval() {
    let t0 = Instant::now();
    let mut choker = swarm(2, Mode::Seeding, 2, t0);
    assert_eq!(choker.tick(t0).count(), 2);
    let joined = t0 + Duration::from_secs(4);
    for id in [PeerId(2), PeerId(3)] {
        choker.add_peer(TORRENT, id, joined);
        choker.update_peer(id, interested());
    }
    let added: Vec<_> = choker.tick(joined).collect();
    assert_eq!(added.len(), 1);
    assert!(!added[0].choke && choker.is_optimistic(added[0].peer));
    assert_eq!(choker.tick(t0 + OPTIMISTIC_INTERVAL).count(), 0);
    assert_eq!(choker.tick(joined + OPTIMISTIC_INTERVAL).count(), 2);
}

#[test]
fn trial_checks_a_choked_peer_when_seed_turns_expire_in_the_same_round() {
    let t0 = Instant::now();
    let mut choker = swarm(2, Mode::Seeding, 4, t0);
    let initial: Vec<_> = choker.tick(t0).map(|d| d.peer).collect();
    for &id in &initial {
        choker.update_peer(
            id,
            PeerStats {
                pieces_sent_since_unchoke: 20,
                ..interested()
            },
        );
    }
    let decisions: Vec<_> = choker.tick(t0 + OPTIMISTIC_INTERVAL).collect();
    assert_eq!(decisions.len(), 2);
    assert!(decisions[0].choke);
    assert!(!decisions[1].choke && !initial.contains(&decisions[1].peer));
    assert!(choker.is_optimistic(decisions[1].peer));
}

#[test]
fn inactive_states_choke_all_and_keep_choking_peers() {
    let t0 = Instant::now();
    for (state, paused, have_data) in [
        (TorrentState::Seeding, true, true), // Effective pause includes a queue hold.
        (TorrentState::Checking, false, true),
        (TorrentState::FetchingMetadata, false, false),
        (TorrentState::Downloading, false, false),
        (TorrentState::Error, false, true),
    ] {
        let mut choker = swarm(2, Mode::Seeding, 5, t0);
        assert_eq!(choker.tick(t0).count(), 3);
        let mode = upload_mode(state, paused, have_data);
        assert!(choker.set_slot_capacity(slot_capacity(mode, None)));
        let changes: Vec<_> = choker.tick(t0).collect();
        assert_eq!(changes.len(), 3);
        assert!(
            changes
                .iter()
                .all(|d| d.choke && !choker.is_optimistic(d.peer))
        );
        assert_eq!(choker.tick(t0 + OPTIMISTIC_INTERVAL).count(), 0);
    }
    assert_eq!(
        upload_mode(TorrentState::Finished, false, true),
        Some(Mode::Seeding)
    );
}

#[test]
fn upload_only_peers_cannot_get_a_slot_and_lose_any_existing_slot() {
    let t0 = Instant::now();
    let mut choker = swarm(1, Mode::Leeching, 3, t0);
    let upload_only = PeerStats {
        interested: upload_interest(true, false, true),
        ..PeerStats::default()
    };
    choker.update_peer(PeerId(0), upload_only);
    let grants: Vec<_> = choker.tick(t0).collect();
    assert_eq!(
        grants,
        [
            Decision {
                peer: PeerId(1),
                choke: false
            },
            Decision {
                peer: PeerId(2),
                choke: false
            },
        ]
    );
    choker.update_peer(PeerId(1), upload_only);
    assert_eq!(
        choker.tick(t0).collect::<Vec<_>>(),
        [Decision {
            peer: PeerId(1),
            choke: true
        }]
    );
    assert!(
        !choker.is_optimistic(PeerId(2)),
        "the remaining peer holds a regular slot"
    );
}

#[test]
fn leeching_rewards_reciprocation_and_deprioritizes_snubbed_peers() {
    let t0 = Instant::now();
    let mut choker = swarm(1, Mode::Leeching, 3, t0);
    let round = t0 + ROUND_INTERVAL;
    // Keep the test to one regular slot so an optimistic grant cannot hide the winner.
    choker.set_slot_capacity(1);
    for (peer, bytes, snubbed) in [(0, 10_000, true), (1, 1_000, false), (2, 500, false)] {
        choker.update_peer(
            PeerId(peer),
            PeerStats {
                uploaded_to_us_bytes: bytes,
                last_piece_received_at: Some(round),
                snubbed,
                ..interested()
            },
        );
    }
    assert_eq!(
        choker.tick(round).collect::<Vec<_>>(),
        [Decision {
            peer: PeerId(1),
            choke: false
        }]
    );
}

#[test]
fn rechoke_keeps_a_recent_grant_even_if_a_waiting_peer_ranks_higher() {
    let t0 = Instant::now();
    let mut choker = swarm(1, Mode::Leeching, 2, t0);
    choker.set_slot_capacity(0);
    choker.tick(t0);
    let round = t0 + ROUND_INTERVAL;
    let just_before = round - Duration::from_millis(1);
    choker.set_slot_capacity(1);
    assert_eq!(
        choker.tick(just_before).next().map(|d| d.peer),
        Some(PeerId(0))
    );
    for bytes in [1_000, 2_000] {
        choker.update_peer(
            PeerId(1),
            PeerStats {
                uploaded_to_us_bytes: bytes,
                ..interested()
            },
        );
        if bytes == 1_000 {
            assert_eq!(choker.tick(round).count(), 0);
        }
    }
    let changes: Vec<_> = choker.tick(round + ROUND_INTERVAL).collect();
    assert_eq!(
        changes,
        [
            Decision {
                peer: PeerId(0),
                choke: true
            },
            Decision {
                peer: PeerId(1),
                choke: false
            }
        ]
    );
}

#[test]
fn bandwidth_limits_bound_all_grants_and_can_disable_them() {
    let t0 = Instant::now();
    let mut choker = swarm(3, Mode::Seeding, 6, t0);
    let mode = Some(Mode::Seeding);
    choker.set_slot_capacity(slot_capacity(mode, Some(2_200)));
    assert_eq!(choker.tick(t0).count(), 2);
    assert!(choker.set_slot_capacity(slot_capacity(mode, Some(0))));
    let changes: Vec<_> = choker.tick(t0).collect();
    assert_eq!(changes.len(), 2);
    assert!(changes.iter().all(|d| d.choke));
    assert!(choker.set_slot_capacity(slot_capacity(mode, Some(1))));
    assert_eq!(choker.tick(t0).count(), 1);
    choker.set_slot_capacity(slot_capacity(mode, None));
    assert_eq!(choker.tick(t0).count(), 3);
    assert_eq!(swarm(0, Mode::Seeding, 6, t0).tick(t0).count(), 0);
}

/// Runs a leeching swarm to the first rotation after `t0`. The trial peer reciprocates with
/// `trial_bytes` in the regular round, and the two regular holders with 1000 and 500.
/// Returns the trial peer, the weaker holder, and the rotation decisions.
fn rotation_with_trial_bytes(trial_bytes: u64) -> (Choker, PeerId, PeerId, Vec<Decision>) {
    let t0 = Instant::now();
    let mut choker = swarm(2, Mode::Leeching, 5, t0);
    let initial: Vec<_> = choker.tick(t0).map(|d| d.peer).collect();
    assert_eq!(initial.len(), 3);
    let trial = *initial
        .iter()
        .find(|&&id| choker.is_optimistic(id))
        .unwrap();
    let mut holders = initial.iter().copied().filter(|&id| id != trial);
    let (strong, weak) = (holders.next().unwrap(), holders.next().unwrap());
    // Off the 15 s grid, so the rotation at 30 s is not also a regular round.
    let round = t0 + ROUND_INTERVAL + Duration::from_secs(1);
    for (peer, bytes) in [(trial, trial_bytes), (strong, 1_000), (weak, 500)] {
        choker.update_peer(
            peer,
            PeerStats {
                uploaded_to_us_bytes: bytes,
                last_piece_received_at: Some(round),
                ..interested()
            },
        );
    }
    // The regular round samples the intervals and keeps the trial in place.
    assert_eq!(choker.tick(round).count(), 0);
    let rotation = choker.tick(t0 + OPTIMISTIC_INTERVAL).collect();
    (choker, trial, weak, rotation)
}

#[test]
fn a_top_reciprocating_trial_peer_keeps_an_unchoke_at_rotation() {
    let (choker, trial, weak, rotation) = rotation_with_trial_bytes(10_000);
    // The trial peer takes the weaker holder's regular slot; a waiting peer is the new trial.
    assert!(rotation.iter().all(|d| d.peer != trial));
    assert!(!choker.is_optimistic(trial));
    assert_eq!(rotation.len(), 2);
    assert_eq!(
        rotation[0],
        Decision {
            peer: weak,
            choke: true
        }
    );
    assert!(!rotation[1].choke && choker.is_optimistic(rotation[1].peer));
    assert_ne!(rotation[1].peer, trial);
}

#[test]
fn event_passes_refresh_all_peers_only_when_a_round_is_due() {
    let t0 = Instant::now();
    let mut choker = swarm(2, Mode::Leeching, 5, t0);
    assert!(
        choker.scheduled_due(t0),
        "the first tick is a scheduled one"
    );
    choker.tick(t0);
    let soon = t0 + Duration::from_secs(5);
    assert!(!choker.scheduled_due(soon));
    assert!(!refreshes_all(Pass::Event, choker.scheduled_due(soon)));
    assert!(refreshes_all(Pass::Forced, false));
    assert!(refreshes_all(Pass::Scheduled, false));
    let round = t0 + ROUND_INTERVAL;
    assert!(choker.scheduled_due(round));
    assert!(refreshes_all(Pass::Event, choker.scheduled_due(round)));
}

#[test]
fn a_weak_trial_peer_is_choked_at_rotation() {
    let (choker, trial, weak, rotation) = rotation_with_trial_bytes(0);
    assert_eq!(
        rotation[0],
        Decision {
            peer: trial,
            choke: true
        }
    );
    assert!(rotation.iter().all(|d| d.peer != weak));
    assert!(!choker.is_optimistic(trial));
}
