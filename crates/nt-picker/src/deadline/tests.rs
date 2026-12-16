use std::collections::{BTreeMap, BTreeSet};

use proptest::prelude::*;

use super::*;
use crate::Picker;

mod blocking;
mod scheduling;
mod simulation;

fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

fn estimate(rate_in_blocks: u64, rtt_ms: u64, request_limit: usize) -> PeerEstimate {
    PeerEstimate {
        bytes_per_sec: rate_in_blocks * u64::from(BLOCK_SIZE),
        rtt: ms(rtt_ms),
        other_queued_bytes: 0,
        request_limit,
    }
}

fn setup(pieces: u32, blocks_per_piece: u32) -> DeadlineScheduler {
    let len = blocks_per_piece * BLOCK_SIZE;
    DeadlineScheduler::new(pieces, len, u64::from(pieces) * u64::from(len))
}

fn default_picker(scheduler: &DeadlineScheduler) -> Picker {
    Picker::new(
        scheduler.verified.len(),
        BLOCK_SIZE,
        u64::from(scheduler.verified.len()) * u64::from(BLOCK_SIZE),
    )
}

fn register(scheduler: &mut DeadlineScheduler, peer: u32, estimate: PeerEstimate) {
    assert!(scheduler.add_peer(
        PeerKey(peer),
        Bitfield::full(scheduler.verified.len()),
        estimate
    ));
}

fn block(piece: u32, index: u32) -> BlockRef {
    BlockRef {
        piece: PieceIndex(piece),
        offset: index * BLOCK_SIZE,
        len: BLOCK_SIZE,
    }
}

#[test]
fn piece_map_counts_only_outstanding_streaming_requests() {
    let now = Instant::now();
    let mut scheduler = setup(4, 1);
    let picker = default_picker(&scheduler);
    register(&mut scheduler, 1, estimate(100, 10, 10));
    scheduler.set_deadline(PieceIndex(2), now);
    assert_eq!(picker.packed_piece_states(Some(&scheduler)), [0]);
    assert_eq!(
        scheduler.pick_time_critical(&picker, PeerKey(1), now, 1),
        [block(2, 0)]
    );
    assert_eq!(picker.packed_piece_states(Some(&scheduler)), [0b0010_0000]);
    scheduler.on_peer_gone(PeerKey(1));
    assert_eq!(picker.packed_piece_states(Some(&scheduler)), [0]);
}

#[test]
fn deadline_order_survives_updates_and_removal() {
    let now = Instant::now();
    let mut scheduler = setup(6, 2);
    let picker = default_picker(&scheduler);
    register(&mut scheduler, 1, estimate(100, 10, 10));
    for (piece, deadline) in [(5, 80), (3, 60), (2, 50), (4, 30), (1, 50), (0, 10)] {
        scheduler.set_deadline(PieceIndex(piece), now + ms(deadline));
    }
    scheduler.set_deadline(PieceIndex(5), now + ms(20));
    scheduler.set_deadline(PieceIndex(0), now + ms(90));
    assert_eq!(scheduler.clear_deadline(PieceIndex(4)).count(), 0);
    let requests = scheduler.pick_time_critical(&picker, PeerKey(1), now, 7);
    assert_eq!(
        requests,
        [
            block(5, 0),
            block(5, 1),
            block(1, 0),
            block(1, 1),
            block(2, 0),
            block(2, 1),
            block(3, 0)
        ]
    );
}

#[test]
fn range_uses_the_start_of_each_piece_at_playback_bitrate() {
    let now = Instant::now();
    let mut scheduler = setup(5, 2);
    scheduler.set_piece_deadlines(1..4, now, u64::from(BLOCK_SIZE) * 4);
    assert_eq!(scheduler.poll_missed_deadline(now), None);
    for (piece, millis) in [(1, 0), (2, 500), (3, 1000)] {
        let at = now + ms(millis);
        assert_eq!(scheduler.poll_missed_deadline(at), None);
        assert_eq!(
            scheduler.poll_missed_deadline(at + ms(1)),
            Some(MissedDeadline {
                piece: PieceIndex(piece),
                deadline: at,
            })
        );
    }
    assert_eq!(scheduler.poll_missed_deadline(now + ms(1500)), None);
}

#[test]
fn peer_choice_accounts_for_rtt_queue_and_availability() {
    let now = Instant::now();
    let mut scheduler = setup(2, 2);
    let picker = default_picker(&scheduler);
    scheduler.set_piece_deadlines(0..2, now + ms(1000), u64::from(BLOCK_SIZE));
    // Request completion times for an empty pipeline are 25, 32, 110 and 60 ms.
    assert!(scheduler.add_peer(PeerKey(0), Bitfield::new(2), estimate(100, 15, 2)));
    register(&mut scheduler, 1, estimate(50, 12, 2));
    register(&mut scheduler, 2, estimate(200, 105, 2));
    register(&mut scheduler, 3, estimate(20, 10, 2));
    // Peer 0 only has piece 1, and can win it even though peer 1 has free slots.
    scheduler.peer_has(PeerKey(0), PieceIndex(1));
    assert!(
        scheduler
            .pick_time_critical(&picker, PeerKey(2), now, 2)
            .is_empty()
    );
    assert_eq!(
        scheduler.pick_time_critical(&picker, PeerKey(0), now, 2),
        [block(1, 0)]
    );
    assert_eq!(
        scheduler.pick_time_critical(&picker, PeerKey(1), now, 1),
        [block(0, 0)]
    );
    // Queued ordinary work makes both preferred peers slower than peer 3.
    for (peer, rate, rtt) in [(0, 100, 15), (1, 50, 12)] {
        scheduler.update_peer(
            PeerKey(peer),
            PeerEstimate {
                other_queued_bytes: 6 * u64::from(BLOCK_SIZE),
                ..estimate(rate, rtt, 2)
            },
        );
    }
    assert_eq!(
        scheduler.pick_time_critical(&picker, PeerKey(3), now, 1),
        [block(0, 1)]
    );
}

#[test]
fn peer_choice_can_bypass_both_fastest_peers_when_they_lack_the_piece() {
    let now = Instant::now();
    let mut scheduler = setup(1, 1);
    let picker = default_picker(&scheduler);
    scheduler.set_deadline(PieceIndex(0), now + ms(100));
    for peer in [0, 1] {
        assert!(scheduler.add_peer(PeerKey(peer), Bitfield::new(1), estimate(100, 1, 2)));
    }
    register(&mut scheduler, 2, estimate(30, 5, 2));
    register(&mut scheduler, 3, estimate(10, 5, 2));
    assert!(
        scheduler
            .pick_time_critical(&picker, PeerKey(3), now, 1)
            .is_empty()
    );
    assert_eq!(
        scheduler.pick_time_critical(&picker, PeerKey(2), now, 1),
        [block(0, 0)]
    );
}

#[test]
fn duplicate_when_original_request_would_miss_and_cancel_on_arrival() {
    let now = Instant::now();
    let mut scheduler = setup(1, 1);
    let picker = default_picker(&scheduler);
    scheduler.set_deadline(PieceIndex(0), now + ms(100));
    register(&mut scheduler, 1, estimate(100, 10, 5));
    register(&mut scheduler, 2, estimate(50, 10, 5));
    register(&mut scheduler, 3, estimate(25, 10, 5));
    let target = block(0, 0);
    assert_eq!(
        scheduler.pick_time_critical(&picker, PeerKey(1), now, 1),
        [target]
    );
    assert!(
        scheduler
            .pick_time_critical(&picker, PeerKey(2), now + ms(5), 1)
            .is_empty()
    );
    scheduler.update_peer(PeerKey(1), estimate(5, 10, 5));
    assert!(
        scheduler
            .pick_time_critical(&picker, PeerKey(1), now + ms(5), 1)
            .is_empty()
    );
    assert!(
        scheduler
            .pick_time_critical(&picker, PeerKey(3), now + ms(5), 1)
            .is_empty()
    );
    assert_eq!(
        scheduler.pick_time_critical(&picker, PeerKey(2), now + ms(5), 1),
        [target]
    );
    assert!(
        scheduler
            .pick_time_critical(&picker, PeerKey(3), now + ms(5), 1)
            .is_empty()
    );
    let arrival = scheduler.on_block_received(PeerKey(2), target);
    assert_eq!(arrival.outcome, BlockOutcome::PieceComplete(PieceIndex(0)));
    assert_eq!(arrival.cancel, [Some(PeerKey(1)), None]);
    assert_eq!(
        scheduler.on_block_received(PeerKey(1), target).outcome,
        BlockOutcome::Ignored
    );
    assert!(
        scheduler
            .pick_time_critical(&picker, PeerKey(2), now + ms(35), 1)
            .is_empty()
    );
}

#[test]
fn expired_pieces_move_back_even_before_events_are_polled() {
    let now = Instant::now();
    let mut scheduler = setup(3, 1);
    let picker = default_picker(&scheduler);
    register(&mut scheduler, 1, estimate(100, 5, 3));
    for (piece, deadline) in [(0, 20), (1, 50), (2, 150)] {
        scheduler.set_deadline(PieceIndex(piece), now + ms(deadline));
    }
    assert_eq!(
        scheduler.pick_time_critical(&picker, PeerKey(1), now + ms(50), 3),
        [block(1, 0), block(2, 0), block(0, 0),]
    );
    assert_eq!(
        scheduler.poll_missed_deadline(now + ms(50)),
        Some(MissedDeadline {
            piece: PieceIndex(0),
            deadline: now + ms(20),
        })
    );
    assert_eq!(scheduler.poll_missed_deadline(now + ms(50)), None);
    assert_eq!(
        scheduler
            .poll_missed_deadline(now + ms(51))
            .map(|e| e.piece),
        Some(PieceIndex(1))
    );
    assert_eq!(scheduler.poll_missed_deadline(now + ms(51)), None);
    scheduler.on_request_timeout(PeerKey(1), block(0, 0));
    scheduler.set_deadline(PieceIndex(0), now + ms(75));
    assert_eq!(
        scheduler.pick_time_critical(&picker, PeerKey(1), now + ms(52), 1),
        [block(0, 0)]
    );
    assert_eq!(
        scheduler
            .poll_missed_deadline(now + ms(76))
            .map(|e| e.piece),
        Some(PieceIndex(0))
    );
}

#[test]
fn polling_a_miss_preserves_relative_order_of_late_pieces() {
    let now = Instant::now();
    let mut scheduler = setup(2, 1);
    let picker = default_picker(&scheduler);
    register(&mut scheduler, 1, estimate(100, 5, 2));
    scheduler.set_deadline(PieceIndex(0), now + ms(10));
    scheduler.set_deadline(PieceIndex(1), now + ms(20));
    assert_eq!(
        scheduler
            .poll_missed_deadline(now + ms(30))
            .map(|e| e.piece),
        Some(PieceIndex(0))
    );
    assert_eq!(
        scheduler.pick_time_critical(&picker, PeerKey(1), now + ms(30), 2),
        [block(0, 0), block(1, 0),]
    );
}

#[test]
fn hash_failure_reopens_every_block_and_success_retires_the_piece() {
    let now = Instant::now();
    let mut scheduler = setup(1, 2);
    let picker = default_picker(&scheduler);
    register(&mut scheduler, 1, estimate(100, 5, 2));
    scheduler.set_deadline(PieceIndex(0), now + ms(100));
    let expected = [block(0, 0), block(0, 1)];
    for ok in [false, true] {
        assert_eq!(
            scheduler.pick_time_critical(&picker, PeerKey(1), now, 2),
            expected
        );
        assert_eq!(
            scheduler.on_block_received(PeerKey(1), expected[1]).outcome,
            BlockOutcome::Accepted
        );
        assert_eq!(
            scheduler.on_block_received(PeerKey(1), expected[0]).outcome,
            BlockOutcome::PieceComplete(PieceIndex(0))
        );
        assert!(
            scheduler
                .pick_time_critical(&picker, PeerKey(1), now, 2)
                .is_empty()
        );
        scheduler.on_piece_hashed(PieceIndex(0), ok);
    }
    scheduler.set_deadline(PieceIndex(0), now + ms(200));
    assert_eq!(scheduler.poll_missed_deadline(now + ms(300)), None);
    assert!(
        scheduler
            .pick_time_critical(&picker, PeerKey(1), now, 2)
            .is_empty()
    );
}

#[test]
fn handles_short_blocks_and_ignores_invalid_geometry() {
    let now = Instant::now();
    let mut scheduler = DeadlineScheduler::new(2, BLOCK_SIZE, u64::from(BLOCK_SIZE) + 7);
    let picker = default_picker(&scheduler);
    register(&mut scheduler, 1, estimate(100, 5, 1));
    scheduler.set_deadline(PieceIndex(1), now);
    scheduler.set_deadline(PieceIndex(u32::MAX), now);
    let target = BlockRef {
        len: 7,
        ..block(1, 0)
    };
    assert_eq!(
        scheduler.pick_time_critical(&picker, PeerKey(1), now, usize::MAX),
        [target]
    );
    for invalid in [
        block(1, 0),
        BlockRef {
            offset: 1,
            ..target
        },
        BlockRef {
            offset: u32::MAX,
            ..target
        },
    ] {
        scheduler.on_request_timeout(PeerKey(1), invalid);
        assert_eq!(
            scheduler.on_block_received(PeerKey(1), invalid).outcome,
            BlockOutcome::Ignored
        );
    }
    assert!(
        scheduler
            .pick_time_critical(&picker, PeerKey(1), now, 1)
            .is_empty()
    );
    assert_eq!(
        scheduler.on_block_received(PeerKey(1), target).outcome,
        BlockOutcome::PieceComplete(PieceIndex(1))
    );
}

#[test]
fn coexists_with_normal_picker_across_promotion_and_clear() {
    let now = Instant::now();
    let peer = PeerKey(1);
    let mut scheduler = setup(2, 3);
    register(&mut scheduler, peer.0, estimate(100, 5, 3));
    let mut picker = Picker::new(2, 3 * BLOCK_SIZE, 6 * u64::from(BLOCK_SIZE));
    let real = Bitfield::full(2);
    picker.add_peer_bitfield(&real);
    let mut candidates = Bitfield::new(2);
    candidates.set(0);
    let mut in_flight = Vec::new();
    picker.pick(peer, &candidates, 2, &mut in_flight);
    assert_eq!(in_flight, [block(0, 0), block(0, 1)]);
    assert_eq!(
        picker.on_block_received(block(0, 0)),
        BlockOutcome::Accepted
    );

    scheduler.set_deadline(PieceIndex(0), now + ms(100));
    assert_eq!(
        scheduler.on_block_received(peer, block(0, 0)).outcome,
        BlockOutcome::Accepted
    );
    for owner in picker.block_requesters(block(0, 1)).into_iter().flatten() {
        assert!(scheduler.adopt_request(owner, block(0, 1), now));
        picker.abort_request(owner, block(0, 1));
    }
    assert_eq!(
        scheduler.pick_time_critical(&picker, peer, now, 3),
        [block(0, 2)]
    );

    let mut candidates = real;
    scheduler.exclude_deadline_pieces(&mut candidates);
    let mut fallback = Vec::new();
    picker.pick(peer, &candidates, 1, &mut fallback);
    assert_eq!(fallback, [block(1, 0)]);
    assert_eq!(
        scheduler.clear_deadline(PieceIndex(0)).collect::<Vec<_>>(),
        [(peer, block(0, 1)), (peer, block(0, 2)),]
    );

    let mut candidates = Bitfield::new(2);
    candidates.set(0);
    scheduler.exclude_deadline_pieces(&mut candidates);
    fallback.clear();
    picker.pick(peer, &candidates, 2, &mut fallback);
    assert_eq!(fallback, [block(0, 1), block(0, 2)]);
    assert_eq!(
        picker.on_block_received(block(0, 1)),
        BlockOutcome::Accepted
    );
    assert_eq!(
        picker.on_block_received(block(0, 2)),
        BlockOutcome::PieceComplete(PieceIndex(0))
    );
    picker.on_hash_result(PieceIndex(0), true);
    scheduler.on_piece_hashed(PieceIndex(0), true);
    assert!(picker.have(PieceIndex(0)));
}

proptest! {
    #[test]
    fn request_bookkeeping_survives_arbitrary_events(
        operations in prop::collection::vec((0_u8..10, 0_u32..3, 0_u32..5, 0_u32..3), 1..250)
    ) {
        let origin = Instant::now();
        let mut scheduler = setup(5, 3);
        let mut picker = default_picker(&scheduler);
        picker.set_priority(PieceIndex(4), crate::Priority::Skip);
        let mut requests = BTreeMap::<BlockRef, BTreeSet<PeerKey>>::new();
        let mut received = BTreeSet::<BlockRef>::new();
        let mut bitfields = [(); 3].map(|()| Bitfield::full(5));
        let mut deadlines = [origin; 5];
        for peer in 0..3 {
            register(&mut scheduler, peer, estimate(1 + u64::from(peer) * 50, 10, 5));
        }
        for (index, deadline) in deadlines.iter_mut().enumerate() {
            *deadline = origin + ms(100 + index as u64 * 50);
            scheduler.set_deadline(PieceIndex(index as u32), *deadline);
        }

        for (tick, (op, peer_id, piece_id, block_id)) in operations.into_iter().enumerate() {
            let now = origin + ms(tick as u64 * 10);
            let peer = PeerKey(peer_id);
            let target = block(piece_id, block_id);
            match op {
                0 | 1 => {
                    let actions = scheduler.pick_time_critical_with_actions(&picker, peer, now, 3);
                    if let Some((owner, victim)) = actions.cancel {
                        prop_assert_eq!(owner, peer);
                        prop_assert_eq!(actions.requests.len(), 1);
                        prop_assert!(deadlines[victim.piece.get()] > deadlines[actions.requests[0].piece.get()]);
                        prop_assert!(requests.entry(victim).or_default().remove(&peer));
                    }
                    for picked in actions.requests {
                        prop_assert_ne!(picker.priority(picked.piece), Some(crate::Priority::Skip));
                        prop_assert!(!received.contains(&picked));
                        let members = requests.entry(picked).or_default();
                        prop_assert!(members.insert(peer));
                        prop_assert!(members.len() <= 2);
                    }
                }
                2 => {
                    let arrival = scheduler.on_block_received(peer, target);
                    if received.insert(target) {
                        prop_assert_ne!(arrival.outcome, BlockOutcome::Ignored);
                        let mut expected = requests.remove(&target).unwrap_or_default();
                        expected.remove(&peer);
                        let canceled = arrival.cancel.into_iter().flatten().collect::<BTreeSet<_>>();
                        prop_assert_eq!(canceled, expected);
                    } else {
                        prop_assert_eq!(arrival.outcome, BlockOutcome::Ignored);
                    }
                }
                3 => {
                    scheduler.on_request_timeout(peer, target);
                    requests.entry(target).or_default().remove(&peer);
                }
                4 => {
                    scheduler.on_peer_gone(peer);
                    for members in requests.values_mut() {
                        members.remove(&peer);
                    }
                    register(&mut scheduler, peer.0, estimate(1 + u64::from(block_id), 10, 5));
                    bitfields[peer_id as usize] = Bitfield::full(5);
                }
                5 => {
                    scheduler.on_piece_hashed(target.piece, false);
                    if (0..3).all(|index| received.contains(&block(piece_id, index))) {
                        received.retain(|block| block.piece != target.piece);
                    }
                }
                6 => scheduler.update_peer(peer, estimate(1 + u64::from(block_id) * 50, 10, 5)),
                7 => {
                    let mut field = Bitfield::full(5);
                    field.clear(piece_id);
                    field.clear(block_id);
                    let mut expected = BTreeSet::new();
                    for (block, members) in &mut requests {
                        if !field.get(block.piece.0) && members.remove(&peer) {
                            expected.insert((peer, *block));
                        }
                    }
                    let cancel = scheduler.set_peer_bitfield(peer, &field);
                    prop_assert_eq!(cancel.len(), expected.len());
                    prop_assert_eq!(cancel.into_iter().collect::<BTreeSet<_>>(), expected);
                    bitfields[peer_id as usize] = field;
                }
                8 => {
                    let deadline = now + ms(15 + 40 * u64::from(block_id));
                    deadlines[target.piece.get()] = deadline;
                    scheduler.set_deadline(target.piece, deadline);
                }
                _ => scheduler.set_peer_rtt(peer, ms(u64::from(block_id) * 100)),
            }
            for (peer_id, field) in bitfields.iter().enumerate() {
                let peer = PeerKey(peer_id as u32);
                let mut actual = BTreeSet::new();
                for (block, deadline) in scheduler.peer_queue(peer) {
                    prop_assert!(field.get(block.piece.0));
                    prop_assert_ne!(picker.priority(block.piece), Some(crate::Priority::Skip));
                    prop_assert_eq!(deadline, deadlines[block.piece.get()]);
                    prop_assert!(actual.insert(block));
                }
                let expected = requests.iter().filter_map(|(block, owners)| owners.contains(&peer).then_some(*block));
                prop_assert_eq!(scheduler.peer_queue_len(peer), actual.len());
                prop_assert!(actual.len() <= 5);
                prop_assert_eq!(actual, expected.collect::<BTreeSet<_>>());
            }
            for (&piece_index, piece) in &scheduler.pieces {
                for (index, state) in piece.blocks.iter().enumerate() {
                    let block = block(piece_index.0, index as u32);
                    prop_assert_eq!(matches!(state, Block::Received), received.contains(&block));
                    let expected = requests.get(&block).cloned().unwrap_or_default();
                    let slots = state.requests();
                    prop_assert_eq!(slots.into_iter().flatten().count(), expected.len());
                    prop_assert_eq!(slots.into_iter().flatten().map(|request| request.peer).collect::<BTreeSet<_>>(), expected);
                }
            }
        }
    }
}
