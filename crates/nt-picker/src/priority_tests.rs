use std::time::{Duration, Instant};

use proptest::prelude::*;

use super::*;
use crate::deadline::{DeadlineScheduler, PeerEstimate};

const LEN: u32 = 2 * BLOCK_SIZE;
const FIRST: PeerKey = PeerKey(1);
const SECOND: PeerKey = PeerKey(2);

fn picker(pieces: u32) -> Picker {
    Picker::with_seed(pieces, LEN, u64::from(pieces) * u64::from(LEN), 42)
}

fn block(piece: u32, index: u32) -> BlockRef {
    BlockRef {
        piece: PieceIndex(piece),
        offset: index * BLOCK_SIZE,
        len: BLOCK_SIZE,
    }
}

fn bitmap(bits: impl IntoIterator<Item = bool>, len: u32) -> Bitfield {
    let mut result = Bitfield::new(len);
    for (index, has) in bits.into_iter().enumerate() {
        if has {
            result.set(index as u32);
        }
    }
    result
}

#[test]
fn bulk_priorities_are_atomic_and_keep_rarest_first_within_each_tier() {
    use Priority::{High, Low, Normal, Skip};

    let mut picker = picker(10);
    for piece in 0..4 {
        picker.set_have(PieceIndex(piece));
    }
    assert_eq!(picker.priority(PieceIndex(4)), Some(Normal));
    assert!(picker.set_priorities(PieceIndex(4), &[Low, Normal, High, High, Skip, Low]));
    assert!(!picker.set_priorities(PieceIndex(9), &[High, High]));
    assert!(!picker.set_priority(PieceIndex(10), High));
    assert_eq!(picker.priority(PieceIndex(9)), Some(Low));
    assert_eq!(picker.priority(PieceIndex(10)), None);

    let all = Bitfield::full(10);
    let common = bitmap([false, false, false, false, false, false, true], 10);
    picker.add_peer_bitfield(&all);
    picker.add_peer_bitfield(&common);
    let mut out = Vec::new();
    picker.pick(FIRST, &all, 20, &mut out);
    let pieces: Vec<_> = out
        .as_chunks::<2>()
        .0
        .iter()
        .map(|blocks| blocks[0].piece.0)
        .collect();
    assert_eq!(&pieces[..3], &[7, 6, 5]);
    assert_eq!(pieces.len(), 5);
    assert!(pieces[3..].contains(&4) && pieces[3..].contains(&9));
    assert_eq!(picker.wanted_count(), 9);
    assert_eq!(picker.remaining_count(), 5);
    assert!(picker.check_invariants().is_ok());
}

#[test]
fn skip_keeps_in_flight_and_resume_data_and_rejoins_endgame_at_the_new_priority() {
    use Priority::{High, Low, Skip};

    let mut picker = picker(3);
    let all = Bitfield::full(3);
    picker.peer_has_all();
    picker.peer_has_all();
    assert!(picker.set_priorities(PieceIndex(0), &[High, Low, Skip]));
    let restored = bitmap([true], 2);
    assert_eq!(picker.restore_partial(PieceIndex(2), &restored), Ok(()));
    let mut out = Vec::new();
    picker.pick(FIRST, &all, 4, &mut out);
    assert_eq!(out, [block(0, 0), block(0, 1), block(1, 0), block(1, 1)]);
    assert!(picker.set_priority(PieceIndex(0), Skip));
    assert_eq!(picker.block_requesters(block(0, 0)), [Some(FIRST), None]);

    out.clear();
    assert!(picker.is_endgame());
    picker.pick(SECOND, &all, 4, &mut out);
    assert_eq!(out, [block(1, 0), block(1, 1)]);
    assert_eq!(
        picker.on_block_received_from(FIRST, block(0, 0)).outcome,
        BlockOutcome::Accepted
    );
    assert_eq!(
        picker.on_block_received_from(FIRST, block(0, 1)).outcome,
        BlockOutcome::PieceComplete(PieceIndex(0))
    );
    picker.on_hash_result(PieceIndex(0), true);
    assert!(picker.have(PieceIndex(0)));
    assert_eq!(picker.remaining_count(), 1);

    assert!(picker.set_priority(PieceIndex(2), High));
    out.clear();
    picker.pick(FIRST, &all, 4, &mut out);
    assert_eq!(out, [block(2, 1)]);
    assert!(picker.set_priority(PieceIndex(1), Skip));
    assert!(picker.set_priority(PieceIndex(2), Skip));
    assert!(picker.is_complete());
    assert!(!picker.is_endgame());
    assert!(!picker.is_interesting(&all));
    assert!(picker.have(PieceIndex(0)));
    assert!(picker.check_invariants().is_ok());
}

#[test]
fn endgame_duplicates_follow_priority_even_after_reordering_saturated_pieces() {
    let mut picker = picker(2);
    let all = Bitfield::full(2);
    picker.peer_has_all();
    picker.peer_has_all();
    assert!(picker.set_priorities(PieceIndex(0), &[Priority::High, Priority::Low]));
    let mut out = Vec::new();
    picker.pick(FIRST, &all, 4, &mut out);
    assert_eq!(out, [block(0, 0), block(0, 1), block(1, 0), block(1, 1)]);
    assert!(picker.set_priorities(PieceIndex(0), &[Priority::Low, Priority::High]));
    assert!(picker.is_endgame());

    out.clear();
    picker.pick(SECOND, &all, 4, &mut out);
    assert_eq!(out, [block(1, 0), block(1, 1), block(0, 0), block(0, 1)]);
    assert!(picker.check_invariants().is_ok());
}

#[test]
fn skip_survives_failed_hashes_and_abandoned_parole() {
    let mut picker = picker(2);
    let all = Bitfield::full(2);
    picker.peer_has_all();
    picker.peer_has_all();
    assert!(picker.set_priorities(PieceIndex(0), &[Priority::High, Priority::Skip]));
    for (peer, index) in [(FIRST, 0), (SECOND, 1)] {
        let _ = picker.on_block_received_from(peer, block(0, index));
    }
    assert!(picker.set_priority(PieceIndex(0), Priority::Skip));
    assert_eq!(
        picker.on_hash_result_with_attribution(PieceIndex(0), false),
        HashOutcome::ParoleStarted
    );
    let mut out = Vec::new();
    picker.pick(FIRST, &all, 1, &mut out);
    assert!(out.is_empty());

    assert!(picker.set_priority(PieceIndex(0), Priority::High));
    picker.pick(FIRST, &all, 1, &mut out);
    assert_eq!(out, [block(0, 0)]);
    assert!(picker.set_priority(PieceIndex(0), Priority::Skip));
    assert_eq!(picker.abort_peer_with_parole(FIRST), [PieceIndex(0)]);
    out.clear();
    picker.pick(SECOND, &all, 2, &mut out);
    assert!(out.is_empty());
    assert!(picker.check_invariants().is_ok());
}

#[test]
fn streaming_orders_by_deadline_and_observes_live_skip_changes() {
    let now = Instant::now();
    let mut picker = picker(3);
    assert!(picker.set_priorities(
        PieceIndex(0),
        &[Priority::Skip, Priority::Low, Priority::High]
    ));
    let mut scheduler = DeadlineScheduler::new(3, LEN, u64::from(3 * LEN));
    for piece in 0..3 {
        scheduler.set_deadline(
            PieceIndex(piece),
            now + Duration::from_secs(u64::from(piece) + 1),
        );
    }
    assert!(scheduler.add_peer(FIRST, Bitfield::full(3), streaming_estimate()));
    assert_eq!(
        scheduler.pick_time_critical(&picker, FIRST, now, 1),
        [block(1, 0)]
    );
    assert!(picker.set_priority(PieceIndex(1), Priority::Skip));
    assert_eq!(
        scheduler.pick_time_critical(&picker, FIRST, now + Duration::from_secs(4), 8),
        [block(2, 0), block(2, 1)]
    );
    assert_eq!(
        scheduler.on_block_received(FIRST, block(1, 0)).outcome,
        BlockOutcome::Accepted
    );
    assert!(picker.set_priority(PieceIndex(1), Priority::Normal));
    assert_eq!(
        scheduler.pick_time_critical(&picker, FIRST, now, 8),
        [block(1, 1)]
    );
}

fn streaming_estimate() -> PeerEstimate {
    PeerEstimate {
        bytes_per_sec: u64::from(16 * LEN),
        rtt: Duration::from_millis(10),
        other_queued_bytes: 0,
        request_limit: 8,
    }
}

fn priorities() -> impl Strategy<Value = Priority> {
    prop::sample::select(
        Priority::WANTED
            .into_iter()
            .chain([Priority::Skip])
            .collect::<Vec<_>>(),
    )
}

#[test]
fn storage_invalidation_updates_wanted_counts_and_preserves_unaffected_partials() {
    let mut picker = picker(4);
    picker.set_priority(PieceIndex(1), Priority::Skip);
    picker.set_sequential(true);
    picker.add_peer_bitfield(&Bitfield::full(4));
    picker.set_have(PieceIndex(0));
    picker.set_have(PieceIndex(1));
    for piece in [2, 3] {
        assert_eq!(
            picker.on_block_received(block(piece, 0)),
            BlockOutcome::Accepted
        );
    }

    for _ in 0..2 {
        for piece in [0, 1, 2] {
            picker.invalidate_piece(PieceIndex(piece));
        }
        assert!(picker.we_have().none());
        assert_eq!(picker.remaining_count(), 3);
        assert_eq!(picker.available_missing_bytes(), u64::from(3 * LEN));
        assert_eq!(picker.partial_blocks(PieceIndex(2)), None);
        assert!(picker.partial_blocks(PieceIndex(3)).unwrap().get(0));
        assert!((0..4).all(|piece| picker.hash_failures(PieceIndex(piece)) == 0));
        assert_eq!(picker.check_invariants(), Ok(()));
    }
    let mut out = Vec::new();
    picker.pick(FIRST, &Bitfield::full(4), 8, &mut out);
    assert!(!out.iter().any(|request| request.piece == PieceIndex(1)));
    assert!(out.contains(&block(0, 0)));
    assert!(!out.contains(&block(3, 0)));
}

proptest! {
    #[test]
    fn never_requests_skipped_pieces_as_availability_and_priorities_change(
        initial in prop::collection::vec(priorities(), 1..35),
        steps in prop::collection::vec((any::<u32>(), priorities(), any::<bool>(), any::<u8>()), 1..150),
    ) {
        let len = initial.len() as u32;
        let mut picker = picker(len);
        let mut priorities = initial;
        picker.set_priorities(PieceIndex(0), &priorities);
        let mut first = Bitfield::new(len);
        let second = bitmap((0..len).map(|p| p % 3 == 0), len);
        picker.add_peer_bitfield(&first);
        picker.add_peer_bitfield(&second);
        let now = Instant::now();
        let mut streaming = DeadlineScheduler::new(len, LEN, u64::from(len) * u64::from(LEN));
        streaming.set_piece_deadlines(0..len, now + Duration::from_secs(1), u64::from(LEN));
        prop_assert!(streaming.add_peer(FIRST, first.clone(), streaming_estimate()));
        prop_assert!(streaming.add_peer(SECOND, second.clone(), streaming_estimate()));
        let mut pending = Vec::new();
        let mut out = Vec::new();
        for (index, priority, available, op) in steps {
            let piece = index % len;
            if available && first.set(piece) {
                picker.peer_has(PieceIndex(piece));
                streaming.peer_has(FIRST, PieceIndex(piece));
            } else if !available && first.get(piece) {
                picker.remove_peer_bitfield(&first);
                first.clear(piece);
                picker.add_peer_bitfield(&first);
                streaming.on_peer_gone(FIRST);
                prop_assert!(streaming.add_peer(FIRST, first.clone(), streaming_estimate()));
            }
            picker.set_priority(PieceIndex(piece), priority);
            priorities[piece as usize] = priority;
            let (peer, field) = if op % 2 == 0 { (FIRST, &first) } else { (SECOND, &second) };
            picker.pick(peer, field, usize::from(op % 9), &mut out);
            for request in out.drain(..) {
                prop_assert_ne!(priorities[request.piece.get()], Priority::Skip);
                pending.push((peer, request));
            }
            for request in streaming.pick_time_critical(&picker, peer, now, usize::from(op % 9)) {
                prop_assert_ne!(priorities[request.piece.get()], Priority::Skip);
                streaming.on_request_timeout(peer, request);
            }
            if !pending.is_empty() {
                let (sender, request) = pending.swap_remove(index as usize % pending.len());
                if op % 3 == 0 {
                    picker.abort_request(sender, request);
                } else if let BlockOutcome::PieceComplete(piece) = picker.on_block_received_from(sender, request).outcome {
                    picker.on_hash_result(piece, op % 5 != 0);
                }
            }
            prop_assert_eq!(picker.check_invariants(), Ok(()));
        }
    }

    #[test]
    fn completion_matches_only_verified_wanted_pieces(
        initial in prop::collection::vec((priorities(), any::<bool>()), 0..40),
        steps in prop::collection::vec((any::<u32>(), priorities(), any::<bool>(), any::<bool>()), 0..100),
    ) {
        let len = initial.len() as u32;
        let mut picker = picker(len);
        let mut expected = initial;
        let initial_priorities: Vec<_> = expected.iter().map(|&(priority, _)| priority).collect();
        picker.set_priorities(PieceIndex(0), &initial_priorities);
        for (index, &(_, verified)) in expected.iter().enumerate() {
            if verified {
                picker.set_have(PieceIndex(index as u32));
            }
        }

        for operation in std::iter::once(None).chain(steps.into_iter().map(Some)) {
            if let Some((index, priority, verify, invalidate)) = operation.filter(|_| len != 0) {
                let piece = PieceIndex(index % len);
                picker.set_priority(piece, priority);
                expected[piece.get()].0 = priority;
                if verify {
                    picker.set_have(piece);
                    expected[piece.get()].1 = true;
                }
                if invalidate {
                    picker.invalidate_piece(piece);
                    expected[piece.get()].1 = false;
                }
            }
            let wanted = expected.iter().filter(|(priority, _)| *priority != Priority::Skip).count() as u32;
            let missing = expected.iter().filter(|(priority, verified)| *priority != Priority::Skip && !*verified).count() as u32;
            prop_assert_eq!(picker.wanted_count(), wanted);
            prop_assert_eq!(picker.remaining_count(), missing);
            prop_assert_eq!(picker.is_complete(), missing == 0);
            prop_assert_eq!(picker.check_invariants(), Ok(()));
            for (index, &(_, verified)) in expected.iter().enumerate() {
                prop_assert_eq!(picker.have(PieceIndex(index as u32)), verified);
            }
        }
    }

    #[test]
    fn each_pick_uses_the_highest_pickable_priority(
        state in prop::collection::vec((priorities(), any::<bool>(), any::<bool>(), any::<bool>()), 1..50),
        random_first in any::<bool>(),
        batches in prop::collection::vec(1usize..9, 1..40),
    ) {
        let len = state.len() as u32 + 4;
        let mut picker = picker(len);
        if !random_first {
            for piece in 0..4 {
                picker.set_have(PieceIndex(piece));
            }
        }
        let priorities: Vec<_> = state.iter().map(|&(priority, _, _, _)| priority).collect();
        picker.set_priorities(PieceIndex(4), &priorities);
        let first = bitmap([false; 4].into_iter().chain(state.iter().map(|&(_, a, _, _)| a)), len);
        let second = bitmap([false; 4].into_iter().chain(state.iter().map(|&(_, _, b, _)| b)), len);
        picker.add_peer_bitfield(&first);
        picker.add_peer_bitfield(&second);
        let mut missing = vec![2; state.len()];
        for (index, &(_, _, _, partial)) in state.iter().enumerate() {
            if partial {
                picker.on_block_received(block(index as u32 + 4, 0));
                missing[index] -= 1;
            }
        }
        let mut out = Vec::new();
        for (round, budget) in batches.into_iter().enumerate() {
            let (peer, field) = if round % 2 == 0 { (FIRST, &first) } else { (SECOND, &second) };
            picker.pick(peer, field, budget, &mut out);
            if picker.is_endgame() && out.first().is_some_and(|request| {
                missing[request.piece.get() - 4] == 0
            }) {
                // The ordinary candidates are exhausted. Endgame order is tested separately.
                break;
            }
            let count = out.len();
            for request in out.drain(..) {
                let highest = priorities.iter().copied().zip(&missing).enumerate()
                    .filter(|(i, (priority, blocks))| *priority != Priority::Skip && **blocks != 0 && field.get(*i as u32 + 4))
                    .map(|(_, (priority, _))| priority)
                    .max();
                let index = request.piece.get() - 4;
                prop_assert_eq!(Some(priorities[index]), highest);
                missing[index] -= 1;
            }
            if count < budget {
                prop_assert!(!priorities.iter().zip(&missing).enumerate().any(|(i, (priority, blocks))|
                    *priority != Priority::Skip && *blocks != 0 && field.get(i as u32 + 4)));
            }
        }
    }
}
