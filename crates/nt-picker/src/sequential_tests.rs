use std::time::{Duration, Instant};

use proptest::prelude::*;

use super::*;
use crate::deadline::{DeadlineScheduler, PeerEstimate};

const LEN: u32 = 2 * BLOCK_SIZE;
const PEER: PeerKey = PeerKey(1);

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

#[test]
fn sequential_uses_priority_then_piece_order() {
    use Priority::{High, Low, Normal, Skip};

    let mut picker = picker(9);
    let all = Bitfield::full(9);
    let mut common = Bitfield::new(9);
    common.set(3);
    picker.add_peer_bitfield(&all);
    picker.add_peer_bitfield(&common);
    assert!(picker.set_priorities(PieceIndex(0), &[Low, Skip, Normal, High, High]));
    picker.set_have(PieceIndex(6));
    picker.set_sequential(true);
    assert!(picker.set_priority(PieceIndex(5), Skip));
    assert!(picker.set_priority(PieceIndex(8), Low));
    let mut candidates = all;
    candidates.clear(4);

    let mut out = Vec::new();
    picker.pick(PEER, &candidates, 20, &mut out);
    let expected: Vec<_> = [3, 2, 7, 0, 8]
        .into_iter()
        .flat_map(|piece| [block(piece, 0), block(piece, 1)])
        .collect();
    assert_eq!(out, expected);
    assert!(picker.check_invariants().is_ok());
}

#[test]
fn sequential_finishes_in_flight_partials_in_piece_order() {
    let mut picker = picker(5);
    let all = Bitfield::full(5);
    picker.peer_has_all();
    let mut out = Vec::new();
    for piece in [4, 3, 1] {
        let mut candidates = Bitfield::new(5);
        candidates.set(piece);
        picker.pick(PEER, &candidates, 1, &mut out);
    }
    assert_eq!(out, [block(4, 0), block(3, 0), block(1, 0)]);
    picker.set_have(PieceIndex(0));
    picker.set_sequential(true);
    let restored = Bitfield::from_bytes(&[0x80], 2).expect("received block bitmap");
    assert_eq!(picker.restore_partial(PieceIndex(2), &restored), Ok(()));

    out.clear();
    picker.pick(PEER, &all, 4, &mut out);
    assert_eq!(out, [block(1, 1), block(2, 1), block(3, 1), block(4, 1)]);
    assert!(picker.is_endgame());

    let mut default = picker.clone();
    default.set_sequential(false);
    let mut duplicates = Vec::new();
    default.pick(PeerKey(2), &all, 8, &mut duplicates);
    out.clear();
    picker.pick(PeerKey(2), &all, 8, &mut out);
    assert_eq!(out, duplicates);
    assert!(picker.check_invariants().is_ok());
}

#[test]
fn sequential_can_toggle_and_reopen_pieces_during_download() {
    let mut picker = picker(8);
    let all = Bitfield::full(8);
    let mut common = Bitfield::new(8);
    common.set(4);
    common.set(5);
    picker.add_peer_bitfield(&all);
    picker.add_peer_bitfield(&common);
    for piece in 0..4 {
        picker.set_have(PieceIndex(piece));
    }
    assert!(!picker.sequential());
    let mut out = Vec::new();
    picker.pick(PEER, &all, 2, &mut out);
    assert!(out.iter().all(|b| matches!(b.piece.0, 6 | 7)));
    let original = out[0];

    picker.set_sequential(true);
    picker.set_sequential(true);
    assert!(picker.sequential());
    out.clear();
    picker.pick(PEER, &all, 2, &mut out);
    assert_eq!(out, [block(4, 0), block(4, 1)]);
    assert_eq!(picker.block_requesters(original), [Some(PEER), None]);

    picker.abort_request(PEER, out[1]);
    out.clear();
    picker.pick(PEER, &all, 1, &mut out);
    assert_eq!(out, [block(4, 1)]);
    assert_eq!(
        picker.on_block_received(block(4, 0)),
        BlockOutcome::Accepted
    );
    assert_eq!(
        picker.on_block_received(block(4, 1)),
        BlockOutcome::PieceComplete(PieceIndex(4))
    );
    picker.on_hash_result(PieceIndex(4), false);
    assert!(picker.check_invariants().is_ok());

    let mut default = picker.clone();
    default.set_sequential(false);
    let mut rarest = Vec::new();
    default.pick(PEER, &all, 1, &mut rarest);
    assert_eq!(rarest, [block(13 - original.piece.0, 0)]);
    picker.set_sequential(false);
    assert!(!picker.sequential());
    out.clear();
    picker.pick(PEER, &all, 1, &mut out);
    assert_eq!(out, rarest);

    picker.set_sequential(true);
    out.clear();
    picker.pick(PEER, &all, 1, &mut out);
    assert_eq!(out, [block(4, 0)]);
    assert!(picker.check_invariants().is_ok());
}

#[test]
fn deadlines_keep_precedence_over_sequential_requests() {
    let now = Instant::now();
    let mut picker = picker(4);
    let mut candidates = Bitfield::full(4);
    picker.add_peer_bitfield(&candidates);
    picker.set_sequential(true);
    assert!(picker.set_priority(PieceIndex(0), Priority::High));
    assert!(picker.set_priority(PieceIndex(3), Priority::Low));
    let mut scheduler = DeadlineScheduler::new(4, LEN, u64::from(4 * LEN));
    let plan = scheduler
        .byte_range_deadlines(u64::from(3 * LEN), 1, now, u64::from(LEN))
        .expect("valid byte range");
    for (piece, deadline) in plan.iter() {
        scheduler.set_deadline(piece, deadline);
    }
    assert!(scheduler.add_peer(
        PEER,
        candidates.clone(),
        PeerEstimate {
            bytes_per_sec: 1024 * 1024,
            rtt: Duration::from_millis(5),
            other_queued_bytes: 0,
            request_limit: 16,
        }
    ));
    let mut out = scheduler.pick_time_critical(&picker, PEER, now, 2);
    scheduler.exclude_deadline_pieces(&mut candidates);
    picker.pick(PEER, &candidates, 8, &mut out);
    assert_eq!(
        out,
        [
            block(3, 0),
            block(3, 1),
            block(0, 0),
            block(0, 1),
            block(1, 0),
            block(1, 1),
            block(2, 0),
            block(2, 1)
        ]
    );
}

proptest! {
    #[test]
    fn sequential_matches_priority_then_index_for_the_peer(
        pieces in prop::collection::vec((0usize..4, any::<bool>(), 0u8..3), 0..200),
        batch in 1usize..16,
        seed in any::<u64>(),
    ) {
        let count = pieces.len() as u32;
        let mut picker = Picker::with_seed(count, LEN, u64::from(count) * u64::from(LEN), seed);
        let priorities: Vec<_> = pieces.iter().map(|&(tier, _, _)| {
            [Priority::Skip, Priority::Low, Priority::Normal, Priority::High][tier]
        }).collect();
        let mut peer = Bitfield::new(count);
        for (piece, &(_, has, state)) in pieces.iter().enumerate() {
            let piece = piece as u32;
            if has {
                peer.set(piece);
            }
            if state == 2 {
                picker.set_have(PieceIndex(piece));
            } else if state == 1 {
                prop_assert_eq!(picker.on_block_received(block(piece, 0)), BlockOutcome::Accepted);
            }
        }
        picker.add_peer_bitfield(&peer);
        picker.peer_has_all();
        picker.set_sequential(true);
        prop_assert!(picker.set_priorities(PieceIndex(0), &priorities));

        let mut expected = Vec::new();
        for priority in Priority::WANTED {
            for (piece, ((_, has, state), tier)) in pieces.iter().zip(&priorities).enumerate() {
                if *has && *state < 2 && *tier == priority {
                    expected.extend((*state..2).map(|index| block(piece as u32, u32::from(index))));
                }
            }
        }
        let mut actual = Vec::new();
        loop {
            let before = actual.len();
            picker.pick(PEER, &peer, batch, &mut actual);
            if before == actual.len() {
                break;
            }
            prop_assert!(actual.len() <= expected.len());
        }
        prop_assert_eq!(actual, expected);
        prop_assert!(picker.check_invariants().is_ok());
    }
}
