use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use proptest::prelude::*;

use super::*;
use crate::deadline::{DeadlineScheduler, MissedDeadline, PeerEstimate};

const PIECE_LEN: u32 = 4 * BLOCK_SIZE;
const PRIMARY: PeerKey = PeerKey(1);
const SECONDARY: PeerKey = PeerKey(2);

fn expected_blocks(lengths: &[u32]) -> Vec<BlockRef> {
    lengths
        .iter()
        .enumerate()
        .flat_map(|(piece, &len)| {
            (0..len)
                .step_by(BLOCK_SIZE as usize)
                .map(move |offset| BlockRef {
                    piece: PieceIndex(piece as u32),
                    offset,
                    len: BLOCK_SIZE.min(len - offset),
                })
        })
        .collect()
}

fn sort_blocks(blocks: &mut [BlockRef]) {
    blocks.sort_unstable_by_key(|block| (block.piece.0, block.offset));
}

#[test]
fn three_files_use_their_own_tail_lengths() {
    // Each file starts at a piece boundary. The second file fits in one block.
    let lengths = [
        PIECE_LEN,
        BLOCK_SIZE + 37,
        19,
        PIECE_LEN,
        2 * BLOCK_SIZE + 11,
    ];
    let total = lengths.into_iter().map(u64::from).sum();
    let short = Arc::from([(1, lengths[1]), (2, lengths[2]), (4, lengths[4])]);
    let mut picker = Picker::new(5, PIECE_LEN, total).with_short_pieces(short);
    let peer = Bitfield::full(5);
    picker.add_peer_bitfield(&peer);

    assert_eq!(picker.total_length(), total);
    let mut requests = Vec::new();
    picker.pick(PRIMARY, &peer, 64, &mut requests);
    sort_blocks(&mut requests);
    assert_eq!(requests, expected_blocks(&lengths));

    let malformed_tail = BlockRef {
        piece: PieceIndex(1),
        offset: BLOCK_SIZE,
        len: BLOCK_SIZE,
    };
    assert_eq!(
        picker.on_block_received(malformed_tail),
        BlockOutcome::Ignored
    );
    let mut duplicates = Vec::new();
    picker.pick(SECONDARY, &peer, 64, &mut duplicates);
    sort_blocks(&mut duplicates);
    assert_eq!(duplicates, requests);
    for block in duplicates {
        let arrival = picker.on_block_received_from(SECONDARY, block);
        assert_eq!(arrival.cancellations().collect::<Vec<_>>(), [PRIMARY]);
        if let BlockOutcome::PieceComplete(piece) = arrival.outcome {
            picker.on_hash_result(piece, true);
        }
    }
    assert!(picker.is_complete());
}

#[test]
fn three_file_deadlines_follow_payload_bytes_from_the_range_start() {
    let now = Instant::now();
    let lengths = [
        PIECE_LEN,
        BLOCK_SIZE + 37,
        19,
        PIECE_LEN,
        2 * BLOCK_SIZE + 11,
    ];
    let short = Arc::from([(1, lengths[1]), (2, lengths[2])]);
    // Leave the final piece to the constructor's existing linear rule.
    let linear = 4 * u64::from(PIECE_LEN) + u64::from(lengths[4]);
    let mut scheduler = DeadlineScheduler::new(5, PIECE_LEN, linear).with_short_pieces(short);
    scheduler.on_piece_hashed(PieceIndex(2), true);
    scheduler.set_piece_deadlines(1..9, now, 1_000_000_000);
    for (index, bytes) in [
        (1, 0),
        (3, lengths[1] + lengths[2]),
        (4, lengths[1] + lengths[2] + lengths[3]),
    ] {
        let at = now + Duration::from_nanos(u64::from(bytes));
        assert_eq!(scheduler.poll_missed_deadline(at), None);
        assert_eq!(
            scheduler.poll_missed_deadline(at + Duration::from_nanos(1)),
            Some(MissedDeadline {
                piece: PieceIndex(index),
                deadline: at,
            })
        );
    }
    assert_eq!(
        scheduler.poll_missed_deadline(now + Duration::from_secs(1)),
        None
    );
}

#[test]
fn deadline_duplicate_and_cancel_keep_the_interior_tail_length() {
    let now = Instant::now();
    let picker = Picker::new(3, PIECE_LEN, 3 * u64::from(PIECE_LEN));
    let mut scheduler = DeadlineScheduler::new(3, PIECE_LEN, 3 * u64::from(PIECE_LEN))
        .with_short_pieces(Arc::from([(1, 37)]));
    let piece = PieceIndex(1);
    let target = BlockRef {
        piece,
        offset: 0,
        len: 37,
    };
    scheduler.set_deadline(piece, now + Duration::from_millis(100));
    let fast = PeerEstimate {
        bytes_per_sec: 100 * 1024,
        rtt: Duration::from_millis(10),
        other_queued_bytes: 0,
        request_limit: 2,
    };
    assert!(scheduler.add_peer(PRIMARY, Bitfield::full(3), fast));
    assert!(scheduler.add_peer(SECONDARY, Bitfield::full(3), fast));
    assert_eq!(
        scheduler.pick_time_critical(&picker, PRIMARY, now, 2),
        [target]
    );
    scheduler.update_peer(
        PRIMARY,
        PeerEstimate {
            bytes_per_sec: 37,
            ..fast
        },
    );
    assert_eq!(
        scheduler.pick_time_critical(&picker, SECONDARY, now, 2),
        [target]
    );
    assert_eq!(
        scheduler.clear_deadline(piece).collect::<Vec<_>>(),
        [(PRIMARY, target), (SECONDARY, target)]
    );
}

#[test]
fn invalid_lists_and_layout_changes_with_requests_preserve_geometry() {
    let linear = 2 * u64::from(PIECE_LEN) + 21;
    let mut picker = Picker::new(3, PIECE_LEN, linear).with_short_pieces(Arc::from([(0, 77)]));
    for invalid in [
        [(0, 1), (3, 21)],
        [(0, 1), (1, 0)],
        [(0, 1), (1, PIECE_LEN + 1)],
        [(0, 1), (0, 2)],
        [(1, 1), (0, 2)],
    ] {
        picker = picker.with_short_pieces(Arc::from(invalid));
        assert_eq!(picker.piece_len(0), 77);
        assert_eq!(picker.total_length(), 77 + u64::from(PIECE_LEN) + 21);
    }
    let mut available = Bitfield::new(3);
    available.set(0);
    picker.add_peer_bitfield(&available);
    let mut requests = Vec::new();
    picker.pick(PRIMARY, &available, 1, &mut requests);
    picker = picker.with_short_pieces(Arc::from([(0, 1)]));
    assert_eq!(requests, expected_blocks(&[77]));
    assert_eq!(
        picker.on_block_received(requests[0]),
        BlockOutcome::PieceComplete(PieceIndex(0))
    );
}

#[test]
fn an_unlisted_full_final_piece_uses_the_nominal_capacity() {
    let picker =
        Picker::new(2, PIECE_LEN, 2 * u64::from(PIECE_LEN)).with_short_pieces(Arc::from([(0, 19)]));
    assert_eq!(picker.piece_len(1), PIECE_LEN);
    assert_eq!(picker.total_length(), 19 + u64::from(PIECE_LEN));
}

proptest! {
    #[test]
    fn accounting_and_requests_match_random_file_tails(
        lengths in prop::collection::vec(prop_oneof![Just(PIECE_LEN), 1..PIECE_LEN], 1..64),
        explicit_last in any::<bool>(),
        batch in 1..24usize,
    ) {
        let n = lengths.len() as u32;
        let last = n - 1;
        let total = lengths.iter().copied().map(u64::from).sum::<u64>();
        let constructor_total = if explicit_last {
            total
        } else {
            u64::from(last) * u64::from(PIECE_LEN) + u64::from(lengths[last as usize])
        };
        let short: Arc<[_]> = lengths.iter().copied().enumerate()
            .filter_map(|(piece, len)| {
                let piece = piece as u32;
                (if piece == last { explicit_last } else { len < PIECE_LEN })
                    .then_some((piece, len))
            })
            .collect();
        let expected = expected_blocks(&lengths);
        let limits = EndgameLimits {
            max_requesters_per_block: NonZeroUsize::new(2).expect("nonzero constant"),
            max_duplicates_per_peer: expected.len(),
        };
        let mut picker = Picker::with_seed_and_endgame_limits(n, PIECE_LEN, constructor_total, 42, limits)
            .with_short_pieces(Arc::clone(&short));
        prop_assert_eq!((0..n).map(|piece| u64::from(picker.piece_len(piece))).sum::<u64>(), picker.total_length());
        prop_assert_eq!(picker.total_length(), total);
        let available = Bitfield::full(n);
        picker.add_peer_bitfield(&available);
        picker.add_peer_bitfield(&available);
        let mut primary = Vec::new();
        while primary.len() < expected.len() {
            let before = primary.len();
            picker.pick(PRIMARY, &available, batch, &mut primary);
            prop_assert!(primary.len() > before);
        }
        prop_assert!(picker.is_endgame());
        let mut duplicates = Vec::new();
        picker.pick(SECONDARY, &available, expected.len(), &mut duplicates);
        sort_blocks(&mut primary);
        sort_blocks(&mut duplicates);
        prop_assert_eq!(&primary, &expected);
        prop_assert_eq!(&duplicates, &expected);
        prop_assert_eq!(picker.check_invariants(), Ok(()));
        for block in duplicates {
            let piece_len = lengths[block.piece.get()];
            let expected = if block.offset + block.len == piece_len {
                BlockOutcome::PieceComplete(block.piece)
            } else {
                BlockOutcome::Accepted
            };
            prop_assert_eq!(picker.on_block_received_from(SECONDARY, block).outcome, expected);
            if let BlockOutcome::PieceComplete(piece) = expected {
                picker.on_hash_result(piece, true);
            }
        }
        prop_assert!(picker.is_complete());
        prop_assert_eq!(picker.check_invariants(), Ok(()));

        let now = Instant::now();
        let mut scheduler = DeadlineScheduler::new(n, PIECE_LEN, constructor_total).with_short_pieces(short);
        scheduler.set_piece_deadlines(0..n, now, 1_000_000_000);
        let estimate = PeerEstimate {
            bytes_per_sec: 1024 * 1024,
            rtt: Duration::ZERO,
            other_queued_bytes: 0,
            request_limit: batch,
        };
        prop_assert!(scheduler.add_peer(PRIMARY, available, estimate));
        let mut streaming = Vec::new();
        while streaming.len() < expected.len() {
            let requests = scheduler.pick_time_critical(&picker, PRIMARY, now, batch);
            prop_assert!(!requests.is_empty());
            for block in requests {
                let piece_len = lengths[block.piece.get()];
                prop_assert!(block.offset < piece_len);
                prop_assert_eq!(block.len, BLOCK_SIZE.min(piece_len - block.offset));
                let expected = if block.offset + block.len == piece_len {
                    BlockOutcome::PieceComplete(block.piece)
                } else {
                    BlockOutcome::Accepted
                };
                prop_assert_eq!(scheduler.on_block_received(PRIMARY, block).outcome, expected);
                if let BlockOutcome::PieceComplete(piece) = expected {
                    scheduler.on_piece_hashed(piece, true);
                }
                streaming.push(block);
            }
        }
        prop_assert_eq!(streaming, expected);
        prop_assert!(scheduler.pick_time_critical(&picker, PRIMARY, now, 1).is_empty());
    }
}
