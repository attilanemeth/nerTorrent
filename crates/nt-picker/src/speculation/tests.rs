use std::collections::HashSet;

use nt_core::BLOCK_SIZE;
use proptest::prelude::*;

use super::*;
use crate::{BlockOutcome, EndgameLimits};

const ORIGINAL: PeerKey = PeerKey(1);
const BACKUP: PeerKey = PeerKey(2);
const OTHER: PeerKey = PeerKey(3);
const BLOCKS: u32 = 8;
const LENGTH: u32 = BLOCKS * BLOCK_SIZE;

fn setup(pieces: u32, limits: EndgameLimits) -> (Picker, Bitfield) {
    let mut picker = Picker::with_seed_and_endgame_limits(
        pieces,
        LENGTH,
        u64::from(pieces) * u64::from(LENGTH),
        42,
        limits,
    );
    picker.peer_has_all(); // The last piece has ordinary work for another peer.
    let mut tails = Bitfield::full(pieces);
    tails.clear(pieces - 1);
    (picker, tails)
}

fn timed_pick(
    picker: &mut Picker,
    peer: PeerKey,
    bf: &Bitfield,
    limit: usize,
    now: Instant,
    rtt: Duration,
) -> Vec<BlockRef> {
    let mut out = Vec::new();
    picker.pick_with_speculation(peer, bf, limit, now, rtt, &mut out);
    out
}

fn pick_tail(
    picker: &mut Picker,
    peer: PeerKey,
    piece: u32,
    now: Instant,
    received: usize,
) -> Vec<BlockRef> {
    let mut bf = Bitfield::new(picker.num_pieces());
    bf.set(piece);
    let blocks = timed_pick(picker, peer, &bf, BLOCKS as usize, now, Duration::ZERO);
    assert_eq!(blocks.len(), BLOCKS as usize);
    for &block in &blocks[..received] {
        assert_eq!(
            picker.on_block_received_from(peer, block).outcome,
            BlockOutcome::Accepted
        );
    }
    blocks[received..].to_vec()
}

#[test]
fn speculation_requires_progress_age_and_no_ordinary_pick() {
    let (mut picker, tails) = setup(3, EndgameLimits::default());
    let now = Instant::now();
    let rtt = Duration::from_millis(300);
    let tail = pick_tail(&mut picker, ORIGINAL, 0, now, 3);
    let mut only_first = Bitfield::new(3);
    only_first.set(0);
    let eligible_at = now + 3 * rtt;
    assert!(timed_pick(&mut picker, BACKUP, &only_first, 1, eligible_at, rtt).is_empty());
    assert_eq!(
        picker.on_block_received_from(ORIGINAL, tail[0]).outcome,
        BlockOutcome::Accepted
    );
    for early in [now, eligible_at - Duration::from_millis(1)] {
        assert!(timed_pick(&mut picker, BACKUP, &only_first, 1, early, rtt).is_empty());
    }
    let ordinary = timed_pick(&mut picker, BACKUP, &tails, 20, eligible_at, rtt);
    assert_eq!(ordinary.len(), BLOCKS as usize);
    assert!(ordinary.iter().all(|block| block.piece == PieceIndex(1)));
    assert_eq!(picker.endgame_duplicates(BACKUP), 0);
    assert_eq!(
        timed_pick(&mut picker, BACKUP, &tails, 1, eligible_at, rtt),
        [tail[1]]
    );
    assert!(timed_pick(&mut picker, ORIGINAL, &only_first, 1, eligible_at, rtt).is_empty());
    picker.check_invariants().unwrap();
}

#[test]
fn two_block_tail_is_eligible_below_half_received_after_the_age_floor() {
    let len = 3 * BLOCK_SIZE;
    let mut picker = Picker::new(2, len, u64::from(len) * 2);
    picker.peer_has_all();
    let mut tails = Bitfield::new(2);
    tails.set(0);
    let now = Instant::now();
    let blocks = timed_pick(&mut picker, ORIGINAL, &tails, 3, now, Duration::ZERO);
    assert_eq!(blocks.len(), 3);
    let eligible_at = now + MIN_AGE;
    assert!(timed_pick(&mut picker, BACKUP, &tails, 2, eligible_at, Duration::ZERO).is_empty());
    assert_eq!(
        picker.on_block_received_from(ORIGINAL, blocks[0]).outcome,
        BlockOutcome::Accepted
    );
    let early = eligible_at - Duration::from_millis(1);
    assert!(timed_pick(&mut picker, BACKUP, &tails, 2, early, Duration::ZERO).is_empty());
    assert_eq!(
        timed_pick(&mut picker, BACKUP, &tails, 2, eligible_at, Duration::ZERO),
        blocks[1..]
    );
    picker.check_invariants().unwrap();
}

#[test]
fn speculation_prefers_snubbed_holders_and_excludes_skipped_pieces() {
    let (mut picker, tails) = setup(4, EndgameLimits::default());
    let now = Instant::now();
    let older = pick_tail(&mut picker, ORIGINAL, 0, now, 7)[0];
    let snubbed = pick_tail(&mut picker, OTHER, 1, now + MIN_AGE, 7)[0];
    let skipped = pick_tail(&mut picker, OTHER, 2, now, 7)[0];
    picker.set_peer_snubbed(OTHER, true);
    assert!(picker.set_priority(skipped.piece, Priority::Skip));
    picker.set_sequential(true);
    let later = now + 2 * MIN_AGE;
    assert!(timed_pick(&mut picker, OTHER, &tails, 4, later, Duration::ZERO).is_empty());
    assert_eq!(
        timed_pick(&mut picker, BACKUP, &tails, 4, later, Duration::ZERO),
        [snubbed, older]
    );
    assert_eq!(picker.block_requesters(skipped), [Some(OTHER), None]);
    picker.check_invariants().unwrap();
}

#[test]
fn arrival_cancels_either_copy_and_late_arrivals_are_ignored() {
    let (mut picker, tails) = setup(3, EndgameLimits::default());
    let now = Instant::now();
    let first = pick_tail(&mut picker, ORIGINAL, 0, now, 7)[0];
    let second = pick_tail(&mut picker, ORIGINAL, 1, now, 7)[0];
    let later = now + MIN_AGE;
    let mut out = vec![first]; // A caller may append to an already populated batch.
    picker.pick_with_speculation(BACKUP, &tails, 2, later, Duration::ZERO, &mut out);
    assert_eq!(out, [first, first, second]);
    for (block, winner, loser) in [(first, BACKUP, ORIGINAL), (second, ORIGINAL, BACKUP)] {
        let arrival = picker.on_block_received_from(winner, block);
        assert_eq!(arrival.outcome, BlockOutcome::PieceComplete(block.piece));
        assert_eq!(arrival.cancellations().collect::<Vec<_>>(), [loser]);
        let late = picker.on_block_received_from(loser, block);
        assert_eq!(late.outcome, BlockOutcome::Ignored);
        assert_eq!(late.cancellations().count(), 0);
    }
    assert_eq!(picker.endgame_duplicates(BACKUP), 0);
    picker.check_invariants().unwrap();
}

#[test]
fn per_peer_and_per_block_caps_survive_promotion_and_release() {
    let (mut picker, tails) = setup(
        2,
        EndgameLimits {
            max_requesters_per_block: 4.try_into().unwrap(),
            ..EndgameLimits::default()
        },
    );
    let now = Instant::now();
    let tail = pick_tail(&mut picker, ORIGINAL, 0, now, 4);
    let later = now + MIN_AGE;
    assert_eq!(
        timed_pick(&mut picker, BACKUP, &tails, 8, later, Duration::ZERO),
        tail[..2]
    );
    assert!(timed_pick(&mut picker, BACKUP, &tails, 8, later, Duration::ZERO).is_empty());
    assert_eq!(
        timed_pick(&mut picker, OTHER, &tails, 8, later, Duration::ZERO),
        tail[2..]
    );
    let fourth = PeerKey(4);
    assert!(timed_pick(&mut picker, fourth, &tails, 8, later, Duration::ZERO).is_empty());
    picker.abort_request(ORIGINAL, tail[0]);
    assert_eq!(picker.block_requesters(tail[0]), [Some(BACKUP), None]);
    assert_eq!(picker.endgame_duplicates(BACKUP), 2);
    assert!(timed_pick(&mut picker, fourth, &tails, 8, later, Duration::ZERO).is_empty());
    picker.abort_peer(OTHER);
    assert_eq!(picker.endgame_duplicates(OTHER), 0);
    assert!(timed_pick(&mut picker, BACKUP, &tails, 8, later, Duration::ZERO).is_empty());
    picker.abort_request(BACKUP, tail[1]);
    assert_eq!(
        timed_pick(&mut picker, BACKUP, &tails, 8, later, Duration::ZERO),
        [tail[1]]
    );
    picker.set_have(PieceIndex(0));
    assert_eq!(picker.endgame_duplicates(BACKUP), 0);
    assert!(picker.endgame.speculation().unwrap().pending.is_empty());
    picker.check_invariants().unwrap();
}

#[test]
fn torrent_budget_is_reclaimed_after_receipt() {
    let (mut picker, tails) = setup(MAX_TOTAL as u32 + 2, EndgameLimits::default());
    let now = Instant::now();
    for piece in tails.iter_ones() {
        pick_tail(&mut picker, ORIGINAL, piece, now, 7);
    }
    let later = now + MIN_AGE;
    let mut first = None;
    for peer in 2..2 + (MAX_TOTAL / MAX_PER_PEER) as u32 {
        let blocks = timed_pick(&mut picker, PeerKey(peer), &tails, 8, later, Duration::ZERO);
        assert_eq!(blocks.len(), MAX_PER_PEER);
        first.get_or_insert(blocks[0]);
    }
    assert!(timed_pick(&mut picker, PeerKey(100), &tails, 8, later, Duration::ZERO).is_empty());
    assert_eq!(
        picker
            .on_block_received_from(ORIGINAL, first.unwrap())
            .cancellations()
            .count(),
        1
    );
    assert_eq!(
        timed_pick(&mut picker, PeerKey(100), &tails, 8, later, Duration::ZERO).len(),
        1
    );
    picker.check_invariants().unwrap();
}

#[test]
fn speculation_respects_existing_duplicate_limits() {
    let now = Instant::now();
    for (block_cap, peer_cap, expected) in [(1usize, 16, 0), (2, 0, 0), (2, 1, 1)] {
        let limits = EndgameLimits {
            max_requesters_per_block: block_cap.try_into().unwrap(),
            max_duplicates_per_peer: peer_cap,
        };
        let (mut picker, tails) = setup(2, limits);
        pick_tail(&mut picker, ORIGINAL, 0, now, 4);
        let out = timed_pick(
            &mut picker,
            BACKUP,
            &tails,
            8,
            now + MIN_AGE,
            Duration::ZERO,
        );
        assert_eq!(out.len(), expected);
        picker.check_invariants().unwrap();
    }
}

#[test]
fn ordinary_picks_are_untimed_and_full_endgame_uses_its_own_budget() {
    let (mut picker, tails) = setup(2, EndgameLimits::default());
    let now = Instant::now();
    let mut blocks = Vec::new();
    picker.pick(ORIGINAL, &tails, BLOCKS as usize, &mut blocks);
    for &block in &blocks[..4] {
        assert_eq!(
            picker.on_block_received_from(ORIGINAL, block).outcome,
            BlockOutcome::Accepted
        );
    }
    assert!(
        timed_pick(
            &mut picker,
            BACKUP,
            &tails,
            8,
            now + MIN_AGE,
            Duration::ZERO
        )
        .is_empty()
    );
    picker.pick(ORIGINAL, &Bitfield::full(2), BLOCKS as usize, &mut blocks);
    assert!(picker.is_endgame());
    assert_eq!(
        timed_pick(&mut picker, BACKUP, &tails, 8, now, Duration::ZERO),
        blocks[4..8]
    );
    picker.check_invariants().unwrap();
}

proptest! {
    #[test]
    fn outside_endgame_reservations_stay_bounded_and_respect_skip(
        ops in prop::collection::vec((0..7u8, 1..8u32, 0..3u32, 0..8usize), 1..130),
    ) {
        let (mut picker, tails) = setup(4, EndgameLimits::default());
        let mut now = Instant::now();
        for piece in tails.iter_ones() {
            pick_tail(&mut picker, ORIGINAL, piece, now, 4);
        }
        let mut speculative = HashSet::new();
        for (op, peer, piece, index) in ops {
            now += MIN_AGE;
            let peer = PeerKey(peer);
            let piece = PieceIndex(piece);
            let block = block_ref(piece, LENGTH, index);
            prop_assert!(!picker.is_endgame());
            match op {
                0 | 1 => {
                    let mut before = HashSet::new();
                    for piece in tails.iter_ones() {
                        for index in 0..BLOCKS as usize {
                            let block = block_ref(PieceIndex(piece), LENGTH, index);
                            if picker.block_requesters_all(block).next().is_some() {
                                before.insert(block);
                            }
                        }
                    }
                    for picked in timed_pick(&mut picker, peer, &tails, index + 1, now, Duration::ZERO) {
                        prop_assert_ne!(picker.priority(picked.piece), Some(Priority::Skip));
                        if before.contains(&picked) {
                            prop_assert!(speculative.insert((picked, peer)));
                        }
                    }
                }
                2 => {
                    picker.abort_request(peer, block);
                    speculative.remove(&(block, peer));
                }
                3 => {
                    picker.abort_peer(peer);
                    speculative.retain(|&(_, holder)| holder != peer);
                }
                4 => {
                    let _ = picker.on_block_received_from(peer, block);
                    speculative.retain(|&(pending, _)| pending != block);
                }
                5 => {
                    let priority = if index.is_multiple_of(2) { Priority::Skip } else { Priority::High };
                    prop_assert!(picker.set_priority(piece, priority));
                }
                _ => picker.on_hash_result(piece, false),
            }
            for piece in tails.iter_ones() {
                for index in 0..BLOCKS as usize {
                    let block = block_ref(PieceIndex(piece), LENGTH, index);
                    prop_assert!(picker.block_requesters_all(block).count() <= 2);
                }
            }
            for peer in (1..8).map(PeerKey) {
                let count = speculative.iter().filter(|&&(_, holder)| holder == peer).count();
                prop_assert!(count <= MAX_PER_PEER);
                prop_assert_eq!(picker.endgame_duplicates(peer), count);
            }
            prop_assert_eq!(picker.check_invariants(), Ok(()));
        }
    }
}
