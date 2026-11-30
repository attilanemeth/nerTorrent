use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use nt_core::{BLOCK_SIZE, PieceIndex};
use proptest::prelude::*;

use super::legacy::{TRANSCRIPTS, legacy_pick_transcript};
use super::*;
use crate::{BlockOutcome, EndgameLimits};

const SLOW: PeerKey = PeerKey(1);
const OTHER: PeerKey = PeerKey(2);
const FAST: PeerKey = PeerKey(3);
const PIECE_LEN: u32 = 8 * BLOCK_SIZE;

fn setup(pieces: u32) -> (Picker, Bitfield) {
    let mut picker = Picker::with_seed(pieces, PIECE_LEN, u64::from(pieces * PIECE_LEN), 7);
    let full = Bitfield::full(pieces);
    for _ in 0..3 {
        picker.peer_has_all();
    }
    (picker, full)
}

fn only(pieces: u32, piece: u32) -> Bitfield {
    let mut bitfield = Bitfield::new(pieces);
    bitfield.set(piece);
    bitfield
}

fn pick(picker: &mut Picker, peer: PeerKey, bitfield: &Bitfield, limit: usize) -> Vec<BlockRef> {
    let mut out = Vec::new();
    picker.pick(peer, bitfield, limit, &mut out);
    out
}

#[test]
fn fast_peer_refills_one_piece_before_starting_the_next() {
    let (mut picker, full) = setup(3);
    picker.set_peer_speed(SLOW, PeerSpeed::Slow);
    picker.set_peer_speed(FAST, PeerSpeed::Fast);
    let shared = only(3, 0);
    assert_eq!(pick(&mut picker, SLOW, &shared, 1).len(), 1);

    let first = pick(&mut picker, FAST, &full, 3);
    let piece = first[0].piece;
    assert_ne!(piece, PieceIndex(0));
    assert_eq!(first.len(), 3);
    for (index, block) in first.into_iter().enumerate() {
        assert_eq!(block.piece, piece);
        assert_eq!(block.block_index(), index as u32);
        assert_eq!(
            picker.on_block_received_from(FAST, block).outcome,
            BlockOutcome::Accepted
        );
    }

    let next = pick(&mut picker, FAST, &full, 7);
    assert_eq!(next.len(), 7);
    for (index, block) in next[..5].iter().enumerate() {
        assert_eq!(block.piece, piece);
        assert_eq!(block.block_index(), 3 + index as u32);
    }
    assert_eq!(next[5].piece, next[6].piece);
    assert_ne!(next[5].piece, PieceIndex(0));
    assert_ne!(next[5].piece, piece);
    assert_eq!(next[5].block_index(), 0);
    assert_eq!(next[6].block_index(), 1);
    let fallback = pick(&mut picker, FAST, &shared, 2);
    assert_eq!(fallback.len(), 2);
    assert!(fallback.iter().all(|block| block.piece == PieceIndex(0)));
    assert_eq!(picker.check_invariants(), Ok(()));
}

#[test]
fn slow_peers_cluster_even_when_other_work_is_rarer() {
    let (mut picker, full) = setup(7);
    for piece in 0..4 {
        picker.set_have(PieceIndex(piece));
    }
    let slow_piece = only(7, 5);
    picker.add_peer_bitfield(&slow_piece);
    assert!(picker.availability(PieceIndex(5)) > picker.availability(PieceIndex(4)));
    picker.set_peer_speed(SLOW, PeerSpeed::Slow);
    picker.set_peer_speed(OTHER, PeerSpeed::Slow);
    picker.set_peer_speed(FAST, PeerSpeed::Fast);

    assert_eq!(pick(&mut picker, FAST, &only(7, 4), 1).len(), 1);
    let first = pick(&mut picker, SLOW, &slow_piece, 1)[0];
    let next = pick(&mut picker, OTHER, &full, 2);
    assert_eq!(next.len(), 2);
    assert!(next.iter().all(|block| block.piece == first.piece));
    assert_eq!(next[0].block_index(), 1);
    assert_eq!(next[1].block_index(), 2);
    assert_eq!(picker.partial_count(), 2);
    assert_eq!(picker.check_invariants(), Ok(()));
}

#[test]
fn priorities_and_sequential_order_take_precedence() {
    let (mut picker, full) = setup(3);
    picker.set_peer_speed(FAST, PeerSpeed::Fast);
    picker.set_peer_speed(SLOW, PeerSpeed::Slow);
    assert!(picker.set_priority(PieceIndex(1), Priority::High));
    assert_eq!(pick(&mut picker, SLOW, &only(3, 1), 1).len(), 1);
    let preferred = pick(&mut picker, FAST, &full, 1);
    assert_eq!(preferred[0].piece, PieceIndex(1));

    assert!(picker.set_priority(PieceIndex(1), Priority::Normal));
    picker.set_sequential(true);
    let sequential = pick(&mut picker, FAST, &full, 1);
    assert_eq!(sequential[0].piece, PieceIndex(0));
    assert_eq!(picker.check_invariants(), Ok(()));
}

#[test]
fn speed_hint_can_be_reset_and_is_cleared_on_disconnect() {
    let (mut picker, full) = setup(2);
    picker.set_peer_speed(FAST, PeerSpeed::Fast);
    let block = pick(&mut picker, FAST, &full, 1)[0];
    picker.set_peer_speed(FAST, PeerSpeed::Medium);
    assert!(picker.picking.is_none());
    assert_eq!(picker.block_requesters(block), [Some(FAST), None]);

    picker.set_peer_speed(FAST, PeerSpeed::Slow);
    picker.set_peer_speed(SLOW, PeerSpeed::Slow);
    picker.abort_peer(FAST);
    assert_eq!(picker.block_requesters(block), [None, None]);
    let options = picker.picking.as_deref().expect("remaining peer's hint");
    assert_eq!(options.speeds.get(&FAST), None);
    assert_eq!(options.speeds.get(&SLOW), Some(&PeerSpeed::Slow));
    assert_eq!(picker.check_invariants(), Ok(()));
}

#[test]
fn opted_in_picks_still_track_slow_tail_speculation_and_endgame() {
    let (mut picker, full) = setup(2);
    let first = only(2, 0);
    let now = Instant::now();
    picker.set_peer_speed(SLOW, PeerSpeed::Slow);
    picker.set_peer_speed(FAST, PeerSpeed::Fast);
    let mut original = Vec::new();
    picker.pick_with_speculation(SLOW, &first, 8, now, Duration::ZERO, &mut original);
    assert_eq!(original.len(), 8);
    for &block in &original[..7] {
        assert_eq!(
            picker.on_block_received_from(SLOW, block).outcome,
            BlockOutcome::Accepted
        );
    }
    let later = now + Duration::from_secs(1);
    let mut out = Vec::new();
    picker.pick_with_speculation(FAST, &full, 1, later, Duration::ZERO, &mut out);
    assert_eq!(out[0].piece, PieceIndex(1));
    out.clear();
    picker.pick_with_speculation(FAST, &first, 1, later, Duration::ZERO, &mut out);
    assert_eq!(out, original[7..]);
    assert_eq!(picker.endgame_duplicates(FAST), 1);
    assert_eq!(pick(&mut picker, FAST, &full, 8).len(), 7);
    assert!(picker.is_endgame());

    let mut default = picker.clone();
    default.set_peer_speed(SLOW, PeerSpeed::Medium);
    assert_eq!(
        pick(&mut picker, SLOW, &full, 8),
        pick(&mut default, SLOW, &full, 8)
    );
    assert_eq!(picker.check_invariants(), Ok(()));
}

proptest! {
    #[test]
    fn default_pick_sequence_matches_the_pre_affinity_picker(case in 0..TRANSCRIPTS.len()) {
        prop_assert_eq!(legacy_pick_transcript(case as u32), TRANSCRIPTS[case]);
    }

    #[test]
    fn speeds_preserve_skip_and_reservations(
        masks in any::<[u16; 3]>(),
        sequential in any::<bool>(),
        ops in prop::collection::vec((0..7u8, 0..3usize, 0..12u32), 1..150),
    ) {
        const PIECES: u32 = 12;
        const SPEEDS: [PeerSpeed; 3] = [PeerSpeed::Slow, PeerSpeed::Medium, PeerSpeed::Fast];
        const PRIORITIES: [Priority; 4] = [Priority::Skip, Priority::Low, Priority::Normal, Priority::High];
        let limits = EndgameLimits {
            max_requesters_per_block: NonZeroUsize::MIN,
            ..EndgameLimits::default()
        };
        let mut picker = Picker::with_seed_and_endgame_limits(
            PIECES, PIECE_LEN, u64::from(PIECES * PIECE_LEN - 3), 42, limits,
        );
        picker.set_sequential(sequential);
        let bitfields = masks.map(|mask| {
            let mut field = Bitfield::new(PIECES);
            for piece in 0..PIECES {
                if mask & (1 << piece) != 0 {
                    field.set(piece);
                }
            }
            field
        });
        for (id, field) in bitfields.iter().enumerate() {
            picker.add_peer_bitfield(field);
            picker.set_peer_speed(PeerKey(id as u32), SPEEDS[id]);
        }
        prop_assert!(picker.set_priority(PieceIndex(0), Priority::Skip));
        let mut pending = Vec::new();
        let mut model = HashMap::new();
        for (op, id, arg) in ops {
            let peer = PeerKey(id as u32);
            match op {
                0..=2 => {
                    let limit = (arg + 1) as usize;
                    let blocks = pick(&mut picker, peer, &bitfields[id], limit);
                    prop_assert!(blocks.len() <= limit);
                    for block in blocks {
                        prop_assert!(bitfields[id].get(block.piece.0));
                        prop_assert_ne!(picker.priority(block.piece), Some(Priority::Skip));
                        prop_assert!(model.insert(block, peer).is_none());
                        pending.push((peer, block));
                    }
                }
                3 | 4 if !pending.is_empty() => {
                    let (holder, block) = pending.swap_remove(arg as usize % pending.len());
                    prop_assert_eq!(model.remove(&block), Some(holder));
                    if op == 3 {
                        picker.abort_request(holder, block);
                    } else {
                        match picker.on_block_received_from(holder, block).outcome {
                            BlockOutcome::PieceComplete(piece) => picker.on_hash_result(piece, true),
                            outcome => prop_assert_eq!(outcome, BlockOutcome::Accepted),
                        }
                    }
                    prop_assert_eq!(picker.block_requesters(block), [None, None]);
                }
                5 => {
                    picker.abort_peer(peer);
                    pending.retain(|&(holder, _)| holder != peer);
                    model.retain(|_, holder| *holder != peer);
                    picker.set_peer_speed(peer, SPEEDS[arg as usize % SPEEDS.len()]);
                }
                6 => prop_assert!(picker.set_priority(PieceIndex(arg), PRIORITIES[id + (arg as usize % 2)])),
                _ => {}
            }
            for (&block, &holder) in &model {
                prop_assert_eq!(picker.block_requesters(block), [Some(holder), None]);
            }
            prop_assert_eq!(picker.check_invariants(), Ok(()));
        }
    }
}
