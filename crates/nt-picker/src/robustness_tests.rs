use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;

use proptest::prelude::*;

use super::*;
use crate::parole::MixedSources;

const PIECE: PieceIndex = PieceIndex(0);
const A: PeerKey = PeerKey(1);
const B: PeerKey = PeerKey(2);
const C: PeerKey = PeerKey(3);
const D: PeerKey = PeerKey(4);

fn setup(pieces: u32, blocks: u32, block_cap: usize, peer_cap: usize) -> (Picker, Bitfield) {
    let len = blocks * BLOCK_SIZE;
    let full = Bitfield::full(pieces);
    let mut picker = Picker::with_seed_and_endgame_limits(
        pieces,
        len,
        u64::from(pieces) * u64::from(len),
        42,
        EndgameLimits {
            max_requesters_per_block: NonZeroUsize::new(block_cap).unwrap(),
            max_duplicates_per_peer: peer_cap,
        },
    );
    picker.peer_has_all();
    (picker, full)
}

fn pick(picker: &mut Picker, peer: PeerKey, full: &Bitfield, count: usize) -> Vec<BlockRef> {
    let mut blocks = Vec::new();
    picker.pick(peer, full, count, &mut blocks);
    blocks
}

fn block(index: u32) -> BlockRef {
    block_ref(PIECE, 4 * BLOCK_SIZE, index as usize)
}

fn receive_all(picker: &mut Picker, peer: PeerKey, blocks: &[BlockRef]) {
    for (i, &block) in blocks.iter().enumerate() {
        let expected = if i + 1 == blocks.len() {
            BlockOutcome::PieceComplete(block.piece)
        } else {
            BlockOutcome::Accepted
        };
        assert_eq!(picker.on_block_received_from(peer, block).outcome, expected);
    }
}

fn mixed_failure(picker: &mut Picker, full: &Bitfield) {
    let first = pick(picker, A, full, 2);
    let rest = pick(picker, B, full, 2);
    for block in first {
        assert_eq!(
            picker.on_block_received_from(A, block).outcome,
            BlockOutcome::Accepted
        );
    }
    receive_all(picker, B, &rest);
    assert_eq!(
        picker.on_hash_result_with_attribution(PIECE, false),
        HashOutcome::ParoleStarted
    );
    assert_eq!(picker.parole_suspects(PIECE), Some([A, B].as_slice()));
}

#[test]
fn default_endgame_budget_and_snubbing() {
    let limits = EndgameLimits::default();
    assert_eq!(limits.max_requesters_per_block.get(), 2);
    assert_eq!(limits.max_duplicates_per_peer, 16);
    let (mut picker, full) = setup(2, 12, 2, 16);
    picker.set_peer_snubbed(A, true);
    assert_eq!(pick(&mut picker, A, &full, 24).len(), 24);
    assert!(picker.is_endgame());
    picker.set_peer_snubbed(B, true);
    assert!(pick(&mut picker, B, &full, 24).is_empty());
    picker.set_peer_snubbed(B, false);
    let duplicates = pick(&mut picker, B, &full, 24);
    assert_eq!(duplicates.len(), 16);
    assert!(pick(&mut picker, B, &full, 24).is_empty());
    assert_eq!(pick(&mut picker, C, &full, 24).len(), 8);

    // A duplicate still uses budget when its primary times out.
    picker.abort_request(A, duplicates[0]);
    assert_eq!(picker.block_requesters(duplicates[0]), [Some(B), None]);
    assert_eq!(picker.endgame_duplicates(B), 16);
    let arrival = picker.on_block_received_from(B, duplicates[0]);
    assert_eq!(arrival.outcome, BlockOutcome::Accepted);
    assert_eq!(arrival.cancellations().count(), 0);
    assert_eq!(picker.endgame_duplicates(B), 15);
    picker.abort_request(C, duplicates[1]); // This peer never held the request.
    assert_eq!(picker.endgame_duplicates(B), 15);
    picker.abort_request(B, duplicates[1]);
    assert_eq!(pick(&mut picker, B, &full, 24), [duplicates[1]]);
    picker.abort_peer(B);
    assert_eq!(picker.endgame_duplicates(B), 0);
    picker.set_have(duplicates[0].piece);
    picker.check_invariants().unwrap();
}

#[test]
fn overflow_requests_are_counted_and_cancelled() {
    let (mut picker, full) = setup(1, 4, 3, 4);
    assert_eq!(pick(&mut picker, A, &full, 4).len(), 4);
    assert_eq!(pick(&mut picker, B, &full, 4).len(), 4);
    assert_eq!(pick(&mut picker, C, &full, 4).len(), 4);
    assert!(pick(&mut picker, D, &full, 4).is_empty());
    assert_eq!(
        picker.block_requesters_all(block(0)).collect::<Vec<_>>(),
        [A, B, C]
    );
    let arrival = picker.on_block_received_from(C, block(0));
    assert_eq!(arrival.outcome, BlockOutcome::Accepted);
    assert_eq!(arrival.cancellations().collect::<Vec<_>>(), [A, B]);
    assert_eq!(picker.endgame_duplicates(B), 3);
    assert_eq!(picker.endgame_duplicates(C), 3);
    let late = picker.on_block_received_from(A, block(0));
    assert_eq!(late.outcome, BlockOutcome::Ignored);
    assert_eq!(late.cancellations().count(), 0);

    picker.abort_request(A, block(1));
    assert_eq!(picker.block_requesters(block(1)), [Some(B), Some(C)]);
    assert_eq!(picker.endgame_duplicates(B), 3);
    assert_eq!(picker.endgame_duplicates(C), 3);
    assert_eq!(pick(&mut picker, D, &full, 4), [block(1)]);
    // Unsolicited arrivals have no sender reservation to exclude.
    let arrival = picker.on_block_received_from(A, block(1));
    assert_eq!(arrival.cancellations().collect::<Vec<_>>(), [B, C, D]);
    assert_eq!(picker.endgame_duplicates(D), 0);
    picker.set_have(PIECE);
    assert_eq!(picker.endgame_duplicates(B), 0);
    assert_eq!(picker.endgame_duplicates(C), 0);
    picker.check_invariants().unwrap();
}

#[test]
fn parole_identifies_a_single_source_and_rotates_after_failure() {
    let (mut picker, full) = setup(1, 4, 3, 4);
    mixed_failure(&mut picker, &full);

    let first = pick(&mut picker, B, &full, 1);
    assert_eq!(first, [block(0)]);
    assert!(pick(&mut picker, A, &full, 4).is_empty());
    assert_eq!(
        picker.on_block_received_from(A, block(0)).outcome,
        BlockOutcome::Ignored
    );
    assert_eq!(picker.on_block_received(block(0)), BlockOutcome::Ignored);
    assert_eq!(
        picker.on_block_received_from(B, block(0)).outcome,
        BlockOutcome::Accepted
    );
    let remaining = pick(&mut picker, B, &full, 4);
    assert_eq!(remaining, [block(1), block(2), block(3)]);
    assert!(picker.is_endgame());
    assert!(pick(&mut picker, C, &full, 4).is_empty());
    receive_all(&mut picker, B, &remaining);
    // Disconnect before the hash returns. The evidence survives.
    assert!(picker.abort_peer_with_parole(B).is_empty());
    assert_eq!(
        picker.on_hash_result_with_attribution(PIECE, false),
        HashOutcome::Guilty(B)
    );
    assert!(pick(&mut picker, B, &full, 4).is_empty());

    let retry = pick(&mut picker, A, &full, 4);
    assert_eq!(retry, [block(0), block(1), block(2), block(3)]);
    receive_all(&mut picker, A, &retry);
    assert_eq!(
        picker.on_hash_result_with_attribution(PIECE, true),
        HashOutcome::Suspicious(vec![A, B])
    );
    assert!(picker.have(PIECE));
    assert_eq!(picker.parole_suspects(PIECE), None);
    picker.check_invariants().unwrap();
}

#[test]
fn abandoned_parole_attempts_start_again_with_a_clean_piece() {
    let (mut picker, full) = setup(1, 4, 2, 16);
    mixed_failure(&mut picker, &full);
    assert_eq!(
        pick(&mut picker, B, &full, 3),
        [block(0), block(1), block(2)]
    );
    assert_eq!(
        picker.on_block_received_from(B, block(0)).outcome,
        BlockOutcome::Accepted
    );
    picker.abort_request(B, block(1));
    assert!(pick(&mut picker, A, &full, 4).is_empty());
    assert_eq!(picker.abort_parole_attempt(PIECE, A), None);
    assert_eq!(picker.abort_parole_attempt(PIECE, B), Some(vec![block(2)]));
    assert_eq!(
        picker.on_block_received_from(B, block(2)).outcome,
        BlockOutcome::Ignored
    );

    assert_eq!(pick(&mut picker, C, &full, 2), [block(0), block(1)]);
    assert_eq!(
        picker.on_block_received_from(C, block(0)).outcome,
        BlockOutcome::Accepted
    );
    assert_eq!(picker.abort_peer_with_parole(C), [PIECE]);
    let retry = pick(&mut picker, A, &full, 4);
    assert_eq!(retry, [block(0), block(1), block(2), block(3)]);
    receive_all(&mut picker, A, &retry);
    assert_eq!(
        picker.on_hash_result_with_attribution(PIECE, true),
        HashOutcome::Suspicious(vec![A, B])
    );
    picker.check_invariants().unwrap();
}

#[test]
fn parole_timeout_gives_another_peer_the_next_trial() {
    let (mut picker, full) = setup(1, 4, 2, 16);
    picker.add_peer_bitfield(&full);
    mixed_failure(&mut picker, &full);

    assert_eq!(pick(&mut picker, A, &full, 1), [block(0)]);
    picker.abort_request(A, block(0));
    for _ in 0..3 {
        assert!(pick(&mut picker, A, &full, 1).is_empty());
    }
    assert_eq!(pick(&mut picker, B, &full, 1), [block(0)]);
    picker.abort_request(B, block(0));
    assert!(pick(&mut picker, B, &full, 1).is_empty());
    assert_eq!(pick(&mut picker, A, &full, 1), [block(0)]);
    picker.check_invariants().unwrap();
}

#[test]
fn parole_abort_defers_the_owner_until_only_that_source_remains() {
    let (mut picker, full) = setup(1, 4, 2, 16);
    picker.add_peer_bitfield(&full);
    picker.add_peer_bitfield(&Bitfield::new(1));
    mixed_failure(&mut picker, &full);

    assert_eq!(pick(&mut picker, A, &full, 2), [block(0), block(1)]);
    assert_eq!(
        picker.on_block_received_from(A, block(0)).outcome,
        BlockOutcome::Accepted
    );
    assert_eq!(picker.abort_parole_attempt(PIECE, A), Some(vec![block(1)]));
    assert!(pick(&mut picker, A, &full, 4).is_empty());
    assert_eq!(
        picker.on_block_received_from(A, block(1)).outcome,
        BlockOutcome::Ignored
    );

    assert_eq!(pick(&mut picker, B, &full, 1), [block(0)]);
    assert_eq!(picker.abort_parole_attempt(PIECE, B), Some(vec![block(0)]));
    assert!(pick(&mut picker, B, &full, 4).is_empty());
    picker.peer_lost_all();
    let retry = pick(&mut picker, B, &full, 4);
    assert_eq!(retry, [block(0), block(1), block(2), block(3)]);
    receive_all(&mut picker, B, &retry);
    assert_eq!(
        picker.on_hash_result_with_attribution(PIECE, true),
        HashOutcome::Suspicious(vec![A, B])
    );
    picker.check_invariants().unwrap();
}

#[test]
fn attribution_uses_the_actual_sender_and_requires_every_source() {
    let (mut picker, full) = setup(1, 4, 2, 16);
    assert_eq!(pick(&mut picker, A, &full, 4).len(), 4);
    let duplicate = pick(&mut picker, B, &full, 4);
    receive_all(&mut picker, B, &duplicate);
    assert_eq!(
        picker.on_hash_result_with_attribution(PIECE, false),
        HashOutcome::Guilty(B)
    );

    assert_eq!(picker.on_block_received(block(1)), BlockOutcome::Accepted);
    let retry = pick(&mut picker, C, &full, 4);
    receive_all(&mut picker, C, &retry);
    assert_eq!(
        picker.on_hash_result_with_attribution(PIECE, false),
        HashOutcome::Retry
    );
    assert_eq!(picker.parole_suspects(PIECE), None);
    picker.check_invariants().unwrap();
}

#[test]
fn two_sources_stay_inline_until_hash_result() {
    let blocks = 256;
    let piece_len = blocks * BLOCK_SIZE;
    let (mut picker, _) = setup(1, blocks, 2, 16);
    for index in 0..blocks {
        let peer = if index % 2 == 0 { B } else { A };
        let block = block_ref(PIECE, piece_len, index as usize);
        let expected = if index + 1 == blocks {
            BlockOutcome::PieceComplete(PIECE)
        } else {
            BlockOutcome::Accepted
        };
        assert_eq!(picker.on_block_received_from(peer, block).outcome, expected);
    }
    assert!(matches!(
        picker.hash_sources.get(&PIECE),
        Some(Sources::Mixed(MixedSources::Pair([B, A])))
    ));
    assert_eq!(picker.parole_suspects(PIECE), None);

    let mut verified = picker.clone();
    assert_eq!(
        verified.on_hash_result_with_attribution(PIECE, true),
        HashOutcome::Verified
    );
    assert!(verified.hash_sources.is_empty());
    assert_eq!(verified.parole_suspects(PIECE), None);

    assert_eq!(
        picker.on_hash_result_with_attribution(PIECE, false),
        HashOutcome::ParoleStarted
    );
    assert!(picker.hash_sources.is_empty());
    assert_eq!(picker.parole_suspects(PIECE), Some([A, B].as_slice()));
}

proptest! {
    #[test]
    fn hash_failure_attributes_exactly_the_distinct_known_senders(
        senders in prop::collection::vec(0..5u32, 1..64),
        peer_count in 1..=5u32,
        unknown_index in prop::option::of(0..64usize),
    ) {
        let block_count = senders.len() as u32;
        let (mut picker, _) = setup(1, block_count, 2, 16);
        let mut expected = Vec::new();
        for (index, sender) in senders.into_iter().enumerate() {
            let block = block_ref(PIECE, block_count * BLOCK_SIZE, index);
            let outcome = if unknown_index == Some(index) {
                picker.on_block_received(block)
            } else {
                let peer = PeerKey(sender % peer_count);
                expected.push(peer);
                picker.on_block_received_from(peer, block).outcome
            };
            let expected = if index + 1 == block_count as usize {
                BlockOutcome::PieceComplete(PIECE)
            } else {
                BlockOutcome::Accepted
            };
            prop_assert_eq!(outcome, expected);
        }
        let outcome = picker.on_hash_result_with_attribution(PIECE, false);
        prop_assert!(picker.hash_sources.is_empty());
        if unknown_index.is_some_and(|index| index < block_count as usize) {
            prop_assert_eq!(outcome, HashOutcome::Retry);
            prop_assert_eq!(picker.parole_suspects(PIECE), None);
        } else {
            expected.sort_unstable();
            expected.dedup();
            if expected.len() == 1 {
                prop_assert_eq!(outcome, HashOutcome::Guilty(expected[0]));
            } else {
                prop_assert_eq!(outcome, HashOutcome::ParoleStarted);
                prop_assert_eq!(picker.parole_suspects(PIECE), Some(expected.as_slice()));
            }
        }
        prop_assert_eq!(picker.check_invariants(), Ok(()));
    }

    #[test]
    fn endgame_caps_and_cancels_survive_arbitrary_events(
        block_cap in 1..=5usize,
        peer_cap in 0..=8usize,
        ops in prop::collection::vec((0..5u8, 0..7u32, 0..24u32), 1..180),
    ) {
        let block_count = 8;
        let piece_len = block_count * BLOCK_SIZE;
        let (mut picker, full) = setup(3, block_count, block_cap, peer_cap);
        let mut pending = HashMap::new();
        let mut received = HashSet::new();
        let mut snubbed = HashSet::new();
        for b in pick(&mut picker, A, &full, 24) {
            pending.insert(b, vec![(A, false)]);
        }
        for (op, peer, index) in ops {
            let peer = PeerKey(peer);
            let b = block_ref(PieceIndex(index / block_count), piece_len, (index % block_count) as usize);
            match op {
                0 => {
                    let was_endgame = picker.is_endgame();
                    let mut seen = HashSet::new();
                    for b in pick(&mut picker, peer, &full, (index + 1) as usize) {
                        prop_assert!(seen.insert(b));
                        prop_assert!(!received.contains(&b));
                        prop_assert!(!picker.have(b.piece));
                        let peers = pending.entry(b).or_default();
                        let duplicate = !peers.is_empty();
                        prop_assert!(!duplicate || (was_endgame && !snubbed.contains(&peer)));
                        prop_assert!(!peers.iter().any(|&(holder, _)| holder == peer));
                        peers.push((peer, duplicate));
                    }
                }
                1 => {
                    let arrival = picker.on_block_received_from(peer, b);
                    if received.contains(&b) {
                        prop_assert_eq!(arrival.outcome, BlockOutcome::Ignored);
                    } else {
                        prop_assert_ne!(arrival.outcome, BlockOutcome::Ignored);
                        received.insert(b);
                        let expected: HashSet<_> = pending.remove(&b).unwrap_or_default().into_iter()
                            .filter_map(|(holder, _)| (holder != peer).then_some(holder))
                            .collect();
                        prop_assert_eq!(arrival.cancellations().count(), expected.len());
                        prop_assert_eq!(arrival.cancellations().collect::<HashSet<_>>(), expected);
                        if let BlockOutcome::PieceComplete(piece) = arrival.outcome {
                            prop_assert_eq!(
                                picker.on_hash_result_with_attribution(piece, true),
                                HashOutcome::Verified
                            );
                        }
                    }
                }
                2 => {
                    picker.abort_request(peer, b);
                    if let Some(peers) = pending.get_mut(&b) {
                        peers.retain(|&(holder, _)| holder != peer);
                    }
                }
                3 => {
                    picker.abort_peer(peer);
                    snubbed.remove(&peer);
                    for peers in pending.values_mut() {
                        peers.retain(|&(holder, _)| holder != peer);
                    }
                }
                _ => {
                    if !snubbed.insert(peer) {
                        snubbed.remove(&peer);
                    }
                    picker.set_peer_snubbed(peer, snubbed.contains(&peer));
                }
            }
            let mut counts = HashMap::new();
            for (&b, peers) in &pending {
                prop_assert!(peers.len() <= block_cap);
                let observed: HashSet<_> = picker.block_requesters_all(b).collect();
                prop_assert_eq!(observed, peers.iter().map(|&(holder, _)| holder).collect::<HashSet<_>>());
                for &(holder, duplicate) in peers {
                    *counts.entry(holder).or_insert(0) += usize::from(duplicate);
                }
            }
            for peer in (0..7).map(PeerKey) {
                let count = counts.get(&peer).copied().unwrap_or(0);
                prop_assert!(count <= peer_cap);
                prop_assert_eq!(picker.endgame_duplicates(peer), count);
            }
            prop_assert_eq!(picker.check_invariants(), Ok(()));
        }
    }

    #[test]
    fn parole_never_mixes_owners_or_reissues_received_blocks(
        ops in prop::collection::vec((0..6u8, 1..=4u32, 0..4u32), 1..150),
    ) {
        let (mut picker, full) = setup(1, 4, 4, 10);
        picker.add_peer_bitfield(&full);
        mixed_failure(&mut picker, &full);
        let mut owner = None;
        let mut last_guilty = None;
        let mut last_abandoned = None;
        let mut pending = HashSet::new();
        let mut received = HashSet::new();
        for (op, peer, index) in ops {
            let peer = PeerKey(peer);
            let b = block(index);
            let hashing = received.len() == 4;
            match op {
                0 => {
                    let picked = pick(&mut picker, peer, &full, (index + 1) as usize);
                    if hashing || last_guilty == Some(peer) || last_abandoned == Some(peer)
                        || owner.is_some_and(|owner| owner != peer)
                    {
                        prop_assert!(picked.is_empty());
                    } else {
                        let available = 4 - pending.len() - received.len();
                        prop_assert_eq!(picked.len(), available.min((index + 1) as usize));
                    }
                    for b in picked {
                        prop_assert!(!received.contains(&b));
                        prop_assert!(pending.insert(b));
                        owner = Some(peer);
                        last_abandoned = None;
                    }
                }
                1 => {
                    let arrival = picker.on_block_received_from(peer, b);
                    if owner == Some(peer) && !received.contains(&b) {
                        prop_assert!(received.insert(b));
                        let expect = if received.len() == 4 {
                            BlockOutcome::PieceComplete(PIECE)
                        } else {
                            BlockOutcome::Accepted
                        };
                        prop_assert_eq!(arrival.outcome, expect);
                        pending.remove(&b);
                    } else {
                        prop_assert_eq!(arrival.outcome, BlockOutcome::Ignored);
                    }
                    prop_assert_eq!(arrival.cancellations().count(), 0);
                }
                2 => {
                    picker.abort_request(peer, b);
                    if owner == Some(peer) {
                        pending.remove(&b);
                        if pending.is_empty() && received.is_empty() {
                            last_abandoned = owner.take();
                        }
                    }
                }
                3 => {
                    let restarted = picker.abort_peer_with_parole(peer);
                    if !hashing && owner == Some(peer) {
                        prop_assert_eq!(restarted.as_slice(), &[PIECE]);
                        last_abandoned = owner.take();
                        pending.clear();
                        received.clear();
                    } else {
                        prop_assert!(restarted.is_empty());
                    }
                }
                4 => {
                    let cancelled = picker.abort_parole_attempt(PIECE, peer);
                    if !hashing && owner == Some(peer) {
                        prop_assert_eq!(cancelled.unwrap_or_default().into_iter().collect::<HashSet<_>>(), pending.clone());
                        last_abandoned = owner.take();
                        pending.clear();
                        received.clear();
                    } else {
                        prop_assert_eq!(cancelled, None);
                    }
                }
                _ => {
                    let ok = index == 0;
                    let outcome = picker.on_hash_result_with_attribution(PIECE, ok);
                    if !hashing {
                        prop_assert_eq!(outcome, HashOutcome::Ignored);
                    } else if ok {
                        prop_assert_eq!(outcome, HashOutcome::Suspicious(vec![A, B]));
                        prop_assert!(picker.have(PIECE));
                        break;
                    } else {
                        prop_assert_eq!(outcome, HashOutcome::Guilty(owner.unwrap()));
                        last_guilty = owner.take();
                        received.clear();
                    }
                }
            }
            for b in (0..4).map(block) {
                let expected = if pending.contains(&b) { owner } else { None };
                prop_assert_eq!(picker.block_requesters(b), [expected, None]);
            }
            prop_assert_eq!(picker.check_invariants(), Ok(()));
        }
    }
}
