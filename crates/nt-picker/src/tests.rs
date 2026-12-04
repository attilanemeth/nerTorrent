use std::collections::{HashMap, HashSet};

use proptest::prelude::*;

use super::*;

const PL: u32 = 3 * BLOCK_SIZE; // 3 blocks per piece
const BLK: u32 = BLOCK_SIZE;

fn picker(n: u32) -> Picker {
    // Last piece is short: 1.5 blocks.
    let total = u64::from(n - 1) * u64::from(PL) + u64::from(BLK + BLK / 2);
    Picker::with_seed(n, PL, total, 42)
}

fn bf(n: u32, ones: &[u32]) -> Bitfield {
    let mut b = Bitfield::new(n);
    for &o in ones {
        b.set(o);
    }
    b
}

fn complete_piece(p: &mut Picker, piece: u32) {
    let plen = if piece == p.num_pieces() - 1 {
        BLK + BLK / 2
    } else {
        PL
    };
    let mut off = 0;
    let mut last = BlockOutcome::Ignored;
    while off < plen {
        let len = BLK.min(plen - off);
        last = p.on_block_received(BlockRef {
            piece: PieceIndex(piece),
            offset: off,
            len,
        });
        off += len;
    }
    assert_eq!(last, BlockOutcome::PieceComplete(PieceIndex(piece)));
    p.on_hash_result(PieceIndex(piece), true);
}

#[test]
fn unsolicited_blocks_complete_pieces() {
    let n = 5;
    let mut p = picker(n);
    complete_piece(&mut p, 4); // short last piece
    complete_piece(&mut p, 0);
    assert!(p.have(PieceIndex(4)) && p.have(PieceIndex(0)));
    assert_eq!(p.we_have().count_ones(), 2);
    assert_eq!(p.hashing_count(), 0);
    // Bad geometry is ignored, never panics.
    let bad = BlockRef {
        piece: PieceIndex(1),
        offset: 7,
        len: BLK,
    };
    assert_eq!(p.on_block_received(bad), BlockOutcome::Ignored);
    let oob = BlockRef {
        piece: PieceIndex(99),
        offset: 0,
        len: BLK,
    };
    assert_eq!(p.on_block_received(oob), BlockOutcome::Ignored);
    p.check_invariants().unwrap();
}

#[test]
fn rarest_first_after_random_phase() {
    let n = 12;
    let mut p = picker(n);
    p.check_invariants().unwrap();
    for i in 0..4 {
        p.set_have(PieceIndex(i));
    }
    // Peer A has everything, peer B has pieces 4..8; so 8..12 are the rarest.
    let a = bf(n, &(4..12).collect::<Vec<_>>());
    let b = bf(n, &(4..8).collect::<Vec<_>>());
    p.add_peer_bitfield(&a);
    p.add_peer_bitfield(&b);
    p.check_invariants().unwrap();
    assert_eq!(p.availability(PieceIndex(5)), 2);
    assert_eq!(p.availability(PieceIndex(9)), 1);
    let mut out = Vec::new();
    p.pick(PeerKey(1), &a, 3, &mut out);
    assert_eq!(out.len(), 3);
    assert!(out.iter().all(|b| b.piece.0 >= 8), "{out:?}");
    p.check_invariants().unwrap();
}

#[test]
fn missing_available_bytes_include_short_pieces_and_have_all_peers() {
    let piece_len = 16_384;
    let mut picker = Picker::new(3, piece_len, u64::from(piece_len) * 3);
    let peer = bf(3, &[0, 1]);
    picker.add_peer_bitfield(&peer);
    picker.set_priority(PieceIndex(0), Priority::Skip);
    let mut picker = picker.with_short_pieces(std::sync::Arc::from([(1, 7), (2, 13)]));
    assert_eq!(picker.available_missing_bytes(), 7);
    picker.peer_has_all();
    assert_eq!(picker.available_missing_bytes(), 20);
    picker.set_have(PieceIndex(1));
    assert_eq!(picker.available_missing_bytes(), 13);
    picker.peer_lost_all();
    assert_eq!(picker.available_missing_bytes(), 0);
    picker.set_priority(PieceIndex(0), Priority::High);
    assert_eq!(picker.available_missing_bytes(), u64::from(piece_len));
    picker.remove_peer_bitfield(&peer);
    assert_eq!(picker.available_missing_bytes(), 0);
    picker.check_invariants().unwrap();
}

#[test]
fn prefers_partial_within_same_availability() {
    let n = 10;
    let mut p = picker(n);
    for i in 0..4 {
        p.set_have(PieceIndex(i));
    }
    let a = bf(n, &(4..10).collect::<Vec<_>>());
    p.add_peer_bitfield(&a);
    let mut out = Vec::new();
    p.pick(PeerKey(1), &a, 1, &mut out);
    let first = out[0].piece;
    out.clear();
    p.pick(PeerKey(2), &a, 1, &mut out);
    assert_eq!(
        out[0].piece, first,
        "second peer should continue the partial piece"
    );
    assert_ne!(out[0].offset, 0);
    p.check_invariants().unwrap();
}

#[test]
fn last_short_piece_block_lengths() {
    let n = 2;
    let mut p = picker(n);
    p.set_have(PieceIndex(0));
    let a = bf(n, &[1]);
    p.add_peer_bitfield(&a);
    let mut out = Vec::new();
    p.pick(PeerKey(1), &a, 10, &mut out);
    assert_eq!(out.len(), 2);
    assert_eq!((out[0].offset, out[0].len), (0, BLK));
    assert_eq!((out[1].offset, out[1].len), (BLK, BLK / 2));
}

#[test]
fn abort_and_hash_failure_reset() {
    let n = 6;
    let mut p = picker(n);
    for i in 0..4 {
        p.set_have(PieceIndex(i));
    }
    let a = bf(n, &[4, 5]);
    p.add_peer_bitfield(&a);
    let mut out = Vec::new();
    p.pick(PeerKey(1), &a, 100, &mut out);
    assert_eq!(out.len(), 3 + 2); // 3 blocks + 1.5 blocks => 2
    out.clear();
    p.pick(PeerKey(2), &a, 100, &mut out);
    // Everything is requested: endgame duplicates are allowed, capped at 2 per block.
    assert!(p.is_endgame());
    assert_eq!(out.len(), 5);
    out.clear();
    p.pick(PeerKey(3), &a, 100, &mut out);
    assert!(out.is_empty(), "cap of 2 requesters per block");
    p.abort_peer(PeerKey(1));
    p.abort_peer(PeerKey(2));
    p.check_invariants().unwrap();
    assert_eq!(p.partial_count(), 0);
    assert!(!p.is_endgame());
    p.pick(PeerKey(3), &a, 100, &mut out);
    assert_eq!(out.len(), 5);
    // Receive everything of piece 5 -> complete; fail the hash.
    let piece5: Vec<_> = out.iter().copied().filter(|b| b.piece.0 == 5).collect();
    let mut outcome = BlockOutcome::Ignored;
    for b in &piece5 {
        outcome = p.on_block_received(*b);
    }
    assert_eq!(outcome, BlockOutcome::PieceComplete(PieceIndex(5)));
    // Duplicate after completion is ignored.
    assert_eq!(p.on_block_received(piece5[0]), BlockOutcome::Ignored);
    p.on_hash_result(PieceIndex(5), false);
    assert_eq!(p.hash_failures(PieceIndex(5)), 1);
    assert!(!p.have(PieceIndex(5)));
    p.check_invariants().unwrap();
    out.clear();
    p.pick(PeerKey(3), &a, 100, &mut out);
    assert_eq!(out.len(), 2, "piece 5 is back in the pool");
    assert!(out.iter().all(|b| b.piece.0 == 5));
}

#[test]
fn have_all_peer_is_o1_offset() {
    let n = 8;
    let mut p = picker(n);
    p.peer_has_all();
    assert_eq!(p.availability(PieceIndex(3)), 1);
    let full = Bitfield::full(n);
    let mut out = Vec::new();
    p.pick(PeerKey(1), &full, 4, &mut out);
    assert_eq!(out.len(), 4);
    p.peer_lost_all();
    assert_eq!(p.availability(PieceIndex(3)), 0);
    assert_eq!(p.peer_count(), 0);
    p.check_invariants().unwrap();
}

#[test]
fn peer_lost_lowers_availability_and_keeps_invariants() {
    let n = 8;
    let mut p = picker(n);
    let b = bf(n, &[1, 3]);
    p.add_peer_bitfield(&b);
    p.add_peer_bitfield(&bf(n, &[3]));
    assert_eq!(p.availability(PieceIndex(3)), 2);
    p.peer_lost(PieceIndex(3));
    assert_eq!(p.availability(PieceIndex(3)), 1);
    // The caller's bitfield now lacks the bit: removing the peer balances to zero.
    let mut now = b;
    now.clear(3);
    p.remove_peer_bitfield(&now);
    p.remove_peer_bitfield(&bf(n, &[3]));
    p.peer_lost(PieceIndex(3)); // saturates at zero
    assert_eq!(p.availability(PieceIndex(3)), 0);
    assert_eq!(p.availability(PieceIndex(1)), 0);
    p.check_invariants().unwrap();
}

#[test]
fn completes_with_seed_peers() {
    let n = 40;
    let mut p = picker(n);
    let full = Bitfield::full(n);
    p.add_peer_bitfield(&full);
    p.add_peer_bitfield(&full);
    let mut steps = 0;
    while !p.is_complete() {
        steps += 1;
        assert!(steps < 10_000);
        let mut out = Vec::new();
        p.pick(PeerKey(steps % 2), &full, 7, &mut out);
        assert!(!out.is_empty());
        for b in out {
            if let BlockOutcome::PieceComplete(pc) = p.on_block_received(b) {
                p.on_hash_result(pc, true);
            }
        }
    }
    p.check_invariants().unwrap();
    assert!(!p.is_interesting(&full));
}

// ---- property test -----------------------------------------------------------------------

#[derive(Clone, Debug)]
enum Op {
    Add {
        peer: u8,
        bits: Vec<bool>,
        all: bool,
    },
    Remove {
        peer: u8,
    },
    Have {
        peer: u8,
        piece: u8,
    },
    Pick {
        peer: u8,
        n: u8,
    },
    Receive {
        idx: u16,
    },
    Abort {
        idx: u16,
    },
    Hash {
        idx: u8,
        ok: bool,
    },
}

const NP: u32 = 10;
const PEERS: u8 = 5;

fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        2 => (0..PEERS, prop::collection::vec(any::<bool>(), NP as usize), any::<bool>())
            .prop_map(|(peer, bits, all)| Op::Add { peer, bits, all: all && peer == 0 }),
        1 => (0..PEERS).prop_map(|peer| Op::Remove { peer }),
        2 => (0..PEERS, 0..NP as u8).prop_map(|(peer, piece)| Op::Have { peer, piece }),
        6 => (0..PEERS, 1..12u8).prop_map(|(peer, n)| Op::Pick { peer, n }),
        6 => any::<u16>().prop_map(|idx| Op::Receive { idx }),
        2 => any::<u16>().prop_map(|idx| Op::Abort { idx }),
        3 => (any::<u8>(), prop::bool::weighted(0.8)).prop_map(|(idx, ok)| Op::Hash { idx, ok }),
    ]
}

#[derive(Default)]
struct Model {
    peers: HashMap<u8, (Bitfield, bool)>, // bitfield, is_have_all
    /// Outstanding requests: (peer, block).
    reqs: Vec<(u8, BlockRef)>,
    hashing: Vec<u32>,
    have: HashSet<u32>,
}

impl Model {
    fn requesters(&self, b: BlockRef) -> usize {
        self.reqs.iter().filter(|(_, x)| *x == b).count()
    }
}

fn run(ops: &[Op]) -> Result<(), TestCaseError> {
    let mut p = picker(NP);
    let mut m = Model {
        peers: HashMap::new(),
        ..Model::default()
    };
    for op in ops {
        match op {
            Op::Add { peer, bits, all } => {
                if m.peers.contains_key(peer) {
                    continue;
                }
                if *all {
                    p.peer_has_all();
                    m.peers.insert(*peer, (Bitfield::full(NP), true));
                } else {
                    let mut b = Bitfield::new(NP);
                    for (i, &x) in bits.iter().enumerate() {
                        if x {
                            b.set(i as u32);
                        }
                    }
                    p.add_peer_bitfield(&b);
                    m.peers.insert(*peer, (b, false));
                }
            }
            Op::Remove { peer } => {
                let Some((b, all)) = m.peers.remove(peer) else {
                    continue;
                };
                p.abort_peer(PeerKey(u32::from(*peer)));
                m.reqs.retain(|(pe, _)| pe != peer);
                if all {
                    p.peer_lost_all();
                } else {
                    p.remove_peer_bitfield(&b);
                }
            }
            Op::Have { peer, piece } => {
                let Some((b, all)) = m.peers.get_mut(peer) else {
                    continue;
                };
                if *all || b.get(u32::from(*piece)) {
                    continue;
                }
                b.set(u32::from(*piece));
                p.peer_has(PieceIndex(u32::from(*piece)));
            }
            Op::Pick { peer, n } => {
                let Some((b, _)) = m.peers.get(peer) else {
                    continue;
                };
                let b = b.clone();
                let endgame = p.is_endgame();
                let mut out = Vec::new();
                p.pick(PeerKey(u32::from(*peer)), &b, usize::from(*n), &mut out);
                prop_assert!(out.len() <= usize::from(*n));
                let mut seen = HashSet::new();
                for blk in out {
                    prop_assert!(seen.insert(blk), "duplicate in one batch");
                    prop_assert!(b.get(blk.piece.0), "peer lacks piece");
                    prop_assert!(!m.have.contains(&blk.piece.0), "picked completed piece");
                    prop_assert!(!m.hashing.contains(&blk.piece.0), "picked hashing piece");
                    let already = m.requesters(blk);
                    if already > 0 {
                        prop_assert!(endgame, "duplicate request outside endgame: {blk:?}");
                        prop_assert!(
                            already < EndgameLimits::default().max_requesters_per_block.get(),
                            "more than two requesters"
                        );
                        prop_assert!(
                            !m.reqs.iter().any(|(pe, x)| pe == peer && *x == blk),
                            "same peer twice"
                        );
                    }
                    m.reqs.push((*peer, blk));
                }
            }
            Op::Receive { idx } => {
                if m.reqs.is_empty() {
                    continue;
                }
                let (peer, blk) = m.reqs[usize::from(*idx) % m.reqs.len()];
                let _ = peer;
                match p.on_block_received(blk) {
                    BlockOutcome::PieceComplete(pc) => {
                        m.hashing.push(pc.0);
                        m.reqs.retain(|(_, x)| x.piece != pc);
                    }
                    BlockOutcome::Accepted => m.reqs.retain(|(_, x)| *x != blk),
                    BlockOutcome::Ignored => {}
                }
            }
            Op::Abort { idx } => {
                if m.reqs.is_empty() {
                    continue;
                }
                let i = usize::from(*idx) % m.reqs.len();
                let (peer, blk) = m.reqs.remove(i);
                p.abort_request(PeerKey(u32::from(peer)), blk);
            }
            Op::Hash { idx, ok } => {
                if m.hashing.is_empty() {
                    continue;
                }
                let pc = m.hashing.remove(usize::from(*idx) % m.hashing.len());
                p.on_hash_result(PieceIndex(pc), *ok);
                if *ok {
                    m.have.insert(pc);
                }
            }
        }
        if let Err(e) = p.check_invariants() {
            return Err(TestCaseError::fail(e));
        }
        // Availability matches the model and is never negative (u32) or wrong.
        for i in 0..NP {
            let want = m.peers.values().filter(|(b, _)| b.get(i)).count() as u32;
            prop_assert_eq!(p.availability(PieceIndex(i)), want, "availability of {}", i);
        }
        for h in &m.have {
            prop_assert!(p.have(PieceIndex(*h)));
        }
    }

    // Drain: every piece that some peer has must eventually complete.
    let holders: Vec<u8> = m.peers.keys().copied().collect();
    let Some(&seed_peer) = holders.first() else {
        return Ok(());
    };
    // Fresh seed peer so every piece is obtainable.
    let full = Bitfield::full(NP);
    p.add_peer_bitfield(&full);
    let key = PeerKey(1000);
    let _ = seed_peer;
    let mut guard = 0;
    while !p.is_complete() {
        guard += 1;
        prop_assert!(guard < 5_000, "no progress");
        // Finish pending hashes first.
        if let Some(pc) = m.hashing.pop() {
            p.on_hash_result(PieceIndex(pc), true);
            continue;
        }
        let mut out = Vec::new();
        p.pick(key, &full, 8, &mut out);
        if out.is_empty() {
            // Everything outstanding belongs to other (stale) requests: free them.
            for (pe, blk) in std::mem::take(&mut m.reqs) {
                p.abort_request(PeerKey(u32::from(pe)), blk);
            }
            p.abort_peer(key);
            continue;
        }
        for blk in out {
            if let BlockOutcome::PieceComplete(pc) = p.on_block_received(blk) {
                m.hashing.push(pc.0);
            }
        }
        if let Err(e) = p.check_invariants() {
            return Err(TestCaseError::fail(e));
        }
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(300))]
    #[test]
    fn picker_invariants(ops in prop::collection::vec(op_strategy(), 1..200)) {
        run(&ops)?;
    }
}
