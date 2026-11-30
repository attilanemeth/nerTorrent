use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::time::{Duration, Instant};

use nt_core::{Bitfield, BlockRef, PieceIndex};

use crate::{NO_PEER, PeerKey, Picker, Priority, block_ref};

const MIN_AGE: Duration = Duration::from_millis(500);
const RTT_MULTIPLIER: u32 = 3;
const MAX_TAIL_BLOCKS: usize = 2;
const MAX_PER_PEER: usize = 2;
const MAX_TOTAL: usize = 32;

#[cfg(test)]
mod tests;

#[derive(Clone, Debug, Default)]
pub(super) struct Speculation {
    primaries: HashMap<BlockRef, (PeerKey, Instant)>,
    // At most MAX_TOTAL entries. The regular picker owns the actual reservations.
    pending: HashMap<BlockRef, PeerKey>,
}

impl Speculation {
    pub(super) fn forget_block(&mut self, block: BlockRef) {
        self.primaries.remove(&block);
        self.pending.remove(&block);
    }

    pub(super) fn forget_request(&mut self, block: BlockRef, peer: PeerKey, duplicate: bool) {
        if duplicate {
            if self.pending.get(&block) == Some(&peer) {
                self.pending.remove(&block);
            }
        } else {
            self.primaries.remove(&block);
        }
    }

    pub(super) fn forget_peer(&mut self, peer: PeerKey) {
        self.primaries.retain(|_, (holder, _)| *holder != peer);
        self.pending.retain(|_, holder| *holder != peer);
    }

    pub(super) fn forget_piece(&mut self, piece: PieceIndex) {
        self.primaries.retain(|block, _| block.piece != piece);
        self.pending.retain(|block, _| block.piece != piece);
    }

    fn count(&self, peer: PeerKey) -> usize {
        self.pending
            .values()
            .filter(|&&holder| holder == peer)
            .count()
    }

    pub(super) fn matches(&self, picker: &Picker) -> bool {
        self.primaries.iter().all(|(&block, &(peer, _))| {
            picker.block(block).is_some_and(|(part, index)| {
                let block = &part.blocks[index];
                block.has_primary && block.requesters()[0] == Some(peer)
            })
        }) && self.pending.len() <= MAX_TOTAL
            && self.pending.iter().all(|(&block, &peer)| {
                self.count(peer) <= MAX_PER_PEER
                    && picker.block(block).is_some_and(|(part, index)| {
                        part.blocks[index].duplicates().any(|holder| holder == peer)
                    })
            })
    }
}

/// Ordered best first: wanted priority, snubbed holder, shortest tail, oldest request.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Candidate {
    priority: Reverse<Priority>,
    snubbed: Reverse<bool>,
    missing: usize,
    issued: Instant,
    block: BlockRef,
}

impl Picker {
    /// Like [`Self::pick`], with an opt-in fallback for a peer that received no work.
    /// Supply monotonic `now` and the receiving peer's RTT estimate. A request must be at
    /// least `max(500 ms, 3 * rtt)` old. Supply zero RTT to use the fixed minimum alone.
    /// The piece must have every missing block requested and either be at least half received
    /// or have received data with at most two blocks left. Parole and Skip pieces are excluded.
    /// Up to two speculative reservations per peer and 32 across this picker can be outstanding,
    /// subject to the existing [`crate::EndgameLimits`]. Speculation adds at most one backup to
    /// a primary request. Full endgame uses the regular endgame path.
    ///
    /// Use this method for primary picks that should be eligible for speculation later.
    /// Requests made by [`Self::pick`] have no timestamp. Follow
    /// [`Self::on_block_received_from`] to obtain cancellations when either copy arrives.
    pub fn pick_with_speculation(
        &mut self,
        peer: PeerKey,
        peer_bitfield: &Bitfield,
        max_blocks: usize,
        now: Instant,
        rtt: Duration,
        out: &mut Vec<BlockRef>,
    ) {
        let before = out.len();
        self.pick(peer, peer_bitfield, max_blocks, out);
        if out.len() > before {
            for &block in &out[before..] {
                let info = &self.info[block.piece.get()];
                let primary = &self.partials[info.priority.index()][info.slot as usize].blocks
                    [block.block_index() as usize];
                if primary.has_primary
                    && primary.peers[0] == peer.0
                    && !self.parole.contains_key(&block.piece)
                {
                    self.endgame
                        .track_requests()
                        .primaries
                        .insert(block, (peer, now));
                }
            }
        } else if max_blocks != 0 && peer.0 != NO_PEER && self.has_ordinary_work() {
            self.pick_slow_tail(peer, peer_bitfield, max_blocks, now, rtt, out);
        }
    }

    fn pick_slow_tail(
        &mut self,
        peer: PeerKey,
        bitfield: &Bitfield,
        max_blocks: usize,
        now: Instant,
        rtt: Duration,
        out: &mut Vec<BlockRef>,
    ) {
        let Some(speculation) = self.endgame.speculation() else {
            return;
        };
        let budget = max_blocks
            .min(self.endgame.available(peer))
            .min(MAX_PER_PEER - speculation.count(peer))
            .min(MAX_TOTAL - speculation.pending.len());
        if budget == 0
            || speculation.primaries.is_empty()
            || self.endgame.limits().max_requesters_per_block.get() == 1
        {
            return;
        }
        let Some(cutoff) = now.checked_sub(MIN_AGE.max(rtt.saturating_mul(RTT_MULTIPLIER))) else {
            return;
        };

        let mut candidates = BinaryHeap::new();
        for priority in Priority::WANTED {
            for part in &self.partials[priority.index()] {
                let piece = PieceIndex(part.piece);
                let received = part.received as usize;
                let missing = part.blocks.len() - received;
                if part.none_count != 0
                    || received == 0
                    || (received < missing && missing > MAX_TAIL_BLOCKS)
                    || !bitfield.get(part.piece)
                    || self.parole.contains_key(&piece)
                {
                    continue;
                }
                for (index, block) in part.blocks.iter().enumerate() {
                    if !block.has_primary || block.peers[1] != NO_PEER || block.peers[0] == peer.0 {
                        continue;
                    }
                    let block = block_ref(piece, self.info[piece.get()].len, index);
                    let Some(&(holder, issued)) = speculation.primaries.get(&block) else {
                        continue;
                    };
                    if issued <= cutoff {
                        let candidate = Candidate {
                            priority: Reverse(priority),
                            snubbed: Reverse(self.endgame.is_snubbed(holder)),
                            missing,
                            issued,
                            block,
                        };
                        if candidates.len() < budget {
                            candidates.push(candidate);
                        } else if let Some(mut worst) = candidates.peek_mut()
                            && candidate < *worst
                        {
                            *worst = candidate;
                        }
                    }
                }
            }
            if candidates.len() == budget {
                break;
            }
        }

        let picked = candidates.len();
        if picked == 0 {
            return;
        }
        let speculation = self.endgame.track_requests();
        for Candidate { block, .. } in candidates.into_sorted_vec() {
            let info = &self.info[block.piece.get()];
            let part = &mut self.partials[info.priority.index()][info.slot as usize];
            let reserved = part.blocks[block.block_index() as usize].reserve_inline_duplicate(peer);
            debug_assert!(reserved);
            speculation.pending.insert(block, peer);
            out.push(block);
        }
        self.endgame.add(peer, picked);
    }
}
