use std::collections::HashMap;

use nt_core::{Bitfield, BlockRef};

use crate::sequential::Sequential;
use crate::{NO_PEER, PState, PeerKey, Picker, Priority, RANDOM_FIRST_PIECES, requests::Partial};

#[cfg(test)]
mod legacy;
#[cfg(test)]
mod tests;

/// A caller-supplied download speed class for ordinary piece selection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PeerSpeed {
    /// Prefer partial pieces with requests or received blocks from slow peers.
    Slow,
    /// Use the default picking strategy.
    #[default]
    Medium,
    /// Continue exclusive partials, then start fresh pieces before joining shared work.
    Fast,
}

#[derive(Clone, Debug, Default)]
pub(super) struct PickingOptions {
    pub(super) sequential: Option<Sequential>,
    speeds: HashMap<PeerKey, PeerSpeed>,
}

impl PickingOptions {
    fn prefers(&self, part: &Partial, peer: PeerKey, speed: PeerSpeed) -> bool {
        // Inline slots record both current requesters and known sources of received blocks.
        // Resumed blocks and arrivals without attribution have no known contributor.
        let mut contributors = part
            .blocks
            .iter()
            .flat_map(|block| block.peers)
            .filter(|&id| id != NO_PEER)
            .map(PeerKey)
            .chain(part.overflow.values().flatten().copied());
        match speed {
            PeerSpeed::Slow => {
                contributors.any(|holder| self.speeds.get(&holder) == Some(&PeerSpeed::Slow))
            }
            PeerSpeed::Fast => contributors.all(|holder| holder == peer),
            PeerSpeed::Medium => false,
        }
    }
}

impl Picker {
    /// Set a peer's speed hint. Use [`PeerSpeed::Medium`] to clear it.
    ///
    /// The hint takes effect on the next regular non-sequential pick. Affinity is applied
    /// within each wanted priority tier. Fast peers prefer partials with no known other
    /// contributor and take as many blocks of each piece as their request budget allows.
    /// Slow peers prefer work with any known slow contributor, including themselves.
    /// Sequential picks keep ascending piece order. Deadline, endgame and speculative
    /// duplicate selection keep their own policies.
    ///
    /// Existing reservations are kept. [`Self::abort_peer`] and
    /// [`Self::abort_peer_with_parole`] clear the disconnected peer's hint.
    pub fn set_peer_speed(&mut self, peer: PeerKey, speed: PeerSpeed) {
        if peer.0 == NO_PEER {
            return;
        }
        if speed == PeerSpeed::Medium {
            self.clear_peer_speed(peer);
        } else {
            self.picking
                .get_or_insert_with(Box::default)
                .speeds
                .insert(peer, speed);
        }
    }

    pub(super) fn clear_peer_speed(&mut self, peer: PeerKey) {
        if let Some(options) = &mut self.picking {
            options.speeds.remove(&peer);
            self.clear_empty_picking_options();
        }
    }

    pub(super) fn clear_empty_picking_options(&mut self) {
        if let Some(options) = &self.picking
            && options.sequential.is_none()
            && options.speeds.is_empty()
        {
            self.picking = None;
        }
    }

    #[inline(never)]
    pub(super) fn pick_configured(
        &mut self,
        peer: PeerKey,
        bitfield: &Bitfield,
        max: usize,
        out: &mut Vec<BlockRef>,
    ) -> bool {
        if let Some(options) = &self.picking {
            if options.sequential.is_some() {
                self.pick_sequential(peer, bitfield, max, out);
                return true;
            }
            if let Some(&speed) = options.speeds.get(&peer) {
                self.pick_with_affinity(peer, bitfield, max, out, speed);
                return true;
            }
        }
        false
    }

    fn pick_with_affinity(
        &mut self,
        peer: PeerKey,
        bitfield: &Bitfield,
        max: usize,
        out: &mut Vec<BlockRef>,
        speed: PeerSpeed,
    ) {
        let mixed = self.priorities.is_some();
        if !self.has_ordinary_work() {
            if mixed {
                self.pick_endgame::<true>(peer, bitfield, max, out);
            } else {
                self.pick_endgame::<false>(peer, bitfield, max, out);
            }
            return;
        }
        if bitfield.none() {
            return;
        }

        let tiers = if mixed {
            Priority::WANTED.as_slice()
        } else {
            &[Priority::Normal]
        };
        let random = self.we_have.count_ones() + self.hashing < RANDOM_FIRST_PIECES;
        let strict = random
            || self.partials[1..].iter().map(Vec::len).sum::<usize>() * 2 > self.peers as usize * 3;
        let fast = speed == PeerSpeed::Fast;
        let mut remaining = max;
        for &priority in tiers {
            self.finish_affine_partials(priority, peer, bitfield, &mut remaining, out, speed);
            if remaining > 0 && !fast && strict {
                self.finish_partials::<true>(priority, peer, bitfield, &mut remaining, out);
            }
            if remaining > 0 {
                self.collect_affinity_pieces(priority, peer, bitfield, remaining, random, fast);
                self.apply_scratch::<true, false>(peer.0, &mut remaining, out);
            }
            if remaining > 0 && fast {
                // Share a partial when this peer runs out of exclusive work in this tier.
                self.finish_partials::<true>(priority, peer, bitfield, &mut remaining, out);
            }
            if remaining == 0 {
                break;
            }
        }
    }

    fn finish_affine_partials(
        &mut self,
        priority: Priority,
        peer: PeerKey,
        bitfield: &Bitfield,
        remaining: &mut usize,
        out: &mut Vec<BlockRef>,
        speed: PeerSpeed,
    ) {
        let parts = &self.partials[priority.index()];
        if parts.is_empty() {
            return;
        }
        let options = self
            .picking
            .as_deref()
            .expect("affinity requires speed hints");
        let offset = self.rng.below(parts.len() as u32) as usize;
        let mut capacity = *remaining;
        for part in parts[offset..].iter().chain(&parts[..offset]) {
            if part.none_count > 0
                && bitfield.get(part.piece)
                && self.allows_peer(part.piece, peer)
                && options.prefers(part, peer, speed)
            {
                self.scratch.push(part.piece);
                capacity = capacity.saturating_sub(part.none_count as usize);
                if capacity == 0 {
                    break;
                }
            }
        }
        self.apply_scratch::<true, false>(peer.0, remaining, out);
    }

    fn collect_affinity_pieces(
        &mut self,
        priority: Priority,
        peer: PeerKey,
        bitfield: &Bitfield,
        capacity: usize,
        random: bool,
        fresh_only: bool,
    ) {
        let mut scratch = std::mem::take(&mut self.scratch);
        let begin = self.avail_start();
        let end = self.list_end();
        if let Some(index) = &self.priorities {
            let n = self.num_pieces();
            let start = if random {
                index.rotated_start(n, begin..end, priority, &mut self.rng)
            } else {
                Some(begin)
            };
            if let Some(start) = start {
                let positions = index
                    .positions(n, start..end, priority)
                    .chain(index.positions(n, begin..start, priority));
                self.collect_available(
                    peer,
                    bitfield,
                    capacity,
                    fresh_only,
                    positions,
                    &mut scratch,
                );
            }
        } else if begin < end {
            let start = if random {
                begin + self.rng.below(end - begin)
            } else {
                begin
            };
            let positions = (start..end).chain(begin..start);
            self.collect_available(
                peer,
                bitfield,
                capacity,
                fresh_only,
                positions,
                &mut scratch,
            );
        }
        self.scratch = scratch;
    }

    fn collect_available(
        &self,
        peer: PeerKey,
        bitfield: &Bitfield,
        mut capacity: usize,
        fresh_only: bool,
        positions: impl Iterator<Item = u32>,
        scratch: &mut Vec<u32>,
    ) {
        for pos in positions {
            let piece = self.order[pos as usize];
            if bitfield.get(piece)
                && (!fresh_only || self.info[piece as usize].state == PState::Open)
                && self.allows_peer(piece, peer)
            {
                let available = self.unrequested::<true>(piece);
                if available == 0 {
                    continue;
                }
                scratch.push(piece);
                capacity = capacity.saturating_sub(available);
                if capacity == 0 {
                    break;
                }
            }
        }
    }
}
