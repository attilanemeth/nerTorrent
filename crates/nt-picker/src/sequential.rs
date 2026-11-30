use std::collections::{BTreeMap, btree_map::Entry};

use nt_core::{Bitfield, BlockRef};

use crate::{PeerKey, Picker, PieceInfo, Priority, REMOVED};

const WORD_BITS: u32 = u64::BITS;

/// Nonempty words of requestable pieces, in piece order and split by priority.
/// Bits are stored in wire order to intersect directly with a peer's bitfield.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Sequential {
    tiers: [BTreeMap<u32, u64>; 3],
}

impl Sequential {
    pub(super) fn from_info(info: &[PieceInfo]) -> Self {
        let mut index = Self::default();
        for (word, pieces) in info.chunks(WORD_BITS as usize).enumerate() {
            let mut masks = [0; 3];
            for (bit, piece) in pieces.iter().enumerate() {
                if piece.bucket != REMOVED && piece.priority != Priority::Skip && piece.len != 0 {
                    masks[piece.priority.index() - 1] |= (1u64 << 63) >> bit;
                }
            }
            for (tier, mask) in index.tiers.iter_mut().zip(masks) {
                if mask != 0 {
                    tier.insert(word as u32, mask);
                }
            }
        }
        index
    }

    pub(super) fn set(&mut self, piece: u32, info: PieceInfo, listed: bool) {
        if info.priority == Priority::Skip || info.len == 0 {
            return;
        }
        let tier = &mut self.tiers[info.priority.index() - 1];
        let word = piece / WORD_BITS;
        let bit = (1u64 << 63) >> (piece % WORD_BITS);
        if listed {
            *tier.entry(word).or_default() |= bit;
        } else if let Entry::Occupied(mut entry) = tier.entry(word) {
            *entry.get_mut() &= !bit;
            if *entry.get() == 0 {
                entry.remove();
            }
        }
    }

    fn candidates<'a>(
        &'a self,
        priority: Priority,
        bitfield: &'a Bitfield,
    ) -> impl Iterator<Item = u32> + 'a {
        let (words, tail) = bitfield.as_bytes().as_chunks::<8>();
        let mut partial = [0; 8];
        partial[..tail.len()].copy_from_slice(tail);
        let partial = u64::from_be_bytes(partial);
        self.tiers[priority.index() - 1]
            .range(..bitfield.len().div_ceil(WORD_BITS))
            .flat_map(move |(&word, &mask)| {
                let peer = words
                    .get(word as usize)
                    .map_or(partial, |bytes| u64::from_be_bytes(*bytes));
                let mut matching = mask & peer;
                std::iter::from_fn(move || {
                    if matching == 0 {
                        return None;
                    }
                    let bit = matching.leading_zeros();
                    matching &= !((1u64 << 63) >> bit);
                    Some(word * WORD_BITS + bit)
                })
            })
    }
}

impl Picker {
    /// Whether regular requests are picked in piece order within each priority.
    #[must_use]
    pub const fn sequential(&self) -> bool {
        match &self.picking {
            Some(options) => options.sequential.is_some(),
            None => false,
        }
    }

    /// Enable or disable sequential picking without changing outstanding requests.
    ///
    /// Enabling builds an index in `O(n + w log w)` time and `O(w)` space, where `n`
    /// is the number of pieces and `w` is the number of nonempty priority words of
    /// 64 pieces each. Membership changes cost `O(log w)`. A pick intersects only
    /// indexed words with the peer bitfield until its block budget is filled, with
    /// `O(log w + v + c)` selection cost for `v` words visited and `c` matching
    /// candidates. A peer with little overlap can require visiting all indexed words.
    /// Disabling drops the index. Availability buckets are maintained in both modes.
    pub fn set_sequential(&mut self, enabled: bool) {
        if enabled == self.sequential() {
            return;
        }
        if enabled {
            let index = Sequential::from_info(&self.info);
            self.picking.get_or_insert_with(Box::default).sequential = Some(index);
        } else if let Some(options) = &mut self.picking {
            options.sequential = None;
            self.clear_empty_picking_options();
        }
    }

    #[inline(never)]
    pub(super) fn pick_sequential(
        &mut self,
        peer: PeerKey,
        bitfield: &Bitfield,
        max: usize,
        out: &mut Vec<BlockRef>,
    ) {
        if !self.has_ordinary_work() {
            if self.priorities.is_some() {
                self.pick_endgame::<true>(peer, bitfield, max, out);
            } else {
                self.pick_endgame::<false>(peer, bitfield, max, out);
            }
            return;
        }
        if bitfield.none() {
            return;
        }

        let mut capacity = max;
        let mut scratch = std::mem::take(&mut self.scratch);
        let index = self
            .picking
            .as_ref()
            .and_then(|options| options.sequential.as_ref())
            .expect("sequential index");
        'tiers: for priority in Priority::WANTED {
            for piece in index.candidates(priority, bitfield) {
                if self.allows_peer(piece, peer) {
                    scratch.push(piece);
                    capacity = capacity.saturating_sub(self.unrequested::<true>(piece));
                    if capacity == 0 {
                        break 'tiers;
                    }
                }
            }
        }
        self.scratch = scratch;
        let mut remaining = max;
        self.apply_scratch::<true, true>(peer.0, &mut remaining, out);
    }
}
