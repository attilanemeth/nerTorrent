use std::collections::HashMap;

use nt_core::{BLOCK_SIZE, BlockRef, PieceIndex};

use crate::{NO_PEER, PeerKey};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum BState {
    None,
    Requested,
    Received,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Block {
    pub(super) state: BState,
    /// If true, the first slot is the original request. All other slots count as
    /// duplicates, even if they are now the only remaining request for the block.
    pub(super) has_primary: bool,
    pub(super) peers: [u32; 2],
}

impl Block {
    pub(super) const NONE: Self = Self {
        state: BState::None,
        has_primary: false,
        peers: [NO_PEER; 2],
    };

    pub(super) fn source(&self) -> Option<PeerKey> {
        (self.peers[0] != NO_PEER).then_some(PeerKey(self.peers[0]))
    }

    pub(super) fn requesters(&self) -> [Option<PeerKey>; 2] {
        if self.state == BState::Requested {
            self.peers
                .map(|peer| (peer != NO_PEER).then_some(PeerKey(peer)))
        } else {
            [None; 2]
        }
    }

    pub(super) fn reserve_inline_duplicate(&mut self, peer: PeerKey) -> bool {
        if self.state == BState::Requested && self.peers[1] == NO_PEER && self.peers[0] != peer.0 {
            self.peers[1] = peer.0;
            return true;
        }
        false
    }

    pub(super) fn duplicates(&self) -> impl Iterator<Item = PeerKey> {
        self.requesters()
            .into_iter()
            .skip(usize::from(self.has_primary))
            .flatten()
    }
}

#[derive(Clone, Debug)]
pub(super) struct Partial {
    pub(super) piece: u32,
    pub(super) blocks: Vec<Block>,
    /// Only populated when the configuration allows more than two concurrent requesters.
    pub(super) overflow: HashMap<usize, Vec<PeerKey>>,
    pub(super) none_count: u32,
    pub(super) received: u32,
}

impl Partial {
    pub(super) fn add_duplicate(&mut self, index: usize, peer: PeerKey, cap: usize) -> bool {
        let block = &mut self.blocks[index];
        if block.reserve_inline_duplicate(peer) {
            return true;
        }
        if block.state != BState::Requested
            || cap <= block.peers.len()
            || block.peers.contains(&peer.0)
        {
            return false;
        }
        let extra = self.overflow.entry(index).or_default();
        if extra.len() >= cap - block.peers.len() || extra.contains(&peer) {
            return false;
        }
        extra.push(peer);
        true
    }

    /// Return whether the removed request was a duplicate.
    pub(super) fn remove_request(&mut self, index: usize, peer: PeerKey) -> Option<bool> {
        let block = &mut self.blocks[index];
        if block.state != BState::Requested {
            return None;
        }
        let inline = block.peers.iter().position(|&p| p == peer.0);
        let mut promoted = NO_PEER;
        if let std::collections::hash_map::Entry::Occupied(mut entry) = self.overflow.entry(index) {
            let extra = entry.get_mut();
            if inline.is_some() {
                if let Some(peer) = extra.pop() {
                    promoted = peer.0;
                }
            } else {
                let pos = extra.iter().position(|&p| p == peer)?;
                extra.swap_remove(pos);
            }
            if extra.is_empty() {
                entry.remove();
            }
        } else if inline.is_none() {
            return None;
        }
        let Some(slot) = inline else {
            return Some(true);
        };
        let duplicate = slot != 0 || !block.has_primary;
        if slot == 0 {
            block.has_primary = false;
            block.peers[0] = block.peers[1];
        }
        block.peers[1] = promoted;
        if block.peers[0] == NO_PEER {
            *block = Block::NONE;
            self.none_count += 1;
        }
        Some(duplicate)
    }
}

pub(super) fn block_ref(piece: PieceIndex, plen: u32, index: usize) -> BlockRef {
    let offset = index as u32 * BLOCK_SIZE;
    BlockRef {
        piece,
        offset,
        len: BLOCK_SIZE.min(plen - offset),
    }
}
