//! Smart ban (libtorrent's approach), the follow-up to audit H3.
//!
//! The picker's attribution only catches a peer that corrupts a piece it serves alone. An
//! attacker that corrupts blocks in shared pieces but serves clean solo retries is never
//! `Guilty`. Here, when a piece fails its hash, a short digest of every block is kept
//! together with the address that sent it. When the piece later passes, each failed
//! block's digest is compared with the verified data's digest of the same block: a sender
//! whose block differed is proven to have sent bad data. Senders whose blocks matched are
//! cleared (nothing happens to them).
//!
//! This module is pure bookkeeping. The digests are computed on the hasher pool by the
//! torrent actor. The state is bounded: at most [`MAX_PIECES`] remembered pieces (least
//! recently failed is evicted first) with at most [`MAX_ATTEMPTS`] failed attempts each.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;

/// Remembered failed pieces.
pub(crate) const MAX_PIECES: usize = 64;
/// Failed attempts remembered per piece (oldest dropped first).
const MAX_ATTEMPTS: usize = 4;

const NONE: u16 = u16::MAX;

/// Who sent which block of one in-flight piece attempt (blocks are claimed by the first
/// arrival, so there is exactly one sender per block). Addresses are interned per piece.
#[derive(Debug, Default, Clone)]
pub(crate) struct PieceSenders {
    addrs: Vec<SocketAddr>,
    by_block: Vec<u16>,
}

impl PieceSenders {
    pub(crate) fn set(&mut self, block: usize, addr: SocketAddr) {
        if block >= NONE as usize {
            return;
        }
        let idx = match self.addrs.iter().position(|a| *a == addr) {
            Some(i) => i,
            None if self.addrs.len() < NONE as usize => {
                self.addrs.push(addr);
                self.addrs.len() - 1
            }
            None => return,
        };
        if self.by_block.len() <= block {
            self.by_block.resize(block + 1, NONE);
        }
        self.by_block[block] = idx as u16;
    }

    pub(crate) fn get(&self, block: usize) -> Option<SocketAddr> {
        match self.by_block.get(block) {
            Some(&i) if i != NONE => self.addrs.get(i as usize).copied(),
            _ => None,
        }
    }

    fn blocks(&self) -> usize {
        self.by_block.len()
    }
}

#[derive(Debug)]
struct Attempt {
    id: u64,
    senders: PieceSenders,
    /// Per-block digests of what was received (arrives from the hasher pool).
    digests: Option<Vec<u64>>,
}

#[derive(Debug, Default)]
struct Entry {
    attempts: Vec<Attempt>,
    /// Per-block digests of the verified data.
    verified: Option<Vec<u64>>,
}

/// Failed pieces awaiting their verified data.
#[derive(Debug, Default)]
pub(crate) struct SmartBan {
    pieces: HashMap<u32, Entry>,
    /// Least recently failed first.
    order: VecDeque<u32>,
    next_id: u64,
}

impl SmartBan {
    /// Is a failure of `piece` remembered (its verified data is worth digesting)?
    pub(crate) fn tracks(&self, piece: u32) -> bool {
        self.pieces.contains_key(&piece)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.pieces.len()
    }

    /// A completed attempt failed its hash. Returns the attempt id for [`Self::failed_digests`].
    pub(crate) fn failed(&mut self, piece: u32, senders: PieceSenders) -> u64 {
        self.next_id += 1;
        let id = self.next_id;
        if self.pieces.contains_key(&piece) {
            self.order.retain(|p| *p != piece);
        } else {
            while self.pieces.len() >= MAX_PIECES {
                let Some(old) = self.order.pop_front() else {
                    break;
                };
                self.pieces.remove(&old);
            }
        }
        self.order.push_back(piece);
        let e = self.pieces.entry(piece).or_default();
        if e.attempts.len() >= MAX_ATTEMPTS {
            e.attempts.remove(0);
        }
        e.attempts.push(Attempt {
            id,
            senders,
            digests: None,
        });
        id
    }

    /// The digests of a failed attempt are in. Returns the senders proven guilty, if the
    /// verified data is already known.
    pub(crate) fn failed_digests(
        &mut self,
        piece: u32,
        id: u64,
        digests: Vec<u64>,
    ) -> Vec<SocketAddr> {
        if let Some(a) = self
            .pieces
            .get_mut(&piece)
            .and_then(|e| e.attempts.iter_mut().find(|a| a.id == id))
        {
            a.digests = Some(digests);
        }
        self.resolve(piece)
    }

    /// The digests of the verified piece are in. Returns the senders proven guilty by the
    /// attempts whose digests are already known.
    pub(crate) fn verified_digests(&mut self, piece: u32, digests: Vec<u64>) -> Vec<SocketAddr> {
        if let Some(e) = self.pieces.get_mut(&piece) {
            e.verified = Some(digests);
        }
        self.resolve(piece)
    }

    fn resolve(&mut self, piece: u32) -> Vec<SocketAddr> {
        let mut guilty: Vec<SocketAddr> = Vec::new();
        let Some(e) = self.pieces.get_mut(&piece) else {
            return guilty;
        };
        let Some(verified) = e.verified.as_ref() else {
            return guilty;
        };
        e.attempts.retain(|a| {
            let Some(d) = a.digests.as_ref() else {
                return true; // digests still on their way
            };
            for (i, digest) in d.iter().enumerate().take(a.senders.blocks()) {
                if let Some(addr) = a.senders.get(i)
                    && verified.get(i) != Some(digest)
                    && !guilty.contains(&addr)
                {
                    guilty.push(addr);
                }
            }
            false
        });
        if e.attempts.is_empty() {
            self.pieces.remove(&piece);
            self.order.retain(|p| *p != piece);
        }
        guilty
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn a(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    fn senders(v: &[u16]) -> PieceSenders {
        let mut s = PieceSenders::default();
        for (i, p) in v.iter().enumerate() {
            s.set(i, a(*p));
        }
        s
    }

    #[test]
    fn differing_block_is_guilty_matching_is_cleared() {
        let mut sb = SmartBan::default();
        let id = sb.failed(7, senders(&[1, 2, 1, 2]));
        assert!(sb.failed_digests(7, id, vec![10, 99, 12, 13]).is_empty());
        assert!(sb.tracks(7));
        let g = sb.verified_digests(7, vec![10, 11, 12, 13]);
        assert_eq!(g, vec![a(2)]);
        assert!(!sb.tracks(7), "resolved entries are dropped");
    }

    #[test]
    fn verified_before_failed_digests_still_resolves() {
        let mut sb = SmartBan::default();
        let id = sb.failed(1, senders(&[5, 6]));
        assert!(sb.verified_digests(1, vec![1, 2]).is_empty());
        assert!(sb.tracks(1));
        assert_eq!(sb.failed_digests(1, id, vec![1, 9]), vec![a(6)]);
        assert_eq!(sb.len(), 0);
    }

    #[test]
    fn state_is_bounded_lru() {
        let mut sb = SmartBan::default();
        for p in 0..(MAX_PIECES as u32 + 10) {
            sb.failed(p, senders(&[1]));
        }
        assert_eq!(sb.len(), MAX_PIECES);
        assert!(!sb.tracks(0));
        assert!(sb.tracks(MAX_PIECES as u32 + 9));
        // Re-failing a piece refreshes it.
        sb.failed(10, senders(&[1]));
        for p in 1000..1000 + MAX_PIECES as u32 - 1 {
            sb.failed(p, senders(&[1]));
        }
        assert!(sb.tracks(10));
        assert_eq!(sb.len(), MAX_PIECES);
        // Attempts per piece are capped.
        for _ in 0..10 {
            sb.failed(10, senders(&[1]));
        }
        assert!(sb.pieces[&10].attempts.len() <= MAX_ATTEMPTS);
    }

    #[test]
    fn unknown_sender_blocks_are_skipped() {
        let mut sb = SmartBan::default();
        let mut s = PieceSenders::default();
        s.set(1, a(3));
        let id = sb.failed(2, s);
        sb.failed_digests(2, id, vec![0, 5]);
        assert_eq!(sb.verified_digests(2, vec![7, 5]), Vec::<SocketAddr>::new());
    }
}
