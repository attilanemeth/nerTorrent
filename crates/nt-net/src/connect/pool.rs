use std::cmp::Reverse;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::time::Instant;

use super::types::LocalAddresses;
use super::{Config, PeerFlags, Source, Sources};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PeerState {
    Ready,
    Reserved,
    Active,
    // None if the platform cannot represent the retry instant.
    Cooling { at: Option<Instant>, reserved: bool },
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Peer {
    pub flags: PeerFlags,
    pub sources: Sources,
    pub failures: u32,
    source_rank: u8,
    priority: u32,
    state: PeerState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Rank {
    priority: Reverse<u32>,
    failures: u32,
    source: Reverse<u8>,
    addr: SocketAddr,
}

impl Peer {
    fn rank(self, addr: SocketAddr) -> Rank {
        Rank {
            priority: Reverse(self.priority),
            failures: self.failures,
            source: Reverse(self.source_rank),
            addr,
        }
    }
}

pub(super) enum Admission {
    Rejected,
    Updated,
    Inserted { evicted: Option<SocketAddr> },
}

/// One record per retained address. The dial and retry indexes only contain
/// unreserved peers. Admission ranks all idle records independently of reservations.
#[derive(Debug, Default)]
pub(super) struct PeerPool {
    peers: HashMap<SocketAddr, Peer>,
    ready: BTreeSet<Rank>,
    evictable: BTreeSet<Rank>,
    retries: BTreeSet<(Instant, SocketAddr)>,
    banned: HashSet<SocketAddr>,
    ban_order: VecDeque<SocketAddr>,
}

impl PeerPool {
    pub fn len(&self) -> usize {
        self.peers.len()
    }

    pub fn banned_len(&self) -> usize {
        self.banned.len()
    }

    pub fn is_banned(&self, addr: SocketAddr) -> bool {
        self.banned.contains(&addr)
    }

    pub fn get(&self, addr: SocketAddr) -> Option<Peer> {
        self.peers.get(&addr).copied()
    }

    pub fn add(
        &mut self,
        (addr, source, flags): (SocketAddr, Source, PeerFlags),
        config: &Config,
        addresses: LocalAddresses,
        state: PeerState,
        limit: usize,
    ) -> Admission {
        let source_rank = config.source_ranks.score(source);
        if self.update(addr, |peer| {
            peer.sources.insert(source);
            peer.flags.insert(flags);
            peer.source_rank = peer.source_rank.max(source_rank);
        }) {
            return Admission::Updated;
        }
        if limit == 0 || self.is_banned(addr) {
            return Admission::Rejected;
        }

        let peer = Peer {
            flags,
            sources: Sources::from_source(source),
            failures: 0,
            source_rank,
            priority: addresses.priority(addr),
            state,
        };
        let rank = peer.rank(addr);

        let evicted = if self.peers.len() >= limit {
            let Some(worst) = self.evictable.last() else {
                return Admission::Rejected;
            };
            if rank >= *worst {
                return Admission::Rejected;
            }
            let evicted = worst.addr;
            self.remove(evicted);
            Some(evicted)
        } else {
            None
        };
        self.peers.insert(addr, peer);
        self.index(addr, peer);
        Admission::Inserted { evicted }
    }

    pub fn reprioritize(&mut self, addresses: LocalAddresses) {
        self.ready.clear();
        self.evictable.clear();
        for (&addr, peer) in &mut self.peers {
            peer.priority = addresses.priority(addr);
            let rank = peer.rank(addr);
            if peer.state == PeerState::Ready {
                self.ready.insert(rank);
            }
            if peer.state != PeerState::Active {
                self.evictable.insert(rank);
            }
        }
    }

    pub fn promote_due(&mut self, now: Instant) {
        while let Some(&(at, addr)) = self.retries.first()
            && at <= now
        {
            self.retries.pop_first();
            if let Some(peer) = self.peers.get_mut(&addr) {
                peer.state = PeerState::Ready;
                self.ready.insert(peer.rank(addr));
            }
        }
    }

    pub fn best_ready(&self) -> Option<SocketAddr> {
        self.ready.first().map(|rank| rank.addr)
    }

    pub fn worst_idle(&self) -> Option<SocketAddr> {
        self.evictable.last().map(|rank| rank.addr)
    }

    pub fn next_retry(&self) -> Option<Instant> {
        self.retries.first().map(|&(at, _)| at)
    }

    pub fn set_reserved(&mut self, addr: SocketAddr, reserved: bool) {
        let Some(peer) = self.peers.get_mut(&addr) else {
            return;
        };
        match peer.state {
            PeerState::Ready if reserved => {
                self.ready.remove(&peer.rank(addr));
                peer.state = PeerState::Reserved;
            }
            PeerState::Reserved if !reserved => {
                self.ready.insert(peer.rank(addr));
                peer.state = PeerState::Ready;
            }
            PeerState::Cooling { at, .. } => {
                if let Some(at) = at {
                    if reserved {
                        self.retries.remove(&(at, addr));
                    } else {
                        self.retries.insert((at, addr));
                    }
                }
                peer.state = PeerState::Cooling { at, reserved };
            }
            _ => {}
        }
    }

    pub fn set_state(&mut self, addr: SocketAddr, state: PeerState) {
        self.update(addr, |peer| peer.state = state);
    }

    pub fn reset_failures(&mut self, addr: SocketAddr) {
        self.update(addr, |peer| peer.failures = 0);
    }

    pub fn defer(&mut self, addr: SocketAddr, failures: u32, at: Option<Instant>) {
        self.update(addr, |peer| {
            peer.failures = failures;
            peer.state = PeerState::Cooling {
                at,
                reserved: false,
            };
        });
    }

    pub fn ban(&mut self, addr: SocketAddr, limit: NonZeroUsize) -> bool {
        if self.is_banned(addr) {
            return false;
        }
        self.remove(addr);
        if self.banned.len() == limit.get()
            && let Some(oldest) = self.ban_order.pop_front()
        {
            self.banned.remove(&oldest);
        }
        self.banned.insert(addr);
        self.ban_order.push_back(addr);
        true
    }

    pub fn unban(&mut self, addr: SocketAddr) -> bool {
        if !self.banned.remove(&addr) {
            return false;
        }
        self.ban_order.retain(|banned| *banned != addr);
        true
    }

    fn update(&mut self, addr: SocketAddr, edit: impl FnOnce(&mut Peer)) -> bool {
        let Some(peer) = self.peers.get_mut(&addr) else {
            return false;
        };
        let old = *peer;
        edit(peer);
        let new = *peer;
        if old.state != new.state
            || (new.state != PeerState::Active && old.rank(addr) != new.rank(addr))
        {
            self.unindex(addr, old);
            self.index(addr, new);
        }
        true
    }

    pub fn remove(&mut self, addr: SocketAddr) -> bool {
        if let Some(peer) = self.peers.remove(&addr) {
            self.unindex(addr, peer);
            return true;
        }
        false
    }

    pub fn addresses(&self) -> impl Iterator<Item = SocketAddr> {
        self.peers.keys().copied()
    }

    fn index(&mut self, addr: SocketAddr, peer: Peer) {
        if peer.state == PeerState::Ready {
            self.ready.insert(peer.rank(addr));
        }
        if peer.state != PeerState::Active {
            self.evictable.insert(peer.rank(addr));
        }
        if let PeerState::Cooling {
            at: Some(at),
            reserved: false,
        } = peer.state
        {
            self.retries.insert((at, addr));
        }
    }

    fn unindex(&mut self, addr: SocketAddr, peer: Peer) {
        if peer.state == PeerState::Ready {
            self.ready.remove(&peer.rank(addr));
        }
        if peer.state != PeerState::Active {
            self.evictable.remove(&peer.rank(addr));
        }
        if let PeerState::Cooling {
            at: Some(at),
            reserved: false,
        } = peer.state
        {
            self.retries.remove(&(at, addr));
        }
    }
}
