//! The table of peer addresses a torrent may dial.
//!
//! Bounded per source (ARCHITECTURE §6 peer list): a tracker, the DHT, PEX, the user and
//! incoming peers each get their own budget, so none of them can fill the table and keep
//! the others out. A source over its budget evicts its own dead addresses first, then its
//! stalest ones (in order of last discovery; addresses with a live connection are kept).
//! Addresses due for another attempt wait in a time-ordered heap, so the periodic tick
//! only touches those that are due instead of walking the whole table.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use nt_core::Id20;

use crate::trackers::TrackerId;
use crate::transport::TransportKind;

/// Failed connection attempts before an address is dead: never dialled again, and the
/// first to be evicted.
/// The old policy waited 60 s + 120 s = 180 s before the third failed attempt.
/// Six retries now wait 2 s + 10 s + 30 s + 3 × 60 s = 222 s at the default base.
pub(super) const MAX_CONNECT_FAILS: u32 = 7;

/// Addresses the table holds in all (the sum of the source budgets); the dial queue is held
/// to the same size.
pub(super) const TOTAL_BUDGET: usize = 3000;

/// Where an address was learned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Source {
    Tracker(TrackerId),
    Dht,
    Pex,
    /// Given by the user through `add_peers`.
    Manual,
    /// Given in a magnet link's `x.pe`.
    Magnet,
    /// The listen address (BEP 10 `p`) of a peer that connected to us.
    Incoming,
    /// Local Service Discovery (BEP 14): a peer on the LAN announced the torrent.
    Lsd,
}

const SOURCES: usize = 6;

impl Source {
    fn idx(self) -> usize {
        match self {
            Self::Tracker(_) => 0,
            Self::Dht => 1,
            Self::Pex => 2,
            Self::Manual | Self::Magnet => 3,
            Self::Incoming => 4,
            Self::Lsd => 5,
        }
    }

    /// Addresses this source may hold at once (3000 in all).
    pub(super) const fn budget(self) -> usize {
        match self {
            Self::Tracker(_) | Self::Dht => 750,
            Self::Pex => 500,
            Self::Manual | Self::Magnet => 600,
            Self::Incoming => 300,
            Self::Lsd => 100,
        }
    }

    pub(super) fn is_manual(self) -> bool {
        matches!(self, Self::Manual | Self::Magnet)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Retry {
    Normal(Instant),
    SeedDeferred(Instant),
}

impl Retry {
    fn deadline(self) -> Instant {
        match self {
            Self::Normal(at) | Self::SeedDeferred(at) => at,
        }
    }
}

pub(super) struct AddrInfo {
    pub(super) source: Source,
    /// Preferred swarm for the next dial, with one observed alternative on failure.
    pub(super) swarm_id: Id20,
    alternate_swarm: Option<Id20>,
    // Tracker sightings are independent of the source that owns the address budget.
    // The two masks follow their respective swarm IDs when a retry swaps them.
    trackers: u32,
    alternate_trackers: u32,
    fails: u32,
    retry: Option<Retry>,
    pub(super) active: bool,
    /// The peer did not answer an MSE handshake: connect in plaintext from now on.
    pub(super) plaintext_only: bool,
    /// The transport of the last successful connection to this address (a uTP-only peer
    /// that reached us, or the fallback after a failed first transport).
    pub(super) transport: Option<TransportKind>,
    /// PEX flagged the address as uTP-capable.
    pub(super) utp_hint: bool,
    /// PEX flagged the address as supporting BEP 55 and this connected peer (its key) told us
    /// about it: the relay to ask for an introduction when a direct dial fails.
    pub(super) holepunch_via: Option<u32>,
    /// The peer is (or was last seen as) a seed or an upload-only partial seed: PEX flagged
    /// it so, or its last connection had every piece. A finished torrent has nothing to
    /// give it and does not dial it.
    pub(super) known_seed: bool,
    /// Identifies this entry's position in its source's queues (stale queue items differ).
    seq: u64,
}

impl AddrInfo {
    pub(super) fn retry_at(&self) -> Option<Instant> {
        self.retry.map(Retry::deadline)
    }

    pub(super) fn note_swarm(&mut self, swarm_id: Id20) {
        if swarm_id != self.swarm_id && self.alternate_swarm != Some(swarm_id) {
            self.alternate_swarm = Some(swarm_id);
            self.alternate_trackers = 0;
        }
    }

    fn note_source(&mut self, source: Source, swarm_id: Id20) {
        self.note_swarm(swarm_id);
        if let Source::Tracker(tracker) = source {
            let seen = if swarm_id == self.swarm_id {
                &mut self.trackers
            } else {
                &mut self.alternate_trackers
            };
            *seen |= tracker.mask();
        }
    }

    pub(super) fn supplied_by(&self, tracker: TrackerId, swarm_id: Id20) -> bool {
        (self.swarm_id == swarm_id && self.trackers & tracker.mask() != 0)
            || (self.alternate_swarm == Some(swarm_id)
                && self.alternate_trackers & tracker.mask() != 0)
    }

    fn restrict_to(&mut self, tracker: TrackerId) -> bool {
        self.trackers &= tracker.mask();
        self.alternate_trackers &= tracker.mask();
        if self.trackers == 0 {
            let Some(alternate) = self
                .alternate_swarm
                .filter(|_| self.alternate_trackers != 0)
            else {
                return false;
            };
            self.swarm_id = alternate;
            self.trackers = self.alternate_trackers;
            self.alternate_trackers = 0;
        }
        if self.alternate_trackers == 0 {
            self.alternate_swarm = None;
        }
        self.utp_hint = false;
        self.holepunch_via = None;
        true
    }

    pub(super) fn is_dead(&self) -> bool {
        self.fails >= MAX_CONNECT_FAILS
    }

    /// Failed connection attempts since the last success (read-only for tests).
    #[cfg(test)]
    pub(super) fn fails(&self) -> u32 {
        self.fails
    }

    /// Let a transient failure recover quickly while honouring a shorter configured delay.
    pub(super) fn retry_delay(&self, base: Duration) -> Duration {
        match self.fails {
            1 => base.min(Duration::from_secs(2)),
            2 => base.min(Duration::from_secs(10)),
            3 => base.min(Duration::from_secs(30)),
            _ => base,
        }
    }
}

#[derive(Default)]
struct SourceQueue {
    count: usize,
    /// Entries oldest-discovery first; an item is valid while its `seq` matches the entry's.
    order: VecDeque<(SocketAddr, u64)>,
    /// Entries that turned dead, in that order.
    dead: VecDeque<(SocketAddr, u64)>,
}

/// What [`AddrBook::insert`] did.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Insert {
    /// A new entry.
    New,
    /// Already in the table (its discovery time is refreshed).
    Known,
    /// The source is over its budget and nothing could be evicted.
    Full,
}

#[derive(Default)]
pub(super) struct AddrBook {
    map: HashMap<SocketAddr, AddrInfo>,
    queues: [SourceQueue; SOURCES],
    retries: BinaryHeap<Reverse<(Instant, SocketAddr)>>,
    next_seq: u64,
    dead_count: usize,
}

impl AddrBook {
    /// Distinct retained peer addresses that have not been marked dead.
    pub(super) fn known_count(&self) -> usize {
        self.map.len() - self.dead_count
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.map.len()
    }

    #[cfg(test)]
    pub(super) fn count(&self, source: Source) -> usize {
        self.queues[source.idx()].count
    }

    pub(super) fn get(&self, addr: &SocketAddr) -> Option<&AddrInfo> {
        self.map.get(addr)
    }

    /// Lets every manual peer retry in `swarm_id` too (the torrent just joined a second swarm).
    pub(super) fn add_manual_alternate(&mut self, swarm_id: Id20) {
        for info in self.map.values_mut() {
            if info.source.is_manual() {
                info.note_swarm(swarm_id);
            }
        }
    }

    pub(super) fn get_mut(&mut self, addr: &SocketAddr) -> Option<&mut AddrInfo> {
        self.map.get_mut(addr)
    }

    /// Tracker IDs are scoped to a driver registration.
    pub(super) fn clear_tracker_sightings(&mut self) {
        for info in self.map.values_mut() {
            info.trackers = 0;
            info.alternate_trackers = 0;
        }
    }

    /// Learns an address. A known one keeps its original source but counts as seen again.
    pub(super) fn insert(&mut self, addr: SocketAddr, source: Source, swarm_id: Id20) -> Insert {
        self.next_seq += 1;
        let seq = self.next_seq;
        if let Some(info) = self.map.get_mut(&addr) {
            let src = info.source;
            if !info.is_dead() || matches!(source, Source::Tracker(_)) {
                info.note_source(source, swarm_id);
            }
            if !info.is_dead() {
                info.seq = seq;
                self.queues[src.idx()].order.push_back((addr, seq));
                Self::compact(&self.map, src, &mut self.queues);
            }
            return Insert::Known;
        }
        if self.queues[source.idx()].count >= source.budget() && !self.evict(source) {
            return Insert::Full;
        }
        let mut info = AddrInfo {
            source,
            swarm_id,
            alternate_swarm: None,
            trackers: 0,
            alternate_trackers: 0,
            fails: 0,
            retry: None,
            active: false,
            plaintext_only: false,
            transport: None,
            utp_hint: false,
            holepunch_via: None,
            known_seed: false,
            seq,
        };
        info.note_source(source, swarm_id);
        self.map.insert(addr, info);
        let q = &mut self.queues[source.idx()];
        q.count += 1;
        q.order.push_back((addr, seq));
        Insert::New
    }

    /// Drops the stale items of a source's queue once they outnumber the entries.
    fn compact(map: &HashMap<SocketAddr, AddrInfo>, source: Source, queues: &mut [SourceQueue]) {
        let q = &mut queues[source.idx()];
        if q.order.len() > 2 * source.budget() {
            q.order
                .retain(|(a, s)| map.get(a).is_some_and(|i| i.seq == *s));
        }
        if q.dead.len() > 2 * source.budget() {
            q.dead
                .retain(|(a, s)| map.get(a).is_some_and(|i| i.seq == *s && i.is_dead()));
        }
    }

    /// Frees one slot of `source`: a dead entry, else the stalest one without a connection.
    fn evict(&mut self, source: Source) -> bool {
        let idx = source.idx();
        while let Some((addr, seq)) = self.queues[idx].dead.pop_front() {
            if self
                .map
                .get(&addr)
                .is_some_and(|i| i.seq == seq && i.is_dead() && !i.active)
            {
                self.remove_entry(&addr);
                return true;
            }
        }
        let mut kept = Vec::new();
        let mut freed = false;
        while let Some((addr, seq)) = self.queues[idx].order.pop_front() {
            match self.map.get(&addr) {
                Some(i) if i.seq == seq && i.active => kept.push((addr, seq)),
                Some(i) if i.seq == seq => {
                    self.remove_entry(&addr);
                    freed = true;
                    break;
                }
                _ => {}
            }
        }
        for item in kept.into_iter().rev() {
            self.queues[idx].order.push_front(item);
        }
        freed
    }

    pub(super) fn remove(&mut self, addr: &SocketAddr) -> Option<AddrInfo> {
        let info = self.remove_entry(addr)?;
        Self::compact(&self.map, info.source, &mut self.queues);
        Some(info)
    }

    fn remove_entry(&mut self, addr: &SocketAddr) -> Option<AddrInfo> {
        let info = self.map.remove(addr)?;
        Self::account_removal(&mut self.queues, &mut self.dead_count, &info);
        Some(info)
    }

    fn account_removal(queues: &mut [SourceQueue], dead_count: &mut usize, info: &AddrInfo) {
        queues[info.source.idx()].count -= 1;
        *dead_count -= usize::from(info.is_dead());
    }

    /// Resets the failure count on a successful connection and returns the address record.
    pub(super) fn record_success(&mut self, addr: &SocketAddr) -> Option<&mut AddrInfo> {
        let info = self.map.get_mut(addr)?;
        self.dead_count -= usize::from(info.is_dead());
        info.fails = 0;
        Some(info)
    }

    /// Counts a failed attempt; the address is dead once it has used up its attempts.
    pub(super) fn fail(&mut self, addr: &SocketAddr) {
        if let Some(info) = self.map.get_mut(addr) {
            let was_dead = info.is_dead();
            info.fails = info.fails.saturating_add(1);
            // A hybrid peer that only serves the other swarm is told apart from an unreachable
            // one only by its handshake, and the peer task reports no exit reason to the actor
            // (`PeerEvent::Disconnected` is bare). So every failed attempt flips the swarm: a
            // refused connect wastes at most one extra try per flip, and `MAX_CONNECT_FAILS`
            // still bounds the total. Carrying the reason through would let this flip only
            // on an info hash mismatch.
            if let Some(alternate) = &mut info.alternate_swarm {
                std::mem::swap(&mut info.swarm_id, alternate);
                std::mem::swap(&mut info.trackers, &mut info.alternate_trackers);
            }
            if info.is_dead() && !was_dead {
                Self::bury(&mut self.queues, &mut self.dead_count, *addr, info);
            }
        }
    }

    fn bury(
        queues: &mut [SourceQueue],
        dead_count: &mut usize,
        addr: SocketAddr,
        info: &mut AddrInfo,
    ) {
        *dead_count += 1;
        info.retry = None;
        queues[info.source.idx()].dead.push_back((addr, info.seq));
    }

    /// Makes every address matching `f` dead (a banned IP).
    pub(super) fn kill_matching(&mut self, f: impl Fn(&SocketAddr) -> bool) {
        for (addr, info) in &mut self.map {
            if f(addr) {
                let was_dead = info.is_dead();
                info.fails = MAX_CONNECT_FAILS;
                if !was_dead {
                    Self::bury(&mut self.queues, &mut self.dead_count, *addr, info);
                }
                info.retry = None;
            }
        }
    }

    /// Schedules another attempt at `at`.
    pub(super) fn set_retry(&mut self, addr: &SocketAddr, at: Instant) {
        self.schedule_retry(addr, Retry::Normal(at));
    }

    /// Skips a known seed while the torrent has nothing left to download.
    pub(super) fn defer_seed(&mut self, addr: &SocketAddr, at: Instant) {
        self.schedule_retry(addr, Retry::SeedDeferred(at));
    }

    fn schedule_retry(&mut self, addr: &SocketAddr, retry: Retry) {
        if let Some(info) = self.map.get_mut(addr) {
            info.retry = Some(retry);
            self.retries.push(Reverse((retry.deadline(), *addr)));
        }
    }

    /// Releases the idle seeds skipped while the torrent was finished.
    pub(super) fn take_deferred_seeds(&mut self) -> Vec<SocketAddr> {
        let mut out = Vec::new();
        for (addr, info) in &mut self.map {
            if !info.active && !info.is_dead() && matches!(info.retry, Some(Retry::SeedDeferred(_)))
            {
                info.retry = None;
                out.push(*addr);
            }
        }
        out
    }

    /// Lets a resumed torrent redial idle addresses. Addresses backing off after an
    /// unsuccessful dial keep their retry schedule.
    pub(super) fn take_idle(&mut self) -> Vec<SocketAddr> {
        let mut out = Vec::new();
        for (addr, info) in &mut self.map {
            if !info.active && !info.is_dead() && (info.fails == 0 || info.retry.is_none()) {
                info.retry = None;
                out.push(*addr);
            }
        }
        out
    }

    /// Earliest live retry, leaving it queued for `due`. Superseded, evicted and
    /// busy addresses can leave stale heap heads.
    pub(super) fn retry_deadline(&mut self) -> Option<Instant> {
        while let Some(&Reverse((at, addr))) = self.retries.peek() {
            if let Some(info) = self.map.get_mut(&addr)
                && info.retry_at() == Some(at)
            {
                if !info.active && !info.is_dead() {
                    return Some(at);
                }
                info.retry = None;
            }
            self.retries.pop();
        }
        None
    }

    /// Addresses whose retry time has come (at most those that are idle and alive).
    pub(super) fn due(&mut self, now: Instant) -> Vec<SocketAddr> {
        let mut out = Vec::new();
        while let Some(&Reverse((at, addr))) = self.retries.peek() {
            if at > now {
                break;
            }
            self.retries.pop();
            if let Some(info) = self.map.get_mut(&addr)
                && info.retry_at() == Some(at)
            {
                info.retry = None;
                if !info.active && !info.is_dead() {
                    out.push(addr);
                }
            }
        }
        out
    }

    /// Forgets removed tracker sightings before their source slots can be reused.
    /// Public torrents can still use the addresses they already discovered.
    pub(super) fn retain_tracker_sightings(&mut self, retained: u32) {
        for info in self.map.values_mut() {
            info.trackers &= retained;
            info.alternate_trackers &= retained;
        }
    }

    /// Keeps only addresses and swarm IDs supplied by the selected private tracker.
    pub(super) fn restrict_to_tracker(&mut self, tracker: Option<TrackerId>) {
        self.map.retain(|_, info| {
            if tracker.is_some_and(|id| info.restrict_to(id)) {
                true
            } else {
                Self::account_removal(&mut self.queues, &mut self.dead_count, info);
                false
            }
        });
        // A privacy transition is rare. Discard stale queue entries before they can
        // refer to another sighting of the same address.
        for queue in &mut self.queues {
            queue
                .order
                .retain(|(addr, seq)| self.map.get(addr).is_some_and(|i| i.seq == *seq));
            queue
                .dead
                .retain(|(addr, seq)| self.map.get(addr).is_some_and(|i| i.seq == *seq));
        }
        self.retries.retain(|entry| {
            let (at, addr) = entry.0;
            self.map
                .get(&addr)
                .is_some_and(|i| i.retry_at() == Some(at))
        });
    }
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr};

    use super::super::SEED_RECHECK;
    use super::*;

    const TRACKER: TrackerId = TrackerId::new(0).unwrap();
    const SWARM: Id20 = Id20([1; 20]);

    fn a(n: u32) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::from(0x0a00_0000 + n)), 6881)
    }

    fn assert_known_count(book: &AddrBook, expected: usize) {
        assert_eq!(book.known_count(), expected);
        assert_eq!(
            book.known_count(),
            book.map.values().filter(|info| !info.is_dead()).count()
        );
    }

    #[test]
    fn duplicate_address_keeps_one_slot_and_can_retry_in_the_other_swarm() {
        let mut b = AddrBook::default();
        let alternate = Id20([2; 20]);
        let addr = a(1);
        assert_known_count(&b, 0);
        assert_eq!(b.insert(addr, Source::Tracker(TRACKER), SWARM), Insert::New);
        assert_known_count(&b, 1);
        for tracker in [TRACKER, TrackerId::new(1).unwrap()] {
            assert_eq!(
                b.insert(addr, Source::Tracker(tracker), SWARM),
                Insert::Known
            );
            assert_known_count(&b, 1);
        }
        assert_eq!(b.insert(addr, Source::Dht, alternate), Insert::Known);
        assert_known_count(&b, 1);
        assert_eq!(b.len(), 1);
        assert_eq!(b.get(&addr).unwrap().swarm_id, SWARM);
        b.fail(&addr);
        assert_known_count(&b, 1);
        assert_eq!(b.get(&addr).unwrap().swarm_id, alternate);
        assert_eq!(b.get(&addr).unwrap().source, Source::Tracker(TRACKER));
    }

    #[test]
    fn one_source_cannot_fill_the_table() {
        let mut b = AddrBook::default();
        for n in 0..5000 {
            b.insert(a(n), Source::Tracker(TRACKER), SWARM);
        }
        assert_eq!(
            b.count(Source::Tracker(TRACKER)),
            Source::Tracker(TRACKER).budget()
        );
        // The other sources still learn addresses.
        assert_eq!(b.insert(a(9000), Source::Dht, SWARM), Insert::New);
        assert_eq!(b.insert(a(9001), Source::Pex, SWARM), Insert::New);
        assert_eq!(b.insert(a(9002), Source::Manual, SWARM), Insert::New);
        assert_eq!(b.insert(a(9003), Source::Incoming, SWARM), Insert::New);
        assert!(b.len() <= 3000);
    }

    #[test]
    fn removal_and_failures_keep_the_queues_bounded() {
        let mut b = AddrBook::default();
        for round in 0..20u32 {
            for n in 0..400 {
                let x = a(round * 1000 + n);
                b.insert(x, Source::Pex, SWARM);
                for _ in 0..=MAX_CONNECT_FAILS {
                    b.fail(&x);
                }
                b.remove(&x);
            }
        }
        let q = &b.queues[Source::Pex.idx()];
        assert!(q.order.len() <= 2 * Source::Pex.budget() + 1);
        assert!(q.dead.len() <= 2 * Source::Pex.budget() + 1);
    }

    #[test]
    fn budgets_sum_to_the_table_size() {
        let sum: usize = [
            Source::Tracker(TRACKER),
            Source::Dht,
            Source::Pex,
            Source::Manual,
            Source::Incoming,
            Source::Lsd,
        ]
        .iter()
        .map(|s| s.budget())
        .sum();
        assert_eq!(sum, TOTAL_BUDGET);
    }

    #[test]
    fn stale_entries_make_room_for_new_ones() {
        let mut b = AddrBook::default();
        let cap = Source::Dht.budget() as u32;
        for n in 0..cap {
            b.insert(a(n), Source::Dht, SWARM);
        }
        assert_known_count(&b, cap as usize);
        assert_eq!(b.insert(a(cap), Source::Dht, SWARM), Insert::New);
        assert_known_count(&b, cap as usize);
        assert!(b.get(&a(0)).is_none(), "the stalest address is evicted");
        assert!(b.get(&a(cap)).is_some() && b.get(&a(1)).is_some());
        assert_eq!(b.count(Source::Dht), cap as usize);
    }

    #[test]
    fn rediscovery_keeps_an_address_fresh() {
        let mut b = AddrBook::default();
        let cap = Source::Pex.budget() as u32;
        for n in 0..cap {
            b.insert(a(n), Source::Pex, SWARM);
        }
        assert_eq!(b.insert(a(0), Source::Pex, SWARM), Insert::Known);
        b.insert(a(cap), Source::Pex, SWARM);
        assert!(b.get(&a(0)).is_some(), "seen again: not the stalest");
        assert!(b.get(&a(1)).is_none());
    }

    #[test]
    fn dead_entries_go_before_stale_ones() {
        let mut b = AddrBook::default();
        let cap = Source::Tracker(TRACKER).budget() as u32;
        for n in 0..cap {
            b.insert(a(n), Source::Tracker(TRACKER), SWARM);
        }
        for _ in 0..MAX_CONNECT_FAILS {
            b.fail(&a(7));
        }
        assert!(b.get(&a(7)).unwrap().is_dead());
        assert_known_count(&b, cap as usize - 1);
        b.insert(a(cap), Source::Tracker(TRACKER), SWARM);
        assert_known_count(&b, cap as usize);
        assert!(b.get(&a(7)).is_none(), "the dead address is evicted");
        assert!(b.get(&a(0)).is_some(), "the stalest one stays");
    }

    #[test]
    fn a_dead_address_is_not_revived_by_rediscovery() {
        let mut b = AddrBook::default();
        b.insert(a(1), Source::Tracker(TRACKER), SWARM);
        for _ in 0..MAX_CONNECT_FAILS {
            b.fail(&a(1));
        }
        assert_eq!(
            b.insert(a(1), Source::Tracker(TRACKER), SWARM),
            Insert::Known
        );
        assert!(b.get(&a(1)).unwrap().is_dead());
        assert_known_count(&b, 0);
    }

    #[test]
    fn connection_success_restores_a_dead_address_to_the_known_count() {
        let mut b = AddrBook::default();
        let addr = a(1);
        assert!(b.record_success(&addr).is_none());
        assert_known_count(&b, 0);
        b.insert(addr, Source::Manual, SWARM);
        assert_known_count(&b, 1);
        for failures in 1..=MAX_CONNECT_FAILS + 2 {
            b.fail(&addr);
            assert_known_count(&b, usize::from(failures < MAX_CONNECT_FAILS));
        }
        assert_eq!(b.record_success(&addr).unwrap().fails, 0);
        assert_known_count(&b, 1);
        b.record_success(&addr);
        assert_known_count(&b, 1);
    }

    #[test]
    fn removing_live_and_dead_addresses_accounts_for_each_once() {
        let mut b = AddrBook::default();
        b.insert(a(1), Source::Manual, SWARM);
        b.insert(a(2), Source::Manual, SWARM);
        assert_known_count(&b, 2);
        b.kill_matching(|addr| *addr == a(2));
        assert_known_count(&b, 1);
        assert!(b.remove(&a(2)).unwrap().is_dead());
        assert_known_count(&b, 1);
        assert!(!b.remove(&a(1)).unwrap().is_dead());
        assert_known_count(&b, 0);
        assert!(b.remove(&a(2)).is_none());
        assert_known_count(&b, 0);
    }

    #[test]
    fn failed_dials_keep_their_backoff_across_a_queue_grant() {
        let mut b = AddrBook::default();
        let addr = a(1);
        let base = crate::SessionConfig::default().reconnect_backoff;
        let short_base = Duration::from_millis(100);
        let first_failure = Instant::now();
        let mut now = first_failure;
        b.insert(addr, Source::Tracker(TRACKER), SWARM);
        assert_eq!(b.get(&addr).unwrap().retry_delay(base), base);
        for secs in [2, 10, 30, 60, 60, 60] {
            b.fail(&addr);
            let info = b.get(&addr).unwrap();
            assert!(!info.is_dead());
            let delay = info.retry_delay(base);
            assert_eq!(delay, Duration::from_secs(secs));
            assert_eq!(info.retry_delay(short_base), short_base);
            b.set_retry(&addr, now + delay);
            assert!(b.take_idle().is_empty(), "a queue grant preserves backoff");
            assert!(b.due(now + delay - Duration::from_millis(1)).is_empty());
            now += delay;
            assert_eq!(b.due(now), vec![addr]);
        }
        b.fail(&addr);
        assert!(b.get(&addr).unwrap().is_dead());
        assert!(b.take_idle().is_empty());
        // The old backoff was 60 s × the failed attempt count for the first two failures.
        let old_retry_window = Duration::from_secs(60 + 120);
        assert!(now - first_failure >= old_retry_window);
    }

    #[test]
    fn connected_entries_are_never_evicted() {
        let mut b = AddrBook::default();
        let cap = Source::Incoming.budget() as u32;
        for n in 0..cap {
            b.insert(a(n), Source::Incoming, SWARM);
            b.get_mut(&a(n)).unwrap().active = true;
        }
        assert_known_count(&b, cap as usize);
        assert_eq!(b.insert(a(cap), Source::Incoming, SWARM), Insert::Full);
        assert_known_count(&b, cap as usize);
        b.get_mut(&a(3)).unwrap().active = false;
        assert_known_count(&b, cap as usize);
        assert_eq!(b.insert(a(cap), Source::Incoming, SWARM), Insert::New);
        assert_known_count(&b, cap as usize);
        assert!(b.get(&a(3)).is_none() && b.get(&a(0)).is_some());
    }

    #[test]
    fn retries_come_due_in_time_order() {
        let mut b = AddrBook::default();
        let t0 = Instant::now();
        for n in 0..3 {
            b.insert(a(n), Source::Manual, SWARM);
        }
        assert_known_count(&b, 3);
        b.set_retry(&a(0), t0 + Duration::from_secs(5));
        b.set_retry(&a(1), t0 + Duration::from_secs(1));
        b.set_retry(&a(2), t0 + Duration::from_secs(9));
        assert_known_count(&b, 3);
        assert!(b.due(t0).is_empty());
        assert_eq!(b.due(t0 + Duration::from_secs(5)), vec![a(1), a(0)]);
        assert_known_count(&b, 3);
        assert!(b.get(&a(0)).unwrap().retry_at().is_none());
        // A rescheduled retry supersedes the earlier one; dead and busy addresses are skipped.
        b.set_retry(&a(2), t0 + Duration::from_secs(20));
        assert_known_count(&b, 3);
        assert!(b.due(t0 + Duration::from_secs(10)).is_empty());
        b.get_mut(&a(2)).unwrap().active = true;
        assert_known_count(&b, 3);
        assert!(b.due(t0 + Duration::from_secs(20)).is_empty());
        assert_known_count(&b, 3);
    }

    #[test]
    fn released_seed_leaves_no_live_retry() {
        let mut book = AddrBook::default();
        let deadline = Instant::now() + SEED_RECHECK;
        book.insert(a(0), Source::Manual, SWARM);
        book.defer_seed(&a(0), deadline);
        assert_eq!(book.retry_deadline(), Some(deadline));

        assert_eq!(book.take_deferred_seeds(), [a(0)]);
        assert!(book.get(&a(0)).unwrap().retry_at().is_none());
        assert!(book.retry_deadline().is_none());
        assert!(book.due(deadline).is_empty());

        // The due path may run before the next deadline lookup.
        book.defer_seed(&a(0), deadline);
        assert_eq!(book.take_deferred_seeds(), [a(0)]);
        assert!(book.due(deadline).is_empty());
    }

    #[test]
    fn normal_retry_supersedes_seed_deferral() {
        let mut book = AddrBook::default();
        let t0 = Instant::now();
        let deferred = t0 + SEED_RECHECK;
        let normal = t0 + Duration::from_secs(60);
        book.insert(a(0), Source::Manual, SWARM);
        book.defer_seed(&a(0), deferred);
        book.set_retry(&a(0), normal);

        assert!(book.take_deferred_seeds().is_empty());
        assert_eq!(book.retry_deadline(), Some(normal));
        assert!(book.due(t0).is_empty());
        assert_eq!(book.due(normal), [a(0)]);
        assert!(book.due(deferred).is_empty());
    }

    #[test]
    fn seed_release_skips_busy_and_dead_addresses() {
        let mut book = AddrBook::default();
        let deadline = Instant::now() + SEED_RECHECK;
        let [busy, banned, dead, idle] = [a(0), a(1), a(2), a(3)];
        for addr in [busy, banned, dead, idle] {
            book.insert(addr, Source::Manual, SWARM);
            book.defer_seed(&addr, deadline);
        }
        book.get_mut(&busy).unwrap().active = true;
        book.kill_matching(|addr| *addr == banned);
        for _ in 0..MAX_CONNECT_FAILS {
            book.fail(&dead);
        }
        // Even a retry entry left on a dead address cannot revive it.
        book.defer_seed(&dead, deadline);

        assert_eq!(book.take_deferred_seeds(), [idle]);
        assert_eq!(book.get(&busy).unwrap().retry_at(), Some(deadline));
        assert!(book.get(&banned).unwrap().retry_at().is_none());
        assert!(book.get(&banned).unwrap().is_dead());
        assert!(book.get(&dead).unwrap().is_dead());
        assert!(book.due(deadline).is_empty());
    }

    #[test]
    fn killed_addresses_are_dead_and_not_retried() {
        let mut b = AddrBook::default();
        b.insert(a(1), Source::Tracker(TRACKER), SWARM);
        b.insert(a(2), Source::Tracker(TRACKER), SWARM);
        b.set_retry(&a(1), Instant::now());
        for _ in 0..2 {
            b.kill_matching(|x| *x == a(1));
            assert_known_count(&b, 1);
        }
        assert!(b.get(&a(1)).unwrap().is_dead() && !b.get(&a(2)).unwrap().is_dead());
        assert!(b.due(Instant::now() + Duration::from_secs(1)).is_empty());
    }

    #[test]
    fn private_torrents_keep_only_tracker_sightings_for_the_selected_swarm() {
        let mut b = AddrBook::default();
        let other_swarm = Id20([2; 20]);
        b.insert(a(1), Source::Dht, SWARM);
        b.insert(a(1), Source::Tracker(TRACKER), other_swarm);
        b.insert(a(2), Source::Pex, SWARM);
        b.insert(a(3), Source::Tracker(TrackerId::new(1).unwrap()), SWARM);
        b.insert(a(4), Source::Manual, SWARM);
        b.insert(a(5), Source::Tracker(TRACKER), SWARM);
        b.kill_matching(|addr| [a(4), a(5)].contains(addr));
        assert_known_count(&b, 3);
        b.restrict_to_tracker(Some(TRACKER));
        assert_eq!(b.len(), 2);
        assert!(b.get(&a(5)).unwrap().is_dead());
        assert_known_count(&b, 1);
        let info = b.get(&a(1)).unwrap();
        assert_eq!(info.swarm_id, other_swarm);
        assert!(info.alternate_swarm.is_none());
        b.restrict_to_tracker(None);
        assert_eq!(b.len(), 0);
        assert_known_count(&b, 0);
    }

    #[test]
    fn queues_stay_bounded_under_rediscovery() {
        let mut b = AddrBook::default();
        for _ in 0..50 {
            for n in 0..200 {
                b.insert(a(n), Source::Tracker(TRACKER), SWARM);
            }
        }
        assert!(
            b.queues[Source::Tracker(TRACKER).idx()].order.len()
                <= 2 * Source::Tracker(TRACKER).budget() + 200
        );
    }
}
