//! Mainline Kademlia routing buckets and contact liveness.

use std::{
    cmp::Reverse,
    collections::{HashSet, hash_map::DefaultHasher},
    hash::BuildHasherDefault,
    net::{IpAddr, SocketAddr},
    time::{Duration, Instant},
};

use nt_core::net::host_key;

use crate::{NodeId, krpc::NodeContact};

/// Maximum number of live entries and cached replacements per bucket.
pub const K: usize = 8;
/// Maximum buckets allowed by the 160-bit ID space.
pub const MAX_BUCKETS: usize = 160;
/// Inactivity after which a contact is questionable or a bucket needs refreshing.
pub const STALE_AFTER: Duration = Duration::from_secs(15 * 60);
const MAX_FAILURES: u8 = 2;
const MAX_SNAPSHOT_NODES: usize = 200;

/// Liveness counts for the primary routing entries, excluding replacements.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct NodeCounts {
    /// Recently responsive entries.
    pub good: usize,
    /// Stale, unverified or once-failed entries.
    pub questionable: usize,
}

/// Liveness classification at a specific instant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeState {
    /// Previously replied, with recent validated activity.
    Good,
    /// Unverified, stale, or has missed one request.
    Questionable,
    /// Has missed multiple requests and can be replaced.
    Bad,
}

/// One contact and its liveness evidence.
#[derive(Debug, Clone, Copy)]
pub struct Entry {
    contact: NodeContact,
    last_seen: Instant,
    has_responded: bool,
    failures: u8,
}

impl Entry {
    /// Returns the node's contact information.
    pub fn contact(&self) -> NodeContact {
        self.contact
    }

    /// Classifies a node by reachability, timeout count and recent traffic.
    pub fn state(&self, now: Instant) -> NodeState {
        if self.failures >= MAX_FAILURES {
            NodeState::Bad
        } else if self.has_responded
            && self.failures == 0
            && now.saturating_duration_since(self.last_seen) < STALE_AFTER
        {
            NodeState::Good
        } else {
            NodeState::Questionable
        }
    }
}

#[derive(Debug)]
struct Bucket {
    entries: Vec<Entry>,
    replacements: Vec<Entry>,
    last_changed: Instant,
}

impl Bucket {
    fn new(now: Instant) -> Self {
        Self {
            entries: Vec::new(),
            replacements: Vec::new(),
            last_changed: now,
        }
    }
}

/// Kademlia table with dynamic buckets. Only the bucket containing our ID splits.
#[derive(Debug)]
pub struct RoutingTable {
    own_id: NodeId,
    enforce_bep42: bool,
    bucket_limit: usize,
    // Each nonfinal bucket contains IDs whose first differing bit has that index.
    // The final bucket contains every ID sharing at least that many prefix bits.
    buckets: Vec<Bucket>,
    // One entry per IPv4 address or IPv6 /64, across all buckets and replacements.
    hosts: HashSet<IpAddr, BuildHasherDefault<DefaultHasher>>,
}

impl RoutingTable {
    /// Creates a routing table covering the full ID space.
    pub fn new(own_id: NodeId, enforce_bep42: bool, now: Instant) -> Self {
        Self::with_bucket_limit(own_id, enforce_bep42, now, MAX_BUCKETS)
    }

    /// Creates a routing table with at most the requested number of buckets, clamped to 1–160.
    pub fn with_bucket_limit(
        own_id: NodeId,
        enforce_bep42: bool,
        now: Instant,
        bucket_limit: usize,
    ) -> Self {
        Self {
            own_id,
            enforce_bep42,
            bucket_limit: bucket_limit.clamp(1, MAX_BUCKETS),
            buckets: vec![Bucket::new(now)],
            hosts: HashSet::default(),
        }
    }

    /// Returns whether a contact is eligible for this table.
    pub fn accepts(&self, contact: NodeContact) -> bool {
        self.own_id != contact.id
            && usable_endpoint(contact.addr)
            && (!self.enforce_bep42 || contact.id.is_valid_for_ip(contact.addr.ip()))
    }

    /// Records an incoming query, which alone does not establish reachability.
    pub fn heard_query(&mut self, contact: NodeContact, now: Instant) {
        self.observe(contact, now, false);
    }

    /// Records a response to a query sent to this contact.
    pub fn heard_response(&mut self, contact: NodeContact, now: Instant) {
        self.observe(contact, now, true);
    }

    /// Records one timed-out query for a matching contact, promoting a replacement if needed.
    pub fn failed_query(&mut self, contact: NodeContact, now: Instant) {
        let index = self.index(contact.id);
        let bucket = &mut self.buckets[index];
        if let Some(position) = bucket.entries.iter().position(|e| e.contact == contact) {
            let entry = &mut bucket.entries[position];
            entry.failures = entry.failures.saturating_add(1);
            if entry.state(now) == NodeState::Bad {
                self.hosts.remove(&host_key(entry.contact.addr.ip()));
                if let Some(replacement) = bucket.replacements.pop() {
                    bucket.entries[position] = replacement;
                } else {
                    bucket.entries.remove(position);
                }
                bucket.last_changed = now;
            }
        } else if let Some(position) = bucket
            .replacements
            .iter()
            .position(|e| e.contact == contact)
        {
            let entry = &mut bucket.replacements[position];
            entry.failures = entry.failures.saturating_add(1);
            if entry.state(now) == NodeState::Bad {
                bucket.replacements.remove(position);
                self.hosts.remove(&host_key(contact.addr.ip()));
            }
        }
    }

    /// Returns up to N non-bad contacts sorted by XOR distance.
    pub fn closest(&self, target: NodeId, limit: usize, now: Instant) -> Vec<NodeContact> {
        self.closest_where(target, limit, |entry| entry.state(now) != NodeState::Bad)
    }

    /// Returns up to N good contacts sorted by XOR distance, for KRPC replies.
    pub fn closest_good(&self, target: NodeId, limit: usize, now: Instant) -> Vec<NodeContact> {
        self.closest_good_where(target, limit, now, |_| true)
    }

    pub(crate) fn closest_good_where(
        &self,
        target: NodeId,
        limit: usize,
        now: Instant,
        include: impl Fn(NodeContact) -> bool,
    ) -> Vec<NodeContact> {
        self.closest_where(target, limit, |entry| {
            entry.state(now) == NodeState::Good && include(entry.contact)
        })
    }

    /// Returns the live entries of each bucket, ordered from furthest to nearest.
    pub fn buckets(&self) -> impl Iterator<Item = &[Entry]> {
        self.buckets.iter().map(|bucket| bucket.entries.as_slice())
    }

    /// Counts good and questionable primary entries at the supplied time.
    pub fn node_counts(&self, now: Instant) -> NodeCounts {
        let mut counts = NodeCounts::default();
        for entry in self.buckets().flatten() {
            match entry.state(now) {
                NodeState::Good => counts.good += 1,
                NodeState::Questionable => counts.questionable += 1,
                NodeState::Bad => {}
            }
        }
        counts
    }

    /// Returns up to 200 good contacts for resume data, nearest to our ID first.
    pub fn good_nodes(&self, now: Instant) -> Vec<(NodeId, SocketAddr)> {
        self.closest_good(self.own_id, MAX_SNAPSHOT_NODES, now)
            .into_iter()
            .map(|contact| (contact.id, contact.addr))
            .collect()
    }

    pub(crate) fn has_good_nodes(&self, minimum: usize, now: Instant) -> bool {
        self.buckets()
            .flatten()
            .filter(|entry| entry.state(now) == NodeState::Good)
            .take(minimum)
            .count()
            == minimum
    }

    pub(crate) fn rekey(&mut self, own_id: NodeId, now: Instant) {
        let mut entries: Vec<_> = std::mem::replace(&mut self.buckets, vec![Bucket::new(now)])
            .into_iter()
            .flat_map(|bucket| bucket.entries.into_iter().chain(bucket.replacements))
            .filter(|entry| entry.state(now) != NodeState::Bad)
            .collect();
        self.own_id = own_id;
        self.hosts.clear();
        let priority = |entry: &Entry| (entry.state(now) == NodeState::Good, entry.last_seen);
        entries.sort_unstable_by_key(|entry| Reverse(priority(entry)));
        for entry in entries {
            if self.accepts(entry.contact) {
                self.insert(entry, now, true);
            }
        }
        for bucket in &mut self.buckets {
            bucket.replacements.sort_unstable_by_key(priority);
        }
    }

    /// Returns the indices of buckets due for a refresh lookup.
    pub fn refresh_due(&self, now: Instant) -> impl Iterator<Item = usize> + '_ {
        self.buckets
            .iter()
            .enumerate()
            .filter_map(move |(index, bucket)| {
                (now.saturating_duration_since(bucket.last_changed) >= STALE_AFTER).then_some(index)
            })
    }

    /// Records a scheduled refresh and maps caller-supplied entropy into the bucket's range.
    pub fn refresh_target(
        &mut self,
        index: usize,
        mut entropy: [u8; 20],
        now: Instant,
    ) -> Option<NodeId> {
        let last = self.buckets.len() - 1;
        self.buckets.get_mut(index)?.last_changed = now;
        let byte = index / 8;
        let bit = 0x80 >> (index % 8);
        let prefix_mask = !(bit | (bit - 1));
        entropy[..byte].copy_from_slice(&self.own_id.0[..byte]);
        entropy[byte] = (entropy[byte] & !prefix_mask) | (self.own_id.0[byte] & prefix_mask);
        if index < last {
            entropy[byte] = (entropy[byte] & !bit) | (!self.own_id.0[byte] & bit);
        }
        Some(NodeId(entropy))
    }

    pub(crate) fn probe_candidates(&self, now: Instant) -> impl Iterator<Item = NodeContact> + '_ {
        self.buckets.iter().filter_map(move |bucket| {
            if bucket.replacements.is_empty() {
                return None;
            }
            bucket
                .entries
                .iter()
                .filter(|entry| entry.state(now) == NodeState::Questionable)
                .min_by_key(|entry| entry.last_seen)
                .map(Entry::contact)
        })
    }

    fn closest_where(
        &self,
        target: NodeId,
        limit: usize,
        include: impl Fn(&Entry) -> bool,
    ) -> Vec<NodeContact> {
        let mut closest = Vec::new();
        if limit == 0 {
            return closest;
        }

        // At each split, the side matching the target bit precedes the other
        // side in XOR order. Visit those buckets before the final bucket, then
        // visit the remaining splits from deepest to shallowest.
        let last = self.buckets.len() - 1;
        let difference = target.distance(self.own_id);
        let matches_target = |bit: usize| difference[bit / 8] & (0x80 >> (bit % 8)) != 0;
        let near_to_far = (0..last)
            .filter(|&bit| matches_target(bit))
            .chain([last])
            .chain((0..last).rev().filter(|&bit| !matches_target(bit)));
        let mut ranked = [None; K];
        for index in near_to_far {
            let entries = self.buckets[index]
                .entries
                .iter()
                .filter(|entry| include(entry));
            let mut len = 0;
            for (slot, entry) in ranked.iter_mut().zip(entries) {
                let contact = entry.contact;
                *slot = Some((target.distance(contact.id), contact));
                len += 1;
            }
            let ranked = &mut ranked[..len];
            ranked.sort_unstable_by_key(|entry| entry.map(|(distance, _)| distance));
            let take = len.min(limit - closest.len());
            closest.reserve(take);
            closest.extend(ranked[..take].iter().flatten().map(|&(_, contact)| contact));
            if closest.len() == limit {
                break;
            }
        }
        closest
    }

    fn index(&self, id: NodeId) -> usize {
        self.own_id
            .common_prefix_len(id)
            .min(self.buckets.len() - 1)
    }

    fn observe(&mut self, contact: NodeContact, now: Instant, responded: bool) {
        if !self.accepts(contact) {
            return;
        }
        let incoming = Entry {
            contact,
            last_seen: now,
            has_responded: responded,
            failures: 0,
        };
        self.insert(incoming, now, false);
    }

    fn insert(&mut self, incoming: Entry, now: Instant, rekeying: bool) {
        let contact = incoming.contact;
        let responded = incoming.has_responded;
        let host = host_key(contact.addr.ip());
        let mut host_occupied = self.hosts.contains(&host);
        loop {
            let index = self.index(contact.id);
            let last = self.buckets.len() - 1;
            let bucket = &mut self.buckets[index];
            if let Some(entry) = bucket
                .entries
                .iter_mut()
                .find(|entry| entry.contact.id == contact.id)
            {
                let old_host = host_key(entry.contact.addr.ip());
                if responded && (old_host == host || !host_occupied) {
                    if old_host != host {
                        self.hosts.remove(&old_host);
                        self.hosts.insert(host);
                    }
                    *entry = incoming;
                    bucket.last_changed = now;
                } else if entry.contact.addr == contact.addr {
                    entry.last_seen = now;
                }
                return;
            }
            // A live endpoint keeps its slot when the same host sends a different ID. Allow
            // verified reachability to replace an unverified entry in this bucket.
            if host_occupied
                && let Some(entry) = bucket
                    .entries
                    .iter_mut()
                    .find(|entry| host_key(entry.contact.addr.ip()) == host)
            {
                if responded && !entry.has_responded {
                    *entry = incoming;
                    bucket.last_changed = now;
                }
                return;
            }
            if let Some(position) = bucket
                .replacements
                .iter()
                .position(|entry| entry.contact.id == contact.id)
            {
                let old_host = host_key(bucket.replacements[position].contact.addr.ip());
                if !responded || (host_occupied && old_host != host) {
                    return;
                }
                bucket.replacements.remove(position);
                self.hosts.remove(&old_host);
                host_occupied = false;
            } else if host_occupied {
                return;
            }
            if bucket.entries.len() < K {
                bucket.entries.push(incoming);
                self.hosts.insert(host);
                bucket.last_changed = now;
                return;
            }
            if !responded {
                return;
            }
            if let Some(entry) = bucket.entries.iter_mut().find(|entry| !entry.has_responded) {
                self.hosts.remove(&host_key(entry.contact.addr.ip()));
                self.hosts.insert(host);
                *entry = incoming;
                bucket.last_changed = now;
                return;
            }
            if index == last && last + 1 < self.bucket_limit {
                self.split_last(now);
            } else {
                if bucket.replacements.len() == K {
                    if rekeying {
                        // Rekey inserts entries in descending liveness order.
                        return;
                    }
                    let evicted = bucket.replacements.remove(0);
                    self.hosts.remove(&host_key(evicted.contact.addr.ip()));
                }
                bucket.replacements.push(incoming);
                self.hosts.insert(host);
                return;
            }
        }
    }

    fn split_last(&mut self, now: Instant) {
        let index = self.buckets.len() - 1;
        let old = &mut self.buckets[index];
        let mut near = Bucket::new(now);
        let own_id = self.own_id;
        for (entries, destination) in [
            (&mut old.entries, &mut near.entries),
            (&mut old.replacements, &mut near.replacements),
        ] {
            let mut i = 0;
            while i < entries.len() {
                if own_id.common_prefix_len(entries[i].contact.id) > index {
                    destination.push(entries.remove(i));
                } else {
                    i += 1;
                }
            }
        }
        old.last_changed = now;
        self.buckets.push(near);
    }
}

pub(crate) fn usable_endpoint(addr: std::net::SocketAddr) -> bool {
    let ip = addr.ip().to_canonical();
    addr.port() != 0
        && !ip.is_unspecified()
        && !ip.is_multicast()
        && ip != std::net::Ipv4Addr::BROADCAST
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn contact(i: u8) -> NodeContact {
        NodeContact {
            id: NodeId([i; 20]),
            addr: ([127, 0, 0, i], 6881).into(),
        }
    }

    #[test]
    fn good_snapshot_is_bounded_and_excludes_stale_or_failed_entries() {
        let now = Instant::now();
        let mut table = RoutingTable::new(NodeId::default(), false, now);
        let mut closest = None;
        for bit in 0..30 {
            for offset in 1..=K {
                let mut id = [0; 20];
                id[bit / 8] = 0x80 >> (bit % 8);
                id[19] = offset as u8;
                let node = NodeContact {
                    id: NodeId(id),
                    addr: ([10, 0, bit as u8, offset as u8], 6881).into(),
                };
                table.heard_response(node, now);
                if offset == 1 {
                    closest = Some(node);
                }
            }
        }
        let Some(closest) = closest else {
            panic!("expected contacts")
        };
        assert_eq!(table.node_counts(now).good, 30 * K);
        let snapshot = table.good_nodes(now);
        assert_eq!(snapshot.len(), 200);
        assert_eq!(snapshot.first(), Some(&(closest.id, closest.addr)));

        table.failed_query(closest, now);
        assert_eq!(table.node_counts(now).questionable, 1);
        assert!(!table.good_nodes(now).contains(&(closest.id, closest.addr)));
        table.failed_query(closest, now);
        assert_eq!(table.node_counts(now).questionable, 0);
        assert_eq!(
            table.node_counts(now + STALE_AFTER).questionable,
            30 * K - 1
        );
        assert!(table.good_nodes(now + STALE_AFTER).is_empty());
    }

    #[test]
    fn rekey_retains_contact_age_and_questionable_state() {
        let now = Instant::now();
        let mut table = RoutingTable::new(NodeId::default(), true, now);
        table.heard_response(contact(1), now);
        table.heard_response(contact(2), now);
        table.failed_query(contact(2), now);
        table.heard_query(contact(3), now);

        let fresh = now + STALE_AFTER - Duration::from_secs(1);
        table.rekey(NodeId([255; 20]), fresh);
        assert_eq!(
            table.node_counts(fresh),
            NodeCounts {
                good: 1,
                questionable: 2
            }
        );
        assert_eq!(table.good_nodes(fresh), [(contact(1).id, contact(1).addr)]);
        assert_eq!(
            table.node_counts(now + STALE_AFTER),
            NodeCounts {
                good: 0,
                questionable: 3
            }
        );
        table.failed_query(contact(2), fresh);
        assert_eq!(table.node_counts(fresh).questionable, 1);
    }

    #[test]
    fn splits_only_own_bucket_and_promotes_a_replacement() {
        let now = Instant::now();
        let mut table = RoutingTable::new(NodeId::default(), true, now);
        for i in 128..=136 {
            table.heard_response(contact(i), now);
        }
        assert_eq!(
            table.buckets().map(<[Entry]>::len).collect::<Vec<_>>(),
            [8, 0]
        );
        assert_eq!(table.buckets[0].replacements.len(), 1);
        let old = now + STALE_AFTER;
        assert_eq!(table.refresh_due(old).collect::<Vec<_>>(), [0, 1]);
        assert_eq!(table.probe_candidates(old).next(), Some(contact(128)));
        table.failed_query(contact(128), old);
        assert_eq!(
            table.buckets[0].entries[0].state(old),
            NodeState::Questionable
        );
        table.failed_query(contact(128), old);
        assert_eq!(table.buckets[0].entries[0].contact(), contact(136));
        assert_eq!(
            table
                .refresh_target(0, [0; 20], old)
                .map(|id| table.index(id)),
            Some(0)
        );
        assert_eq!(table.refresh_due(old).collect::<Vec<_>>(), [1]);
    }

    #[test]
    fn one_contact_per_host_across_buckets_and_replacements() {
        let now = Instant::now();
        let mut table = RoutingTable::new(NodeId::default(), false, now);
        for i in 128..=136 {
            table.heard_response(contact(i), now);
        }
        let same_host = |id, original: NodeContact| NodeContact {
            id: NodeId([id; 20]),
            addr: SocketAddr::new(original.addr.ip(), 7000),
        };
        let near = same_host(1, contact(128));
        let cached_host = same_host(2, contact(136));
        table.heard_response(near, now);
        table.heard_response(cached_host, now);
        assert_eq!(table.buckets[1].entries.len(), 0);

        table.failed_query(contact(128), now);
        table.failed_query(contact(128), now);
        table.heard_response(near, now);
        table.heard_response(cached_host, now);
        assert_eq!(table.closest_good(near.id, K, now)[0], near);
        assert!(
            !table
                .good_nodes(now)
                .contains(&(cached_host.id, cached_host.addr))
        );
    }

    #[test]
    fn ipv6_contacts_share_a_prefix_limit() {
        let now = Instant::now();
        let mut table = RoutingTable::new(NodeId::default(), false, now);
        let a = NodeContact {
            id: NodeId([1; 20]),
            addr: "[fd00:0:0:1::1]:6881".parse().expect("IPv6 endpoint"),
        };
        let b = NodeContact {
            id: NodeId([2; 20]),
            addr: "[fd00:0:0:1::2]:6881".parse().expect("IPv6 endpoint"),
        };
        let c = NodeContact {
            id: NodeId([3; 20]),
            addr: "[fd00:0:0:2::1]:6881".parse().expect("IPv6 endpoint"),
        };
        table.heard_response(a, now);
        table.heard_response(b, now);
        table.heard_response(c, now);
        assert_eq!(table.closest_good(NodeId::default(), K, now), [a, c]);
    }

    #[test]
    fn requires_a_response_before_advertising_and_enforces_bep42() {
        let now = Instant::now();
        let mut table = RoutingTable::new(NodeId::default(), true, now);
        let local = contact(1);
        let stale = now + STALE_AFTER;
        let public = NodeContact {
            addr: ([124, 31, 75, 21], 1).into(),
            ..local
        };
        table.heard_response(public, now);
        assert!(table.closest(local.id, K, now).is_empty());
        table.heard_query(local, now);
        assert!(table.closest_good(local.id, K, now).is_empty());
        table.heard_response(local, now);
        assert_eq!(table.closest_good(local.id, K, now), [local]);
        assert!(table.closest_good(local.id, K, stale).is_empty());
        table.heard_query(local, stale);
        assert_eq!(table.closest_good(local.id, K, stale), [local]);
    }

    proptest! {
        #[test]
        fn routing_invariants(
            own: [u8; 20], target: [u8; 20],
            contacts in proptest::collection::vec((any::<[u8; 20]>(), 0..64u8, 0..4u8), 0..180),
            limit in 0..180usize,
        ) {
            let now = Instant::now();
            let own = NodeId(own);
            let target = NodeId(target);
            let mut table = RoutingTable::new(own, false, now);
            for (index, (id, host, state)) in contacts.into_iter().chain([(own.0, 0, 1)]).enumerate() {
                let c = NodeContact { id: NodeId(id), addr: ([127, 0, 0, host], (index + 1) as u16).into() };
                if state == 0 {
                    table.heard_query(c, now);
                } else {
                    table.heard_response(c, now);
                    for _ in 1..state {
                        table.failed_query(c, now);
                    }
                }
            }
            for entries in table.buckets() {
                prop_assert!(entries.len() <= K);
                prop_assert!(entries.iter().all(|e| e.contact().id != own));
            }
            let mut hosts = HashSet::default();
            for entry in table.buckets.iter().flat_map(|b| b.entries.iter().chain(&b.replacements)) {
                prop_assert!(hosts.insert(host_key(entry.contact.addr.ip())));
            }
            prop_assert_eq!(&hosts, &table.hosts);
            for target in [target, own] {
                let mut expected: Vec<_> = table.buckets().flatten()
                    .filter(|entry| entry.state(now) != NodeState::Bad)
                    .collect();
                expected.sort_unstable_by_key(|entry| target.distance(entry.contact().id));
                let good: Vec<_> = expected.iter()
                    .filter(|entry| entry.state(now) == NodeState::Good)
                    .take(limit).map(|entry| entry.contact()).collect();
                let non_bad: Vec<_> = expected.into_iter().take(limit).map(Entry::contact).collect();
                prop_assert_eq!(table.closest(target, limit, now), non_bad);
                prop_assert_eq!(table.closest_good(target, limit, now), good);
            }
        }
    }
}

#[cfg(test)]
mod limit_tests {
    use super::*;

    #[test]
    fn routing_bucket_limit_bounds_entries_and_replacements() {
        let now = Instant::now();
        let mut table = RoutingTable::with_bucket_limit(NodeId::default(), false, now, 2);
        for i in 1..=u8::try_from(K * 2 + 1).unwrap() {
            table.heard_response(
                NodeContact {
                    id: NodeId([i; 20]),
                    addr: ([192, 0, 2, i], 6881).into(),
                },
                now,
            );
            if usize::from(i) < K {
                assert_eq!(table.buckets.len(), 1);
            }
        }
        assert_eq!(table.buckets.len(), 2);
        let last = table.buckets.last().unwrap();
        assert_eq!(last.entries.len(), K);
        assert_eq!(last.replacements.len(), K);
        assert_eq!(
            last.replacements.first().unwrap().contact.id,
            NodeId([10; 20])
        );
    }
}
