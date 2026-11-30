use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    net::{IpAddr, SocketAddr},
    time::{Duration, Instant},
};

use nt_core::net::host_key;
use rand::{RngExt, SeedableRng, rngs::SmallRng};

use crate::{InfoHash, krpc::Sample, scrape::BloomFilter};

pub(super) const MAX_SAMPLES: usize = 20;
const MAX_HASHES_PER_IP: usize = 16;

#[derive(Debug)]
pub(super) struct Peer {
    pub(super) addr: SocketAddr,
    pub(super) seed: bool,
    seen: Instant,
}

#[derive(Debug)]
struct Peers {
    records: Vec<Peer>,
    sample_index: usize,
    expires: Option<Instant>,
}

#[derive(Debug)]
pub(super) struct PeerStore {
    peers: BTreeMap<InfoHash, Peers>,
    hashes: Vec<InfoHash>,
    hash_expiry: BTreeSet<(Instant, InfoHash)>,
    ip_counts: BTreeMap<IpAddr, usize>,
    len: usize,
    per_hash: usize,
    total: usize,
    ttl: Duration,
}

impl PeerStore {
    pub(super) fn new(per_hash: usize, total: usize, ttl: Duration) -> Self {
        Self {
            peers: BTreeMap::new(),
            hashes: Vec::new(),
            hash_expiry: BTreeSet::new(),
            ip_counts: BTreeMap::new(),
            len: 0,
            per_hash,
            total,
            ttl,
        }
    }

    pub(super) fn insert(
        &mut self,
        info_hash: InfoHash,
        addr: SocketAddr,
        seed: bool,
        now: Instant,
    ) -> bool {
        if self.per_hash == 0 || self.total == 0 {
            return false;
        }
        let ip = host_key(addr.ip());
        let at_ip_limit = self.ip_counts.get(&ip) == Some(&MAX_HASHES_PER_IP);
        let peers = match self.peers.entry(info_hash) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) if !at_ip_limit && self.len < self.total => {
                let sample_index = self.hashes.len();
                self.hashes.push(info_hash);
                entry.insert(Peers {
                    records: Vec::new(),
                    sample_index,
                    expires: None,
                })
            }
            Entry::Vacant(_) => return false,
        };
        let records = &mut peers.records;
        let peer = Peer {
            addr,
            seed,
            seen: now,
        };
        if let Some(record) = records
            .iter_mut()
            .find(|peer| host_key(peer.addr.ip()) == ip)
        {
            *record = peer;
        } else {
            if at_ip_limit {
                return false;
            }
            let replace = records
                .iter()
                .position(|peer| now.saturating_duration_since(peer.seen) >= self.ttl)
                .or_else(|| {
                    if records.len() < self.per_hash {
                        return None;
                    }
                    records
                        .iter()
                        .enumerate()
                        .min_by_key(|(_, peer)| peer.seen)
                        .map(|(index, _)| index)
                });
            if let Some(index) = replace {
                Self::forget_ip(&mut self.ip_counts, records[index].addr);
                records[index] = peer;
            } else if self.len < self.total {
                records.push(peer);
                self.len += 1;
            } else {
                return false;
            }
            *self.ip_counts.entry(ip).or_default() += 1;
        }

        let expires = records
            .iter()
            .map(|peer| peer.seen)
            .max()
            .and_then(|seen| seen.checked_add(self.ttl));
        if peers.expires != expires {
            if let Some(at) = peers.expires {
                self.hash_expiry.remove(&(at, info_hash));
            }
            if let Some(at) = expires {
                self.hash_expiry.insert((at, info_hash));
            }
            peers.expires = expires;
        }
        true
    }

    pub(super) fn get(
        &self,
        info_hash: InfoHash,
        now: Instant,
    ) -> impl Iterator<Item = SocketAddr> + '_ {
        self.records(info_hash, now).map(|peer| peer.addr)
    }

    pub(super) fn records(&self, info_hash: InfoHash, now: Instant) -> impl Iterator<Item = &Peer> {
        self.peers
            .get(&info_hash)
            .into_iter()
            .flat_map(|peers| &peers.records)
            .filter(move |peer| now.saturating_duration_since(peer.seen) < self.ttl)
    }

    pub(super) fn expire(&mut self, now: Instant) {
        self.expire_hashes(now);
        for peers in self.peers.values_mut() {
            peers.records.retain(|peer| {
                let live = now.saturating_duration_since(peer.seen) < self.ttl;
                if !live {
                    Self::forget_ip(&mut self.ip_counts, peer.addr);
                    self.len -= 1;
                }
                live
            });
        }
    }

    fn forget_ip(counts: &mut BTreeMap<IpAddr, usize>, peer: SocketAddr) {
        if let Entry::Occupied(mut entry) = counts.entry(host_key(peer.ip())) {
            if *entry.get() == 1 {
                entry.remove();
            } else {
                *entry.get_mut() -= 1;
            }
        }
    }

    fn expire_hashes(&mut self, now: Instant) {
        while let Some(&(at, hash)) = self.hash_expiry.first()
            && (at <= now || self.ttl.is_zero())
        {
            self.hash_expiry.pop_first();
            let peers = self.peers.remove(&hash).expect("indexed hash");
            self.len -= peers.records.len();
            for peer in peers.records {
                Self::forget_ip(&mut self.ip_counts, peer.addr);
            }
            self.hashes.swap_remove(peers.sample_index);
            if let Some(moved) = self.hashes.get(peers.sample_index) {
                self.peers
                    .get_mut(moved)
                    .expect("indexed hash")
                    .sample_index = peers.sample_index;
            }
        }
    }

    pub(super) fn sample(&mut self, now: Instant, seed: [u8; 32], limit: usize) -> Sample {
        // Account for whole hashes that expired since the last maintenance tick.
        self.expire_hashes(now);
        let num = self.hashes.len();
        let count = limit.min(MAX_SAMPLES).min(num);
        let mut sample = Sample {
            interval: 0,
            num,
            samples: Vec::new(),
        };
        if count != 0 {
            // Partial Fisher–Yates, then undo the swaps to preserve the back indexes.
            let mut rng = SmallRng::from_seed(seed);
            let mut swaps = [0; MAX_SAMPLES];
            for (i, swap) in swaps[..count].iter_mut().enumerate() {
                *swap = rng.random_range(i..num);
                self.hashes.swap(i, *swap);
            }
            sample.samples.extend_from_slice(&self.hashes[..count]);
            for (i, &swap) in swaps[..count].iter().enumerate().rev() {
                self.hashes.swap(i, swap);
            }
        }
        sample
    }
}

pub(super) fn scrape_filters<'a>(
    records: impl Iterator<Item = &'a Peer>,
) -> Option<(BloomFilter, BloomFilter)> {
    let mut records = records.peekable();
    records.peek()?;
    let mut seeds = BloomFilter::default();
    let mut peers = BloomFilter::default();
    for peer in records {
        let filter = if peer.seed { &mut seeds } else { &mut peers };
        filter.insert(peer.addr.ip().to_canonical());
    }
    Some((seeds, peers))
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use proptest::prelude::*;

    use super::*;
    use crate::NodeId;

    #[test]
    fn announces_from_one_ipv6_prefix_update_the_same_peer_slot() {
        let now = Instant::now();
        let mut store = PeerStore::new(8, 64, Duration::from_secs(60));
        let hash = NodeId([1; 20]);
        let first = "[fd00:1::1]:6881".parse().expect("IPv6 endpoint");
        let rotated = "[fd00:1::2]:6882".parse().expect("IPv6 endpoint");
        let other = "[fd00:1:0:1::1]:6881".parse().expect("IPv6 endpoint");
        assert!(store.insert(hash, first, false, now));
        assert!(store.insert(hash, other, false, now));
        assert!(store.insert(hash, rotated, true, now));
        assert_eq!(store.get(hash, now).collect::<Vec<_>>(), [rotated, other]);
    }

    #[test]
    fn port_refreshes_share_one_slot_and_ip_quota_is_reclaimed() {
        let now = Instant::now();
        let later = now + Duration::from_secs(1);
        let ttl = Duration::from_secs(30);
        let mut store = PeerStore::new(2, 32, ttl);
        let hash = |n| NodeId([n; 20]);
        let first = ([192, 0, 2, 1], 1).into();
        let updated = ([192, 0, 2, 1], 2).into();
        let other = ([192, 0, 2, 2], 1).into();

        for n in 0..MAX_HASHES_PER_IP as u8 {
            assert!(store.insert(hash(n), first, false, now));
        }
        assert!(store.insert(hash(1), other, false, later));
        assert!(store.insert(hash(0), other, false, now));
        for port in 2..=100 {
            assert!(store.insert(hash(0), ([192, 0, 2, 1], port).into(), false, now));
        }
        assert!(store.insert(hash(0), updated, false, later));
        assert_eq!(
            store.get(hash(0), later).collect::<Vec<_>>(),
            [updated, other]
        );
        assert!(!store.insert(hash(100), updated, false, later));
        let mapped = (Ipv4Addr::new(192, 0, 2, 1).to_ipv6_mapped(), 3).into();
        assert!(!store.insert(hash(100), mapped, false, later));
        assert_eq!(store.sample(later, [0; 32], 0).num, MAX_HASHES_PER_IP);

        // Whole-hash expiry during sampling and partial expiry during maintenance
        // must both release quota, while the refreshed record stays live.
        let expired = now + ttl;
        assert_eq!(store.sample(expired, [0; 32], 0).num, 2);
        assert_eq!(store.ip_counts.get(&first.ip()), Some(&2));
        store.expire(expired);
        assert_eq!(store.ip_counts.get(&first.ip()), Some(&1));
        assert_eq!(store.get(hash(0), expired).collect::<Vec<_>>(), [updated]);
        assert!(store.insert(hash(100), updated, false, expired));
    }

    #[test]
    fn ip_at_quota_cannot_evict_another_ip_but_can_reuse_an_evicted_slot() {
        let now = Instant::now();
        let mut store = PeerStore::new(1, 32, Duration::from_secs(30));
        let first = ([192, 0, 2, 1], 1).into();
        let other = ([192, 0, 2, 2], 1).into();
        for n in 0..MAX_HASHES_PER_IP as u8 {
            assert!(store.insert(NodeId([n; 20]), first, false, now));
        }
        let new_hash = NodeId([100; 20]);
        assert!(store.insert(new_hash, other, false, now));
        assert!(!store.insert(new_hash, first, false, now));
        assert_eq!(store.get(new_hash, now).collect::<Vec<_>>(), [other]);
        assert!(store.insert(NodeId([0; 20]), other, false, now));
        assert!(store.insert(new_hash, first, false, now));
    }

    proptest! {
        #[test]
        fn peer_index_stays_bounded_and_matches_records(
            operations in prop::collection::vec((0..8u8, 0..32u8, 0..4u8, any::<u16>()), 0..250),
        ) {
            let ttl = Duration::from_secs(120);
            let mut store = PeerStore::new(2, 48, ttl);
            let mut now = Instant::now();
            for (action, hash, host, port) in operations {
                now += Duration::from_secs(1);
                match action {
                    0 => store.expire(now),
                    1 => { store.sample(now, [0; 32], 2); }
                    _ => {
                        store.insert(NodeId([hash; 20]), ([192, 0, 2, host], port).into(), false, now);
                    }
                }

                let mut counts = BTreeMap::new();
                for peers in store.peers.values() {
                    let mut unique = BTreeSet::new();
                    for peer in &peers.records {
                        prop_assert!(unique.insert(peer.addr.ip()));
                        *counts.entry(peer.addr.ip()).or_insert(0) += 1;
                    }
                    prop_assert!(!unique.is_empty());
                    prop_assert!(unique.len() <= store.per_hash);
                }
                prop_assert!(counts.values().all(|&count| count <= MAX_HASHES_PER_IP));
                prop_assert_eq!(counts.values().sum::<usize>(), store.len);
                prop_assert!(store.len <= store.total);
                prop_assert_eq!(&counts, &store.ip_counts);
            }
        }
    }

    #[test]
    fn bounds_records_and_expires_old_announces() {
        let now = Instant::now();
        let ttl = Duration::from_secs(30);
        let mut store = PeerStore::new(1, 2, ttl);
        let a = NodeId([1; 20]);
        let b = NodeId([2; 20]);
        let c = NodeId([3; 20]);
        let first = ([127, 0, 0, 1], 11).into();
        let second = ([127, 0, 0, 1], 12).into();
        assert!(store.insert(a, first, false, now));
        assert!(store.insert(a, second, false, now));
        assert!(store.insert(b, first, false, now));
        assert!(!store.insert(c, first, false, now));
        assert_eq!(store.get(a, now).collect::<Vec<_>>(), [second]);
        assert!(store.insert(b, first, false, now + Duration::from_secs(1)));
        store.expire(now + ttl);
        assert!(store.get(a, now + ttl).next().is_none());
        assert_eq!(store.get(b, now + ttl).collect::<Vec<_>>(), [first]);
        assert!(store.insert(c, second, false, now + ttl));
    }

    #[test]
    fn sample_count_tracks_expiry_and_reinsertion_without_a_tick() {
        let now = Instant::now();
        let later = now + Duration::from_secs(5);
        let ttl = Duration::from_secs(30);
        let mut store = PeerStore::new(2, 3, ttl);
        let a = NodeId([1; 20]);
        let b = NodeId([2; 20]);
        let c = NodeId([3; 20]);
        let first = ([127, 0, 0, 1], 11).into();
        let second = ([127, 0, 0, 1], 12).into();
        assert!(store.insert(a, first, false, now));
        assert!(store.insert(b, first, false, now));
        assert!(store.insert(b, second, false, later));
        assert_eq!(store.sample(now, [0; 32], 2).samples.len(), 2);

        let expired = now + ttl;
        let count_only = store.sample(expired, [0; 32], 0);
        assert_eq!(count_only.num, 1);
        assert!(count_only.samples.is_empty());
        assert_eq!(store.sample(expired, [0; 32], 2).samples, [b]);

        assert!(store.insert(c, first, false, expired));
        let remaining = store.sample(later + ttl, [1; 32], 2);
        assert_eq!(remaining.num, 1);
        assert_eq!(remaining.samples, [c]);
    }
}
