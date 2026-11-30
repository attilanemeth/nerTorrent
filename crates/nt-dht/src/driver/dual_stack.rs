use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    net::{IpAddr, SocketAddr},
    time::Instant,
};

use crate::{
    IncomingError, InfoHash, NodeId, StartError,
    bep46::{MutableUpdate, ResolveHistory},
    node::canonical_addr,
};

use super::{Budget, DhtDriver, OneShot, Out, ScrapeEstimates, ScrapeFilters};

mod mutable;

/// Address family used for a DHT lookup and its resulting work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AddressFamily {
    /// The IPv4 DHT.
    V4,
    /// The IPv6 DHT.
    V6,
}

impl From<IpAddr> for AddressFamily {
    fn from(ip: IpAddr) -> Self {
        match ip.to_canonical() {
            IpAddr::V4(_) => Self::V4,
            IpAddr::V6(_) => Self::V6,
        }
    }
}

impl AddressFamily {
    fn other(self) -> Self {
        match self {
            Self::V4 => Self::V6,
            Self::V6 => Self::V4,
        }
    }
}

/// Work produced by the dual-stack driver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DualStackOut {
    /// A datagram, external address hint or result from family-specific tracking.
    Family(AddressFamily, Out),
    /// Newly discovered peers from a merged lookup, grouped by endpoint family.
    Peers {
        /// Torrent key.
        info_hash: InfoHash,
        /// Address family of these endpoints.
        family: AddressFamily,
        /// Endpoints not previously delivered by this lookup.
        peers: Vec<SocketAddr>,
    },
    /// Both participating families finished, including any announce writes.
    LookupDone {
        /// Torrent key.
        info_hash: InfoHash,
        /// Number of unique endpoints delivered across both families.
        peers_found: usize,
    },
    /// All participating families finished the BEP 33 scrape.
    ScrapeDone {
        /// Torrent key.
        info_hash: InfoHash,
        /// Estimates from the bitwise union of the two families' filters.
        estimates: ScrapeEstimates,
        /// The IPv4 traversal's estimates, if it produced usable filters.
        ipv4: ScrapeEstimates,
        /// The IPv6 traversal's estimates, if it produced usable filters.
        ipv6: ScrapeEstimates,
        /// The merged filters used for `estimates`.
        filters: ScrapeFilters,
    },
}

/// The component drivers are in the wrong address-family slots.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("dual-stack DHT requires an IPv4 driver followed by an IPv6 driver")]
pub struct AddressFamilyError;

#[derive(Debug)]
struct MergedLookup {
    pending: [bool; 2],
    peers: BTreeSet<SocketAddr>,
}

#[derive(Debug)]
struct MergedScrape {
    pending: [bool; 2],
    filters: [ScrapeFilters; 2],
}

/// Distinct peers one merged lookup keeps: each family's traversal already stops at
/// [`crate::lookup::MAX_PEERS`], so this only makes the bound explicit for the union.
const MAX_MERGED_PEERS: usize = 2 * crate::lookup::MAX_PEERS;

impl MergedLookup {
    /// Records `peer` and returns true if it is new and the lookup still has room.
    fn admit(&mut self, peer: SocketAddr) -> bool {
        if self.peers.len() >= MAX_MERGED_PEERS {
            return false;
        }
        self.peers.insert(peer)
    }
}

/// A BEP 32 driver with independent IPv4 and IPv6 routing, bootstrap and peer
/// stores. Both families share query admission, write tokens and upload credit.
/// The caller owns both sockets.
#[derive(Debug)]
pub struct DualStackDhtDriver {
    ipv4: DhtDriver,
    ipv6: DhtDriver,
    budget: Budget,
    first: AddressFamily,
    lookups: BTreeMap<InfoHash, MergedLookup>,
    scrapes: BTreeMap<InfoHash, MergedScrape>,
    mutable_history: ResolveHistory,
    mutable_lookups: BTreeMap<NodeId, mutable::MergedResolution>,
    mutable_events: VecDeque<MutableUpdate>,
    wake_at: Option<Instant>,
}

impl DualStackDhtDriver {
    /// Wraps two idle drivers. Use independent startup entropy for their nodes.
    /// Each shared rate limit uses the lower of the two configured limits.
    pub fn new(mut ipv4: DhtDriver, mut ipv6: DhtDriver) -> Result<Self, AddressFamilyError> {
        if !ipv4.dht.is_ipv4() || ipv6.dht.is_ipv4() {
            return Err(AddressFamilyError);
        }
        ipv4.dht.enable_dual_stack(&mut ipv6.dht);
        let budget = Budget::new(
            ipv4.config
                .upload_bytes_per_second
                .min(ipv6.config.upload_bytes_per_second),
        );
        Ok(Self {
            ipv4,
            ipv6,
            budget,
            first: AddressFamily::V4,
            lookups: BTreeMap::new(),
            scrapes: BTreeMap::new(),
            mutable_history: ResolveHistory::default(),
            mutable_lookups: BTreeMap::new(),
            mutable_events: VecDeque::new(),
            wake_at: None,
        })
    }

    /// Inspects one family's ID, routing table or good contacts for resume data.
    pub fn driver(&self, family: AddressFamily) -> &DhtDriver {
        match family {
            AddressFamily::V4 => &self.ipv4,
            AddressFamily::V6 => &self.ipv6,
        }
    }

    /// Starts one merged peer lookup on each family with a usable routing table.
    ///
    /// Peer batches and a single completion arrive through [`Self::poll`].
    /// With no usable table, the next poll reports an empty completion.
    /// If a participating driver is busy, neither traversal starts.
    pub fn start_get_peers(&mut self, hash: InfoHash, now: Instant) -> Result<(), StartError> {
        self.start_lookup(hash, OneShot::GetPeers, now)
    }

    /// Like [`Self::start_get_peers`], with a write phase using the tokens
    /// obtained by each family's traversal. The listen port applies to both
    /// families unless a driver is configured to use its source UDP port.
    pub fn start_announce(
        &mut self,
        hash: InfoHash,
        port: u16,
        now: Instant,
    ) -> Result<(), StartError> {
        if port == 0 {
            return Err(StartError::InvalidPort);
        }
        self.start_lookup(hash, OneShot::Announce(port), now)
    }

    /// Starts a BEP 33 scrape in each family with a usable routing table.
    ///
    /// [`Self::poll`] emits one [`DualStackOut::ScrapeDone`] after all
    /// participating families finish. With no usable table, the next poll
    /// reports absent estimates. If a participating driver is busy, neither
    /// traversal starts.
    pub fn start_scrape(&mut self, hash: InfoHash, now: Instant) -> Result<(), StartError> {
        self.start_lookup(hash, OneShot::Scrape, now)
    }

    fn start_lookup(
        &mut self,
        hash: InfoHash,
        kind: OneShot,
        now: Instant,
    ) -> Result<(), StartError> {
        let limit = self
            .ipv4
            .config
            .max_concurrent_lookups
            .max(self.ipv6.config.max_concurrent_lookups);
        if self.lookups.len() + self.scrapes.len() >= limit
            || self.lookups.contains_key(&hash)
            || self.scrapes.contains_key(&hash)
        {
            return Err(StartError::Busy);
        }
        let drivers = [&mut self.ipv4, &mut self.ipv6];
        let pending = drivers.each_ref().map(|driver| driver.dht.has_route(now));
        // Check both before starting either. Each start changes only its own
        // driver's state and the common announce port has been validated.
        for (driver, usable) in drivers.iter().zip(pending) {
            if usable && !driver.can_start_one_shot(hash, kind, now) {
                return Err(StartError::Busy);
            }
        }
        for (driver, usable) in drivers.into_iter().zip(pending) {
            if usable {
                driver.start_one_shot(hash, kind, now)?;
            }
        }
        match kind {
            OneShot::Scrape => {
                self.scrapes.insert(
                    hash,
                    MergedScrape {
                        pending,
                        filters: Default::default(),
                    },
                );
            }
            OneShot::GetPeers | OneShot::Announce(_) => {
                self.lookups.insert(
                    hash,
                    MergedLookup {
                        pending,
                        peers: BTreeSet::new(),
                    },
                );
            }
        }
        self.wake_at.get_or_insert(now);
        Ok(())
    }

    /// Registers a torrent lookup and optional announce in one family.
    pub fn track(
        &mut self,
        family: AddressFamily,
        hash: InfoHash,
        port: Option<u16>,
        now: Instant,
    ) -> bool {
        self.driver_mut(family).track(hash, port, now)
    }

    /// Updates the announce port for one family.
    pub fn set_port(&mut self, family: AddressFamily, hash: InfoHash, port: Option<u16>) -> bool {
        self.driver_mut(family).set_port(hash, port)
    }

    /// Requests an early lookup in one family.
    pub fn refresh(&mut self, family: AddressFamily, hash: InfoHash, now: Instant) -> bool {
        self.driver_mut(family).refresh(hash, now)
    }

    /// Stops tracking a hash in one family.
    pub fn untrack(&mut self, family: AddressFamily, hash: InfoHash) -> bool {
        self.driver_mut(family).untrack(hash)
    }

    /// Replaces the resolved bootstrap list in one family.
    pub fn set_bootstrap_nodes(
        &mut self,
        family: AddressFamily,
        nodes: impl IntoIterator<Item = SocketAddr>,
        now: Instant,
    ) {
        self.driver_mut(family).set_bootstrap_nodes(nodes, now);
    }

    /// Queues a bounded reachability probe in the candidate's family.
    pub fn add_node(&mut self, addr: SocketAddr, id: Option<NodeId>, now: Instant) -> bool {
        self.driver_mut(addr.ip().into()).add_node(addr, id, now)
    }

    /// Applies a caller-validated BEP 42 address to the matching family.
    pub fn set_external_ip(&mut self, ip: IpAddr, now: Instant) -> bool {
        self.driver_mut(ip.into()).set_external_ip(ip, now)
    }

    /// Feeds a datagram from either socket. Mapped IPv4 sources use the IPv4 driver.
    pub fn handle(
        &mut self,
        bytes: &[u8],
        from: SocketAddr,
        now: Instant,
    ) -> Result<(), IncomingError> {
        let (driver, sibling) = match from.ip().into() {
            AddressFamily::V4 => (&mut self.ipv4, &mut self.ipv6),
            AddressFamily::V6 => (&mut self.ipv6, &mut self.ipv4),
        };
        driver.handle_with_sibling(bytes, from, now, Some(&mut sibling.dht))
    }

    /// Advances both families and drains datagrams and lookup results.
    pub fn poll(&mut self, now: Instant) -> Vec<DualStackOut> {
        self.wake_at = None;
        let mut out = Vec::new();
        let first = self.first;
        for family in [first, first.other()] {
            let driver = match family {
                AddressFamily::V4 => &mut self.ipv4,
                AddressFamily::V6 => &mut self.ipv6,
            };
            let mut on_scrape = |hash, filters| {
                if let Some(scrape) = self.scrapes.get_mut(&hash) {
                    scrape.pending[family as usize] = false;
                    scrape.filters[family as usize] = filters;
                }
            };
            for event in driver
                .poll_with_budget(now, Some(&mut self.budget), &mut on_scrape)
                .0
            {
                if family == first && matches!(event, Out::Send { .. }) {
                    // Give the sibling first use of the next available credit.
                    self.first = first.other();
                }
                self.merge(family, event, &mut out);
            }
            while let Some(result) = self.driver_mut(family).dht.take_driver_mutable_result() {
                self.merge_mutable_result(result);
            }
        }
        self.lookups.retain(|&info_hash, lookup| {
            if lookup.pending.into_iter().any(|pending| pending) {
                return true;
            }
            out.push(DualStackOut::LookupDone {
                info_hash,
                peers_found: lookup.peers.len(),
            });
            false
        });
        for (info_hash, scrape) in self
            .scrapes
            .extract_if(.., |_, scrape| !scrape.pending.contains(&true))
        {
            let [ipv4, ipv6] = scrape.filters;
            let ipv4_estimates = ipv4.estimates();
            let ipv6_estimates = ipv6.estimates();
            let filters = ipv4.union(ipv6);
            out.push(DualStackOut::ScrapeDone {
                info_hash,
                estimates: filters.estimates(),
                ipv4: ipv4_estimates,
                ipv6: ipv6_estimates,
                filters,
            });
        }
        out
    }

    /// Returns the earlier wake-up across both families.
    pub fn next_deadline(&self) -> Option<Instant> {
        self.wake_at
            .into_iter()
            .chain(self.ipv4.next_deadline_with_budget(&self.budget))
            .chain(self.ipv6.next_deadline_with_budget(&self.budget))
            .min()
    }

    fn merge(&mut self, family: AddressFamily, event: Out, out: &mut Vec<DualStackOut>) {
        let hash = match &event {
            Out::Peers { info_hash, .. } | Out::LookupDone { info_hash, .. } => Some(info_hash),
            _ => None,
        };
        let Some(lookup) = hash
            .and_then(|hash| self.lookups.get_mut(hash))
            .filter(|lookup| lookup.pending[family as usize])
        else {
            out.push(DualStackOut::Family(family, event));
            return;
        };
        match event {
            Out::LookupDone { .. } => lookup.pending[family as usize] = false,
            Out::Peers { info_hash, peers } => {
                let mut by_family = [Vec::new(), Vec::new()];
                for peer in peers.into_iter().map(canonical_addr) {
                    if lookup.admit(peer) {
                        by_family[AddressFamily::from(peer.ip()) as usize].push(peer);
                    }
                }
                for (family, peers) in [AddressFamily::V4, AddressFamily::V6]
                    .into_iter()
                    .zip(by_family)
                {
                    if !peers.is_empty() {
                        out.push(DualStackOut::Peers {
                            info_hash,
                            family,
                            peers,
                        });
                    }
                }
            }
            _ => {}
        }
    }

    fn driver_mut(&mut self, family: AddressFamily) -> &mut DhtDriver {
        match family {
            AddressFamily::V4 => &mut self.ipv4,
            AddressFamily::V6 => &mut self.ipv6,
        }
    }
}

#[cfg(test)]
mod merged_cap_tests {
    use std::collections::BTreeSet;
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};

    use super::{MAX_MERGED_PEERS, MergedLookup};

    #[test]
    fn a_merged_lookup_keeps_at_most_the_cap_and_deduplicates() {
        let mut lookup = MergedLookup {
            pending: [true, true],
            peers: BTreeSet::new(),
        };
        let mut admitted = 0;
        for i in 0..(MAX_MERGED_PEERS as u32 * 4) {
            let v4 = SocketAddr::from((Ipv4Addr::from(0x0a00_0000 + i), 6881));
            let v6 = SocketAddr::from((Ipv6Addr::from(0xfd00_u128 << 112 | u128::from(i)), 6881));
            admitted += usize::from(lookup.admit(v4));
            admitted += usize::from(lookup.admit(v6));
            // A repeat is never admitted twice.
            assert!(!lookup.admit(v4));
        }
        assert_eq!(admitted, MAX_MERGED_PEERS);
        assert_eq!(lookup.peers.len(), MAX_MERGED_PEERS);
    }
}
