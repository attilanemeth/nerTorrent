//! Session-facing, sans-IO torrent discovery and announcement.
//!
//! Give a driver one idle [`Dht`] per address family. Use [`DualStackDhtDriver`]
//! to drive both families together, exchange BEP 32 referrals and run a merged
//! lookup, announce or scrape. Call [`DhtDriver::poll`] or [`DualStackDhtDriver::poll`]
//! once at startup, then after input or when [`DhtDriver::next_deadline`] is due.
//! Pass nondecreasing timestamps from the same clock and hand off outbound
//! datagrams promptly. The caller resolves bootstrap names and owns UDP I/O.
//!
//! In dual-stack mode, both families debit one upload budget for all sends and
//! share inbound query admission and the node reply queue's byte allowance.
//! The lower configured limit applies to the pair. The IPv4 node's startup
//! secret and clock anchor write-token rotation for both families. Tokens
//! are still bound to the requester's IP, and BEP 44 tokens also bind the target.
//! Peer records stay in their source family. Replies use that family's store
//! and include the sibling's records when the requester explicitly asks for both.

mod dual_stack;
mod external_address;
mod send;

#[cfg(test)]
mod tests;

use std::{
    collections::{BTreeMap, BTreeSet},
    net::{IpAddr, SocketAddr},
    time::{Duration, Instant},
};

use rand::{RngExt, SeedableRng, rngs::SmallRng};

pub use crate::scrape::{ScrapeEstimates, ScrapeFilters};
use crate::{
    Dht, Event, IncomingError, InfoHash, NodeId, StartError,
    lookup::{LookupConfig, LookupKind},
    node::OperationEvent,
    routing::{NodeCounts, RoutingTable},
};
pub use dual_stack::{AddressFamily, AddressFamilyError, DualStackDhtDriver, DualStackOut};
pub use external_address::ExternalAddressVoteConfig;
use external_address::ExternalAddressVotes;
use send::{Budget, Outbox, Packet, QueryTag};

const MIN_PERIOD_SECS: u64 = 13 * 60 + 30;
const MAX_PERIOD_SECS: u64 = 16 * 60 + 30;
const REFRESH_INTERVAL: Duration = Duration::from_secs(60);
const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(1);

/// Session policy for one DHT instance.
#[derive(Debug, Clone)]
pub struct DriverConfig {
    /// Caller-supplied RNG seed used only for announce jitter. Use a different
    /// seed per driver to spread traffic across different nodes.
    pub jitter_seed: u64,
    /// Maximum concurrent torrent lookups, including the write phase of an
    /// announce. Zero pauses torrent lookups. The underlying node has its own
    /// limit for all operations, including bootstrap and maintenance.
    pub max_concurrent_lookups: usize,
    /// Capacity for tracked hashes, including both scheduled and active hashes.
    pub max_tracked_hashes: usize,
    /// Resolved bootstrap endpoints for this driver's address family. The first
    /// 64 distinct endpoints are used, after canonicalizing mapped IPv4 addresses.
    pub bootstrap_nodes: Vec<SocketAddr>,
    /// Re-bootstrap below this number of good routing entries (minimum one).
    pub bootstrap_min_nodes: usize,
    /// Use the source UDP port in all enabled announcements.
    pub implied_port: bool,
    /// Maximum UDP payload bytes emitted in any half-open one-second window.
    /// A probe or reply larger than a positive rate is sent alone and pauses
    /// further sends for its full byte cost, rounded up to whole seconds.
    /// Zero disables sends.
    pub upload_bytes_per_second: usize,
    /// Maximum queued lookup payload bytes. New lookups are shed on overflow.
    /// Probes go straight to the caller, and one blocked reply can wait here
    /// while the node's bounded reply queue applies backpressure.
    pub max_queued_bytes: usize,
    /// Maximum time an unsent lookup can wait in the driver, inclusive.
    /// The wrapped node owns transaction timeouts, which start on dequeue.
    /// Set this below its lookup timeout (two seconds at startup, five in steady state).
    pub max_request_queue_delay: Duration,
}

impl Default for DriverConfig {
    fn default() -> Self {
        Self {
            jitter_seed: 0,
            max_concurrent_lookups: 8,
            max_tracked_hashes: 16_384,
            bootstrap_nodes: Vec::new(),
            bootstrap_min_nodes: 8,
            implied_port: false,
            upload_bytes_per_second: 8_000,
            max_queued_bytes: 8_000,
            max_request_queue_delay: Duration::from_millis(1500),
        }
    }
}

/// Owned work handed to the session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Out {
    /// A datagram charged to the driver's send budget.
    Send {
        /// Datagram destination.
        to: SocketAddr,
        /// Encoded KRPC datagram.
        bytes: Vec<u8>,
    },
    /// Unique peers reported for this lookup, possibly in multiple batches.
    Peers {
        /// Torrent key.
        info_hash: InfoHash,
        /// Deduplicated endpoints.
        peers: Vec<SocketAddr>,
    },
    /// The latest reported external endpoint changed. This is an unverified hint
    /// and its port can be zero for IP-only observations.
    ExternalAddress(SocketAddr),
    /// A torrent lookup finished, including any subsequent announce writes.
    LookupDone {
        /// Torrent key.
        info_hash: InfoHash,
        /// Number of unique peers delivered for this lookup.
        peers_found: usize,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Scheduled {
    at: Instant,
    order: u64,
    hash: InfoHash,
}

#[derive(Debug)]
struct Torrent {
    port: Option<u16>,
    periodic: Option<Instant>,
    refresh: Option<Instant>,
    last_start: Option<Instant>,
    scheduled: Option<Scheduled>,
}

impl Torrent {
    fn due(&self) -> Option<Instant> {
        let next = earliest(self.periodic, self.refresh)?;
        match self.last_start {
            Some(last) => Some(next.max(last.checked_add(REFRESH_INTERVAL)?)),
            None => Some(next),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LookupMode {
    GetPeers,
    GetPeersThenAnnounce,
    AnnouncePending,
    Announce(u16),
    Scrape(u64),
}

#[derive(Debug, Clone, Copy)]
enum OneShot {
    GetPeers,
    Announce(u16),
    Scrape,
}

#[derive(Debug)]
struct Active {
    mode: LookupMode,
    cancelled: bool,
    one_shot: bool,
    peers: BTreeSet<SocketAddr>,
    initial_without_route: bool,
}

/// Owns one DHT node, its torrent schedule and its outgoing traffic budget.
#[derive(Debug)]
pub struct DhtDriver {
    dht: Dht,
    config: DriverConfig,
    rng: SmallRng,
    torrents: BTreeMap<InfoHash, Torrent>,
    scheduled: BTreeSet<Scheduled>,
    next_order: u64,
    active: BTreeMap<InfoHash, Active>,
    lookup_blocked: bool,
    budget: Budget,
    outbox: Outbox,
    observed_addr: Option<SocketAddr>,
    external_address_votes: ExternalAddressVotes,
    last_now: Option<Instant>,
    maintenance_at: Option<Instant>,
    wake_at: Option<Instant>,
}

impl DhtDriver {
    /// Wraps an idle node. Call [`Self::poll`] once to start bootstrap and maintenance.
    pub fn new(dht: Dht, config: DriverConfig) -> Self {
        Self::new_with_external_address_voting(dht, config, ExternalAddressVoteConfig::default())
    }

    /// Wraps an idle node with a custom external-address voting policy.
    pub fn new_with_external_address_voting(
        mut dht: Dht,
        mut config: DriverConfig,
        voting: ExternalAddressVoteConfig,
    ) -> Self {
        if !config.bootstrap_nodes.is_empty() {
            dht.replace_bootstrap_nodes(std::mem::take(&mut config.bootstrap_nodes), None);
        }
        dht.set_bootstrap_min_nodes(config.bootstrap_min_nodes);
        let rng = SmallRng::seed_from_u64(config.jitter_seed);
        let budget = Budget::new(config.upload_bytes_per_second);
        let outbox = Outbox::new(config.max_queued_bytes);
        Self {
            dht,
            config,
            rng,
            torrents: BTreeMap::new(),
            scheduled: BTreeSet::new(),
            next_order: 0,
            active: BTreeMap::new(),
            lookup_blocked: false,
            budget,
            outbox,
            observed_addr: None,
            external_address_votes: ExternalAddressVotes::new(voting),
            last_now: None,
            maintenance_at: None,
            wake_at: None,
        }
    }

    /// Queues a rate-limited candidate probe. See [`Dht::add_node`].
    pub fn add_node(&mut self, addr: SocketAddr, id: Option<NodeId>, now: Instant) -> bool {
        if !self.dht.add_node(addr, id, now) {
            return false;
        }
        self.last_now = Some(now);
        self.wake_at = Some(now);
        true
    }

    /// Queues a rate-limited probe with no expected node ID.
    pub fn ping(&mut self, addr: SocketAddr, now: Instant) -> bool {
        self.add_node(addr, None, now)
    }

    /// Counts good and questionable primary routing entries.
    pub fn node_counts(&self, now: Instant) -> NodeCounts {
        self.dht.node_counts(now)
    }

    /// Returns the routing table for this driver's address family.
    pub fn routing(&self) -> &RoutingTable {
        self.dht.routing()
    }

    /// Copies up to 200 good contacts for resume data.
    pub fn good_nodes(&self, now: Instant) -> Vec<(NodeId, SocketAddr)> {
        self.dht.good_nodes(now)
    }

    /// Replaces the resolved routers used for future bootstrap attempts.
    /// See [`Dht::set_bootstrap_nodes`].
    pub fn set_bootstrap_nodes(
        &mut self,
        nodes: impl IntoIterator<Item = SocketAddr>,
        now: Instant,
    ) {
        self.dht.set_bootstrap_nodes(nodes, now);
        self.last_now = Some(now);
        self.wake_at = Some(now);
    }

    /// Changes fan-out and timeouts for new cold-start traversals.
    /// See [`Dht::set_startup_lookup_config`].
    pub fn set_startup_lookup_config(&mut self, config: LookupConfig) {
        self.dht.set_startup_lookup_config(config);
    }

    /// Returns the current local node ID.
    pub fn id(&self) -> NodeId {
        self.dht.id()
    }

    /// Applies a caller-validated BEP 42 address, keeping tracked hashes and
    /// active work. Datagrams still queued for upload use the new ID.
    /// See [`Dht::set_external_ip`].
    pub fn set_external_ip(&mut self, ip: IpAddr, now: Instant) -> bool {
        if !self.dht.set_external_ip(ip, now) {
            return false;
        }
        self.outbox.rekey(self.dht.id());
        self.last_now = Some(now);
        self.wake_at = Some(now);
        true
    }

    /// Registers a hash for an immediate lookup and then a lookup every 15
    /// minutes with ±10% jitter. Re-registering updates the port without
    /// changing the schedule. A cold node looks for peers during bootstrap and
    /// retains its initial schedule across failed bootstrap attempts.
    /// Returns false if tracking capacity was reached.
    /// A zero port is treated like `None`.
    pub fn track(&mut self, info_hash: InfoHash, port: Option<u16>, now: Instant) -> bool {
        self.last_now = Some(now);
        if self.set_port(info_hash, port) {
            return true;
        }
        if self.torrents.len() >= self.config.max_tracked_hashes {
            return false;
        }
        self.torrents.insert(
            info_hash,
            Torrent {
                port: port.filter(|&port| port != 0),
                periodic: Some(now),
                refresh: None,
                last_start: None,
                scheduled: None,
            },
        );
        self.schedule(info_hash);
        true
    }

    /// Removes the schedule and suppresses unsent queries and results for this
    /// hash. The node finishes already-dispatched transactions before releasing
    /// the slot. Returns whether the hash was tracked.
    pub fn untrack(&mut self, info_hash: InfoHash) -> bool {
        let Some(torrent) = self.torrents.remove(&info_hash) else {
            return false;
        };
        if let Some(scheduled) = torrent.scheduled {
            self.scheduled.remove(&scheduled);
        }
        if let Some(active) = self.active.get_mut(&info_hash)
            && !active.one_shot
        {
            active.cancelled = true;
            self.wake_at = self.last_now;
        }
        true
    }

    /// Updates the port used at the next periodic lookup. When the port
    /// changes, any remaining writes for the old port are suppressed.
    /// Returns whether the hash was tracked. Zero is treated like `None`.
    pub fn set_port(&mut self, info_hash: InfoHash, port: Option<u16>) -> bool {
        let Some(torrent) = self.torrents.get_mut(&info_hash) else {
            return false;
        };
        let port = port.filter(|&port| port != 0);
        if torrent.port != port {
            torrent.port = port;
            if self.active.contains_key(&info_hash) {
                self.wake_at = self.last_now;
            }
        }
        true
    }

    /// Requests an earlier get_peers without moving the periodic announce.
    /// Looks up a hash at most once per minute, measured between lookup starts.
    /// When a refresh and announce coincide, a separate peer traversal precedes
    /// the announce. This adds get_peers traffic because the node only reports
    /// discovered peers from standalone lookups.
    /// Returns false for an untracked hash or when an already scheduled lookup
    /// will satisfy the request.
    pub fn refresh(&mut self, info_hash: InfoHash, now: Instant) -> bool {
        self.last_now = Some(now);
        let Some(torrent) = self.torrents.get_mut(&info_hash) else {
            return false;
        };
        let at = match torrent.last_start {
            Some(last) => {
                let Some(eligible) = last.checked_add(REFRESH_INTERVAL) else {
                    return false;
                };
                eligible.max(now)
            }
            None => now,
        };
        if torrent.refresh.is_some_and(|due| due <= at)
            || (torrent.port.is_none() && torrent.periodic.is_some_and(|due| due <= at))
        {
            return false;
        }
        torrent.refresh = Some(at);
        self.schedule(info_hash);
        true
    }

    /// Feeds one received UDP datagram into the node. On backpressure, poll the
    /// driver before retrying. If the send budget is still exhausted, wait for
    /// the next deadline before polling and retrying.
    pub fn handle(
        &mut self,
        bytes: &[u8],
        from: SocketAddr,
        now: Instant,
    ) -> Result<(), IncomingError> {
        self.handle_with_sibling(bytes, from, now, None)
    }

    fn handle_with_sibling(
        &mut self,
        bytes: &[u8],
        from: SocketAddr,
        now: Instant,
        sibling: Option<&mut Dht>,
    ) -> Result<(), IncomingError> {
        self.last_now = Some(now);
        self.wake_at = Some(now);
        self.dht
            .handle_incoming_with_sibling(from, bytes, now, sibling)
    }

    /// Advances timers, admits due hashes in FIFO order, and drains owned work.
    pub fn poll(&mut self, now: Instant) -> Vec<Out> {
        self.poll_with_external_address_vote(now).0
    }

    /// Like [`Self::poll`], with the newly confirmed public external IP, if any.
    ///
    /// Only matched replies count. During a rolling thirty-minute window the
    /// first public vote per IPv4 /16 or IPv6 /48 counts, up to 64 networks.
    /// Candidates are compared by IP alone. A candidate must uniquely lead and
    /// reach the threshold. Ties or a lost quorum leave the last confirmed IP
    /// in place. Each change is returned once.
    ///
    /// Use this method in place of [`Self::poll`] to receive vote notifications.
    /// The IP can be passed directly to [`Self::set_external_ip`]. With automatic
    /// rekeying enabled, the driver applies it before sending queued datagrams.
    pub fn poll_with_external_address_vote(&mut self, now: Instant) -> (Vec<Out>, Option<IpAddr>) {
        self.poll_with_budget(now, None, &mut |_, _| {})
    }

    fn poll_with_budget(
        &mut self,
        now: Instant,
        budget: Option<&mut Budget>,
        on_scrape: &mut dyn FnMut(InfoHash, ScrapeFilters),
    ) -> (Vec<Out>, Option<IpAddr>) {
        self.last_now = Some(now);
        self.wake_at = None;
        let maintenance_due = self.maintenance_at.is_none_or(|at| at <= now);
        if maintenance_due {
            self.dht.tick(now);
            self.maintenance_at = now.checked_add(MAINTENANCE_INTERVAL);
        } else if self.dht.request_deadline().is_some_and(|at| at <= now) {
            self.dht.expire_requests(now);
        }
        let voted_ip = if maintenance_due || self.dht.has_address_hints() {
            self.external_address_votes
                .poll(now, self.dht.drain_address_hints())
        } else {
            None
        };
        if let Some(ip) = voted_ip
            && self.external_address_votes.auto_rekey()
        {
            self.set_external_ip(ip, now);
        }
        let mut out = Vec::new();
        self.collect_events(now, &mut out, on_scrape);
        self.start_pending_announces(now, &mut out);
        self.dht.poll_bootstrap(now);
        let has_route = self.dht.has_route(now);
        self.lookup_blocked =
            !self.scheduled.is_empty() && !has_route && !self.dht.bootstrap_running();
        if !self.lookup_blocked {
            self.start_due(now, has_route);
        }
        self.transmit(now, budget, &mut out);
        self.collect_events(now, &mut out, on_scrape);
        if let Some(addr) = self.dht.observed_addr()
            && Some(addr) != self.observed_addr
        {
            self.observed_addr = Some(addr);
            out.push(Out::ExternalAddress(addr));
        }
        (out, voted_ip)
    }

    /// Earliest wake-up for scheduled work, budget, or node maintenance. Call
    /// `poll` after input even when the deadline is in the future.
    pub fn next_deadline(&self) -> Option<Instant> {
        self.next_deadline_with_budget(&self.budget)
    }

    fn next_deadline_with_budget(&self, budget: &Budget) -> Option<Instant> {
        let scheduled =
            if !self.lookup_blocked && self.active.len() < self.config.max_concurrent_lookups {
                self.scheduled.first().map(|scheduled| scheduled.at)
            } else {
                None
            };
        [
            self.wake_at,
            self.maintenance_at,
            self.dht.request_deadline(),
            self.last_now
                .and_then(|now| self.dht.discovery_deadline(now)),
            self.last_now.and_then(|now| {
                self.outbox
                    .next_deadline(now, self.config.max_request_queue_delay, budget)
            }),
            scheduled,
        ]
        .into_iter()
        .flatten()
        .min()
    }

    fn can_start_one_shot(&self, hash: InfoHash, kind: OneShot, now: Instant) -> bool {
        self.active.len() < self.config.max_concurrent_lookups
            && !self.active.contains_key(&hash)
            && match kind {
                OneShot::Scrape => self.dht.can_start_scrape(),
                OneShot::GetPeers | OneShot::Announce(_) => self.dht.can_start_peer_lookup(now),
            }
    }

    fn start_one_shot(
        &mut self,
        hash: InfoHash,
        kind: OneShot,
        now: Instant,
    ) -> Result<(), StartError> {
        let mode = match kind {
            OneShot::GetPeers => {
                self.dht.start_get_peers(hash, now)?;
                LookupMode::GetPeers
            }
            OneShot::Announce(port) => {
                self.dht.start_announce(hash, port, now)?;
                LookupMode::Announce(port)
            }
            OneShot::Scrape => LookupMode::Scrape(self.dht.scrape(hash, now)?),
        };
        if let Some(torrent) = self.torrents.get_mut(&hash)
            && let Some(entry) = torrent.scheduled.take()
        {
            self.scheduled.remove(&entry);
        }
        self.active.insert(
            hash,
            Active {
                mode,
                cancelled: false,
                one_shot: true,
                peers: BTreeSet::new(),
                initial_without_route: false,
            },
        );
        Ok(())
    }

    fn schedule(&mut self, hash: InfoHash) {
        let Some(torrent) = self.torrents.get_mut(&hash) else {
            return;
        };
        if self.active.contains_key(&hash) {
            return;
        }
        let due = torrent.due();
        if torrent.scheduled.map(|entry| entry.at) == due {
            return;
        }
        if let Some(old) = torrent.scheduled.take() {
            self.scheduled.remove(&old);
        }
        if let Some(at) = due {
            let entry = Scheduled {
                at,
                order: self.next_order,
                hash,
            };
            self.next_order = self.next_order.wrapping_add(1);
            self.scheduled.insert(entry);
            torrent.scheduled = Some(entry);
        }
    }

    fn start_due(&mut self, now: Instant, has_route: bool) {
        while self.active.len() < self.config.max_concurrent_lookups {
            let Some(entry) = self
                .scheduled
                .first()
                .copied()
                .filter(|entry| entry.at <= now)
            else {
                break;
            };
            let Some(torrent) = self.torrents.get_mut(&entry.hash) else {
                self.scheduled.pop_first();
                continue;
            };
            let periodic = torrent.periodic.is_some_and(|at| at <= now);
            let (mode, result) = match torrent.port.filter(|_| periodic) {
                Some(port) if torrent.refresh.is_none() => (
                    LookupMode::Announce(port),
                    self.dht.start_announce(entry.hash, port, now),
                ),
                announce => (
                    if announce.is_some() {
                        LookupMode::GetPeersThenAnnounce
                    } else {
                        LookupMode::GetPeers
                    },
                    self.dht.start_get_peers(entry.hash, now),
                ),
            };
            if result.is_err() {
                // Only Busy can be returned for these operations and a validated port.
                self.lookup_blocked = true;
                break;
            }

            self.scheduled.pop_first();
            let initial_without_route = torrent.last_start.is_none() && !has_route;
            torrent.scheduled = None;
            torrent.last_start = Some(now);
            torrent.refresh = None;
            if periodic {
                let jittered = self.rng.random_range(MIN_PERIOD_SECS..=MAX_PERIOD_SECS);
                torrent.periodic = now.checked_add(Duration::from_secs(jittered));
            }
            self.active.insert(
                entry.hash,
                Active {
                    mode,
                    cancelled: false,
                    one_shot: false,
                    peers: BTreeSet::new(),
                    initial_without_route,
                },
            );
        }
    }

    fn collect_events(
        &mut self,
        now: Instant,
        out: &mut Vec<Out>,
        on_scrape: &mut dyn FnMut(InfoHash, ScrapeFilters),
    ) {
        while let Some(event) = self.dht.poll_operation_event() {
            match event {
                OperationEvent::Public(Event::PeersFound {
                    info_hash,
                    mut peers,
                }) => {
                    if let Some(active) = self.active.get_mut(&info_hash)
                        && !active.cancelled
                    {
                        peers.retain(|&peer| active.peers.insert(peer));
                        if !peers.is_empty() {
                            out.push(Out::Peers { info_hash, peers });
                        }
                    }
                }
                OperationEvent::Public(Event::LookupDone {
                    target,
                    kind: LookupKind::GetPeers,
                    ..
                }) => {
                    if let Some(active) = self.active.get_mut(&target)
                        && active.mode == LookupMode::GetPeersThenAnnounce
                        && !active.cancelled
                    {
                        active.mode = LookupMode::AnnouncePending;
                        self.wake_at = Some(now);
                    } else {
                        self.finish_lookup(target, now, out);
                    }
                }
                OperationEvent::Public(Event::AnnounceDone {
                    info_hash: target, ..
                }) => self.finish_lookup(target, now, out),
                OperationEvent::ScrapeDone {
                    lookup_id,
                    info_hash,
                    filters,
                } if self
                    .active
                    .get(&info_hash)
                    .is_some_and(|active| active.mode == LookupMode::Scrape(lookup_id)) =>
                {
                    self.active.remove(&info_hash);
                    self.schedule(info_hash);
                    on_scrape(info_hash, filters);
                }
                _ => {}
            }
        }
    }

    fn start_pending_announces(&mut self, now: Instant, out: &mut Vec<Out>) {
        let mut finished = Vec::new();
        for (&hash, active) in &mut self.active {
            if active.mode != LookupMode::AnnouncePending {
                continue;
            }
            let port = self.torrents.get(&hash).and_then(|torrent| torrent.port);
            if let Some(port) = port.filter(|_| !active.cancelled) {
                if self.dht.start_announce(hash, port, now).is_ok() {
                    active.mode = LookupMode::Announce(port);
                } else {
                    // Retry on input or the next maintenance tick.
                    break;
                }
            } else {
                finished.push(hash);
            }
        }
        for hash in finished {
            self.finish_lookup(hash, now, out);
        }
    }

    fn finish_lookup(&mut self, info_hash: InfoHash, now: Instant, out: &mut Vec<Out>) {
        if let Some(active) = self.active.remove(&info_hash) {
            if !active.cancelled
                && active.initial_without_route
                && active.peers.is_empty()
                && !self.dht.has_route(now)
                && let Some(torrent) = self.torrents.get_mut(&info_hash)
            {
                torrent.last_start = None;
                torrent.periodic = Some(now);
            } else if !active.cancelled {
                out.push(Out::LookupDone {
                    info_hash,
                    peers_found: active.peers.len(),
                });
            }
            self.schedule(info_hash);
        }
    }

    fn transmit(&mut self, now: Instant, budget: Option<&mut Budget>, out: &mut Vec<Out>) {
        let budget = budget.unwrap_or(&mut self.budget);
        budget.refill(now);
        let permitted = |tag: QueryTag| {
            let (hash, announce) = match tag {
                QueryTag::Lookup(hash) => (hash, false),
                QueryTag::Announce(hash) => (hash, true),
                QueryTag::Other => return true,
            };
            self.active.get(&hash).is_some_and(|active| {
                !active.cancelled
                    && (!announce
                        || active.one_shot
                        || self.torrents.get(&hash).is_some_and(|torrent| {
                            torrent.port.map(LookupMode::Announce) == Some(active.mode)
                        }))
            })
        };
        let max_delay = self.config.max_request_queue_delay;
        while self.outbox.ready_for_node(now, budget, out) {
            let Some(datagram) = self.dht.poll_transmit(now) else {
                break;
            };
            let packet = Packet::new(datagram, now, self.config.implied_port);
            self.outbox.offer(packet, now, permitted, budget, out);
        }
        self.outbox.flush(now, max_delay, permitted, budget, out);
    }
}

fn earliest(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    a.into_iter().chain(b).min()
}
