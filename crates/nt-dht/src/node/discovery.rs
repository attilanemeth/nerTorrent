use std::{
    collections::VecDeque,
    net::SocketAddr,
    time::{Duration, Instant},
};

use crate::{NodeId, krpc::NodeContact, lookup::LookupConfig, routing::K};

use super::{Dht, Goal, Owner, StartError, canonical_addr};

pub(super) const MAX_BOOTSTRAP_SEEDS: usize = 64;
const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(300);
pub(super) const MAX_QUEUED_PROBES: usize = 256;
const MAX_IN_FLIGHT_PROBES: usize = 16;
const PROBES_PER_SECOND: usize = 8;
const PROBE_WINDOW: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy)]
pub(super) struct Probe {
    pub(super) addr: SocketAddr,
    pub(super) expected_id: Option<NodeId>,
}

#[derive(Debug, Default)]
pub(super) struct Probes {
    queued: VecDeque<Probe>,
    sent: VecDeque<(SocketAddr, Instant)>,
    pub(super) in_flight: usize,
}

impl Probes {
    fn admit(&mut self, probe: Probe, now: Instant, max_queued: usize) -> bool {
        self.expire(now);
        if self.queued.len() >= max_queued
            || self.queued.iter().any(|p| p.addr == probe.addr)
            || self.sent.iter().any(|&(addr, _)| addr == probe.addr)
        {
            return false;
        }
        self.queued.push_back(probe);
        true
    }

    pub(super) fn pop(&mut self, now: Instant) -> Option<Probe> {
        self.expire(now);
        if self.sent.len() >= PROBES_PER_SECOND || self.in_flight >= MAX_IN_FLIGHT_PROBES {
            return None;
        }
        let probe = self.queued.pop_front()?;
        self.sent.push_back((probe.addr, now));
        self.in_flight += 1;
        Some(probe)
    }

    pub(super) fn pending(&self) -> bool {
        self.in_flight != 0 || !self.queued.is_empty()
    }

    fn expire(&mut self, now: Instant) {
        while self
            .sent
            .front()
            .is_some_and(|&(_, at)| now.saturating_duration_since(at) >= PROBE_WINDOW)
        {
            self.sent.pop_front();
        }
    }

    pub(super) fn rate_deadline(&self) -> Option<Instant> {
        if !self.queued.is_empty()
            && self.in_flight < MAX_IN_FLIGHT_PROBES
            && self.sent.len() == PROBES_PER_SECOND
        {
            return self.sent.front()?.1.checked_add(PROBE_WINDOW);
        }
        None
    }
}

#[derive(Debug)]
pub(super) struct Bootstrap {
    seeds: Vec<SocketAddr>,
    operation: Option<u64>,
    retry_at: Option<Instant>,
    backoff: Duration,
    minimum: usize,
}

impl Default for Bootstrap {
    fn default() -> Self {
        Self {
            seeds: Vec::new(),
            operation: None,
            retry_at: None,
            backoff: INITIAL_BACKOFF,
            minimum: K,
        }
    }
}

impl Dht {
    /// Queues a reachability probe for a candidate from PEX, a peer's DHT port
    /// message or a previous session. With a known ID, the reply must match it.
    /// The node only learns the contact after validating a matching reply.
    ///
    /// By default 256 probes can wait, with 16 in flight and eight sends per
    /// second. Returns false for invalid endpoints, duplicates or a full queue.
    pub fn add_node(&mut self, addr: SocketAddr, id: Option<NodeId>, now: Instant) -> bool {
        let addr = canonical_addr(addr);
        if !self.accepts_addr(addr)
            || id.is_some_and(|id| !self.routing.accepts(NodeContact { id, addr }))
            || self
                .transactions
                .values()
                .any(|pending| matches!(pending.owner, Owner::SeedProbe) && pending.to == addr)
        {
            return false;
        }
        self.probes.admit(
            Probe {
                addr,
                expected_id: id,
            },
            now,
            self.limits.queued_probes,
        )
    }

    /// Queues a reachability probe when the endpoint's node ID is unknown.
    pub fn ping(&mut self, addr: SocketAddr, now: Instant) -> bool {
        self.add_node(addr, None, now)
    }

    /// Replaces the resolved routers used by automatic bootstrap. Keeps the
    /// first 64 distinct, usable endpoints in this node's address family.
    /// An active attempt finishes with its original seeds. An empty list
    /// disables future automatic attempts. Drive [`Self::tick`] to start an
    /// attempt when the routing table has too few good contacts.
    pub fn set_bootstrap_nodes(
        &mut self,
        nodes: impl IntoIterator<Item = SocketAddr>,
        now: Instant,
    ) {
        self.replace_bootstrap_nodes(nodes, Some(now));
    }

    pub(crate) fn replace_bootstrap_nodes(
        &mut self,
        nodes: impl IntoIterator<Item = SocketAddr>,
        wake_at: Option<Instant>,
    ) {
        let mut seeds = Vec::new();
        for addr in nodes.into_iter().map(canonical_addr) {
            if self.accepts_addr(addr) && !seeds.contains(&addr) {
                seeds.push(addr);
                if seeds.len() == MAX_BOOTSTRAP_SEEDS {
                    break;
                }
            }
        }
        if self.bootstrap.seeds != seeds {
            self.bootstrap.seeds = seeds;
            self.bootstrap.retry_at = wake_at.filter(|_| !self.bootstrap.seeds.is_empty());
            self.bootstrap.backoff = INITIAL_BACKOFF;
        }
    }

    /// Sets the minimum number of good routing entries for automatic
    /// bootstrap, normalized to at least one. The default is eight.
    pub fn set_bootstrap_min_nodes(&mut self, minimum: usize) {
        self.bootstrap.minimum = minimum.max(1);
        self.bootstrap.retry_at = None;
        self.bootstrap.backoff = INITIAL_BACKOFF;
    }

    /// Sets parallelism, referral branching and timeout for cold-start
    /// discovery. Defaults to eight requests, eight referrals and two seconds.
    /// Changes apply to new traversals. Announce writes use steady-state settings.
    pub fn set_startup_lookup_config(&mut self, config: LookupConfig) {
        self.startup_lookup = config;
    }

    pub(super) fn default_startup_lookup() -> LookupConfig {
        LookupConfig {
            alpha: K,
            branching: K,
            timeout: Duration::from_secs(2),
        }
    }

    pub(super) fn cold(&self, now: Instant) -> bool {
        (!self.bootstrap.seeds.is_empty()
            || self.probes.pending()
            || self.operations.iter().any(|op| op.is_bootstrap()))
            && !self.routing.has_good_nodes(self.bootstrap.minimum, now)
    }

    pub(super) fn peer_seeds(&self) -> VecDeque<SocketAddr> {
        let mut seeds = VecDeque::new();
        for &addr in self
            .bootstrap
            .seeds
            .iter()
            .chain(self.operations.iter().flat_map(|op| op.bootstrap_seeds()))
        {
            if !seeds.contains(&addr) {
                seeds.push_back(addr);
                if seeds.len() == MAX_BOOTSTRAP_SEEDS {
                    break;
                }
            }
        }
        seeds
    }

    pub(crate) fn poll_bootstrap(&mut self, now: Instant) {
        if self.bootstrap.seeds.is_empty()
            || self.bootstrap.operation.is_some()
            || self.bootstrap.retry_at.is_some_and(|at| at > now)
        {
            return;
        }
        if self.routing.has_good_nodes(self.bootstrap.minimum, now) {
            self.bootstrap.backoff = INITIAL_BACKOFF;
            self.bootstrap.retry_at = None;
            return;
        }

        let operation = self.next_operation;
        let seeds = self.bootstrap.seeds.iter().copied().collect();
        self.bootstrap.operation = Some(operation);
        self.bootstrap.retry_at = None;
        if let Err(StartError::Busy) =
            self.start(Goal::Bootstrap { automatic: true }, self.id, now, seeds)
        {
            self.bootstrap.operation = None;
            self.bootstrap.retry_at = now.checked_add(INITIAL_BACKOFF);
        }
    }

    pub(super) fn complete_bootstrap(&mut self, operation: u64, now: Instant) {
        if self.bootstrap.operation != Some(operation) {
            return;
        }
        self.bootstrap.operation = None;
        if self.routing.has_good_nodes(self.bootstrap.minimum, now) {
            self.bootstrap.backoff = INITIAL_BACKOFF;
            self.bootstrap.retry_at = None;
        } else if !self.bootstrap.seeds.is_empty() && self.bootstrap.retry_at.is_none() {
            // A router change may already have made the next attempt due.
            self.bootstrap.retry_at = now.checked_add(self.bootstrap.backoff);
            self.bootstrap.backoff = (self.bootstrap.backoff * 2).min(MAX_BACKOFF);
        }
    }

    pub(crate) fn bootstrap_running(&self) -> bool {
        self.bootstrap.operation.is_some()
    }

    pub(crate) fn discovery_deadline(&self, now: Instant) -> Option<Instant> {
        self.bootstrap
            .retry_at
            .filter(|_| !self.bootstrap_running())
            .into_iter()
            .chain(self.probes.rate_deadline().filter(|&at| at > now))
            .min()
    }

    pub(crate) fn request_deadline(&self) -> Option<Instant> {
        self.transactions
            .values()
            .filter_map(|request| request.sent_at.checked_add(request.timeout))
            .min()
    }
}
