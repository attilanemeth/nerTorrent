//! One Mainline DHT node and its sans-IO driver API.

mod discovery;
mod items;
mod limit;
mod mutable;
mod operation;
mod peers;
mod query;

use std::{
    collections::{HashMap, VecDeque},
    hash::{BuildHasherDefault, DefaultHasher},
    net::{IpAddr, SocketAddr},
    time::{Duration, Instant},
};

use crate::{
    InfoHash, Item, ItemError, NodeId,
    bep46::ResolveHistory,
    item::{mutable_target, validate_salt, validate_seq},
    krpc::{self, Body, DecodeError, Message, NodeContact, Query, Response, Sample, Want},
    lookup::{self, Lookup, LookupConfig, LookupKind, TransactionId},
    routing::{K, NodeCounts, NodeState, RoutingTable, usable_endpoint},
    scrape::{ScrapeEstimates, ScrapeFilters},
    token::TokenManager,
};

use self::{
    discovery::{Bootstrap, MAX_BOOTSTRAP_SEEDS, Probes},
    items::ItemStore,
    limit::ReplyLimiter,
    operation::{Goal, Operation, RequestKind},
    peers::PeerStore,
};

pub use limit::{QueryRates, REPLIES_PER_SECOND, REPLY_BURST};

const MAX_OPERATIONS: usize = 32;
const MAX_TRANSACTIONS: usize = 128;
pub(crate) const MAX_EVENT_SLOTS: usize = 64;
const MAX_ADDRESS_HINTS: usize = 16;

/// Settings for a single address-family DHT node.
#[derive(Debug, Clone, Copy)]
pub struct Config {
    /// Lookup parallelism, branching and transaction timeout.
    pub lookup: LookupConfig,
    /// Enforce BEP 42 when accepting routing entries and lookup responses.
    pub enforce_bep42: bool,
    /// Run as a BEP 43 read-only node.
    pub read_only: bool,
    /// Client tag and version, if available.
    pub version: Option<[u8; 4]>,
    /// Maximum peer records under a single info hash, with at most one per IP.
    pub peers_per_hash: usize,
    /// Maximum peer records across all info hashes. Each IP can occupy at most 16
    /// slots across those hashes. Expired records release slots at maintenance.
    pub peers_total: usize,
    /// Lifetime of an announced peer record after its last announce.
    pub peer_ttl: Duration,
    /// Maximum number of BEP 44 items stored locally.
    pub items_total: usize,
    /// Maximum combined bytes of BEP 44 keys, values and mutable fields.
    pub item_bytes_total: usize,
    /// Lifetime of a BEP 44 item, measured from its last successful put or refresh.
    pub item_ttl: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            lookup: LookupConfig::default(),
            // Off by default like libtorrent (`dht_enforce_node_id`): many live nodes
            // still use non-BEP 42 IDs, and rejecting them shrinks the routing table.
            enforce_bep42: false,
            read_only: false,
            version: None,
            peers_per_hash: 64,
            peers_total: 4096,
            peer_ttl: Duration::from_secs(30 * 60),
            items_total: 1024,
            item_bytes_total: 1024 * 1024,
            item_ttl: Duration::from_secs(2 * 60 * 60),
        }
    }
}

/// Additional network work budgets for a single address-family DHT.
#[derive(Debug, Clone, Copy)]
pub struct DhtLimits {
    /// Maximum pending wire transactions, including probes. Default: 128.
    pub pending_transactions: usize,
    /// Maximum routing buckets. Default: 160. Clamped to 1–160.
    pub routing_buckets: usize,
    /// Maximum waiting candidate probes. Default: 256. Each probe has fixed size.
    pub queued_probes: usize,
    /// Maximum samples retained from one remote reply, capped at the codec maximum.
    pub received_samples: usize,
    /// Maximum samples returned in one reply. Default: 20, also subject to the datagram budget.
    pub reply_samples: usize,
    /// Query admission by source IP and across all sources.
    pub query_rates: QueryRates,
}

impl Default for DhtLimits {
    fn default() -> Self {
        Self {
            pending_transactions: MAX_TRANSACTIONS,
            routing_buckets: crate::routing::MAX_BUCKETS,
            queued_probes: discovery::MAX_QUEUED_PROBES,
            received_samples: krpc::MAX_SAMPLE_HASHES,
            reply_samples: peers::MAX_SAMPLES,
            query_rates: QueryRates::default(),
        }
    }
}

/// Datagram ready for the caller to send.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outgoing {
    /// Datagram destination.
    pub to: SocketAddr,
    /// Encoded KRPC payload.
    pub bytes: Vec<u8>,
}

/// Bounded application-facing output from operations and address observations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// A matched reply reported an unverified external endpoint.
    ExternalAddress {
        /// Endpoint that provided the observation.
        reporter: SocketAddr,
        /// Observed endpoint, with port zero for IP-only reports.
        address: SocketAddr,
    },
    /// Unique peers found for an info hash. At cold start, the first batch
    /// can arrive while the traversal is still running.
    PeersFound {
        /// Torrent key.
        info_hash: InfoHash,
        /// Discovered TCP/uTP endpoints.
        peers: Vec<SocketAddr>,
    },
    /// A find_node, get_peers or sample_infohashes traversal finished.
    LookupDone {
        /// Searched node ID or info hash.
        target: NodeId,
        /// Type of search.
        kind: LookupKind,
        /// Closest responsive nodes.
        nodes: Vec<NodeContact>,
    },
    /// Lookup and subsequent announce_peer requests finished.
    AnnounceDone {
        /// Torrent key.
        info_hash: InfoHash,
        /// Number of nodes that acknowledged the announce.
        acknowledged: usize,
    },
    /// A BEP 33 scrape traversal finished.
    ScrapeDone {
        /// ID returned by [`Dht::scrape`].
        lookup_id: u64,
        /// Torrent key.
        info_hash: InfoHash,
        /// Estimated number of unique seed IPs, rounded to the nearest integer.
        /// Absent if there was no corresponding filter or its union is saturated.
        seeds: Option<u32>,
        /// Estimated number of unique non-seed IPs, with the same rules as `seeds`.
        peers: Option<u32>,
    },
    /// A BEP 44 get traversal finished.
    GetItemDone {
        /// Looked-up item key.
        target: NodeId,
        /// Best verified value newer than the requested sequence, if found.
        item: Option<Item>,
        /// Number of valid BEP 44 responses.
        responses: usize,
    },
    /// A BEP 44 put traversal and all of its writes finished.
    PutItemDone {
        /// Published item key.
        target: NodeId,
        /// Number of put requests sent.
        attempted: usize,
        /// Number of those nodes that acknowledged the write.
        acknowledged: usize,
    },
    /// One node answered a BEP 51 sampling request.
    SamplesFound {
        /// Target used to request node referrals.
        target: NodeId,
        /// Responding node.
        node: NodeContact,
        /// Reported counts, refresh interval and sampled infohashes.
        sample: Sample,
    },
}

// Keep the bits until the consumer chooses how to combine them and estimate counts.
#[derive(Debug)]
pub(crate) enum OperationEvent {
    Public(Event),
    ScrapeDone {
        lookup_id: u64,
        info_hash: InfoHash,
        filters: ScrapeFilters,
    },
}

impl From<Event> for OperationEvent {
    fn from(event: Event) -> Self {
        Self::Public(event)
    }
}

/// Failure to accept a received datagram.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum IncomingError {
    /// An output queue is full. Drain transmits for queries or events for replies,
    /// then retry the same datagram.
    #[error("DHT output queue is full")]
    Backpressure,
    /// Datagram payload is malformed.
    #[error(transparent)]
    Decode(#[from] DecodeError),
    /// The incoming transaction ID cannot fit in a bounded reply.
    #[error("transaction ID too large to echo in a DHT reply")]
    ReplyTooLarge,
}

/// Failure to start a caller-requested operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum StartError {
    /// Drain events or let existing operations finish, then retry.
    #[error("DHT operation or event capacity reached")]
    Busy,
    /// An explicit announce requires a nonzero port.
    #[error("announce port must be nonzero")]
    InvalidPort,
    /// The caller supplied too many distinct bootstrap endpoints.
    #[error("too many DHT bootstrap endpoints")]
    TooManyBootstrapSeeds,
    /// Invalid item, sequence, salt or CAS supplied by the caller.
    #[error(transparent)]
    InvalidItem(#[from] ItemError),
}

#[derive(Debug, Clone, Copy)]
enum Owner {
    Operation(u64, RequestKind),
    Probe,
    SeedProbe,
}

#[derive(Debug, Clone, Copy)]
struct Pending {
    expected_id: Option<NodeId>,
    to: SocketAddr,
    sent_at: Instant,
    timeout: Duration,
    owner: Owner,
    wants_both_families: bool,
}

#[derive(Debug)]
pub(crate) struct AddressHint {
    pub(crate) reporter: SocketAddr,
    pub(crate) address: SocketAddr,
    pub(crate) received_at: Instant,
}

/// Mainline DHT state. Use separate instances for IPv4 and IPv6.
#[derive(Debug)]
pub struct Dht {
    id: NodeId,
    ipv4: bool,
    dual_stack: bool,
    config: Config,
    limits: DhtLimits,
    startup_lookup: LookupConfig,
    routing: RoutingTable,
    bootstrap: Bootstrap,
    probes: Probes,
    tokens: TokenManager,
    peers: PeerStore,
    items: ItemStore,
    mutable_history: ResolveHistory,
    mutable_results: VecDeque<mutable::QueuedResult>,
    operations: VecDeque<Operation>,
    // Keys are fixed-width, derived from startup entropy, and inserted only by this node.
    transactions: HashMap<TransactionId, Pending, BuildHasherDefault<DefaultHasher>>,
    next_operation: u64,
    nonce: u64,
    replies: VecDeque<Outgoing>,
    reply_limiter: ReplyLimiter,
    reply_bytes: usize,
    send_reply_first: bool,
    events: VecDeque<OperationEvent>,
    observed_addr: Option<SocketAddr>,
    address_hints: VecDeque<AddressHint>,
}

impl Dht {
    /// Creates a BEP 42 node using the supplied external address and cryptographic random seed.
    /// Supply fresh entropy per instance and nondecreasing timestamps to the driver methods.
    pub fn new(external_ip: IpAddr, entropy: [u8; 32], now: Instant, config: Config) -> Self {
        Self::new_with_limits(external_ip, entropy, now, config, DhtLimits::default())
    }

    /// Creates a node with explicit limits and an ID derived using BEP 42.
    pub fn new_with_limits(
        external_ip: IpAddr,
        entropy: [u8; 32],
        now: Instant,
        config: Config,
        limits: DhtLimits,
    ) -> Self {
        let tokens = TokenManager::new(entropy, now);
        let id = NodeId::for_ip(external_ip, entropy20(tokens.derive(b"node-id", 0)));
        Self::build(id, external_ip, tokens, now, config, limits)
    }

    /// Creates a node with an existing ID and fresh cryptographic startup entropy.
    pub fn with_id(
        id: NodeId,
        external_ip: IpAddr,
        entropy: [u8; 32],
        now: Instant,
        config: Config,
    ) -> Self {
        Self::with_id_and_limits(id, external_ip, entropy, now, config, DhtLimits::default())
    }

    /// Creates a node with an existing ID and explicit limits.
    pub fn with_id_and_limits(
        id: NodeId,
        external_ip: IpAddr,
        entropy: [u8; 32],
        now: Instant,
        config: Config,
        limits: DhtLimits,
    ) -> Self {
        Self::build(
            id,
            external_ip,
            TokenManager::new(entropy, now),
            now,
            config,
            limits,
        )
    }

    fn build(
        id: NodeId,
        external_ip: IpAddr,
        tokens: TokenManager,
        now: Instant,
        config: Config,
        limits: DhtLimits,
    ) -> Self {
        Self {
            id,
            ipv4: external_ip.to_canonical().is_ipv4(),
            dual_stack: false,
            config,
            limits,
            startup_lookup: Self::default_startup_lookup(),
            routing: RoutingTable::with_bucket_limit(
                id,
                config.enforce_bep42,
                now,
                limits.routing_buckets,
            ),
            bootstrap: Bootstrap::default(),
            probes: Probes::default(),
            tokens,
            peers: PeerStore::new(config.peers_per_hash, config.peers_total, config.peer_ttl),
            items: ItemStore::new(config.items_total, config.item_bytes_total, config.item_ttl),
            mutable_history: ResolveHistory::default(),
            mutable_results: VecDeque::new(),
            operations: VecDeque::new(),
            transactions: HashMap::default(),
            next_operation: 0,
            nonce: 0,
            replies: VecDeque::new(),
            reply_limiter: ReplyLimiter::new(now, limits.query_rates),
            reply_bytes: 0,
            send_reply_first: true,
            events: VecDeque::new(),
            observed_addr: None,
            address_hints: VecDeque::new(),
        }
    }

    /// Returns the local node ID.
    pub fn id(&self) -> NodeId {
        self.id
    }

    pub(crate) fn is_ipv4(&self) -> bool {
        self.ipv4
    }

    // The IPv4 node owns query admission and write-token rotation for the pair.
    // Both nodes retain independent entropy for transaction IDs and refreshes.
    pub(crate) fn enable_dual_stack(&mut self, ipv6: &mut Self) {
        self.dual_stack = true;
        ipv6.dual_stack = true;
        self.reply_limiter.restrict_to(ipv6.limits.query_rates);
    }

    /// Returns the table for inspection or exporting known contacts.
    pub fn routing(&self) -> &RoutingTable {
        &self.routing
    }

    /// Counts good and questionable primary routing entries.
    pub fn node_counts(&self, now: Instant) -> NodeCounts {
        self.routing.node_counts(now)
    }

    /// Copies up to 200 good contacts for resume data.
    pub fn good_nodes(&self, now: Instant) -> Vec<(NodeId, SocketAddr)> {
        self.routing.good_nodes(now)
    }

    /// Applies a caller-validated external address of the node's address family.
    /// Returns true if the BEP 42 ID changed. Rekeying preserves liveness evidence
    /// within routing bucket limits and leaves ongoing operations and tokens intact.
    /// Replies still queued in the node use the new ID.
    /// Use your external-address policy to validate observations before calling.
    pub fn set_external_ip(&mut self, ip: IpAddr, now: Instant) -> bool {
        let ip = ip.to_canonical();
        if !self.accepts_addr(SocketAddr::new(ip, 1)) {
            return false;
        }
        let id = NodeId::for_ip(ip, self.id.0);
        if id == self.id {
            return false;
        }
        self.routing.rekey(id, now);
        self.id = id;
        for reply in &mut self.replies {
            krpc::replace_encoded_id(&mut reply.bytes, id);
        }
        true
    }

    pub(crate) fn has_route(&self, now: Instant) -> bool {
        self.routing
            .buckets()
            .flatten()
            .any(|entry| entry.state(now) != NodeState::Bad)
    }

    /// Returns the last endpoint reported by a matched responder, as an unverified hint.
    pub fn observed_addr(&self) -> Option<SocketAddr> {
        self.observed_addr
    }

    /// Starts discovery near this node's ID using endpoints supplied by the caller.
    pub fn bootstrap(
        &mut self,
        seeds: impl IntoIterator<Item = SocketAddr>,
        now: Instant,
    ) -> Result<(), StartError> {
        let mut addrs = VecDeque::new();
        for addr in seeds.into_iter().map(canonical_addr) {
            if self.accepts_addr(addr) && !addrs.contains(&addr) {
                if addrs.len() == MAX_BOOTSTRAP_SEEDS {
                    return Err(StartError::TooManyBootstrapSeeds);
                }
                addrs.push_back(addr);
            }
        }
        self.start(Goal::Bootstrap { automatic: false }, self.id, now, addrs)
    }

    /// Starts an iterative search for nodes around a target.
    pub fn start_find_node(&mut self, target: NodeId, now: Instant) -> Result<(), StartError> {
        self.start(Goal::FindNode(target), target, now, VecDeque::new())
    }

    /// Starts finding peers for the specified torrent key. At cold start a
    /// first peer batch may be followed by a disjoint batch at completion.
    pub fn start_get_peers(&mut self, info_hash: InfoHash, now: Instant) -> Result<(), StartError> {
        self.start(Goal::GetPeers(info_hash), info_hash, now, VecDeque::new())
    }

    pub(crate) fn can_start_peer_lookup(&self, now: Instant) -> bool {
        // GetPeers and Announce reserve the same slots during traversal.
        self.can_start(&Goal::GetPeers(InfoHash::default()), self.cold(now))
    }

    pub(crate) fn can_start_scrape(&self) -> bool {
        // Scrapes always reserve one completion slot, including at cold start.
        self.can_start(&Goal::Scrape, false)
    }

    /// Starts a BEP 33 lookup for the specified torrent and returns its lookup ID.
    /// The result arrives as [`Event::ScrapeDone`]. Values from nodes without
    /// filters have unknown seed status and do not contribute to the estimates.
    pub fn scrape(&mut self, info_hash: InfoHash, now: Instant) -> Result<u64, StartError> {
        let id = self.next_operation;
        self.start(Goal::Scrape, info_hash, now, VecDeque::new())?;
        Ok(id)
    }

    /// Starts finding storage nodes and announcing the given TCP/uTP listen port.
    /// Emits [`Event::PeersFound`] if the lookup discovers peers, possibly in
    /// two disjoint batches during cold start.
    pub fn start_announce(
        &mut self,
        info_hash: InfoHash,
        port: u16,
        now: Instant,
    ) -> Result<(), StartError> {
        self.announce(info_hash, port, false, now)
    }

    /// Like [`Dht::start_announce`], advertising the endpoint as a BEP 33 seed.
    pub fn start_announce_seed(
        &mut self,
        info_hash: InfoHash,
        port: u16,
        now: Instant,
    ) -> Result<(), StartError> {
        self.announce(info_hash, port, true, now)
    }

    fn announce(
        &mut self,
        info_hash: InfoHash,
        port: u16,
        seed: bool,
        now: Instant,
    ) -> Result<(), StartError> {
        if port == 0 {
            return Err(StartError::InvalidPort);
        }
        self.start(
            Goal::Announce(info_hash, port, seed),
            info_hash,
            now,
            VecDeque::new(),
        )
    }

    /// Looks up an immutable item or an unsalted mutable item. To request only
    /// newer mutable values, pass the last known sequence.
    pub fn start_get_item(
        &mut self,
        target: NodeId,
        seq: Option<i64>,
        now: Instant,
    ) -> Result<(), StartError> {
        self.get_item(target, seq, &[], now)
    }

    /// Looks up a signed item using its known public key and salt.
    pub fn start_get_salted_item(
        &mut self,
        key: &[u8; 32],
        salt: &[u8],
        seq: Option<i64>,
        now: Instant,
    ) -> Result<(), StartError> {
        validate_salt(salt)?;
        self.get_item(mutable_target(key, salt), seq, salt, now)
    }

    fn get_item(
        &mut self,
        target: NodeId,
        seq: Option<i64>,
        salt: &[u8],
        now: Instant,
    ) -> Result<(), StartError> {
        if let Some(seq) = seq {
            validate_seq(seq)?;
        }
        let best = self
            .items
            .get(target, now)
            .filter(|item| match item {
                Item::Immutable(_) => salt.is_empty(),
                Item::Mutable(item) => item.salt == salt && seq.is_none_or(|seq| item.seq > seq),
            })
            .cloned();
        self.start(
            Goal::GetItem {
                seq,
                salt: salt.to_vec(),
                best,
                responses: 0,
                mutable: None,
            },
            target,
            now,
            VecDeque::new(),
        )
    }

    /// Finds write tokens and publishes the supplied item, whose signature
    /// must already be filled in for a mutable item.
    pub fn start_put_item(&mut self, item: Item, now: Instant) -> Result<(), StartError> {
        self.put_item(item, None, now)
    }

    /// Publishes a mutable item conditionally on the previous sequence.
    /// Peers that report no current item receive an unconditional put.
    pub fn start_put_item_with_cas(
        &mut self,
        item: Item,
        cas: i64,
        now: Instant,
    ) -> Result<(), StartError> {
        if cas < 0 || item.sequence().is_none() {
            return Err(ItemError::InvalidCas.into());
        }
        self.put_item(item, Some(cas), now)
    }

    fn put_item(
        &mut self,
        mut item: Item,
        cas: Option<i64>,
        now: Instant,
    ) -> Result<(), StartError> {
        item.validate()?;
        match &mut item {
            Item::Immutable(value) => value.shrink_to_fit(),
            Item::Mutable(item) => {
                item.value.shrink_to_fit();
                item.salt.shrink_to_fit();
            }
        }
        let target = item.target();
        let empty = self
            .encode_request(&TransactionId::default(), items::put_query(&item, cas, &[]))
            .len();
        // Allow the token length prefix to grow from one to three digits.
        let max_token = query::MAX_PUT_DATAGRAM.saturating_sub(empty + 2);
        self.start(
            Goal::PutItem {
                item,
                cas,
                max_token,
            },
            target,
            now,
            VecDeque::new(),
        )
    }

    /// Starts a BEP 51 traversal. Drain sample events to keep it progressing.
    /// Use each result's interval to schedule repeat sampling of that node.
    pub fn start_sample_infohashes(
        &mut self,
        target: NodeId,
        now: Instant,
    ) -> Result<(), StartError> {
        self.start(Goal::SampleInfohashes, target, now, VecDeque::new())
    }

    /// Consumes a datagram. Returns backpressure before accepting a query when the
    /// reply queue is full or a matched observation when the observation queue is full.
    /// A malformed query with a readable envelope can also enqueue a KRPC error response.
    /// Queries above the per-source-IP reply budget are silently dropped.
    pub fn handle_incoming(
        &mut self,
        src: SocketAddr,
        bytes: &[u8],
        now: Instant,
    ) -> Result<(), IncomingError> {
        self.handle_incoming_with_sibling(src, bytes, now, None)
    }

    pub(crate) fn handle_incoming_with_sibling(
        &mut self,
        src: SocketAddr,
        bytes: &[u8],
        now: Instant,
        mut sibling: Option<&mut Self>,
    ) -> Result<(), IncomingError> {
        let src = canonical_addr(src);
        if !self.accepts_addr(src) {
            return Ok(());
        }
        if let Some(transaction) = krpc::reply_transaction(bytes)
            && self.pending_from(src, transaction).is_none()
        {
            return Ok(());
        }
        let root = krpc::decode_envelope(bytes)?;
        if root.get_bytes(b"y") == Some(b"q") {
            if root.get_dict(b"a").and_then(|args| args.get_bytes(b"id")) == Some(&self.id.0) {
                return Ok(());
            }
            if self.config.read_only {
                krpc::decode_root(&root)?;
                return Ok(());
            }
            let tx = root.get_bytes(b"t").ok_or(DecodeError::Field("t"))?;
            // Leave room to echo the transaction alongside a minimal reply.
            if tx.len() > query::MAX_DATAGRAM - query::MAX_REPLY_OVERHEAD {
                return Err(IncomingError::ReplyTooLarge);
            }
            let Some(admission) = self
                .reply_limiter_for(sibling.as_deref_mut())
                .admit(src.ip(), now)
            else {
                return Ok(());
            };
            let result = self.handle_query(
                src,
                tx,
                krpc::decode_root(&root),
                now,
                sibling.as_deref_mut(),
            );
            if result == Err(IncomingError::Backpressure) {
                self.reply_limiter_for(sibling).refund(src.ip(), admission);
            }
            return result;
        }
        self.handle_reply(
            src,
            krpc::decode_root_with_sample_limit(&root, self.limits.received_samples)?,
            now,
            sibling,
        )
    }

    fn reply_limiter_for<'a>(&'a mut self, sibling: Option<&'a mut Self>) -> &'a mut ReplyLimiter {
        if !self.ipv4
            && let Some(ipv4) = sibling
        {
            &mut ipv4.reply_limiter
        } else {
            &mut self.reply_limiter
        }
    }

    fn handle_query(
        &mut self,
        src: SocketAddr,
        tx: &[u8],
        packet: Result<Message<'_>, DecodeError>,
        now: Instant,
        mut sibling: Option<&mut Self>,
    ) -> Result<(), IncomingError> {
        let packet = match packet {
            Ok(packet) => packet,
            Err(error) => {
                self.reserve_reply(query::MAX_DATAGRAM, sibling.as_deref())?;
                let (code, message): (_, &[u8]) = match error {
                    DecodeError::SignatureLength => (206, b"Invalid signature"),
                    _ => (203, b"Invalid query"),
                };
                self.reply_error(src, tx, code, message)?;
                return Err(error.into());
            }
        };
        let Body::Query { id, method } = packet.body else {
            return Ok(());
        };
        let limit = if matches!(method, Query::Get { .. }) {
            query::MAX_ITEM_REPLY_DATAGRAM
        } else {
            query::MAX_DATAGRAM
        };
        self.reserve_reply(limit, sibling.as_deref())?;
        if !self.ipv4
            && let Some(ipv4) = sibling.as_deref_mut()
        {
            ipv4.tokens.rotate(now);
        } else {
            self.tokens.rotate(now);
        }
        if packet.read_only != Some(true) {
            self.routing.heard_query(NodeContact { id, addr: src }, now);
        }
        self.answer(src, tx, method, now, limit, sibling.as_deref())
    }

    /// Returns one datagram for immediate handoff and starts its timeout if it is a request.
    pub fn poll_transmit(&mut self, now: Instant) -> Option<Outgoing> {
        let reply_first = self.send_reply_first;
        self.send_reply_first = !reply_first;
        if reply_first && let Some(reply) = self.pop_reply() {
            return Some(reply);
        }
        self.poll_request(now).or_else(|| self.pop_reply())
    }

    /// Returns the next queued application event, prioritizing operation events.
    /// Up to sixteen address observations wait in a separate FIFO queue.
    pub fn poll_event(&mut self) -> Option<Event> {
        Some(match self.poll_operation_event() {
            Some(OperationEvent::Public(event)) => event,
            Some(OperationEvent::ScrapeDone {
                lookup_id,
                info_hash,
                filters,
            }) => {
                let ScrapeEstimates { seeds, peers } = filters.estimates();
                Event::ScrapeDone {
                    lookup_id,
                    info_hash,
                    seeds,
                    peers,
                }
            }
            None => {
                let AddressHint {
                    reporter, address, ..
                } = self.address_hints.pop_front()?;
                Event::ExternalAddress { reporter, address }
            }
        })
    }

    pub(crate) fn poll_operation_event(&mut self) -> Option<OperationEvent> {
        self.events.pop_front()
    }

    pub(crate) fn has_address_hints(&self) -> bool {
        !self.address_hints.is_empty()
    }

    pub(crate) fn drain_address_hints(&mut self) -> impl Iterator<Item = AddressHint> + '_ {
        self.address_hints.drain(..)
    }

    /// Handles request timeouts, token rotation, peer/item expiry and routing refresh.
    pub fn tick(&mut self, now: Instant) {
        if !self.dual_stack || self.ipv4 {
            self.tokens.rotate(now);
            self.reply_limiter.cleanup(now);
        }
        self.peers.expire(now);
        self.items.expire(now);
        self.expire_requests(now);
        self.poll_bootstrap(now);

        if self.operations.len() < MAX_OPERATIONS
            && !self.operations.iter().any(Operation::is_refresh)
        {
            let due = self.routing.refresh_due(now).next();
            if let Some(index) = due
                && !self.routing.closest(self.id, 1, now).is_empty()
            {
                let nonce = self.next_nonce();
                let entropy = entropy20(self.tokens.derive(b"refresh", nonce));
                if let Some(target) = self.routing.refresh_target(index, entropy, now) {
                    self.add_operation(Goal::Refresh, target, now, VecDeque::new(), false);
                }
            }
        }
    }

    pub(crate) fn expire_requests(&mut self, now: Instant) {
        let expired: Vec<_> = self
            .transactions
            .iter()
            .filter(|(_, request)| self.expired(**request, now))
            .map(|(&tx, _)| tx)
            .collect();
        for tx in expired {
            if let Some(request) = self.transactions.remove(&tx) {
                self.fail(tx, request, now, true);
            }
        }
        self.settle(now);
    }

    fn accepts_addr(&self, addr: SocketAddr) -> bool {
        self.ipv4 == addr.is_ipv4() && usable_endpoint(addr)
    }

    fn pop_reply(&mut self) -> Option<Outgoing> {
        let outgoing = self.replies.pop_front()?;
        self.reply_bytes -= outgoing.bytes.len();
        Some(outgoing)
    }

    fn start(
        &mut self,
        goal: Goal,
        target: NodeId,
        now: Instant,
        seeds: VecDeque<SocketAddr>,
    ) -> Result<(), StartError> {
        let cold_lookup = goal.queries_peers() && self.cold(now);
        if !self.can_start(&goal, cold_lookup) {
            return Err(StartError::Busy);
        }
        let seeds = if cold_lookup {
            self.peer_seeds()
        } else {
            seeds
        };
        self.add_operation(goal, target, now, seeds, cold_lookup);
        self.settle(now);
        Ok(())
    }

    fn can_start(&self, goal: &Goal, cold_lookup: bool) -> bool {
        let early_peers = cold_lookup && goal.finds_peers();
        self.has_operation_capacity(goal.completion_slots() + usize::from(early_peers))
    }

    fn has_operation_capacity(&self, events: usize) -> bool {
        self.operations.len() < MAX_OPERATIONS
            && self.reserved_event_slots() + events <= MAX_EVENT_SLOTS
    }

    fn reserved_event_slots(&self) -> usize {
        self.events.len()
            + self.mutable_results.len()
            + self
                .operations
                .iter()
                .map(Operation::completion_slots)
                .sum::<usize>()
            + self
                .transactions
                .values()
                .filter(|pending| matches!(pending.owner, Owner::Operation(_, RequestKind::Sample)))
                .count()
    }

    fn add_operation(
        &mut self,
        goal: Goal,
        target: NodeId,
        now: Instant,
        seeds: VecDeque<SocketAddr>,
        cold_lookup: bool,
    ) {
        let kind = goal.lookup_kind();
        let contacts = self.routing.closest(target, 2 * K, now);
        let mut lookup = Lookup::new(
            kind,
            target,
            if cold_lookup && goal.finds_peers()
                || matches!(goal, Goal::Bootstrap { automatic: true })
            {
                self.startup_lookup
            } else {
                self.config.lookup
            },
            contacts
                .into_iter()
                .filter(|contact| !cold_lookup || !seeds.contains(&contact.addr)),
        );
        match &goal {
            Goal::GetPeers(info_hash) | Goal::Announce(info_hash, ..) => {
                lookup.add_peers(self.peers.get(*info_hash, now));
            }
            Goal::Scrape => {
                if let Some((seeds, peers)) = peers::scrape_filters(self.peers.records(target, now))
                {
                    lookup.merge_scrape(Some(seeds.bytes()), Some(peers.bytes()));
                }
            }
            Goal::PutItem { max_token, .. } => lookup.limit_tokens(*max_token),
            _ => {}
        }
        self.operations.push_back(Operation::new(
            self.next_operation,
            target,
            goal,
            lookup,
            seeds,
            cold_lookup,
        ));
        self.next_operation = self.next_operation.wrapping_add(1);
    }

    fn settle(&mut self, now: Instant) {
        // A verified route can start a cold lookup while other saved contacts
        // are still being probed. Keep an empty lookup open for their replies.
        let discovery_pending = self.probes.pending()
            || self
                .operations
                .iter()
                .any(|op| op.is_bootstrap() && !op.can_progress());
        for _ in 0..self.operations.len() {
            let mut current = self.operations.pop_front();
            while let Some(mut operation) = current {
                operation.emit_early_peers(&mut self.events);
                if !operation.can_progress() || discovery_pending && operation.awaits_discovery() {
                    self.operations.push_back(operation);
                    break;
                }
                if operation.is_bootstrap() {
                    self.complete_bootstrap(operation.id, now);
                }
                if let Some((owner, result)) = operation.mutable_result() {
                    self.complete_mutable_lookup(owner, result);
                    break;
                }
                current = operation.advance(&mut self.events);
            }
        }
    }

    fn poll_request(&mut self, now: Instant) -> Option<Outgoing> {
        if self.transactions.len() >= self.limits.pending_transactions {
            return None;
        }
        if let Some(probe) = self.probes.pop(now) {
            return Some(self.send_probe(probe.addr, probe.expected_id, Owner::SeedProbe, now));
        }
        let tx = (!self.operations.is_empty()).then(|| self.allocate_transaction());
        let mut sample_slot = None;
        for _ in 0..self.operations.len() {
            let tx = tx?;
            // Each in-flight sample request reserves its event slot in addition
            // to the operation's completion event.
            let sampling = self.operations.front()?.lookup_kind() == LookupKind::SampleInfohashes;
            let waiting_for_slot = sampling
                && !*sample_slot
                    .get_or_insert_with(|| self.reserved_event_slots() < MAX_EVENT_SLOTS);
            let mut operation = self.operations.pop_front()?;
            if waiting_for_slot {
                self.operations.push_back(operation);
                continue;
            }
            let owner = operation.id;
            let dual_bootstrap = self.dual_stack && operation.is_bootstrap();
            let result = operation.poll(tx, now, self.config.lookup, |request| {
                let mut method = request.query;
                let wants_both_families =
                    dual_bootstrap && matches!(method, Query::FindNode { .. });
                if wants_both_families && let Query::FindNode { want, .. } = &mut method {
                    *want = Some(Want {
                        ipv4: true,
                        ipv6: true,
                    });
                }
                let pending = Pending {
                    expected_id: request.expected_id,
                    to: request.addr,
                    sent_at: now,
                    timeout: request.timeout,
                    owner: Owner::Operation(owner, request.kind),
                    wants_both_families,
                };
                let packet = self.encode_request(&tx, method);
                (pending, packet)
            });
            self.operations.push_back(operation);
            if let Some((pending, bytes)) = result {
                self.transactions.insert(tx, pending);
                return Some(Outgoing {
                    to: pending.to,
                    bytes,
                });
            }
        }
        let contact = self.routing.probe_candidates(now).find(|contact| {
            !self
                .transactions
                .values()
                .any(|request| request.to == contact.addr || matches!(request.owner, Owner::Probe))
        })?;
        Some(self.send_probe(contact.addr, Some(contact.id), Owner::Probe, now))
    }

    fn send_probe(
        &mut self,
        addr: SocketAddr,
        expected_id: Option<NodeId>,
        owner: Owner,
        now: Instant,
    ) -> Outgoing {
        let tx = self.allocate_transaction();
        let bytes = self.encode_request(&tx, Query::Ping);
        self.transactions.insert(
            tx,
            Pending {
                expected_id,
                to: addr,
                sent_at: now,
                timeout: self.config.lookup.timeout,
                owner,
                wants_both_families: false,
            },
        );
        Outgoing { to: addr, bytes }
    }

    fn encode_request(&self, transaction: &TransactionId, method: Query<'_>) -> Vec<u8> {
        let mut packet = Message::new(
            transaction,
            Body::Query {
                id: self.id,
                method,
            },
        );
        packet.version = self.config.version.as_ref().map(<[u8; 4]>::as_slice);
        packet.read_only = self.config.read_only.then_some(true);
        krpc::encode(&packet)
    }

    fn pending_from(
        &self,
        src: SocketAddr,
        transaction: &[u8],
    ) -> Option<(TransactionId, Pending)> {
        let tx = TransactionId::try_from(transaction).ok()?;
        let &request = self
            .transactions
            .get(&tx)
            .filter(|request| request.to == src)?;
        Some((tx, request))
    }

    fn handle_reply(
        &mut self,
        src: SocketAddr,
        packet: Message<'_>,
        now: Instant,
        sibling: Option<&mut Self>,
    ) -> Result<(), IncomingError> {
        let Some((tx, request)) = self.pending_from(src, packet.transaction) else {
            return Ok(());
        };
        if self.expired(request, now) {
            self.transactions.remove(&tx);
            self.fail(tx, request, now, true);
        } else {
            match packet.body {
                Body::Response(mut reply) => {
                    let contact = NodeContact {
                        id: reply.id,
                        addr: src,
                    };
                    if request.expected_id.is_some_and(|id| id != contact.id)
                        || !self.routing.accepts(contact)
                        || !self.valid_reply(request.owner, &reply)
                    {
                        return Ok(());
                    }
                    self.observe_address(src, packet.observed_addr, now)?;
                    self.transactions.remove(&tx);
                    self.routing.heard_response(contact, now);
                    if request.wants_both_families
                        && let Some(sibling) = sibling
                    {
                        let referrals = if sibling.ipv4 {
                            &reply.nodes
                        } else {
                            &reply.nodes6
                        };
                        for candidate in referrals.iter().flatten().take(K) {
                            sibling.add_node(candidate.addr, Some(candidate.id), now);
                        }
                    }
                    if matches!(request.owner, Owner::SeedProbe) {
                        self.probes.in_flight -= 1;
                    }
                    let ipv4 = self.ipv4;
                    let routing = &self.routing;
                    let accept = |candidate: NodeContact| {
                        candidate.addr.is_ipv4() == ipv4
                            && canonical_addr(candidate.addr) == candidate.addr
                            && routing.accepts(candidate)
                    };
                    let mut share_routes = matches!(request.owner, Owner::Probe | Owner::SeedProbe);
                    if let Owner::Operation(id, kind) = request.owner
                        && let Some(operation) = self
                            .operations
                            .iter_mut()
                            .find(|operation| operation.id == id)
                    {
                        share_routes = operation.is_bootstrap();
                        operation.on_response(tx, kind, contact, &reply, now, accept);
                        if kind == RequestKind::Sample
                            && let Some(sample) = reply.sample.take()
                        {
                            self.events.push_back(
                                Event::SamplesFound {
                                    target: operation.target,
                                    node: contact,
                                    sample,
                                }
                                .into(),
                            );
                        }
                    }
                    if share_routes {
                        for operation in &mut self.operations {
                            operation.offer_peer_routes(contact, &reply, accept);
                        }
                    }
                }
                Body::Error(_) => {
                    self.observe_address(src, packet.observed_addr, now)?;
                    self.transactions.remove(&tx);
                    self.fail(tx, request, now, false);
                }
                Body::Query { .. } => return Ok(()),
            }
        }
        self.settle(now);
        Ok(())
    }

    fn observe_address(
        &mut self,
        reporter: SocketAddr,
        address: Option<SocketAddr>,
        now: Instant,
    ) -> Result<(), IncomingError> {
        if let Some(address) = address.map(canonical_addr)
            && address.is_ipv4() == self.ipv4
            && usable_endpoint(SocketAddr::new(address.ip(), 1))
        {
            if self.address_hints.len() == MAX_ADDRESS_HINTS {
                return Err(IncomingError::Backpressure);
            }
            self.observed_addr = Some(address);
            self.address_hints.push_back(AddressHint {
                reporter,
                address,
                received_at: now,
            });
        }
        Ok(())
    }

    fn valid_reply(&self, owner: Owner, reply: &Response<'_>) -> bool {
        match owner {
            Owner::Probe | Owner::SeedProbe | Owner::Operation(_, RequestKind::Write) => true,
            Owner::Operation(id, kind) => self
                .operations
                .iter()
                .find(|operation| operation.id == id)
                .is_some_and(|operation| {
                    (kind == RequestKind::Seed && operation.is_bootstrap())
                        || lookup::valid_reply(operation.lookup_kind(), reply)
                }),
        }
    }

    fn fail(&mut self, tx: TransactionId, request: Pending, now: Instant, timed_out: bool) {
        if matches!(request.owner, Owner::SeedProbe) {
            self.probes.in_flight -= 1;
        }
        if (timed_out || matches!(request.owner, Owner::Probe))
            && let Some(id) = request.expected_id
        {
            self.routing.failed_query(
                NodeContact {
                    id,
                    addr: request.to,
                },
                now,
            );
        }
        if let Owner::Operation(id, kind) = request.owner
            && let Some(operation) = self
                .operations
                .iter_mut()
                .find(|operation| operation.id == id)
        {
            operation.on_failure(tx, kind, now, timed_out);
        }
    }

    fn expired(&self, request: Pending, now: Instant) -> bool {
        now.saturating_duration_since(request.sent_at) >= request.timeout
    }

    fn next_nonce(&mut self) -> u64 {
        self.nonce = self.nonce.wrapping_add(1);
        self.nonce
    }

    fn allocate_transaction(&mut self) -> TransactionId {
        loop {
            let nonce = self.next_nonce();
            let hash = self.tokens.derive(b"transaction", nonce);
            let [a, b, c, d, ..] = hash;
            let tx = [a, b, c, d];
            if !self.transactions.contains_key(&tx) {
                return tx;
            }
        }
    }
}

pub(crate) fn canonical_addr(addr: SocketAddr) -> SocketAddr {
    match addr {
        SocketAddr::V6(v6) => v6
            .ip()
            .to_ipv4_mapped()
            .map_or(addr, |ip| (ip, v6.port()).into()),
        SocketAddr::V4(_) => addr,
    }
}

fn entropy20(hash: [u8; 32]) -> [u8; 20] {
    let mut bytes = [0; 20];
    bytes.copy_from_slice(&hash[..20]);
    bytes
}

#[cfg(test)]
mod tests;
