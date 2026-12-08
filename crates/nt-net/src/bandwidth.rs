//! Single-owner bandwidth scheduling for peer, DHT, and tracker traffic.
//!
//! Each direction has its own global → torrent → peer token path. DHT and
//! tracker are direct children of the global bucket. Tokens stay with their
//! bucket until a grant is issued. Under a global download limit, backlogged
//! children get weighted allowances that last through the refill even after
//! their pending grants are delivered. A session actor can call
//! [`Bandwidth::refill`] on a 100 ms tick
//! and drain [`Bandwidth::poll_grant`] until it returns `None`.
//!
//! A consumer can have one queued request per direction (at most 64 KiB).
//! Each successful grant completes that request, including partial grants.
//! Retry for more bytes after settling the grant. All time comes from the caller.
//!
//! Requests and refunds normally take amortized O(1) time between refills.
//! Tick credit is materialized lazily on access. A global download limit change
//! can visit its children to shrink allowances or clear overage debt. A downstream
//! limit change, peer removal, and refunds of older grants can scan a torrent's
//! peers to retain its usable allowance. Late download overage can scan active
//! queues to protect usable credit. A contended download refill visits the
//! active queues and sorts eligible root children.
//! A poll normally visits the next eligible path, but can scan O(Q) queued
//! consumers when limits block some of them. An unsuccessful scan is cached
//! per direction until eligibility can change. Active queues and generational
//! slots use O(T + P) storage at the registration high-water mark. Removing a
//! peer scans its siblings' active queues, and removing a torrent scans the
//! root queues and removes its own registered peers.

mod download;
mod state;

use std::time::{Duration, Instant};

pub use download::DownloadShareDebt;
use download::DownloadShares;
use state::{Arena, Bucket, Budget, Key, Node, Receipt, Scheduled};

/// Suggested request size for a single BitTorrent block.
pub const BLOCK_GRANT: u32 = 16 * 1024;
/// Maximum bytes accepted in one request or returned in one grant.
pub const MAX_GRANT: u32 = 64 * 1024;
/// Cadence at which new token credit becomes available.
pub const REFILL_INTERVAL: Duration = Duration::from_millis(100);

const ROOT: usize = 0;
const DHT: usize = 1;
const TRACKER: usize = 2;
const DOWNLOAD: usize = Direction::Download.index();

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Direction {
    Upload,
    Download,
}

impl Direction {
    const ALL: [Self; 2] = [Self::Upload, Self::Download];

    const fn index(self) -> usize {
        self as usize
    }
}

/// Rates in bytes per second. `None` is unlimited and `Some(0)` pauses a direction.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Limits {
    pub upload: Option<u64>,
    pub download: Option<u64>,
}

impl Limits {
    pub const UNLIMITED: Self = Self::new(None, None);

    pub const fn new(upload: Option<u64>, download: Option<u64>) -> Self {
        Self { upload, download }
    }

    const fn rates(self) -> [Option<u64>; 2] {
        [self.upload, self.download]
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Config {
    pub global: Limits,
    pub dht: Limits,
    pub tracker: Limits,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            global: Limits::UNLIMITED,
            dht: Limits::new(Some(8_000), None),
            tracker: Limits::UNLIMITED,
        }
    }
}

/// Maximum registration counts for the bandwidth tree.
#[derive(Clone, Copy, Debug)]
pub struct ConsumerLimits {
    /// Number of torrent groups. Default: 1024.
    pub torrents: usize,
    /// Total number of peer consumers. Default: 4096.
    pub peers: usize,
    /// Number of peer consumers in a single group. Default: 1024.
    pub peers_per_torrent: usize,
}

impl Default for ConsumerLimits {
    fn default() -> Self {
        Self {
            torrents: 1024,
            peers: 4096,
            peers_per_torrent: 1024,
        }
    }
}

/// Torrent handle scoped to the manager that issued it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TorrentId(Key);

/// Peer handle scoped to the manager that issued it.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct PeerId(Key);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TrafficClass {
    Dht,
    Tracker,
}

impl TrafficClass {
    const fn index(self) -> usize {
        match self {
            Self::Dht => DHT,
            Self::Tracker => TRACKER,
        }
    }
}

/// An entity that can request and receive grants.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Consumer {
    Peer(PeerId),
    Class(TrafficClass),
}

impl From<PeerId> for Consumer {
    fn from(peer: PeerId) -> Self {
        Self::Peer(peer)
    }
}

impl From<TrafficClass> for Consumer {
    fn from(class: TrafficClass) -> Self {
        Self::Class(class)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LimitTarget {
    Global,
    Torrent(TorrentId),
    Peer(PeerId),
    Class(TrafficClass),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use]
pub enum Grant {
    /// Zero means a zero-byte request or a stale consumer ID.
    Granted(u32),
    /// Wait for a grant from [`Bandwidth::poll_grant`].
    Queued,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DirectionStats {
    /// Total issued bytes, including unlimited grants.
    pub granted_bytes: u64,
    /// Unused bytes accepted by `release` for grants charged against a limit.
    pub released_bytes: u64,
    /// Requested bytes still awaiting grants.
    pub queued_bytes: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Stats {
    pub upload: DirectionStats,
    pub download: DirectionStats,
}

#[derive(Debug)]
pub struct Bandwidth {
    nodes: Arena,
    consumer_limits: ConsumerLimits,
    peers: usize,
    tick: Option<Instant>,
    elapsed_ns: u128,
    download_shares: DownloadShares,
    revision: u64,
    blocked: [bool; 2],
    next_direction: usize,
    totals: [DirectionStats; 2],
}

impl Bandwidth {
    /// Configured buckets start with one tick's worth of whole bytes.
    pub fn new(config: Config) -> Self {
        Self::new_with_consumer_limits(config, ConsumerLimits::default())
    }

    /// Creates a manager with explicit registration budgets.
    pub fn new_with_consumer_limits(config: Config, consumer_limits: ConsumerLimits) -> Self {
        let mut manager = Self {
            consumer_limits,
            peers: 0,
            nodes: Arena::default(),
            tick: None,
            elapsed_ns: 0,
            download_shares: DownloadShares::default(),
            revision: 0,
            blocked: [false; 2],
            next_direction: 0,
            totals: [DirectionStats::default(); 2],
        };
        manager.nodes.insert(Node::group(ROOT, 1, config.global, 0));
        manager.insert_child(ROOT, Node::leaf(ROOT, 1, config.dht, 0));
        manager.insert_child(ROOT, Node::leaf(ROOT, 1, config.tracker, 0));
        manager
    }

    /// Register a torrent with weight 1. A full manager returns an inert handle.
    /// Use [Self::try_add_torrent] to observe admission failure immediately.
    pub fn add_torrent(&mut self, limits: Limits) -> TorrentId {
        self.add_torrent_with_weight(limits, 1)
    }

    /// Register a torrent with a relative scheduling weight. Zero is treated as one.
    /// A capped direction starts with one tick's worth of whole bytes.
    /// A full manager returns an inert handle, which behaves like a removed handle.
    pub fn add_torrent_with_weight(&mut self, limits: Limits, weight: u16) -> TorrentId {
        self.try_add_torrent_with_weight(limits, weight)
            .unwrap_or(TorrentId(Key::INVALID))
    }

    /// Register a torrent with weight 1, returning None when full.
    pub fn try_add_torrent(&mut self, limits: Limits) -> Option<TorrentId> {
        self.try_add_torrent_with_weight(limits, 1)
    }

    /// Register a torrent with a relative scheduling weight, returning None when full.
    pub fn try_add_torrent_with_weight(
        &mut self,
        limits: Limits,
        weight: u16,
    ) -> Option<TorrentId> {
        let groups = self.nodes[ROOT].group_mut().members.len() - 2;
        if groups >= self.consumer_limits.torrents {
            return None;
        }
        let node = Node::group(ROOT, weight, limits, self.elapsed_ns);
        Some(TorrentId(self.insert_child(ROOT, node)))
    }

    /// Register an uncapped peer. Returns None for stale torrents and full budgets.
    /// Zero weight is treated as one.
    pub fn add_peer(&mut self, torrent: TorrentId, weight: u16) -> Option<PeerId> {
        let parent = self.torrent_index(torrent)?;
        if self.peers >= self.consumer_limits.peers
            || self.nodes[parent].group_mut().members.len()
                >= self.consumer_limits.peers_per_torrent
        {
            return None;
        }
        let node = Node::leaf(parent, weight, Limits::UNLIMITED, self.elapsed_ns);
        self.peers += 1;
        Some(PeerId(self.insert_child(parent, node)))
    }

    /// Remove a peer and discard its pending requests and refund eligibility.
    pub fn remove_peer(&mut self, peer: PeerId) -> bool {
        let Some(index) = self.peer_index(peer) else {
            return false;
        };
        let parent = self.nodes[index].parent;
        for direction in 0..2 {
            let wanted = u64::from(self.nodes[index].lanes[direction].wanted);
            self.nodes[ROOT].queue_mut(direction).queued_bytes -= wanted;
            self.nodes[parent].queue_mut(direction).queued_bytes -= wanted;
            if self.nodes[parent].queue(direction).queued_bytes == 0 {
                self.unlink_active(ROOT, parent, direction);
            }
        }
        self.detach_child(index);
        self.peers -= 1;
        if self.nodes[parent].group_mut().members.is_empty() {
            self.discard_download_share(parent);
        } else if self
            .download_shares
            .trim(&mut self.nodes, parent, self.elapsed_ns)
        {
            self.blocked[DOWNLOAD] = false;
        }
        true
    }

    /// Remove a torrent, all of its peers, and their pending requests.
    pub fn remove_torrent(&mut self, torrent: TorrentId) -> bool {
        let Some(index) = self.torrent_index(torrent) else {
            return false;
        };
        for direction in 0..2 {
            let wanted = self.nodes[index].queue(direction).queued_bytes;
            self.nodes[ROOT].queue_mut(direction).queued_bytes -= wanted;
        }
        let peers = std::mem::take(&mut self.nodes[index].group_mut().members);
        self.peers -= peers.len();
        for peer in peers {
            self.nodes.remove(peer);
        }
        self.discard_download_share(index);
        self.download_shares.take_debt(index);
        self.detach_child(index);
        true
    }

    /// Returns whether a registered torrent still owes credit for download share overage.
    pub fn has_download_share_debt(&self, torrent: TorrentId) -> bool {
        self.torrent_index(torrent)
            .is_some_and(|index| self.download_shares.has_debt(index))
    }

    /// Takes the torrent's unpaid download share debt before its group is removed.
    /// Global and per-torrent bucket balances are unaffected.
    pub fn take_download_share_debt(&mut self, torrent: TorrentId) -> Option<DownloadShareDebt> {
        let index = self.torrent_index(torrent)?;
        self.download_shares.take_debt(index)
    }

    /// Restores unpaid share debt to a newly registered group for the same torrent.
    /// Callers must discard saved debt if the global download limit is disabled.
    pub fn restore_download_share_debt(&mut self, torrent: TorrentId, debt: DownloadShareDebt) {
        if let Some(index) = self.torrent_index(torrent) {
            self.download_shares.restore_debt(index, debt);
        }
    }

    /// Apply new rates at the current tick. Call `refill(now)` first to account for
    /// elapsed ticks under the old rates. Existing credit is clamped to the new
    /// burst. A newly enabled limit starts empty. Returns false for stale IDs.
    pub fn set_limits(&mut self, target: LimitTarget, limits: Limits) -> bool {
        let index = match target {
            LimitTarget::Global => Some(ROOT),
            LimitTarget::Torrent(id) => self.torrent_index(id),
            LimitTarget::Peer(id) => self.peer_index(id),
            LimitTarget::Class(class) => Some(class.index()),
        };
        let Some(index) = index else {
            return false;
        };
        let old_download_rate = self.nodes[index].lanes[DOWNLOAD]
            .bucket
            .as_ref()
            .map(Bucket::rate);
        let changed_download = old_download_rate != limits.download;
        let old_balance = self.nodes[index].lanes[DOWNLOAD]
            .bucket
            .as_ref()
            .map_or(0, Bucket::tokens);
        self.revision = self.revision.saturating_add(1);
        for (lane, rate) in self.nodes[index].lanes.iter_mut().zip(limits.rates()) {
            lane.set_rate(rate, self.elapsed_ns, self.revision);
        }
        if changed_download {
            if index == ROOT {
                match (
                    old_download_rate,
                    self.nodes[ROOT].lanes[DOWNLOAD].bucket.as_ref(),
                ) {
                    (_, None) => self.download_shares.disable(),
                    (Some(old), Some(bucket)) if old > 0 && bucket.rate() > 0 => {
                        let balance = bucket.tokens();
                        if balance < old_balance {
                            self.download_shares.resize(&mut self.nodes, balance);
                        }
                    }
                    _ => self.download_shares.invalidate(),
                }
            } else {
                let child = self.root_child(index);
                self.download_shares
                    .trim(&mut self.nodes, child, self.elapsed_ns);
            }
        }
        self.blocked = [false; 2];
        true
    }

    /// Request up to `wanted` bytes in this direction. Values above [`MAX_GRANT`]
    /// are clamped, and small requests and partial grants are supported.
    ///
    /// A request made while one is pending leaves that request unchanged. A new
    /// nonzero request settles the consumer's previous grant in this direction.
    /// A request also advances the refill tick if one is due.
    pub fn request(
        &mut self,
        consumer: impl Into<Consumer>,
        direction: Direction,
        wanted: u32,
        now: Instant,
    ) -> Grant {
        let wanted = wanted.min(MAX_GRANT);
        let Some(leaf) = self.consumer_index(consumer.into()).filter(|_| wanted != 0) else {
            return Grant::Granted(0);
        };
        self.refill(now);
        let dir = direction.index();
        let lane = &mut self.nodes[leaf].lanes[dir];
        if lane.wanted != 0 {
            return Grant::Queued;
        }
        if lane.receipt.remaining != 0 {
            lane.receipt.remaining = 0;
        }

        let contended = dir == DOWNLOAD && self.download_shares.active();
        let mut available = if contended {
            self.download_shares
                .bound(&self.nodes, self.root_child(leaf), wanted)
        } else {
            wanted
        };
        let mut limited = false;
        let mut index = leaf;
        while available != 0 {
            let node = &mut self.nodes[index];
            // Contended downloads arbitrate pending requests within the
            // torrent, even if its own bucket is unlimited.
            let guard_queue = if contended {
                index != ROOT
            } else {
                node.lanes[dir].bucket.is_some()
            };
            if guard_queue
                && node
                    .group
                    .as_ref()
                    .is_some_and(|group| group.queues[dir].queued_bytes != 0)
            {
                available = 0;
                break;
            }
            if let Some(bucket) = &mut node.lanes[dir].bucket {
                limited = true;
                available = bucket.available(available, self.elapsed_ns);
            }
            if index == ROOT {
                break;
            }
            index = node.parent;
        }

        if available == 0 {
            self.enqueue(leaf, dir, wanted);
            return Grant::Queued;
        }
        if limited {
            let mut index = leaf;
            loop {
                self.nodes[index].lanes[dir].charge(available);
                if index == ROOT {
                    break;
                }
                index = self.nodes[index].parent;
            }
        }
        self.record_grant(leaf, dir, available, limited);
        Grant::Granted(available)
    }

    /// Advance the refill clock. The first call anchors it. Later calls less
    /// than 100 ms after the last tick, including older timestamps, are ignored.
    /// Delayed ticks accrue elapsed credit subject to each bucket's burst cap.
    pub fn refill(&mut self, now: Instant) {
        let Some(previous) = self.tick else {
            self.tick = Some(now);
            return;
        };
        let delta = now.saturating_duration_since(previous);
        if delta >= REFILL_INTERVAL {
            self.tick = Some(now);
            self.elapsed_ns += delta.as_nanos();
            self.download_shares
                .refill(&mut self.nodes, self.elapsed_ns);
            self.blocked = [false; 2];
        }
    }

    /// Deliver one queued grant, alternating directions when both can proceed.
    /// Stop polling after `None` until a request, refill, refund, or limit change.
    pub fn poll_grant(&mut self) -> Option<(Consumer, Direction, u32)> {
        for dir in [self.next_direction, 1 - self.next_direction] {
            if self.blocked[dir] || self.nodes[ROOT].queue(dir).queued_bytes == 0 {
                continue;
            }
            let Some(grant) = self.schedule(ROOT, dir, Budget::UNLIMITED) else {
                self.blocked[dir] = true;
                continue;
            };
            self.record_grant(grant.leaf, dir, grant.bytes, grant.limited);
            self.next_direction = 1 - dir;
            let consumer = match grant.leaf {
                DHT => TrafficClass::Dht.into(),
                TRACKER => TrafficClass::Tracker.into(),
                index => PeerId(self.nodes.key(index)).into(),
            };
            return Some((consumer, Direction::ALL[dir], grant.bytes));
        }
        None
    }

    /// Return unused bytes from the most recent limited grant in this direction.
    /// Call before the next request or removal. Refunds are capped by that grant
    /// and credited only to buckets continuously enabled since issuance.
    pub fn release(
        &mut self,
        consumer: impl Into<Consumer>,
        direction: Direction,
        bytes: u32,
    ) -> u32 {
        let Some(leaf) = self.consumer_index(consumer.into()) else {
            return 0;
        };
        let dir = direction.index();
        let receipt = &mut self.nodes[leaf].lanes[dir].receipt;
        let bytes = bytes.min(receipt.remaining);
        if bytes == 0 {
            return 0;
        }
        receipt.remaining -= bytes;
        let revision = receipt.revision;
        let share_generation = receipt.share_generation;
        // Reservations are spent before free credit. Refund the tail first.
        let share_refund = receipt.share_bytes.saturating_sub(receipt.remaining);
        receipt.share_bytes -= share_refund;
        let mut index = leaf;
        while index != ROOT {
            let node = &mut self.nodes[index];
            if let Some(bucket) = &mut node.lanes[dir].bucket
                && bucket.enabled_at <= revision
            {
                bucket.refund(bytes, 0, self.elapsed_ns);
            }
            index = node.parent;
        }
        let child = self.root_child(leaf);
        let reserved = if share_refund == 0 {
            0
        } else {
            // Descendant refunds above have already restored any usable credit.
            let recheck_at = (revision != self.revision).then_some(self.elapsed_ns);
            self.download_shares.refundable(
                &mut self.nodes,
                child,
                share_generation,
                share_refund.into(),
                recheck_at,
            )
        };
        if let Some(bucket) = &mut self.nodes[ROOT].lanes[dir].bucket
            && bucket.enabled_at <= revision
        {
            let restored = bucket.refund(bytes, reserved, self.elapsed_ns);
            if restored != 0 {
                self.download_shares
                    .restore(&mut self.nodes, child, restored);
            }
        }
        self.totals[dir].released_bytes =
            self.totals[dir].released_bytes.saturating_add(bytes.into());
        self.blocked[dir] = false;
        bytes
    }

    /// Accounts bytes received beyond a download grant when the transport supplies a whole
    /// frame at once. Each active bucket on the consumer's path pays from its available
    /// balance. New credit repays bucket debt, and overage beyond the child's root
    /// allowance also reduces its future weighted shares. Overages from grants
    /// issued before the latest refill preserve other waiters' usable credit.
    pub fn charge_download_overage(
        &mut self,
        consumer: impl Into<Consumer>,
        bytes: u64,
        now: Instant,
    ) {
        let Some(mut index) = self.consumer_index(consumer.into()).filter(|_| bytes != 0) else {
            return;
        };
        self.refill(now);
        let child = self.root_child(index);
        let receipt = self.nodes[index].lanes[DOWNLOAD].receipt;
        let grant = (receipt.remaining != 0
            && self.nodes[ROOT].lanes[DOWNLOAD]
                .bucket
                .as_ref()
                .is_some_and(|bucket| bucket.enabled_at <= receipt.revision))
        .then_some(receipt);
        let root_allowance = self.download_shares.charge_overage(
            &mut self.nodes,
            child,
            bytes,
            grant,
            self.elapsed_ns,
        );
        loop {
            let node = &mut self.nodes[index];
            if let Some(bucket) = &mut node.lanes[DOWNLOAD].bucket {
                let allowance = if index == ROOT {
                    root_allowance
                } else {
                    u64::MAX
                };
                bucket.charge_extra(bytes, allowance, self.elapsed_ns);
            }
            if index == ROOT {
                break;
            }
            index = node.parent;
        }
    }

    pub fn stats(&self) -> Stats {
        let [upload, download] = Direction::ALL.map(|direction| {
            let dir = direction.index();
            DirectionStats {
                queued_bytes: self.nodes[ROOT].queue(dir).queued_bytes,
                ..self.totals[dir]
            }
        });
        Stats { upload, download }
    }

    fn root_child(&self, index: usize) -> usize {
        let parent = self.nodes[index].parent;
        if parent == ROOT { index } else { parent }
    }

    fn discard_download_share(&mut self, child: usize) {
        if self.download_shares.discard(&mut self.nodes, child) {
            self.blocked[DOWNLOAD] = false;
        }
    }

    fn consumer_index(&self, consumer: Consumer) -> Option<usize> {
        match consumer {
            Consumer::Peer(id) => self.peer_index(id),
            Consumer::Class(class) => Some(class.index()),
        }
    }

    fn torrent_index(&self, id: TorrentId) -> Option<usize> {
        self.nodes
            .resolve(id.0)
            .filter(|&index| self.nodes[index].group.is_some())
    }

    fn peer_index(&self, id: PeerId) -> Option<usize> {
        self.nodes
            .resolve(id.0)
            .filter(|&index| self.nodes[index].group.is_none())
    }

    fn insert_child(&mut self, parent: usize, mut node: Node) -> Key {
        let members = &mut self.nodes[parent].group_mut().members;
        node.member_index = members.len();
        let key = self.nodes.insert(node);
        self.nodes[parent].group_mut().members.push(key.index);
        key
    }

    fn detach_child(&mut self, index: usize) {
        let parent = self.nodes[index].parent;
        for dir in 0..2 {
            self.unlink_active(parent, index, dir);
        }
        let member_index = self.nodes[index].member_index;
        let members = &mut self.nodes[parent].group_mut().members;
        members.swap_remove(member_index);
        if let Some(&moved) = members.get(member_index) {
            self.nodes[moved].member_index = member_index;
        }
        self.nodes.remove(index);
    }

    fn unlink_active(&mut self, parent: usize, child: usize, dir: usize) {
        if self.nodes[child].lanes[dir].active {
            self.nodes[parent]
                .queue_mut(dir)
                .active
                .retain(|&index| index != child);
            self.nodes[child].lanes[dir].deactivate();
        }
    }

    fn enqueue(&mut self, leaf: usize, dir: usize, wanted: u32) {
        self.nodes[leaf].lanes[dir].wanted = wanted;
        let mut child = leaf;
        while child != ROOT {
            let parent = self.nodes[child].parent;
            let activate = !self.nodes[child].lanes[dir].active;
            let queue = self.nodes[parent].queue_mut(dir);
            queue.queued_bytes += u64::from(wanted);
            if activate {
                queue.active.push_back(child);
                self.nodes[child].lanes[dir].active = true;
            }
            child = parent;
        }
        self.blocked[dir] = false;
    }

    fn schedule(&mut self, parent: usize, dir: usize, mut budget: Budget) -> Option<Scheduled> {
        if self.nodes[parent].queue(dir).queued_bytes == 0 {
            return None;
        }
        budget.apply(&mut self.nodes[parent].lanes[dir].bucket, self.elapsed_ns);
        if budget.bytes == 0 {
            return None;
        }

        for _ in 0..self.nodes[parent].queue(dir).active.len() {
            let child = *self.nodes[parent].queue(dir).active.front()?;
            if self.nodes[child].queued(dir) == 0 {
                self.advance(parent, child, dir, false);
                continue;
            }
            let available = if parent == ROOT && dir == DOWNLOAD {
                self.download_shares.bound(&self.nodes, child, budget.bytes)
            } else {
                budget.bytes
            };
            if available == 0 {
                self.advance(parent, child, dir, true);
                continue;
            }
            let quantum = budget.quantum() * u32::from(self.nodes[child].weight);
            let lane = &mut self.nodes[child].lanes[dir];
            if lane.deficit == 0 {
                lane.deficit = quantum;
            }
            let mut allowance = Budget {
                bytes: available.min(lane.deficit),
                ..budget
            };
            let grant = if self.nodes[child].group.is_some() {
                self.schedule(child, dir, allowance)
            } else {
                allowance.apply(&mut self.nodes[child].lanes[dir].bucket, self.elapsed_ns);
                self.take_request(child, dir, allowance)
            };
            let Some(grant) = grant else {
                // A child at its own cap gives up the rest of its current turn.
                self.advance(parent, child, dir, true);
                continue;
            };
            self.nodes[parent].lanes[dir].charge(grant.bytes);
            let queue = self.nodes[parent].queue_mut(dir);
            queue.queued_bytes -= u64::from(grant.wanted);
            let idle = queue.queued_bytes == 0;
            let lane = &mut self.nodes[child].lanes[dir];
            lane.deficit -= grant.bytes;
            // Keep a partially spent turn at the front so a continuously
            // backlogged consumer can re-request between polls or ticks.
            if idle || lane.deficit == 0 {
                let pending = self.nodes[child].queued(dir) != 0;
                self.advance(parent, child, dir, pending);
            }
            return Some(grant);
        }
        None
    }

    fn advance(&mut self, parent: usize, child: usize, dir: usize, requeue: bool) {
        let active = &mut self.nodes[parent].queue_mut(dir).active;
        active.pop_front();
        let lane = &mut self.nodes[child].lanes[dir];
        lane.deficit = 0;
        lane.active = requeue;
        if requeue {
            self.nodes[parent].queue_mut(dir).active.push_back(child);
        }
    }

    fn take_request(&mut self, leaf: usize, dir: usize, allowance: Budget) -> Option<Scheduled> {
        if allowance.bytes == 0 {
            return None;
        }
        let lane = &mut self.nodes[leaf].lanes[dir];
        let wanted = std::mem::take(&mut lane.wanted);
        let bytes = wanted.min(allowance.bytes);
        lane.charge(bytes);
        Some(Scheduled {
            leaf,
            wanted,
            bytes,
            limited: allowance.rate.is_some(),
        })
    }

    fn record_grant(&mut self, leaf: usize, dir: usize, bytes: u32, limited: bool) {
        self.totals[dir].granted_bytes =
            self.totals[dir].granted_bytes.saturating_add(bytes.into());
        if limited {
            let mut receipt = Receipt {
                issued_at: self.elapsed_ns,
                remaining: bytes,
                revision: self.revision,
                ..Receipt::default()
            };
            if dir == DOWNLOAD && self.download_shares.active() {
                let child = self.root_child(leaf);
                let (reserved, generation) =
                    self.download_shares
                        .spend(&mut self.nodes, child, bytes.into());
                receipt.share_bytes = reserved as u32;
                receipt.share_generation = generation;
            }
            self.nodes[leaf].lanes[dir].receipt = receipt;
        }
    }
}

#[cfg(test)]
mod tests;
