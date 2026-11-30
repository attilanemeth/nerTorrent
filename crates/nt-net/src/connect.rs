//! Session-wide, sans-IO scheduling for peer connections.
//!
//! The session feeds discovered endpoints, polls for dial requests and reports the
//! outcome with the returned connection ID. A request reserves both a half-open
//! slot and an endpoint while dialing. Success releases the half-open slot and keeps the endpoint
//! reserved until closure. Failure releases both.
//! After a poll returns no request, use [`ConnectScheduler::next_deadline`] and poll
//! again on that deadline or when the state changes.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use endpoints::EndpointIndex;
use pool::{Admission, Peer, PeerPool, PeerState};
use priority::{normalize, valid_endpoint};
use rate::TokenBucket;
use types::LocalAddresses;

mod endpoints;
mod pool;
mod priority;
mod rate;
mod types;

#[cfg(test)]
mod tests;

pub use priority::bep40_priority;
pub use types::{
    Config, ConnectRequest, ConnectionId, DEFAULT_TORRENT_TARGET, ExternalAddresses, FailureReason,
    Failures, PeerFlags, Source, SourceRanks, Sources, Stats, TorrentId, TorrentPriority,
    TorrentStats, TransportHint,
};

const BACKOFF_BASE_SECS: u64 = 30;
const BACKOFF_MAX_SECS: u64 = 3600;

#[derive(Debug)]
struct Torrent {
    target: usize,
    priority: TorrentPriority,
    pool: PeerPool,
    occupied: usize,
    half_open: usize,
    last_attempt: u64,
}

impl Torrent {
    fn compare_need(&self, other: &Self) -> Ordering {
        // Compare occupied/target exactly. Callers only compare torrents below target.
        self.priority
            .cmp(&other.priority)
            .then_with(|| {
                (self.occupied as u128 * other.target as u128)
                    .cmp(&(other.occupied as u128 * self.target as u128))
            })
            .then(self.last_attempt.cmp(&other.last_attempt))
    }
}

#[derive(Debug)]
struct Connection {
    serial: u64,
    torrent: Option<TorrentId>,
    half_open: bool,
}

/// Session-wide budgets for discovery state.
#[derive(Debug, Clone, Copy)]
pub struct PoolLimits {
    /// Maximum registered torrents. Default: 1024.
    pub torrents: usize,
    /// Maximum retained candidate records, counting each torrent membership. Default: 500,000.
    pub candidates: usize,
    /// Maximum remembered bans across all torrents. Default: 16,384.
    pub bans: usize,
    /// Maximum input observations inspected per discovery batch. Default: 8192.
    pub observations_per_batch: usize,
}

impl Default for PoolLimits {
    fn default() -> Self {
        Self {
            torrents: 1024,
            candidates: 500_000,
            bans: 16_384,
            observations_per_batch: 8192,
        }
    }
}

/// Owns the candidate pools and global endpoint reservations. All times come from
/// the caller; timestamps older than the last observed instant are clamped to it.
#[derive(Debug)]
pub struct ConnectScheduler {
    config: Config,
    pool_limits: PoolLimits,
    candidate_count: usize,
    ban_count: usize,
    addresses: LocalAddresses,
    torrents: HashMap<TorrentId, Torrent>,
    candidates_by_endpoint: EndpointIndex,
    connections: HashMap<SocketAddr, Connection>,
    bucket: TokenBucket,
    last_serial: u64,
    half_open: usize,
    attempts: u64,
    failures: Failures,
}

impl ConnectScheduler {
    pub fn new(config: Config) -> Self {
        Self::new_with_pool_limits(config, PoolLimits::default())
    }

    /// Creates a scheduler with explicit session-wide discovery budgets.
    pub fn new_with_pool_limits(config: Config, pool_limits: PoolLimits) -> Self {
        Self {
            pool_limits,
            candidate_count: 0,
            ban_count: 0,
            bucket: TokenBucket::new(config.attempts_per_second, config.attempt_burst),
            addresses: config.external_addresses.into(),
            config,
            torrents: HashMap::new(),
            candidates_by_endpoint: EndpointIndex::default(),
            connections: HashMap::new(),
            last_serial: 0,
            half_open: 0,
            attempts: 0,
            failures: Failures::default(),
        }
    }

    /// Registers a torrent. Returns false for a duplicate ID or a full scheduler.
    /// A zero target pauses admission. Otherwise incoming peers can exceed the target.
    pub fn add_torrent(
        &mut self,
        id: TorrentId,
        target_conns: usize,
        priority: TorrentPriority,
    ) -> bool {
        if self.torrents.len() >= self.pool_limits.torrents {
            return false;
        }
        let std::collections::hash_map::Entry::Vacant(entry) = self.torrents.entry(id) else {
            return false;
        };
        entry.insert(Torrent {
            target: target_conns,
            priority,
            pool: PeerPool::default(),
            occupied: 0,
            half_open: 0,
            last_attempt: 0,
        });
        true
    }

    /// Drops the candidate pool and returns the reservations the caller must close.
    /// They still count towards the global limits and reserve their endpoints until
    /// their terminal events, even if this torrent ID is reused in the meantime.
    pub fn remove_torrent(&mut self, id: TorrentId) -> Vec<ConnectionId> {
        let Some(torrent) = self.torrents.remove(&id) else {
            return Vec::new();
        };
        self.candidate_count -= torrent.pool.len();
        self.ban_count -= torrent.pool.banned_len();
        for addr in torrent.pool.addresses() {
            self.candidates_by_endpoint.remove(addr, id);
        }
        let mut close = Vec::with_capacity(torrent.occupied);
        for (&addr, connection) in &mut self.connections {
            if connection.torrent == Some(id) {
                connection.torrent = None;
                close.push(ConnectionId {
                    addr,
                    serial: connection.serial,
                });
            }
        }
        close.sort_unstable_by_key(|id| id.serial);
        close
    }

    /// Changes the outgoing target without preempting existing reservations.
    pub fn set_torrent_target(&mut self, id: TorrentId, target: usize) -> bool {
        let Some(torrent) = self.torrents.get_mut(&id) else {
            return false;
        };
        torrent.target = target;
        true
    }

    pub fn set_torrent_priority(&mut self, id: TorrentId, priority: TorrentPriority) -> bool {
        let Some(torrent) = self.torrents.get_mut(&id) else {
            return false;
        };
        torrent.priority = priority;
        true
    }

    /// Recomputes candidate priorities when the externally visible endpoints change.
    pub fn set_external_addresses(&mut self, addresses: ExternalAddresses) {
        self.config.external_addresses = addresses;
        let addresses = LocalAddresses::from(addresses);
        if self.addresses != addresses {
            self.addresses = addresses;
            for (&id, torrent) in &mut self.torrents {
                for addr in addresses.endpoints() {
                    if torrent.pool.remove(addr) {
                        self.candidate_count -= 1;
                        self.candidates_by_endpoint.remove(addr, id);
                    }
                }
                torrent.pool.reprioritize(addresses);
            }
        }
    }

    /// Feeds endpoint discoveries. Repeated discoveries merge flags and sources.
    /// A better candidate can evict the lowest-ranked idle record, including
    /// one in backoff. At the global cap, a torrent below its connection target
    /// can reclaim room for its first dialable candidate from another torrent.
    /// Returns the number of accepted observations.
    pub fn add_candidates(
        &mut self,
        id: TorrentId,
        candidates: impl IntoIterator<Item = (SocketAddr, Source, PeerFlags)>,
        now: Instant,
    ) -> usize {
        let Some(mut torrent) = self.torrents.get_mut(&id) else {
            return 0;
        };
        let now = self.bucket.advance(now);
        torrent.pool.promote_due(now);
        let mut accepted = 0;
        for (addr, source, flags) in candidates
            .into_iter()
            .take(self.pool_limits.observations_per_batch)
        {
            let addr = normalize(addr);
            if !valid_endpoint(addr) || self.addresses.contains(addr) {
                continue;
            }
            let state = match self.connections.get(&addr) {
                Some(connection) if connection.torrent == Some(id) => PeerState::Active,
                Some(_) => PeerState::Reserved,
                None => PeerState::Ready,
            };
            if self.candidate_count == self.pool_limits.candidates
                && self.candidate_count != 0
                && self.config.candidate_limit != 0
                && torrent.pool.len() == 0
                && torrent.occupied < torrent.target
                && state == PeerState::Ready
                && !torrent.pool.is_banned(addr)
            {
                self.reclaim_candidate();
                torrent = self.torrents.get_mut(&id).expect("registered torrent");
            }
            let limit = if self.candidate_count >= self.pool_limits.candidates {
                self.config.candidate_limit.min(torrent.pool.len())
            } else {
                self.config.candidate_limit
            };
            match torrent.pool.add(
                (addr, source, flags),
                &self.config,
                self.addresses,
                state,
                limit,
            ) {
                Admission::Rejected => continue,
                Admission::Updated => {}
                Admission::Inserted { evicted } => {
                    if let Some(evicted) = evicted {
                        self.candidates_by_endpoint.remove(evicted, id);
                    } else {
                        self.candidate_count += 1;
                    }
                    self.candidates_by_endpoint.insert(addr, id);
                }
            }
            accepted += 1;
        }
        accepted
    }

    fn reclaim_candidate(&mut self) {
        // Prefer a larger pool to avoid emptying another torrent. Within that
        // size, prefer an idle record. Connections own their reservations even
        // when their candidate record is forgotten.
        let victim = self
            .torrents
            .iter_mut()
            .filter(|(_, torrent)| torrent.pool.len() != 0)
            .max_by_key(|(id, torrent)| {
                (
                    torrent.pool.len(),
                    torrent.pool.worst_idle().is_some(),
                    **id,
                )
            });
        if let Some((&id, torrent)) = victim {
            let pool = &mut torrent.pool;
            let addr = pool
                .worst_idle()
                .or_else(|| pool.addresses().next())
                .expect("nonempty pool");
            pool.remove(addr);
            self.candidate_count -= 1;
            self.candidates_by_endpoint.remove(addr, id);
        }
    }

    /// Reserves a single outgoing dial when there is both eligible work and credit.
    /// Among equally needy torrents, the longest waiting since its last dial wins.
    pub fn poll_connect(&mut self, now: Instant) -> Option<ConnectRequest> {
        let now = self.bucket.advance(now);
        if !self.can_dial() || !self.bucket.has_token() {
            return None;
        }

        // Only inspect a candidate queue when its torrent can beat the current best.
        let mut best: Option<(TorrentId, &Torrent, SocketAddr)> = None;
        for (&id, torrent) in &mut self.torrents {
            if torrent.occupied >= torrent.target {
                continue;
            }
            if let Some((best_id, best_torrent, _)) = &best
                && torrent.compare_need(best_torrent).then(id.cmp(best_id)) != Ordering::Less
            {
                continue;
            }
            torrent.pool.promote_due(now);
            if let Some(addr) = torrent.pool.best_ready() {
                best = Some((id, &*torrent, addr));
            }
        }

        let (id, _, addr) = best?;
        let peer = self.torrents.get(&id)?.pool.get(addr)?;
        let connection = self.reserve(id, addr, true)?;
        self.bucket.consume();
        self.attempts = self.attempts.saturating_add(1);
        Some(ConnectRequest {
            connection,
            torrent: id,
            addr,
            transport_hint: if peer.flags.contains(PeerFlags::UTP) {
                TransportHint::Utp
            } else {
                TransportHint::Tcp
            },
            encryption_hint: peer.flags.contains(PeerFlags::PREFERS_ENCRYPTION),
            flags: peer.flags,
            sources: peer.sources,
        })
    }

    /// Accounts for an incoming connection after the handshake identifies its torrent.
    /// Use its listening endpoint as the identity when known. Feed a known listening
    /// endpoint through [`Self::add_candidates`] with [`Source::Incoming`] for redial.
    pub fn admit_incoming(&mut self, id: TorrentId, addr: SocketAddr) -> Option<ConnectionId> {
        let addr = normalize(addr);
        if !valid_endpoint(addr)
            || self.addresses.contains(addr)
            || self.connections.len() >= self.config.global_limit
            || self.connections.contains_key(&addr)
            || self.last_serial == u64::MAX
        {
            return None;
        }
        let torrent = self.torrents.get(&id)?;
        if torrent.target == 0 || torrent.pool.is_banned(addr) {
            return None;
        }
        self.reserve(id, addr, false)
    }

    /// Records or confirms a successful handshake. If this returns false for an open
    /// socket, the caller must still report closure after closing the socket.
    pub fn on_connected(&mut self, id: ConnectionId) -> bool {
        let Some(connection) = self.connections.get_mut(&id.addr) else {
            return false;
        };
        let Some(torrent_id) = connection.torrent else {
            return false;
        };
        let Some(torrent) = self.torrents.get_mut(&torrent_id) else {
            return false;
        };
        if connection.serial != id.serial || torrent.pool.is_banned(id.addr) {
            return false;
        }
        if connection.half_open {
            connection.half_open = false;
            self.half_open -= 1;
            torrent.half_open -= 1;
            torrent.pool.reset_failures(id.addr);
        }
        true
    }

    /// Releases a failed outgoing attempt, backing off or banning its retained endpoint.
    pub fn on_failed(&mut self, id: ConnectionId, reason: FailureReason, now: Instant) -> bool {
        let now = self.bucket.advance(now);
        if !self
            .connections
            .get(&id.addr)
            .is_some_and(|connection| connection.serial == id.serial && connection.half_open)
        {
            return false;
        }
        let Some(connection) = self.release(id) else {
            return false;
        };
        self.failures.record(reason);
        if let Some(torrent_id) = connection.torrent
            && let Some(Peer { failures, .. }) = self
                .torrents
                .get(&torrent_id)
                .and_then(|torrent| torrent.pool.get(id.addr))
        {
            let failures = failures.saturating_add(1);
            if failures >= self.config.failures_before_ban.get() && self.ban(torrent_id, id.addr) {
                return true;
            }
            let multiplier = 1 << (failures - 1).min(7);
            let delay = Duration::from_secs((BACKOFF_BASE_SECS * multiplier).min(BACKOFF_MAX_SECS));
            if let Some(torrent) = self.torrents.get_mut(&torrent_id) {
                torrent
                    .pool
                    .defer(id.addr, failures, now.checked_add(delay));
            }
        }
        true
    }

    /// Releases an established connection or cancels a half-open attempt without a failure.
    /// Call only after the underlying connection or attempt has stopped.
    pub fn on_closed(&mut self, id: ConnectionId) -> bool {
        let Some(connection) = self.release(id) else {
            return false;
        };
        if let Some(torrent) = connection.torrent.and_then(|id| self.torrents.get_mut(&id)) {
            torrent.pool.set_state(id.addr, PeerState::Ready);
        }
        true
    }

    /// Bans an endpoint within the torrent until unbanned, evicted from the bounded
    /// ban history or the torrent is removed. If the session budget is full, a ban
    /// can only replace an old ban in a full per-torrent history.
    /// The caller closes any live connection.
    pub fn ban(&mut self, id: TorrentId, addr: SocketAddr) -> bool {
        let addr = normalize(addr);
        let Some(torrent) = self.torrents.get_mut(&id) else {
            return false;
        };
        let previous_bans = torrent.pool.banned_len();
        let previous_candidates = torrent.pool.len();
        if !valid_endpoint(addr)
            || (self.ban_count >= self.pool_limits.bans
                && previous_bans < self.config.ban_limit.get())
            || !torrent.pool.ban(addr, self.config.ban_limit)
        {
            return false;
        }
        self.ban_count += torrent.pool.banned_len() - previous_bans;
        self.candidate_count -= previous_candidates - torrent.pool.len();
        self.candidates_by_endpoint.remove(addr, id);
        true
    }

    /// Removes a ban. The endpoint can rejoin the pool on its next discovery.
    pub fn unban(&mut self, id: TorrentId, addr: SocketAddr) -> bool {
        let removed = self
            .torrents
            .get_mut(&id)
            .is_some_and(|torrent| torrent.pool.unban(normalize(addr)));
        self.ban_count -= usize::from(removed);
        removed
    }

    /// Earliest instant when time alone can allow a new dial. An already-eligible
    /// dial yields the last supplied time; no work or a full budget yields None.
    pub fn next_deadline(&self) -> Option<Instant> {
        if !self.can_dial() {
            return None;
        }

        let now = self.bucket.now()?;
        let token_ready = self.bucket.next_token()?;
        let mut earliest = None;
        for torrent in self.torrents.values().filter(|t| t.occupied < t.target) {
            if torrent.pool.best_ready().is_some() {
                return Some(token_ready);
            }
            if let Some(retry) = torrent.pool.next_retry() {
                let ready = retry.max(now).max(token_ready);
                if ready == token_ready {
                    return Some(ready);
                }
                earliest = Some(earliest.map_or(ready, |old: Instant| old.min(ready)));
            }
        }
        earliest
    }

    pub fn stats(&self) -> Stats {
        Stats {
            torrents: self.torrents.len(),
            half_open: self.half_open,
            connected: self.connections.len() - self.half_open,
            attempts: self.attempts,
            failures: self.failures,
            candidates: self.candidate_count,
            banned: self.ban_count,
        }
    }

    pub fn torrent_stats(&self, id: TorrentId) -> Option<TorrentStats> {
        let torrent = self.torrents.get(&id)?;
        Some(TorrentStats {
            target: torrent.target,
            candidates: torrent.pool.len(),
            banned: torrent.pool.banned_len(),
            half_open: torrent.half_open,
            connected: torrent.occupied - torrent.half_open,
        })
    }

    fn can_dial(&self) -> bool {
        self.half_open < self.config.half_open_limit
            && self.connections.len() < self.config.global_limit
            && self.last_serial < u64::MAX
    }

    fn reserve(
        &mut self,
        id: TorrentId,
        addr: SocketAddr,
        half_open: bool,
    ) -> Option<ConnectionId> {
        let serial = self.last_serial.checked_add(1)?;
        let torrent = self.torrents.get_mut(&id)?;
        let std::collections::hash_map::Entry::Vacant(entry) = self.connections.entry(addr) else {
            return None;
        };
        entry.insert(Connection {
            serial,
            torrent: Some(id),
            half_open,
        });
        self.last_serial = serial;
        self.half_open += usize::from(half_open);
        torrent.occupied += 1;
        torrent.half_open += usize::from(half_open);
        torrent.pool.set_state(addr, PeerState::Active);
        if half_open {
            torrent.last_attempt = serial;
        } else {
            torrent.pool.reset_failures(addr);
        }
        self.set_endpoint_reserved(addr, Some(id), true);
        Some(ConnectionId { addr, serial })
    }

    fn release(&mut self, id: ConnectionId) -> Option<Connection> {
        let std::collections::hash_map::Entry::Occupied(entry) = self.connections.entry(id.addr)
        else {
            return None;
        };
        if entry.get().serial != id.serial {
            return None;
        }
        let connection = entry.remove();
        let half_open = usize::from(connection.half_open);
        self.half_open -= half_open;
        if let Some(torrent) = connection.torrent.and_then(|id| self.torrents.get_mut(&id)) {
            torrent.occupied -= 1;
            torrent.half_open -= half_open;
        }
        self.set_endpoint_reserved(id.addr, connection.torrent, false);
        Some(connection)
    }

    fn set_endpoint_reserved(
        &mut self,
        addr: SocketAddr,
        owner: Option<TorrentId>,
        reserved: bool,
    ) {
        // The owner handles its state through the connection lifecycle.
        for &id in self.candidates_by_endpoint.torrents(addr) {
            if Some(id) != owner
                && let Some(torrent) = self.torrents.get_mut(&id)
            {
                torrent.pool.set_reserved(addr, reserved);
            }
        }
    }
}
