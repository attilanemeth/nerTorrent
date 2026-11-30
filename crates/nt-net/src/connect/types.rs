use std::net::{SocketAddr, SocketAddrV4, SocketAddrV6};
use std::num::{NonZeroU32, NonZeroUsize};

use super::priority::{bep40_priority, normalize};

/// Starting connection target for a desktop torrent.
pub const DEFAULT_TORRENT_TARGET: usize = 100;

/// Caller-assigned torrent identifier.
pub type TorrentId = u64;

/// Identifies one reservation. Use it for all events until the connection closes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConnectionId {
    pub(super) addr: SocketAddr,
    pub(super) serial: u64,
}

/// Scheduling class. Downloads get the first opportunity to fill their targets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum TorrentPriority {
    Downloading,
    Seeding,
}

/// Where a candidate endpoint was discovered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    Tracker,
    Dht,
    Pex,
    Incoming,
}

/// All sources that advertised an endpoint while it was retained.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Sources(u8);

impl Sources {
    pub(super) const fn from_source(source: Source) -> Self {
        Self(1 << source as u8)
    }

    pub const fn contains(self, source: Source) -> bool {
        self.0 & Self::from_source(source).0 != 0
    }

    pub(super) fn insert(&mut self, source: Source) {
        self.0 |= Self::from_source(source).0;
    }
}

/// Source scores, used after canonical priority and failure count. Higher wins.
#[derive(Debug, Clone, Copy)]
pub struct SourceRanks {
    pub tracker: u8,
    pub dht: u8,
    pub pex: u8,
    pub incoming: u8,
}

impl Default for SourceRanks {
    fn default() -> Self {
        Self {
            tracker: 0,
            dht: 1,
            pex: 2,
            incoming: 3,
        }
    }
}

impl SourceRanks {
    pub(super) fn score(self, source: Source) -> u8 {
        match source {
            Source::Tracker => self.tracker,
            Source::Dht => self.dht,
            Source::Pex => self.pex,
            Source::Incoming => self.incoming,
        }
    }
}

/// BEP 11-compatible flags. Use [`Self::from_bits`] to pass PEX flags to the scheduler.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PeerFlags(u8);

impl PeerFlags {
    pub const PREFERS_ENCRYPTION: Self = Self(0x01);
    pub const SEED: Self = Self(0x02);
    pub const UTP: Self = Self(0x04);
    pub const HOLEPUNCH: Self = Self(0x08);
    pub const REACHABLE: Self = Self(0x10);

    pub const fn from_bits(bits: u8) -> Self {
        Self(bits)
    }

    pub const fn bits(self) -> u8 {
        self.0
    }

    pub const fn contains(self, flags: Self) -> bool {
        self.0 & flags.0 == flags.0
    }

    pub(super) fn insert(&mut self, flags: Self) {
        self.0 |= flags.0;
    }
}

/// Our externally visible listening endpoints for BEP 40. Use the port peers see.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExternalAddresses {
    pub ipv4: Option<SocketAddrV4>,
    pub ipv6: Option<SocketAddrV6>,
}

/// Canonical endpoints used by the scheduler. An explicit IPv4 address takes
/// precedence for ranking, but a different mapped endpoint is also local.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct LocalAddresses {
    ipv4: Option<SocketAddrV4>,
    ipv6: Option<SocketAddrV6>,
    ipv4_alias: Option<SocketAddrV4>,
}

impl From<ExternalAddresses> for LocalAddresses {
    fn from(addresses: ExternalAddresses) -> Self {
        let mut local = Self {
            ipv4: addresses.ipv4,
            ipv6: None,
            ipv4_alias: None,
        };
        match addresses.ipv6.map(SocketAddr::V6).map(normalize) {
            Some(SocketAddr::V4(mapped)) if local.ipv4.is_none() => local.ipv4 = Some(mapped),
            Some(SocketAddr::V4(mapped)) if local.ipv4 != Some(mapped) => {
                local.ipv4_alias = Some(mapped);
            }
            Some(SocketAddr::V6(native)) => local.ipv6 = Some(native),
            _ => {}
        }
        local
    }
}

impl LocalAddresses {
    pub(super) fn endpoints(self) -> impl Iterator<Item = SocketAddr> {
        [
            self.ipv4.map(SocketAddr::V4),
            self.ipv6.map(SocketAddr::V6),
            self.ipv4_alias.map(SocketAddr::V4),
        ]
        .into_iter()
        .flatten()
    }

    pub(super) fn contains(self, addr: SocketAddr) -> bool {
        self.endpoints().any(|local| local == addr)
    }

    pub(super) fn priority(self, addr: SocketAddr) -> u32 {
        let local = match addr {
            SocketAddr::V4(_) => self.ipv4.map(SocketAddr::V4),
            SocketAddr::V6(_) => self.ipv6.map(SocketAddr::V6),
        };
        // Unknown local addresses share a neutral rank and fall back to failure/source.
        local
            .and_then(|local| bep40_priority(local, addr))
            .unwrap_or_default()
    }
}

/// Limits and ranking policy for one scheduler.
#[derive(Debug, Clone)]
pub struct Config {
    /// Hard session limit, including incoming, established and half-open connections.
    pub global_limit: usize,
    /// Maximum number of outstanding outgoing handshakes.
    pub half_open_limit: usize,
    /// Token refill rate. Zero disables outgoing dials.
    pub attempts_per_second: u32,
    /// Token capacity and initial balance. One spaces out dials at the configured rate.
    /// Zero disables outgoing dials.
    pub attempt_burst: u32,
    /// Maximum retained candidate records per torrent. Zero disables storing candidates.
    pub candidate_limit: usize,
    /// Number of consecutive failed dials before a peer is banned for this torrent.
    pub failures_before_ban: NonZeroU32,
    /// Maximum bans remembered per torrent. Older bans are dropped when full.
    pub ban_limit: NonZeroUsize,
    pub source_ranks: SourceRanks,
    pub external_addresses: ExternalAddresses,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            global_limit: 500,
            half_open_limit: 100,
            attempts_per_second: 30,
            attempt_burst: 1,
            candidate_limit: 3000,
            failures_before_ban: NonZeroU32::new(3).unwrap_or(NonZeroU32::MIN),
            ban_limit: NonZeroUsize::new(3000).unwrap_or(NonZeroUsize::MIN),
            source_ranks: SourceRanks::default(),
            external_addresses: ExternalAddresses::default(),
        }
    }
}

/// Suggested initial transport. The caller owns fallback and transport policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportHint {
    Tcp,
    Utp,
}

/// One outgoing dial, with the merged discovery information for its endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectRequest {
    pub connection: ConnectionId,
    pub torrent: TorrentId,
    pub addr: SocketAddr,
    pub transport_hint: TransportHint,
    pub encryption_hint: bool,
    pub flags: PeerFlags,
    pub sources: Sources,
}

/// Failure categories for outgoing attempts. Each uses the same retry policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureReason {
    Timeout,
    Transport,
    Handshake,
}

/// Cumulative dial outcomes, including attempts that completed after torrent removal.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Failures {
    pub timeout: u64,
    pub transport: u64,
    pub handshake: u64,
}

impl Failures {
    pub(super) fn record(&mut self, reason: FailureReason) {
        let count = match reason {
            FailureReason::Timeout => &mut self.timeout,
            FailureReason::Transport => &mut self.transport,
            FailureReason::Handshake => &mut self.handshake,
        };
        *count = count.saturating_add(1);
    }
}

/// Session-level gauges and lifetime counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    pub torrents: usize,
    pub candidates: usize,
    pub banned: usize,
    pub half_open: usize,
    pub connected: usize,
    pub attempts: u64,
    pub failures: Failures,
}

/// Current scheduling state for one torrent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TorrentStats {
    pub target: usize,
    pub candidates: usize,
    pub banned: usize,
    pub half_open: usize,
    pub connected: usize,
}
