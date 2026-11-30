use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use super::{ErrorCode, HolepunchMessage, endpoint_key, is_valid_endpoint};

/// The relay's lookup result for a rendezvous target.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TargetStatus {
    /// The target endpoint is invalid according to the caller's endpoint policy.
    Invalid,
    /// The target is an endpoint of the relay or resolves to the initiating connection.
    SelfEndpoint,
    /// The relay has no connection to the target in this torrent.
    Disconnected,
    /// The target has an established connection in this torrent.
    Connected {
        /// Whether the target negotiated `ut_holepunch` on that connection.
        supports_holepunch: bool,
    },
}

/// Messages to send in response to a rendezvous.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelayDecision {
    /// Send a connect to each peer with the other peer's endpoint.
    ConnectBoth {
        /// Message for the initiating peer.
        to_initiator: HolepunchMessage,
        /// Message for the target peer.
        to_target: HolepunchMessage,
    },
    /// Send an error to the initiating peer only.
    Reply(HolepunchMessage),
}

/// Decides how to relay a rendezvous using the caller's lookup for `target`.
///
/// Only call this for initiators that negotiated `ut_holepunch`. Pass the initiating
/// connection's observed endpoint and use [`TargetStatus::SelfEndpoint`] for a relay
/// address or any alias of the initiator that the caller recognizes. For rate
/// limiting and optional family enforcement, use [`Relay`].
#[must_use]
pub fn relay_rendezvous(
    initiator: SocketAddr,
    target: SocketAddr,
    status: TargetStatus,
) -> RelayDecision {
    decide(initiator, target, status, false)
}

fn decide(
    initiator: SocketAddr,
    target: SocketAddr,
    status: TargetStatus,
    require_matching_families: bool,
) -> RelayDecision {
    let same_family_as = require_matching_families.then_some(initiator.ip());
    let code = match status {
        _ if endpoint_key(initiator) == endpoint_key(target) => ErrorCode::NoSelf,
        TargetStatus::SelfEndpoint => ErrorCode::NoSelf,
        TargetStatus::Invalid => ErrorCode::NoSuchPeer,
        _ if !is_valid_endpoint(initiator, None) || !is_valid_endpoint(target, same_family_as) => {
            ErrorCode::NoSuchPeer
        }
        TargetStatus::Disconnected => ErrorCode::NotConnected,
        TargetStatus::Connected {
            supports_holepunch: false,
        } => ErrorCode::NoSupport,
        TargetStatus::Connected {
            supports_holepunch: true,
        } => {
            return RelayDecision::ConnectBoth {
                to_initiator: HolepunchMessage::Connect(target),
                to_target: HolepunchMessage::Connect(initiator),
            };
        }
    };
    RelayDecision::Reply(HolepunchMessage::Error { target, code })
}

/// Local bounds and timing for relayed rendezvous requests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RelayConfig {
    /// Maximum number of initiators whose requests have active rate windows.
    pub max_initiators: usize,
    /// Maximum requests processed per initiator in a fixed window.
    pub max_requests_per_window: usize,
    /// Window duration, measured from the first admitted request of each initiator.
    pub window: Duration,
}

impl Default for RelayConfig {
    fn default() -> Self {
        Self {
            max_initiators: 512,
            max_requests_per_window: 8,
            window: Duration::from_secs(60),
        }
    }
}

/// Rate-limits and handles incoming rendezvous requests.
///
/// Use a stable caller-owned key per initiating peer and supply monotonic times.
/// Use the same instance for all connections that share a relay budget.
#[derive(Debug)]
pub struct Relay<K> {
    config: RelayConfig,
    requests: HashMap<K, usize>,
    windows: VecDeque<(Instant, K)>,
}

impl<K> Default for Relay<K> {
    fn default() -> Self {
        Self {
            config: RelayConfig::default(),
            requests: HashMap::new(),
            windows: VecDeque::new(),
        }
    }
}

impl<K: Copy + Eq + Hash> Relay<K> {
    /// Creates a relay with custom bounds. All limits and durations must be nonzero.
    #[must_use]
    pub fn with_config(config: RelayConfig) -> Option<Self> {
        if config.max_initiators == 0
            || config.max_requests_per_window == 0
            || config.window.is_zero()
        {
            return None;
        }
        Some(Self {
            config,
            ..Self::default()
        })
    }

    /// Handles a message from a peer that negotiated `ut_holepunch`.
    ///
    /// Pass the initiator's observed endpoint. Set `require_matching_families` to
    /// require both peers' endpoints to use the same effective IP family. Use
    /// [`is_valid_endpoint`] and [`TargetStatus::Invalid`] if the family or policy
    /// must be checked against additional caller-owned connection information.
    /// Every admitted rendezvous consumes quota, including ones that produce errors.
    /// Returns `None` for other messages, exhausted peer quota or full tracking state.
    /// The caller ignores these cases silently.
    #[must_use]
    pub fn on_message(
        &mut self,
        peer: K,
        initiator: SocketAddr,
        message: HolepunchMessage,
        status: TargetStatus,
        require_matching_families: bool,
        now: Instant,
    ) -> Option<RelayDecision> {
        let HolepunchMessage::Rendezvous(target) = message else {
            return None;
        };
        if !self.admit(peer, now) {
            return None;
        }
        Some(decide(initiator, target, status, require_matching_families))
    }

    /// Number of remembered peer windows. Expiration runs on incoming rendezvous.
    #[must_use]
    pub fn tracked_initiators(&self) -> usize {
        self.requests.len()
    }

    fn admit(&mut self, peer: K, now: Instant) -> bool {
        while let Some(&(started_at, peer)) = self.windows.front() {
            if now.saturating_duration_since(started_at) < self.config.window {
                break;
            }
            self.windows.pop_front();
            self.requests.remove(&peer);
        }
        if let Some(requests) = self.requests.get_mut(&peer) {
            if *requests >= self.config.max_requests_per_window {
                return false;
            }
            *requests += 1;
            return true;
        }
        if self.requests.len() >= self.config.max_initiators {
            return false;
        }
        self.requests.insert(peer, 1);
        self.windows.push_back((now, peer));
        true
    }
}
