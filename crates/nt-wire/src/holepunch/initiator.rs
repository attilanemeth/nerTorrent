use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use super::{ErrorCode, HolepunchMessage, wire_addr};

/// Local bounds and timing for initiated rendezvous requests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HolepunchConfig {
    /// Maximum number of pending rendezvous requests.
    pub max_pending: usize,
    /// Maximum number of pending and backing-off targets combined. Each pending
    /// request reserves room to remember a failure until its backoff expires.
    pub max_tracked: usize,
    /// Time after sending a rendezvous at which the relay's response expires.
    pub response_timeout: Duration,
    /// Time from a reported failure before another request to that target is allowed.
    pub failure_backoff: Duration,
}

impl Default for HolepunchConfig {
    fn default() -> Self {
        Self {
            max_pending: 16,
            max_tracked: 256,
            response_timeout: Duration::from_secs(10),
            failure_backoff: Duration::from_secs(60),
        }
    }
}

/// Why a rendezvous request could not be started.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StartError {
    /// There is already an outstanding request for the target, possibly via another relay.
    #[error("holepunch rendezvous is already pending for target")]
    AlreadyPending,
    /// The target recently failed a rendezvous.
    #[error("holepunch target is in backoff")]
    Backoff,
    /// The pending or total target limit has been reached.
    #[error("holepunch rendezvous capacity exhausted")]
    AtCapacity,
}

/// Outcome of an unsuccessful rendezvous request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    /// The relay rejected the request with this code.
    Relay(ErrorCode),
    /// The relay did not respond before the deadline.
    TimedOut,
}

/// Work or a failure notification returned to the caller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action<R> {
    /// Send a BEP 55 message on the selected relay connection.
    Send {
        /// Caller-supplied key for the connection to the relay.
        relay: R,
        /// Payload to send under the relay's advertised extension id.
        message: HolepunchMessage,
    },
    /// Start the simultaneous uTP connection to this endpoint.
    ConnectUtp(SocketAddr),
    /// The rendezvous failed and the target is in backoff.
    Failed {
        /// Requested target endpoint.
        target: SocketAddr,
        /// Failure reported by the relay or detected by the timer.
        reason: Failure,
    },
}

#[derive(Debug)]
struct Pending<R> {
    relay: R,
    sent_at: Instant,
}

/// Tracks initiated rendezvous requests, generally one instance per torrent.
/// Use a distinct relay key per connection and supply monotonic timestamps.
/// Drive [`Self::tick`] to release expired requests and report their failures.
#[derive(Debug)]
pub struct Holepunch<R> {
    config: HolepunchConfig,
    pending: HashMap<SocketAddr, Pending<R>>,
    backoff: HashMap<SocketAddr, Instant>,
}

impl<R> Default for Holepunch<R> {
    fn default() -> Self {
        Self {
            config: HolepunchConfig::default(),
            pending: HashMap::new(),
            backoff: HashMap::new(),
        }
    }
}

impl<R: Copy + Eq> Holepunch<R> {
    /// Creates an empty initiator with the default bounds and timing.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates an initiator with custom bounds. Limits and durations must be
    /// nonzero, and `max_tracked` must be at least `max_pending`.
    #[must_use]
    pub fn with_config(config: HolepunchConfig) -> Option<Self> {
        if config.max_pending == 0
            || config.max_tracked < config.max_pending
            || config.response_timeout.is_zero()
            || config.failure_backoff.is_zero()
        {
            return None;
        }
        Some(Self {
            config,
            ..Self::default()
        })
    }

    /// Number of requests still waiting for a matching relay response or timeout.
    #[must_use]
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    /// Reserves a target and starts its timer when the caller is ready to send.
    /// The caller chooses an eligible relay and validates the target as a candidate.
    /// Only the target's wire address and port are used for matching and backoff.
    pub fn start(
        &mut self,
        target: SocketAddr,
        relay: R,
        now: Instant,
    ) -> Result<Action<R>, StartError> {
        self.prune_backoff(now);
        let target = wire_addr(target);
        if self.pending.contains_key(&target) {
            return Err(StartError::AlreadyPending);
        }
        if self.backoff.contains_key(&target) {
            return Err(StartError::Backoff);
        }
        if self.pending.len() >= self.config.max_pending
            || self.pending.len() + self.backoff.len() >= self.config.max_tracked
        {
            return Err(StartError::AtCapacity);
        }
        self.pending.insert(
            target,
            Pending {
                relay,
                sent_at: now,
            },
        );
        Ok(Action::Send {
            relay,
            message: HolepunchMessage::Rendezvous(target),
        })
    }

    /// Handles a response from the selected relay for an outstanding target.
    /// A matching response at or after the deadline reports a timeout. The caller
    /// checks existing connections and endpoint policy before acting on `ConnectUtp`.
    /// A `Connect` for which we have no request may be a target-side message and is
    /// handled by the caller. BEP 55 has no request id to distinguish replies to
    /// successive requests for the same endpoint on the same relay connection.
    #[must_use]
    pub fn on_message(
        &mut self,
        relay: R,
        message: HolepunchMessage,
        now: Instant,
    ) -> Option<Action<R>> {
        let (target, failure) = match message {
            HolepunchMessage::Connect(target) => (wire_addr(target), None),
            HolepunchMessage::Error { target, code } => {
                (wire_addr(target), Some(Failure::Relay(code)))
            }
            HolepunchMessage::Rendezvous(_) => return None,
        };
        let pending = self.pending.get(&target)?;
        if pending.relay != relay {
            return None;
        }
        let failure =
            if now.saturating_duration_since(pending.sent_at) >= self.config.response_timeout {
                Some(Failure::TimedOut)
            } else {
                failure
            };
        self.pending.remove(&target);
        Some(if let Some(reason) = failure {
            self.backoff.insert(target, now);
            Action::Failed { target, reason }
        } else {
            Action::ConnectUtp(target)
        })
    }

    /// Reports expired requests and discards backoffs that have elapsed.
    /// Each request produces at most one failure and order is unspecified.
    #[must_use]
    pub fn tick(&mut self, now: Instant) -> Vec<Action<R>> {
        self.prune_backoff(now);
        let mut failures = Vec::new();
        self.pending.retain(|&target, pending| {
            if now.saturating_duration_since(pending.sent_at) < self.config.response_timeout {
                return true;
            }
            self.backoff.insert(target, now);
            failures.push(Action::Failed {
                target,
                reason: Failure::TimedOut,
            });
            false
        });
        failures
    }

    fn prune_backoff(&mut self, now: Instant) {
        self.backoff.retain(|_, &mut failed_at| {
            now.saturating_duration_since(failed_at) < self.config.failure_backoff
        });
    }
}
