use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::time::{Duration, Instant};

use super::{HolepunchMessage, endpoint_key, is_valid_endpoint, wire_addr};

/// Local bounds and timing for incoming connect messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TargetConfig {
    /// Maximum total number of uTP attempts in flight across all relays.
    pub max_pending: usize,
    /// Maximum total number of pending and recently attempted endpoints.
    pub max_tracked: usize,
    /// Time from the start of an attempt for which repeats are suppressed.
    pub dedupe_window: Duration,
}

impl Default for TargetConfig {
    fn default() -> Self {
        Self {
            max_pending: 16,
            max_tracked: 256,
            dedupe_window: Duration::from_secs(10),
        }
    }
}

/// Work returned to the caller after admitting an inbound connect message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TargetAction {
    /// Start a uTP connection to this endpoint immediately.
    ConnectUtp(SocketAddr),
}

#[derive(Debug)]
struct Attempt {
    started_at: Instant,
    pending: bool,
}

/// Bounds and deduplicates uTP attempts triggered by BEP 55 connect messages.
///
/// Share an instance across all eligible relay connections for a global cap in
/// that scope. Supply monotonic times and report attempt ends through [`Self::finish`].
#[derive(Debug, Default)]
pub struct Target {
    config: TargetConfig,
    attempts: HashMap<SocketAddr, Attempt>,
    pending: usize,
}

impl Target {
    /// Creates a target with custom bounds. Limits and durations must be
    /// nonzero, and `max_tracked` must be at least `max_pending`.
    #[must_use]
    pub fn with_config(config: TargetConfig) -> Option<Self> {
        if config.max_pending == 0
            || config.max_tracked < config.max_pending
            || config.dedupe_window.is_zero()
        {
            return None;
        }
        Some(Self {
            config,
            ..Self::default()
        })
    }

    /// Handles a message from an eligible relay that negotiated `ut_holepunch`.
    ///
    /// The caller supplies the existing-connection check for the advertised endpoint
    /// and applies any extra endpoint policy before calling. Provide the relay
    /// connection IP in `same_family_as` to enforce address-family matching.
    /// Start uTP immediately when an action is returned so both peers' attempts can
    /// overlap. A full cap or a suppressed message is ignored silently.
    #[must_use]
    pub fn on_message(
        &mut self,
        message: HolepunchMessage,
        already_connected: bool,
        same_family_as: Option<IpAddr>,
        now: Instant,
    ) -> Option<TargetAction> {
        let HolepunchMessage::Connect(endpoint) = message else {
            return None;
        };
        if already_connected
            || self.pending >= self.config.max_pending
            || !is_valid_endpoint(endpoint, same_family_as)
        {
            return None;
        }
        let key = endpoint_key(endpoint);
        let window = self.config.dedupe_window;
        let keep = |attempt: &Attempt| {
            attempt.pending || now.saturating_duration_since(attempt.started_at) < window
        };
        if let Some(attempt) = self.attempts.get(&key) {
            if keep(attempt) {
                return None;
            }
        } else if self.attempts.len() >= self.config.max_tracked {
            self.attempts.retain(|_, attempt| keep(attempt));
            if self.attempts.len() >= self.config.max_tracked {
                return None;
            }
        }
        self.attempts.insert(
            key,
            Attempt {
                started_at: now,
                pending: true,
            },
        );
        self.pending += 1;
        Some(TargetAction::ConnectUtp(wire_addr(endpoint)))
    }

    /// Releases a slot once the caller's dial has ended.
    ///
    /// Call once for each admitted attempt, including immediate failure, timeout
    /// or cancellation. A pending attempt holds its slot until this call. Its
    /// deduplication window is still measured from the time it was admitted.
    pub fn finish(&mut self, endpoint: SocketAddr, now: Instant) {
        let key = endpoint_key(endpoint);
        let Some(attempt) = self.attempts.get_mut(&key) else {
            return;
        };
        if attempt.pending {
            self.pending -= 1;
            attempt.pending = false;
            if now.saturating_duration_since(attempt.started_at) >= self.config.dedupe_window {
                self.attempts.remove(&key);
            }
        }
    }

    /// Number of admitted attempts awaiting completion.
    #[must_use]
    pub fn pending_count(&self) -> usize {
        self.pending
    }

    /// Number of remembered endpoints, including any expired history awaiting reuse.
    #[must_use]
    pub fn tracked_count(&self) -> usize {
        self.attempts.len()
    }
}
