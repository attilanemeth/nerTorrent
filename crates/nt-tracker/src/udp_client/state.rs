//! Clock-independent tracker retry and response state.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use crate::udp::{ConnectionId, UdpResponse};

use super::{UdpTrackerConfig, UdpTrackerError};

#[cfg(test)]
mod tests;

pub(super) struct Cache {
    entries: HashMap<SocketAddr, ConnectionId>,
    capacity: usize,
    ttl: Duration,
}

impl Cache {
    pub(super) fn new(config: &UdpTrackerConfig) -> Self {
        Self {
            entries: HashMap::new(),
            capacity: config.max_cached_endpoints,
            ttl: config.connection_id_ttl,
        }
    }

    pub(super) fn is_valid(&self, id: ConnectionId, now: Instant) -> bool {
        now.checked_duration_since(id.obtained)
            .is_some_and(|age| age < self.ttl)
    }

    pub(super) fn get(&self, endpoint: SocketAddr, now: Instant) -> Option<ConnectionId> {
        self.entries
            .get(&endpoint)
            .copied()
            .filter(|id| self.is_valid(*id, now))
    }

    pub(super) fn insert(&mut self, endpoint: SocketAddr, id: ConnectionId) {
        if self.entries.len() == self.capacity
            && !self.entries.contains_key(&endpoint)
            && let Some((&oldest, _)) = self.entries.iter().min_by_key(|(_, id)| id.obtained)
        {
            self.entries.remove(&oldest);
        }
        self.entries.insert(endpoint, id);
    }

    pub(super) fn invalidate(&mut self, endpoint: SocketAddr, id: ConnectionId) {
        if self.entries.get(&endpoint) == Some(&id) {
            self.entries.remove(&endpoint);
        }
    }
}

enum Phase {
    Ready,
    Waiting { since: Instant, delay: Duration },
    RegistrationBlocked,
}

pub(super) struct Retry {
    n: u32,
    phase: Phase,
    sent: bool,
    local_wait_since: Option<Instant>,
}

impl Retry {
    pub(super) fn new(n: u32) -> Self {
        Self {
            n,
            phase: Phase::Ready,
            sent: false,
            local_wait_since: None,
        }
    }

    pub(super) fn attempt(&self) -> u32 {
        self.n
    }

    pub(super) fn has_sent(&self) -> bool {
        self.sent
    }

    pub(super) fn is_waiting(&self) -> bool {
        matches!(self.phase, Phase::Waiting { .. })
    }

    pub(super) fn clear_backpressure(&mut self) {
        self.local_wait_since = None;
    }

    pub(super) fn restart_wire(&mut self) {
        self.phase = Phase::Ready;
        self.sent = false;
    }

    pub(super) fn advance(
        &mut self,
        config: &UdpTrackerConfig,
    ) -> Result<Duration, UdpTrackerError> {
        self.n += 1;
        self.timeout(config)
    }

    fn timeout(&self, config: &UdpTrackerConfig) -> Result<Duration, UdpTrackerError> {
        config
            .retransmit
            .timeout(self.n)
            .ok_or(UdpTrackerError::Timeout)
    }

    pub(super) fn check_local_timeout(
        &self,
        now: Instant,
        config: &UdpTrackerConfig,
    ) -> Result<(), UdpTrackerError> {
        if self
            .local_wait_since
            .is_some_and(|since| now.duration_since(since) >= config.backpressure_timeout)
        {
            return Err(UdpTrackerError::Backpressure);
        }
        Ok(())
    }

    /// Returns the wire timeout to start once the mux accepts the packet.
    pub(super) fn ready(
        &mut self,
        now: Instant,
        config: &UdpTrackerConfig,
        on_tick: bool,
    ) -> Result<Option<Duration>, UdpTrackerError> {
        self.check_local_timeout(now, config)?;
        match self.phase {
            Phase::Ready => {}
            Phase::Waiting { since, delay } => {
                if now.duration_since(since) < delay {
                    return Ok(None);
                }
                self.phase = Phase::Ready;
                return self.advance(config).map(Some);
            }
            Phase::RegistrationBlocked if !on_tick => return Ok(None),
            // The mux can acknowledge the retried registration between ticks.
            Phase::RegistrationBlocked => self.phase = Phase::Ready,
        }
        self.timeout(config).map(Some)
    }

    pub(super) fn sent(&mut self, now: Instant, delay: Duration) {
        self.sent = true;
        self.phase = Phase::Waiting { since: now, delay };
        self.clear_backpressure();
    }

    pub(super) fn waiting_for_mux(&mut self, now: Instant) {
        self.local_wait_since.get_or_insert(now);
    }

    pub(super) fn registration_blocked(&mut self, now: Instant) {
        self.waiting_for_mux(now);
        self.phase = Phase::RegistrationBlocked;
    }
}

pub(super) enum Expected {
    Connect,
    Announce,
    Scrape,
}

impl Expected {
    pub(super) fn matches(&self, transaction_id: u32, response: &UdpResponse) -> bool {
        if transaction_id != response.transaction_id() {
            return false;
        }
        matches!(
            (self, response),
            (_, UdpResponse::Error { .. })
                | (Self::Connect, UdpResponse::Connect { .. })
                | (Self::Announce, UdpResponse::Announce { .. })
                | (Self::Scrape, UdpResponse::Scrape { .. })
        )
    }
}

pub(super) fn tracker_result(response: UdpResponse) -> Result<UdpResponse, UdpTrackerError> {
    match response {
        UdpResponse::Error { message, .. } => Err(UdpTrackerError::TrackerFailure(message)),
        response => Ok(response),
    }
}
