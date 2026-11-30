//! Packetization-layer path MTU discovery for uTP.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use crate::packet::{HEADER_LEN, MIN_PROBE_PADDING};

/// Default initial DATA payload, after IPv6, UDP and uTP headers in a 1280-byte IP packet.
pub const SAFE_PAYLOAD_SIZE: usize = 1280 - 40 - 8 - HEADER_LEN;

/// Largest DATA payload supported by the transport.
pub const MAX_PAYLOAD_SIZE: usize = 16 * 1024;

const STANDARD_PAYLOAD_SIZE: usize = 1500 - 40 - 8 - HEADER_LEN;
pub(crate) const BLACK_HOLE_FALLBACK_TIMEOUTS: u8 = 2;
pub(crate) const BLACK_HOLE_RESET_TIMEOUTS: u8 = 3;
const REPROBE_DELAY: Duration = Duration::from_secs(60);
const MAX_REPROBE_DELAY: Duration = Duration::from_secs(600);

/// Payload bounds for automatic path MTU discovery.
///
/// Keep non-loopback link MTUs at 1500 bytes or lower unless the UDP socket
/// verifies that fragmentation is disabled. Use [`Self::from_link_mtu`] with
/// the actual IP header length. An ACK confirms that a probe fit the path only
/// when IP fragmentation is disabled.
///
/// Probes use DATA carrying ordinary stream bytes and skippable BEP 29
/// extension padding. They are sent during bulk writes when the congestion
/// window has room for the candidate. The peer does not need to negotiate this mode.
/// Once a jumbo probe is lost, discovery tries standard-sized datagrams first
/// and backs off before trying jumbo sizes again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PmtuConfig {
    /// Initial and fallback payload, clamped to 1 through the smaller of
    /// [`SAFE_PAYLOAD_SIZE`] and the configured maximum.
    pub initial_payload_size: usize,
    /// Largest payload to probe, clamped to 1 through 16 KiB.
    pub max_payload_size: usize,
}

impl PmtuConfig {
    /// Uses the IPv6-safe initial size and the supplied payload ceiling.
    pub const fn new(max_payload_size: usize) -> Self {
        Self {
            initial_payload_size: SAFE_PAYLOAD_SIZE,
            max_payload_size,
        }
    }

    /// Converts a link IP MTU to a payload ceiling using the caller's IP header
    /// length (usually 20 bytes for IPv4 or 40 for IPv6).
    /// Returns `None` if the MTU cannot carry the headers and one byte of DATA.
    pub const fn from_link_mtu(link_mtu: usize, ip_header_bytes: usize) -> Option<Self> {
        match link_mtu
            .saturating_sub(ip_header_bytes)
            .saturating_sub(8 + HEADER_LEN)
        {
            0 => None,
            ceiling => Some(Self::new(ceiling)),
        }
    }

    /// Conservative ceiling for a socket-managed connection. macOS's default
    /// lo0 MTU counts IP and UDP headers. A 16 KiB DATA probe exceeds it and
    /// can fail with EMSGSIZE on a don't-fragment socket, triggering fallback.
    pub(crate) fn socket_payload_ceiling(remote: SocketAddr) -> usize {
        let ip = remote.ip().to_canonical();
        if cfg!(target_os = "macos") && ip.is_loopback() {
            let ip_header = if ip.is_ipv4() { 20 } else { 40 };
            16 * 1024 - ip_header - 8 - HEADER_LEN
        } else {
            MAX_PAYLOAD_SIZE
        }
    }
}

#[derive(Debug)]
pub(crate) struct Search {
    max_ceiling: usize,
    ceiling: usize,
    floor: usize,
    bisect: bool,
    pending: bool,
    reprobe_at: Option<Instant>,
    reprobe_ceiling: usize,
    reprobe_delay: Duration,
    rejected_confirmed_size: Option<usize>,
}

impl Search {
    pub(crate) fn new(config: PmtuConfig) -> (Self, usize) {
        let ceiling = config.max_payload_size.clamp(1, MAX_PAYLOAD_SIZE);
        let floor = config
            .initial_payload_size
            .clamp(1, ceiling.min(SAFE_PAYLOAD_SIZE));
        (
            Self {
                max_ceiling: ceiling,
                ceiling,
                floor,
                bisect: false,
                pending: false,
                reprobe_at: None,
                reprobe_ceiling: ceiling,
                reprobe_delay: REPROBE_DELAY,
                rejected_confirmed_size: None,
            },
            floor,
        )
    }

    pub(crate) fn candidate(&mut self, confirmed: usize, now: Instant) -> Option<usize> {
        if self.reprobe_at.is_some_and(|deadline| deadline <= now) && !self.pending {
            self.ceiling = if self.reprobe_ceiling > confirmed.max(STANDARD_PAYLOAD_SIZE) {
                self.reprobe_ceiling.min(self.max_ceiling)
            } else {
                self.max_ceiling
            };
            self.bisect = self.ceiling != self.max_ceiling;
            self.reprobe_ceiling = self.max_ceiling;
            self.reprobe_at = None;
        }
        let minimum = MIN_PROBE_PADDING + 1;
        if self.pending || self.ceiling < minimum || self.ceiling <= confirmed {
            return None;
        }
        Some(if self.bisect {
            (confirmed + (self.ceiling - confirmed).div_ceil(2)).max(minimum)
        } else {
            self.ceiling
        })
    }

    pub(crate) fn ceiling(&self) -> usize {
        self.ceiling
    }

    pub(crate) fn floor(&self) -> usize {
        self.floor
    }

    pub(crate) fn retry_config(&self) -> PmtuConfig {
        PmtuConfig {
            initial_payload_size: self.floor,
            max_payload_size: self.max_ceiling,
        }
    }

    pub(crate) fn sent(&mut self) {
        self.pending = true;
    }

    pub(crate) fn acked(&mut self, size: usize, now: Instant) -> Option<usize> {
        if !std::mem::take(&mut self.pending) {
            return None;
        }
        self.rejected_confirmed_size = None;
        if size == self.max_ceiling {
            self.reprobe_delay = REPROBE_DELAY;
        } else if size == self.ceiling && self.reprobe_at.is_none() {
            self.back_off(now);
        }
        Some(size)
    }

    pub(crate) fn lost(&mut self, size: usize, confirmed: usize, now: Instant) {
        if std::mem::take(&mut self.pending) {
            if size > STANDARD_PAYLOAD_SIZE {
                self.ceiling = self.ceiling.min(STANDARD_PAYLOAD_SIZE);
                self.bisect = false;
                self.reprobe_ceiling = size - 1;
                self.back_off(now);
            } else {
                self.ceiling = self.ceiling.min(size - 1);
                self.bisect = true;
                if self.ceiling <= confirmed.max(MIN_PROBE_PADDING) && self.reprobe_at.is_none() {
                    self.back_off(now);
                }
            }
        }
    }

    /// Applies a local send failure after converting the datagram length to a DATA size.
    /// Returns the new confirmed size and the upper bound on any packet sent on this path.
    pub(crate) fn reject(
        &mut self,
        size: usize,
        confirmed: usize,
        now: Instant,
    ) -> Option<(usize, usize)> {
        if size > self.max_ceiling {
            return None;
        }
        if size <= confirmed && self.rejected_confirmed_size.replace(size) != Some(size) {
            return None;
        }
        // The kernel's rejection still applies when timer-driven probing resumes.
        self.max_ceiling = size - 1;
        self.ceiling = self.ceiling.min(self.max_ceiling);
        self.bisect = true;
        if size > confirmed {
            return Some((confirmed, self.max_ceiling));
        }
        self.rejected_confirmed_size = None;
        self.floor = self.floor.min(self.max_ceiling);
        self.fall_back(confirmed, now);
        Some((self.floor, self.max_ceiling))
    }

    pub(crate) fn cancel_probe(&mut self) {
        self.pending = false;
    }

    pub(crate) fn fall_back(&mut self, confirmed: usize, now: Instant) {
        self.cancel_probe();
        self.ceiling = self.ceiling.min(self.floor);
        self.reprobe_ceiling = (confirmed - 1).min(self.max_ceiling);
        self.back_off(now);
    }

    fn back_off(&mut self, now: Instant) {
        self.reprobe_at = now.checked_add(self.reprobe_delay);
        self.reprobe_delay = (self.reprobe_delay * 2).min(MAX_REPROBE_DELAY);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jumbo_discovery_resumes_with_increasing_backoff() {
        let now = Instant::now();
        let (mut search, floor) = Search::new(PmtuConfig::new(MAX_PAYLOAD_SIZE));

        assert_eq!(search.candidate(floor, now), Some(MAX_PAYLOAD_SIZE));
        search.sent();
        search.lost(MAX_PAYLOAD_SIZE, floor, now);
        assert_eq!(search.candidate(floor, now), Some(STANDARD_PAYLOAD_SIZE));
        search.sent();
        assert_eq!(
            search.acked(STANDARD_PAYLOAD_SIZE, now),
            Some(STANDARD_PAYLOAD_SIZE)
        );

        let again = now + REPROBE_DELAY;
        assert_eq!(
            search.candidate(STANDARD_PAYLOAD_SIZE, again - Duration::from_millis(1)),
            None
        );
        let smaller = search
            .candidate(STANDARD_PAYLOAD_SIZE, again)
            .expect("smaller jumbo probe");
        assert!((STANDARD_PAYLOAD_SIZE + 1..MAX_PAYLOAD_SIZE).contains(&smaller));
        search.sent();
        search.lost(smaller, STANDARD_PAYLOAD_SIZE, again);
        assert_eq!(
            search.candidate(STANDARD_PAYLOAD_SIZE, again + REPROBE_DELAY),
            None
        );
        let next = search
            .candidate(STANDARD_PAYLOAD_SIZE, again + REPROBE_DELAY * 2)
            .expect("next jumbo probe");
        assert!((STANDARD_PAYLOAD_SIZE + 1..smaller).contains(&next));
    }

    #[test]
    fn fallback_preserves_the_configured_ceiling_for_a_new_stream() {
        let now = Instant::now();
        let (mut search, floor) = Search::new(PmtuConfig::new(MAX_PAYLOAD_SIZE));
        search.fall_back(MAX_PAYLOAD_SIZE, now);
        assert_eq!(search.candidate(floor, now), None);
        let next = search
            .candidate(floor, now + REPROBE_DELAY)
            .expect("probe after DATA loss");
        assert!((floor + 1..MAX_PAYLOAD_SIZE).contains(&next));
        assert_eq!(search.retry_config(), PmtuConfig::new(MAX_PAYLOAD_SIZE));
    }

    #[test]
    fn discovery_retries_when_even_the_smallest_probe_is_lost() {
        let now = Instant::now();
        let ceiling = SAFE_PAYLOAD_SIZE + 1;
        let (mut search, floor) = Search::new(PmtuConfig::new(ceiling));
        assert_eq!(search.candidate(floor, now), Some(ceiling));
        search.sent();
        search.lost(ceiling, floor, now);
        assert_eq!(search.candidate(floor, now), None);
        assert_eq!(search.candidate(floor, now + REPROBE_DELAY), Some(ceiling));
    }
}
