use std::num::NonZeroU8;
use std::time::{Duration, Instant};

use crate::packet::HEADER_LEN;
use crate::pmtu::{MAX_PAYLOAD_SIZE, SAFE_PAYLOAD_SIZE};

pub(crate) const MAX_DATAGRAM: usize = MAX_PAYLOAD_SIZE + HEADER_LEN;

/// Caller-supplied monotonic time and wire timestamp for a packet or timer step.
#[derive(Debug, Clone, Copy)]
pub struct Time {
    /// Local monotonic time. Supply nondecreasing values per connection.
    pub now: Instant,
    /// Low 32 bits of a local microsecond clock, with a consistent origin.
    pub timestamp_microseconds: u32,
}

/// Transport settings shared by standalone connections and the UDP demultiplexer.
#[derive(Debug, Clone)]
pub struct Config {
    /// Target one-way queueing delay.
    pub target_delay: Duration,
    /// LEDBAT gain in bytes per RTT at zero queueing delay.
    pub gain: u32,
    /// Enable slow start on connection establishment and after retransmission timeouts.
    pub slow_start: bool,
    /// Initial congestion window in MSS units when slow start is enabled. Zero means one MSS.
    pub initial_cwnd_mss: usize,
    /// Minimum retransmission timeout after connecting.
    pub min_timeout: Duration,
    /// Initial SYN timeout, doubled on each retry.
    pub connect_timeout: Duration,
    /// Number of consecutive retries before a handshake or transfer fails.
    pub max_retries: u8,
    /// Maximum accepted outgoing payload bytes, including data awaiting ACKs.
    pub send_buffer_bytes: usize,
    /// Maximum unread and out-of-order incoming payload bytes combined.
    pub receive_buffer_bytes: u32,
    /// Maximum wait from the first unacknowledged in-order DATA packet.
    ///
    /// Defaults to 5 ms. A count-triggered or piggybacked ACK ends the wait early.
    /// Zero makes each DATA packet immediately eligible for acknowledgment.
    ///
    /// The ACK echoes the latest acknowledged DATA packet's arrival delay, so
    /// the receiver's wait does not bias LEDBAT. RTT samples still include it.
    pub delayed_ack_timeout: Duration,
    /// Number of in-order DATA packets that makes an ACK ready.
    /// By default, standalone connections use two and socket-managed connections
    /// use four, matching the default initial congestion window.
    pub delayed_ack_packets: Option<NonZeroU8>,
    /// DATA payload ceiling, clamped to 1 through 16 KiB. Defaults to
    /// [`SAFE_PAYLOAD_SIZE`]. A larger ceiling enables PMTU discovery on each
    /// connection. See [`crate::pmtu::PmtuConfig`] for link MTU requirements.
    pub max_payload_size: usize,
    /// Time without transmitting before sending a keepalive. Zero disables it.
    pub keepalive_interval: Duration,
    /// Maximum time without valid incoming traffic.
    pub idle_timeout: Duration,
    /// Time to retain the FIN acknowledgment after a graceful close.
    pub close_linger: Duration,
    /// Maximum simultaneously registered incoming connections after confirmation.
    pub max_incoming_connections: usize,
    /// Maximum confirmed incoming connections per remote IPv4 address or IPv6 /64
    /// awaiting handoff to the caller. Loopback is exempt.
    pub max_pending_incoming_per_ip: usize,
    /// Maximum registered incoming connections per remote IPv4 address or IPv6 /64,
    /// including half-open, handed-off and closing connections. Loopback is exempt.
    pub max_incoming_per_ip: usize,
}

/// Resource limits for incoming uTP handshakes.
#[derive(Debug, Clone, Copy)]
pub struct IncomingConfig {
    /// Absolute lifetime of a half-open connection, clamped to 1 μs through 3 s.
    pub syn_recv_timeout: Duration,
    /// Maximum STATE retransmits per half-open connection, clamped to one.
    pub state_retransmits: u8,
    /// Maximum number of half-open connections held in memory.
    pub max_half_open: usize,
    /// Maximum number of half-open connections per IPv4 address or IPv6 /64 (all UDP ports).
    pub max_half_open_per_ip: usize,
}

impl Default for IncomingConfig {
    fn default() -> Self {
        Self {
            syn_recv_timeout: Duration::from_secs(3),
            state_retransmits: 1,
            max_half_open: 64,
            max_half_open_per_ip: 4,
        }
    }
}

impl IncomingConfig {
    pub(crate) fn normalize(mut self) -> Self {
        self.syn_recv_timeout = self
            .syn_recv_timeout
            .clamp(Duration::from_micros(1), Duration::from_secs(3));
        self.state_retransmits = self.state_retransmits.min(1);
        self
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            target_delay: Duration::from_millis(100),
            gain: 3000,
            slow_start: true,
            initial_cwnd_mss: 4,
            min_timeout: Duration::from_millis(500),
            connect_timeout: Duration::from_secs(3),
            max_retries: 4,
            send_buffer_bytes: 1024 * 1024,
            receive_buffer_bytes: 1024 * 1024,
            delayed_ack_timeout: Duration::from_millis(5),
            delayed_ack_packets: None,
            max_payload_size: SAFE_PAYLOAD_SIZE,
            keepalive_interval: Duration::from_secs(29),
            idle_timeout: Duration::from_secs(120),
            close_linger: Duration::from_secs(60),
            max_incoming_connections: 500,
            max_pending_incoming_per_ip: 8,
            max_incoming_per_ip: 16,
        }
    }
}

impl Config {
    pub(crate) fn normalize(mut self) -> Self {
        let tick = Duration::from_micros(1);
        self.max_payload_size = self.max_payload_size.clamp(1, MAX_PAYLOAD_SIZE);
        self.min_timeout = self.min_timeout.max(tick);
        self.connect_timeout = self.connect_timeout.max(tick);
        self
    }
}
