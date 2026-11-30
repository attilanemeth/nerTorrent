//! Poll-driven port mapping with caller-owned UDP, HTTP, entropy and time.
//!
//! Drain actions and events after construction and each input. Arm the timer returned by
//! [`Mapper::poll_timeout`] and call [`Mapper::handle_timeout`] when it expires. Bind outgoing
//! traffic to the interface that owns the supplied client address. An HTTP request's peer
//! is pinned to the SSDP responder. Use the URL for Host/TLS and connect directly to the
//! supplied peer, with redirects disabled.
//!
//! Pass complete HTTP responses up to [`upnp::MAX_HTTP_BYTES`], or pass the status and decoded
//! body up to [`upnp::MAX_XML_BYTES`]. Correlate replies from the HTTP transport with the
//! request ID in [`Action::HttpRequest`]. After shutdown, drain deletion actions and keep
//! delivering completions for any in-flight UPnP adds.

mod gateway;
mod igd;
mod jobs;

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant};

use url::Url;

use crate::{Protocol, natpmp, pcp, upnp};

use self::gateway::{Epoch, EpochRecovery};
use self::igd::{Igd, discoverable};
use self::jobs::{Entry, Job, Retry};

const PREFERENCE_WINDOW: Duration = Duration::from_secs(2);
const ADDRESS_REFRESH: Duration = Duration::from_secs(60);
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum number of desired mappings per mapper.
pub const MAX_MAPPINGS: usize = 64;

/// Resource budgets for one mapper.
#[derive(Debug, Clone, Copy)]
pub struct MapperLimits {
    /// Maximum desired mappings, capped at [MAX_MAPPINGS].
    pub mappings: usize,
    /// Maximum SSDP datagrams inspected per discovery. Default: 64.
    pub ssdp_responses: usize,
    /// Maximum distinct locations followed per discovery. Default: eight.
    pub ssdp_locations: usize,
    /// XML budgets for device descriptions and SOAP replies.
    pub xml: upnp::XmlLimits,
    /// Minimum time between epoch-triggered recreations for one protocol. Default: five seconds.
    pub epoch_recovery_interval: Duration,
    /// Maximum UDP sends per job. Default: nine. Clamped to 1–9.
    pub udp_attempts: u8,
}

impl Default for MapperLimits {
    fn default() -> Self {
        Self {
            mappings: MAX_MAPPINGS,
            ssdp_responses: 64,
            ssdp_locations: 8,
            xml: upnp::XmlLimits::default(),
            epoch_recovery_interval: Duration::from_secs(5),
            udp_attempts: 9,
        }
    }
}

/// A desired forwarding rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mapping {
    /// Transport to forward.
    pub proto: Protocol,
    /// Port on the client.
    pub internal_port: u16,
    /// Preferred external port. Zero lets a UDP gateway choose and uses the internal port for IGD.
    pub external_port: u16,
    /// Requested lease in seconds. Must be nonzero.
    pub lifetime: u32,
    /// Caller-generated unpredictable PCP nonce, unique to this client mapping.
    pub nonce: [u8; 12],
}

impl Mapping {
    fn igd_port(self) -> u16 {
        if self.external_port == 0 {
            self.internal_port
        } else {
            self.external_port
        }
    }
}

/// Protocol that provided a mapping or WAN address.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Via {
    /// Port Control Protocol.
    Pcp,
    /// NAT Port Mapping Protocol.
    NatPmp,
    /// UPnP Internet Gateway Device.
    Upnp,
}

/// Correlation token for an HTTP response.
pub type RequestId = u64;

/// Caller-owned network operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Send one UDP datagram.
    SendUdp {
        /// Destination socket address.
        dest: SocketAddr,
        /// UDP payload.
        bytes: Vec<u8>,
    },
    /// Send a complete HTTP request and correlate its response by ID.
    HttpRequest {
        /// Locally unique request ID.
        request_id: RequestId,
        /// Absolute HTTP(S) URL including authority and port.
        url: Url,
        /// Connect to this SSDP responder IP without resolving another peer or following redirects.
        peer: IpAddr,
        /// HTTP/1.1 request bytes, including the Host header.
        bytes: Vec<u8>,
    },
}

/// Last recorded failure when no mapping could be established or renewed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    /// No acceptable reply arrived in time.
    Timeout(Via),
    /// The PCP gateway refused the operation.
    Pcp(pcp::ResultCode),
    /// The NAT-PMP gateway refused the operation.
    NatPmp(natpmp::ResultCode),
    /// The UPnP gateway failed discovery or refused an action.
    Upnp(upnp::Error),
}

/// A change in the mapper's externally visible state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    /// A mapping became usable or its external endpoint changed.
    Mapped {
        /// Mapped transport.
        proto: Protocol,
        /// Port on the client.
        internal_port: u16,
        /// Address and port assigned by the gateway.
        external_addr: SocketAddr,
        /// Protocol that established the mapping.
        via: Via,
    },
    /// All applicable protocols failed, or a lease expired during renewal.
    Failed {
        /// Affected transport.
        proto: Protocol,
        /// Port on the client.
        internal_port: u16,
        /// Last relevant failure.
        reason: Failure,
    },
    /// A gateway reported a new WAN address. PCP notifications are per mapping,
    /// since PCP may assign different addresses to different mappings.
    ExternalIpChanged {
        /// Protocol that reported the address.
        via: Via,
        /// Affected PCP mapping, or None for a gateway-wide address.
        mapping: Option<(Protocol, u16)>,
        /// Previously known address, if any.
        previous: Option<IpAddr>,
        /// Current address.
        current: IpAddr,
    },
}

/// Invalid mapper configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    /// The requested number of mappings exceeds [`MAX_MAPPINGS`].
    #[error("too many port mappings")]
    TooManyMappings,
    /// An internal port or lifetime was zero.
    #[error("port mappings require a nonzero internal port and lifetime")]
    InvalidMapping,
    /// Two mappings share an internal port, IGD external port, or nonce.
    #[error("duplicate port mapping or PCP nonce")]
    DuplicateMapping,
    /// The gateway or client address was unusable.
    #[error("invalid gateway or client address")]
    InvalidAddress,
}

/// Manages a bounded set of mappings for one local interface and gateway.
///
/// PCP MAP, NAT-PMP address discovery and SSDP run in parallel. Each mapping tries
/// PCP, then NAT-PMP, then UPnP, with a two-second preference window when a fallback
/// is ready. Mapping attempts are sequenced per mapping because protocols on the
/// same gateway can share the mapping table. NAT-PMP also serializes its requests
/// to avoid overwhelming gateways.
#[derive(Debug)]
pub struct Mapper {
    gateway: SocketAddr,
    client_addr: IpAddr,
    now: Instant,
    entries: Vec<Entry>,
    nat_retry: Option<Retry>,
    nat_refresh: Option<Instant>,
    nat_addr: Address,
    nat_failure: Option<Failure>,
    nat_epoch: Option<Epoch>,
    epoch_recovery: [EpochRecovery; 2],
    limits: MapperLimits,
    pcp_epoch: Option<Epoch>,
    igd: Igd,
    igd_addr: Address,
    next_id: RequestId,
    stopped: bool,
}

#[derive(Debug, Default)]
struct Address {
    current: Option<IpAddr>,
    event: Option<Event>,
}

impl Address {
    fn update(&mut self, via: Via, addr: IpAddr) {
        let previous = self.current.replace(addr);
        if previous != Some(addr) {
            self.event = Some(ip_event(via, None, previous, addr));
        }
    }
}

fn ip_event(
    via: Via,
    mapping: Option<(Protocol, u16)>,
    previous: Option<IpAddr>,
    current: IpAddr,
) -> Event {
    Event::ExternalIpChanged {
        via,
        mapping,
        previous,
        current,
    }
}

impl Mapper {
    /// Creates a mapper. The gateway normally uses UDP port 5351. Supply the actual
    /// outgoing client IP and a fresh PCP nonce for each desired mapping.
    pub fn new(
        gateway: SocketAddr,
        client_addr: IpAddr,
        mappings: impl IntoIterator<Item = Mapping>,
        now: Instant,
    ) -> Result<Self, ConfigError> {
        Self::new_with_limits(gateway, client_addr, mappings, now, MapperLimits::default())
    }

    /// Creates a mapper with explicit resource budgets.
    pub fn new_with_limits(
        gateway: SocketAddr,
        client_addr: IpAddr,
        mappings: impl IntoIterator<Item = Mapping>,
        now: Instant,
        mut limits: MapperLimits,
    ) -> Result<Self, ConfigError> {
        limits.udp_attempts = limits.udp_attempts.clamp(1, jobs::UDP_ATTEMPTS);
        if gateway.port() == 0
            || !usable_ip(gateway.ip())
            || !usable_ip(client_addr)
            || gateway.is_ipv4() != client_addr.is_ipv4()
        {
            return Err(ConfigError::InvalidAddress);
        }
        let mut entries: Vec<Entry> = Vec::new();
        for mapping in mappings {
            if entries.len() == limits.mappings.min(MAX_MAPPINGS) {
                return Err(ConfigError::TooManyMappings);
            }
            if mapping.internal_port == 0 || mapping.lifetime == 0 {
                return Err(ConfigError::InvalidMapping);
            }
            if entries.iter().any(|entry| {
                let existing = entry.mapping;
                existing.nonce == mapping.nonce
                    || (existing.proto == mapping.proto
                        && (existing.internal_port == mapping.internal_port
                            || existing.igd_port() == mapping.igd_port()))
            }) {
                return Err(ConfigError::DuplicateMapping);
            }
            entries.push(Entry::new(mapping));
        }
        let discover = client_addr.is_ipv4() && !entries.is_empty();
        Ok(Self {
            gateway,
            client_addr,
            now,
            entries,
            nat_retry: discover.then(Retry::default),
            nat_refresh: None,
            nat_addr: Address::default(),
            nat_failure: None,
            nat_epoch: None,
            epoch_recovery: [EpochRecovery::default(); 2],
            limits,
            pcp_epoch: None,
            igd: Igd::new(discover, now, limits),
            igd_addr: Address::default(),
            next_id: 1,
            stopped: false,
        })
    }

    /// Returns the next ready network operation. Drain until this returns None before waiting.
    pub fn poll_action(&mut self) -> Option<Action> {
        let nat_mapping_in_flight = self.entries.iter().position(Entry::sent_natpmp);
        if !self.stopped {
            if nat_mapping_in_flight.is_none()
                && self
                    .nat_retry
                    .as_mut()
                    .is_some_and(|retry| retry.send(self.now, self.limits.udp_attempts))
            {
                return Some(Action::SendUdp {
                    dest: self.gateway,
                    bytes: natpmp::external_address_request().into(),
                });
            }
            if let Some(action) = self.igd.poll(self.now, &mut self.next_id) {
                return Some(action);
            }
        }
        let nat_probe_in_flight = !self.stopped && self.nat_retry.is_some_and(Retry::sent);
        self.entries
            .iter_mut()
            .enumerate()
            .filter(|(index, entry)| {
                !matches!(entry.job, Job::NatPmp(_))
                    || (!nat_probe_in_flight
                        && nat_mapping_in_flight.is_none_or(|active| active == *index))
            })
            .find_map(|(_, entry)| {
                entry.poll(
                    self.now,
                    self.gateway,
                    self.client_addr,
                    &self.igd,
                    &mut self.next_id,
                )
            })
    }

    /// Returns the latest pending notification for a mapping or gateway.
    /// If the caller stops draining events, newer state supersedes older pending state.
    pub fn poll_event(&mut self) -> Option<Event> {
        self.entries
            .iter_mut()
            .find_map(|entry| entry.event.take())
            .or_else(|| {
                self.entries
                    .iter_mut()
                    .find_map(|entry| entry.ip_event.take())
            })
            .or_else(|| self.nat_addr.event.take())
            .or_else(|| self.igd_addr.event.take())
    }

    /// Returns the next deadline for pending operations, discovery, or lease maintenance.
    pub fn poll_timeout(&self) -> Option<Instant> {
        if self.stopped {
            return self.entries.iter().filter_map(Entry::http_deadline).min();
        }
        let igd_ready = self.igd.ready();
        let ready_fallback = self.nat_addr.current.is_some() || igd_ready;
        self.entries
            .iter()
            .filter_map(|entry| entry.deadline(ready_fallback, igd_ready))
            .chain(
                [
                    self.nat_retry.and_then(Retry::deadline),
                    self.nat_refresh,
                    self.igd.deadline(),
                ]
                .into_iter()
                .flatten(),
            )
            .chain(
                self.epoch_recovery
                    .iter()
                    .filter_map(|recovery| recovery.deadline()),
            )
            .min()
    }

    /// Consumes a UDP datagram from the gateway or SSDP discovery socket.
    /// Invalid, unexpected, and uncorrelated datagrams are ignored.
    pub fn handle_udp(&mut self, src: SocketAddr, bytes: &[u8], now: Instant) {
        self.set_time(now);
        if self.stopped {
            return;
        }
        if src == self.gateway {
            match bytes.first() {
                Some(0) => self.handle_natpmp(bytes),
                Some(_) => self.handle_pcp(bytes),
                None => {}
            }
        } else if self.client_addr.is_ipv4() && discoverable(src.ip(), self.client_addr) {
            self.igd.handle_udp(src.ip(), bytes, self.now);
        }
        self.advance();
    }

    /// Consumes one complete, bounded HTTP response for a previously emitted request ID.
    /// Supports Content-Length, connection-close and chunked framing.
    pub fn handle_http_response(&mut self, request_id: RequestId, bytes: &[u8], now: Instant) {
        self.set_time(now);
        if self.known_http(request_id) {
            let response = upnp::decode_response(bytes, self.limits.xml.body_bytes());
            self.handle_http(
                request_id,
                response
                    .as_ref()
                    .map(|(status, body)| (*status, body.as_ref()))
                    .map_err(|err| *err),
            );
        }
        self.advance();
    }

    /// Consumes an HTTP response already framed and decoded by the caller's transport.
    /// The body is limited to [`upnp::MAX_XML_BYTES`].
    pub fn handle_http_body(
        &mut self,
        request_id: RequestId,
        status: u16,
        body: &[u8],
        now: Instant,
    ) {
        self.set_time(now);
        self.handle_http(request_id, Ok((status, body)));
        self.advance();
    }

    /// Reports transport failure for an HTTP request.
    pub fn handle_http_failure(&mut self, request_id: RequestId, now: Instant) {
        self.set_time(now);
        self.handle_http(request_id, Err(upnp::Error::Http));
        self.advance();
    }

    /// Advances retries, discovery windows, renewal and expiry using caller-provided time.
    pub fn handle_timeout(&mut self, now: Instant) {
        self.set_time(now);
        self.advance();
    }

    /// Stops acquisition and schedules best-effort deletion of confirmed mappings.
    /// Keep polling actions and completing in-flight UPnP adds so they can be removed.
    pub fn shutdown(&mut self) {
        if self.stopped {
            return;
        }
        self.stopped = true;
        self.nat_addr.event = None;
        self.igd_addr.event = None;
        self.igd.stop();
        for entry in &mut self.entries {
            entry.stop();
        }
    }

    fn set_time(&mut self, now: Instant) {
        self.now = self.now.max(now);
    }

    fn known_http(&self, id: RequestId) -> bool {
        self.igd.has_request(id) || self.entries.iter().any(|entry| entry.has_request(id))
    }

    fn handle_http(&mut self, id: RequestId, result: Result<(u16, &[u8]), upnp::Error>) {
        if self.igd.has_request(id) {
            if let Some(addr) = self.igd.handle_http(result, self.now) {
                self.update_shared_addr(Via::Upnp, addr);
            }
        } else if let Some(entry) = self.entries.iter_mut().find(|entry| entry.has_request(id)) {
            entry.handle_http(
                result,
                self.igd_addr.current,
                &self.igd,
                self.now,
                self.stopped,
            );
        }
    }

    fn update_shared_addr(&mut self, via: Via, addr: IpAddr) {
        let address = match via {
            Via::NatPmp => &mut self.nat_addr,
            Via::Upnp => &mut self.igd_addr,
            Via::Pcp => return,
        };
        address.update(via, addr);
        for entry in &mut self.entries {
            entry.update_shared_addr(via, addr);
        }
    }

    fn advance(&mut self) {
        if !self.stopped {
            self.advance_epoch_recovery();
            self.advance_nat_discovery();
            self.igd.advance(
                self.now,
                self.entries.iter().any(|entry| entry.has_lease(Via::Upnp)),
            );
        }
        for entry in &mut self.entries {
            entry.advance(
                self.now,
                self.nat_addr.current.is_some(),
                self.nat_retry.is_some(),
                self.nat_failure,
                &self.igd,
                self.stopped,
            );
        }
    }
}

fn usable_ip(addr: IpAddr) -> bool {
    !addr.is_unspecified()
        && !addr.is_multicast()
        && !addr.is_loopback()
        && addr != IpAddr::V4(Ipv4Addr::BROADCAST)
}
