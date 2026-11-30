//! BEP 55 NAT traversal payloads and sans-IO state for all three roles.
//!
//! Register [`UT_HOLEPUNCH`] with [`crate::ExtensionIds`] when holepunch is enabled.
//! Dispatch incoming payloads by the local BEP 10 id, and send each outgoing payload
//! under the receiving peer's advertised id. Ignore messages from peers that have
//! yet to negotiate the extension. The caller supplies monotonic timestamps, owns
//! connection lookups and decides which relays and private or public endpoints to trust.
//!
//! - **Initiator.** [`Holepunch`] tracks requests and matches replies to the selected
//!   relay connection. Pick a relay that negotiated the extension and announced the
//!   target with [`crate::pex::PeerFlags::HOLEPUNCH`].
//! - **Relay.** [`Relay`] rate-limits incoming `Rendezvous` messages and uses the
//!   caller's [`TargetStatus`] to return two `Connect` messages or an error.
//! - **Target.** [`Target`] admits `Connect` messages from eligible relays and bounds
//!   deduplication history and in-flight uTP attempts across those relays. Feed a
//!   matched initiator `ConnectUtp` through the same gate to share the attempt cap.
//!   The caller decides whether an unmatched `Connect` is eligible for target-side
//!   handling, since BEP 55 has no request ID. Both peers start uTP as soon as each
//!   receives its `Connect`. Either attempt can succeed, and the caller resolves
//!   duplicate connections. Ignore a `Connect` silently if already connected.

use std::net::{IpAddr, SocketAddr};

use bytes::{BufMut, BytesMut};

mod initiator;
mod relay;
#[cfg(test)]
mod role_tests;
mod target;
#[cfg(test)]
mod tests;

pub use initiator::{Action, Failure, Holepunch, HolepunchConfig, StartError};
pub use relay::{Relay, RelayConfig, RelayDecision, TargetStatus, relay_rendezvous};
pub use target::{Target, TargetAction, TargetConfig};

/// Extension name advertised in the BEP 10 handshake.
pub const UT_HOLEPUNCH: &str = "ut_holepunch";

const IPV4_LEN: usize = 12;
const IPV6_LEN: usize = 24;
/// Maximum payload bytes, for an IPv6 endpoint with an error code.
pub const MAX_PAYLOAD_LEN: usize = IPV6_LEN;

/// The BEP 55 error code returned by a relay.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum ErrorCode {
    /// The target endpoint is invalid.
    NoSuchPeer = 1,
    /// The relay is not connected to the target.
    NotConnected = 2,
    /// The target has not negotiated the extension.
    NoSupport = 3,
    /// The requested endpoint belongs to the relay or the initiating peer itself.
    NoSelf = 4,
}

/// A BEP 55 payload without the BEP 10 header or id.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HolepunchMessage {
    /// Ask the relay to introduce us to the target endpoint.
    Rendezvous(SocketAddr),
    /// Ask the recipient to start a uTP connection to the given endpoint.
    Connect(SocketAddr),
    /// Reject a rendezvous, echoing the requested endpoint.
    Error {
        /// Target from the original rendezvous.
        target: SocketAddr,
        /// Reason the rendezvous failed.
        code: ErrorCode,
    },
}

/// A malformed BEP 55 payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    /// The payload does not include both discriminator bytes.
    #[error("missing holepunch message or address type")]
    MissingHeader,
    /// The message discriminator is unknown.
    #[error("unknown holepunch message type {0}")]
    UnknownMessageType(u8),
    /// The address discriminator is unknown.
    #[error("unknown holepunch address type {0}")]
    UnknownAddressType(u8),
    /// The payload has missing or trailing bytes for the given address family.
    #[error("invalid holepunch payload length: expected {expected}, got {actual}")]
    InvalidLength {
        /// Required payload length, including the header and error code.
        expected: usize,
        /// Actual payload length.
        actual: usize,
    },
    /// The code is unrecognized, or nonzero on a rendezvous or connect message.
    #[error("invalid holepunch error code {0}")]
    InvalidErrorCode(u32),
}

impl HolepunchMessage {
    /// Decodes one payload.
    ///
    /// BEP 55 puts a 4-byte error code on every message, but libtorrent writes it only
    /// on error messages and ignores it on receive. For interoperability, rendezvous and
    /// connect are accepted with or without the trailing code (its value is ignored);
    /// error messages require it.
    pub fn decode(payload: &[u8]) -> Result<Self, DecodeError> {
        let &[kind, family, ref body @ ..] = payload else {
            return Err(DecodeError::MissingHeader);
        };
        if kind > 2 {
            return Err(DecodeError::UnknownMessageType(kind));
        }
        let invalid_length = |expected| DecodeError::InvalidLength {
            expected,
            actual: payload.len(),
        };
        let (addr_len, full_len) = match family {
            0 => (4, IPV4_LEN),
            1 => (16, IPV6_LEN),
            _ => return Err(DecodeError::UnknownAddressType(family)),
        };
        let short_len = full_len - 4;
        let allowed = payload.len() == full_len || (kind != 2 && payload.len() == short_len);
        if !allowed {
            return Err(invalid_length(full_len));
        }
        let (ip_bytes, rest) = body.split_at(addr_len);
        let ip = match <[u8; 16]>::try_from(ip_bytes) {
            Ok(v6) => IpAddr::from(v6),
            Err(_) => {
                let v4: [u8; 4] = ip_bytes.try_into().map_err(|_| invalid_length(full_len))?;
                IpAddr::from(v4)
            }
        };
        let (port, code) = rest.split_at(2);
        let port: [u8; 2] = port.try_into().map_err(|_| invalid_length(full_len))?;
        let addr = SocketAddr::new(ip, u16::from_be_bytes(port));
        match kind {
            0 => return Ok(Self::Rendezvous(addr)),
            1 => return Ok(Self::Connect(addr)),
            _ => {}
        }
        let code: [u8; 4] = code.try_into().map_err(|_| invalid_length(full_len))?;
        let code = u32::from_be_bytes(code);
        let code = match (kind, code) {
            (2, 1) => ErrorCode::NoSuchPeer,
            (2, 2) => ErrorCode::NotConnected,
            (2, 3) => ErrorCode::NoSupport,
            (2, 4) => ErrorCode::NoSelf,
            _ => return Err(DecodeError::InvalidErrorCode(code)),
        };
        Ok(Self::Error { target: addr, code })
    }

    /// Appends the payload to `output`. IPv6 flow and scope information is local to
    /// the caller and has no wire representation.
    pub fn encode(self, output: &mut BytesMut) {
        let (kind, addr, code) = match self {
            Self::Rendezvous(addr) => (0, addr, 0),
            Self::Connect(addr) => (1, addr, 0),
            Self::Error { target, code } => (2, target, code as u32),
        };
        match addr.ip() {
            IpAddr::V4(ip) => {
                output.reserve(IPV4_LEN);
                output.extend_from_slice(&[kind, 0]);
                output.extend_from_slice(&ip.octets());
            }
            IpAddr::V6(ip) => {
                output.reserve(IPV6_LEN);
                output.extend_from_slice(&[kind, 1]);
                output.extend_from_slice(&ip.octets());
            }
        }
        output.put_u16(addr.port());
        output.put_u32(code);
    }
}

/// Checks basic dialability. Rejects port zero, unspecified and multicast IPs, and
/// the IPv4 limited broadcast address. With `same_family_as`, also requires the
/// endpoint to use the given connection IP's family. IPv4-mapped IPv6 counts as IPv4.
/// The caller applies private/public policy and any subnet-directed broadcast checks.
#[must_use]
pub fn is_valid_endpoint(endpoint: SocketAddr, same_family_as: Option<IpAddr>) -> bool {
    use std::net::Ipv4Addr;

    let ip = endpoint.ip().to_canonical();
    endpoint.port() != 0
        && !ip.is_unspecified()
        && !ip.is_multicast()
        && ip != IpAddr::V4(Ipv4Addr::BROADCAST)
        && same_family_as
            .is_none_or(|connection| ip.is_ipv4() == connection.to_canonical().is_ipv4())
}

fn wire_addr(addr: SocketAddr) -> SocketAddr {
    SocketAddr::new(addr.ip(), addr.port())
}

fn endpoint_key(addr: SocketAddr) -> SocketAddr {
    SocketAddr::new(addr.ip().to_canonical(), addr.port())
}
