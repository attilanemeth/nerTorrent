//! NAT-PMP datagrams (RFC 6886).

use std::net::Ipv4Addr;

use crate::Protocol;

/// UDP port used by NAT-PMP and PCP gateways.
pub const PORT: u16 = 5351;

/// Encodes a request for the gateway's external IPv4 address.
pub fn external_address_request() -> [u8; 2] {
    [0, 0]
}

/// Encodes a mapping request. A zero lifetime deletes the mapping and forces
/// the suggested external port to zero.
pub fn map_request(
    proto: Protocol,
    internal_port: u16,
    external_port: u16,
    lifetime: u32,
) -> [u8; 12] {
    let mut bytes = [0; 12];
    bytes[1] = proto.natpmp_opcode();
    bytes[4..6].copy_from_slice(&internal_port.to_be_bytes());
    if lifetime != 0 {
        bytes[6..8].copy_from_slice(&external_port.to_be_bytes());
    }
    bytes[8..].copy_from_slice(&lifetime.to_be_bytes());
    bytes
}

/// NAT-PMP gateway result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResultCode {
    /// The request succeeded.
    Success,
    /// The gateway does not support the requested version.
    UnsupportedVersion,
    /// The gateway refused the request.
    NotAuthorized,
    /// The gateway experienced a network failure.
    NetworkFailure,
    /// The gateway exhausted its mapping resources.
    OutOfResources,
    /// The gateway does not implement the opcode.
    UnsupportedOpcode,
    /// An unrecognized failure code.
    Unknown(u16),
}

impl From<u16> for ResultCode {
    fn from(code: u16) -> Self {
        match code {
            0 => Self::Success,
            1 => Self::UnsupportedVersion,
            2 => Self::NotAuthorized,
            3 => Self::NetworkFailure,
            4 => Self::OutOfResources,
            5 => Self::UnsupportedOpcode,
            n => Self::Unknown(n),
        }
    }
}

/// Data returned by a NAT-PMP gateway.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Payload {
    /// The result of an external address lookup or an unsolicited address announcement.
    ExternalAddress(Ipv4Addr),
    /// The result of creating, renewing, or deleting a port mapping.
    Mapping {
        /// Transport protocol of the mapping.
        proto: Protocol,
        /// Local port echoed by the gateway.
        internal_port: u16,
        /// Assigned external port, or zero when no mapping was created.
        external_port: u16,
        /// Granted lease duration in seconds.
        lifetime: u32,
    },
    /// A version-negotiation error from a gateway that only implements NAT-PMP.
    VersionError,
}

/// Decoded NAT-PMP response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Response {
    /// Gateway result.
    pub result: ResultCode,
    /// Seconds since the gateway last reset mapping state.
    pub epoch: u32,
    /// Opcode-specific response data.
    pub payload: Payload,
}

/// A malformed or unsupported NAT-PMP response.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    /// The response length does not match the opcode.
    #[error("invalid NAT-PMP response length")]
    Length,
    /// The datagram is not NAT-PMP version 0.
    #[error("unsupported NAT-PMP version {0}")]
    Version(u8),
    /// The opcode is not a supported response opcode.
    #[error("invalid NAT-PMP response opcode {0}")]
    Opcode(u8),
}

/// Decodes a single gateway datagram, including the short unsupported-version response.
pub fn decode_response(bytes: &[u8]) -> Result<Response, DecodeError> {
    let [version, opcode, r0, r1, e0, e1, e2, e3, data @ ..] = bytes else {
        return Err(DecodeError::Length);
    };
    if *version != 0 {
        return Err(DecodeError::Version(*version));
    }
    let result = ResultCode::from(u16::from_be_bytes([*r0, *r1]));
    let payload = match (*opcode, data) {
        (0, []) if result == ResultCode::UnsupportedVersion => Payload::VersionError,
        (129 | 130, []) if result == ResultCode::UnsupportedVersion => Payload::VersionError,
        (128, &[a, b, c, d]) => Payload::ExternalAddress(Ipv4Addr::new(a, b, c, d)),
        (129 | 130, &[i0, i1, p0, p1, l0, l1, l2, l3]) => Payload::Mapping {
            proto: if *opcode == 129 {
                Protocol::Udp
            } else {
                Protocol::Tcp
            },
            internal_port: u16::from_be_bytes([i0, i1]),
            external_port: u16::from_be_bytes([p0, p1]),
            lifetime: u32::from_be_bytes([l0, l1, l2, l3]),
        },
        (0, _) if result == ResultCode::UnsupportedVersion => return Err(DecodeError::Length),
        (128..=130, _) => return Err(DecodeError::Length),
        _ => return Err(DecodeError::Opcode(*opcode)),
    };
    Ok(Response {
        result,
        epoch: u32::from_be_bytes([*e0, *e1, *e2, *e3]),
        payload,
    })
}
