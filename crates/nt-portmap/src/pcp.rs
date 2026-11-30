//! Port Control Protocol version 2 MAP datagrams (RFC 6887).

use std::net::{IpAddr, Ipv6Addr};

use crate::Protocol;

/// An option-free PCP MAP request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MapRequest {
    /// Address used as the source of the datagram.
    pub client_addr: IpAddr,
    /// Caller-generated unpredictable 96-bit nonce. Reuse it for this mapping.
    pub nonce: [u8; 12],
    /// Transport protocol to map.
    pub proto: Protocol,
    /// Port on the client.
    pub internal_port: u16,
    /// Suggested external port, or zero to let the gateway choose.
    pub external_port: u16,
    /// Suggested external address. None accepts either address family.
    pub external_addr: Option<IpAddr>,
    /// Requested lifetime in seconds. Zero deletes the mapping.
    pub lifetime: u32,
}

impl MapRequest {
    /// Encodes a PCP version 2 MAP request. IPv4 addresses use IPv4-mapped form.
    pub fn to_bytes(&self) -> [u8; 60] {
        let mut bytes = [0; 60];
        bytes[0] = 2;
        bytes[1] = 1;
        bytes[4..8].copy_from_slice(&self.lifetime.to_be_bytes());
        bytes[8..24].copy_from_slice(&ip_bytes(self.client_addr));
        bytes[24..36].copy_from_slice(&self.nonce);
        bytes[36] = self.proto.ip_number();
        bytes[40..42].copy_from_slice(&self.internal_port.to_be_bytes());
        bytes[42..44].copy_from_slice(&self.external_port.to_be_bytes());
        if let Some(addr) = self.external_addr {
            bytes[44..].copy_from_slice(&ip_bytes(addr));
        }
        bytes
    }
}

fn ip_bytes(addr: IpAddr) -> [u8; 16] {
    match addr {
        IpAddr::V4(addr) => addr.to_ipv6_mapped().octets(),
        IpAddr::V6(addr) => addr.octets(),
    }
}

/// PCP gateway result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResultCode {
    /// The request succeeded.
    Success,
    /// The requested PCP version is unsupported.
    UnsupportedVersion,
    /// The operation was refused.
    NotAuthorized,
    /// The request could not be parsed.
    MalformedRequest,
    /// The opcode is unsupported.
    UnsupportedOpcode,
    /// A mandatory option is unsupported.
    UnsupportedOption,
    /// An option could not be parsed.
    MalformedOption,
    /// The gateway encountered a network failure.
    NetworkFailure,
    /// The gateway exhausted a system-wide resource.
    NoResources,
    /// The transport protocol is unsupported.
    UnsupportedProtocol,
    /// The client exhausted its port mapping quota.
    UserExceededQuota,
    /// The suggested external address or port could not be provided.
    CannotProvideExternal,
    /// The client address did not match the UDP source.
    AddressMismatch,
    /// The gateway could not create the requested filters.
    ExcessiveRemotePeers,
    /// An unrecognized failure code.
    Unknown(u8),
}

impl From<u8> for ResultCode {
    fn from(code: u8) -> Self {
        match code {
            0 => Self::Success,
            1 => Self::UnsupportedVersion,
            2 => Self::NotAuthorized,
            3 => Self::MalformedRequest,
            4 => Self::UnsupportedOpcode,
            5 => Self::UnsupportedOption,
            6 => Self::MalformedOption,
            7 => Self::NetworkFailure,
            8 => Self::NoResources,
            9 => Self::UnsupportedProtocol,
            10 => Self::UserExceededQuota,
            11 => Self::CannotProvideExternal,
            12 => Self::AddressMismatch,
            13 => Self::ExcessiveRemotePeers,
            n => Self::Unknown(n),
        }
    }
}

/// Opcode-specific MAP response fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mapping {
    /// Nonce echoed from the request.
    pub nonce: [u8; 12],
    /// IP protocol number echoed from the request.
    pub protocol_number: u8,
    /// Internal port echoed from the request.
    pub internal_port: u16,
    /// Assigned external port on success.
    pub external_port: u16,
    /// Assigned external address on success. IPv4-mapped values are normalized.
    pub external_addr: IpAddr,
}

/// Decoded PCP MAP response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MapResponse {
    /// PCP version advertised by the gateway.
    pub version: u8,
    /// Gateway result.
    pub result: ResultCode,
    /// Granted lifetime, or the lifetime of a failure, in seconds.
    pub lifetime: u32,
    /// Seconds on the gateway's epoch clock.
    pub epoch: u32,
    /// MAP fields, absent in a header-only error response.
    pub mapping: Option<Mapping>,
}

/// A malformed or unsupported PCP response.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    /// The datagram length is invalid for the response.
    #[error("invalid PCP response length")]
    Length,
    /// The gateway used an unsupported PCP version.
    #[error("unsupported PCP response version {0}")]
    Version(u8),
    /// The datagram is not a MAP response.
    #[error("invalid PCP MAP response opcode {0}")]
    Opcode(u8),
    /// A trailing option extends beyond the datagram.
    #[error("invalid PCP response option length")]
    OptionLength,
}

/// Decodes a MAP response, ignoring well-framed unrequested options.
/// An unsupported-version response may advertise a different PCP version.
pub fn decode_response(bytes: &[u8]) -> Result<MapResponse, DecodeError> {
    if !(24..=1100).contains(&bytes.len()) || !bytes.len().is_multiple_of(4) {
        return Err(DecodeError::Length);
    }
    let result = ResultCode::from(bytes[3]);
    let version = bytes[0];
    if version != 2 && result != ResultCode::UnsupportedVersion {
        return Err(DecodeError::Version(version));
    }
    if bytes[1] != 0x81 {
        return Err(DecodeError::Opcode(bytes[1]));
    }

    let mut data = &bytes[24..];
    let mapping = if data.is_empty() && result != ResultCode::Success {
        None
    } else {
        let Some((fields, options)) = data.split_first_chunk::<36>() else {
            return Err(DecodeError::Length);
        };
        data = options;
        let mut nonce = [0; 12];
        nonce.copy_from_slice(&fields[..12]);
        let mut addr = [0; 16];
        addr.copy_from_slice(&fields[20..]);
        let addr = Ipv6Addr::from(addr);
        Some(Mapping {
            nonce,
            protocol_number: fields[12],
            internal_port: u16::from_be_bytes([fields[16], fields[17]]),
            external_port: u16::from_be_bytes([fields[18], fields[19]]),
            external_addr: addr.to_ipv4_mapped().map_or(IpAddr::V6(addr), IpAddr::V4),
        })
    };

    while let Some(([_, _, hi, lo], rest)) = data.split_first_chunk::<4>() {
        let len = usize::from(u16::from_be_bytes([*hi, *lo])).next_multiple_of(4);
        data = rest.get(len..).ok_or(DecodeError::OptionLength)?;
    }

    Ok(MapResponse {
        version,
        result,
        lifetime: u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]),
        epoch: u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]),
        mapping,
    })
}
