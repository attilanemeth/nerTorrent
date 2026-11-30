use std::{fmt, io};

/// Failure status in a SOCKS5 command reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplyError {
    GeneralFailure,
    ConnectionNotAllowed,
    NetworkUnreachable,
    HostUnreachable,
    ConnectionRefused,
    TtlExpired,
    CommandNotSupported,
    AddressTypeNotSupported,
    Unassigned(u8),
}

impl ReplyError {
    pub(super) fn check(code: u8) -> Result<(), CodecError> {
        let error = match code {
            0x00 => return Ok(()),
            0x01 => Self::GeneralFailure,
            0x02 => Self::ConnectionNotAllowed,
            0x03 => Self::NetworkUnreachable,
            0x04 => Self::HostUnreachable,
            0x05 => Self::ConnectionRefused,
            0x06 => Self::TtlExpired,
            0x07 => Self::CommandNotSupported,
            0x08 => Self::AddressTypeNotSupported,
            other => Self::Unassigned(other),
        };
        Err(CodecError::Reply(error))
    }
}

impl fmt::Display for ReplyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let reason = match self {
            Self::GeneralFailure => "general server failure",
            Self::ConnectionNotAllowed => "connection not allowed",
            Self::NetworkUnreachable => "network unreachable",
            Self::HostUnreachable => "host unreachable",
            Self::ConnectionRefused => "connection refused",
            Self::TtlExpired => "TTL expired",
            Self::CommandNotSupported => "command not supported",
            Self::AddressTypeNotSupported => "address type not supported",
            Self::Unassigned(code) => return write!(f, "unassigned reply code {code:#04x}"),
        };
        f.write_str(reason)
    }
}

impl std::error::Error for ReplyError {}

/// Invalid SOCKS5 framing, input lengths, or a server rejection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodecError {
    InvalidUsernameLength,
    InvalidPasswordLength,
    InvalidDomainLength,
    InvalidVersion { expected: u8, actual: u8 },
    InvalidReserved,
    NoAcceptableMethods,
    UnexpectedMethod(u8),
    AuthRejected(u8),
    UnknownAddressType(u8),
    FragmentationUnsupported(u8),
    Truncated,
    Reply(ReplyError),
}

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidUsernameLength => f.write_str("SOCKS5 username must be 1–255 bytes"),
            Self::InvalidPasswordLength => f.write_str("SOCKS5 password must be 1–255 bytes"),
            Self::InvalidDomainLength => f.write_str("SOCKS5 domain must be 1–255 bytes"),
            Self::InvalidVersion { expected, actual } => {
                write!(f, "expected SOCKS version {expected}, received {actual}")
            }
            Self::InvalidReserved => f.write_str("nonzero SOCKS5 reserved field"),
            Self::NoAcceptableMethods => f.write_str("SOCKS5 proxy rejected all offered methods"),
            Self::UnexpectedMethod(method) => {
                write!(f, "SOCKS5 proxy selected unoffered method {method:#04x}")
            }
            Self::AuthRejected(status) => {
                write!(
                    f,
                    "SOCKS5 proxy rejected credentials (status {status:#04x})"
                )
            }
            Self::UnknownAddressType(atyp) => write!(f, "unknown SOCKS5 address type {atyp:#04x}"),
            Self::FragmentationUnsupported(frag) => {
                write!(
                    f,
                    "SOCKS5 UDP fragmentation is unsupported (FRAG {frag:#04x})"
                )
            }
            Self::Truncated => f.write_str("truncated SOCKS5 message"),
            Self::Reply(error) => write!(f, "SOCKS5 proxy reply: {error}"),
        }
    }
}

impl std::error::Error for CodecError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Reply(error) => Some(error),
            _ => None,
        }
    }
}

/// Failure to establish a SOCKS5 connection or association.
#[derive(Debug)]
pub enum Socks5Error {
    Io(io::Error),
    Protocol(CodecError),
    Timeout,
    InvalidRelay,
}

impl fmt::Display for Socks5Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "SOCKS5 I/O error: {error}"),
            Self::Protocol(error) => error.fmt(f),
            Self::Timeout => f.write_str("SOCKS5 setup timed out"),
            Self::InvalidRelay => f.write_str("invalid SOCKS5 UDP relay endpoint"),
        }
    }
}

impl std::error::Error for Socks5Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Protocol(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for Socks5Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<CodecError> for Socks5Error {
    fn from(error: CodecError) -> Self {
        Self::Protocol(error)
    }
}

/// Failure to send or receive a datagram on an established association.
#[derive(Debug)]
pub enum Socks5UdpError {
    /// The control connection ended. A new association is required.
    AssociationClosed,
    /// The payload exceeds the outer UDP limit after accounting for the SOCKS5 header.
    PayloadTooLarge { size: usize, max: usize },
    /// An error from the UDP socket.
    Io(io::Error),
}

impl fmt::Display for Socks5UdpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AssociationClosed => f.write_str("SOCKS5 UDP association closed"),
            Self::PayloadTooLarge { size, max } => {
                write!(f, "SOCKS5 UDP payload is {size} bytes, maximum is {max}")
            }
            Self::Io(error) => write!(f, "SOCKS5 UDP I/O error: {error}"),
        }
    }
}

impl std::error::Error for Socks5UdpError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}
