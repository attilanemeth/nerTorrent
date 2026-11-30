//! Sans-I/O SOCKS5 wire framing.

use std::{
    fmt,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
};

use super::{CodecError, ReplyError};

const VERSION: u8 = 0x05;
const AUTH_VERSION: u8 = 0x01;
const IPV4: u8 = 0x01;
const DOMAIN: u8 = 0x03;
const IPV6: u8 = 0x04;
const MAX_FIELD_LEN: usize = u8::MAX as usize;

/// Maximum size of a command reply, including a 255-byte domain.
pub const MAX_REPLY_LEN: usize = 4 + 1 + MAX_FIELD_LEN + 2;

/// Validated RFC 1929 username and password. Both fields are redacted in Debug.
#[derive(Clone)]
pub struct Credentials {
    request: Vec<u8>,
}

impl Credentials {
    /// Each field must contain 1 to 255 octets.
    pub fn new(username: impl AsRef<[u8]>, password: impl AsRef<[u8]>) -> Result<Self, CodecError> {
        let username = username.as_ref();
        let password = password.as_ref();
        let username_len = field_len(username, CodecError::InvalidUsernameLength)?;
        let password_len = field_len(password, CodecError::InvalidPasswordLength)?;
        let mut request = Vec::with_capacity(3 + username.len() + password.len());
        request.extend_from_slice(&[AUTH_VERSION, username_len]);
        request.extend_from_slice(username);
        request.push(password_len);
        request.extend_from_slice(password);
        Ok(Self { request })
    }

    /// The RFC 1929 request bytes. They contain both credentials in cleartext.
    pub fn auth_request(&self) -> &[u8] {
        &self.request
    }
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Credentials([redacted])")
    }
}

/// The single authentication method offered by this client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum AuthMethod {
    NoAuth = 0x00,
    UsernamePassword = 0x02,
}

impl AuthMethod {
    pub fn greeting(self) -> [u8; 3] {
        [VERSION, 1, self as u8]
    }

    pub fn check_selection(self, [version, method]: [u8; 2]) -> Result<(), CodecError> {
        check_version(VERSION, version)?;
        match method {
            0xff => Err(CodecError::NoAcceptableMethods),
            method if method == self as u8 => Ok(()),
            method => Err(CodecError::UnexpectedMethod(method)),
        }
    }
}

pub fn check_auth_reply([version, status]: [u8; 2]) -> Result<(), CodecError> {
    check_version(AUTH_VERSION, version)?;
    if status != 0 {
        return Err(CodecError::AuthRejected(status));
    }
    Ok(())
}

/// A length-validated domain name in wire format.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DomainName(Box<[u8]>);

impl DomainName {
    pub fn new(name: impl AsRef<[u8]>) -> Result<Self, CodecError> {
        let name = name.as_ref();
        field_len(name, CodecError::InvalidDomainLength)?;
        Ok(Self(name.into()))
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

/// Address and port in a command, reply, or UDP datagram.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TargetAddr {
    Ip(IpAddr, u16),
    Domain(DomainName, u16),
}

impl TargetAddr {
    pub fn domain(name: impl AsRef<[u8]>, port: u16) -> Result<Self, CodecError> {
        Ok(Self::Domain(DomainName::new(name)?, port))
    }

    pub(super) fn udp_header_len(&self) -> usize {
        3 + self.wire_len()
    }

    fn wire_len(&self) -> usize {
        let address_len = match self {
            Self::Ip(IpAddr::V4(_), _) => 4,
            Self::Ip(IpAddr::V6(_), _) => 16,
            Self::Domain(name, _) => 1 + name.as_bytes().len(),
        };
        1 + address_len + 2
    }

    fn encode(&self, output: &mut Vec<u8>) {
        let port = match self {
            Self::Ip(IpAddr::V4(ip), port) => {
                output.push(IPV4);
                output.extend_from_slice(&ip.octets());
                port
            }
            Self::Ip(IpAddr::V6(ip), port) => {
                output.push(IPV6);
                output.extend_from_slice(&ip.octets());
                port
            }
            Self::Domain(name, port) => {
                output.extend_from_slice(&[DOMAIN, name.as_bytes().len() as u8]);
                output.extend_from_slice(name.as_bytes());
                port
            }
        };
        output.extend_from_slice(&port.to_be_bytes());
    }
}

impl From<SocketAddr> for TargetAddr {
    /// SOCKS5 carries the IP address and port, omitting IPv6 scope and flow info.
    fn from(addr: SocketAddr) -> Self {
        Self::Ip(addr.ip(), addr.port())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Command {
    Connect = 0x01,
    UdpAssociate = 0x03,
}

/// Encode a command request with a network-order port.
pub fn encode_request(command: Command, target: &TargetAddr) -> Vec<u8> {
    let mut output = Vec::with_capacity(3 + target.wire_len());
    output.extend_from_slice(&[VERSION, command as u8, 0]);
    target.encode(&mut output);
    output
}

/// Encode a whole UDP datagram into a reusable buffer, replacing its contents.
/// This codec only emits standalone datagrams (FRAG = 0).
pub fn encode_udp_datagram(target: &TargetAddr, payload: &[u8], output: &mut Vec<u8>) {
    output.clear();
    output.reserve(target.udp_header_len() + payload.len());
    output.extend_from_slice(&[0, 0, 0]);
    target.encode(output);
    output.extend_from_slice(payload);
}

/// Decode a UDP header and borrow its payload from the input. Fragmentation is
/// unsupported, so all nonzero FRAG values are rejected.
pub fn decode_udp_datagram(input: &[u8]) -> Result<(TargetAddr, &[u8]), CodecError> {
    let (&[rsv1, rsv2, frag], address) = input
        .split_first_chunk::<3>()
        .ok_or(CodecError::Truncated)?;
    if rsv1 != 0 || rsv2 != 0 {
        return Err(CodecError::InvalidReserved);
    }
    if frag != 0 {
        return Err(CodecError::FragmentationUnsupported(frag));
    }
    match parse_address(address)? {
        Progress::Done(datagram) => Ok(datagram),
        Progress::NeedMore(_) => Err(CodecError::Truncated),
    }
}

fn field_len(bytes: &[u8], error: CodecError) -> Result<u8, CodecError> {
    u8::try_from(bytes.len())
        .ok()
        .filter(|&len| len != 0)
        .ok_or(error)
}

fn check_version(expected: u8, actual: u8) -> Result<(), CodecError> {
    if actual != expected {
        return Err(CodecError::InvalidVersion { expected, actual });
    }
    Ok(())
}

enum Progress<T> {
    NeedMore(usize),
    Done(T),
}

fn parse_address(input: &[u8]) -> Result<Progress<(TargetAddr, &[u8])>, CodecError> {
    let Some((&atyp, address)) = input.split_first() else {
        return Ok(Progress::NeedMore(1));
    };
    let address_len = match atyp {
        IPV4 => 4,
        IPV6 => 16,
        DOMAIN => match address.first() {
            Some(0) => return Err(CodecError::InvalidDomainLength),
            Some(&len) => 1 + usize::from(len),
            None => return Ok(Progress::NeedMore(2)),
        },
        other => return Err(CodecError::UnknownAddressType(other)),
    };
    let Some((address, rest)) = address.split_at_checked(address_len) else {
        return Ok(Progress::NeedMore(1 + address_len + 2));
    };
    let Some((port, remaining)) = rest.split_first_chunk::<2>() else {
        return Ok(Progress::NeedMore(1 + address_len + 2));
    };
    let port = u16::from_be_bytes(*port);
    let target = match atyp {
        IPV4 => TargetAddr::Ip(Ipv4Addr::from(*octets(address)?).into(), port),
        IPV6 => TargetAddr::Ip(Ipv6Addr::from(*octets(address)?).into(), port),
        DOMAIN => TargetAddr::domain(&address[1..], port)?,
        other => return Err(CodecError::UnknownAddressType(other)),
    };
    Ok(Progress::Done((target, remaining)))
}

fn octets<const N: usize>(input: &[u8]) -> Result<&[u8; N], CodecError> {
    input.first_chunk().ok_or(CodecError::Truncated)
}

/// Status after feeding a chunk to [`ReplyParser`].
#[derive(Debug, PartialEq, Eq)]
pub enum ParseStatus<'a> {
    NeedMore,
    Done(&'a TargetAddr),
    Error(CodecError),
}

/// Incremental parser for one CONNECT or UDP ASSOCIATE reply. Buffers at most
/// [`MAX_REPLY_LEN`] bytes and leaves any following bytes with the caller.
#[derive(Debug)]
pub struct ReplyParser {
    bytes: [u8; MAX_REPLY_LEN],
    filled: usize,
    next: usize,
    result: Option<Result<TargetAddr, CodecError>>,
}

impl Default for ReplyParser {
    fn default() -> Self {
        Self::new()
    }
}

impl ReplyParser {
    pub const fn new() -> Self {
        Self {
            bytes: [0; MAX_REPLY_LEN],
            filled: 0,
            next: 4,
            result: None,
        }
    }

    /// Maximum bytes to read from a stream before the next parsing step.
    /// Returns zero once the reply is complete or invalid.
    pub fn bytes_needed(&self) -> usize {
        if self.result.is_some() {
            return 0;
        }
        self.next - self.filled
    }

    /// Advance the input slice by the bytes consumed. Terminal statuses are
    /// sticky, and further calls leave the input untouched.
    pub fn feed(&mut self, input: &mut &[u8]) -> ParseStatus<'_> {
        while self.result.is_none() {
            let count = self.bytes_needed().min(input.len());
            let (part, remaining) = input.split_at(count);
            self.bytes[self.filled..self.filled + count].copy_from_slice(part);
            self.filled += count;
            *input = remaining;
            if self.filled < self.next {
                break;
            }
            match parse_reply(&self.bytes[..self.filled]) {
                Ok(Progress::NeedMore(total)) => self.next = total,
                Ok(Progress::Done(bound)) => self.result = Some(Ok(bound)),
                Err(error) => self.result = Some(Err(error)),
            }
        }

        match &self.result {
            Some(Ok(bound)) => ParseStatus::Done(bound),
            Some(Err(error)) => ParseStatus::Error(*error),
            None => ParseStatus::NeedMore,
        }
    }

    /// Finish parsing, taking ownership of the bound address. At EOF an
    /// incomplete reply becomes [`CodecError::Truncated`].
    pub fn finish(self) -> Result<TargetAddr, CodecError> {
        self.result.unwrap_or(Err(CodecError::Truncated))
    }
}

fn parse_reply(input: &[u8]) -> Result<Progress<TargetAddr>, CodecError> {
    let (&[version, status, reserved], address) = input
        .split_first_chunk::<3>()
        .ok_or(CodecError::Truncated)?;
    check_version(VERSION, version)?;
    if reserved != 0 {
        return Err(CodecError::InvalidReserved);
    }
    match parse_address(address)? {
        Progress::NeedMore(total) => Ok(Progress::NeedMore(3 + total)),
        Progress::Done((bound, _)) => {
            ReplyError::check(status)?;
            Ok(Progress::Done(bound))
        }
    }
}

#[cfg(test)]
mod tests;
