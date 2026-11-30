use std::num::NonZeroU16;

use bytes::Bytes;

use super::Family;

/// BEP 14 payload ceiling, in bytes.
pub const MAX_DATAGRAM_SIZE: usize = 1400;
/// Maximum number of header fields, including unknown and repeated fields.
pub const MAX_HEADERS: usize = 64;
/// Maximum number of infohash fields (valid or otherwise).
pub const MAX_INFOHASHES: usize = (MAX_DATAGRAM_SIZE - MAX_FIXED_BYTES) / INFOHASH_LINE_BYTES;

const REQUEST: &str = "BT-SEARCH * HTTP/1.1";
const INFOHASH_PREFIX: &[u8] = b"Infohash: ";
const INFOHASH_LINE_BYTES: usize = INFOHASH_PREFIX.len() + 40 + 2;
const MAX_FIXED_BYTES: usize = 95; // IPv6 host, five-digit port and 16-digit cookie.
const HEX: &[u8; 16] = b"0123456789abcdef";

#[derive(Debug, Eq, PartialEq)]
pub struct Announce<'a> {
    pub port: u16,
    pub infohashes: Vec<[u8; 20]>,
    /// Opaque header value, with surrounding HTTP whitespace removed.
    pub cookie: Option<&'a [u8]>,
}

/// Format an announce for one multicast group. Returns `None` for an empty
/// batch or a batch larger than [`MAX_INFOHASHES`].
pub fn build_announce(
    family: Family,
    port: NonZeroU16,
    infohashes: &[[u8; 20]],
    cookie: u64,
) -> Option<Bytes> {
    if infohashes.is_empty() || infohashes.len() > MAX_INFOHASHES {
        return None;
    }
    Some(encode_announce(
        family,
        port,
        infohashes,
        &encode_cookie(cookie),
    ))
}

pub(super) fn encode_cookie(cookie: u64) -> [u8; 16] {
    let mut encoded = [0; 16];
    write_hex(&mut encoded, &cookie.to_be_bytes());
    encoded
}

pub(super) fn encode_announce(
    family: Family,
    port: NonZeroU16,
    infohashes: &[[u8; 20]],
    cookie: &[u8; 16],
) -> Bytes {
    let host = match family {
        Family::V4 => "239.192.152.143:6771",
        Family::V6 => "[ff15::efc0:988f]:6771",
    };
    let mut packet = Vec::with_capacity(MAX_FIXED_BYTES + infohashes.len() * INFOHASH_LINE_BYTES);
    packet.extend_from_slice(REQUEST.as_bytes());
    packet.extend_from_slice(b"\r\nHost: ");
    packet.extend_from_slice(host.as_bytes());
    packet.extend_from_slice(b"\r\nPort: ");
    packet.extend_from_slice(port.to_string().as_bytes());
    packet.extend_from_slice(b"\r\n");
    let mut encoded = [0; 40];
    for hash in infohashes {
        write_hex(&mut encoded, hash);
        packet.extend_from_slice(INFOHASH_PREFIX);
        packet.extend_from_slice(&encoded);
        packet.extend_from_slice(b"\r\n");
    }
    packet.extend_from_slice(b"cookie: ");
    packet.extend_from_slice(cookie);
    packet.extend_from_slice(b"\r\n\r\n\r\n");
    Bytes::from(packet)
}

/// Parse a bounded, header-only BT-SEARCH datagram. Accepts LF and CRLF and
/// ignores unknown headers, including Host (the UDP source is authoritative).
/// Malformed infohash values are skipped when another valid hash is present.
/// Repeated Port or cookie fields are ambiguous and invalidate the packet.
pub fn parse_announce(bytes: &[u8]) -> Option<Announce<'_>> {
    if bytes.len() > MAX_DATAGRAM_SIZE {
        return None;
    }
    let mut lines = bytes.split_inclusive(|byte| *byte == b'\n');
    if !line_content(lines.next()?)?.eq_ignore_ascii_case(REQUEST.as_bytes()) {
        return None;
    }

    let mut port = None;
    let mut infohashes = Vec::new();
    let mut hash_fields = 0;
    let mut cookie = None;
    for index in 0..=MAX_HEADERS {
        let line = line_content(lines.next()?)?;
        if line.is_empty() {
            if infohashes.is_empty() || !lines.all(|line| line_content(line) == Some(b"")) {
                return None;
            }
            return Some(Announce {
                port: port?,
                infohashes,
                cookie,
            });
        }
        if index == MAX_HEADERS {
            return None;
        }
        let colon = line.iter().position(|byte| *byte == b':')?;
        let (name, value) = line.split_at(colon);
        if name.is_empty() || !name.iter().copied().all(is_token_byte) {
            return None;
        }
        let value = &value[1..];
        if value
            .iter()
            .any(|byte| byte.is_ascii_control() && *byte != b'\t')
        {
            return None;
        }
        let value = value.trim_ascii();
        if name.eq_ignore_ascii_case(b"port") {
            if port.is_some() || !value.iter().all(u8::is_ascii_digit) {
                return None;
            }
            port = Some(
                str::from_utf8(value)
                    .ok()?
                    .parse::<NonZeroU16>()
                    .ok()?
                    .get(),
            );
        } else if name.eq_ignore_ascii_case(b"infohash") {
            hash_fields += 1;
            if hash_fields > MAX_INFOHASHES {
                return None;
            }
            if let Some(hash) = parse_hash(value) {
                infohashes.push(hash);
            }
        } else if name.eq_ignore_ascii_case(b"cookie") {
            if cookie.is_some() {
                return None;
            }
            cookie = Some(value);
        }
    }
    None
}

fn line_content(line: &[u8]) -> Option<&[u8]> {
    let line = line.strip_suffix(b"\n")?;
    Some(line.strip_suffix(b"\r").unwrap_or(line))
}

fn is_token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^`_|~".contains(&byte)
}

fn write_hex(output: &mut [u8], bytes: &[u8]) {
    for (&byte, pair) in bytes.iter().zip(output.as_chunks_mut::<2>().0) {
        pair[0] = HEX[usize::from(byte >> 4)];
        pair[1] = HEX[usize::from(byte & 0xf)];
    }
}

fn parse_hash(hex: &[u8]) -> Option<[u8; 20]> {
    if hex.len() != 40 {
        return None;
    }
    let mut hash = [0; 20];
    for (byte, pair) in hash.iter_mut().zip(hex.as_chunks::<2>().0) {
        *byte = (hex_digit(pair[0])? << 4) | hex_digit(pair[1])?;
    }
    Some(hash)
}

fn hex_digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}
