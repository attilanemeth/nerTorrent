use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use super::{
    IpFilter, MAX_LINE_BYTES, MAX_REPORTED_ERRORS, ParseError, ParseReport, Range, RangeError,
};

const BOM: &[u8] = b"\xef\xbb\xbf";
const BLOCK_LEVEL: u32 = 127;

pub(super) fn parse(bytes: &[u8], max_ranges: usize) -> (IpFilter, ParseReport) {
    let mut filter = IpFilter::default();
    let mut report = ParseReport::default();
    for line in bytes.split_inclusive(|&byte| byte == b'\n') {
        report.lines += 1;
        let line = line
            .strip_suffix(b"\r\n")
            .or_else(|| line.strip_suffix(b"\n"))
            .unwrap_or(line);
        let line = if report.lines == 1 {
            line.strip_prefix(BOM).unwrap_or(line)
        } else {
            line
        };
        let result = if line.len() > MAX_LINE_BYTES {
            Err(ParseError::LineTooLong)
        } else {
            parse_line(line.trim_ascii())
        };
        let error = match result {
            Ok(Some(range)) if report.ranges < max_ranges => {
                filter.push(range);
                report.ranges += 1;
                continue;
            }
            Ok(Some(_)) => Some(ParseError::Range(RangeError::TooManyRanges)),
            Ok(None) => None,
            Err(error) => Some(error),
        };
        report.skipped += 1;
        if let Some(error) = error
            && report.first_errors.len() < MAX_REPORTED_ERRORS
        {
            report.first_errors.push((report.lines, error));
        }
    }
    (filter.merge(), report)
}

fn parse_line(line: &[u8]) -> Result<Option<Range>, ParseError> {
    if line.is_empty() || line.starts_with(b"#") || line.starts_with(b"//") {
        return Ok(None);
    }

    // A DAT record starts with a literal address and a dash before the first comma.
    // A PeerGuardian label may also contain commas and dashes.
    if let Some((addresses, fields)) = split_once(line, b',')
        && let Some((first, last)) = split_once(addresses, b'-')
        && let Some(first) = parse_address(first.trim_ascii())
    {
        let (access, _description) = split_once(fields, b',').ok_or(ParseError::InvalidAccess)?;
        let access = decimal(access.trim_ascii()).ok_or(ParseError::InvalidAccess)?;
        let last = parse_address(last.trim_ascii()).ok_or(ParseError::InvalidAddress)?;
        let range = Range::new(first, last).map_err(ParseError::Range)?;
        return Ok((access < BLOCK_LEVEL).then_some(range));
    }

    if let Some(dash) = line.iter().rposition(|&byte| byte == b'-') {
        let (first, last) = peer_guardian(&line[..dash], &line[dash + 1..])?;
        return Range::new(first, last).map(Some).map_err(ParseError::Range);
    }

    cidr(line).map(Some)
}

fn peer_guardian(label_and_first: &[u8], last: &[u8]) -> Result<(IpAddr, IpAddr), ParseError> {
    // An IPv6 address with a dotted IPv4 tail is at most 45 bytes, plus optional brackets.
    const MAX_ENDPOINT_BYTES: usize = 47;
    let last = parse_peer_guardian_address(last.trim_ascii()).ok_or(ParseError::InvalidAddress)?;
    let label_and_first = label_and_first.trim_ascii_end();
    if last.is_ipv4() {
        let separator = label_and_first
            .iter()
            .rposition(|&byte| byte == b':')
            .ok_or(ParseError::InvalidRangeSyntax)?;
        let first = parse_address(label_and_first[separator + 1..].trim_ascii_start())
            .ok_or(ParseError::InvalidAddress)?;
        return Ok((first, last));
    }

    let mut first = None;
    for (index, _) in label_and_first
        .iter()
        .enumerate()
        .rev()
        .filter(|&(_, &byte)| byte == b':')
    {
        let candidate = label_and_first[index + 1..].trim_ascii_start();
        if candidate.len() > MAX_ENDPOINT_BYTES {
            break;
        }
        if let Some(address) = parse_peer_guardian_address(candidate) {
            first = Some(address);
        }
    }
    Ok((first.ok_or(ParseError::InvalidRangeSyntax)?, last))
}

fn parse_peer_guardian_address(bytes: &[u8]) -> Option<IpAddr> {
    if let Some(bytes) = bytes.strip_prefix(b"[") {
        return parse_ipv6(bytes.strip_suffix(b"]")?);
    }
    parse_address(bytes)
}

fn cidr(line: &[u8]) -> Result<Range, ParseError> {
    let Some((address, prefix)) = split_once(line, b'/') else {
        let address = parse_address(line).ok_or(ParseError::InvalidAddress)?;
        return Range::new(address, address).map_err(ParseError::Range);
    };
    let address = parse_address(address.trim_ascii()).ok_or(ParseError::InvalidAddress)?;
    let prefix = decimal(prefix.trim_ascii()).ok_or(ParseError::InvalidPrefix)?;
    let (first, last) = match address {
        IpAddr::V4(address) if prefix <= u32::BITS => {
            let host = u32::MAX.checked_shr(prefix).unwrap_or(0);
            let bits = address.to_bits();
            (
                IpAddr::V4(Ipv4Addr::from_bits(bits & !host)),
                IpAddr::V4(Ipv4Addr::from_bits(bits | host)),
            )
        }
        IpAddr::V6(address) if prefix <= u128::BITS => {
            let host = u128::MAX.checked_shr(prefix).unwrap_or(0);
            let bits = address.to_bits();
            (
                IpAddr::V6(Ipv6Addr::from_bits(bits & !host)),
                IpAddr::V6(Ipv6Addr::from_bits(bits | host)),
            )
        }
        _ => return Err(ParseError::InvalidPrefix),
    };
    Range::new(first, last).map_err(ParseError::Range)
}

fn parse_address(bytes: &[u8]) -> Option<IpAddr> {
    if bytes.contains(&b':') {
        return parse_ipv6(bytes);
    }
    let mut parts = bytes.split(|&byte| byte == b'.');
    let mut octets = [0; 4];
    for octet in &mut octets {
        let part = parts.next()?;
        if part.len() > 3 {
            return None;
        }
        *octet = u8::try_from(decimal(part)?).ok()?;
    }
    parts
        .next()
        .is_none()
        .then_some(IpAddr::V4(Ipv4Addr::from(octets)))
}

fn parse_ipv6(bytes: &[u8]) -> Option<IpAddr> {
    str::from_utf8(bytes).ok()?.parse().ok().map(IpAddr::V6)
}

fn decimal(bytes: &[u8]) -> Option<u32> {
    let mut value = 0_u32;
    for &byte in bytes {
        if !byte.is_ascii_digit() {
            return None;
        }
        value = value
            .saturating_mul(10)
            .saturating_add(u32::from(byte - b'0'));
    }
    (!bytes.is_empty()).then_some(value)
}

fn split_once(bytes: &[u8], delimiter: u8) -> Option<(&[u8], &[u8])> {
    let index = bytes.iter().position(|&byte| byte == delimiter)?;
    Some((&bytes[..index], &bytes[index + 1..]))
}
