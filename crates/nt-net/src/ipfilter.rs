//! An immutable IPv4 and IPv6 blocklist. Parsing and lookup require no I/O.
//!
//! [`IpFilter::parse`] detects the format independently on each line. It accepts eMule
//! `first - last , access , description`, PeerGuardian `name:first-last`, and CIDR or
//! bare IP addresses. Dotted IPv4 addresses may have up to three decimal digits per octet,
//! including leading zeros. CIDR host bits are masked. IPv6 uses standard address syntax
//! and is supported in both range formats.
//! PeerGuardian uses the last colon before an IPv4 start address. When colons also belong
//! to an IPv6 start address, the longest valid address suffix wins. Use `[first]-[last]`
//! after the name to disambiguate an IPv6 range with a hex-like name suffix.
//!
//! Blank lines and whole-line `#` or `//` comments are skipped. ASCII whitespace, CRLF,
//! and an initial UTF-8 BOM are accepted. Names and descriptions are opaque bytes.
//! eMule access levels are unsigned decimal integers. Levels of 127 or higher are ignored
//! and never override another rule. Inverted and mixed-family ranges are rejected.

use std::net::IpAddr;

mod parse;
#[cfg(test)]
mod tests;

/// Maximum bytes per line, excluding the LF or CRLF terminator and an initial UTF-8 BOM.
pub const MAX_LINE_BYTES: usize = 4 * 1024;
/// Maximum number of input ranges stored before merging (across both families).
pub const MAX_RANGES: usize = 2_000_000;
/// Maximum number of line errors retained in a parse report.
pub const MAX_REPORTED_ERRORS: usize = 16;

/// Statistics for a blocklist parse, including skipped lines and bounded diagnostics.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ParseReport {
    /// Physical lines, counting a final unterminated line when present.
    pub lines: usize,
    /// Accepted blocking rules before coalescing.
    pub ranges: usize,
    /// Blank, comment, allowed, invalid, or over-limit lines.
    pub skipped: usize,
    /// Up to [`MAX_REPORTED_ERRORS`] failures, with one-based line numbers.
    pub first_errors: Vec<(usize, ParseError)>,
}

/// Reason a blocklist line could not be accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseError {
    LineTooLong,
    InvalidAddress,
    InvalidPrefix,
    InvalidAccess,
    InvalidRangeSyntax,
    Range(RangeError),
}

/// Reason an inclusive range could not be accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeError {
    MixedFamilies,
    Inverted,
    TooManyRanges,
}

/// The union of blocked IP ranges, coalesced within each address family.
///
/// IPv4-mapped IPv6 lookups use the IPv4 set. Ranges wholly inside `::ffff:0:0/96`
/// are likewise stored as IPv4. Broader IPv6 ranges, including `::/0`, apply to native
/// IPv6 lookups.
#[derive(Debug, Default)]
pub struct IpFilter {
    v4: Vec<(u32, u32)>,
    v6: Vec<(u128, u128)>,
}

impl IpFilter {
    /// Builds a filter from bytes with one pass over the input lines and no per-line
    /// allocations. Bad lines are skipped. After [`MAX_RANGES`] accepted blocking rules,
    /// further blocking rules are skipped and reported as over limit.
    pub fn parse(bytes: &[u8]) -> (Self, ParseReport) {
        parse::parse(bytes, MAX_RANGES)
    }

    /// Builds a filter from inclusive `(first, last)` pairs. Returns the first range
    /// error if an input pair is invalid or exceeds [`MAX_RANGES`].
    pub fn from_ranges(
        ranges: impl IntoIterator<Item = (IpAddr, IpAddr)>,
    ) -> Result<Self, RangeError> {
        let mut filter = Self::default();
        for (index, (first, last)) in ranges.into_iter().enumerate() {
            if index == MAX_RANGES {
                return Err(RangeError::TooManyRanges);
            }
            filter.push(Range::new(first, last)?);
        }
        Ok(filter.merge())
    }

    /// Checks an address in O(log n) time, where n is the number of merged ranges.
    pub fn is_blocked(&self, ip: IpAddr) -> bool {
        match ip.to_canonical() {
            IpAddr::V4(ip) => contains(&self.v4, ip.to_bits()),
            IpAddr::V6(ip) => contains(&self.v6, ip.to_bits()),
        }
    }

    /// Number of inclusive ranges after merging overlaps and adjacent pairs.
    pub fn len(&self) -> usize {
        self.v4.len() + self.v6.len()
    }

    /// Whether the filter contains no blocked addresses.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn push(&mut self, range: Range) {
        match range {
            Range::V4(first, last) => self.v4.push((first, last)),
            Range::V6(first, last) => self.v6.push((first, last)),
        }
    }

    fn merge(mut self) -> Self {
        merge_ranges(&mut self.v4, |ip| ip.saturating_add(1));
        merge_ranges(&mut self.v6, |ip| ip.saturating_add(1));
        self
    }
}

enum Range {
    V4(u32, u32),
    V6(u128, u128),
}

impl Range {
    fn new(first: IpAddr, last: IpAddr) -> Result<Self, RangeError> {
        if first.is_ipv4() == last.is_ipv4() && first > last {
            return Err(RangeError::Inverted);
        }
        match (first, last) {
            (IpAddr::V4(first), IpAddr::V4(last)) => Ok(Self::V4(first.to_bits(), last.to_bits())),
            (IpAddr::V6(first), IpAddr::V6(last)) => {
                if let (Some(first), Some(last)) = (first.to_ipv4_mapped(), last.to_ipv4_mapped()) {
                    return Ok(Self::V4(first.to_bits(), last.to_bits()));
                }
                Ok(Self::V6(first.to_bits(), last.to_bits()))
            }
            _ => Err(RangeError::MixedFamilies),
        }
    }
}

fn merge_ranges<T: Copy + Ord>(ranges: &mut Vec<(T, T)>, next: impl Fn(T) -> T) {
    ranges.sort_unstable_by_key(|&(first, _)| first);
    let mut merged = 0;
    for index in 0..ranges.len() {
        let (first, last) = ranges[index];
        if merged > 0 && first <= next(ranges[merged - 1].1) {
            let previous_last = &mut ranges[merged - 1].1;
            *previous_last = (*previous_last).max(last);
        } else {
            ranges[merged] = (first, last);
            merged += 1;
        }
    }
    ranges.truncate(merged);
    ranges.shrink_to_fit();
}

fn contains<T: Copy + Ord>(ranges: &[(T, T)], ip: T) -> bool {
    let index = ranges.partition_point(|&(first, _)| first <= ip);
    index > 0 && ip <= ranges[index - 1].1
}
