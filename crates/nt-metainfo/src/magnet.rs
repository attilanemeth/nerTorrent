//! Magnet links (BEP 9, BEP 46, BEP 53, BEP 52 `btmh`).

mod mutable;

pub use mutable::{MAX_MAGNET_SALT_BYTES, MutableMagnet, MutableMagnetError};

use std::fmt::Write as _;
use std::net::SocketAddr;
use std::ops::RangeInclusive;

use nt_core::{Id20, Id32, InfoHash};

use crate::error::MagnetError;
use crate::metainfo::tracker_url_fits;

/// Longest URI accepted, in bytes.
pub const MAX_URI_LEN: usize = 64 * 1024;
/// Default number of values retained per repeated parameter.
pub const MAX_PARAMETER_VALUES: usize = 256;
const PUBLIC_KEY_URN: &str = "urn:btpk:";

/// Parsing limits for a magnet URI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MagnetLimits {
    /// Maximum URI bytes, including the scheme (default [`MAX_URI_LEN`]).
    pub max_uri_len: usize,
    /// Maximum tracker URLs retained (default [`MAX_PARAMETER_VALUES`]).
    /// URLs longer than [`nt_core::MAX_TRACKER_URL_BYTES`] after decoding or URL
    /// serialisation are skipped before counting towards this limit.
    pub max_trackers: usize,
    /// Maximum web seed URLs retained (default [`MAX_PARAMETER_VALUES`]).
    pub max_web_seeds: usize,
    /// Maximum valid peer endpoints retained (default [`MAX_PARAMETER_VALUES`]).
    pub max_peers: usize,
    /// Maximum valid selection ranges retained (default [`MAX_PARAMETER_VALUES`]).
    pub max_selection_ranges: usize,
}

impl Default for MagnetLimits {
    fn default() -> Self {
        Self {
            max_uri_len: MAX_URI_LEN,
            max_trackers: MAX_PARAMETER_VALUES,
            max_web_seeds: MAX_PARAMETER_VALUES,
            max_peers: MAX_PARAMETER_VALUES,
            max_selection_ranges: MAX_PARAMETER_VALUES,
        }
    }
}

/// A parsed magnet link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Magnet {
    /// Torrent identity: v1 (`btih`), v2 (`btmh`) or hybrid (both).
    pub info_hash: InfoHash,
    /// `dn`: suggested display name.
    pub display_name: Option<String>,
    /// `tr`: tracker URLs, in order.
    pub trackers: Vec<String>,
    /// `ws`: web seed URLs.
    pub web_seeds: Vec<String>,
    /// `x.pe`: peer addresses to try immediately.
    pub peers: Vec<SocketAddr>,
    /// `so`: selected file indices (BEP 53), as inclusive ranges.
    pub select_only: Vec<RangeInclusive<u32>>,
}

fn hex_val(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

/// Decodes `%XX` escapes and `+` (as space) into a lossy UTF-8 string.
fn percent_decode(s: &str) -> Result<String, MagnetError> {
    Ok(String::from_utf8_lossy(&percent_decode_bytes(s)?).into_owned())
}

fn percent_decode_bytes(s: &str) -> Result<Vec<u8>, MagnetError> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' => {
                let hi = b.get(i + 1).copied().and_then(hex_val);
                let lo = b.get(i + 2).copied().and_then(hex_val);
                let (Some(hi), Some(lo)) = (hi, lo) else {
                    return Err(MagnetError::Percent);
                };
                out.push((hi << 4) | lo);
                i += 3;
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    Ok(out)
}

fn percent_encode(s: &str, out: &mut String) {
    for &c in s.as_bytes() {
        if c.is_ascii_alphanumeric() || matches!(c, b'-' | b'.' | b'_' | b'~') {
            out.push(c as char);
        } else {
            let _ = write!(out, "%{c:02X}");
        }
    }
}

fn hex_to_bytes<const N: usize>(s: &str) -> Option<[u8; N]> {
    let b = s.as_bytes();
    if b.len() != N * 2 {
        return None;
    }
    let mut out = [0u8; N];
    for (o, pair) in out.iter_mut().zip(b.as_chunks::<2>().0) {
        *o = hex_pair(*pair)?;
    }
    Some(out)
}

fn hex_pair([hi, lo]: [u8; 2]) -> Option<u8> {
    Some((hex_val(hi)? << 4) | hex_val(lo)?)
}

/// RFC 4648 base32 (no padding) of exactly 32 characters into 20 bytes.
fn base32_to_20(s: &str) -> Option<[u8; 20]> {
    if s.len() != 32 {
        return None;
    }
    let mut out = [0u8; 20];
    let mut acc: u32 = 0;
    let mut bits = 0;
    let mut n = 0;
    for c in s.bytes() {
        let v = match c.to_ascii_uppercase() {
            c @ b'A'..=b'Z' => c - b'A',
            c @ b'2'..=b'7' => c - b'2' + 26,
            _ => return None,
        };
        acc = (acc << 5) | u32::from(v);
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            *out.get_mut(n)? = (acc >> bits) as u8;
            acc &= (1 << bits) - 1;
            n += 1;
        }
    }
    (n == 20).then_some(out)
}

fn parse_so(s: &str, out: &mut Vec<RangeInclusive<u32>>, max: usize) {
    for part in s.split(',') {
        if out.len() >= max {
            return;
        }
        let range = match part.split_once('-') {
            Some((a, b)) => a.parse::<u32>().ok().zip(b.parse::<u32>().ok()),
            None => part.parse::<u32>().ok().map(|a| (a, a)),
        };
        if let Some((a, b)) = range
            && a <= b
        {
            out.push(a..=b);
        }
    }
}

fn push_capped<T>(v: &mut Vec<T>, item: T, max: usize) {
    if v.len() < max {
        v.push(item);
    }
}

fn magnet_query(uri: &str, max_uri_len: usize) -> Result<&str, MagnetError> {
    if uri.len() > max_uri_len {
        return Err(MagnetError::TooLong);
    }
    let (scheme, query) = uri.split_at_checked(8).ok_or(MagnetError::Scheme)?;
    if !scheme.eq_ignore_ascii_case("magnet:?") {
        return Err(MagnetError::Scheme);
    }
    Ok(query)
}

fn parameters(query: &str) -> impl Iterator<Item = (&str, Option<&str>)> {
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| match pair.split_once('=') {
            Some((key, value)) => (key, Some(value)),
            None => (pair, None),
        })
}

fn append_parameter(out: &mut String, key: &str, value: &str) {
    out.push('&');
    out.push_str(key);
    out.push('=');
    percent_encode(value, out);
}

impl Magnet {
    /// Parses a `magnet:?` URI.
    ///
    /// Accepts `xt=urn:btih:` (40 hex or 32 base32 characters), `xt=urn:btmh:1220<64 hex>`,
    /// or both (hybrid). Unknown parameters are ignored; unparsable `x.pe` and `so` entries
    /// are skipped. Each repeated parameter retains its first 256 valid values.
    /// A BEP 46 public-key source conflicts with an info-hash topic. Use
    /// [`MutableMagnet::parse`] for a mutable torrent.
    pub fn parse(uri: &str) -> Result<Self, MagnetError> {
        Self::parse_with_limits(uri, MagnetLimits::default())
    }

    /// Parses a magnet URI with custom length and retention limits.
    pub fn parse_with_limits(uri: &str, limits: MagnetLimits) -> Result<Self, MagnetError> {
        let query = magnet_query(uri, limits.max_uri_len)?;
        let mut v1: Option<Id20> = None;
        let mut v2: Option<Id32> = None;
        let mut has_public_key_source = false;
        let mut m = Self {
            info_hash: InfoHash::V1(Id20::default()),
            display_name: None,
            trackers: Vec::new(),
            web_seeds: Vec::new(),
            peers: Vec::new(),
            select_only: Vec::new(),
        };
        for (k, val) in parameters(query) {
            let key = percent_decode(k)?;
            let val = percent_decode(val.unwrap_or_default())?;
            match key.as_str() {
                "xt" => {
                    if let Some(h) = strip_urn(&val, "urn:btih:") {
                        let bytes = hex_to_bytes::<20>(h)
                            .or_else(|| base32_to_20(h))
                            .ok_or(MagnetError::BadInfoHash)?;
                        let id = Id20(bytes);
                        if v1.is_some_and(|old| old != id) {
                            return Err(MagnetError::Conflict);
                        }
                        v1 = Some(id);
                    } else if let Some(h) = strip_urn(&val, "urn:btmh:") {
                        let hex = h.strip_prefix("1220").ok_or(MagnetError::BadInfoHash)?;
                        let id = Id32(hex_to_bytes::<32>(hex).ok_or(MagnetError::BadInfoHash)?);
                        if v2.is_some_and(|old| old != id) {
                            return Err(MagnetError::Conflict);
                        }
                        v2 = Some(id);
                    }
                }
                "xs" if strip_urn(&val, PUBLIC_KEY_URN).is_some() => has_public_key_source = true,
                "dn" => {
                    m.display_name.get_or_insert(val);
                }
                "tr" if tracker_url_fits(&val) => {
                    push_capped(&mut m.trackers, val, limits.max_trackers);
                }
                "ws" => push_capped(&mut m.web_seeds, val, limits.max_web_seeds),
                "x.pe" if m.peers.len() < limits.max_peers => {
                    if let Ok(a) = val.parse::<SocketAddr>() {
                        m.peers.push(a);
                    }
                }
                "so" => parse_so(&val, &mut m.select_only, limits.max_selection_ranges),
                _ => {}
            }
        }
        m.info_hash = match (v1, v2) {
            (Some(v1), Some(v2)) => InfoHash::Hybrid { v1, v2 },
            (Some(v1), None) => InfoHash::V1(v1),
            (None, Some(v2)) => InfoHash::V2(v2),
            (None, None) => return Err(MagnetError::NoInfoHash),
        };
        if has_public_key_source {
            return Err(MagnetError::Conflict);
        }
        Ok(m)
    }

    /// Serialises back to a `magnet:?` URI (hex hashes, percent-encoded values).
    #[must_use]
    pub fn to_uri(&self) -> String {
        let mut s = String::from("magnet:?");
        if let Some(h) = self.info_hash.v1() {
            let _ = write!(s, "xt=urn:btih:{h}");
        }
        if let Some(h) = self.info_hash.v2() {
            if self.info_hash.v1().is_some() {
                s.push('&');
            }
            let _ = write!(s, "xt=urn:btmh:1220{h}");
        }
        if let Some(dn) = &self.display_name {
            append_parameter(&mut s, "dn", dn);
        }
        for (key, list) in [("tr", &self.trackers), ("ws", &self.web_seeds)] {
            for item in list {
                append_parameter(&mut s, key, item);
            }
        }
        for p in &self.peers {
            append_parameter(&mut s, "x.pe", &p.to_string());
        }
        if !self.select_only.is_empty() {
            let parts: Vec<String> = self
                .select_only
                .iter()
                .map(|r| {
                    if r.start() == r.end() {
                        r.start().to_string()
                    } else {
                        format!("{}-{}", r.start(), r.end())
                    }
                })
                .collect();
            s.push_str("&so=");
            s.push_str(&parts.join(","));
        }
        s
    }
}

fn strip_urn<'a>(val: &'a str, prefix: &str) -> Option<&'a str> {
    let head = val.get(..prefix.len())?;
    head.eq_ignore_ascii_case(prefix)
        .then(|| &val[prefix.len()..])
}

#[cfg(test)]
mod tests {
    use super::*;
    use nt_core::MAX_TRACKER_URL_BYTES;
    use proptest::prelude::*;

    const H1: &str = "0123456789abcdef0123456789abcdef01234567";
    const H2: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    #[test]
    fn v1_hex_with_params() {
        let uri = format!(
            "magnet:?xt=urn:btih:{H1}&dn=Hello%20World+x&tr=udp%3A%2F%2Ft.example%3A80%2Fannounce&tr=http://b/a&ws=http%3A%2F%2Fw%2F&x.pe=1.2.3.4:6881&x.pe=junk&so=0,2-4,9-3"
        );
        let m = Magnet::parse(&uri).unwrap();
        assert_eq!(m.info_hash, InfoHash::V1(H1.parse().unwrap()));
        assert_eq!(m.display_name.as_deref(), Some("Hello World x"));
        assert_eq!(m.trackers, ["udp://t.example:80/announce", "http://b/a"]);
        assert_eq!(m.web_seeds, ["http://w/"]);
        assert_eq!(m.peers, ["1.2.3.4:6881".parse::<SocketAddr>().unwrap()]);
        assert_eq!(m.select_only, vec![0..=0, 2..=4]);
        assert_eq!(Magnet::parse(&m.to_uri()).unwrap(), m);
    }

    #[test]
    fn base32() {
        // base32 of the 20 bytes 0x00..0x13
        let bytes: Vec<u8> = (0u8..20).collect();
        let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
        let mut s = String::new();
        let mut acc = 0u32;
        let mut bits = 0;
        for b in &bytes {
            acc = (acc << 8) | u32::from(*b);
            bits += 8;
            while bits >= 5 {
                bits -= 5;
                s.push(alphabet[((acc >> bits) & 31) as usize] as char);
            }
            acc &= (1 << bits) - 1;
        }
        assert_eq!(s.len(), 32);
        let m = Magnet::parse(&format!("magnet:?xt=urn:btih:{}", s.to_lowercase())).unwrap();
        assert_eq!(m.info_hash, InfoHash::V1(Id20::from_slice(&bytes).unwrap()));
    }

    #[test]
    fn v2_and_hybrid() {
        let m = Magnet::parse(&format!("magnet:?xt=urn:btmh:1220{H2}")).unwrap();
        assert_eq!(m.info_hash, InfoHash::V2(H2.parse().unwrap()));
        let m = Magnet::parse(&format!(
            "MAGNET:?xt=urn:btih:{H1}&xt=urn:btmh:1220{H2}&dn=x"
        ))
        .unwrap();
        assert_eq!(
            m.info_hash,
            InfoHash::Hybrid {
                v1: H1.parse().unwrap(),
                v2: H2.parse().unwrap()
            }
        );
        assert_eq!(Magnet::parse(&m.to_uri()).unwrap(), m);
    }

    #[test]
    fn errors() {
        assert_eq!(Magnet::parse("http://x"), Err(MagnetError::Scheme));
        assert_eq!(Magnet::parse("magnet:?dn=x"), Err(MagnetError::NoInfoHash));
        assert_eq!(
            Magnet::parse("magnet:?xt=urn:btih:abc"),
            Err(MagnetError::BadInfoHash)
        );
        assert_eq!(
            Magnet::parse(&format!("magnet:?xt=urn:btmh:1221{H2}")),
            Err(MagnetError::BadInfoHash)
        );
        assert_eq!(
            Magnet::parse(&format!("magnet:?xt=urn:btih:{H1}&dn=%zz")),
            Err(MagnetError::Percent)
        );
        let other = "f".repeat(40);
        assert_eq!(
            Magnet::parse(&format!("magnet:?xt=urn:btih:{H1}&xt=urn:btih:{other}")),
            Err(MagnetError::Conflict)
        );
    }

    #[test]
    fn magnet_uri_and_parameter_caps() {
        for count in [
            MAX_PARAMETER_VALUES - 1,
            MAX_PARAMETER_VALUES,
            MAX_PARAMETER_VALUES + 1,
        ] {
            let uri = format!(
                "magnet:?xt=urn:btih:{H1}{}{}",
                "&tr=t&ws=w&x.pe=1.2.3.4:1".repeat(count),
                "&so=0".repeat(count),
            );
            let result = Magnet::parse(&uri).unwrap();
            let expected = [count.min(MAX_PARAMETER_VALUES); 4];
            assert_eq!(
                [
                    result.trackers.len(),
                    result.web_seeds.len(),
                    result.peers.len(),
                    result.select_only.len()
                ],
                expected
            );

            let result = Magnet::parse_with_limits(
                &uri,
                MagnetLimits {
                    max_trackers: 1,
                    max_web_seeds: 2,
                    max_peers: 3,
                    max_selection_ranges: 4,
                    ..MagnetLimits::default()
                },
            )
            .unwrap();
            assert_eq!(
                [
                    result.trackers.len(),
                    result.web_seeds.len(),
                    result.peers.len(),
                    result.select_only.len()
                ],
                [1, 2, 3, 4]
            );
        }
        let base = format!("magnet:?xt=urn:btih:{H1}&unused=");
        for len in [MAX_URI_LEN - 1, MAX_URI_LEN, MAX_URI_LEN + 1] {
            let uri = format!("{base}{}", "x".repeat(len - base.len()));
            let result = Magnet::parse(&uri);
            if len <= MAX_URI_LEN {
                assert!(result.is_ok());
            } else {
                assert_eq!(result, Err(MagnetError::TooLong));
            }
        }
    }

    #[test]
    fn oversized_tracker_does_not_consume_the_count_limit() {
        let prefix = "https://tracker.example/";
        let path = "x".repeat(MAX_TRACKER_URL_BYTES - prefix.len() - 1);
        let uri = format!("magnet:?xt=urn:btih:{H1}&tr={prefix}{path}%78");
        let limits = MagnetLimits {
            max_trackers: 1,
            ..MagnetLimits::default()
        };
        let short = "https://backup.example/announce";
        let over_limit = format!("{uri}%78&tr={short}");
        assert_eq!(
            Magnet::parse_with_limits(&over_limit, limits)
                .unwrap()
                .trackers,
            [short]
        );
        let at_limit = format!("{uri}&tr={short}");
        assert_eq!(
            Magnet::parse_with_limits(&at_limit, limits)
                .unwrap()
                .trackers,
            [format!("{prefix}{path}x")]
        );
    }

    #[test]
    fn oversized_serialized_tracker_does_not_consume_the_count_limit() {
        let short = "https://backup.example/announce";
        let uri = format!(
            "magnet:?xt=urn:btih:{H1}&tr=https://t.example/{}&tr={short}",
            "%C3%A9".repeat(1_000),
        );
        let limits = MagnetLimits {
            max_trackers: 1,
            ..MagnetLimits::default()
        };

        let magnet = Magnet::parse_with_limits(&uri, limits).unwrap();
        assert_eq!(magnet.trackers, [short]);
    }

    proptest! {
        #[test]
        fn never_panics(s in "\\PC{0,200}") {
            let _ = Magnet::parse(&s);
            let _ = Magnet::parse(&format!("magnet:?{s}"));
        }

        #[test]
        fn round_trip(
            h in proptest::array::uniform20(any::<u8>()),
            dn in "\\PC{0,20}",
            trs in proptest::collection::vec("\\PC{0,30}", 0..4),
        ) {
            let m = Magnet {
                info_hash: InfoHash::V1(Id20(h)),
                display_name: Some(dn),
                trackers: trs,
                web_seeds: vec![],
                peers: vec![],
                select_only: vec![1..=3, 7..=7],
            };
            let back = Magnet::parse(&m.to_uri()).unwrap();
            // lossy UTF-8 never alters valid strings; `+` is always encoded as %2B.
            prop_assert_eq!(back, m);
        }
    }
}
