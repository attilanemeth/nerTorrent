//! HTTP tracker protocol (BEP 3, BEP 7, BEP 23, BEP 48), sans-IO.

use std::fmt::Write as _;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use nt_bencode::{Dict, Value};
use nt_core::Id20;

use crate::ResponseLimits;
use crate::types::{AnnounceRequest, AnnounceResponse, ScrapeEntry, ScrapeResponse, TrackerError};

mod bencode;

// Include response metadata and allow extra fields around the standard entries.
const RESPONSE_METADATA_NODES: usize = 64;
const NODES_PER_DICTIONARY_PEER: usize = 9;
const NODES_PER_SCRAPE_ENTRY: usize = 10;

/// Interval assumed when a tracker response omits `interval`.
pub const DEFAULT_INTERVAL: u32 = 1800;

fn is_unreserved(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~')
}

/// Appends `bytes` percent-encoded byte by byte: every byte outside the RFC 3986 unreserved
/// set (`A-Z a-z 0-9 - _ . ~`) becomes `%XX` (uppercase hex).
pub fn percent_encode_into(out: &mut String, bytes: &[u8]) {
    for &b in bytes {
        if is_unreserved(b) {
            out.push(char::from(b));
        } else {
            // Writing to a String can't fail.
            let _ = write!(out, "%{b:02X}");
        }
    }
}

/// Percent-encodes into a new string. See [`percent_encode_into`].
#[must_use]
pub fn percent_encode(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 3);
    percent_encode_into(&mut s, bytes);
    s
}

/// Appends `?` or `&` as needed so `key=value` pairs can follow `base`.
fn push_separator(url: &mut String) {
    match url.split_once('?') {
        None => url.push('?'),
        Some((_, query)) if !query.is_empty() && !query.ends_with('&') => url.push('&'),
        Some(_) => {}
    }
}

fn without_fragment(url: &str) -> &str {
    url.split_once('#').map_or(url, |(base, _)| base)
}

/// Builds the announce URL: `base` plus the BEP 3 query, appended with `&` if `base` already
/// has a query string. The fragment is removed before appending the query.
/// `info_hash` and `peer_id` are percent-encoded byte-wise.
#[must_use]
pub fn build_announce_url(base: &str, req: &AnnounceRequest) -> String {
    build_announce_url_with_ips(base, req, None, None)
}

pub(crate) fn build_announce_url_with_ips(
    base: &str,
    req: &AnnounceRequest,
    ipv4: Option<Ipv4Addr>,
    ipv6: Option<Ipv6Addr>,
) -> String {
    let base = without_fragment(base);
    let mut u = String::with_capacity(base.len() + 220);
    u.push_str(base);
    push_separator(&mut u);
    u.push_str("info_hash=");
    percent_encode_into(&mut u, &req.info_hash.0);
    u.push_str("&peer_id=");
    percent_encode_into(&mut u, &req.peer_id.0);
    let _ = write!(
        u,
        "&port={}&uploaded={}&downloaded={}&left={}&compact={}&key={:08x}",
        req.port,
        req.uploaded,
        req.downloaded,
        req.left,
        u8::from(req.compact),
        req.key
    );
    if let Some(n) = req.numwant {
        let _ = write!(u, "&numwant={n}");
    }
    if let Some(e) = req.event {
        let _ = write!(u, "&event={}", e.as_str());
    }
    if let Some(ip) = req.ip {
        u.push_str("&ip=");
        percent_encode_into(&mut u, ip.to_string().as_bytes());
    }
    if let Some(id) = &req.tracker_id {
        u.push_str("&trackerid=");
        percent_encode_into(&mut u, id.as_bytes());
    }
    if let Some(ip) = ipv4 {
        let _ = write!(u, "&ipv4={ip}");
    }
    if let Some(ip) = ipv6 {
        u.push_str("&ipv6=");
        percent_encode_into(&mut u, ip.to_string().as_bytes());
    }
    u
}

/// Derives the scrape URL from an announce URL (BEP 48): the last path segment must start
/// with `announce`, and that prefix is replaced by `scrape`. Returns `None` otherwise (the
/// tracker doesn't support scrape).
#[must_use]
pub fn scrape_url(announce_url: &str) -> Option<String> {
    let announce_url = without_fragment(announce_url);
    let (before_query, query) = match announce_url.split_once('?') {
        Some((a, q)) => (a, Some(q)),
        None => (announce_url, None),
    };
    // Don't look for the last '/' inside the scheme/authority.
    let path_start = before_query.find("://").map_or(0, |i| i + 3);
    let slash = before_query[path_start..].rfind('/')? + path_start;
    let (head, last) = before_query.split_at(slash + 1);
    let rest = last.strip_prefix("announce")?;
    let mut out = format!("{head}scrape{rest}");
    if let Some(q) = query {
        out.push('?');
        out.push_str(q);
    }
    Some(out)
}

/// Builds a scrape URL for `hashes` from the tracker's scrape base URL, dropping any fragment.
#[must_use]
pub fn build_scrape_url(scrape_base: &str, hashes: &[Id20]) -> String {
    let mut u = String::from(without_fragment(scrape_base));
    for (i, h) in hashes.iter().enumerate() {
        if i == 0 {
            push_separator(&mut u);
        } else {
            u.push('&');
        }
        u.push_str("info_hash=");
        percent_encode_into(&mut u, &h.0);
    }
    u
}

fn uint(d: &Dict<'_>, key: &[u8]) -> Option<u32> {
    d.get_int(key).and_then(|i| u32::try_from(i).ok())
}

fn lossy(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

/// Parses BEP 23 compact IPv4 peers (6 bytes each). Trailing bytes that don't form a whole
/// entry are ignored. Returns at most the default peer limit (2048).
#[must_use]
pub fn parse_compact_v4(b: &[u8]) -> Vec<SocketAddr> {
    parse_compact_v4_with_limit(b, ResponseLimits::DEFAULT.peers)
}

/// Parses up to `limit` complete compact peer entries.
#[must_use]
pub fn parse_compact_v4_with_limit(b: &[u8], limit: usize) -> Vec<SocketAddr> {
    b.as_chunks::<6>()
        .0
        .iter()
        .take(limit)
        .map(|c| {
            SocketAddr::new(
                IpAddr::V4(Ipv4Addr::new(c[0], c[1], c[2], c[3])),
                u16::from_be_bytes([c[4], c[5]]),
            )
        })
        .collect()
}

/// Parses BEP 7 compact IPv6 peers (18 bytes each) up to the default peer limit (2048).
#[must_use]
pub fn parse_compact_v6(b: &[u8]) -> Vec<SocketAddr> {
    parse_compact_v6_with_limit(b, ResponseLimits::DEFAULT.peers)
}

/// Parses up to `limit` complete compact peer entries.
#[must_use]
pub fn parse_compact_v6_with_limit(b: &[u8], limit: usize) -> Vec<SocketAddr> {
    b.as_chunks::<18>()
        .0
        .iter()
        .take(limit)
        .filter_map(|c| {
            let ip: [u8; 16] = c[..16].try_into().ok()?;
            Some(SocketAddr::new(
                IpAddr::V6(Ipv6Addr::from(ip)),
                u16::from_be_bytes([c[16], c[17]]),
            ))
        })
        .collect()
}

/// Parses a bencoded announce response body.
///
/// Handles `failure reason`, compact `peers`/`peers6` and the original list-of-dicts peer
/// model (entries whose `ip` is not a literal IP address are skipped, since resolving names
/// is not this crate's sans-IO job). A missing `interval` becomes [`DEFAULT_INTERVAL`].
pub fn parse_announce_response(body: &[u8]) -> Result<AnnounceResponse, TrackerError> {
    parse_announce_response_with_limits(body, ResponseLimits::default())
}

/// Parses the response with explicit size and entry limits. The bencode tree
/// is limited to 64 nodes plus nine per allowed peer, counting dictionary keys.
pub fn parse_announce_response_with_limits(
    body: &[u8],
    limits: ResponseLimits,
) -> Result<AnnounceResponse, TrackerError> {
    let nodes = RESPONSE_METADATA_NODES
        .saturating_add(limits.peers.saturating_mul(NODES_PER_DICTIONARY_PEER));
    let value = bencode::decode(body, limits.http_body_bytes, nodes)?;
    let Value::Dict(d) = &value else {
        return Err(TrackerError::InvalidResponse(
            "response is not a dictionary",
        ));
    };
    if let Some(reason) = d.get_bytes(b"failure reason") {
        return Err(TrackerError::Failure(lossy(reason)));
    }
    let mut resp = AnnounceResponse {
        interval: uint(d, b"interval").unwrap_or(DEFAULT_INTERVAL),
        min_interval: uint(d, b"min interval"),
        complete: uint(d, b"complete"),
        incomplete: uint(d, b"incomplete"),
        warning: d.get_bytes(b"warning message").map(lossy),
        tracker_id: d.get_bytes(b"tracker id").map(lossy),
        peers: Vec::new(),
    };
    let peers = d.get(b"peers");
    let v6 = d.get_bytes(b"peers6");
    let v4_count = match peers {
        Some(Value::Bytes(b)) => b.len() / 6,
        Some(Value::List(l)) => l.len(),
        _ => 0,
    };
    if v4_count.saturating_add(v6.map_or(0, |b| b.len() / 18)) > limits.peers {
        return Err(TrackerError::ResponseTooLarge);
    }
    match peers {
        Some(Value::Bytes(b)) => {
            if !b.len().is_multiple_of(6) {
                return Err(TrackerError::InvalidResponse(
                    "compact peers length is not a multiple of 6",
                ));
            }
            resp.peers = parse_compact_v4_with_limit(b, limits.peers);
        }
        Some(Value::List(l)) => {
            for item in l.iter() {
                let Value::Dict(p) = item else { continue };
                let Some(ip) = p
                    .get_bytes(b"ip")
                    .and_then(|b| std::str::from_utf8(b).ok())
                    .and_then(|s| s.parse::<IpAddr>().ok())
                else {
                    continue;
                };
                let Some(port) = p.get_int(b"port").and_then(|i| u16::try_from(i).ok()) else {
                    continue;
                };
                resp.peers.push(SocketAddr::new(ip, port));
            }
        }
        Some(_) => return Err(TrackerError::InvalidResponse("peers has wrong type")),
        None => {}
    }
    if let Some(b) = v6 {
        if !b.len().is_multiple_of(18) {
            return Err(TrackerError::InvalidResponse(
                "compact peers6 length is not a multiple of 18",
            ));
        }
        resp.peers
            .extend(parse_compact_v6_with_limit(b, limits.peers));
    }
    Ok(resp)
}

/// Parses a bencoded scrape response into `(info_hash, entry)` pairs. Accepts both
/// `failure reason` and the BEP 48 spelling `failure_reason` as tracker failures.
pub fn parse_scrape_response(body: &[u8]) -> Result<Vec<(Id20, ScrapeEntry)>, TrackerError> {
    parse_scrape_response_with_limits(body, ResponseLimits::default())
}

/// Parses the response with explicit size and entry limits. The bencode tree
/// is limited to 64 nodes plus ten per allowed scrape entry, counting dictionary keys.
pub fn parse_scrape_response_with_limits(
    body: &[u8],
    limits: ResponseLimits,
) -> Result<Vec<(Id20, ScrapeEntry)>, TrackerError> {
    Ok(parse_scrape_response_with_metadata(body, limits)?.entries)
}

/// Parses the scrape entries and the optional `flags.min_request_interval` from one response.
pub fn parse_scrape_response_with_metadata(
    body: &[u8],
    limits: ResponseLimits,
) -> Result<ScrapeResponse, TrackerError> {
    let nodes = RESPONSE_METADATA_NODES.saturating_add(
        limits
            .http_scrape_entries
            .saturating_mul(NODES_PER_SCRAPE_ENTRY),
    );
    let value = bencode::decode(body, limits.http_body_bytes, nodes)?;
    let Value::Dict(d) = &value else {
        return Err(TrackerError::InvalidResponse(
            "response is not a dictionary",
        ));
    };
    if let Some(reason) = d
        .get_bytes(b"failure reason")
        .or_else(|| d.get_bytes(b"failure_reason"))
    {
        return Err(TrackerError::Failure(lossy(reason)));
    }
    let files = d
        .get_dict(b"files")
        .ok_or(TrackerError::InvalidResponse("missing files dictionary"))?;
    if files.len() > limits.http_scrape_entries {
        return Err(TrackerError::ResponseTooLarge);
    }
    let mut out = Vec::with_capacity(files.len());
    for (k, v) in files.iter() {
        let (Some(hash), Value::Dict(e)) = (Id20::from_slice(k), v) else {
            continue;
        };
        out.push((
            hash,
            ScrapeEntry {
                complete: uint(e, b"complete"),
                downloaded: uint(e, b"downloaded").unwrap_or(0),
                incomplete: uint(e, b"incomplete"),
            },
        ));
    }
    Ok(ScrapeResponse {
        entries: out,
        min_request_interval: d
            .get_dict(b"flags")
            .and_then(|flags| uint(flags, b"min_request_interval")),
    })
}

#[cfg(test)]
mod tests {
    use nt_bencode::OwnedValue;

    use super::*;
    use crate::types::Event;

    fn req() -> AnnounceRequest {
        let mut r = AnnounceRequest::new(Id20([0xAB; 20]), Id20(*b"-NT0001-abcdefghijkl"), 6881);
        r.left = 1000;
        r.key = 0xDEAD_BEEF;
        r
    }

    #[test]
    fn encodes_all_256_bytes() {
        for b in 0..=255u8 {
            let s = percent_encode(&[b]);
            if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
                assert_eq!(s, char::from(b).to_string());
            } else {
                assert_eq!(s, format!("%{b:02X}"), "byte {b}");
            }
        }
        let all: Vec<u8> = (0..=255).collect();
        let s = percent_encode(&all);
        assert!(s.is_ascii());
        assert!(s.starts_with("%00%01"));
    }

    #[test]
    fn announce_url_exact() {
        let mut r = req();
        r.event = Some(Event::Started);
        r.numwant = Some(50);
        let u = build_announce_url("http://t.example/announce", &r);
        assert_eq!(
            u,
            "http://t.example/announce?info_hash=%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB\
             &peer_id=-NT0001-abcdefghijkl&port=6881&uploaded=0&downloaded=0&left=1000&compact=1\
             &key=deadbeef&numwant=50&event=started"
        );
    }

    #[test]
    fn announce_url_appends_to_existing_query() {
        let u = build_announce_url("http://t/announce?passkey=abc", &req());
        assert!(u.starts_with("http://t/announce?passkey=abc&info_hash="));
        let u = build_announce_url("http://t/announce?", &req());
        assert!(u.starts_with("http://t/announce?info_hash="));
    }

    #[test]
    fn announce_and_scrape_drop_fragments_before_assembling_queries() {
        let announce = "https://t.example/announce?passkey=a%23b#fragment?discard=1";
        let url = build_announce_url(announce, &req());
        assert!(url.starts_with("https://t.example/announce?passkey=a%23b&info_hash="));
        assert!(!url.contains('#'));
        assert_eq!(
            scrape_url(announce).as_deref(),
            Some("https://t.example/scrape?passkey=a%23b")
        );
        assert_eq!(scrape_url("https://t.example/other#/announce"), None);
        let url = build_scrape_url(
            "https://t.example/scrape#ignored?passkey=x",
            &[Id20([1; 20])],
        );
        assert!(url.starts_with("https://t.example/scrape?info_hash="));
        assert!(!url.contains('#'));
    }

    #[test]
    fn announce_url_optional_fields() {
        let mut r = req();
        r.ip = Some("::1".parse().unwrap());
        r.tracker_id = Some("a b".into());
        r.compact = false;
        let u = build_announce_url("http://t/a", &r);
        assert!(u.contains("&ip=%3A%3A1"));
        assert!(u.contains("&trackerid=a%20b"));
        assert!(u.contains("&compact=0"));
        assert!(!u.contains("numwant"));
        assert!(!u.contains("event"));
    }

    #[test]
    fn scrape_urls() {
        assert_eq!(
            scrape_url("http://t.example/announce").as_deref(),
            Some("http://t.example/scrape")
        );
        assert_eq!(
            scrape_url("http://t.example/x/announce.php?k=v").as_deref(),
            Some("http://t.example/x/scrape.php?k=v")
        );
        assert_eq!(scrape_url("http://t.example/a/other"), None);
        assert_eq!(scrape_url("http://t.example"), None);
        assert_eq!(scrape_url("http://t.example/a/xannounce"), None);
        let u = build_scrape_url("http://t/scrape", &[Id20([1; 20]), Id20([0x20; 20])]);
        assert!(u.starts_with("http://t/scrape?info_hash=%01"));
        assert!(u.contains("&info_hash=%20%20"));
    }

    #[test]
    fn compact_response() {
        let mut body =
            b"d8:completei5e10:incompletei2e8:intervali900e12:min intervali60e5:peers12:".to_vec();
        body.extend_from_slice(&[1, 2, 3, 4, 0x1A, 0xE1, 10, 0, 0, 1, 0, 80]);
        body.extend_from_slice(b"6:peers618:");
        body.extend_from_slice(&[0; 15]);
        body.extend_from_slice(&[1, 0x1F, 0x90]);
        body.push(b'e');
        let r = parse_announce_response(&body).unwrap();
        assert_eq!(r.interval, 900);
        assert_eq!(r.min_interval, Some(60));
        assert_eq!(r.complete, Some(5));
        assert_eq!(r.incomplete, Some(2));
        assert_eq!(
            r.peers,
            vec![
                "1.2.3.4:6881".parse().unwrap(),
                "10.0.0.1:80".parse().unwrap(),
                "[::1]:8080".parse().unwrap()
            ]
        );
    }

    #[test]
    fn dict_model_response() {
        let peer = |ip: &str, port: i64| {
            OwnedValue::dict()
                .with("ip", ip)
                .with("port", port)
                .with("peer id", &[7u8; 20][..])
        };
        let body = OwnedValue::dict()
            .with("interval", 1000)
            .with("warning message", "slow down")
            .with("tracker id", "tid")
            .with(
                "peers",
                vec![
                    peer("1.2.3.4", 5),
                    peer("example.com", 6),
                    peer("::1", 7),
                    peer("1.1.1.1", 70000),
                ],
            )
            .to_bytes();
        let r = parse_announce_response(&body).unwrap();
        assert_eq!(r.warning.as_deref(), Some("slow down"));
        assert_eq!(r.tracker_id.as_deref(), Some("tid"));
        assert_eq!(
            r.peers,
            vec!["1.2.3.4:5".parse().unwrap(), "[::1]:7".parse().unwrap()]
        );
    }

    #[test]
    fn failure_and_garbage() {
        assert_eq!(
            parse_announce_response(b"d14:failure reason9:not founde".as_slice()),
            Err(TrackerError::Failure("not found".into()))
        );
        for bad in [
            &b""[..],
            b"garbage",
            b"<html>502</html>",
            b"i5e",
            b"le",
            b"d8:intervali5e5:peers5:abcdee",
            b"d8:intervali5e5:peersi3ee",
            b"d6:peers618:abcdee",
        ] {
            assert!(
                matches!(
                    parse_announce_response(bad),
                    Err(TrackerError::InvalidResponse(_))
                ),
                "{}",
                String::from_utf8_lossy(bad)
            );
        }
    }

    #[test]
    fn missing_interval_defaults() {
        let r = parse_announce_response(b"d5:peers0:e").unwrap();
        assert_eq!(r.interval, DEFAULT_INTERVAL);
        assert!(r.peers.is_empty());
    }

    #[test]
    fn scrape_response() {
        let mut body = b"d5:filesd20:".to_vec();
        body.extend_from_slice(&[9; 20]);
        body.extend_from_slice(b"d8:completei1e10:downloadedi2e10:incompletei3eeee");
        let r = parse_scrape_response(&body).unwrap();
        assert_eq!(
            r,
            vec![(
                Id20([9; 20]),
                ScrapeEntry {
                    complete: Some(1),
                    downloaded: 2,
                    incomplete: Some(3)
                }
            )]
        );
        assert!(matches!(
            parse_scrape_response(b"de"),
            Err(TrackerError::InvalidResponse(_))
        ));
    }

    #[test]
    fn scrape_counts_preserve_missing_invalid_and_zero() {
        for (fields, seeders, leechers) in [
            ("", None, None),
            ("8:completei-1e10:incompletei4294967296e", None, None),
            ("8:completei4294967296e10:incompletei-1e", None, None),
            ("8:complete1:010:incomplete0:", None, None),
            ("8:completei0e", Some(0), None),
            ("10:incompletei0e", None, Some(0)),
            (
                "8:completei4294967295e10:incompletei0e",
                Some(u32::MAX),
                Some(0),
            ),
        ] {
            let body = format!("d5:filesd20:01234567890123456789d{fields}eee");
            let entries = parse_scrape_response(body.as_bytes()).unwrap();
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].1.complete, seeders);
            assert_eq!(entries[0].1.incomplete, leechers);
        }
    }

    #[test]
    fn scrape_minimum_request_interval_is_optional_and_unsigned() {
        for (value, expected) in [
            (120, Some(120)),
            (0, Some(0)),
            (-1, None),
            (i64::from(u32::MAX) + 1, None),
        ] {
            let body = format!("d5:filesde5:flagsd20:min_request_intervali{value}eee");
            let response =
                parse_scrape_response_with_metadata(body.as_bytes(), ResponseLimits::default())
                    .unwrap();
            assert_eq!(response.min_request_interval, expected);
            assert!(response.entries.is_empty());
        }
        let response =
            parse_scrape_response_with_metadata(b"d5:filesdee", ResponseLimits::default()).unwrap();
        assert_eq!(response.min_request_interval, None);
    }

    #[test]
    fn scrape_accepts_both_failure_keys() {
        for body in [b"d14:failure reason1:xe", b"d14:failure_reason1:xe"] {
            assert_eq!(
                parse_scrape_response(body),
                Err(TrackerError::Failure("x".into()))
            );
        }
        assert_eq!(
            parse_scrape_response(b"d14:failure reasoni0e14:failure_reason1:xe"),
            Err(TrackerError::Failure("x".into()))
        );
    }
}
