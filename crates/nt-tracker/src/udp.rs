//! UDP tracker protocol (BEP 15 and BEP 41), sans-IO: packet codecs, connection ID validity
//! and the retransmit schedule. Time is always passed in.

use std::borrow::Cow;
use std::net::{IpAddr, SocketAddr};
use std::time::{Duration, Instant};

use nt_core::Id20;
use url::{Position, Url};

use crate::ResponseLimits;
use crate::http::{parse_compact_v4_with_limit, parse_compact_v6_with_limit};
use crate::types::{AnnounceRequest, AnnounceResponse, Event, ScrapeEntry, TrackerError};

/// Magic constant that starts every connect request.
pub const PROTOCOL_ID: u64 = 0x0417_2710_1980;
/// Action codes.
pub const ACTION_CONNECT: u32 = 0;
/// Announce action.
pub const ACTION_ANNOUNCE: u32 = 1;
/// Scrape action.
pub const ACTION_SCRAPE: u32 = 2;
/// Error action.
pub const ACTION_ERROR: u32 = 3;
/// Maximum info hashes per scrape packet over IPv4 on a 1500-byte path.
pub const MAX_SCRAPE_HASHES: usize = scrape_batch_size(false);
/// Size of the fixed announce request header, before any extensions.
pub const ANNOUNCE_REQUEST_LEN: usize = 98;
const SCRAPE_REQUEST_HEADER_LEN: usize = 16;
const URL_DATA: u8 = 0x02;
const URL_DATA_CHUNK_LEN: usize = u8::MAX as usize;
const PATH_MTU: usize = 1500;
/// A connection id may be used for this long after it was received.
pub const CONNECTION_ID_VALIDITY: Duration = Duration::from_secs(60);
/// Largest `n` in the BEP 15 retransmit formula `15 * 2^n`.
pub const MAX_RETRANSMIT_N: u32 = 8;

const fn request_payload_limit(ipv6: bool) -> usize {
    PATH_MTU - if ipv6 { 40 } else { 20 } - 8
}

/// Number of 20-byte hashes that fit in one scrape request on a 1500-byte path,
/// including the base IPv4 or IPv6 header and the UDP header.
#[must_use]
pub const fn scrape_batch_size(ipv6: bool) -> usize {
    (request_payload_limit(ipv6) - SCRAPE_REQUEST_HEADER_LEN) / 20
}

/// A tracker connection id together with the time it was received.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ConnectionId {
    /// The 64-bit id.
    pub id: u64,
    /// When the connect response arrived.
    pub obtained: Instant,
}

impl ConnectionId {
    /// Wraps an id received at `now`.
    #[must_use]
    pub const fn new(id: u64, now: Instant) -> Self {
        Self { id, obtained: now }
    }

    /// Whether the id may still be used at `now` (valid for 60 s).
    #[must_use]
    pub fn is_valid(&self, now: Instant) -> bool {
        now.checked_duration_since(self.obtained)
            .is_some_and(|age| age < CONNECTION_ID_VALIDITY)
    }
}

/// BEP 15 retransmission timeout for attempt `n`: `15 * 2^n` seconds, or `None` once `n`
/// exceeds [`MAX_RETRANSMIT_N`] (the request is abandoned).
#[must_use]
pub fn retransmit_timeout(n: u32) -> Option<Duration> {
    RetransmitSchedule::BEP15.timeout(n)
}

/// A retransmit schedule: attempt `n` waits `base * 2^n`; attempts run for
/// `n in 0..=max_n`. [`RetransmitSchedule::BEP15`] is the standard; sessions and tests can
/// shorten it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct RetransmitSchedule {
    /// Timeout of the first attempt.
    pub base: Duration,
    /// Last attempt number (inclusive).
    pub max_n: u32,
}

impl RetransmitSchedule {
    /// `15 * 2^n` s for `n = 0..=8`.
    pub const BEP15: Self = Self {
        base: Duration::from_secs(15),
        max_n: MAX_RETRANSMIT_N,
    };

    /// A custom schedule.
    #[must_use]
    pub const fn new(base: Duration, max_n: u32) -> Self {
        Self { base, max_n }
    }

    /// Timeout for attempt `n`, or `None` if past the last attempt.
    #[must_use]
    pub fn timeout(&self, n: u32) -> Option<Duration> {
        (n <= self.max_n).then(|| {
            self.base
                .saturating_mul(1u32.checked_shl(n).unwrap_or(u32::MAX))
        })
    }
}

fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_be_bytes());
}

fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_be_bytes());
}

/// Encodes a connect request (16 bytes).
#[must_use]
pub fn encode_connect_request(transaction_id: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(16);
    put_u64(&mut out, PROTOCOL_ID);
    put_u32(&mut out, ACTION_CONNECT);
    put_u32(&mut out, transaction_id);
    out
}

const fn event_code(e: Option<Event>) -> u32 {
    match e {
        None => 0,
        Some(Event::Completed) => 1,
        Some(Event::Started) => 2,
        Some(Event::Stopped) => 3,
    }
}

/// Encodes a bare IPv4 announce request (98 bytes). For an IPv6 destination or a URL with
/// path and query data, use [`encode_announce_request_with_url_data`].
#[must_use]
pub fn encode_announce_request(
    connection_id: u64,
    transaction_id: u32,
    req: &AnnounceRequest,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(ANNOUNCE_REQUEST_LEN);
    write_announce_header(&mut out, connection_id, transaction_id, req, false);
    out
}

pub(crate) fn announce_request_string(url: &Url) -> Result<Cow<'_, str>, TrackerError> {
    let suffix = &url[Position::BeforePath..Position::AfterQuery];
    // Like libtorrent, treat a missing path as root. Keep the encoded query and its delimiter.
    let missing_path = url.path().is_empty();
    announce_packet_len(suffix.len() + usize::from(missing_path), false)?;
    Ok(if missing_path {
        if suffix.is_empty() {
            Cow::Borrowed("/")
        } else {
            Cow::Owned(format!("/{suffix}"))
        }
    } else {
        Cow::Borrowed(suffix)
    })
}

pub(crate) fn announce_packet_len(url_data_len: usize, ipv6: bool) -> Result<usize, TrackerError> {
    let limit = request_payload_limit(ipv6);
    if url_data_len > limit {
        return Err(TrackerError::RequestTooLarge);
    }
    let packet_len =
        ANNOUNCE_REQUEST_LEN + url_data_len + 2 * url_data_len.div_ceil(URL_DATA_CHUNK_LEN);
    if packet_len > limit {
        return Err(TrackerError::RequestTooLarge);
    }
    Ok(packet_len)
}

/// Encodes a BEP 15 announce with BEP 41 URLData. `request_string` is the serialized
/// URL path and query, including `?` when present. A nonempty string is encoded in
/// chunks of at most 255 bytes. The datagram boundary terminates the options.
///
/// The IP override is zero for IPv6 destinations. If the request would exceed a
/// 1500-byte packet with base IP and UDP headers, returns [`TrackerError::RequestTooLarge`]
/// so the full path and query are preserved.
pub fn encode_announce_request_with_url_data(
    connection_id: u64,
    transaction_id: u32,
    req: &AnnounceRequest,
    ipv6: bool,
    request_string: &str,
) -> Result<Vec<u8>, TrackerError> {
    let mut out = Vec::with_capacity(announce_packet_len(request_string.len(), ipv6)?);
    write_announce_header(&mut out, connection_id, transaction_id, req, ipv6);
    for chunk in request_string.as_bytes().chunks(URL_DATA_CHUNK_LEN) {
        out.extend_from_slice(&[URL_DATA, chunk.len() as u8]);
        out.extend_from_slice(chunk);
    }
    Ok(out)
}

fn write_announce_header(
    out: &mut Vec<u8>,
    connection_id: u64,
    transaction_id: u32,
    req: &AnnounceRequest,
    ipv6: bool,
) {
    put_u64(out, connection_id);
    put_u32(out, ACTION_ANNOUNCE);
    put_u32(out, transaction_id);
    out.extend_from_slice(&req.info_hash.0);
    out.extend_from_slice(&req.peer_id.0);
    put_u64(out, req.downloaded);
    put_u64(out, req.left);
    put_u64(out, req.uploaded);
    put_u32(out, event_code(req.event));
    let ip = match (ipv6, req.ip) {
        (false, Some(IpAddr::V4(a))) => u32::from(a),
        _ => 0,
    };
    put_u32(out, ip);
    put_u32(out, req.key);
    let numwant = req
        .numwant
        .map_or(-1, |n| i32::try_from(n).unwrap_or(i32::MAX));
    out.extend_from_slice(&numwant.to_be_bytes());
    out.extend_from_slice(&req.port.to_be_bytes());
}

/// Encodes an IPv4 scrape request for up to [`MAX_SCRAPE_HASHES`] hashes.
pub fn encode_scrape_request(
    connection_id: u64,
    transaction_id: u32,
    hashes: &[Id20],
) -> Result<Vec<u8>, TrackerError> {
    encode_scrape_request_for_family(connection_id, transaction_id, hashes, false)
}

/// Encodes a scrape request within the destination family's [`scrape_batch_size`].
pub fn encode_scrape_request_for_family(
    connection_id: u64,
    transaction_id: u32,
    hashes: &[Id20],
    ipv6: bool,
) -> Result<Vec<u8>, TrackerError> {
    if hashes.len() > scrape_batch_size(ipv6) {
        return Err(TrackerError::TooManyHashes);
    }
    let mut out = Vec::with_capacity(SCRAPE_REQUEST_HEADER_LEN + hashes.len() * 20);
    put_u64(&mut out, connection_id);
    put_u32(&mut out, ACTION_SCRAPE);
    put_u32(&mut out, transaction_id);
    for h in hashes {
        out.extend_from_slice(&h.0);
    }
    Ok(out)
}

/// A decoded tracker-to-client packet.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum UdpResponse {
    /// Connect response.
    Connect {
        /// Echoed transaction id.
        transaction_id: u32,
        /// The new connection id.
        connection_id: u64,
    },
    /// Announce response.
    Announce {
        /// Echoed transaction id.
        transaction_id: u32,
        /// Parsed response.
        response: AnnounceResponse,
    },
    /// Scrape response, one entry per requested hash in request order.
    Scrape {
        /// Echoed transaction id.
        transaction_id: u32,
        /// Per-hash numbers.
        entries: Vec<ScrapeEntry>,
    },
    /// Error packet.
    Error {
        /// Echoed transaction id.
        transaction_id: u32,
        /// Human-readable message.
        message: String,
    },
}

impl UdpResponse {
    /// Transaction id of any response kind.
    #[must_use]
    pub const fn transaction_id(&self) -> u32 {
        match self {
            Self::Connect { transaction_id, .. }
            | Self::Announce { transaction_id, .. }
            | Self::Scrape { transaction_id, .. }
            | Self::Error { transaction_id, .. } => *transaction_id,
        }
    }

    /// Extracts one scrape entry for each requested hash. BEP 15 replies carry counts in
    /// request order without hash IDs, so a short or overlong reply cannot be mapped safely.
    pub fn into_scrape_entries(self, expected: usize) -> Result<Vec<ScrapeEntry>, TrackerError> {
        let Self::Scrape { entries, .. } = self else {
            return Err(TrackerError::InvalidResponse(
                "expected UDP scrape response",
            ));
        };
        if entries.len() != expected {
            return Err(TrackerError::ScrapeCountMismatch {
                expected,
                actual: entries.len(),
            });
        }
        Ok(entries)
    }
}

fn be_u32(b: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_be_bytes(b.get(at..at + 4)?.try_into().ok()?))
}

pub(crate) const RESPONSE_HEADER_BYTES: usize = 8;

pub(crate) fn response_transaction(buf: &[u8]) -> Option<u32> {
    be_u32(buf, 4)
}

/// Decodes a response datagram. `peers_v6` says whether announce peers are 18-byte IPv6
/// entries (true when the request went out over an IPv6 socket) or 6-byte IPv4 entries.
pub fn decode_response(buf: &[u8], peers_v6: bool) -> Result<UdpResponse, TrackerError> {
    decode_response_with_limits(buf, peers_v6, ResponseLimits::default())
}

/// Decodes a UDP tracker reply with explicit datagram and peer limits.
/// Scrapes always obey the BEP 15 client batch size.
pub fn decode_response_with_limits(
    buf: &[u8],
    peers_v6: bool,
    limits: ResponseLimits,
) -> Result<UdpResponse, TrackerError> {
    if buf.len() > limits.udp_reply_bytes() {
        return Err(TrackerError::ResponseTooLarge);
    }
    const SHORT: TrackerError = TrackerError::InvalidResponse("udp packet too short");
    let action = be_u32(buf, 0).ok_or(SHORT)?;
    let transaction_id = be_u32(buf, 4).ok_or(SHORT)?;
    match action {
        ACTION_CONNECT => {
            let id = buf.get(8..16).ok_or(SHORT)?;
            let connection_id = u64::from_be_bytes(id.try_into().map_err(|_| SHORT)?);
            Ok(UdpResponse::Connect {
                transaction_id,
                connection_id,
            })
        }
        ACTION_ANNOUNCE => {
            let interval = be_u32(buf, 8).ok_or(SHORT)?;
            let incomplete = be_u32(buf, 12).ok_or(SHORT)?;
            let complete = be_u32(buf, 16).ok_or(SHORT)?;
            let rest = buf.get(20..).ok_or(SHORT)?;
            let entry = if peers_v6 { 18 } else { 6 };
            if !rest.len().is_multiple_of(entry) {
                return Err(TrackerError::InvalidResponse(
                    "udp announce peer list has a partial entry",
                ));
            }
            if rest.len() / entry > limits.peers {
                return Err(TrackerError::ResponseTooLarge);
            }
            let peers: Vec<SocketAddr> = if peers_v6 {
                parse_compact_v6_with_limit(rest, limits.peers)
            } else {
                parse_compact_v4_with_limit(rest, limits.peers)
            };
            Ok(UdpResponse::Announce {
                transaction_id,
                response: AnnounceResponse {
                    interval,
                    complete: Some(complete),
                    incomplete: Some(incomplete),
                    peers,
                    ..AnnounceResponse::default()
                },
            })
        }
        ACTION_SCRAPE => {
            let rest = buf.get(8..).ok_or(SHORT)?;
            if !rest.len().is_multiple_of(12) {
                return Err(TrackerError::InvalidResponse(
                    "udp scrape response has a partial entry",
                ));
            }
            if rest.len() / 12 > MAX_SCRAPE_HASHES {
                return Err(TrackerError::ResponseTooLarge);
            }
            let entries = rest
                .as_chunks::<12>()
                .0
                .iter()
                .map(|c| {
                    Ok(ScrapeEntry {
                        complete: Some(be_u32(c, 0).ok_or(SHORT)?),
                        downloaded: be_u32(c, 4).ok_or(SHORT)?,
                        incomplete: Some(be_u32(c, 8).ok_or(SHORT)?),
                    })
                })
                .collect::<Result<_, TrackerError>>()?;
            Ok(UdpResponse::Scrape {
                transaction_id,
                entries,
            })
        }
        ACTION_ERROR => Ok(UdpResponse::Error {
            transaction_id,
            message: String::from_utf8_lossy(buf.get(8..).ok_or(SHORT)?).into_owned(),
        }),
        _ => Err(TrackerError::InvalidResponse("unknown udp action")),
    }
}

/// Encodes a connect response (for fake trackers in tests and simulations).
#[must_use]
pub fn encode_connect_response(transaction_id: u32, connection_id: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(16);
    put_u32(&mut out, ACTION_CONNECT);
    put_u32(&mut out, transaction_id);
    put_u64(&mut out, connection_id);
    out
}

/// Encodes an announce response with IPv4 peers (for fake trackers in tests and simulations).
#[must_use]
pub fn encode_announce_response_v4(
    transaction_id: u32,
    interval: u32,
    leechers: u32,
    seeders: u32,
    peers: &[std::net::SocketAddrV4],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(20 + peers.len() * 6);
    put_u32(&mut out, ACTION_ANNOUNCE);
    put_u32(&mut out, transaction_id);
    put_u32(&mut out, interval);
    put_u32(&mut out, leechers);
    put_u32(&mut out, seeders);
    for p in peers {
        out.extend_from_slice(&p.ip().octets());
        out.extend_from_slice(&p.port().to_be_bytes());
    }
    out
}

/// Encodes an error packet (for fake trackers in tests and simulations).
#[must_use]
pub fn encode_error_response(transaction_id: u32, message: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + message.len());
    put_u32(&mut out, ACTION_ERROR);
    put_u32(&mut out, transaction_id);
    out.extend_from_slice(message.as_bytes());
    out
}

/// A parsed client-to-tracker packet, for fake trackers.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum UdpRequest {
    /// Connect request.
    Connect {
        /// Transaction id.
        transaction_id: u32,
    },
    /// Announce request.
    Announce {
        /// Connection id presented.
        connection_id: u64,
        /// Transaction id.
        transaction_id: u32,
        /// Info hash.
        info_hash: Id20,
        /// Port.
        port: u16,
        /// Event code (0 none, 1 completed, 2 started, 3 stopped).
        event: u32,
    },
    /// Scrape request.
    Scrape {
        /// Connection id presented.
        connection_id: u64,
        /// Transaction id.
        transaction_id: u32,
        /// Requested hashes.
        hashes: Vec<Id20>,
    },
}

/// Decodes a request datagram (server side; used by tests and simulated trackers).
pub fn decode_request(buf: &[u8]) -> Result<UdpRequest, TrackerError> {
    const BAD: TrackerError = TrackerError::InvalidResponse("bad udp request");
    let id = u64::from_be_bytes(buf.get(0..8).ok_or(BAD)?.try_into().map_err(|_| BAD)?);
    let action = be_u32(buf, 8).ok_or(BAD)?;
    let transaction_id = be_u32(buf, 12).ok_or(BAD)?;
    match action {
        ACTION_CONNECT if id == PROTOCOL_ID && buf.len() == 16 => {
            Ok(UdpRequest::Connect { transaction_id })
        }
        ACTION_ANNOUNCE if buf.len() >= ANNOUNCE_REQUEST_LEN => Ok(UdpRequest::Announce {
            connection_id: id,
            transaction_id,
            info_hash: Id20::from_slice(&buf[16..36]).ok_or(BAD)?,
            event: be_u32(buf, 80).ok_or(BAD)?,
            port: u16::from_be_bytes([buf[96], buf[97]]),
        }),
        ACTION_SCRAPE if (buf.len() - 16) / 20 > MAX_SCRAPE_HASHES => {
            Err(TrackerError::TooManyHashes)
        }
        ACTION_SCRAPE if (buf.len() - 16).is_multiple_of(20) => Ok(UdpRequest::Scrape {
            connection_id: id,
            transaction_id,
            hashes: buf[16..]
                .as_chunks::<20>()
                .0
                .iter()
                .map(|c| Id20(*c))
                .collect(),
        }),
        _ => Err(BAD),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schedule() {
        let secs: Vec<u64> = (0..=8)
            .map(|n| retransmit_timeout(n).unwrap().as_secs())
            .collect();
        assert_eq!(secs, [15, 30, 60, 120, 240, 480, 960, 1920, 3840]);
        assert_eq!(retransmit_timeout(9), None);
        let s = RetransmitSchedule::new(Duration::from_millis(10), 2);
        assert_eq!(s.timeout(2), Some(Duration::from_millis(40)));
        assert_eq!(s.timeout(3), None);
        assert!(
            RetransmitSchedule::new(Duration::from_secs(1), 100)
                .timeout(100)
                .is_some()
        );
    }

    #[test]
    fn connection_id_validity() {
        let t0 = Instant::now();
        let c = ConnectionId::new(7, t0);
        assert!(c.is_valid(t0));
        assert!(c.is_valid(t0 + Duration::from_secs(59)));
        assert!(!c.is_valid(t0 + Duration::from_secs(60)));
    }

    #[test]
    fn connect_request_vector() {
        assert_eq!(
            encode_connect_request(0xAABB_CCDD),
            [
                0, 0, 4, 0x17, 0x27, 0x10, 0x19, 0x80, 0, 0, 0, 0, 0xAA, 0xBB, 0xCC, 0xDD
            ]
        );
    }

    #[test]
    fn connect_response_vector() {
        let pkt = [0, 0, 0, 0, 0, 0, 0, 5, 1, 2, 3, 4, 5, 6, 7, 8];
        assert_eq!(
            decode_response(&pkt, false),
            Ok(UdpResponse::Connect {
                transaction_id: 5,
                connection_id: 0x0102_0304_0506_0708
            })
        );
        assert_eq!(
            encode_connect_response(5, 0x0102_0304_0506_0708),
            pkt.to_vec()
        );
    }

    fn sample_req() -> AnnounceRequest {
        let mut r = AnnounceRequest::new(Id20([0x11; 20]), Id20([0x22; 20]), 0x1AE1);
        r.downloaded = 1;
        r.left = 2;
        r.uploaded = 3;
        r.event = Some(Event::Started);
        r.key = 0x0A0B_0C0D;
        r
    }

    #[test]
    fn announce_request_vector() {
        let p = encode_announce_request(0x0102_0304_0506_0708, 9, &sample_req());
        assert_eq!(p.len(), ANNOUNCE_REQUEST_LEN);
        let mut expect = vec![1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 0, 1, 0, 0, 0, 9];
        expect.extend_from_slice(&[0x11; 20]);
        expect.extend_from_slice(&[0x22; 20]);
        expect.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 1]); // downloaded
        expect.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 2]); // left
        expect.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 3]); // uploaded
        expect.extend_from_slice(&[0, 0, 0, 2]); // event started
        expect.extend_from_slice(&[0, 0, 0, 0]); // ip
        expect.extend_from_slice(&[0x0A, 0x0B, 0x0C, 0x0D]); // key
        expect.extend_from_slice(&[0xFF; 4]); // num_want -1
        expect.extend_from_slice(&[0x1A, 0xE1]);
        assert_eq!(p, expect);
        assert_eq!(
            decode_request(&p),
            Ok(UdpRequest::Announce {
                connection_id: 0x0102_0304_0506_0708,
                transaction_id: 9,
                info_hash: Id20([0x11; 20]),
                port: 0x1AE1,
                event: 2
            })
        );
    }

    #[test]
    fn announce_url_data_vectors() {
        for (url, request_string) in [
            ("udp://tracker.example:80", "/"),
            ("udp://tracker.example:80/", "/"),
            ("udp://tracker.example:80/announce", "/announce"),
            ("udp://tracker.example:80?pk=1#ignored", "/?pk=1"),
            ("udp://tracker.example:80/announce?", "/announce?"),
            (
                "udp://u:p@tracker.example:80/dir%2Fsub?a=b%23c&c=d#ignored",
                "/dir%2Fsub?a=b%23c&c=d",
            ),
        ] {
            let url = Url::parse(url).unwrap();
            let extracted = announce_request_string(&url).unwrap();
            assert_eq!(extracted, request_string);
            let request = sample_req();
            let mut expected = encode_announce_request(1, 2, &request);
            expected.extend_from_slice(&[0x02, request_string.len().try_into().unwrap()]);
            expected.extend_from_slice(request_string.as_bytes());
            assert_eq!(
                encode_announce_request_with_url_data(1, 2, &request, false, &extracted),
                Ok(expected)
            );
        }
    }

    #[test]
    fn announce_url_data_chunks_at_255_bytes() {
        for (length, chunks) in [(255, &[255][..]), (256, &[255, 1]), (510, &[255, 255])] {
            let data = format!("/{}", "x".repeat(length - 1));
            let request = sample_req();
            let mut expected = encode_announce_request(1, 2, &request);
            let mut rest = data.as_bytes();
            for &count in chunks {
                expected.extend_from_slice(&[0x02, count]);
                let (chunk, tail) = rest.split_at(usize::from(count));
                expected.extend_from_slice(chunk);
                rest = tail;
            }
            assert!(rest.is_empty());
            assert_eq!(
                encode_announce_request_with_url_data(1, 2, &request, false, &data),
                Ok(expected)
            );
        }
    }

    #[test]
    fn announce_url_data_budget_and_ip_field_depend_on_destination() {
        let mut request = sample_req();
        request.ip = Some("192.0.2.42".parse().unwrap());
        for (ipv6, max_data, max_payload, ip) in [
            (false, 1362, 1472, [192, 0, 2, 42]),
            (true, 1342, 1452, [0; 4]),
        ] {
            let accepted = "/".repeat(max_data);
            let packet =
                encode_announce_request_with_url_data(1, 2, &request, ipv6, &accepted).unwrap();
            assert_eq!(packet.len(), max_payload);
            assert_eq!(packet[84..88], ip);
            let oversized = "/".repeat(max_data + 1);
            assert_eq!(
                encode_announce_request_with_url_data(1, 2, &request, ipv6, &oversized),
                Err(TrackerError::RequestTooLarge)
            );
        }
    }

    #[test]
    fn event_codes() {
        assert_eq!(event_code(None), 0);
        assert_eq!(event_code(Some(Event::Completed)), 1);
        assert_eq!(event_code(Some(Event::Started)), 2);
        assert_eq!(event_code(Some(Event::Stopped)), 3);
    }

    #[test]
    fn announce_response_vector() {
        let peers = [
            "1.2.3.4:6881".parse().unwrap(),
            "5.6.7.8:80".parse().unwrap(),
        ];
        let pkt = encode_announce_response_v4(77, 1800, 3, 4, &peers);
        assert_eq!(pkt.len(), 32);
        let UdpResponse::Announce {
            transaction_id,
            response,
        } = decode_response(&pkt, false).unwrap()
        else {
            panic!("not announce");
        };
        assert_eq!(transaction_id, 77);
        assert_eq!(response.interval, 1800);
        assert_eq!(response.incomplete, Some(3));
        assert_eq!(response.complete, Some(4));
        assert_eq!(
            response.peers,
            vec![
                "1.2.3.4:6881".parse::<SocketAddr>().unwrap(),
                "5.6.7.8:80".parse().unwrap()
            ]
        );
    }

    #[test]
    fn announce_response_v6_peers() {
        let mut pkt = vec![0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 10, 0, 0, 0, 0, 0, 0, 0, 0];
        pkt.extend_from_slice(&[0; 15]);
        pkt.extend_from_slice(&[1, 0, 80]);
        let UdpResponse::Announce { response, .. } = decode_response(&pkt, true).unwrap() else {
            panic!()
        };
        assert_eq!(
            response.peers,
            vec!["[::1]:80".parse::<SocketAddr>().unwrap()]
        );
        // 18 bytes is not a whole number of v4 entries... 18/6 == 3 so it parses as three v4
        assert!(decode_response(&pkt, false).is_ok());
        pkt.push(0);
        assert!(decode_response(&pkt, true).is_err());
    }

    #[test]
    fn scrape_vectors() {
        let h = [Id20([1; 20]), Id20([2; 20])];
        let p = encode_scrape_request(1, 2, &h).unwrap();
        assert_eq!(p.len(), 16 + 40);
        assert_eq!(&p[8..12], &[0, 0, 0, 2]);
        assert_eq!(
            decode_request(&p),
            Ok(UdpRequest::Scrape {
                connection_id: 1,
                transaction_id: 2,
                hashes: h.to_vec()
            })
        );

        let mut resp = vec![0, 0, 0, 2, 0, 0, 0, 2];
        for v in [1u32, 2, 3, 4, 5, 6] {
            resp.extend_from_slice(&v.to_be_bytes());
        }
        let UdpResponse::Scrape { entries, .. } = decode_response(&resp, false).unwrap() else {
            panic!()
        };
        assert_eq!(
            entries,
            vec![
                ScrapeEntry {
                    complete: Some(1),
                    downloaded: 2,
                    incomplete: Some(3)
                },
                ScrapeEntry {
                    complete: Some(4),
                    downloaded: 5,
                    incomplete: Some(6)
                },
            ]
        );
        resp.push(0);
        assert!(decode_response(&resp, false).is_err());
    }

    #[test]
    fn scrape_request_family_boundaries() {
        for (ipv6, count, headers) in [(false, 72, 28), (true, 71, 48)] {
            assert_eq!(scrape_batch_size(ipv6), count);
            let hashes = vec![Id20([1; 20]); count + 1];
            let packet = encode_scrape_request_for_family(1, 2, &hashes[..count], ipv6).unwrap();
            assert_eq!(
                &packet[..16],
                &[0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 2]
            );
            assert_eq!(&packet[16..], vec![1; count * 20]);
            assert_eq!(packet.len() + headers, 1484);
            assert_eq!(
                encode_scrape_request_for_family(1, 2, &hashes, ipv6),
                Err(TrackerError::TooManyHashes)
            );
        }
    }

    #[test]
    fn scrape_response_requires_exactly_one_entry_per_hash() {
        let mut packet = vec![0, 0, 0, 2, 0, 0, 0, 1];
        packet.extend_from_slice(&[0; 24]);
        for (end, actual) in [(8, 0), (32, 2)] {
            let response = decode_response(&packet[..end], false).unwrap();
            assert_eq!(
                response.into_scrape_entries(1),
                Err(TrackerError::ScrapeCountMismatch {
                    expected: 1,
                    actual
                })
            );
        }
        assert_eq!(
            decode_response(&packet[..20], false)
                .unwrap()
                .into_scrape_entries(1),
            Ok(vec![ScrapeEntry {
                complete: Some(0),
                downloaded: 0,
                incomplete: Some(0),
            }])
        );
    }

    #[test]
    fn error_vector() {
        let p = encode_error_response(3, "nope");
        assert_eq!(p, [0, 0, 0, 3, 0, 0, 0, 3, b'n', b'o', b'p', b'e']);
        assert_eq!(
            decode_response(&p, false),
            Ok(UdpResponse::Error {
                transaction_id: 3,
                message: "nope".into()
            })
        );
    }

    #[test]
    fn rejects_garbage() {
        for bad in [
            &[][..],
            &[0, 0, 0],
            &[0, 0, 0, 9, 0, 0, 0, 0],
            &[0, 0, 0, 0, 0, 0, 0, 1, 1, 2],
            &[0, 0, 0, 1, 0, 0, 0, 1, 0, 0],
        ] {
            assert!(decode_response(bad, false).is_err(), "{bad:?}");
        }
        assert!(decode_request(&[0; 3]).is_err());
        assert!(decode_request(&[0; 16]).is_err());
    }

    proptest::proptest! {
        #[test]
        fn never_panics(data in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..300), v6: bool) {
            let _ = decode_response(&data, v6);
            let _ = decode_request(&data);
        }
    }
}
