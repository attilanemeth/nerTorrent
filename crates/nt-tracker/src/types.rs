use std::{
    fmt,
    net::{IpAddr, SocketAddr},
};

use nt_core::{Id20, PeerId};

/// Announce event (BEP 3). `None` in [`AnnounceRequest::event`] is a regular re-announce.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Event {
    /// First announce of a download session.
    Started,
    /// Graceful shutdown.
    Stopped,
    /// The download just completed.
    Completed,
}

impl Event {
    /// Value of the HTTP `event` query parameter.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Stopped => "stopped",
            Self::Completed => "completed",
        }
    }
}

/// Everything a tracker needs to know in an announce, for both HTTP and UDP.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct AnnounceRequest {
    /// Torrent info hash (the 20-byte wire form for v2/hybrid torrents).
    pub info_hash: Id20,
    /// Our peer id.
    pub peer_id: PeerId,
    /// Port we accept connections on.
    pub port: u16,
    /// Total bytes uploaded this session.
    pub uploaded: u64,
    /// Total bytes downloaded this session.
    pub downloaded: u64,
    /// Bytes left to download.
    pub left: u64,
    /// Event, if any.
    pub event: Option<Event>,
    /// Number of peers wanted; `None` lets the tracker choose.
    pub numwant: Option<u32>,
    /// Random per-torrent key that lets the tracker recognise us across IP changes.
    pub key: u32,
    /// Ask for the compact peer format (HTTP only; UDP is always compact).
    pub compact: bool,
    /// Our external IP, if we want to override what the tracker sees.
    pub ip: Option<IpAddr>,
    /// `trackerid` echoed back from an earlier response (HTTP only).
    pub tracker_id: Option<String>,
}

impl AnnounceRequest {
    /// A request with the given identity and neutral defaults (compact, no event, nothing
    /// transferred, `left = 0`).
    #[must_use]
    pub fn new(info_hash: Id20, peer_id: PeerId, port: u16) -> Self {
        Self {
            info_hash,
            peer_id,
            port,
            uploaded: 0,
            downloaded: 0,
            left: 0,
            event: None,
            numwant: None,
            key: 0,
            compact: true,
            ip: None,
            tracker_id: None,
        }
    }
}

/// Parsed announce response (HTTP or UDP).
#[derive(Clone, PartialEq, Eq, Default, Debug)]
pub struct AnnounceResponse {
    /// Seconds to wait before the next regular announce.
    pub interval: u32,
    /// Lower bound the tracker enforces, if it said so.
    pub min_interval: Option<u32>,
    /// Seeders (`complete`), if reported.
    pub complete: Option<u32>,
    /// Leechers (`incomplete`), if reported.
    pub incomplete: Option<u32>,
    /// Peers (IPv4 and IPv6 combined).
    pub peers: Vec<SocketAddr>,
    /// Non-fatal `warning message`.
    pub warning: Option<String>,
    /// `tracker id` to send back in later announces.
    pub tracker_id: Option<String>,
}

/// Address classification of the final HTTP tracker response after redirects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HttpTrackerSource {
    /// The tracker responded over a direct connection to a public address.
    Public,
    /// The tracker responded over a direct connection to a non-public address.
    NonPublic,
    /// The responding tracker address was unavailable or the transport was caller-managed.
    Unknown,
}

impl HttpTrackerSource {
    pub(crate) fn from_remote_addr(remote: Option<SocketAddr>) -> Self {
        match remote {
            Some(addr) if crate::policy::is_public_ip(addr.ip()) => Self::Public,
            Some(_) => Self::NonPublic,
            None => Self::Unknown,
        }
    }
}

/// Per-torrent scrape numbers.
#[derive(Clone, Copy, PartialEq, Eq, Default, Debug)]
pub struct ScrapeEntry {
    /// Seeders, when explicitly supplied as a valid unsigned count.
    pub complete: Option<u32>,
    /// Completed downloads ever.
    pub downloaded: u32,
    /// Leechers, when explicitly supplied as a valid unsigned count.
    pub incomplete: Option<u32>,
}

/// Result of a multi-scrape, including any request interval advertised by the tracker.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScrapeResponse {
    /// Entries keyed by the requested 20-byte wire hashes.
    pub entries: Vec<(Id20, ScrapeEntry)>,
    /// Minimum time between scrape requests, in seconds, when supplied by an HTTP tracker.
    pub min_request_interval: Option<u32>,
}

/// Errors from building, sending or parsing tracker traffic.
#[derive(Clone, PartialEq, Eq, thiserror::Error)]
pub enum TrackerError {
    /// The tracker answered with a failure (`failure reason`, `failure_reason` or a UDP error packet).
    /// The raw message is available by matching this variant. Formatting omits it.
    #[error("tracker reported a failure")]
    Failure(String),
    /// A non-success HTTP status, possibly accompanied by a tracker rejection.
    /// Formatting omits the raw response message.
    #[error("HTTP status {status}")]
    HttpStatus {
        /// Numeric HTTP status code.
        status: u16,
        /// The tracker failure message, if the body supplied one.
        failure_reason: Option<String>,
    },
    /// The response is malformed.
    #[error("invalid tracker response: {0}")]
    InvalidResponse(&'static str),
    /// The tracker URL can't be used.
    #[error("bad tracker url: {0}")]
    BadUrl(String),
    /// The URL scheme is not http, https or udp.
    #[error("unsupported tracker scheme: {0}")]
    UnsupportedScheme(String),
    /// The response exceeded a byte or entry cap.
    #[error("tracker response too large")]
    ResponseTooLarge,
    /// The UDP announce path and query would exceed the request's datagram budget.
    #[error("UDP tracker announce request too large")]
    RequestTooLarge,
    /// A UDP scrape reply had a different number of entries than the corresponding request.
    #[error("UDP tracker scrape returned {actual} entries, expected {expected}")]
    ScrapeCountMismatch {
        /// Number of hashes sent in the batch.
        expected: usize,
        /// Number of entries returned by the tracker.
        actual: usize,
    },
    /// No (valid) response within the deadline or retransmit schedule.
    #[error("tracker timed out")]
    Timeout,
    /// The restricted HTTP generation has been retired.
    #[error("tracker network closed")]
    NetworkClosed,
    /// This optional announce address family has no permitted tracker address.
    #[error("no permitted tracker address in this address family")]
    NoAddressForFamily,
    /// Socket, DNS or HTTP transport error.
    #[error("tracker network error: {0}")]
    Network(String),
    /// The request exceeds the configured or protocol scrape batch size.
    #[error("too many info hashes in one scrape")]
    TooManyHashes,
}

impl TrackerError {
    /// The raw rejection message supplied by the remote tracker, if present.
    #[must_use]
    pub fn failure_reason(&self) -> Option<&str> {
        match self {
            Self::Failure(reason) => Some(reason),
            Self::HttpStatus { failure_reason, .. } => failure_reason.as_deref(),
            _ => None,
        }
    }
}

impl fmt::Debug for TrackerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}
