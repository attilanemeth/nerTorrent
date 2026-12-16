//! Point-in-time detail of one torrent: its peers, trackers and files.
//!
//! [`TorrentHandle::detail`](crate::TorrentHandle::detail) asks the torrent actor, which
//! builds the requested parts from its own state, so nothing is shared and no lock is held.
//! The lists are bounded: at most [`MAX_DETAIL_PEERS`] peers (the fastest first), at most
//! [`MAX_TRACKERS`](crate::trackers::MAX_TRACKERS) trackers, and the files of the metainfo.
//! Tracker URLs are the user's own data and are returned in full (they may carry a passkey);
//! the session's logs only ever name a tracker by scheme, host and port.

use std::net::SocketAddr;
use std::time::Duration;

use nt_core::PeerId;

/// Peers one [`TorrentDetailData`] lists at most (the rest are only counted).
pub const MAX_DETAIL_PEERS: usize = 500;
/// Longest client label (bytes of UTF-8) a peer detail carries.
pub const MAX_CLIENT_LEN: usize = 64;
/// Longest tracker error message (bytes of UTF-8).
pub(crate) const MAX_ERROR_LEN: usize = 256;
/// Maximum indices in one file status query.
pub const MAX_FILE_STATUS_INDICES: usize = 1_000;

/// Which parts of the detail to compute. Unrequested parts stay empty.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DetailInclude {
    /// The connected peers.
    pub peers: bool,
    /// The configured trackers.
    pub trackers: bool,
    /// The content files.
    pub files: bool,
    /// The packed piece map.
    pub pieces: bool,
}

/// What the torrent's detail was sampled from.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct TorrentDetailData {
    /// Connected peers, fastest first (download plus upload rate), at most
    /// [`MAX_DETAIL_PEERS`].
    pub peers: Vec<PeerDetail>,
    /// Connected peers in all, so a caller can tell the list was cut.
    pub peers_total: usize,
    /// The trackers in tier order.
    pub trackers: Vec<TrackerDetail>,
    /// The non-padding files, in metainfo order.
    pub files: Vec<FileDetail>,
    /// The piece map, when requested and available.
    pub pieces: Option<PieceMap>,
}

/// Two bits per piece, in the order documented by `Picker::packed_piece_states`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PieceMap {
    /// Number of pieces in the map.
    pub piece_count: u32,
    /// Up to 512 KiB, from the metainfo limit of 2 Mi pieces.
    pub packed: Vec<u8>,
}

/// What a peer connection runs over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerTransport {
    /// A TCP stream.
    Tcp,
    /// A uTP stream.
    Utp,
}

/// How a peer's address was learned (or that it connected to us).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerSource {
    /// A tracker announce.
    Tracker,
    /// The DHT.
    Dht,
    /// Peer exchange (BEP 11).
    Pex,
    /// Local Service Discovery (BEP 14).
    Lsd,
    /// The peer connected to us.
    Incoming,
    /// Given by the user.
    Manual,
    /// Connected by BEP 55 hole punching through a relay peer.
    Holepunch,
}

/// One connected peer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerDetail {
    /// The peer's address.
    pub addr: SocketAddr,
    /// Client name and version: the BEP 10 `v` string, else derived from the peer id prefix.
    /// Control characters are stripped and the length is bounded.
    pub client: Option<String>,
    /// We initiated the connection (`false`: the peer connected to us).
    pub outgoing: bool,
    /// We choke the peer.
    pub am_choking: bool,
    /// We are interested in the peer's pieces.
    pub am_interested: bool,
    /// The peer chokes us.
    pub peer_choking: bool,
    /// The peer is interested in our pieces.
    pub peer_interested: bool,
    /// The peer owes blocks and delivers none.
    pub snubbed: bool,
    /// The peer has every piece.
    pub seed: bool,
    /// The peer currently holds this torrent's optimistic upload slot.
    pub optimistic: bool,
    /// The picker is in endgame and this peer has unanswered block requests.
    pub endgame: bool,
    /// The peer advertised that it only uploads (BEP 21 partial seed).
    pub upload_only: bool,
    /// The stream is RC4-encrypted (MSE/PE).
    pub encrypted: bool,
    /// What the connection runs over.
    pub transport: PeerTransport,
    /// Where the address came from.
    pub source: PeerSource,
    /// The connection was set up by BEP 55 hole punching.
    pub holepunched: bool,
    /// Payload bytes per second received from the peer (smoothed over a few seconds).
    pub down_rate: u64,
    /// Payload bytes per second sent to the peer (smoothed over a few seconds).
    pub up_rate: u64,
    /// Pieces the peer has announced, in millionths of the torrent's pieces (zero until it
    /// sends a bitfield or `have`); `None` while the torrent has no metadata.
    pub progress_ppm: Option<u32>,
}

/// What is known of a tracker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrackerState {
    /// No announce has finished yet.
    NotContacted,
    /// An announce is in flight.
    Updating,
    /// The last announce succeeded.
    Working,
    /// The last announce failed (see [`TrackerDetail::last_error`]).
    Error,
    /// The session announces to no tracker.
    Disabled,
}

/// One tracker of the torrent. `Debug` shows the URL without path and query, which may hold a
/// passkey. A hybrid has one row per URL. A pending announce in either swarm is
/// `Updating`; otherwise a successful last announce in either swarm is `Working`.
/// Counts prefer the v1 swarm and fall back to v2 individually when unavailable.
/// Timing uses the earliest next announce and the most recent attempt.
#[derive(Clone, PartialEq, Eq)]
pub struct TrackerDetail {
    /// The announce URL as configured (not redacted).
    pub url: String,
    /// Zero-based tier.
    pub tier: u32,
    /// Current status.
    pub state: TrackerState,
    /// Message of the last failed announce while the status is `Error` (or updating again).
    pub last_error: Option<String>,
    /// Seeders the tracker reported in its last announce answer.
    pub seeders: Option<u32>,
    /// Leechers the tracker reported in its last announce answer.
    pub leechers: Option<u32>,
    /// Completed downloads in the latest successful scrape, if any.
    pub downloaded: Option<u32>,
    /// Time until the next scheduled announce; `None` if none is scheduled (standby tier or
    /// paused torrent), zero if due.
    pub next_announce_in: Option<Duration>,
    /// Time since the last announce attempt started; `None` if there was none.
    pub last_announce_ago: Option<Duration>,
}

impl std::fmt::Debug for TrackerDetail {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let host = url::Url::parse(&self.url)
            .ok()
            .and_then(|u| {
                Some(format!(
                    "{}://{}:{}",
                    u.scheme(),
                    u.host_str()?,
                    u.port_or_known_default()?
                ))
            })
            .unwrap_or_else(|| "<unparsable>".to_owned());
        f.debug_struct("TrackerDetail")
            .field("url", &host)
            .field("tier", &self.tier)
            .field("state", &self.state)
            .field("last_error", &self.last_error)
            .field("seeders", &self.seeders)
            .field("leechers", &self.leechers)
            .field("downloaded", &self.downloaded)
            .field("next_announce_in", &self.next_announce_in)
            .field("last_announce_ago", &self.last_announce_ago)
            .finish()
    }
}

/// Verified byte coverage and selection for a content file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileStatus {
    /// Length in bytes.
    pub size: u64,
    /// Bytes covered by verified pieces.
    pub downloaded: u64,
    /// The file's priority.
    pub priority: crate::FilePriority,
}

/// One content file (padding files are left out).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileDetail {
    /// Index in the metainfo's file list.
    pub index: u32,
    /// Path relative to the download directory, `/`-separated.
    pub path: String,
    /// Length in bytes.
    pub size: u64,
    /// Bytes covered by verified pieces.
    pub downloaded: u64,
    /// The file's priority.
    pub priority: crate::FilePriority,
}

/// Strips control characters and bounds the length of a label from the network.
pub(crate) fn clean_label(raw: &str, max: usize) -> Option<String> {
    let mut out = String::with_capacity(raw.len().min(max));
    // Control characters and invisible format characters (bidi overrides, zero-width marks,
    // line/paragraph separators) could spoof or garble the UI.
    let invisible = |c: char| matches!(c, '\u{200B}'..='\u{200F}' | '\u{2028}'..='\u{202E}' | '\u{2060}'..='\u{2069}' | '\u{FEFF}');
    for c in raw.chars().filter(|c| !c.is_control() && !invisible(*c)) {
        if out.len() + c.len_utf8() > max {
            break;
        }
        out.push(c);
    }
    let out = out.trim().to_owned();
    (!out.is_empty()).then_some(out)
}

/// A client label from the Azureus-style peer id prefix (`-XXvvvv-`), if it has one.
pub(crate) fn client_from_peer_id(id: &PeerId) -> Option<String> {
    let b = id.as_bytes();
    if b[0] != b'-' || b[7] != b'-' {
        return None;
    }
    let code = std::str::from_utf8(&b[1..3]).ok()?;
    let ver = std::str::from_utf8(&b[3..7]).ok()?;
    if !code.chars().all(|c| c.is_ascii_alphanumeric())
        || !ver.chars().all(|c| c.is_ascii_alphanumeric())
    {
        return None;
    }
    let name = match code {
        "qB" => "qBittorrent",
        "TR" => "Transmission",
        "UT" | "UW" => "uTorrent",
        "lt" | "LT" => "libtorrent",
        "DE" => "Deluge",
        "AZ" => "Vuze",
        "BT" => "BitTorrent",
        "KT" => "KTorrent",
        "FD" => "Free Download Manager",
        "WW" => "WebTorrent",
        "NT" => "nertorrent",
        other => other,
    };
    let digits = ver.trim_start_matches('0');
    let ver = if digits.is_empty() { "0" } else { digits };
    Some(format!("{name} {ver}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn labels_are_cleaned_and_bounded() {
        assert_eq!(
            clean_label("qB\u{0}it\n 4.6", 64).as_deref(),
            Some("qBit 4.6")
        );
        assert_eq!(clean_label("\u{1b}[31m", 64).as_deref(), Some("[31m"));
        assert_eq!(clean_label("  \t", 64), None);
        assert_eq!(
            clean_label("a\u{202E}b\u{200B}c\u{2028}d", 64).as_deref(),
            Some("abcd")
        );
        let big = format!("\u{1b}]0;x\u{7}{}", "A".repeat(10_000));
        assert!(clean_label(&big, 64).unwrap().len() <= 64);
        assert!(
            clean_label(&big, 64)
                .unwrap()
                .chars()
                .all(|c| !c.is_control())
        );
        let long = "é".repeat(100);
        let cut = clean_label(&long, 64).unwrap();
        assert!(cut.len() <= 64 && cut.chars().all(|c| c == 'é'));
    }

    #[test]
    fn azureus_peer_ids_name_the_client() {
        let id = |s: &[u8; 20]| PeerId::from(*s);
        assert_eq!(
            client_from_peer_id(&id(b"-qB4600-abcdefghijkl")).as_deref(),
            Some("qBittorrent 4600")
        );
        assert_eq!(
            client_from_peer_id(&id(b"-ZZ0000-abcdefghijkl")).as_deref(),
            Some("ZZ 0")
        );
        assert_eq!(client_from_peer_id(&id(b"M4-0-2--abcdefghijkl")), None);
    }
}

#[cfg(test)]
mod debug_tests {
    use super::*;

    #[test]
    fn debug_hides_the_passkey() {
        let t = TrackerDetail {
            url: "http://tracker.example:8080/PASSKEY123/announce?k=SECRET".into(),
            tier: 0,
            state: TrackerState::Working,
            last_error: None,
            seeders: None,
            leechers: None,
            downloaded: None,
            next_announce_in: None,
            last_announce_ago: None,
        };
        let d = format!("{t:?}");
        assert!(!d.contains("PASSKEY123") && !d.contains("SECRET"), "{d}");
        assert!(d.contains("tracker.example"));
    }
}
