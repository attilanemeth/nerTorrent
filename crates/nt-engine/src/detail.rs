//! Data for the detail pane and the engine status line.
//!
//! Returned by [`Engine::detail`](crate::Engine::detail) and
//! [`Engine::status`](crate::Engine::status). Unlike the `nt_api` types these come straight
//! from the engine's own metainfo and statistics, and are not versioned.

use std::collections::HashMap;
use std::net::IpAddr;

use nt_api::command::Limits;
use nt_api::snapshot::SeedingGoalsView;
use nt_api::{TorrentId, TrackerRevision};
use nt_metainfo::Metainfo;
use nt_session::TorrentStats;
use serde::{Deserialize, Serialize};

/// One file listed in the metainfo.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileDetail {
    /// Path relative to the torrent's storage root.
    pub path: String,
    /// Length in bytes.
    pub size: u64,
}

/// Counters from the last stats sample (kept while a torrent is paused).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatsDetail {
    /// Verified pieces.
    pub pieces_have: u32,
    /// Total pieces.
    pub pieces_total: u32,
    /// Bytes of verified pieces (pad files included).
    pub verified_bytes: u64,
    /// Total size of the piece space.
    pub total_bytes: u64,
    /// Payload bytes received from peers (including discarded duplicates).
    pub downloaded: u64,
    /// Payload bytes sent to peers.
    pub uploaded: u64,
    /// Pieces that failed the hash check.
    pub hash_failures: u64,
    /// Payload bytes received but not needed (duplicate or late blocks), part of `downloaded`.
    pub wasted_bytes: u64,
    /// Pieces taken from the resume data without reading them.
    pub pieces_resumed: u32,
    /// Pieces the initial check read and hashed.
    pub pieces_rechecked: u32,
    /// Every verified piece has been flushed to disk (`fdatasync`).
    pub durable: bool,
    /// Connected peers.
    pub peers: u64,
    /// Outgoing connection attempts in progress.
    pub connecting: u64,
    /// Raw number of entries in the pending dial queue.
    /// May include stale entries and excludes addresses waiting for retry.
    pub candidates: u64,
    /// Distinct retained, non-dead peer addresses, including active addresses
    /// and addresses waiting for retry. `None` when reading data from an older engine.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub known_peers: Option<u64>,
    /// Connected peers that currently unchoke us (serve our requests).
    pub unchoked_by_remote: u64,
    /// Block requests sent and not answered yet, over all peers.
    pub requests_outstanding: u64,
    /// Connected peers on an RC4-encrypted stream.
    pub peers_encrypted: u64,
    /// Connected peers on a plaintext stream.
    pub peers_plaintext: u64,
    /// Connected peers over TCP.
    pub peers_tcp: u64,
    /// Connected peers over uTP.
    pub peers_utp: u64,
    /// Outgoing connections that only worked over the second transport tried.
    pub transport_fallbacks: u64,
    /// Peer addresses the DHT has returned so far.
    pub dht_peers: u64,
    /// Last error, if any.
    pub error: Option<String>,
}

impl From<&TorrentStats> for StatsDetail {
    fn from(s: &TorrentStats) -> Self {
        Self {
            pieces_have: s.pieces_have,
            pieces_total: s.pieces_total,
            verified_bytes: s.verified_bytes,
            total_bytes: s.total_bytes,
            downloaded: s.downloaded,
            uploaded: s.uploaded,
            hash_failures: s.hash_failures,
            wasted_bytes: s.wasted_bytes,
            pieces_resumed: s.pieces_resumed,
            pieces_rechecked: s.pieces_rechecked,
            durable: s.durable,
            peers: s.peers as u64,
            connecting: s.connecting as u64,
            candidates: s.candidates as u64,
            known_peers: Some(s.known_peers as u64),
            unchoked_by_remote: s.unchoked_by_remote as u64,
            requests_outstanding: s.requests_outstanding as u64,
            peers_encrypted: s.peers_encrypted as u64,
            peers_plaintext: s.peers_plaintext as u64,
            peers_tcp: s.peers_tcp as u64,
            peers_utp: s.peers_utp as u64,
            transport_fallbacks: s.transport_fallbacks,
            dht_peers: s.dht_peers,
            error: s.error.clone(),
        }
    }
}

/// Everything the detail pane shows for one torrent: metainfo facts and the latest counters.
///
/// Not to be confused with [`nt_api::snapshot::TorrentDetail`], the peer, tracker and file
/// tables returned by [`Command::GetTorrentDetail`](nt_api::command::Command::GetTorrentDetail).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TorrentDetail {
    /// The torrent.
    pub id: TorrentId,
    /// Display name.
    pub name: String,
    /// Download directory.
    pub save_path: String,
    /// False for a magnet link whose metadata has not arrived.
    pub has_metadata: bool,
    /// Whether this magnet is waiting for confirmation before starting payload work.
    #[serde(default)]
    pub awaiting_file_selection: bool,
    /// BitTorrent v1 info hash (SHA-1, hex), if the torrent has one.
    pub info_hash_v1: Option<String>,
    /// BitTorrent v2 info hash (SHA-256, hex), if the torrent has one.
    pub info_hash_v2: Option<String>,
    /// `v1`, `v2` or `hybrid`.
    pub format: Option<String>,
    /// Content size without pad files.
    pub content_size: Option<u64>,
    /// Piece size in bytes.
    pub piece_length: Option<u32>,
    /// Number of pieces.
    pub piece_count: Option<u32>,
    /// Private torrent (BEP 27): no DHT, PEX or LSD.
    pub private: bool,
    /// Metainfo comment.
    pub comment: Option<String>,
    /// Program that created the metainfo.
    pub created_by: Option<String>,
    /// Creation time from the metainfo, in seconds since the Unix epoch.
    pub creation_date: Option<i64>,
    /// Files in metainfo order (index = [`nt_api::FileIndex`]).
    pub files: Vec<FileDetail>,
    /// Announce tiers.
    /// An edited list reflects the persisted override, including an explicit empty list.
    pub trackers: Vec<Vec<String>>,
    /// Opaque revision to pass to `ReplaceTrackers::if_current` for concurrent edit protection.
    pub tracker_revision: TrackerRevision,
    /// Web seed URLs (BEP 19).
    pub web_seeds: Vec<String>,
    /// Latest counters; `None` before the torrent has run.
    pub stats: Option<StatsDetail>,
    /// Whether a `.torrent` can be saved (metadata known).
    pub can_save_torrent: bool,
}

pub(crate) fn format_name(meta: &Metainfo) -> &'static str {
    match (meta.info_hash.v1(), meta.info_hash.v2()) {
        (Some(_), Some(_)) => "hybrid",
        (Some(_), None) => "v1",
        _ => "v2",
    }
}

/// The identity of the engine's configured network restriction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NetworkBindingStatus {
    /// The resolved or configured name, or the last resolved name for an IP during an outage.
    /// An unavailable IP may have no known interface name.
    pub interface: Option<String>,
    /// The active source (IPv4 first), or the configured IP when address binding is unavailable.
    pub address: Option<IpAddr>,
}

/// Status of the engine as a whole, for the status bar and settings.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineStatus {
    /// Local TCP/UDP listen port; `None` if not listening (for example with `force_proxy`).
    pub listen_port: Option<u16>,
    /// Torrent networking is suspended until the configured network binding is available.
    #[serde(default)]
    pub network_interface_unavailable: bool,
    /// The running engine's binding, including during an outage. Absent for normal OS routing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub network_binding: Option<NetworkBindingStatus>,
    /// External TCP port assigned by the router, if any.
    pub mapped_port: Option<u16>,
    /// Protocol that mapped the port (for example `UPnP`, `NAT-PMP` or `PCP`).
    pub mapped_via: Option<String>,
    /// Still looking for a router that maps ports.
    pub portmap_searching: bool,
    /// Open uTP connections.
    pub utp_connections: u64,
    /// Good (recently answering) nodes in the DHT routing table.
    pub dht_nodes: u64,
}

/// Read-only peer networking settings and active discovery services for this engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionNetworkStatus {
    /// Global peer connection cap after applying the file descriptor budget.
    pub peer_limit_global: usize,
    /// Connection ceiling shared by all torrents.
    pub peer_limit_per_torrent: usize,
    /// Number of merged ranges in the active IP filter.
    pub blocked_ip_ranges: usize,
    /// Whether a DHT service is running.
    pub dht_enabled: bool,
    /// Whether a Local Service Discovery service is running.
    pub lsd_enabled: bool,
    /// Whether a uTP service is running.
    pub utp_enabled: bool,
    /// Whether automatic router port mapping is running.
    pub port_forwarding_enabled: bool,
}

/// Effective settings for one torrent, as sampled by the engine actor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TorrentSettings {
    /// Per-torrent rate caps, in bytes per second. Global caps also apply.
    pub limits: Limits,
    /// Seeding thresholds after applying per-torrent overrides and session defaults.
    pub seeding_goals: SeedingGoalsView,
}

/// The settings returned by [`Engine::torrent_settings`](crate::Engine::torrent_settings).
#[derive(Debug)]
pub struct TorrentSettingsSnapshot {
    /// Settings for the requested torrents found in the library.
    pub torrents: HashMap<TorrentId, TorrentSettings>,
    /// Maximum peer connections shared by all torrents.
    pub peer_limit_per_torrent: usize,
}
