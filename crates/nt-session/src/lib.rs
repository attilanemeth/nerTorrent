//! Session actor, torrent actors, peer tasks.
//!
//! M1 scope: one [`Session`] owns the shared disk pool, hasher pool, store buffer, file
//! handle pool, tracker client and a TCP listener. Each torrent is a single actor task
//! that owns its picker and peer table (ARCHITECTURE.md §3). Each peer connection is one
//! task. Disk I/O and hashing run on the dedicated thread pools; their completions come
//! back to the torrent actor over an unbounded channel whose size is bounded by the store
//! buffer and the number of pieces in flight.
//!
//! Magnet links ([`Session::add_magnet`]) fetch the `info` dictionary from peers (BEP 9) and
//! peers exchange addresses (BEP 11); see `torrent/metadata.rs` and `torrent/pex.rs`.
//!
//! Peer connections use MSE/PE ([`EncryptionPolicy`]); see `crypt.rs`.
//!
//! Peer connections run over TCP or uTP ([`UtpPolicy`]); the uTP driver and the UDP tracker
//! client share one UDP socket (`utp.rs`, `transport.rs`, `trackers.rs`).
//!
//! Web seeds (BEP 19, `webseed.rs`, `torrent/web.rs`) are peer-like block sources fetched over
//! HTTP; their URLs are untrusted input and only public destinations are contacted.
//!
//! The Mainline DHT (`dht.rs`) finds peers for torrents without trackers.
//!
//! Hybrid torrents join the v1 and truncated v2 swarms through trackers, DHT and Local
//! Service Discovery (LSD). A single-topic magnet joins the second swarm when verified
//! hybrid metadata is adopted. Both wire hashes route to the same torrent actor. Peer
//! addresses share one candidate pool, tagged with the swarm that discovered them. PEX
//! stays within the connection's negotiated swarm, including after a BEP 52 upgrade.
//! The tracker detail keeps one row per URL, with v1 counts preferred if available.
//! Hybrid downloads request file bytes only. The session supplies zero padding for v1
//! SHA-1 verification and bounds v2 uploads at each file end.
//!
//! The DHT's good nodes are kept in `SessionConfig::state_dir` (`dht_state.rs`).
//!
//! Resume (`resume.rs`, `SessionConfig::state_dir`): every torrent checkpoints its verified
//! pieces after syncing its data and restarts without a full recheck; magnet torrents keep
//! their metadata too.
//!
//! Rate limits (`bandwidth.rs`): session-wide and per-torrent upload/download limits through
//! the `nt-net` bandwidth manager.
//!
//! Choking (`choker/`, `torrent/choking.rs`): every torrent actor runs its own choker, with
//! regular reciprocation slots plus one optimistic unchoke. The session-wide policy in
//! `choker::Choker::new` is not wired. Not yet: the connect scheduler.

#![forbid(unsafe_code)]

mod addr;
mod admission;
mod bandwidth;
pub mod choker;
mod config;
mod crypt;
mod detail;
mod dht;
mod dht_state;
mod fdlimit;
mod file_table;
mod guard;
#[doc(hidden)]
pub mod interest;
mod ipfilter;
mod lsd;
mod memory;
mod outputs;
mod parts_index;
mod peer;
mod peer_cmd;
mod piece_buf;
mod portmap;
mod proxy;
pub mod queue;
mod queue_state;
mod queue_task;
mod resume;
mod select;
mod session;
mod smart_ban;
mod stats;
mod torrent;
mod trackers;
pub use trackers::{
    MAX_EDITED_TRACKERS, MAX_TRACKER_URL_BYTES, TrackerIssue, validate_tracker_tiers,
};
mod transport;
mod tuning;
mod util;
mod utp;
mod v2;
mod webseed;

pub use config::{
    AddTorrentOptions, EncryptionPolicy, MAX_DEFAULT_WORKER_THREADS, MoveGate, SaveLocation,
    SessionConfig, UtpPolicy, default_worker_threads,
};
#[cfg(feature = "mse-bench")]
#[doc(hidden)]
pub use crypt::MsePool as BenchMsePool;
pub use detail::{
    DetailInclude, FileDetail, FileStatus, MAX_CLIENT_LEN, MAX_DETAIL_PEERS,
    MAX_FILE_STATUS_INDICES, PeerDetail, PeerSource, PeerTransport, PieceMap, TorrentDetailData,
    TrackerDetail, TrackerState,
};
pub use dht::{DEFAULT_BOOTSTRAP as DEFAULT_DHT_BOOTSTRAP, DhtStats};
pub use file_table::{FileTable, FileTableRequest, FileTableRow};
pub use ipfilter::IpFilterStats;
pub use lsd::LsdStats;
pub use memory::SessionMemoryStats;
pub use nt_picker::Priority as FilePriority;
pub use nt_resume::SaveVolume;
pub use nt_storage::{Preallocation, SymlinkPolicy};
pub use nt_webseed::fetch::Document as MetainfoDocument;
#[doc(hidden)]
pub use peer_cmd::bench_have_fanout;
pub use portmap::{PortmapEntry, PortmapGateway, PortmapState, PortmapVia};
pub use proxy::{ProxyConfig, ProxyKind};
pub use resume::{CheckpointProgress, StoppedSelection, capture_save_location, save_volume};
pub use session::network::{MetainfoFetchError, MetainfoFetcher};
pub use session::{
    AddTorrentError, FilePriorityError, PreparedFileSelection, Session, TorrentHandle,
    TorrentObserver, TorrentStopped, TrackerEditError, remove_recorded_symlinks,
    remove_recorded_symlinks_shared_within, remove_recorded_symlinks_shared_within_tracked,
    remove_recorded_symlinks_within,
};
pub use stats::{TorrentState, TorrentStats, TransferClock, VerificationState};
pub use torrent::{
    CommittedPayloadRemoval, FileSelectionAction, FileSelectionEdit, FileSelectionResult,
    MAX_READ_CHUNK, MAX_READ_RANGE, MoveError, PendingStorageMove, PreparedPayloadRemoval,
    ReaderError, SessionReader, StreamError,
};
pub use tuning::{
    MAX_STORE_BUFFER_BYTES, MAX_WORKER_THREADS, MIN_STORE_BUFFER_BYTES, MIN_WORKER_THREADS,
    MachineInfo, Tuning, default_store_buffer,
};
pub use util::generate_peer_id;
pub use utp::UtpStats;

pub use nt_net::binding::{NetworkInterface, NetworkInterfaceInfo, network_interfaces};
