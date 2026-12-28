use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use nt_core::PeerId;
use nt_storage::{OutputMutationTracker, Preallocation, SymlinkPolicy};

use crate::portmap::PortmapGateway;
use crate::tuning::Tuning;

#[cfg(test)]
type LegacyStat = fn(usize) -> std::io::Result<Option<nt_storage::bound::FileStat>>;

/// Message stream encryption (MSE/PE) policy for peer connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EncryptionPolicy {
    /// Plaintext only: never start MSE, refuse incoming MSE handshakes.
    Disabled,
    /// Try an MSE handshake on outgoing connections and retry once in plaintext if the peer
    /// replies in plaintext or does not send a Diffie-Hellman key; accept both kinds of
    /// incoming connection. The MSE handshake hides the protocol header, but the payload that
    /// follows is plaintext whenever the peer allows it (it is RC4 only when the peer insists),
    /// as in libtorrent with `prefer_rc4 = false`.
    #[default]
    Enabled,
    /// RC4-encrypted connections only: outgoing is RC4 with no fallback, plaintext incoming is
    /// refused.
    Required,
}

/// uTP (BEP 29) policy for peer connections. uTP shares the UDP socket with UDP trackers and
/// listens on the same port number as the TCP listener.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum UtpPolicy {
    /// No uTP: incoming uTP connections are ignored and outgoing ones are always TCP.
    Disabled,
    /// Accept incoming uTP. Outgoing connections try TCP first and use uTP afterwards if TCP
    /// does not connect, or first for addresses that are known to speak uTP (they reached us
    /// over uTP, a previous uTP attempt worked, or PEX flagged them as uTP-capable).
    #[default]
    Enabled,
    /// Try uTP first on outgoing connections and fall back to TCP when the uTP connect times
    /// out (`utp_connect_timeout`). An address where uTP failed is tried over TCP first from
    /// then on.
    Prefer,
}

/// Test hook: holds a storage move just before its files are relocated.
#[doc(hidden)]
#[derive(Default)]
pub struct MoveGate {
    state: std::sync::Mutex<(bool, bool)>,
    cv: std::sync::Condvar,
    #[cfg(feature = "test-relocate")]
    hook: Option<std::sync::Arc<RelocationHook>>,
}

#[cfg(feature = "test-relocate")]
type RelocationHook = dyn Fn(nt_storage::bound::RelocateStep) -> std::io::Result<()> + Send + Sync;

impl std::fmt::Debug for MoveGate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MoveGate").finish_non_exhaustive()
    }
}

impl MoveGate {
    /// Runs the supplied hook on the relocation worker after opening the gate.
    #[cfg(feature = "test-relocate")]
    pub fn with_relocate_hook(
        hook: impl Fn(nt_storage::bound::RelocateStep) -> std::io::Result<()> + Send + Sync + 'static,
    ) -> Self {
        Self {
            hook: Some(std::sync::Arc::new(hook)),
            ..Self::default()
        }
    }

    pub(crate) fn relocate<T>(&self, run: impl FnOnce() -> T) -> T {
        self.wait();
        #[cfg(feature = "test-relocate")]
        if let Some(hook) = &self.hook {
            let hook = std::sync::Arc::clone(hook);
            return nt_storage::bound::with_relocate_hook(move |step| hook(step), run);
        }
        run()
    }

    /// Whether a move is waiting at the gate.
    #[must_use]
    pub fn reached(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .0
    }

    /// Lets the waiting (and every later) move go on.
    pub fn open(&self) {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .1 = true;
        self.cv.notify_all();
    }

    fn wait(&self) {
        let mut st = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        st.0 = true;
        while !st.1 {
            st = self
                .cv
                .wait(st)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }
}

/// A library's durable binding for the save path supplied at add time.
#[derive(Debug, Default, Clone)]
pub enum SaveLocation {
    /// No library binding was provided. Session checkpoints still apply.
    #[default]
    Unspecified,
    /// The library owns this path. An entry without a pin needs checkpoint evidence.
    Library {
        /// Independently persisted binding for the save path.
        volume: Option<nt_resume::SaveVolume>,
        /// Whether the library recorded a path that had yet to be created.
        create_missing: bool,
    },
}

/// Options applied when adding either a torrent file or a magnet.
#[derive(Debug, Default, Clone)]
pub struct AddTorrentOptions {
    /// Verify and seed existing complete files without modifying or downloading payload.
    /// Only other seed-only torrents may share these output paths. Magnets are unsupported.
    pub seed_only: bool,
    /// The binding saved alongside the path by the caller's torrent library.
    pub save_location: SaveLocation,
    /// Unix-second add time supplied by the library. With [`SaveLocation::Library`],
    /// `None` leaves an older entry's missing time to its first completed check.
    pub added_at: Option<i64>,
    /// Overrides [`SessionConfig::preallocation`] for this torrent.
    pub preallocation: Option<Preallocation>,
    /// Overrides [`SessionConfig::symlinks`] for this torrent.
    pub symlinks: Option<SymlinkPolicy>,
    /// Initial priorities by zero-based metainfo file index, applied in order before payload
    /// checking or transfer. Overrides a magnet's `so=` at the named indices. A saved
    /// resume selection takes precedence when reopening a torrent.
    pub file_priorities: Vec<(usize, crate::FilePriority)>,
    /// For magnets, fetch and publish metadata before binding or checking the payload.
    /// Release the hold with `TorrentHandle::confirm_file_selection`.
    pub select_files_before_download: bool,
    /// Reopens an explicitly confirmed magnet with the library's priorities and paused flag.
    /// The library selection takes precedence over BEP 53 and checkpoint priorities.
    pub confirmed_magnet_start_paused: Option<bool>,
    /// Start a file torrent user-paused and defer its automatic initial check.
    /// Explicit `recheck` still verifies while paused; `resume` starts the deferred check.
    /// Automatic file preparation and network activity wait for one of those actions.
    pub start_paused: bool,
    /// Keep a restored torrent paused and defer its initial check until the
    /// library has finished recovering an interrupted storage move.
    #[doc(hidden)]
    pub defer_check_for_move: bool,
    /// Recorded canonical allowed root for an externally authorized save directory.
    pub allowed_save_root: Option<std::path::PathBuf>,
    /// Tracker tiers configured by the library. An empty override clears the source trackers.
    /// Use [crate::validate_tracker_tiers] for user-supplied values.
    pub tracker_override: Option<Vec<Vec<String>>>,
    /// Owner-scoped synchronous payload namespace mutation notifications.
    /// The library callback normally captures its engine `TorrentId`.
    pub output_mutations: Option<OutputMutationTracker>,
}

#[cfg(test)]
pub(crate) type TestFullAllocator = fn(&std::fs::File, u64) -> std::io::Result<()>;

/// Session settings. Thread counts, the store buffer and `max_connections` default to values
/// scaled to the machine ([`Tuning::detect`]); the rest follow ARCHITECTURE.md §6 where M1 implements the feature.
#[derive(Debug, Clone)]
pub struct SessionConfig {
    /// Our peer id. Defaults to a fresh random `-NT0001-…` id.
    pub peer_id: PeerId,
    /// Address for incoming peer connections; `None` disables the listener.
    pub listen_addr: Option<SocketAddr>,
    /// Network restriction for all torrent traffic. Defaults to normal OS routing.
    /// Restricted modes require Linux or macOS.
    pub network_interface: nt_net::binding::NetworkInterface,
    /// Dual stack: when `listen_addr` is an unspecified IPv4 address (`0.0.0.0`), also listen
    /// on `[::]` (IPV6_V6ONLY) on the same port, TCP and UDP (own uTP and DHT per family).
    /// If IPv6 is unavailable the session runs IPv4-only. A specific `listen_addr` (loopback,
    /// a LAN address, or an IPv6 one) is bound alone and this flag has no effect.
    pub listen_ipv6: bool,
    /// Port announced to trackers (defaults to the listener's port).
    pub announce_port: Option<u16>,
    /// Maximum peer connections per torrent (ARCHITECTURE soft cap: 100).
    pub max_peers_per_torrent: usize,
    /// Peer connections across the whole session, incoming, outgoing and still handshaking
    /// (ARCHITECTURE: desktop 500). Each one is a socket, so the value is lowered at startup
    /// if the process descriptor limit cannot hold it next to the file pool.
    pub max_connections: usize,
    /// Incoming handshakes in flight across the session. When more arrive, the oldest one
    /// still in flight is dropped to make room (so idle sockets cannot starve real peers).
    pub max_inflight_handshakes: usize,
    /// Incoming handshakes in flight per remote IP address (loopback is exempt).
    pub max_half_open_per_ip: usize,
    /// Maximum queued or running MSE Diffie-Hellman steps per session (default 4,
    /// zero selects 1, values above 64 are rejected). Workers start one at a time on demand.
    pub max_concurrent_mse: usize,
    /// Raise the soft `RLIMIT_NOFILE` toward the hard limit at startup and size
    /// `max_connections` and `max_open_files` to what is granted.
    pub raise_fd_limit: bool,
    /// Per torrent, connections kept free for outgoing connections: incoming peers stop
    /// being accepted this many slots below `max_peers_per_torrent` (at most a quarter of it).
    pub outbound_reserve: usize,
    /// A connected peer that has not unchoked us and does not use a slot of ours may be
    /// disconnected after this long if its slot is needed (torrent full, someone else waits).
    pub peer_rotation_grace: Duration,
    /// Apply the one-connection-per-IP rule to loopback addresses too (they are normally told
    /// apart by port, since local peers share an address). For tests; leave it off.
    #[doc(hidden)]
    pub strict_loopback_per_ip: bool,
    /// New outgoing connection attempts per torrent per second.
    pub connects_per_second: usize,
    /// Regular upload slots per torrent, with one additional optimistic slot under load.
    /// Zero disables regular and optimistic unchokes.
    pub upload_slots: usize,
    /// Session-wide upload limit in bytes per second (`None` unlimited, `Some(0)` no uploads).
    /// Change it at runtime with [`crate::Session::set_limits`].
    pub upload_limit: Option<u64>,
    /// Session-wide download limit in bytes per second (`None` unlimited, `Some(0)` no downloads).
    pub download_limit: Option<u64>,
    /// Disk threads.
    pub disk_threads: usize,
    /// Hasher threads.
    pub hasher_threads: usize,
    /// Store buffer budget in bytes.
    pub store_buffer_bytes: usize,
    /// Maximum open files across the session.
    pub max_open_files: usize,
    /// Default payload allocation mode for new torrents.
    pub preallocation: Preallocation,
    /// Whether BEP 47 symlink entries become real symlinks (default
    /// [`SymlinkPolicy::Skip`]: they stay virtual and nothing is written for them).
    /// With [`SymlinkPolicy::Create`] the links are created on the disk pool once the
    /// payload is complete, only ever below the torrent's save directory, and only links
    /// the torrent created are removed again. Ownership is kept in
    /// `<state_dir>/resume/<info-hash>.links`; without a state directory it lives in
    /// memory only, so links are not removed after a restart (they are left orphaned).
    pub symlinks: SymlinkPolicy,
    #[cfg(test)]
    pub(crate) test_full_allocator: Option<TestFullAllocator>,
    #[cfg(test)]
    pub(crate) test_legacy_stat: Option<LegacyStat>,
    #[cfg(test)]
    pub(crate) test_legacy_root_error: i32,
    /// Written bytes per torrent after which a disk thread `fdatasync`s the files, so the
    /// completion flush only covers the tail (0: sync at checkpoints and completion only).
    /// On filesystems without sparse files (HFS+, exFAT, FAT) the threshold is ignored unless
    /// preallocation is full: each mid-download sync there zero-fills the unwritten gap again.
    pub sync_threshold_bytes: u64,
    /// TCP connect timeout.
    pub connect_timeout: Duration,
    /// Handshake timeout (default 10 s). For outgoing MSE, this applies after receiving the
    /// peer's Diffie-Hellman key.
    pub handshake_timeout: Duration,
    /// Timeout for sending the outgoing MSE opener and receiving the peer's 96-byte
    /// Diffie-Hellman key (default 4 s). Must be greater than zero.
    pub mse_key_timeout: Duration,
    /// Base delay after an established connection drops (default 60 s). Failed dials
    /// retry after 2 s, 10 s and 30 s, each capped at the base, followed by three
    /// retries at the base delay. A seventh consecutive failed dial retires the address.
    pub reconnect_backoff: Duration,
    /// Disconnect a peer that owes us blocks but sent none for this long.
    pub request_timeout: Duration,
    /// Disconnect a peer that sent nothing at all for this long.
    pub peer_timeout: Duration,
    /// MSE/PE policy for peer connections.
    pub encryption: EncryptionPolicy,
    /// Coalesce reads of partial TCP Piece messages on Linux and Android (default on).
    pub tcp_recv_lowat: bool,
    /// uTP policy for peer connections.
    pub utp: UtpPolicy,
    /// How long an outgoing uTP connect may take before it counts as failed (nt-utp's SYN
    /// timeout is 3 s and doubles, so the default allows two retransmissions).
    pub utp_connect_timeout: Duration,
    /// Send and receive buffer of each uTP connection (its advertised window is the free
    /// part of the receive buffer).
    pub utp_buffer_bytes: usize,
    /// Use the Mainline DHT (BEP 5) to find and announce peers of non-private torrents. Needs
    /// the UDP socket.
    pub enable_dht: bool,
    /// DHT bootstrap routers as `host:port` (resolved asynchronously). Tests point this at
    /// loopback nodes; empty makes a node that others bootstrap from.
    pub dht_bootstrap: Vec<String>,
    /// Lift the DHT node's per-source-IP and total query budgets (8 replies per second and
    /// IP by default). Local test nodes all share the address 127.0.0.1, so one node's
    /// budget for it is spent by its neighbours and later queries are dropped unanswered.
    /// For tests; leave it off.
    #[doc(hidden)]
    pub dht_unlimited_queries: bool,
    /// Directory for state that survives restarts: `dht.dat`, the DHT's good routing nodes
    /// (loaded at startup, written every 15 minutes and by [`crate::Session::shutdown`]), and
    /// `resume/`, one resume record per torrent (see [`SessionConfig::checkpoint_interval`]).
    /// `None` keeps nothing on disk and every torrent starts with a full check. The directory
    /// is created on the first write.
    pub state_dir: Option<PathBuf>,
    /// How often a torrent whose progress changed writes its resume record (after syncing its
    /// data to disk first), and on stop and completion. Only used with `state_dir`.
    /// Active torrents check this on their one-second maintenance tick. Settled, peerless
    /// torrents can wake at the checkpoint deadline. Zero uses a one-second interval.
    pub checkpoint_interval: Duration,
    /// Download from the web seeds (BEP 19 `url-list`, or the `ws` parameter of a magnet link)
    /// of a torrent. Every byte is checked against the piece hash, as for peers.
    pub enable_webseeds: bool,
    /// Web seeds of one torrent that download at the same time (each has at most two range
    /// requests in flight).
    pub max_webseeds: usize,
    /// Deadline of one web seed HTTP request, redirects and body included.
    pub webseed_request_timeout: Duration,
    /// How long a web seed rests after its first failure; doubles with each further failure
    /// in a row, up to [`SessionConfig::webseed_backoff_max`].
    pub webseed_backoff: Duration,
    /// Longest rest of a failing web seed (also the rest after a permanent failure).
    pub webseed_backoff_max: Duration,
    /// Let web seeds be on the local network (private, loopback and link-local addresses).
    /// Web seed URLs come from untrusted torrents and magnet links, so by default only public
    /// addresses are contacted, for the first request and every redirect hop alike. A session
    /// that only talks to the local network (see [`SessionConfig::listen_addr`]: a specific
    /// private or loopback address) allows them anyway, like it does for peers.
    pub webseed_allow_local: bool,
    /// Allow private, loopback and link-local destinations for metainfo URL fetches.
    /// Defaults to false. Sessions listening on a specific local address allow them anyway.
    pub metainfo_url_allow_local: bool,
    /// Local Service Discovery (BEP 14): announce non-private torrents on the LAN by multicast
    /// and take the peers other clients announce there. Needs a listener on a non-loopback
    /// address (a loopback listener cannot be reached from the LAN, so LSD stays off for it).
    /// IPv4 only for now.
    pub enable_lsd: bool,
    /// Where the LSD socket binds (default `0.0.0.0:6771`). For tests.
    #[doc(hidden)]
    pub lsd_bind_addr: Option<SocketAddr>,
    /// Extra unicast destinations that receive every LSD announce next to the multicast group.
    /// Multicast is not dependable on loopback and in CI, so tests use this. Setting either
    /// LSD test knob lets LSD run with a loopback listener.
    #[doc(hidden)]
    pub lsd_extra_dests: Vec<SocketAddr>,
    /// File with IP ranges to block (eMule `.dat`, PeerGuardian text or CIDR lines, see
    /// `nt_net::ipfilter`), loaded when the session starts (on a blocking thread). A file that
    /// cannot be read fails [`crate::Session::new`], so a configured filter is never silently
    /// absent; lines that do not parse are skipped and counted in a warning. Blocked
    /// addresses are not dialled, not accepted and not kept as candidates, whatever their
    /// source (tracker, DHT, PEX, LSD, `add_peers`). Change it later with
    /// [`crate::Session::reload_ip_filter`].
    pub ip_filter_path: Option<PathBuf>,
    /// Contact trackers.
    pub enable_trackers: bool,
    /// Public torrents announce to every tracker tier independently. Defaults to true.
    pub announce_to_all_tiers: bool,
    /// Public torrents announce to every tracker in each selected tier. Defaults to false.
    pub announce_to_all_trackers: bool,
    /// Our own floor between two announces to one tracker; a tracker's `min_interval` and
    /// `interval` can only raise it.
    pub tracker_min_interval: Duration,
    /// Base interval for scraping trackers that accepted an announce. Defaults to one hour.
    /// Zero disables scrapes. Nonzero values have a 10-second floor, and HTTP trackers
    /// can raise the minimum between batches up to 24 hours.
    pub tracker_scrape_interval: Duration,
    /// Announce to trackers on the local network whatever their URL looks like. Off, a
    /// tracker on a private, loopback or link-local address is used only when its URL is a
    /// bare `/announce` (no query), and a public tracker can never redirect to one. A
    /// tracker that is local anyway may return peers on the local network.
    pub allow_local_trackers: bool,
    /// Exchange peers with other clients (BEP 11). Never used for private torrents.
    pub enable_pex: bool,
    /// Per-peer interval between PEX messages we send. The wire codec enforces a floor of
    /// 60 s (`nt_wire::pex::MIN_SEND_INTERVAL`); the first message to a peer goes out as
    /// soon as its extended handshake arrives.
    pub pex_interval: Duration,
    /// Take part in BEP 55 NAT traversal (`ut_holepunch`): relay rendezvous requests between
    /// peers we are connected to, ask a relay to introduce us to a peer we could not dial, and
    /// answer the relay's `connect` with a simultaneous uTP open. Needs uTP; never used for
    /// private torrents.
    pub enable_holepunch: bool,
    /// Behave like a port-restricted NAT: refuse incoming TCP connections and drop uTP
    /// datagrams from endpoints we have not sent to. Lets a loopback test model two peers
    /// that only reach each other by hole punching. For tests; leave it off.
    #[doc(hidden)]
    pub nat_simulation: bool,
    /// A storage move's relocation waits on this gate before it starts (the torrent is
    /// drained and paused by then), so a test can act while a move is in progress. For tests.
    #[doc(hidden)]
    pub move_gate: Option<std::sync::Arc<MoveGate>>,
    /// Largest `info` dictionary (BEP 9 `metadata_size`) we accept from peers.
    pub max_metadata_size: u32,
    /// A metadata piece request that gets no answer for this long is given to another peer.
    pub metadata_request_timeout: Duration,
    /// Ask the router (PCP, NAT-PMP, UPnP) to forward the listen port, and announce the
    /// external port it assigns. Best effort and quiet; skipped for loopback listeners.
    pub enable_portmap: bool,
    /// Forward the same UDP port too (the uTP and UDP tracker socket). Only used while uTP is
    /// not disabled.
    pub portmap_udp: bool,
    /// Requested lease in seconds; renewed at half of what the gateway grants.
    pub portmap_lease_secs: u32,
    /// Use this gateway instead of the discovered default one (tests).
    pub portmap_gateway: Option<PortmapGateway>,
    /// Limits of the torrent queue (`crate::queue`): how many auto-managed torrents download,
    /// seed and check at once (`usize::MAX` = unlimited). A torrent beyond a limit is held
    /// back (`TorrentStats::queued`) until a slot frees. Defaults (libtorrent's): 3 downloads,
    /// 5 seeds, 1 check, 500 active in all. Torrents that are not auto-managed ignore them.
    pub queue: crate::queue::QueueConfig,
    /// Seeding goal for every torrent without its own: pause once uploaded / downloaded
    /// reaches this (`None`: no goal). `0.0` pauses a torrent as soon as it seeds.
    pub share_ratio_limit: Option<f64>,
    /// Seeding goal for every torrent without its own: pause after seeding this long
    /// (counted only while the torrent runs; kept across restarts with a `state_dir`).
    pub seed_time_limit: Option<Duration>,
    /// SOCKS5 / HTTP proxy for peers, trackers and web seeds, and `force_proxy` (see
    /// [`crate::ProxyConfig`]). Credentials are not logged.
    pub proxy: crate::proxy::ProxyConfig,
}

impl Default for SessionConfig {
    fn default() -> Self {
        let tuning = Tuning::detect();
        Self {
            peer_id: crate::generate_peer_id(),
            network_interface: nt_net::binding::NetworkInterface::Any,
            listen_addr: Some(SocketAddr::from(([0, 0, 0, 0], 6881))),
            listen_ipv6: true,
            announce_port: None,
            max_peers_per_torrent: 100,
            max_connections: tuning.max_connections,
            max_inflight_handshakes: 64,
            max_half_open_per_ip: 8,
            max_concurrent_mse: 4,
            raise_fd_limit: true,
            outbound_reserve: 10,
            peer_rotation_grace: Duration::from_secs(30),
            strict_loopback_per_ip: false,
            dht_unlimited_queries: false,
            connects_per_second: 30,
            upload_slots: 8,
            upload_limit: None,
            download_limit: None,
            disk_threads: tuning.disk_threads,
            hasher_threads: tuning.hasher_threads,
            store_buffer_bytes: tuning.store_buffer_bytes,
            max_open_files: nt_storage::DEFAULT_MAX_OPEN_FILES,
            sync_threshold_bytes: nt_storage::DEFAULT_SYNC_THRESHOLD,
            preallocation: Preallocation::Sparse,
            symlinks: SymlinkPolicy::Skip,
            #[cfg(test)]
            test_full_allocator: None,
            #[cfg(test)]
            test_legacy_stat: None,
            #[cfg(test)]
            test_legacy_root_error: 0,
            connect_timeout: Duration::from_secs(15),
            handshake_timeout: Duration::from_secs(10),
            mse_key_timeout: Duration::from_secs(4),
            reconnect_backoff: Duration::from_secs(60),
            request_timeout: Duration::from_secs(60),
            peer_timeout: Duration::from_secs(120),
            encryption: EncryptionPolicy::default(),
            tcp_recv_lowat: true,
            utp: UtpPolicy::default(),
            utp_connect_timeout: Duration::from_secs(9),
            utp_buffer_bytes: 512 * 1024,
            enable_dht: true,
            dht_bootstrap: crate::dht::DEFAULT_BOOTSTRAP
                .iter()
                .map(|s| (*s).to_owned())
                .collect(),
            state_dir: None,
            checkpoint_interval: nt_resume::CHECKPOINT_INTERVAL,
            enable_webseeds: true,
            max_webseeds: 4,
            webseed_request_timeout: Duration::from_secs(30),
            webseed_backoff: Duration::from_secs(5),
            webseed_backoff_max: Duration::from_secs(300),
            webseed_allow_local: false,
            metainfo_url_allow_local: false,
            enable_lsd: true,
            lsd_bind_addr: None,
            lsd_extra_dests: Vec::new(),
            ip_filter_path: None,
            enable_trackers: true,
            announce_to_all_tiers: true,
            announce_to_all_trackers: false,
            tracker_min_interval: Duration::from_secs(60),
            tracker_scrape_interval: Duration::from_secs(3600),
            allow_local_trackers: false,
            enable_pex: true,
            pex_interval: nt_wire::pex::MIN_SEND_INTERVAL,
            enable_holepunch: true,
            nat_simulation: false,
            move_gate: None,
            max_metadata_size: nt_wire::ut_metadata::DEFAULT_MAX_METADATA_SIZE,
            metadata_request_timeout: Duration::from_secs(20),
            enable_portmap: true,
            portmap_udp: true,
            portmap_lease_secs: 3600,
            portmap_gateway: None,
            queue: crate::queue::QueueConfig::default(),
            share_ratio_limit: None,
            seed_time_limit: None,
            proxy: crate::proxy::ProxyConfig::default(),
        }
    }
}

impl SessionConfig {
    /// Whether the session only talks to the local network: its listen address is a specific
    /// private or loopback one. Every peer address is then fair game.
    pub(crate) fn local_only(&self) -> bool {
        self.listen_addr
            .is_some_and(|a| !a.ip().is_unspecified() && !crate::addr::is_public(a.ip()))
    }
}

/// Upper bound of the tuned worker count (re-export of [`crate::tuning::MAX_WORKER_THREADS`]).
pub const MAX_DEFAULT_WORKER_THREADS: usize = crate::tuning::MAX_WORKER_THREADS;

/// Worker threads for the engine's tokio runtime: `clamp(cores / 4, 4, 16)` (see
/// [`Tuning`]).
///
/// Four is the minimum: a few workers are enough for a desktop, which is bound by the network
/// and the disk and hasher pools (they have their own threads), and every extra idle worker
/// adds wake-up and park churn for each low-rate socket (uTP system CPU rises with the worker
/// count, see docs/DECISIONS.md). A server with many cores gets more workers, up to 16.
#[must_use]
pub fn default_worker_threads() -> usize {
    Tuning::detect().worker_threads
}
