use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use nt_core::{BLOCK_SIZE, Id20, InfoHash};
use nt_hash::HasherPool;
use nt_metainfo::{Magnet, Metainfo};
use nt_net::bandwidth::Limits;
use nt_net::udp::{self, UdpMux};
use nt_storage::bound::{
    BoundFilePool, BoundFileStorage, OutputPathKey, PreparedLayout, SaveDirectory,
};
use nt_storage::{
    DiskPool, FilePool, FileStorage, LayoutFile, Preallocation, StorageLayout, StoreBuffer,
    SymlinkPolicy,
};
use nt_tracker::udp_client::{UdpTrackerClient, UdpTrackerConfig};
use nt_tracker::{ClientConfig, TrackerClient, TrackerPolicy};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch};

use crate::admission::{Admission, ConnPermit, HandshakeSlot};
use crate::bandwidth::BandwidthHub;
use crate::config::{AddTorrentOptions, SessionConfig, UtpPolicy};
use crate::crypt::{self, MsePool, SkeyLookup};
use crate::detail::{DetailInclude, TorrentDetailData};
use crate::dht::{self, DhtHandle, DhtStats};
use crate::fdlimit;
use crate::guard::{GuardedStorage, OutputGuard};
use crate::ipfilter::{self, IpFilterStats, SharedFilter};
use crate::lsd::{self, LsdHandle, LsdStats};
use crate::memory::{Gauge, MemoryCounters, SessionMemoryStats};
use crate::outputs::OutputTable;
use crate::piece_buf::PartialBudget;
use crate::portmap::{Params as PortmapParams, Portmap, PortmapState};
use crate::queue_task::{self, Move, Msg as QueueMsg, QueueHandle};
use crate::stats::{TorrentState, TorrentStats};
use crate::torrent::{self, Ctl, MoveError, Origin, StreamError, TorrentMsg, check::VerifyBudget};
use crate::trackers::{Issues, Params as TrackerParams, TrackerIssue, Trackers};
use crate::transport::Transport;
use crate::utp::{self, UtpHandle, UtpStats, UtpStream};
use nt_picker::Priority as FilePriority;

mod registry;

use registry::Registry;

/// State shared by every torrent of a session. Read-only after construction except the
/// torrent registry, whose lock is never held across an `.await`.
pub(crate) struct Shared {
    pub(crate) cfg: SessionConfig,
    pub(crate) disk: DiskPool,
    pub(crate) hasher: HasherPool,
    pub(crate) store: StoreBuffer,
    pub(crate) verify: VerifyBudget,
    pub(crate) memory: Arc<MemoryCounters>,
    udp_stats: [Option<udp::Stats>; 2],
    /// Cap on bytes of incomplete pieces held in memory (see `piece_buf`).
    pub(crate) partial: Arc<PartialBudget>,
    /// Largest store-buffer reservation a peer task makes at once.
    pub(crate) chunk_limit: usize,
    pub(crate) files: Arc<FilePool>,
    /// Handle budget of every handle-bound payload storage (sized from `max_open_files`);
    /// shares the upload read cache of `files`.
    pub(crate) bound: Arc<BoundFilePool>,
    /// Connection budget and inbound handshake slots.
    pub(crate) admission: Arc<Admission>,
    /// Upload/download rate limits (global and per torrent) and their token buckets.
    pub(crate) bandwidth: Arc<BandwidthHub>,
    /// Dedicated workers and admission permits for MSE Diffie-Hellman steps.
    pub(crate) mse: MsePool,
    pub(crate) trackers: Option<Trackers>,
    /// The uTP driver; `None` when uTP is disabled or there is no UDP socket.
    /// With a dual-stack listener this is the IPv4 one; see `utp6`.
    pub(crate) utp: Option<UtpHandle>,
    /// The IPv6 uTP driver of a dual-stack session (`utp` is the IPv4 one then).
    pub(crate) utp6: Option<UtpHandle>,
    /// The DHT task; `None` when the DHT is disabled or there is no UDP socket. With a
    /// dual-stack listener this is the IPv4 node; see `dht6`.
    pub(crate) dht: Option<DhtHandle>,
    /// The IPv6 DHT node (BEP 32) of a dual-stack session.
    pub(crate) dht6: Option<DhtHandle>,
    /// The LSD task; `None` when LSD is disabled, there is no usable listener or the multicast
    /// socket could not be bound.
    pub(crate) lsd: Option<LsdHandle>,
    /// The IP filter (swappable at runtime) and its blocked counter.
    pub(crate) ip_filter: SharedFilter,
    /// Port announced to trackers; follows the router's external port when one is mapped.
    pub(crate) announce_port: Arc<watch::Sender<u16>>,
    /// HTTP client of the web seeds, built when the first one starts.
    webseed: OnceLock<Option<Arc<crate::webseed::Fetcher>>>,
    /// The configured proxy (`None`: all connections are direct).
    pub(crate) proxy: Option<Arc<crate::proxy::Proxy>>,
    torrents: Arc<Mutex<Registry>>,
    /// The queue task: slots, positions and seeding goals.
    pub(crate) queue: QueueHandle,
    /// Output paths reserved by the registered torrents (audit M5); same locking rule.
    pub(crate) outputs: Arc<Mutex<OutputTable>>,
    /// Set (under the registry lock) when the session shuts down or is dropped: nothing is
    /// added after that.
    closed: AtomicBool,
}

/// Torrent groups the bandwidth manager can hold (the session's practical torrent count).
const MAX_BANDWIDTH_TORRENTS: usize = 8192;

impl fmt::Debug for Shared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shared")
            .field("peer_id", &self.cfg.peer_id)
            .field("announce_port", &*self.announce_port.borrow())
            .finish_non_exhaustive()
    }
}

impl Shared {
    /// Registered torrents that are downloading (for the fair share of the connection
    /// budget): finished, seeding and paused torrents do not need a share to get going.
    pub(crate) fn downloading_count(&self) -> usize {
        self.torrents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .torrents
            .values()
            .filter(|r| r.downloading)
            .count()
    }

    /// Records whether torrent `ih` is downloading (see [`Self::downloading_count`]).
    pub(crate) fn set_downloading(&self, ih: &Id20, downloading: bool) {
        if let Some(r) = self
            .torrents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .torrents
            .get_mut(ih)
        {
            r.downloading = downloading;
        }
    }

    fn torrent_sender(&self, ih: &Id20) -> Option<mpsc::Sender<TorrentMsg>> {
        self.torrents.lock().ok().and_then(|m| m.sender(ih))
    }

    /// The shared web seed fetcher (connection pool, in-flight byte budget and the SSRF
    /// address filter), built on first use; `None` if the HTTP client cannot be constructed.
    pub(crate) fn webseed_fetcher(&self) -> Option<Arc<crate::webseed::Fetcher>> {
        self.webseed
            .get_or_init(|| {
                let allow_local = self.cfg.webseed_allow_local || self.cfg.local_only();
                let config = crate::webseed::FetchConfig {
                    // The store buffer reservation made before each request is the real
                    // memory bound; the fetcher's own budget must never be the one waited on.
                    max_in_flight_bytes: 1 << 30,
                    address_filter: if allow_local {
                        nt_webseed::fetch::AddressFilter::AllowLocal
                    } else {
                        nt_webseed::fetch::AddressFilter::PublicOnly
                    },
                    request_timeout: self.cfg.webseed_request_timeout,
                    ..crate::webseed::FetchConfig::default()
                };
                let fetcher = match self.proxy.as_ref().filter(|p| p.web_seeds) {
                    Some(p) => crate::webseed::Fetcher::with_proxy(config, p.reqwest()),
                    None => crate::webseed::Fetcher::new(config),
                };
                match fetcher {
                    Ok(f) => Some(Arc::new(f)),
                    Err(e) => {
                        tracing::warn!(error = %e, "web seeds disabled: no HTTP client");
                        None
                    }
                }
            })
            .clone()
    }

    /// The proxy outgoing peer connections must use, if any.
    pub(crate) fn peer_proxy(&self) -> Option<&Arc<crate::proxy::Proxy>> {
        self.proxy.as_ref().filter(|p| p.peers)
    }

    /// Registers one torrent mailbox under each of its wire hashes.
    pub(crate) fn register(
        &self,
        info_hash: InfoHash,
        tx: mpsc::Sender<TorrentMsg>,
    ) -> Result<(), AddTorrentError> {
        let routes = registry::routes(info_hash);
        let Ok(mut registry) = self.torrents.lock() else {
            return Err(AddTorrentError::Unsupported("session registry poisoned"));
        };
        if self.closed.load(Ordering::Acquire) {
            return Err(AddTorrentError::Unsupported("session is shut down"));
        }
        registry.register(info_hash, tx, routes)
    }

    /// Refuses further additions. The flag is set under the registry lock that `register`
    /// checks it under, so a torrent is either registered before this returns (and then found
    /// by [`Self::mailboxes`]) or refused. `true` if this call closed the session.
    fn close(&self) -> bool {
        self.mse.close();
        let _registry = self
            .torrents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        !self.closed.swap(true, Ordering::AcqRel)
    }

    /// The mailbox of every registered torrent.
    fn mailboxes(&self) -> Vec<mpsc::Sender<TorrentMsg>> {
        self.torrents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .torrents
            .values()
            .map(|r| r.tx.clone())
            .collect()
    }

    pub(crate) fn extend_swarm_routes(
        &self,
        torrent: Id20,
        info_hash: InfoHash,
    ) -> Result<(), AddTorrentError> {
        let routes = registry::routes(info_hash);
        let Ok(mut registry) = self.torrents.lock() else {
            return Err(AddTorrentError::Unsupported("session registry poisoned"));
        };
        registry.extend(torrent, info_hash, routes)
    }

    /// Reserves the output paths of torrent `ih` before any storage is opened.
    ///
    /// # Errors
    /// [`AddTorrentError::PathConflict`] if another torrent holds the same file or needs it
    /// as a directory (or the reverse).
    pub(crate) fn reserve_outputs(
        &self,
        ih: Id20,
        keys: &[OutputPathKey],
    ) -> Result<(), AddTorrentError> {
        let Ok(mut t) = self.outputs.lock() else {
            return Err(AddTorrentError::Unsupported("output table poisoned"));
        };
        t.reserve(ih, keys)
            .map_err(|other| AddTorrentError::PathConflict { other })
    }

    /// Wraps `storage` so that the torrent stays registered and its output reservation stays
    /// held until the last clone of the storage (every disk job, queued or running, the actor
    /// and the peer tasks) is dropped; then both are released. The receiver fires after that.
    #[cfg(test)]
    pub(crate) fn guard_outputs<S: nt_storage::Storage + 'static>(
        &self,
        ih: Id20,
        storage: Arc<S>,
    ) -> (Arc<dyn nt_storage::Storage>, oneshot::Receiver<()>) {
        let (guard, released) = self.output_guard(ih);
        (Arc::new(GuardedStorage::new(storage, guard)), released)
    }

    /// The guard of torrent `ih`: it unregisters the torrent and releases its reservation when
    /// the last storage wrapper holding it is dropped. A storage swap (move) wraps the new
    /// storage in the same guard.
    pub(crate) fn output_guard(&self, ih: Id20) -> (Arc<OutputGuard>, oneshot::Receiver<()>) {
        let torrents = Arc::clone(&self.torrents);
        let outputs = Arc::clone(&self.outputs);
        let bandwidth = Arc::clone(&self.bandwidth);
        OutputGuard::new(move || {
            if let Ok(mut m) = torrents.lock() {
                m.remove(&ih);
            }
            bandwidth.forget_torrent(&ih);
            if let Ok(mut t) = outputs.lock() {
                t.release(&ih);
            }
        })
    }

    /// Whether any family has a uTP driver.
    pub(crate) fn has_utp(&self) -> bool {
        self.utp.is_some() || self.utp6.is_some()
    }

    /// The uTP driver whose socket serves `addr`'s address family.
    pub(crate) fn utp_for(&self, addr: SocketAddr) -> Option<&UtpHandle> {
        [self.utp.as_ref(), self.utp6.as_ref()]
            .into_iter()
            .flatten()
            .find(|u| u.is_v6() == addr.is_ipv6())
    }

    /// The DHT nodes of the session, one per address family.
    pub(crate) fn dhts(&self) -> impl Iterator<Item = &DhtHandle> {
        [self.dht.as_ref(), self.dht6.as_ref()]
            .into_iter()
            .flatten()
    }

    /// The DHT node that serves `addr`'s address family.
    pub(crate) fn dht_for(&self, addr: SocketAddr) -> Option<&DhtHandle> {
        self.dhts().find(|d| d.is_v6() == addr.is_ipv6())
    }

    /// Forgets the torrent and releases its output reservation.
    pub(crate) fn unregister(&self, ih: &Id20) {
        if let Ok(mut m) = self.torrents.lock() {
            m.remove(ih);
        }
        self.bandwidth.forget_torrent(ih);
        self.release_outputs(ih);
    }

    pub(crate) fn release_outputs(&self, ih: &Id20) {
        if let Ok(mut t) = self.outputs.lock() {
            t.release(ih);
        }
    }
}

/// Errors from [`Session::add_torrent`].
#[derive(Debug, thiserror::Error)]
pub enum AddTorrentError {
    /// The torrent is already in the session.
    #[error("torrent already added")]
    Duplicate,
    /// The torrent cannot be run yet (e.g. a v2 torrent without piece layers).
    #[error("unsupported torrent: {0}")]
    Unsupported(&'static str),
    /// The file layout is invalid.
    #[error("invalid layout: {0}")]
    Layout(#[from] nt_storage::LayoutError),
    /// Another torrent of the session writes the same output file, or a file where this one
    /// needs a directory (or the reverse).
    #[error("output paths conflict with torrent {other}")]
    PathConflict {
        /// The torrent that holds the conflicting path.
        other: Id20,
    },
    /// The save directory could not be resolved.
    #[error("cannot resolve the save directory: {0}")]
    Output(io::Error),
}

/// The engine: owns the thread pools, the listener and all torrents.
///
/// Must be created inside a tokio runtime. Stop it with [`Session::shutdown`] (awaited); a
/// plain drop aborts its tasks and asks the torrents to stop, but cannot wait for them.
pub struct Session {
    pub(crate) shared: Arc<Shared>,
    local_addr: Option<SocketAddr>,
    local_addr_v6: Option<SocketAddr>,
    udp_addr: Option<SocketAddr>,
    udp_addr_v6: Option<SocketAddr>,
    portmap: Option<Portmap>,
    /// The accept loops (each owns an `Arc<Shared>`), the UDP socket tasks, the DHT nodes and
    /// the LSD task: they never end on their own, so shutdown (or drop) aborts them to release
    /// the sockets and the shared state.
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

/// How long [`Session::shutdown`] waits for the torrents to stop.
const SHUTDOWN_TORRENTS_TIMEOUT: Duration = Duration::from_secs(60);
/// How long [`Session::shutdown`] waits for each of its other steps.
const SHUTDOWN_TASKS_TIMEOUT: Duration = Duration::from_secs(10);

/// Asks one torrent to shut down and waits for its answer.
async fn stop_torrent(tx: mpsc::Sender<TorrentMsg>) {
    let (reply, done) = oneshot::channel();
    if tx
        .send_timeout(TorrentMsg::Shutdown(reply), SHUTDOWN_TASKS_TIMEOUT)
        .await
        .is_ok()
    {
        let _ = done.await;
    }
}

impl Drop for Session {
    /// Dropping without [`Session::shutdown`] cannot wait, but must not leak: the accept
    /// loops and the queue task keep the shared state (and with it every torrent) alive for
    /// ever otherwise. This aborts the session's tasks and, inside a runtime, tells every
    /// torrent to shut down.
    fn drop(&mut self) {
        for t in self
            .tasks
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .drain(..)
        {
            t.abort();
        }
        if self.shared.close()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            for tx in self.shared.mailboxes() {
                runtime.spawn(stop_torrent(tx));
            }
        }
    }
}

impl fmt::Debug for Session {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Session")
            .field("local_addr", &self.local_addr)
            .finish_non_exhaustive()
    }
}

/// Logs the machine and the tuned values once per session start, marking the ones the
/// configuration overrides. The tokio runtime belongs to the caller (`nt --workers`, the
/// engine settings), so only its tuned value is shown.
fn log_tuning(cfg: &SessionConfig) {
    let m = crate::Tuning::machine();
    let t = crate::Tuning::for_machine(m.cores, m.ram_bytes, m.fd_limit);
    let mark = |set: usize, tuned: usize| {
        if set == tuned {
            format!("{set}")
        } else {
            format!("{set} (override, tuned {tuned})")
        }
    };
    tracing::info!(
        cores = m.cores,
        ram_mib = ?m.ram_bytes.map(|r| r / (1024 * 1024)),
        fd_limit = ?m.fd_limit,
        worker_threads_tuned = t.worker_threads,
        hasher_threads = %mark(cfg.hasher_threads, t.hasher_threads),
        disk_threads = %mark(cfg.disk_threads, t.disk_threads),
        store_buffer_mib = %mark(cfg.store_buffer_bytes / (1024 * 1024), t.store_buffer_bytes / (1024 * 1024)),
        max_connections = %mark(cfg.max_connections, t.max_connections),
        "machine-scaled defaults"
    );
}

impl Session {
    /// Starts a session: thread pools, tracker client and (if configured) the listener.
    ///
    /// Stop it with `shutdown().await`; that is the supported way, and the only one that
    /// waits for the torrents to release their files.
    ///
    /// # Errors
    /// Invalid configuration, or a failure binding the listen socket or building the HTTP client.
    pub async fn new(mut cfg: SessionConfig) -> io::Result<Self> {
        let mse = MsePool::new(cfg.max_concurrent_mse)?;
        if cfg.mse_key_timeout.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "mse_key_timeout must be greater than zero",
            ));
        }
        // Validate the proxy and apply its restrictions before opening any sockets.
        let proxy = crate::proxy::Proxy::start(&cfg.proxy).await?.map(Arc::new);
        crate::proxy::apply_force(&mut cfg);
        if proxy.as_ref().is_some_and(|p| p.peers) {
            // A holepunch connect is a direct uTP dial.
            cfg.enable_holepunch = false;
        }
        log_tuning(&cfg);
        let fd_limit = if cfg.raise_fd_limit {
            fdlimit::raise()
        } else {
            fdlimit::current()
        };
        let (files, conns) = fdlimit::plan(fd_limit, cfg.max_open_files, cfg.max_connections);
        if (files, conns) != (cfg.max_open_files, cfg.max_connections) {
            tracing::warn!(
                ?fd_limit,
                files,
                conns,
                "descriptor limit is low: lowering the connection and file-handle budgets"
            );
            (cfg.max_open_files, cfg.max_connections) = (files, conns);
        }
        // A configured filter that cannot be read stops the start: running unfiltered by
        // accident is worse than not running. Bad lines inside it are only skipped.
        let ip_filter = match cfg.ip_filter_path.clone() {
            Some(path) => {
                let (filter, report) = tokio::task::spawn_blocking(move || ipfilter::load(&path))
                    .await
                    .map_err(io::Error::other)??;
                log_filter(&report, filter.len());
                filter
            }
            None => nt_net::ipfilter::IpFilter::default(),
        };
        let (listener, listener6) = bind_listeners(&cfg).await?;
        let local_addr = listener.as_ref().and_then(|l| l.local_addr().ok());
        let local_addr_v6 = listener6.as_ref().and_then(|l| l.local_addr().ok());
        let udp = bind_udp(&cfg, local_addr);
        // The IPv6 half of a dual-stack session: same port, own socket (IPV6_V6ONLY).
        let udp6 = local_addr_v6.and_then(|a| bind_udp_v6(&cfg, a.port()));
        let udp_stats = [udp.as_ref(), udp6.as_ref()].map(|u| u.map(|u| u.mux.stats()));
        let udp_addr = udp.as_ref().map(|u| u.local_addr);
        let udp_addr_v6 = udp6.as_ref().map(|u| u.local_addr);
        let announce_port = cfg
            .announce_port
            .or(local_addr.map(|a| a.port()))
            .unwrap_or(6881);
        let announce_port = Arc::new(watch::channel(announce_port).0);
        // Nothing to forward for a loopback listener; an explicit announce port wins over the
        // router's external one.
        let portmap = match local_addr {
            Some(addr) if cfg.enable_portmap && !addr.ip().is_loopback() => {
                Some(Portmap::start(PortmapParams {
                    tcp_port: addr.port(),
                    udp_port: (cfg.portmap_udp && cfg.utp != UtpPolicy::Disabled)
                        .then(|| udp.as_ref().map(|u| u.local_addr.port()))
                        .flatten(),
                    lease_secs: cfg.portmap_lease_secs,
                    gateway: cfg.portmap_gateway,
                    announce: cfg
                        .announce_port
                        .is_none()
                        .then(|| Arc::clone(&announce_port)),
                    announce_default: *announce_port.borrow(),
                }))
            }
            _ => None,
        };
        // Each UDP socket serves uTP (when enabled), the DHT and UDP trackers: one mux, one
        // receiver per use.
        let svc = udp.map(|u| spawn_udp_services(u, &cfg, &announce_port));
        let svc6 = udp6.map(|u| spawn_udp_services(u, &cfg, &announce_port));
        let mut utp_handle = None;
        let mut utp6_handle = None;
        let mut dht_handle = None;
        let mut dht6_handle = None;
        let mut udp_trackers = Vec::new();
        let mut accepts = Vec::new();
        let mut tasks = Vec::new();
        for (i, s) in [svc, svc6].into_iter().flatten().enumerate() {
            if let Some((h, accept)) = s.utp {
                if i == 0 {
                    utp_handle = Some(h);
                } else {
                    utp6_handle = Some(h);
                }
                accepts.push(accept);
            }
            if let Some((d, task)) = s.dht {
                tasks.push(task);
                if i == 0 {
                    dht_handle = Some(d);
                } else {
                    dht6_handle = Some(d);
                }
            }
            udp_trackers.extend(s.tracker);
            tasks.push(s.mux);
        }
        // LSD announces the TCP listen port, so it needs a listener; a loopback listener is
        // unreachable from the LAN (the test knobs lift that).
        let test_lsd = cfg.lsd_bind_addr.is_some() || !cfg.lsd_extra_dests.is_empty();
        let lsd_handle = match local_addr {
            Some(addr)
                if cfg.enable_lsd
                    && (test_lsd || !addr.ip().is_loopback())
                    && NonZeroU16::new(addr.port()).is_some() =>
            {
                let listen_port = NonZeroU16::new(addr.port()).unwrap_or(NonZeroU16::MIN);
                match lsd::spawn(lsd::Params {
                    listen_port,
                    bind: cfg.lsd_bind_addr,
                    extra_dests: cfg.lsd_extra_dests.clone(),
                }) {
                    Ok((h, task)) => {
                        tasks.push(task);
                        Some(h)
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "LSD not started");
                        None
                    }
                }
            }
            _ => None,
        };
        let trackers = if cfg.enable_trackers {
            // The policy checks tracker destinations, DNS answers and redirects.
            let policy = TrackerPolicy {
                allow_local_trackers: cfg.allow_local_trackers,
            };
            let tracker_proxy = proxy.as_ref().is_some_and(|p| p.trackers);
            let client = match proxy.as_ref().filter(|p| p.trackers) {
                Some(p) => {
                    TrackerClient::new_with_proxy(ClientConfig::default(), policy, p.reqwest())
                }
                None => TrackerClient::new_with_policy(ClientConfig::default(), policy),
            }
            .map_err(io::Error::other)?;
            Some(Trackers::spawn(TrackerParams {
                client,
                udp: udp_trackers,
                // Under `force_proxy` neither announces nor scrapes may use UDP.
                block_udp: cfg.proxy.force_proxy,
                // A dual-stack session announces over both families, so that the tracker
                // knows both of our addresses and returns peers of both.
                http_dual: !tracker_proxy
                    && local_addr.is_some_and(|a| !a.ip().is_loopback())
                    && local_addr_v6.is_some_and(|a| !a.ip().is_loopback()),
                min_interval: cfg.tracker_min_interval,
                scrape_interval: cfg.tracker_scrape_interval,
                port: announce_port.subscribe(),
            }))
        } else {
            None
        };
        // Size the disk queue so that writes admitted by the store buffer always fit.
        let disk_queue = cfg.store_buffer_bytes / BLOCK_SIZE as usize + 4096;
        let memory = Arc::new(MemoryCounters::default());
        let store = StoreBuffer::new(cfg.store_buffer_bytes);
        let partial = Arc::new(PartialBudget::for_store(
            store.capacity(),
            Arc::clone(&memory),
        ));
        let verify = VerifyBudget::new(&store, &partial);
        let chunk_limit = partial.chunk_limit(store.capacity());
        let files = Arc::new(FilePool::new(cfg.max_open_files));
        let bound = Arc::new(BoundFilePool::new(cfg.max_open_files, Arc::clone(&files)));
        let queue = queue_task::spawn(queue_task::Settings {
            config: cfg.queue,
            share_ratio_limit: cfg.share_ratio_limit,
            seed_time_limit: cfg.seed_time_limit,
            state_dir: cfg.state_dir.clone(),
        })
        .await;
        let shared = Arc::new(Shared {
            disk: DiskPool::new(cfg.disk_threads, disk_queue),
            hasher: HasherPool::new(cfg.hasher_threads, 1024),
            store,
            verify,
            memory,
            udp_stats,
            partial,
            chunk_limit,
            files,
            bound,
            admission: Admission::new(
                cfg.max_connections,
                cfg.max_inflight_handshakes,
                cfg.max_half_open_per_ip,
            ),
            bandwidth: BandwidthHub::new(
                Limits::new(cfg.upload_limit, cfg.download_limit),
                cfg.max_connections.max(1),
                MAX_BANDWIDTH_TORRENTS,
            ),
            mse,
            trackers,
            utp: utp_handle,
            utp6: utp6_handle,
            dht: dht_handle,
            dht6: dht6_handle,
            lsd: lsd_handle,
            ip_filter: SharedFilter::new(ip_filter),
            announce_port: Arc::clone(&announce_port),
            torrents: Arc::new(Mutex::new(Registry::default())),
            queue,
            outputs: Arc::new(Mutex::new(OutputTable::default())),
            closed: AtomicBool::new(false),
            webseed: OnceLock::new(),
            proxy,
            cfg,
        });
        for l in [listener, listener6].into_iter().flatten() {
            tasks.push(tokio::spawn(accept_loop(l, Arc::clone(&shared))));
        }
        for rx in accepts {
            tasks.push(tokio::spawn(utp_accept_loop(rx, Arc::clone(&shared))));
        }
        Ok(Self {
            shared,
            local_addr,
            local_addr_v6,
            udp_addr,
            udp_addr_v6,
            portmap,
            tasks: Mutex::new(tasks),
        })
    }

    /// Sets the session-wide rate limits in bytes per second: `None` is unlimited and
    /// `Some(0)` stops that direction. Takes effect within a refill tick (100 ms) on every
    /// connection, TCP and uTP alike. The limits count all bytes on peer connections
    /// (payload and protocol messages); see `docs/DECISIONS.md`.
    pub fn set_limits(&self, upload: Option<u64>, download: Option<u64>) {
        self.shared
            .bandwidth
            .set_global(Limits::new(upload, download));
    }

    /// Port-forwarding state; `None` when port mapping is disabled or not applicable.
    #[must_use]
    pub fn portmap_state(&self) -> Option<watch::Receiver<PortmapState>> {
        self.portmap.as_ref().map(Portmap::state)
    }

    /// Address of the UDP socket shared by uTP and UDP trackers, if one is open.
    #[must_use]
    pub fn udp_addr(&self) -> Option<SocketAddr> {
        self.udp_addr
    }

    /// Address of the IPv6 TCP listener of a dual-stack session (see
    /// [`SessionConfig::listen_ipv6`]); `None` when there is none.
    #[must_use]
    pub fn local_addr_v6(&self) -> Option<SocketAddr> {
        self.local_addr_v6
    }

    /// Address of the IPv6 UDP socket of a dual-stack session, if one is open.
    #[must_use]
    pub fn udp_addr_v6(&self) -> Option<SocketAddr> {
        self.udp_addr_v6
    }

    /// Samples the session's live memory gauges. See the field descriptions for coverage.
    #[must_use]
    pub fn memory_stats(&self) -> SessionMemoryStats {
        let shared = &self.shared;
        SessionMemoryStats {
            store_reserved_bytes: shared.store.reserved_bytes() as u64,
            store_limit_bytes: shared.store.capacity() as u64,
            piece_buffer_bytes: shared.memory.get(Gauge::PieceBuffer),
            spill_buffer_bytes: shared.memory.get(Gauge::Spill),
            hash_job_bytes: shared.memory.get(Gauge::Hash),
            peer_read_capacity_bytes: shared.memory.get(Gauge::PeerRead),
            peer_write_pending_bytes: shared.memory.get(Gauge::PeerWrite),
            dht_table_bytes: shared.dhts().map(DhtHandle::table_bytes).sum(),
            pex_queue_bytes: shared.memory.get(Gauge::Pex),
            upload_read_cache_bytes: shared.files.upload_read_cache_bytes() as u64,
            udp_receive_slab_bytes: shared
                .udp_stats
                .iter()
                .flatten()
                .map(udp::Stats::receive_slab_bytes)
                .sum(),
        }
    }

    /// Counters of the uTP driver (`None` when uTP is disabled or there is no UDP socket).
    #[must_use]
    pub fn utp_stats(&self) -> Option<UtpStats> {
        self.shared
            .utp
            .as_ref()
            .or(self.shared.utp6.as_ref())
            .map(UtpHandle::stats)
    }

    /// Counters of the DHT task (`None` when the DHT is disabled or there is no UDP socket).
    #[must_use]
    pub fn dht_stats(&self) -> Option<DhtStats> {
        self.shared
            .dht
            .as_ref()
            .or(self.shared.dht6.as_ref())
            .map(DhtHandle::stats)
    }

    /// Counters of the LSD task (`None` when LSD is not running).
    #[must_use]
    pub fn lsd_stats(&self) -> Option<LsdStats> {
        self.shared.lsd.as_ref().map(LsdHandle::stats)
    }

    /// Replaces the IP filter with the one in `path` (eMule `.dat`, PeerGuardian, CIDR; see
    /// [`SessionConfig::ip_filter_path`]). The file is read and parsed on a blocking thread;
    /// on an error the old filter stays. Connections that are open to addresses the new filter
    /// blocks are closed.
    ///
    /// # Errors
    /// The file cannot be read or is too large.
    pub async fn reload_ip_filter(
        &self,
        path: impl Into<PathBuf>,
    ) -> io::Result<nt_net::ipfilter::ParseReport> {
        let path = path.into();
        let (filter, report) = tokio::task::spawn_blocking(move || ipfilter::load(&path))
            .await
            .map_err(io::Error::other)??;
        log_filter(&report, filter.len());
        self.shared.ip_filter.set(filter);
        self.notify_filter_changed();
        Ok(report)
    }

    /// Replaces the IP filter with one built by the caller.
    pub fn set_ip_filter(&self, filter: nt_net::ipfilter::IpFilter) {
        self.shared.ip_filter.set(filter);
        self.notify_filter_changed();
    }

    /// Tells every torrent to close its connections to addresses the new filter blocks.
    fn notify_filter_changed(&self) {
        let senders: Vec<_> = match self.shared.torrents.lock() {
            Ok(m) => m.torrents.values().map(|r| r.tx.clone()).collect(),
            Err(_) => return,
        };
        if senders.is_empty() {
            return;
        }
        tokio::spawn(async move {
            for tx in senders {
                let _ = tx.send(TorrentMsg::IpFilterChanged).await;
            }
        });
    }

    /// Removes the IP filter.
    pub fn clear_ip_filter(&self) {
        self.shared
            .ip_filter
            .set(nt_net::ipfilter::IpFilter::default());
    }

    /// Ranges of the active IP filter and how many addresses it has refused.
    #[must_use]
    pub fn ip_filter_stats(&self) -> IpFilterStats {
        self.shared.ip_filter.stats()
    }

    /// Port currently announced to trackers.
    #[must_use]
    pub fn announce_port(&self) -> u16 {
        *self.shared.announce_port.borrow()
    }

    /// Stops the session: no torrent can be added any more, every torrent is shut down (each
    /// waits, within its own bounds, for its last writes and releases its files), the router's
    /// port mappings are removed (best effort, a couple of seconds at most), the DHT's routing
    /// table is written to [`SessionConfig::state_dir`] if one is set, and the accept loops,
    /// the UDP sockets, the DHT nodes and LSD stop. The MSE workers drain admitted steps and exit.
    /// The whole call is bounded: a torrent that
    /// does not answer within [`SHUTDOWN_TORRENTS_TIMEOUT`] is left to be aborted with its
    /// handle, and a warning says so. Calling it again is harmless.
    ///
    /// The session must not be used afterwards (adding a torrent fails). This is the supported
    /// way to stop a session; merely dropping it stops the tasks too, but without waiting.
    ///
    /// Peer TCP sockets belong to the peer tasks, which are not joined: they close a few
    /// scheduler turns after this returns.
    pub async fn shutdown(&self) {
        self.shared.close();
        // Stop every torrent: the queue task keeps each mailbox open, so without this the
        // actors, their storages and payload handles live as long as the process.
        let mut stops = tokio::task::JoinSet::new();
        for tx in self.shared.mailboxes() {
            stops.spawn(stop_torrent(tx));
        }
        let all_stopped = async { while stops.join_next().await.is_some() {} };
        if tokio::time::timeout(SHUTDOWN_TORRENTS_TIMEOUT, all_stopped)
            .await
            .is_err()
        {
            tracing::warn!(
                stuck = stops.len(),
                "torrents did not stop in time; shutting the session down anyway"
            );
            stops.abort_all();
        }
        if let Some(pm) = &self.portmap {
            pm.shutdown().await;
        }
        // The snapshot goes last, so it includes what the teardown did to the routing table.
        for dht in self.shared.dhts() {
            let _ = tokio::time::timeout(SHUTDOWN_TASKS_TIMEOUT, dht.save()).await;
        }
        let tasks = std::mem::take(
            &mut *self
                .tasks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        for t in &tasks {
            t.abort();
        }
        // An aborted task releases its sockets when it is dropped: wait for that, so a caller
        // who saw the shutdown finish has no session socket left.
        let ended = async {
            for t in tasks {
                // `Cancelled` is the expected answer.
                let _ = t.await;
            }
        };
        if tokio::time::timeout(SHUTDOWN_TASKS_TIMEOUT, ended)
            .await
            .is_err()
        {
            tracing::warn!("session tasks did not end in time");
        }
        if tokio::time::timeout(SHUTDOWN_TASKS_TIMEOUT, self.shared.mse.wait_stopped())
            .await
            .is_err()
        {
            tracing::warn!("MSE workers did not stop in time");
        }
        // Last: the queue task writes its final state and ends, so no write is in flight or
        // pending once this returns (a successor on the same state dir cannot collide).
        if tokio::time::timeout(SHUTDOWN_TASKS_TIMEOUT, self.shared.queue.close())
            .await
            .is_err()
        {
            tracing::warn!("the queue task did not end in time");
        }
    }

    /// Replaces the queue limits (see [`SessionConfig::queue`]); applied at once.
    pub fn set_queue_limits(&self, limits: crate::queue::QueueConfig) {
        self.shared.queue.set_config(limits);
    }

    /// Replaces the session-wide seeding goals (see [`SessionConfig::share_ratio_limit`] and
    /// [`SessionConfig::seed_time_limit`]); torrents with their own goal keep it. A goal a
    /// user resume had waived applies again.
    pub fn set_seeding_goals(&self, share_ratio: Option<f64>, seed_time: Option<Duration>) {
        self.shared.queue.set_global_goals(share_ratio, seed_time);
    }

    /// The torrent's auto-management flag and its own share-ratio and seed-time goals,
    /// including saved settings for a torrent without a running handle. A missing goal
    /// follows the session default. An unknown torrent has the default settings.
    #[must_use]
    pub fn torrent_queue_settings(&self, info_hash: Id20) -> (bool, Option<f64>, Option<Duration>) {
        self.shared
            .queue
            .view_with_saved(&info_hash)
            .map_or((true, None, None), |v| {
                (v.auto_managed, v.share_ratio_limit, v.seed_time_limit)
            })
    }

    /// Drops what the queue remembers about a torrent that was removed for good (its position,
    /// auto-managed flag and goals in `queue.state`). Shutting a torrent down keeps them, so a
    /// restart finds them again; call this when the user removes the torrent.
    pub fn forget_torrent(&self, info_hash: Id20) {
        self.shared.queue.forget(info_hash);
    }

    /// The session's state directory, if it keeps one.
    #[must_use]
    pub fn state_dir(&self) -> Option<&Path> {
        self.shared.cfg.state_dir.as_deref()
    }

    /// Deletes every per-torrent file of `info_hash` from the state directory: the resume
    /// record, the saved metadata and piece layers, the symlink ownership record and the
    /// parts store of a partial selection. The payload and any symlink in the save directory
    /// stay. With `keep_links` the symlink ownership record stays too (a link removal left
    /// failed links, which must stay owned so a retry can find them). Missing files are fine;
    /// without a state directory this does nothing. Runs on a blocking thread. Call it after
    /// the torrent was shut down (its handle's `shutdown` returned): the shutdown waits, within
    /// its bounds, for the torrent's last writes, so none recreates a file.
    ///
    /// # Errors
    /// The first I/O error other than a missing file (every file is still tried).
    pub async fn remove_torrent_state(
        &self,
        info_hash: nt_core::InfoHash,
        keep_links: bool,
    ) -> io::Result<()> {
        let Some(dir) = self.shared.cfg.state_dir.clone() else {
            return Ok(());
        };
        tokio::task::spawn_blocking(move || crate::resume::remove_all(&dir, info_hash, keep_links))
            .await
            .map_err(|e| io::Error::other(e.to_string()))?
    }

    /// Address the listener is bound to.
    #[must_use]
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.local_addr
    }

    /// Adds a torrent whose files live (or will live) under `save_dir`, checks existing
    /// data, then starts downloading or seeding.
    ///
    /// This does **blocking filesystem I/O** on the caller's thread (binding the save root,
    /// inspecting existing payload files). Call it from async code only through
    /// [`Session::add_torrent_async`].
    ///
    /// Full preallocation runs on the disk pool during the initial check. If it fails,
    /// the returned handle reports [`TorrentState::Error`].
    ///
    /// # Errors
    /// See [`AddTorrentError`].
    pub fn add_torrent(
        &self,
        meta: Metainfo,
        save_dir: impl AsRef<Path>,
    ) -> Result<TorrentHandle, AddTorrentError> {
        self.add_torrent_with_options(meta, save_dir, AddTorrentOptions::default())
    }

    /// Like [`Session::add_torrent`], with per-torrent options.
    ///
    /// # Errors
    /// See [`AddTorrentError`].
    pub fn add_torrent_with_options(
        &self,
        meta: Metainfo,
        save_dir: impl AsRef<Path>,
        options: AddTorrentOptions,
    ) -> Result<TorrentHandle, AddTorrentError> {
        self.add_shared_torrent_with_options(Arc::new(meta), save_dir, options)
    }

    /// Like [`Session::add_torrent_with_options`], sharing the supplied metainfo with the
    /// torrent actor and the returned handle. Storage binding blocks the caller's thread.
    ///
    /// # Errors
    /// See [`AddTorrentError`].
    pub fn add_shared_torrent_with_options(
        &self,
        meta: Arc<Metainfo>,
        save_dir: impl AsRef<Path>,
        options: AddTorrentOptions,
    ) -> Result<TorrentHandle, AddTorrentError> {
        let bound = bind_add(&self.shared, &meta, save_dir.as_ref(), options)?;
        self.finish_add(meta, bound, save_dir.as_ref().to_path_buf())
    }

    /// Like [`Session::add_torrent`] with identical results and errors, but the blocking
    /// filesystem part runs on tokio's blocking pool, so it is safe to call from async tasks
    /// (for example once per torrent when adding many).
    ///
    /// # Errors
    /// See [`AddTorrentError`].
    pub async fn add_torrent_async(
        &self,
        meta: Metainfo,
        save_dir: impl AsRef<Path>,
    ) -> Result<TorrentHandle, AddTorrentError> {
        self.add_torrent_async_with_options(meta, save_dir, AddTorrentOptions::default())
            .await
    }

    /// Like [`Session::add_torrent_async`], with per-torrent options.
    ///
    /// # Errors
    /// See [`AddTorrentError`].
    pub async fn add_torrent_async_with_options(
        &self,
        meta: Metainfo,
        save_dir: impl AsRef<Path>,
        options: AddTorrentOptions,
    ) -> Result<TorrentHandle, AddTorrentError> {
        self.add_shared_torrent_async_with_options(Arc::new(meta), save_dir, options)
            .await
    }

    /// Like [`Session::add_shared_torrent_with_options`], with storage binding on tokio's
    /// blocking pool.
    ///
    /// # Errors
    /// See [`AddTorrentError`].
    pub async fn add_shared_torrent_async_with_options(
        &self,
        meta: Arc<Metainfo>,
        save_dir: impl AsRef<Path>,
        options: AddTorrentOptions,
    ) -> Result<TorrentHandle, AddTorrentError> {
        let save_dir = save_dir.as_ref().to_path_buf();
        let dir = save_dir.clone();
        let shared = Arc::clone(&self.shared);
        let (meta, bound) = tokio::task::spawn_blocking(move || {
            let bound = bind_add(&shared, &meta, &dir, options)?;
            Ok::<_, AddTorrentError>((meta, bound))
        })
        .await
        .map_err(|e| AddTorrentError::Output(std::io::Error::other(e)))??;
        self.finish_add(meta, bound, save_dir)
    }

    /// The non-blocking rest of an add: reserves the info hash and outputs and spawns the
    /// torrent actor.
    fn finish_add(
        &self,
        meta: Arc<Metainfo>,
        bound: BoundAdd,
        save_dir: PathBuf,
    ) -> Result<TorrentHandle, AddTorrentError> {
        let ih = meta.info_hash.wire_id();
        let BoundAdd {
            keys,
            storage,
            preallocation,
            symlinks,
        } = bound;
        let stat = stat_fn(&storage);
        let (selection, selective) = self.shared.selective(ih, Arc::clone(&storage));
        let (tx, rx) = mpsc::channel(1024);
        self.shared.register(meta.info_hash, tx.clone())?;
        if let Err(e) = self.shared.reserve_outputs(ih, &keys) {
            self.shared.unregister(&ih);
            return Err(e);
        }
        let (guard, released) = self.shared.output_guard(ih);
        let bound = torrent::Bound {
            storage,
            guard: Arc::clone(&guard),
        };
        let storage: Arc<dyn nt_storage::Storage> = Arc::new(GuardedStorage::new(selective, guard));
        let mut stats =
            TorrentStats::new(TorrentState::Checking, meta.num_pieces(), meta.total_length);
        // The actor starts held back; the queue task compares this with what it wants.
        stats.queued = true;
        let (stats_tx, stats_rx) = watch::channel(stats);
        let (meta_tx, meta_rx) = watch::channel(Some(Arc::clone(&meta)));
        let tracker_issues = torrent::spawn(
            Arc::clone(&self.shared),
            Origin::Torrent {
                meta,
                storage,
                released,
                stat,
                selection,
                bound,
                preallocation,
                symlinks,
            },
            save_dir,
            tx.clone(),
            rx,
            stats_tx,
            meta_tx,
        );
        Ok(TorrentHandle {
            info_hash: ih,
            tx,
            stats: stats_rx,
            meta: meta_rx,
            tracker_issues,
            bandwidth: Arc::clone(&self.shared.bandwidth),
            queue: self.shared.queue.clone(),
        })
    }

    /// Adds a torrent from a magnet link. The torrent starts in
    /// [`TorrentState::FetchingMetadata`]: it connects to the peers in the link (`x.pe`), to
    /// the link's trackers and to anything they and PEX hand out, and asks them for the
    /// `info` dictionary (BEP 9). Once that has been verified against the info hash the
    /// torrent continues like one added with [`Session::add_torrent`]: existing data under
    /// `save_dir` is checked, then it downloads.
    ///
    /// While the size is unknown, trackers are told `left=16384` (not zero, so we are not
    /// counted as a seed).
    ///
    /// # Errors
    /// [`AddTorrentError::Duplicate`] if the torrent is already in the session. Problems
    /// with the metadata itself (v2 torrent needing piece layers, unsafe paths, output paths
    /// that conflict with another torrent of the session) show up later as
    /// [`TorrentState::Error`].
    pub fn add_magnet(
        &self,
        magnet: Magnet,
        save_dir: impl AsRef<Path>,
    ) -> Result<TorrentHandle, AddTorrentError> {
        self.add_magnet_with_options(magnet, save_dir, AddTorrentOptions::default())
    }

    /// Like [`Session::add_magnet`], with per-torrent options.
    ///
    /// # Errors
    /// See [`AddTorrentError`].
    pub fn add_magnet_with_options(
        &self,
        magnet: Magnet,
        save_dir: impl AsRef<Path>,
        options: AddTorrentOptions,
    ) -> Result<TorrentHandle, AddTorrentError> {
        self.add_magnet_inner(magnet, save_dir.as_ref(), options, None)
    }

    /// Adds a magnet and lets the caller claim its verified output path before storage
    /// is bound. The check runs once on a blocking worker, after metadata and piece layers
    /// are available. An error puts the torrent in [`TorrentState::Error`] before payload I/O.
    ///
    /// # Errors
    /// See [`Session::add_magnet_with_options`].
    pub fn add_magnet_with_output_check(
        &self,
        magnet: Magnet,
        save_dir: impl AsRef<Path>,
        options: AddTorrentOptions,
        check: impl FnOnce(&Metainfo, &Path) -> io::Result<()> + Send + 'static,
    ) -> Result<TorrentHandle, AddTorrentError> {
        self.add_magnet_inner(magnet, save_dir.as_ref(), options, Some(Box::new(check)))
    }

    /// Reads and verifies the cached info dictionary of a magnet. Call on a blocking worker.
    /// Returns `None` for an absent, invalid or mismatched cache. Piece layers are omitted.
    #[must_use]
    pub fn cached_magnet_metainfo(&self, magnet: &Magnet) -> Option<Metainfo> {
        let dir = crate::resume::dir(self.shared.cfg.state_dir.as_deref()?);
        let hash = magnet.info_hash;
        let (info, sha1, sha256) =
            crate::resume::load_info(&dir, hash.wire_id(), self.shared.cfg.max_metadata_size)?;
        let actual = torrent::info_hash_variant(&info, sha1, sha256)?;
        if hash.v1().is_some_and(|v1| actual.v1() != Some(v1))
            || hash.v2().is_some_and(|v2| actual.v2() != Some(v2))
        {
            return None;
        }
        Metainfo::from_verified_info_buffer(&info, actual).ok()
    }

    fn add_magnet_inner(
        &self,
        magnet: Magnet,
        save_dir: &Path,
        options: AddTorrentOptions,
        output_check: Option<torrent::MagnetOutputCheck>,
    ) -> Result<TorrentHandle, AddTorrentError> {
        let ih = magnet.info_hash.wire_id();
        // Storage over no files stands in until the metadata is known.
        let placeholder = Arc::new(FileStorage::new(
            save_dir.to_path_buf(),
            StorageLayout::new(Vec::new(), 1)?,
            Arc::clone(&self.shared.files),
        ));
        let (tx, rx) = mpsc::channel(1024);
        self.shared.register(magnet.info_hash, tx.clone())?;
        let (stats_tx, stats_rx) =
            watch::channel(TorrentStats::new(TorrentState::FetchingMetadata, 0, 0));
        let (meta_tx, meta_rx) = watch::channel(None);
        let tracker_issues = torrent::spawn(
            Arc::clone(&self.shared),
            Origin::Magnet {
                magnet,
                placeholder,
                preallocation: options
                    .preallocation
                    .unwrap_or(self.shared.cfg.preallocation),
                symlinks: options.symlinks.unwrap_or(self.shared.cfg.symlinks),
                output_check,
                allowed_save_root: options.allowed_save_root,
            },
            save_dir.to_path_buf(),
            tx.clone(),
            rx,
            stats_tx,
            meta_tx,
        );
        Ok(TorrentHandle {
            info_hash: ih,
            tx,
            stats: stats_rx,
            meta: meta_rx,
            tracker_issues,
            bandwidth: Arc::clone(&self.shared.bandwidth),
            queue: self.shared.queue.clone(),
        })
    }
}

impl Shared {
    /// Restores the symlink ownership recorded in the state directory into `storage`
    /// (blocking: reads the record, stats the recorded links). Call before any link is
    /// created, removed or moved. A missing, unreadable or stale record owns nothing, and an
    /// identical link we did not create is never adopted. Callers skip it when the layout
    /// reserves no links (see [`wants_links`]).
    pub(crate) fn import_links(&self, storage: &BoundFileStorage, info_hash: Id20) {
        let Some(state) = self.cfg.state_dir.as_deref() else {
            return;
        };
        let record = crate::resume::load_links(&crate::resume::dir(state), info_hash);
        let owned = storage.import_owned_links(&record);
        if owned > 0 {
            tracing::info!(info_hash = %info_hash, owned, "restored symlink ownership");
        }
    }

    pub(crate) fn bound_storage(
        &self,
        prepared: PreparedLayout,
        preallocation: Preallocation,
    ) -> Arc<BoundFileStorage> {
        let storage = BoundFileStorage::new(prepared, Arc::clone(&self.bound))
            .with_sync_threshold(self.cfg.sync_threshold_bytes)
            .with_preallocation(preallocation);
        #[cfg(test)]
        let storage = match self.cfg.test_full_allocator {
            Some(allocate) => storage.with_test_full_allocator(allocate),
            None => storage,
        };
        Arc::new(storage)
    }
}

/// A storage ready for the torrent actor: output keys to reserve, the bound storage with its
/// symlink ownership already imported, and the resolved per-torrent modes.
struct BoundAdd {
    keys: Vec<OutputPathKey>,
    storage: Arc<BoundFileStorage>,
    preallocation: Preallocation,
    symlinks: SymlinkPolicy,
}

/// The blocking part of an add: prepares the layout (see [`prepare_add`]), binds the storage
/// and imports the torrent's recorded symlink ownership (a small read of the state
/// directory), so a later removal or move knows which links are ours. Runs on the caller's
/// thread or a blocking worker, never on a tokio worker.
fn bind_add(
    shared: &Shared,
    meta: &Metainfo,
    save_dir: &Path,
    options: AddTorrentOptions,
) -> Result<BoundAdd, AddTorrentError> {
    let preallocation = options.preallocation.unwrap_or(shared.cfg.preallocation);
    let symlinks = options.symlinks.unwrap_or(shared.cfg.symlinks);
    let prepared = prepare_add(
        meta,
        save_dir,
        options.allowed_save_root.as_deref(),
        symlinks,
    )?;
    let keys: Vec<OutputPathKey> = prepared.keys().cloned().collect();
    let storage = shared.bound_storage(prepared, preallocation);
    if wants_links(meta, symlinks) {
        shared.import_links(&storage, meta.info_hash.wire_id());
    }
    Ok(BoundAdd {
        keys,
        storage,
        preallocation,
        symlinks,
    })
}

/// The blocking part of an add: validates the metainfo, binds the save root (creating it if
/// missing) and inspects the payload paths that exist (each existing payload is opened once
/// to read its identity). Writes nothing to any payload.
fn prepare_add(
    meta: &Metainfo,
    save_dir: &Path,
    allowed_save_root: Option<&Path>,
    symlinks: SymlinkPolicy,
) -> Result<PreparedLayout, AddTorrentError> {
    if let Some(why) = crate::v2::unsupported(meta) {
        return Err(AddTorrentError::Unsupported(why));
    }
    let layout = layout_for(meta, symlinks)?;
    SaveDirectory::open_within(save_dir, allowed_save_root, true)
        .and_then(|root| layout.output_path_keys_in(&root))
        .map_err(AddTorrentError::Output)
}

/// Maps metainfo files to the storage layout: multi-file torrents live in a directory
/// named after the torrent. v2-only torrents get virtual padding up to each piece boundary.
/// BEP 47 links stay virtual unless `symlinks` is [`SymlinkPolicy::Create`].
pub(crate) fn layout_for(
    meta: &Metainfo,
    symlinks: SymlinkPolicy,
) -> Result<StorageLayout, nt_storage::LayoutError> {
    let layout = plain_layout(meta)?;
    if wants_links(meta, symlinks) {
        return layout.with_symlinks(symlinks, meta, Path::new(&meta.name));
    }
    Ok(layout)
}

/// Removes the BEP 47 symlinks recorded for a torrent that has no running handle (queued or
/// not started), like [`TorrentHandle::remove_symlinks`] does for a running one: only links
/// the record says the torrent created, and only while the path still holds that very link;
/// anything else at those paths is left alone. Then the ownership record is deleted (or
/// rewritten with the links that could not be removed). Returns how many links were removed;
/// `Ok(0)` without any disk work beyond reading the record if there is none. Runs on a
/// blocking thread. The payload is not touched.
///
/// # Errors
/// An I/O error while unlinking (the remaining links stay owned and recorded) or while
/// updating the record.
pub async fn remove_recorded_symlinks(
    state_dir: &Path,
    meta: &Metainfo,
    save_dir: &Path,
) -> io::Result<usize> {
    remove_recorded_symlinks_within(state_dir, meta, save_dir, None).await
}

/// Removes recorded links subject to the same allowed-root check as payload storage.
///
/// # Errors
/// Returns an error if the directory or link could not be opened or safely removed.
pub async fn remove_recorded_symlinks_within(
    state_dir: &Path,
    meta: &Metainfo,
    save_dir: &Path,
    allowed_save_root: Option<PathBuf>,
) -> io::Result<usize> {
    remove_recorded_symlinks_shared_within(
        state_dir,
        Arc::new(meta.clone()),
        save_dir,
        allowed_save_root,
    )
    .await
}

/// Like [`remove_recorded_symlinks_within`], sharing metainfo with the blocking worker.
///
/// # Errors
/// See [`remove_recorded_symlinks_within`].
pub async fn remove_recorded_symlinks_shared_within(
    state_dir: &Path,
    meta: Arc<Metainfo>,
    save_dir: &Path,
    allowed_save_root: Option<PathBuf>,
) -> io::Result<usize> {
    let (state_dir, save_dir) = (state_dir.to_owned(), save_dir.to_owned());
    tokio::task::spawn_blocking(move || {
        crate::torrent::links::remove_recorded(
            &state_dir,
            meta,
            &save_dir,
            allowed_save_root.as_deref(),
        )
    })
    .await
    .map_err(|e| io::Error::other(e.to_string()))?
}

/// True if the layout of `meta` reserves and creates BEP 47 links under `symlinks`: the policy
/// is `Create` and the (multi-file) torrent has at least one link entry with a usable target.
pub(crate) fn wants_links(meta: &Metainfo, symlinks: SymlinkPolicy) -> bool {
    symlinks == SymlinkPolicy::Create
        && !meta.is_single_file()
        && meta
            .files
            .iter()
            .any(|f| f.is_symlink() && f.symlink_target.is_some())
}

fn plain_layout(meta: &Metainfo) -> Result<StorageLayout, nt_storage::LayoutError> {
    if crate::v2::is_v2_only(meta) {
        return crate::v2::layout_v2(meta);
    }
    let single = meta.is_single_file();
    let files = meta
        .files
        .iter()
        .map(|f| {
            let mut path = PathBuf::new();
            if !single {
                path.push(&meta.name);
            }
            for c in &f.path {
                path.push(c);
            }
            LayoutFile::from_metainfo(path, f, f.pad)
        })
        .collect();
    StorageLayout::new(files, meta.piece_length)
}

/// Why [`TorrentHandle::set_file_priorities`] or [`TorrentHandle::set_file_priority`] failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FilePriorityError {
    /// The torrent was shut down before the change could be applied.
    #[error("the torrent has stopped")]
    Stopped,
    /// A magnet torrent has no file list before its metadata arrives.
    #[error("the torrent has no metadata yet")]
    NoMetadata,
    /// The list must have one entry per file of the torrent.
    #[error("expected {expected} file priorities")]
    BadLength {
        /// The number of files.
        expected: usize,
    },
    /// The file index is not in the torrent.
    #[error("no such file")]
    BadIndex,
    /// Moving data of a file that became wanted failed.
    #[error("storage error: {0}")]
    Storage(String),
    /// Too many changes are already waiting for the torrent (a storage move holds them back).
    #[error("too many file priority changes are waiting")]
    Busy,
}

/// The torrent was shut down before a control command could be applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TorrentStopped;

impl std::fmt::Display for TorrentStopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the torrent has stopped")
    }
}

impl std::error::Error for TorrentStopped {}

/// Handle to a running torrent.
#[derive(Debug, Clone)]
pub struct TorrentHandle {
    info_hash: Id20,
    tx: mpsc::Sender<TorrentMsg>,
    stats: watch::Receiver<TorrentStats>,
    meta: watch::Receiver<Option<Arc<Metainfo>>>,
    tracker_issues: Option<watch::Receiver<Issues>>,
    bandwidth: Arc<BandwidthHub>,
    queue: QueueHandle,
}

/// Independent, nonblocking cursors over a torrent's published observations.
///
/// The first poll reads the current value. Later polls coalesce intermediate updates
/// and return the latest unseen value, including after the sender closes.
/// Create a new observer when replacing the observed handle.
#[derive(Debug)]
pub struct TorrentObserver {
    stats: Option<watch::Receiver<TorrentStats>>,
    meta: Option<watch::Receiver<Option<Arc<Metainfo>>>>,
    tracker_issues: Option<watch::Receiver<Issues>>,
}

impl TorrentObserver {
    /// Clones the latest stats if this cursor has not observed that publication.
    pub fn poll_stats(&mut self) -> Option<TorrentStats> {
        poll_observation(&mut self.stats, TorrentStats::clone)
    }

    /// Returns newly observed metadata once it becomes available.
    pub fn poll_metainfo(&mut self) -> Option<Arc<Metainfo>> {
        let meta = poll_observation(&mut self.meta, Option::clone).flatten()?;
        self.meta = None;
        Some(meta)
    }

    /// Returns the newly observed tracker issues, including an empty list when they clear.
    /// Torrents without tracker support have no tracker observations.
    pub fn poll_tracker_issues(&mut self) -> Option<Vec<TrackerIssue>> {
        poll_observation(&mut self.tracker_issues, Issues::current)
    }
}

fn observe<T>(rx: &watch::Receiver<T>) -> watch::Receiver<T> {
    let mut rx = rx.clone();
    rx.mark_changed();
    rx
}

fn poll_observation<T, U>(
    cursor: &mut Option<watch::Receiver<T>>,
    project: impl FnOnce(&T) -> U,
) -> Option<U> {
    let rx = cursor.as_mut()?;
    let closed = match rx.has_changed() {
        Ok(false) => return None,
        Ok(true) => false,
        Err(_) => true,
    };
    let value = {
        let value = rx.borrow_and_update();
        // has_changed reports closure even if the final send was unseen.
        value.has_changed().then(|| project(&value))
    };
    if closed {
        *cursor = None;
    }
    value
}

impl TorrentHandle {
    /// Creates cursors for polling stats, metadata and tracker issues independently.
    /// The observer and [`Self::changed`] track publications independently.
    #[must_use]
    pub fn observe(&self) -> TorrentObserver {
        TorrentObserver {
            stats: Some(observe(&self.stats)),
            meta: Some(observe(&self.meta)),
            tracker_issues: self.tracker_issues.as_ref().map(observe),
        }
    }

    /// Reads the optional queue position and the auto-managed flag from the same queue view.
    /// Before registration or after retirement, returns `(None, true)`.
    #[must_use]
    pub fn queue_position_and_management(&self) -> (Option<u32>, bool) {
        self.queue
            .view(&self.info_hash)
            .map_or((None, true), |v| (v.position, v.auto_managed))
    }

    /// Current tracker rejections that require user action, deduplicated by issue key.
    /// An issue clears when the latest announce or scrape results no longer report it.
    #[must_use]
    pub fn tracker_issues(&self) -> Vec<TrackerIssue> {
        self.tracker_issues
            .as_ref()
            .map_or_else(Vec::new, |issues| issues.borrow().current())
    }

    /// The torrent's metadata, once known (immediately for [`Session::add_torrent`], after
    /// the fetch for [`Session::add_magnet`]).
    #[must_use]
    pub fn metainfo(&self) -> Option<Arc<Metainfo>> {
        self.meta.borrow().clone()
    }

    /// Waits until the metadata is known. Returns `None` if the torrent stopped first.
    pub async fn wait_metadata(&mut self) -> Option<Arc<Metainfo>> {
        self.meta
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|m| m.clone())
    }

    /// The stable 20-byte session handle: the initial magnet swarm or the metainfo's
    /// default wire hash (v1 when present, truncated v2 otherwise).
    ///
    /// For a hybrid torrent this is the v1 id (`ctx.info_hash`), so peers added through
    /// [`Self::add_peers`] are tagged with the v1 swarm first and retry in the v2 swarm.
    #[must_use]
    pub fn info_hash(&self) -> Id20 {
        self.info_hash
    }

    /// Sets this torrent's rate limits in bytes per second (`None` unlimited, `Some(0)` stops
    /// the direction). They apply on top of the session-wide limits.
    pub fn set_limits(&self, upload: Option<u64>, download: Option<u64>) {
        self.bandwidth
            .set_torrent(self.info_hash, Limits::new(upload, download));
    }

    /// Latest stats snapshot.
    #[must_use]
    pub fn stats(&self) -> TorrentStats {
        self.stats.borrow().clone()
    }

    /// Waits for the next stats update. Active torrents publish about once a second.
    /// Settled, peerless torrents publish on changes and at least every ten seconds.
    /// Returns `false` once the torrent has stopped.
    pub async fn changed(&mut self) -> bool {
        self.stats.changed().await.is_ok()
    }

    /// Waits until every wanted piece is verified and the data is flushed to disk.
    /// Completion can be reported while the torrent is [queued](TorrentStats::queued).
    /// Call [`Self::wait_active_seeding`] to also wait for a queue grant.
    /// Returns the latest snapshot if the torrent fails or stops first.
    pub async fn wait_complete(&mut self) -> TorrentStats {
        self.wait_for_stats(TorrentStats::is_durable_finished).await
    }

    /// Waits until the torrent is durably complete for its wanted files and is active
    /// for uploading, in [`TorrentState::Seeding`] or [`TorrentState::Finished`].
    /// A queue hold, user pause or storage move can delay this. Returns the latest
    /// snapshot if the torrent fails or stops first.
    pub async fn wait_active_seeding(&mut self) -> TorrentStats {
        self.wait_for_stats(TorrentStats::is_active_seeding).await
    }

    async fn wait_for_stats(&mut self, ready: impl Fn(&TorrentStats) -> bool) -> TorrentStats {
        let r = self
            .stats
            .wait_for(|s| s.state == TorrentState::Error || ready(s))
            .await
            .map(|s| s.clone());
        r.unwrap_or_else(|_| self.stats.borrow().clone())
    }

    /// Adds peer addresses to try (e.g. from the command line or a test).
    pub async fn add_peers(&self, peers: Vec<SocketAddr>) {
        let _ = self.tx.send(TorrentMsg::AddPeers(peers)).await;
    }

    /// Pauses the torrent and returns once the torrent actor applied it (idempotent).
    ///
    /// A paused torrent stays registered (its output files stay reserved and its info hash
    /// is still taken) but has no peers or web seeds, makes and accepts no connection, tells
    /// its trackers `stopped`, leaves the DHT and takes no new blocks. Pieces already
    /// verified stay verified, disk jobs already running finish, and a resume record that
    /// says "paused" is written, so a restarted session keeps the torrent paused.
    /// [`TorrentStats::state`] is [`TorrentState::Paused`] meanwhile.
    ///
    /// # Errors
    /// [`TorrentStopped`] if the torrent has already been shut down.
    pub async fn pause(&self) -> Result<(), TorrentStopped> {
        self.control(Ctl::Pause).await
    }

    /// Undoes [`pause`](Self::pause): announces `started` again, rejoins the DHT and
    /// reconnects. Returns once applied; a torrent that is not paused is left alone.
    ///
    /// # Errors
    /// [`TorrentStopped`] if the torrent has already been shut down.
    pub async fn resume(&self) -> Result<(), TorrentStopped> {
        self.control(Ctl::Resume).await
    }

    /// Re-reads and re-verifies every piece from disk (the resume record is ignored).
    ///
    /// Peers are disconnected while it runs and the state is `Checking`; pieces that no
    /// longer verify are downloaded again. Returns once the actor accepted the request (the
    /// check itself is observed through [`TorrentHandle::stats`]); afterwards the torrent
    /// returns to downloading or seeding, or stays paused if it was paused. A magnet
    /// torrent without metadata has nothing to check and ignores the call.
    ///
    /// # Errors
    /// [`TorrentStopped`] if the torrent has already been shut down.
    pub async fn recheck(&self) -> Result<(), TorrentStopped> {
        self.control(Ctl::Recheck).await
    }

    /// Announces to the trackers and asks the DHT for peers now, instead of waiting for the
    /// next scheduled announce. A tracker's own `min interval` still holds, and a paused or
    /// still-checking torrent ignores the call. Returns once the requests are queued.
    ///
    /// # Errors
    /// [`TorrentStopped`] if the torrent has already been shut down.
    pub async fn reannounce(&self) -> Result<(), TorrentStopped> {
        self.control(Ctl::Reannounce).await
    }

    /// Sets the priority of every file, indexed like the metainfo's file list (padding files
    /// included; their entries are ignored), and returns once it is in effect.
    ///
    /// A piece takes the highest priority of the files it overlaps; `Skip` pieces are not
    /// requested and do not count toward completion, so the torrent becomes
    /// [`TorrentState::Finished`] when everything else is verified. A skipped file that is
    /// not on disk is not created: the bytes it shares with a wanted file's pieces are kept in
    /// a side store (`select.rs`) and moved into the real file when it is wanted again.
    /// Wanted zero-length files are created at startup or when unskipped. Pieces already
    /// in flight when a file is skipped may still complete. The priorities are part of the
    /// resume record.
    ///
    /// # Errors
    /// [`FilePriorityError`]: no metadata yet, a wrong number of entries, or a disk error
    /// while preparing a file that became wanted.
    pub async fn set_file_priorities(
        &self,
        priorities: Vec<FilePriority>,
    ) -> Result<(), FilePriorityError> {
        self.select(torrent::Change::All(priorities)).await
    }

    /// Sets the priority of one file (index into the metainfo's file list); see
    /// [`set_file_priorities`](Self::set_file_priorities).
    ///
    /// # Errors
    /// As [`set_file_priorities`](Self::set_file_priorities); a bad index is
    /// [`FilePriorityError::BadIndex`].
    pub async fn set_file_priority(
        &self,
        file: usize,
        priority: FilePriority,
    ) -> Result<(), FilePriorityError> {
        self.select(torrent::Change::One(file, priority)).await
    }

    /// Requests pieces in ascending order (within each priority) instead of rarest first, so a
    /// file can be played while it downloads. Skipped files stay skipped. The flag is part of
    /// the resume record. See also [`set_streaming_range`](Self::set_streaming_range).
    ///
    /// # Errors
    /// [`TorrentStopped`] if the torrent has already been shut down.
    pub async fn set_sequential(&self, enabled: bool) -> Result<(), TorrentStopped> {
        self.stream(torrent::StreamCmd::Sequential(enabled))
            .await
            .map_err(|_| TorrentStopped)
    }

    /// Prioritizes a read-ahead window in file `file` (metainfo index) from `offset`
    /// (file-relative). The window size follows `playback_bytes_per_sec` and the peers' estimated
    /// fetch latency, bounded by `len`, the end of the file and 128 MiB. Its pieces get playback
    /// deadlines (the first is due now) and go to the peers predicted to deliver them fastest.
    /// A late request can have one extra copy while a second peer can still meet the deadline.
    /// Call it again with the new playhead as it moves (or on a seek): pieces that left the
    /// window return to the normal picking order and the window's deadlines restart. The window
    /// is transient (not in the resume record). Pair it with [`read_range`](Self::read_range) to
    /// get the bytes.
    ///
    /// # Errors
    /// [`StreamError`]: no metadata, bad file index, an empty or out-of-file range, or a zero
    /// rate.
    pub async fn set_streaming_range(
        &self,
        file: usize,
        offset: u64,
        len: u64,
        playback_bytes_per_sec: u64,
    ) -> Result<(), StreamError> {
        self.stream(torrent::StreamCmd::Range {
            file,
            offset,
            len,
            bytes_per_sec: playback_bytes_per_sec,
        })
        .await
    }

    /// Drops the streaming window: its pieces are picked like any other again.
    ///
    /// # Errors
    /// [`TorrentStopped`] if the torrent has already been shut down.
    pub async fn clear_streaming(&self) -> Result<(), TorrentStopped> {
        self.stream(torrent::StreamCmd::Clear)
            .await
            .map_err(|_| TorrentStopped)
    }

    /// Reads `len` bytes (at most [`crate::MAX_READ_RANGE`]) of file `file` from `offset`, waiting
    /// until every piece that covers them is verified. The read runs on the disk pool and is
    /// charged to the store buffer, so a slow consumer cannot make the torrent hold unbounded
    /// memory. Dropping the future cancels the wait (the actor forgets the request at its next
    /// tick). The call does not make the pieces arrive sooner: use
    /// [`set_streaming_range`](Self::set_streaming_range) for that.
    ///
    /// # Errors
    /// [`StreamError`]: the range is invalid, too large or in a skipped file, the torrent
    /// stopped, or the read failed.
    pub async fn read_range(
        &self,
        file: usize,
        offset: u64,
        len: u64,
    ) -> Result<bytes::Bytes, StreamError> {
        let (data_tx, data_rx) = oneshot::channel();
        self.stream(torrent::StreamCmd::Read {
            file,
            offset,
            len,
            reply: data_tx,
        })
        .await?;
        data_rx.await.map_err(|_| StreamError::Stopped)?
    }

    async fn stream(&self, cmd: torrent::StreamCmd) -> Result<(), StreamError> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(TorrentMsg::Stream(cmd, tx))
            .await
            .map_err(|_| StreamError::Stopped)?;
        rx.await.map_err(|_| StreamError::Stopped)?
    }

    async fn select(&self, change: torrent::Change) -> Result<(), FilePriorityError> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(TorrentMsg::Select(change, tx))
            .await
            .map_err(|_| FilePriorityError::Stopped)?;
        rx.await.map_err(|_| FilePriorityError::Stopped)?
    }

    /// Position in the download queue, front (0) first: every torrent that is not a seed has
    /// one, whether it runs, waits or is paused. `None` for a seed and for a torrent that
    /// has stopped.
    #[must_use]
    pub fn queue_position(&self) -> Option<usize> {
        self.queue
            .view(&self.info_hash)
            .and_then(|v| v.position)
            .map(|p| p as usize)
    }

    /// Moves the torrent one place toward the front of the download queue. Whether a
    /// torrent downloads is decided by its place among the auto-managed ones, so this can
    /// start it and hold another one back. Does nothing for a seed. Returns once applied.
    ///
    /// # Errors
    /// [`TorrentStopped`] if the torrent has already been shut down.
    pub async fn queue_up(&self) -> Result<(), TorrentStopped> {
        self.queue_move(Move::Up).await
    }

    /// Moves the torrent one place toward the back of the download queue (see
    /// [`queue_up`](Self::queue_up)).
    ///
    /// # Errors
    /// [`TorrentStopped`] if the torrent has already been shut down.
    pub async fn queue_down(&self) -> Result<(), TorrentStopped> {
        self.queue_move(Move::Down).await
    }

    /// Moves the torrent to the front of the download queue (see
    /// [`queue_up`](Self::queue_up)).
    ///
    /// # Errors
    /// [`TorrentStopped`] if the torrent has already been shut down.
    pub async fn queue_top(&self) -> Result<(), TorrentStopped> {
        self.queue_move(Move::Top).await
    }

    /// Moves the torrent to the back of the download queue (see
    /// [`queue_up`](Self::queue_up)).
    ///
    /// # Errors
    /// [`TorrentStopped`] if the torrent has already been shut down.
    pub async fn queue_bottom(&self) -> Result<(), TorrentStopped> {
        self.queue_move(Move::Bottom).await
    }

    async fn queue_move(&self, mv: Move) -> Result<(), TorrentStopped> {
        let ih = self.info_hash;
        self.queue_request(|r| QueueMsg::Move(ih, mv, r)).await
    }

    async fn queue_request(
        &self,
        make: impl FnOnce(oneshot::Sender<bool>) -> QueueMsg,
    ) -> Result<(), TorrentStopped> {
        if self.queue.request(make).await {
            Ok(())
        } else {
            Err(TorrentStopped)
        }
    }

    /// Whether the queue manages the torrent (the default). An auto-managed torrent is
    /// started and held back by the queue limits; one that is not runs whatever the limits
    /// say, uses no slot, and is only stopped by [`pause`](Self::pause) (libtorrent's
    /// semantics). A torrent paused by the user is never resumed by the queue, managed or not.
    #[must_use]
    pub fn auto_managed(&self) -> bool {
        self.queue
            .view(&self.info_hash)
            .is_none_or(|v| v.auto_managed)
    }

    /// Hands the torrent to the queue (`true`) or takes it out (`false`). Persisted with a
    /// `state_dir`.
    ///
    /// # Errors
    /// [`TorrentStopped`] if the torrent has already been shut down.
    pub async fn set_auto_managed(&self, auto_managed: bool) -> Result<(), TorrentStopped> {
        let ih = self.info_hash;
        self.queue_request(|r| QueueMsg::AutoManaged(ih, auto_managed, r))
            .await
    }

    /// This torrent's own share ratio goal: it is paused once seeding with uploaded /
    /// downloaded at or above it (a torrent found complete counts its size as downloaded).
    /// `None` follows [`SessionConfig::share_ratio_limit`]; `Some(f64::INFINITY)` means no
    /// goal. A reached goal makes the torrent not auto-managed and pauses it like
    /// [`pause`](Self::pause); [`resume`](Self::resume) overrides it until a goal changes.
    ///
    /// # Errors
    /// [`TorrentStopped`] if the torrent has already been shut down.
    pub async fn set_share_ratio_limit(&self, limit: Option<f64>) -> Result<(), TorrentStopped> {
        let ih = self.info_hash;
        self.queue_request(|r| QueueMsg::ShareRatio(ih, limit, r))
            .await
    }

    /// The own share ratio goal, see [`set_share_ratio_limit`](Self::set_share_ratio_limit).
    #[must_use]
    pub fn share_ratio_limit(&self) -> Option<f64> {
        self.queue
            .view(&self.info_hash)
            .and_then(|v| v.share_ratio_limit)
    }

    /// This torrent's own seeding time goal (time spent seeding while running, across
    /// restarts). `None` follows [`SessionConfig::seed_time_limit`]; `Some(Duration::MAX)`
    /// means no goal. Otherwise like [`set_share_ratio_limit`](Self::set_share_ratio_limit).
    ///
    /// # Errors
    /// [`TorrentStopped`] if the torrent has already been shut down.
    pub async fn set_seed_time_limit(&self, limit: Option<Duration>) -> Result<(), TorrentStopped> {
        let ih = self.info_hash;
        self.queue_request(|r| QueueMsg::SeedTime(ih, limit, r))
            .await
    }

    /// Sets both own goals in one step, see [`set_share_ratio_limit`](Self::set_share_ratio_limit)
    /// and [`set_seed_time_limit`](Self::set_seed_time_limit): the queue never sees one of
    /// them changed and the other not yet, so a limit that this call disables cannot pause the
    /// torrent in between.
    ///
    /// # Errors
    /// [`TorrentStopped`] if the torrent has already been shut down.
    pub async fn set_seeding_goals(
        &self,
        share_ratio: Option<f64>,
        seed_time: Option<Duration>,
    ) -> Result<(), TorrentStopped> {
        let ih = self.info_hash;
        self.queue_request(|r| QueueMsg::SeedingGoals(ih, share_ratio, seed_time, r))
            .await
    }

    /// The own seeding time goal, see [`set_seed_time_limit`](Self::set_seed_time_limit).
    #[must_use]
    pub fn seed_time_limit(&self) -> Option<Duration> {
        self.queue
            .view(&self.info_hash)
            .and_then(|v| v.seed_time_limit)
    }

    async fn control(&self, cmd: Ctl) -> Result<(), TorrentStopped> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(TorrentMsg::Control(cmd, tx))
            .await
            .map_err(|_| TorrentStopped)?;
        rx.await.map_err(|_| TorrentStopped)
    }

    /// Moves the torrent's files to `new_save_dir` (created if missing) and returns when it
    /// is done or has failed. See the `torrent::relocate` module for the protocol.
    ///
    /// The torrent is paused for the duration (no peers, no disk writes) and resumes
    /// afterwards unless it was paused before the call or is paused while the move runs.
    /// Files on the same filesystem are renamed, others are copied and the source removed
    /// (file by file). A torrent still fetching its metadata only changes where its files
    /// will be written. Moving to the directory the torrent already uses succeeds without
    /// touching anything.
    ///
    /// # Errors
    /// See [`MoveError`](crate::MoveError). Whatever the error, the torrent's files are
    /// either where they were, or the error says the torrent had to be left in the error
    /// state because a failed move could not be undone.
    pub async fn move_storage(&self, new_save_dir: impl AsRef<Path>) -> Result<(), MoveError> {
        self.move_storage_within(new_save_dir.as_ref(), None, false)
            .await
    }

    /// Changes the destination of a magnet before it has bound payload storage.
    ///
    /// # Errors
    /// Returns [`MoveError::BadState`] if metadata is being set up or storage is already
    /// bound. The caller can resolve the output paths and use [`Self::move_storage`].
    pub async fn move_storage_before_metadata(&self, new_save_dir: &Path) -> Result<(), MoveError> {
        self.move_storage_within(new_save_dir, None, true).await
    }

    /// Moves to a canonical directory subject to a recorded allowed root, optionally
    /// requiring that a magnet has not yet bound storage.
    ///
    /// # Errors
    /// Returns a move error if the target cannot be bound or the torrent cannot be moved.
    pub async fn move_storage_within(
        &self,
        new_save_dir: &Path,
        allowed_save_root: Option<PathBuf>,
        before_metadata: bool,
    ) -> Result<(), MoveError> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(TorrentMsg::MoveStorage {
                dir: new_save_dir.to_path_buf(),
                allowed_save_root,
                before_metadata,
                reply: tx,
            })
            .await
            .map_err(|_| MoveError::Stopped)?;
        rx.await.map_err(|_| MoveError::Stopped)?
    }

    /// Removes the BEP 47 symlinks this torrent created (an opt-in feature, see
    /// [`SessionConfig::symlinks`]) and deletes their ownership record. Only links the
    /// torrent created itself, or whose creation a restart restored from its record, are
    /// removed, and only while the path still holds that very link; anything else at those
    /// paths is left alone. Returns how many links were removed. Call it before deleting
    /// the payload: the torrent creates no more links afterwards. Torrents that never
    /// created a link return 0 (and drop a stale record).
    ///
    /// # Errors
    /// An I/O error while unlinking (the remaining links stay owned and recorded), or
    /// `BrokenPipe` if the torrent was shut down before the removal ran.
    pub async fn remove_symlinks(&self) -> std::io::Result<usize> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(TorrentMsg::RemoveSymlinks(tx))
            .await
            .map_err(|_| std::io::ErrorKind::BrokenPipe)?;
        rx.await
            .map_err(|_| std::io::Error::from(std::io::ErrorKind::BrokenPipe))?
    }

    /// Samples the requested detail tables on the torrent actor and returns them.
    ///
    /// Peers (at most [`MAX_DETAIL_PEERS`](crate::MAX_DETAIL_PEERS), fastest first; the
    /// total is in [`TorrentDetailData::peers_total`]), the trackers with the state of their
    /// last announces, and the content files with their verified bytes and priorities. Only
    /// the parts set in `include` are computed. Per-peer rates are smoothed over a few
    /// one-second ticks. A magnet torrent without metadata has no files.
    ///
    /// # Errors
    /// [`TorrentStopped`] if the torrent has already been shut down.
    pub async fn detail(
        &self,
        include: DetailInclude,
    ) -> Result<TorrentDetailData, TorrentStopped> {
        self.detail_with_file_limit(include, usize::MAX)
            .await
            .map(|(data, _)| data)
    }

    /// Samples detail with at most `max_files` file rows in metainfo order. The second
    /// result counts all files that could be listed, or is zero if files were not requested.
    ///
    /// # Errors
    /// [`TorrentStopped`] if the torrent has already been shut down.
    pub async fn detail_with_file_limit(
        &self,
        include: DetailInclude,
        max_files: usize,
    ) -> Result<(TorrentDetailData, usize), TorrentStopped> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(TorrentMsg::Detail(include, max_files, tx))
            .await
            .map_err(|_| TorrentStopped)?;
        rx.await.map_err(|_| TorrentStopped)
    }

    /// Stops the torrent: sends `stopped` to trackers, closes peers, flushes files.
    pub async fn shutdown(&self) {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(TorrentMsg::Shutdown(tx)).await.is_ok() {
            let _ = rx.await;
        }
    }
}

async fn accept_loop(listener: TcpListener, shared: Arc<Shared>) {
    loop {
        let Ok((stream, addr)) = listener.accept().await else {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            continue;
        };
        if shared.cfg.nat_simulation {
            continue;
        }
        admit(&shared, Transport::Tcp(stream), addr);
    }
}

async fn utp_accept_loop(mut accept: mpsc::Receiver<UtpStream>, shared: Arc<Shared>) {
    while let Some(stream) = accept.recv().await {
        let addr = stream.remote();
        admit(&shared, Transport::Utp(stream), addr);
    }
}

/// Admits a new incoming connection to the session budget and starts its handshake, or drops
/// it (closing the socket) when the budget is spent, the remote IP has too many handshakes in
/// flight, or descriptors ran out.
fn admit(shared: &Arc<Shared>, stream: Transport, addr: SocketAddr) {
    // A v4 peer on a dual-mode `[::]` socket shows up as `::ffff:a.b.c.d`.
    let addr = SocketAddr::new(addr.ip().to_canonical(), addr.port());
    // Cheapest check first: a filtered address costs no permit, slot or handshake.
    if shared.ip_filter.snapshot().is_blocked(addr.ip()) {
        shared.ip_filter.note_blocked(1);
        return;
    }
    let Some(permit) = shared.admission.try_conn() else {
        return;
    };
    let Some(slot) = shared.admission.begin_handshake(addr) else {
        return;
    };
    tokio::spawn(incoming(Arc::clone(shared), stream, addr, permit, slot));
}

/// Detects plaintext or MSE on a new incoming connection (either transport), reads the
/// peer's handshake and routes the connection to the torrent it names. The handshake slot is
/// held until the torrent's mailbox took the peer; the connection permit travels with it.
async fn incoming(
    shared: Arc<Shared>,
    stream: Transport,
    addr: SocketAddr,
    permit: ConnPermit,
    mut slot: HandshakeSlot,
) {
    let work = incoming_handshake(&shared, stream, addr, permit);
    tokio::select! {
        biased;
        _ = &mut slot.evicted => {}
        () = work => {}
    }
}

async fn incoming_handshake(
    shared: &Arc<Shared>,
    mut stream: Transport,
    addr: SocketAddr,
    permit: ConnPermit,
) {
    let timeout = shared.cfg.handshake_timeout;
    let policy = shared.cfg.encryption;
    // Queued workers need only the registry and its precomputed SKEY digests.
    let registry = Arc::downgrade(&shared.torrents);
    let lookup: SkeyLookup =
        Arc::new(move |digest| registry.upgrade()?.lock().ok()?.lookup_skey(digest));
    let done = tokio::time::timeout(
        timeout,
        crypt::accept(&mut stream, policy, &shared.mse, &lookup),
    )
    .await;
    if let Ok(Some(done)) = done
        && let Some(tx) = shared.torrent_sender(&done.remote.info_hash)
    {
        // A torrent that does not take the peer in time (full mailbox) loses it, instead of
        // keeping the socket and the handshake slot.
        let _ = tokio::time::timeout(
            timeout,
            tx.send(TorrentMsg::Incoming(torrent::Incoming {
                stream,
                addr,
                remote: done.remote,
                buf: done.buf,
                crypto: Box::new(done.crypto),
                permit,
            })),
        )
        .await;
    }
}

fn log_filter(report: &nt_net::ipfilter::ParseReport, ranges: usize) {
    if report.skipped > 0 {
        tracing::warn!(
            skipped = report.skipped,
            lines = report.lines,
            first_errors = ?report.first_errors,
            "IP filter: some lines were skipped"
        );
    }
    tracing::info!(ranges, "IP filter loaded");
}

/// The UDP socket of a session: the mux and the receivers of its three classes.
struct Udp {
    mux: UdpMux,
    receivers: udp::Receivers,
    local_addr: SocketAddr,
}

/// Binds the UDP socket on the TCP listener's port (any port if that one is taken). Needed for
/// uTP and for UDP trackers; without a TCP listener it takes any port.
fn bind_udp(cfg: &SessionConfig, tcp: Option<SocketAddr>) -> Option<Udp> {
    if cfg.proxy.force_proxy {
        return None;
    }
    if cfg.utp == UtpPolicy::Disabled && !cfg.enable_trackers && !cfg.enable_dht {
        return None;
    }
    let preferred = tcp
        .or(cfg.listen_addr)
        .unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], 0)));
    let fallback = SocketAddr::new(preferred.ip(), 0);
    let mut attempts = vec![preferred];
    if fallback != preferred {
        attempts.push(fallback);
    }
    for addr in attempts {
        match UdpMux::bind(addr, udp::Config::default()) {
            Ok((mux, receivers)) => {
                let local_addr = mux.local_addr();
                return Some(Udp {
                    mux,
                    receivers,
                    local_addr,
                });
            }
            Err(e) => tracing::warn!(%addr, error = %e, "cannot bind the UDP socket"),
        }
    }
    None
}

/// What one UDP socket runs: uTP, the DHT node and the UDP tracker client.
struct UdpServices {
    utp: Option<(UtpHandle, mpsc::Receiver<UtpStream>)>,
    dht: Option<(DhtHandle, tokio::task::JoinHandle<()>)>,
    tracker: Option<(nt_tracker::udp_client::UdpTrackerHandle, bool)>,
    /// The task that owns the UDP socket.
    mux: tokio::task::JoinHandle<()>,
}

fn spawn_udp_services(
    u: Udp,
    cfg: &SessionConfig,
    announce_port: &Arc<watch::Sender<u16>>,
) -> UdpServices {
    let v6 = u.local_addr.is_ipv6();
    let sender = u.mux.sender();
    let mux = tokio::spawn(async move {
        if let Err(e) = u.mux.run().await {
            tracing::warn!(error = %e, "UDP socket stopped");
        }
    });
    let utp = (cfg.utp != UtpPolicy::Disabled).then(|| {
        let ucfg = nt_utp::Config {
            send_buffer_bytes: cfg.utp_buffer_bytes,
            receive_buffer_bytes: u32::try_from(cfg.utp_buffer_bytes).unwrap_or(u32::MAX),
            max_pending_incoming_per_ip: cfg.max_half_open_per_ip.max(1),
            ..nt_utp::Config::default()
        };
        utp::spawn(
            sender.clone(),
            u.receivers.utp,
            ucfg,
            v6,
            cfg.nat_simulation,
        )
    });
    let dht = cfg.enable_dht.then(|| {
        dht::spawn(
            sender.clone(),
            u.receivers.dht,
            u.local_addr,
            cfg.dht_bootstrap.clone(),
            announce_port.subscribe(),
            cfg.state_dir.clone(),
            cfg.dht_unlimited_queries,
        )
    });
    let tracker = if cfg.enable_trackers {
        match UdpTrackerClient::spawn(sender, u.receivers.tracker, UdpTrackerConfig::default()) {
            Ok(h) => Some((h, v6)),
            Err(e) => {
                tracing::warn!(error = %e, "UDP tracker client not started");
                None
            }
        }
    } else {
        None
    };
    UdpServices {
        utp,
        dht,
        tracker,
        mux,
    }
}

/// Binds the TCP listener(s). Without a listen address there are none. An unspecified IPv4
/// address with [`SessionConfig::listen_ipv6`] also gets an IPv6 listener (`[::]`, V6ONLY) on
/// the same port; IPv6 being unavailable only costs that second listener. Any other address
/// is bound alone, as given.
async fn bind_listeners(
    cfg: &SessionConfig,
) -> io::Result<(Option<TcpListener>, Option<TcpListener>)> {
    let Some(addr) = cfg.listen_addr else {
        return Ok((None, None));
    };
    if !(cfg.listen_ipv6 && addr.is_ipv4() && addr.ip().is_unspecified()) {
        return Ok((Some(TcpListener::bind(addr).await?), None));
    }
    // With an ephemeral port the IPv4 port may be taken on IPv6: try another one a few times.
    let attempts = if addr.port() == 0 { 8 } else { 1 };
    let mut v4 = TcpListener::bind(addr).await?;
    for attempt in 1..=attempts {
        let port = v4.local_addr()?.port();
        match bind_tcp_v6(port) {
            Ok(v6) => return Ok((Some(v4), Some(v6))),
            Err(e) if e.kind() == io::ErrorKind::AddrInUse && attempt < attempts => {
                v4 = TcpListener::bind(addr).await?;
            }
            Err(e) => {
                tracing::info!(error = %e, port, "no IPv6 listener: continuing with IPv4 only");
                break;
            }
        }
    }
    Ok((Some(v4), None))
}

fn bind_tcp_v6(port: u16) -> io::Result<TcpListener> {
    let addr = SocketAddr::from((std::net::Ipv6Addr::UNSPECIFIED, port));
    let sock = socket2::Socket::new(
        socket2::Domain::IPV6,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    sock.set_only_v6(true)?;
    // As tokio does for its own listeners; not on Windows, where it would allow port theft.
    #[cfg(unix)]
    sock.set_reuse_address(true)?;
    sock.bind(&addr.into())?;
    sock.listen(1024)?;
    sock.set_nonblocking(true)?;
    TcpListener::from_std(sock.into())
}

/// The IPv6 UDP socket of a dual-stack session, on the TCP listener's port.
fn bind_udp_v6(cfg: &SessionConfig, port: u16) -> Option<Udp> {
    if cfg.utp == UtpPolicy::Disabled && !cfg.enable_trackers && !cfg.enable_dht {
        return None;
    }
    let addr = SocketAddr::from((std::net::Ipv6Addr::UNSPECIFIED, port));
    match UdpMux::bind(addr, udp::Config::default()) {
        Ok((mux, receivers)) => {
            let local_addr = mux.local_addr();
            Some(Udp {
                mux,
                receivers,
                local_addr,
            })
        }
        Err(e) => {
            tracing::info!(%addr, error = %e, "no IPv6 UDP socket: uTP and DHT are IPv4 only");
            None
        }
    }
}

/// File stats through `storage`'s own bound handles, for the resume record. Stat only: all
/// writes go through the guarded storage, so this extra `Arc` cannot outlive the guard's
/// release in a way that matters.
pub(crate) fn stat_fn(storage: &Arc<BoundFileStorage>) -> crate::resume::StatFn {
    let storage = Arc::clone(storage);
    Arc::new(move |i| storage.file_stat(i))
}

#[cfg(test)]
#[path = "session/metainfo_tests.rs"]
mod metainfo_tests;

#[cfg(test)]
#[path = "session/preallocation_tests.rs"]
mod preallocation_tests;

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::io;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use bytes::Bytes;
    use nt_core::PieceIndex;
    use nt_storage::{DiskJob, LayoutFile, Storage};

    use super::*;

    #[test]
    fn observer_consumes_initial_and_final_stats_once() {
        let stats = TorrentStats::new(TorrentState::Downloading, 1, 16);
        let (tx, rx) = watch::channel(stats.clone());
        let mut observer = TorrentObserver {
            stats: Some(observe(&rx)),
            meta: None,
            tracker_issues: None,
        };
        assert_eq!(observer.poll_stats(), Some(stats.clone()));
        assert_eq!(observer.poll_stats(), None);
        tx.send_replace(stats.clone()); // An equal publication still needs consuming.
        assert_eq!(observer.poll_stats(), Some(stats));
        tx.send_modify(|stats| stats.downloaded = 16);
        drop(tx);
        assert_eq!(observer.poll_stats().unwrap().downloaded, 16);
        assert_eq!(observer.poll_stats(), None);
        assert!(observer.stats.is_none());

        let mut observer = TorrentObserver {
            stats: Some(observe(&rx)),
            meta: None,
            tracker_issues: None,
        };
        assert_eq!(observer.poll_stats().unwrap().downloaded, 16);
        assert_eq!(observer.poll_stats(), None);
    }

    #[test]
    fn observer_reads_metadata_without_a_new_stats_publication() {
        let (_stats_tx, stats_rx) =
            watch::channel(TorrentStats::new(TorrentState::FetchingMetadata, 0, 0));
        let (meta_tx, meta_rx) = watch::channel(None);
        let mut observer = TorrentObserver {
            stats: Some(observe(&stats_rx)),
            meta: Some(observe(&meta_rx)),
            tracker_issues: None,
        };
        assert!(observer.poll_stats().is_some());
        assert!(observer.poll_metainfo().is_none());

        let meta = Metainfo::from_info_bytes(
            b"d6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:aaaaaaaaaaaaaaaaaaaae",
        )
        .unwrap();
        meta_tx.send_replace(Some(Arc::new(meta)));
        drop(meta_tx);
        assert!(observer.poll_stats().is_none());
        assert_eq!(observer.poll_metainfo().unwrap().name, "x");
        assert!(observer.poll_metainfo().is_none());
    }

    /// A storage whose write is slow, so the job is still running when the owner is gone.
    struct Slow {
        layout: StorageLayout,
        wrote: Arc<AtomicBool>,
    }

    impl Storage for Slow {
        fn layout(&self) -> &StorageLayout {
            &self.layout
        }
        fn write(&self, _: PieceIndex, _: u32, _: &[Bytes]) -> io::Result<()> {
            std::thread::sleep(Duration::from_millis(300));
            self.wrote.store(true, Ordering::SeqCst);
            Ok(())
        }
        fn read(&self, _: PieceIndex, _: u32, _: u32) -> io::Result<Bytes> {
            Ok(Bytes::new())
        }
        fn flush(&self) -> io::Result<()> {
            Ok(())
        }
    }

    // Linux's platform verifier honors SSL_CERT_FILE and SSL_CERT_DIR. Set them only
    // for a child process so other tests keep their real trust store.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn session_starts_without_system_roots() {
        const CHILD: &str = "NT_TEST_EMPTY_CA_STORE";
        if std::env::var_os(CHILD).is_none() {
            let dir = tempfile::tempdir().unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    std::thread::current().name().unwrap(),
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .env_remove("SSL_CERT_FILE")
                .env("SSL_CERT_DIR", dir.path())
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            let log = String::from_utf8_lossy(&output.stdout);
            assert_eq!(
                log.matches("using bundled Mozilla roots").count(),
                1,
                "{log}"
            );
            return;
        }

        let _logs = tracing::subscriber::set_default(tracing_subscriber::fmt().finish());
        assert!(
            reqwest::Client::builder()
                .tls_backend_rustls()
                .build()
                .unwrap_err()
                .is_builder()
        );
        let session = Session::new(SessionConfig {
            listen_addr: None,
            enable_trackers: true,
            enable_dht: false,
            enable_portmap: false,
            ..SessionConfig::default()
        })
        .await
        .unwrap();
        assert!(session.shared.webseed_fetcher().is_some());
        session.shutdown().await;
    }

    /// The fair share divisor counts downloading torrents only.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fair_share_divisor_counts_downloading_torrents_only() {
        let session = Session::new(SessionConfig {
            listen_addr: None,
            enable_trackers: false,
            enable_dht: false,
            enable_portmap: false,
            ..SessionConfig::default()
        })
        .await
        .unwrap();
        let shared = &session.shared;
        let ids = [Id20([1; 20]), Id20([2; 20]), Id20([3; 20])];
        for ih in ids {
            shared
                .register(InfoHash::V1(ih), mpsc::channel(1).0)
                .unwrap();
        }
        // A new torrent counts until its actor says otherwise.
        assert_eq!(shared.downloading_count(), 3);
        shared.set_downloading(&ids[0], false); // seeding
        shared.set_downloading(&ids[1], false); // paused
        assert_eq!(shared.downloading_count(), 1);
        shared.set_downloading(&ids[0], true);
        assert_eq!(shared.downloading_count(), 2);
        // An unknown torrent is ignored; an unregistered one stops counting.
        shared.set_downloading(&Id20([9; 20]), true);
        shared.unregister(&ids[2]);
        assert_eq!(shared.downloading_count(), 1);
    }

    /// The reservation and the registry entry outlive the owner's handle while a disk job
    /// still holds the storage, and go away right after that job.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reservation_is_held_until_the_last_disk_job_is_done() {
        let session = Session::new(SessionConfig {
            listen_addr: None,
            enable_trackers: false,
            enable_dht: false,
            enable_portmap: false,
            ..SessionConfig::default()
        })
        .await
        .unwrap();
        let shared = &session.shared;
        let root = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(
            vec![LayoutFile {
                path: PathBuf::from("f"),
                length: 16384,
                pad: false,
            }],
            16384,
        )
        .unwrap();
        let keys: Vec<OutputPathKey> = layout
            .clone()
            .output_path_keys_in(&SaveDirectory::open(root.path()).unwrap())
            .unwrap()
            .keys()
            .cloned()
            .collect();
        let (ih, other) = (Id20([1; 20]), Id20([2; 20]));
        let (tx, _rx) = mpsc::channel(1);
        shared.register(InfoHash::V1(ih), tx).unwrap();
        shared.reserve_outputs(ih, &keys).unwrap();
        let wrote = Arc::new(AtomicBool::new(false));
        let (storage, released) = shared.guard_outputs(
            ih,
            Arc::new(Slow {
                layout,
                wrote: Arc::clone(&wrote),
            }),
        );
        let (done_tx, done_rx) = oneshot::channel();
        assert!(
            shared
                .disk
                .try_submit(DiskJob::Write {
                    storage: Arc::clone(&storage),
                    piece: PieceIndex(0),
                    offset: 0,
                    blocks: vec![Bytes::from_static(b"x")],
                    permit: None,
                    on_done: Box::new(move |_| {
                        let _ = done_tx.send(());
                    }),
                })
                .is_ok()
        );
        drop(storage); // the owner stops while the write is queued or running
        assert!(matches!(
            shared.reserve_outputs(other, &keys),
            Err(AddTorrentError::PathConflict { .. })
        ));
        assert!(matches!(
            shared.register(InfoHash::V1(ih), mpsc::channel(1).0),
            Err(AddTorrentError::Duplicate)
        ));
        tokio::time::timeout(Duration::from_secs(10), released)
            .await
            .unwrap()
            .unwrap();
        assert!(wrote.load(Ordering::SeqCst), "released before the write");
        done_rx.await.unwrap();
        shared.reserve_outputs(other, &keys).unwrap();
        shared
            .register(InfoHash::V1(ih), mpsc::channel(1).0)
            .unwrap();
    }
}
