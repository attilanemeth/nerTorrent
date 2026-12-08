//! The Mainline DHT (BEP 5) in the session: one task per UDP socket (one address family).
//!
//! # Ownership
//!
//! The [`Task`] is the single owner of the sans-IO `nt_dht::driver::DhtDriver` (routing
//! table, lookups, announce schedule, 8000 B/s send budget). It consumes the mux's DHT
//! receiver, sends through the mux's `UdpSender` with `try_send` (a datagram the mux queue
//! rejects is dropped and counted: the node's transaction timeouts treat it like loss; the
//! awaitable `send` is deliberately not used, a stale DHT datagram is not worth stalling the
//! single task for, and the driver's own budget already is the rate cap) and
//! keeps **one** timer for the driver's next deadline. Everything else talks to it through
//! the [`DhtHandle`]: a bounded command channel, plus atomics for the counters. There is no
//! lock around DHT state.
//!
//! # Startup
//!
//! The driver is built the moment the task starts, with the node ID derived from the local
//! address and the nodes saved by the last run (`dht_state.rs`, optional). Torrents that
//! want to be tracked start their cold-start lookups at once. The bootstrap names are
//! resolved in the background (in parallel, 5 s each, retried
//! after 30 s doubling to 5 min while nothing resolves, e.g. when offline) and handed to the
//! driver with `set_bootstrap_nodes` as they arrive; the saved nodes are probed with their
//! known IDs and stay part of the bootstrap seeds.
//!
//! # `port` messages
//!
//! A peer's DHT port (BEP 5 `port`) goes to the driver's `add_node` (an ID-less reachability
//! probe; the driver admits at most eight per second and 256 queued, and learns the contact
//! only from a valid reply). On top of that we pass on at most [`NODES_PER_SECOND`] per
//! second and each address once.
//!
//! # BEP 42
//!
//! The node ID is first derived from the local address (useless behind NAT). When
//! the driver's external-address vote agrees on a public IP (≥ 2 distinct /16 or /48), `set_external_ip`
//! rekeys the node in place: routing table, lookups and torrents stay.
//!
//! # Persistence
//!
//! With a state directory, `good_nodes()` is written to `dht.dat` on [`DhtHandle::save`]
//! (session shutdown) and every [`SAVE_EVERY`], so a crash keeps a recent table.

use nt_net::binding::Binding;

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use nt_core::{Id20, InfoHash};
use nt_dht::driver::{DhtDriver, DriverConfig, Out};
use nt_dht::{Config as DhtConfig, Dht, DhtLimits, IncomingError, NodeId, QueryRates};
use nt_net::udp::{Class, Datagram, Receiver, UdpSender};
use tokio::sync::{mpsc, oneshot, watch};
use tracing::{debug, trace, warn};

use crate::addr::is_public;
use crate::dht_state;
use crate::torrent::TorrentMsg;
use crate::util::random_u64;

/// Commands waiting for the task. Track/untrack are rare (per torrent); `Node` and `Refresh`
/// are dropped when it is full.
const CMD_QUEUE: usize = 256;
/// Datagrams handled per loop turn before the driver is polled.
const INPUT_BATCH: usize = 64;
/// Resolution of one bootstrap name gives up after this long.
const RESOLVE_TIMEOUT: Duration = Duration::from_secs(5);
/// Addresses kept per bootstrap name.
const MAX_ADDRS_PER_NAME: usize = 8;
const RESOLVE_RETRY_START: Duration = Duration::from_secs(30);
const RESOLVE_RETRY_MAX: Duration = Duration::from_secs(300);
/// Peer-announced DHT nodes passed to the driver per second.
const NODES_PER_SECOND: u32 = 4;
/// Saved nodes that also serve as bootstrap seeds (all of them are probed).
const SAVED_SEEDS: usize = 16;
/// Addresses remembered as already offered to the driver.
const MAX_OFFERED: usize = 2048;
/// How often the routing table is written to the state directory.
const SAVE_EVERY: Duration = Duration::from_secs(15 * 60);
/// Routing-table counts are refreshed at most this often.
const COUNTS_EVERY: Duration = Duration::from_millis(100);
/// Rough per-entry memory ESTIMATE (contact plus routing bookkeeping); not measured.
const ROUTING_ENTRY_ESTIMATE_BYTES: u64 = 64;
const FAR: Duration = Duration::from_secs(3600);
const MIN_TIMER_GAP: Duration = Duration::from_micros(500);
/// Client version sent in KRPC `v` (`NT`, major, minor).
const VERSION: [u8; 4] = [b'N', b'T', 0, 1];

/// The routers a node starts from when `SessionConfig::dht_bootstrap` is left alone.
pub const DEFAULT_BOOTSTRAP: [&str; 4] = [
    "router.bittorrent.com:6881",
    "dht.transmissionbt.com:6881",
    "router.utorrent.com:6881",
    "dht.libtorrent.org:25401",
];

/// A snapshot of the DHT task's counters ([`crate::Session::dht_stats`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DhtStats {
    /// Swarm IDs registered with the task (private torrents never are).
    pub tracked: usize,
    /// Routing-table entries that answered recently (refreshed every 100 ms while there is traffic).
    pub nodes_good: usize,
    /// Routing-table entries that are stale, unverified or once failed.
    pub nodes_questionable: usize,
    /// Datagrams received from the mux.
    pub received: u64,
    /// Datagrams the node rejected as malformed or unanswerable.
    pub malformed: u64,
    /// Datagrams handed to the mux.
    pub sent: u64,
    /// Datagrams the mux's send queue rejected.
    pub send_dropped: u64,
    /// Peers delivered to torrents.
    pub peers_delivered: u64,
    /// Peers dropped because a torrent's mailbox was full.
    pub peers_dropped: u64,
    /// Finished lookups (including their announce writes).
    pub lookups_done: u64,
    /// Peer `port` messages that named a usable address.
    pub port_nodes: u64,
    /// Of them, the ones the driver queued a reachability probe for.
    pub probes_queued: u64,
    /// Nodes read from the state file at startup.
    pub saved_nodes_loaded: usize,
    /// External-address reports counted toward BEP 42.
    pub external_reports: u64,
    /// Times the node ID was changed to a BEP 42 one.
    pub id_rekeys: u64,
    /// The current node ID.
    pub node_id: [u8; 20],
    /// The external address the DHT last reported (an unverified hint).
    pub external_addr: Option<SocketAddr>,
}

#[derive(Debug, Default)]
struct Counters {
    tracked: AtomicUsize,
    nodes_good: AtomicUsize,
    nodes_questionable: AtomicUsize,
    received: AtomicU64,
    malformed: AtomicU64,
    sent: AtomicU64,
    send_dropped: AtomicU64,
    peers_delivered: AtomicU64,
    peers_dropped: AtomicU64,
    lookups_done: AtomicU64,
    port_nodes: AtomicU64,
    probes_queued: AtomicU64,
    saved_nodes_loaded: AtomicUsize,
    external_reports: AtomicU64,
    id_rekeys: AtomicU64,
    node_id: Mutex<[u8; 20]>,
    external: Mutex<Option<SocketAddr>>,
}

#[derive(Debug)]
pub(crate) enum Cmd {
    Track(Id20, mpsc::Sender<TorrentMsg>),
    Untrack(Id20),
    Refresh(InfoHash),
    Node(SocketAddr),
    /// Write the routing table to the state directory, then signal.
    Save(oneshot::Sender<()>),
}

/// How torrents and peer tasks reach the DHT task.
#[derive(Debug, Clone)]
pub(crate) struct DhtHandle {
    cmds: mpsc::Sender<Cmd>,
    counters: Arc<Counters>,
    udp_port: u16,
    v6: bool,
    order: Arc<Mutex<Order>>,
}

/// The latest track/untrack request per swarm id that did not fit into the command queue.
///
/// Requests for one swarm id coalesce here (the newest wins) and one flusher task per handle
/// sends them as the queue drains, so a stale `Track` can never overtake a newer `Untrack`
/// and the number of waiting tasks and entries stays bounded. An id has an entry only while
/// its request is waiting.
#[derive(Debug, Default)]
struct Order {
    pending: HashMap<Id20, Desired>,
    flusher: bool,
}

#[derive(Debug)]
enum Desired {
    Track(mpsc::Sender<TorrentMsg>),
    Untrack,
}

impl DhtHandle {
    #[cfg(test)]
    pub(crate) fn test_channel() -> (Self, mpsc::Receiver<Cmd>) {
        let (cmds, rx) = mpsc::channel(16);
        (
            Self {
                cmds,
                counters: Arc::default(),
                udp_port: 6881,
                v6: false,
                order: Arc::default(),
            },
            rx,
        )
    }

    /// Whether this node runs on an IPv6 socket (BEP 32).
    pub(crate) const fn is_v6(&self) -> bool {
        self.v6
    }

    /// The UDP port peers should be told in `port` messages.
    pub(crate) fn udp_port(&self) -> u16 {
        self.udp_port
    }

    /// Looks up and announces each swarm in `info_hash`; found peers arrive at `events` as
    /// [`TorrentMsg::DhtPeers`].
    pub(crate) fn track(&self, info_hash: InfoHash, events: mpsc::Sender<TorrentMsg>) {
        for (_, id) in info_hash.swarm_ids() {
            self.reliable(id, Desired::Track(events.clone()));
        }
    }

    /// Stops looking up and announcing `info_hash`.
    pub(crate) fn untrack(&self, info_hash: InfoHash) {
        for (_, id) in info_hash.swarm_ids() {
            self.reliable(id, Desired::Untrack);
        }
    }

    /// Asks for an early lookup (the driver allows one per minute and hash).
    pub(crate) fn refresh(&self, info_hash: InfoHash) {
        let _ = self.cmds.try_send(Cmd::Refresh(info_hash));
    }

    /// A peer told us its DHT port (BEP 5 `port`).
    pub(crate) fn node(&self, addr: SocketAddr) {
        let _ = self.cmds.try_send(Cmd::Node(addr));
    }

    /// Writes the routing table to the state directory and waits for it (no-op without one).
    pub(crate) async fn save(&self) {
        let (tx, rx) = oneshot::channel();
        if self.cmds.send(Cmd::Save(tx)).await.is_ok() {
            let _ = tokio::time::timeout(Duration::from_secs(5), rx).await;
        }
    }

    /// Estimate: routing nodes times a fixed per-node size, not a measurement of the table.
    pub(crate) fn table_bytes(&self) -> u64 {
        let primary = self.counters.nodes_good.load(Ordering::Relaxed)
            + self.counters.nodes_questionable.load(Ordering::Relaxed);
        primary as u64 * ROUTING_ENTRY_ESTIMATE_BYTES
    }

    pub(crate) fn stats(&self) -> DhtStats {
        let c = &self.counters;
        DhtStats {
            tracked: c.tracked.load(Ordering::Relaxed),
            nodes_good: c.nodes_good.load(Ordering::Relaxed),
            nodes_questionable: c.nodes_questionable.load(Ordering::Relaxed),
            received: c.received.load(Ordering::Relaxed),
            malformed: c.malformed.load(Ordering::Relaxed),
            sent: c.sent.load(Ordering::Relaxed),
            send_dropped: c.send_dropped.load(Ordering::Relaxed),
            peers_delivered: c.peers_delivered.load(Ordering::Relaxed),
            peers_dropped: c.peers_dropped.load(Ordering::Relaxed),
            lookups_done: c.lookups_done.load(Ordering::Relaxed),
            port_nodes: c.port_nodes.load(Ordering::Relaxed),
            probes_queued: c.probes_queued.load(Ordering::Relaxed),
            saved_nodes_loaded: c.saved_nodes_loaded.load(Ordering::Relaxed),
            external_reports: c.external_reports.load(Ordering::Relaxed),
            id_rekeys: c.id_rekeys.load(Ordering::Relaxed),
            node_id: c.node_id.lock().map(|g| *g).unwrap_or_default(),
            external_addr: c.external.lock().ok().and_then(|g| *g),
        }
    }

    /// Sends a track/untrack request that must not be lost. While an older request for the
    /// same swarm id still waits for queue room, the new one replaces it in `pending`;
    /// otherwise it is queued directly. At most one flusher task per handle (so bounded by
    /// one, not by the number of calls) moves waiting requests into the queue, and the lock
    /// is never held across an await.
    fn reliable(&self, id: Id20, want: Desired) {
        let Ok(mut order) = self.order.lock() else {
            return;
        };
        if !order.pending.contains_key(&id) {
            let cmd = match &want {
                Desired::Track(events) => Cmd::Track(id, events.clone()),
                Desired::Untrack => Cmd::Untrack(id),
            };
            match self.cmds.try_send(cmd) {
                Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => return,
                Err(mpsc::error::TrySendError::Full(_)) => {}
            }
        }
        order.pending.insert(id, want);
        if !order.flusher {
            order.flusher = true;
            let tx = self.cmds.clone();
            let shared = Arc::clone(&self.order);
            tokio::spawn(flush(tx, shared));
        }
    }
}

/// Moves waiting requests into the command queue as room appears.
async fn flush(tx: mpsc::Sender<Cmd>, shared: Arc<Mutex<Order>>) {
    loop {
        let permit = tx.reserve().await;
        let Ok(mut order) = shared.lock() else {
            return;
        };
        let Ok(permit) = permit else {
            order.pending.clear();
            order.flusher = false;
            return;
        };
        let Some(id) = order.pending.keys().next().copied() else {
            order.flusher = false;
            return;
        };
        if let Some(want) = order.pending.remove(&id) {
            permit.send(match want {
                Desired::Track(events) => Cmd::Track(id, events),
                Desired::Untrack => Cmd::Untrack(id),
            });
        }
    }
}

/// Starts the DHT task for one UDP socket.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn(
    sender: UdpSender,
    receiver: Receiver,
    local: SocketAddr,
    bootstrap: Vec<String>,
    binding: Option<Binding>,
    announce_port: watch::Receiver<u16>,
    state_dir: Option<PathBuf>,
    unlimited_queries: bool,
) -> (DhtHandle, tokio::task::JoinHandle<()>) {
    let (cmds_tx, cmds_rx) = mpsc::channel(CMD_QUEUE);
    let counters = Arc::new(Counters::default());
    let handle_counters = Arc::clone(&counters);
    let v6 = local.is_ipv6();
    let id_ip = if local.ip().is_unspecified() {
        if v6 {
            IpAddr::from(std::net::Ipv6Addr::LOCALHOST)
        } else {
            IpAddr::from(std::net::Ipv4Addr::LOCALHOST)
        }
    } else {
        local.ip()
    };
    let driver = build_driver(id_ip, unlimited_queries);
    if let Ok(mut g) = counters.node_id.lock() {
        *g = driver.id().0;
    }
    let task = Task::new(driver, v6, counters, announce_port, state_dir);
    let task = tokio::spawn(task.run(cmds_rx, sender, receiver, bootstrap, binding));
    let handle = DhtHandle {
        cmds: cmds_tx,
        counters: handle_counters,
        udp_port: local.port(),
        v6: local.is_ipv6(),
        order: Arc::default(),
    };
    (handle, task)
}

/// Reads the state file; every failure is logged and means "no saved nodes".
fn load_saved(dir: &std::path::Path, v6: bool) -> Vec<(NodeId, SocketAddr)> {
    match dht_state::load(dir, v6) {
        Ok(Some(nodes)) => {
            debug!(count = nodes.len(), "loaded saved DHT nodes");
            nodes
        }
        Ok(None) => Vec::new(),
        Err(e) => {
            warn!(path = %dht_state::path(dir, v6).display(), error = %e, "ignoring DHT state file");
            Vec::new()
        }
    }
}

/// A fresh node with an ID derived from `id_ip`; the saved nodes are its first bootstrap
/// seeds and are all probed (with their IDs) once the driver is polled.
fn build_driver(id_ip: IpAddr, unlimited_queries: bool) -> DhtDriver {
    let now = Instant::now();
    let mut limits = DhtLimits::default();
    if unlimited_queries {
        limits.query_rates = QueryRates {
            per_source_per_second: 1_000_000,
            per_source_burst: 1_000_000,
            total_per_second: 1_000_000,
            total_burst: 1_000_000,
            ..QueryRates::default()
        };
    }
    let dht = Dht::new_with_limits(
        id_ip,
        rand::random::<[u8; 32]>(),
        now,
        DhtConfig {
            version: Some(VERSION),
            ..DhtConfig::default()
        },
        limits,
    );
    let cfg = DriverConfig {
        jitter_seed: random_u64(),
        ..DriverConfig::default()
    };
    DhtDriver::new(dht, cfg)
}

struct Task {
    v6: bool,
    counters: Arc<Counters>,
    /// The port announced to the DHT; follows port mapping.
    port: watch::Receiver<u16>,
    driver: DhtDriver,
    /// The node ID already follows an agreed external address.
    rekeyed: bool,
    tracked: HashMap<Id20, mpsc::Sender<TorrentMsg>>,
    /// Resolved bootstrap routers.
    routers: Vec<SocketAddr>,
    saved: Vec<(NodeId, SocketAddr)>,
    state_dir: Option<PathBuf>,
    /// Addresses already offered to the driver (from `port` messages).
    offered: HashSet<SocketAddr>,
    offer_window: Instant,
    offer_count: u32,
    counts_at: Instant,
    /// Input arrived since the counts were last published: refresh them at the next deadline.
    counts_stale: bool,
}

impl Task {
    fn new(
        driver: DhtDriver,
        v6: bool,
        counters: Arc<Counters>,
        port: watch::Receiver<u16>,
        state_dir: Option<PathBuf>,
    ) -> Self {
        Self {
            v6,
            counters,
            port,
            driver,
            rekeyed: false,
            tracked: HashMap::new(),
            routers: Vec::new(),
            saved: Vec::new(),
            state_dir,
            offered: HashSet::new(),
            offer_window: Instant::now(),
            offer_count: 0,
            counts_at: Instant::now(),
            counts_stale: false,
        }
    }

    async fn run(
        mut self,
        mut cmds: mpsc::Receiver<Cmd>,
        sender: UdpSender,
        mut rx: Receiver,
        bootstrap: Vec<String>,
        binding: Option<Binding>,
    ) {
        let (res_tx, mut res_rx) = mpsc::channel::<Vec<SocketAddr>>(1);
        // The resolver future is owned by this task, so retiring a socket generation also
        // drops its pending DNS exchanges.
        let resolve = resolve(bootstrap, self.v6, res_tx, binding);
        tokio::pin!(resolve);
        let mut resolve_running = true;
        let mut resolving = true;
        let mut rx_open = true;
        let mut port_open = true;
        let mut next_save = Instant::now() + SAVE_EVERY;
        self.load_saved().await;
        self.pump(&sender);
        loop {
            let now = Instant::now();
            let mut wake = self
                .driver
                .next_deadline()
                .map_or(now + FAR, |d| d.max(now + MIN_TIMER_GAP));
            if self.counts_stale {
                wake = wake.min((self.counts_at + COUNTS_EVERY).max(now + MIN_TIMER_GAP));
            }
            tokio::select! {
                () = &mut resolve, if resolve_running => resolve_running = false,
                r = res_rx.recv(), if resolving => {
                    resolving = false;
                    self.routers = r.unwrap_or_default();
                    self.set_bootstrap();
                    self.pump(&sender);
                }
                dg = rx.recv(), if rx_open => match dg {
                    Some(dg) => {
                        self.on_datagram(&sender, &dg);
                        for _ in 1..INPUT_BATCH {
                            let Ok(dg) = rx.try_recv() else { break };
                            self.on_datagram(&sender, &dg);
                        }
                        self.pump(&sender);
                    }
                    None => rx_open = false,
                },
                cmd = cmds.recv() => match cmd {
                    Some(cmd) => {
                        self.on_cmd(cmd);
                        for _ in 1..INPUT_BATCH {
                            let Ok(cmd) = cmds.try_recv() else { break };
                            self.on_cmd(cmd);
                        }
                        self.pump(&sender);
                    }
                    // Every handle is gone: the session was dropped.
                    None => return,
                },
                r = self.port.changed(), if port_open => {
                    if r.is_err() {
                        port_open = false;
                    } else {
                        self.on_port_change();
                        self.pump(&sender);
                    }
                }
                () = tokio::time::sleep_until(tokio::time::Instant::from_std(next_save)),
                    if self.state_dir.is_some() => {
                    next_save = Instant::now() + SAVE_EVERY;
                    self.save(None);
                }
                () = tokio::time::sleep_until(tokio::time::Instant::from_std(wake)) => self.pump(&sender),
            }
        }
    }

    /// Loads the state file on a blocking thread (never blocks a worker) and probes the
    /// saved nodes (with their IDs); they are also the first bootstrap seeds.
    async fn load_saved(&mut self) {
        let Some(dir) = self.state_dir.clone() else {
            return;
        };
        let v6 = self.v6;
        let saved = tokio::task::spawn_blocking(move || load_saved(&dir, v6))
            .await
            .unwrap_or_default();
        let now = Instant::now();
        self.saved = saved
            .into_iter()
            .filter(|(_, a)| a.is_ipv6() == v6)
            .collect();
        self.counters
            .saved_nodes_loaded
            .store(self.saved.len(), Ordering::Relaxed);
        for (id, addr) in &self.saved {
            self.driver.add_node(*addr, Some(*id), now);
        }
        let seeds: Vec<SocketAddr> = self
            .saved
            .iter()
            .take(SAVED_SEEDS)
            .map(|(_, a)| *a)
            .collect();
        self.driver.set_bootstrap_nodes(seeds, now);
    }

    /// Hands the driver the routers plus the saved seeds.
    fn set_bootstrap(&mut self) {
        let mut seeds = self.routers.clone();
        seeds.extend(self.saved.iter().take(SAVED_SEEDS).map(|(_, a)| *a));
        self.driver.set_bootstrap_nodes(seeds, Instant::now());
    }

    fn publish_id(&self) {
        if let Ok(mut g) = self.counters.node_id.lock() {
            *g = self.driver.id().0;
        }
    }

    /// Writes the good nodes to the state directory on a blocking thread; `done` is
    /// signalled afterwards.
    fn save(&self, done: Option<oneshot::Sender<()>>) {
        let Some(dir) = self.state_dir.clone() else {
            if let Some(d) = done {
                let _ = d.send(());
            }
            return;
        };
        let nodes = self.driver.good_nodes(Instant::now());
        let v6 = self.v6;
        tokio::spawn(async move {
            let n = nodes.len();
            match tokio::task::spawn_blocking(move || dht_state::save(&dir, v6, &nodes)).await {
                Ok(Ok(())) => debug!(nodes = n, "saved DHT state"),
                Ok(Err(e)) => warn!(error = %e, "cannot save DHT state"),
                Err(_) => {}
            }
            if let Some(d) = done {
                let _ = d.send(());
            }
        });
    }

    fn on_cmd(&mut self, cmd: Cmd) {
        match cmd {
            Cmd::Track(ih, events) => {
                let now = Instant::now();
                let port = Some(*self.port.borrow());
                self.tracked.insert(ih, events);
                if !self.driver.track(NodeId(ih.0), port, now) {
                    debug!(info_hash = %ih, "DHT tracking capacity reached");
                }
            }
            Cmd::Untrack(ih) => {
                self.tracked.remove(&ih);
                self.driver.untrack(NodeId(ih.0));
            }
            Cmd::Refresh(info_hash) => {
                let now = Instant::now();
                for (_, ih) in info_hash.swarm_ids() {
                    self.driver.refresh(NodeId(ih.0), now);
                }
            }
            Cmd::Node(addr) => self.on_node(addr),
            Cmd::Save(done) => self.save(Some(done)),
        }
        self.counters
            .tracked
            .store(self.tracked.len(), Ordering::Relaxed);
    }

    fn on_port_change(&mut self) {
        let port = Some(*self.port.borrow_and_update());
        for ih in self.tracked.keys() {
            self.driver.set_port(NodeId(ih.0), port);
        }
    }

    /// A peer's DHT address: offered to the driver as an ID-less candidate.
    fn on_node(&mut self, addr: SocketAddr) {
        let addr = SocketAddr::new(addr.ip().to_canonical(), addr.port());
        if addr.port() == 0
            || addr.ip().is_unspecified()
            || addr.ip().is_multicast()
            || addr.is_ipv6() != self.v6
            || self.offered.contains(&addr)
        {
            return;
        }
        // Rate limit first: an address that is skipped now may be offered again later.
        let now = Instant::now();
        if now.duration_since(self.offer_window) >= Duration::from_secs(1) {
            self.offer_window = now;
            self.offer_count = 0;
        }
        if self.offer_count >= NODES_PER_SECOND {
            return;
        }
        self.offer_count += 1;
        if self.offered.len() >= MAX_OFFERED {
            self.offered.clear();
        }
        self.offered.insert(addr);
        self.counters.port_nodes.fetch_add(1, Ordering::Relaxed);
        if self.driver.add_node(addr, None, now) {
            self.counters.probes_queued.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn on_datagram(&mut self, sender: &UdpSender, dg: &Datagram) {
        self.counters.received.fetch_add(1, Ordering::Relaxed);
        let now = Instant::now();
        let mut result = self.driver.handle(&dg.payload, dg.source, now);
        if matches!(result, Err(IncomingError::Backpressure)) {
            // Drain the node's queues, then try the same datagram once more.
            self.pump(sender);
            result = self.driver.handle(&dg.payload, dg.source, now);
        }
        if let Err(e) = result {
            trace!(from = %dg.source, error = %e, "DHT datagram rejected");
            self.counters.malformed.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Advances the driver and hands its output to the mux and the torrents.
    fn pump(&mut self, sender: &UdpSender) {
        let now = Instant::now();
        // The driver votes on our external IP (≥ 2 reporters from distinct /16 or /48).
        let (outs, voted_ip) = self.driver.poll_with_external_address_vote(now);
        let mut external = None;
        for out in outs {
            match out {
                Out::Send { to, bytes } => {
                    self.send(sender, to, bytes);
                }
                Out::Peers { info_hash, peers } => {
                    let n = peers.len() as u64;
                    let swarm_id = Id20(info_hash.0);
                    let Some(tx) = self.tracked.get(&swarm_id) else {
                        continue;
                    };
                    if tx.try_send(TorrentMsg::DhtPeers(swarm_id, peers)).is_ok() {
                        self.counters
                            .peers_delivered
                            .fetch_add(n, Ordering::Relaxed);
                    } else {
                        self.counters.peers_dropped.fetch_add(n, Ordering::Relaxed);
                    }
                }
                Out::ExternalAddress(addr) => external = Some(addr),
                Out::LookupDone { .. } => {
                    self.counters.lookups_done.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        if let Some(addr) = external {
            self.on_external(addr);
        }
        if let Some(ip) = voted_ip {
            self.on_voted_ip(ip, now);
        }
        if now.duration_since(self.counts_at) >= COUNTS_EVERY {
            self.counts_at = now;
            self.counts_stale = false;
            let c = self.driver.node_counts(now);
            self.counters.nodes_good.store(c.good, Ordering::Relaxed);
            self.counters
                .nodes_questionable
                .store(c.questionable, Ordering::Relaxed);
        } else {
            self.counts_stale = true;
        }
    }

    /// An external address report (stats only; the driver does the voting).
    fn on_external(&mut self, addr: SocketAddr) {
        debug!(%addr, "DHT external address");
        if let Ok(mut g) = self.counters.external.lock() {
            *g = Some(addr);
        }
        self.counters
            .external_reports
            .fetch_add(1, Ordering::Relaxed);
    }

    /// The driver's agreed external IP: rekey the node in place once (BEP 42).
    fn on_voted_ip(&mut self, ip: IpAddr, now: Instant) {
        let ip = ip.to_canonical();
        if self.rekeyed || !is_public(ip) || ip.is_ipv6() != self.v6 {
            return;
        }
        if self.driver.set_external_ip(ip, now) {
            self.rekeyed = true;
            self.counters.id_rekeys.fetch_add(1, Ordering::Relaxed);
            self.publish_id();
        }
    }

    fn send(&self, sender: &UdpSender, to: SocketAddr, bytes: Vec<u8>) -> bool {
        match sender.try_send(Class::Dht, to, Bytes::from(bytes)) {
            Ok(()) => {
                self.counters.sent.fetch_add(1, Ordering::Relaxed);
                true
            }
            Err(_) => {
                self.counters.send_dropped.fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }
}

async fn resolve_bootstrap(
    name: &str,
    binding: Option<&Binding>,
) -> std::io::Result<Vec<SocketAddr>> {
    if let Ok(addr) = name.parse::<SocketAddr>() {
        return Ok(vec![addr]);
    }
    let Some(binding) = binding else {
        return Ok(tokio::net::lookup_host(name).await?.collect());
    };
    let (host, port) = name
        .rsplit_once(':')
        .and_then(|(host, port)| Some((host, port.parse().ok()?)))
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "invalid bootstrap address",
            )
        })?;
    Ok(binding
        .lookup(host)
        .await?
        .into_iter()
        .map(|ip| SocketAddr::new(ip, port))
        .collect())
}

/// Resolves the bootstrap names (all in parallel) and sends the addresses of the socket's
/// family once there is at least one, or at once when there are no names.
async fn resolve(
    names: Vec<String>,
    v6: bool,
    tx: mpsc::Sender<Vec<SocketAddr>>,
    binding: Option<Binding>,
) {
    let mut delay = RESOLVE_RETRY_START;
    loop {
        let mut set = tokio::task::JoinSet::new();
        for name in names.clone() {
            let binding = binding.clone();
            set.spawn(async move {
                match tokio::time::timeout(
                    RESOLVE_TIMEOUT,
                    resolve_bootstrap(&name, binding.as_ref()),
                )
                .await
                {
                    Ok(Ok(addrs)) => addrs,
                    Ok(Err(e)) => {
                        debug!(%name, error = %e, "cannot resolve DHT bootstrap name");
                        Vec::new()
                    }
                    Err(_) => {
                        debug!(%name, "DHT bootstrap name resolution timed out");
                        Vec::new()
                    }
                }
            });
        }
        let mut addrs: Vec<SocketAddr> = Vec::new();
        while let Some(r) = set.join_next().await {
            let mut n = 0;
            for a in r.unwrap_or_default() {
                let a = SocketAddr::new(a.ip().to_canonical(), a.port());
                if a.is_ipv6() == v6 && !addrs.contains(&a) && n < MAX_ADDRS_PER_NAME {
                    addrs.push(a);
                    n += 1;
                }
            }
        }
        if !addrs.is_empty() || names.is_empty() {
            let _ = tx.send(addrs).await;
            return;
        }
        tokio::select! {
            () = tokio::time::sleep(delay) => {}
            // The task is gone (session dropped): stop retrying.
            () = tx.closed() => return,
        }
        delay = (delay * 2).min(RESOLVE_RETRY_MAX);
    }
}

#[cfg(test)]
mod persistence_tests {
    use std::{fs, path::Path};

    use nt_dht::krpc::{self, Body, Message, Query, Response};
    use nt_net::udp::{Config, UdpMux};

    use super::*;

    async fn assert_startup_save(
        seed: impl FnOnce(&Path) + Send + 'static,
        expected_loaded: usize,
    ) {
        let dir = tokio::task::spawn_blocking(move || {
            let dir = tempfile::tempdir().expect("create DHT state directory");
            seed(dir.path());
            dir
        })
        .await
        .expect("seed DHT state");

        // Keep the mux alive without running it, so no probe can receive a reply.
        let (mux, receivers) = UdpMux::bind(([127, 0, 0, 1], 0).into(), Config::default())
            .expect("bind loopback UDP mux");
        let local = mux.local_addr();
        let (_port, announce_port) = watch::channel(local.port());
        let (dht, task) = spawn(
            mux.sender(),
            receivers.dht,
            local,
            Vec::new(),
            None,
            announce_port,
            Some(dir.path().to_path_buf()),
            false,
        );

        // On the current-thread runtime the task cannot run until we yield.
        let (done, saved) = oneshot::channel();
        dht.cmds
            .try_send(Cmd::Save(done))
            .expect("queue shutdown save");
        saved.await.expect("shutdown save completed");
        assert_eq!(dht.stats().saved_nodes_loaded, expected_loaded);

        tokio::task::spawn_blocking(move || {
            // Save acknowledges write failures too, so require a readable replacement.
            let snapshot = dht_state::load(dir.path(), false).expect("decode shutdown snapshot");
            assert_eq!(snapshot, Some(Vec::new()));
            let entries = fs::read_dir(dir.path())
                .expect("list DHT state directory")
                .map(|entry| entry.map(|entry| entry.file_name()))
                .collect::<Result<Vec<_>, _>>()
                .expect("read DHT state directory entries");
            assert_eq!(entries, [dht_state::FILE_NAME]);
        })
        .await
        .expect("check shutdown snapshot");

        drop(dht);
        task.await.expect("join DHT task");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn immediate_save_waits_for_startup_load_and_excludes_unverified_contact() {
        assert_startup_save(
            |dir| {
                let contact = (NodeId([7; 20]), ([127, 0, 0, 1], 6881).into());
                dht_state::save(dir, false, &[contact]).expect("write saved DHT contact");
            },
            1,
        )
        .await;
    }

    #[tokio::test]
    async fn save_persists_a_contact_verified_by_its_ping_reply() {
        let dir = tokio::task::spawn_blocking(tempfile::tempdir)
            .await
            .expect("join DHT state directory creation")
            .expect("create DHT state directory");
        let now = Instant::now();
        let local: SocketAddr = ([127, 0, 0, 1], 6881).into();
        let driver = DhtDriver::new(
            Dht::new(local.ip(), [0; 32], now, DhtConfig::default()),
            DriverConfig::default(),
        );
        let (_port, announce_port) = watch::channel(local.port());
        let mut task = Task::new(
            driver,
            false,
            Arc::default(),
            announce_port,
            Some(dir.path().to_path_buf()),
        );
        let id = NodeId([7; 20]);
        let addr = ([127, 0, 0, 2], 6882).into();
        assert!(task.driver.add_node(addr, Some(id), now));
        let ping = task
            .driver
            .poll(now)
            .into_iter()
            .find_map(|out| match out {
                Out::Send { to, bytes } if to == addr => Some(bytes),
                _ => None,
            })
            .expect("probe for the known contact");
        let ping = krpc::decode(&ping).expect("decode the probe");
        assert!(matches!(
            ping.body,
            Body::Query {
                method: Query::Ping,
                ..
            }
        ));
        let reply = krpc::encode(&Message::new(
            ping.transaction,
            Body::Response(Response::new(id)),
        ));
        task.driver
            .handle(&reply, addr, now)
            .expect("accept the matching ping reply");

        let (done, saved) = oneshot::channel();
        task.on_cmd(Cmd::Save(done));
        saved.await.expect("save completed");
        let snapshot = tokio::task::spawn_blocking(move || dht_state::load(dir.path(), false))
            .await
            .expect("join DHT snapshot read")
            .expect("decode DHT snapshot");
        assert_eq!(snapshot, Some(vec![(id, addr)]));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn immediate_save_replaces_corrupt_state() {
        assert_startup_save(
            |dir| {
                fs::write(dht_state::path(dir, false), b"not bencode")
                    .expect("write corrupt DHT state");
            },
            0,
        )
        .await;
    }
}

#[cfg(test)]
mod order_tests {
    use super::*;

    fn v1() -> Id20 {
        Id20([7; 20])
    }

    fn v2() -> (Id20, nt_core::Id32) {
        let full = nt_core::Id32([9; 32]);
        (InfoHash::V2(full).v2_swarm_id().unwrap(), full)
    }

    fn fill(dht: &DhtHandle) {
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        while dht.cmds.try_send(Cmd::Node(addr)).is_ok() {}
    }

    /// Reads until the channel is idle (no flusher left, nothing queued) and returns the
    /// track/untrack commands in arrival order.
    async fn drain(dht: &DhtHandle, rx: &mut mpsc::Receiver<Cmd>) -> Vec<(bool, Id20)> {
        let mut out = Vec::new();
        for _ in 0..1000 {
            while let Ok(cmd) = rx.try_recv() {
                match cmd {
                    Cmd::Track(id, _) => out.push((true, id)),
                    Cmd::Untrack(id) => out.push((false, id)),
                    _ => {}
                }
            }
            if !dht.order.lock().unwrap().flusher {
                while let Ok(cmd) = rx.try_recv() {
                    match cmd {
                        Cmd::Track(id, _) => out.push((true, id)),
                        Cmd::Untrack(id) => out.push((false, id)),
                        _ => {}
                    }
                }
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(dht.order.lock().unwrap().pending.is_empty());
        out
    }

    fn last_state(cmds: &[(bool, Id20)], id: Id20) -> Option<bool> {
        cmds.iter().rev().find(|(_, i)| *i == id).map(|(t, _)| *t)
    }

    #[tokio::test]
    async fn late_track_does_not_undo_untrack() {
        let (dht, mut rx) = DhtHandle::test_channel();
        let (events, _keep) = mpsc::channel(1);
        fill(&dht);
        dht.track(InfoHash::V1(v1()), events);
        // Free one slot; `untrack` finds the swarm waiting and replaces the request.
        assert!(matches!(rx.recv().await, Some(Cmd::Node(_))));
        dht.untrack(InfoHash::V1(v1()));
        let cmds = drain(&dht, &mut rx).await;
        assert_eq!(
            cmds,
            [(false, v1())],
            "the Untrack must arrive, the Track must not"
        );
    }

    #[tokio::test]
    async fn late_untrack_does_not_undo_track() {
        let (dht, mut rx) = DhtHandle::test_channel();
        let (events, _keep) = mpsc::channel(1);
        fill(&dht);
        dht.untrack(InfoHash::V1(v1()));
        assert!(matches!(rx.recv().await, Some(Cmd::Node(_))));
        dht.track(InfoHash::V1(v1()), events);
        let cmds = drain(&dht, &mut rx).await;
        assert_eq!(cmds, [(true, v1())]);
    }

    #[tokio::test]
    async fn repeated_toggles_use_one_flusher_and_one_entry() {
        let (dht, mut rx) = DhtHandle::test_channel();
        let (events, _keep) = mpsc::channel(1);
        fill(&dht);
        for _ in 0..1000 {
            dht.track(InfoHash::V1(v1()), events.clone());
            dht.untrack(InfoHash::V1(v1()));
        }
        assert_eq!(dht.order.lock().unwrap().pending.len(), 1);
        let cmds = drain(&dht, &mut rx).await;
        assert_eq!(cmds, [(false, v1())]);
    }

    #[tokio::test]
    async fn hybrid_untrack_beats_late_single_topic_track() {
        let (dht, mut rx) = DhtHandle::test_channel();
        let (events, _keep) = mpsc::channel(1);
        let (v2_id, full) = v2();
        let hybrid = InfoHash::Hybrid { v1: v1(), v2: full };
        assert_eq!(hybrid.swarm_ids().count(), 2);
        fill(&dht);
        // A magnet with only the v1 topic is tracked while the queue is full ...
        dht.track(InfoHash::V1(v1()), events.clone());
        dht.track(InfoHash::V2(full), events.clone());
        // ... then it learns the other half, becomes hybrid and is untracked as private.
        assert!(matches!(rx.recv().await, Some(Cmd::Node(_))));
        dht.untrack(hybrid);
        let cmds = drain(&dht, &mut rx).await;
        assert_eq!(last_state(&cmds, v1()), Some(false));
        assert_eq!(last_state(&cmds, v2_id), Some(false));
    }

    #[tokio::test]
    async fn queued_commands_keep_their_order() {
        let (dht, mut rx) = DhtHandle::test_channel();
        let (events, _keep) = mpsc::channel(1);
        dht.track(InfoHash::V1(v1()), events);
        dht.untrack(InfoHash::V1(v1()));
        let cmds = drain(&dht, &mut rx).await;
        assert_eq!(cmds, [(true, v1()), (false, v1())]);
    }
}
