//! uTP in the session: one driver task per UDP socket and the byte stream peer tasks use.
//!
//! # Ownership
//!
//! The [`Driver`] task is the single owner of the sans-IO `nt_utp::socket::Socket` and of
//! every connection in it. It consumes the mux's uTP receiver, sends through the mux's
//! `UdpSender`, and keeps **one** timer for the socket's next deadline. Peer tasks never
//! touch connection state: a [`UtpStream`] talks to the driver through channels and two
//! atomics per connection (see below). There is no lock anywhere.
//!
//! # Data path and copies
//!
//! * Receive: the mux hands the driver a `Bytes` that borrows a receive slab (or a compact
//!   copy when the slab pool is exhausted). nt-utp keeps the payload as a zero-copy slice,
//!   the driver forwards that `Bytes` through a channel, and the peer's `read_buf` copies it
//!   once into the peer's read buffer (`BytesMut`), exactly where a TCP `read` would have
//!   written it. As for TCP, Piece payloads are decoded as slices of that buffer, and each
//!   accepted payload is copied once more at store admission (`flush_blocks`) so it does not
//!   keep the read buffer alive. So: **two user-space copies per received payload byte**
//!   (one for control messages), plus the kernel's copy into the slab.
//! * Send: the peer freezes its write buffer into a `Bytes` and passes it to the driver
//!   without copying; nt-utp queues it and copies each segment into a datagram once.
//!   So: **one user-space copy per sent byte** (the same one TCP does into the kernel), and
//!   the peer's own copy of piece data into its write buffer, unchanged from TCP.
//!
//! # Backpressure, in bytes
//!
//! * Reading: the driver forwards a chunk only while the connection's unread bytes in the
//!   forwarding channel are below [`RX_LIMIT`] (a chunk is at most one datagram payload, so the
//!   bound is `RX_LIMIT` plus 16 KiB). When the limit is reached it stops calling
//!   `Connection::read`, so unread data stays in nt-utp's receive buffer, the advertised
//!   window shrinks and the remote sender stops: a slow reader (a full store buffer) cannot
//!   make the driver buffer more. The reader wakes the driver again (`Cmd::Resume`) once it
//!   has consumed half the limit; the `rx_blocked` flag makes that wake-up lossless.
//! * Writing: a writer first takes `len` permits from the connection's semaphore
//!   ([`TX_LIMIT`] bytes); permits come back when nt-utp's send buffer has accepted the
//!   bytes. A full send window therefore parks writers instead of growing a queue. The
//!   driver's command channel is unbounded but cannot grow beyond that: every `Write`
//!   holds permits, and `Resume`/`Close` are sent at most once per state change.
//! * Datagrams: datagrams go to the mux with `try_send`; if its queue is full the driver
//!   parks that one datagram and waits for room with `UdpSender::send` in its `select!`
//!   (receive, commands and timer keep running) and polls no further output meanwhile. At
//!   most 32 datagrams are queued per loop turn so LEDBAT's delay samples stay accurate.
//!
//! # Path MTU
//!
//! Every connection runs nt-utp's PMTU discovery. Loopback peers can probe up to 16 KiB of
//! payload. Other paths keep the 1500-byte link ceiling.
//! The driver forwards the mux's message-size errors to nt-utp.
//!
//! If the path shrinks under confirmed probe-sized DATA, nt-utp resets the connection with
//! `ResetReason::PmtuBlackHole`. The driver reads `pmtu_retry_config()` before it reaps the
//! connection and remembers the remote address (`PmtuMemory`, bounded in size and time):
//! the first black hole of an address we dialled ends the stream with a [`PmtuReset`] error,
//! which the peer task turns into an immediate redial (not a connect failure); the new
//! connection starts at the floor. A repeat gets one more retry, clamped to the floor with no
//! probing; later ones get no immediate retry. For incoming connections the peer
//! redials; its new connection gets the remembered config as well.
//!
//! # `poll_transmit_into`
//!
//! Not used: `UdpSender` takes a `Bytes`, so a reused `Vec` would be copied into a new
//! allocation per datagram, which is what `poll_transmit` already produces in one step.

use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::{Buf, Bytes, BytesMut};
use nt_net::udp::{Class, ReceiveEvent, Receiver, SendFeedback, TrySendError, UdpSender};
use nt_utp::conn::{CloseReason, Event, StreamEvent};
use nt_utp::pmtu::{MAX_PAYLOAD_SIZE, PmtuConfig, SAFE_PAYLOAD_SIZE};
use nt_utp::socket::{ConnectError, ConnectionKey, Received, Socket, Transmit};
use nt_utp::{Config, Time};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

#[cfg(test)]
mod tests;

/// Endpoints the simulated NAT remembers.
const NAT_SIM_CAP: usize = 4096;
/// Unread bytes the driver keeps queued per connection for the peer task (plus at most one
/// datagram payload).
pub(crate) const RX_LIMIT: usize = 128 * 1024;
/// Bytes a peer task may have handed to the driver but nt-utp has not yet accepted, per
/// connection.
pub(crate) const TX_LIMIT: usize = 128 * 1024;
/// Largest piece of a write handed over in one command.
const WRITE_CHUNK: usize = 32 * 1024;
/// Datagrams or commands handled per loop turn before the driver services connections.
const INPUT_BATCH: usize = 128;
/// Datagrams handed to the mux per loop turn.
const OUTPUT_BATCH: usize = 32;
/// Link MTU assumed for every path that is not loopback (the UDP socket does not set the
/// don't-fragment flag yet, so PMTU probes are only trustworthy up to a size every hop passes).
const LINK_MTU: usize = 1500;
/// Smallest gap between two timer services (guards against a deadline that never advances).
const MIN_TIMER_GAP: Duration = Duration::from_micros(500);
/// Incoming streams waiting for the session to pick them up.
const ACCEPT_QUEUE: usize = 32;
/// Room made in a read buffer that is exactly full.
const MIN_ROOM: usize = 16 * 1024;
const FAR: Duration = Duration::from_secs(3600);
/// Remote addresses whose PMTU black hole the driver remembers.
const PMTU_MEMORY_CAP: usize = 1024;
/// How long a remembered black hole shapes new connections to the same address.
const PMTU_MEMORY_TTL: Duration = Duration::from_secs(600);

/// Counters of the uTP driver, readable while it runs.
#[derive(Debug, Default)]
pub(crate) struct Counters {
    connections: AtomicUsize,
    accepted: AtomicU64,
    connected: AtomicU64,
    accept_dropped: AtomicU64,
    rx_queued: AtomicUsize,
    rx_queued_max: AtomicUsize,
    tx_pending: AtomicUsize,
    tx_pending_max: AtomicUsize,
    send_blocked: AtomicU64,
    pmtu_black_holes: AtomicU64,
    pmtu_retries: AtomicU64,
}

/// A snapshot of the uTP driver's counters ([`crate::Session::utp_stats`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UtpStats {
    /// Connections registered with the driver right now.
    pub connections: usize,
    /// Incoming connections handed to the session.
    pub accepted: u64,
    /// Outgoing connections that completed their handshake.
    pub connected: u64,
    /// Incoming connections refused because the session did not pick them up.
    pub accept_dropped: u64,
    /// Received bytes forwarded to peer tasks and not yet read, all connections.
    pub rx_queued: usize,
    /// High-water mark of `rx_queued`.
    pub rx_queued_max: usize,
    /// Bytes written by peer tasks and not yet accepted by nt-utp, all connections.
    pub tx_pending: usize,
    /// High-water mark of `tx_pending`.
    pub tx_pending_max: usize,
    /// Times the mux's send queue was full.
    pub send_blocked: u64,
    /// Connections reset because oversized DATA was black-holed (the path MTU shrank).
    pub pmtu_black_holes: u64,
    /// Of those, outgoing ones whose stream was told to reconnect at once (up to two per remote
    /// address and `PMTU_MEMORY_TTL`).
    pub pmtu_retries: u64,
    /// Per-connection bound of unread forwarded bytes (plus one datagram payload).
    pub rx_limit: usize,
    /// Per-connection bound of written-but-unaccepted bytes.
    pub tx_limit: usize,
}

impl Counters {
    pub(crate) fn snapshot(&self) -> UtpStats {
        UtpStats {
            connections: self.connections.load(Ordering::Relaxed),
            accepted: self.accepted.load(Ordering::Relaxed),
            connected: self.connected.load(Ordering::Relaxed),
            accept_dropped: self.accept_dropped.load(Ordering::Relaxed),
            rx_queued: self.rx_queued.load(Ordering::Relaxed),
            rx_queued_max: self.rx_queued_max.load(Ordering::Relaxed),
            tx_pending: self.tx_pending.load(Ordering::Relaxed),
            tx_pending_max: self.tx_pending_max.load(Ordering::Relaxed),
            send_blocked: self.send_blocked.load(Ordering::Relaxed),
            pmtu_black_holes: self.pmtu_black_holes.load(Ordering::Relaxed),
            pmtu_retries: self.pmtu_retries.load(Ordering::Relaxed),
            rx_limit: RX_LIMIT,
            tx_limit: TX_LIMIT,
        }
    }
}

/// Names a connection for commands: the key can be reused after a connection is reaped, the
/// generation cannot.
#[derive(Debug, Clone, Copy)]
struct Ref {
    key: ConnectionKey,
    gen_id: u64,
}

enum Cmd {
    Connect {
        remote: SocketAddr,
        /// BEP 55 simultaneous open ([`nt_utp::socket::Socket::connect_holepunch`]).
        punch: bool,
        reply: oneshot::Sender<io::Result<UtpStream>>,
    },
    Write {
        id: Ref,
        data: Bytes,
        permit: OwnedSemaphorePermit,
    },
    /// The reader consumed enough to take more.
    Resume(Ref),
    /// The stream was dropped: finish after the queued writes.
    Close(Ref),
}

/// What the driver tells a stream.
enum Item {
    Data(Bytes),
    /// The stream ended: `None` for a clean end, else the error.
    End(Option<io::ErrorKind>),
}

/// State shared between a stream and the driver. Only atomics and a semaphore.
#[derive(Debug)]
struct ConnShared {
    /// Bytes forwarded to the stream and not yet consumed.
    rx_queued: AtomicUsize,
    /// The driver stopped reading because `rx_queued` reached the limit and wants a wake-up.
    rx_blocked: AtomicBool,
    /// Send credit in bytes.
    tx: Arc<Semaphore>,
    /// The connection was reset by a PMTU black hole and the owner should reconnect at once
    /// (set before the stream ends, so errors can carry [`PmtuReset`]).
    pmtu_reset: AtomicBool,
}

/// The handle to the driver: opens connections, reads counters.
#[derive(Debug, Clone)]
pub(crate) struct UtpHandle {
    cmds: mpsc::UnboundedSender<Cmd>,
    counters: Arc<Counters>,
    v6: bool,
}

impl UtpHandle {
    /// Opens an outgoing connection. Dropping the future cancels the attempt.
    pub(crate) async fn connect(&self, remote: SocketAddr) -> io::Result<UtpStream> {
        self.open(remote, false).await
    }

    /// Opens the BEP 55 simultaneous connection to an endpoint that dials us at the same
    /// time. Dropping the future cancels the attempt.
    pub(crate) async fn connect_holepunch(&self, remote: SocketAddr) -> io::Result<UtpStream> {
        self.open(remote, true).await
    }

    async fn open(&self, remote: SocketAddr, punch: bool) -> io::Result<UtpStream> {
        if remote.is_ipv6() != self.v6 {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "address family not served by the uTP socket",
            ));
        }
        let (reply, rx) = oneshot::channel();
        self.cmds
            .send(Cmd::Connect {
                remote,
                punch,
                reply,
            })
            .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))?;
        rx.await
            .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))?
    }

    /// Whether this driver serves IPv6 remotes.
    pub(crate) const fn is_v6(&self) -> bool {
        self.v6
    }

    pub(crate) fn stats(&self) -> UtpStats {
        self.counters.snapshot()
    }
}

/// A uTP byte stream. Dropping it closes the connection after the queued writes.
#[derive(Debug)]
pub(crate) struct UtpStream {
    id: Ref,
    rx: mpsc::UnboundedReceiver<Item>,
    /// Part of the last chunk that did not fit the caller's buffer.
    stash: Bytes,
    /// The end of the stream, once it has been received (returned after `stash` drains).
    ended: Option<Option<io::ErrorKind>>,
    shared: Arc<ConnShared>,
    counters: Arc<Counters>,
    cmds: mpsc::UnboundedSender<Cmd>,
}

impl UtpStream {
    pub(crate) fn remote(&self) -> SocketAddr {
        self.id.key.remote
    }

    fn consumed(&self, len: usize) {
        let before = self.shared.rx_queued.fetch_sub(len, Ordering::SeqCst);
        self.counters.rx_queued.fetch_sub(len, Ordering::Relaxed);
        if before.saturating_sub(len) < RX_LIMIT / 2
            && self.shared.rx_blocked.swap(false, Ordering::SeqCst)
        {
            let _ = self.cmds.send(Cmd::Resume(self.id));
        }
    }

    /// Appends received bytes to `buf` (into its spare capacity; it only grows when it is
    /// exactly full) and returns how many. `Ok(0)` is a clean end. Cancel-safe: nothing is
    /// consumed before the await completes.
    pub(crate) async fn read_buf(&mut self, buf: &mut BytesMut) -> io::Result<usize> {
        self.read_buf_limited(buf, usize::MAX).await
    }

    /// Appends at most `limit` bytes, keeping any remainder available for the next read.
    pub(crate) async fn read_buf_limited(
        &mut self,
        buf: &mut BytesMut,
        limit: usize,
    ) -> io::Result<usize> {
        if limit == 0 {
            return Ok(0);
        }
        while self.stash.is_empty() {
            if let Some(end) = self.ended {
                return end_result(end, self.shared.pmtu_reset.load(Ordering::SeqCst));
            }
            match self.rx.recv().await {
                Some(Item::Data(b)) => {
                    self.consumed(b.len());
                    self.stash = b;
                }
                Some(Item::End(kind)) => {
                    self.ended = Some(kind);
                    return end_result(kind, self.shared.pmtu_reset.load(Ordering::SeqCst));
                }
                None => {
                    let kind = Some(io::ErrorKind::ConnectionAborted);
                    self.ended = Some(kind);
                    return end_result(kind, self.shared.pmtu_reset.load(Ordering::SeqCst));
                }
            }
        }
        let mut n = 0;
        loop {
            if buf.capacity() == buf.len() {
                buf.reserve(MIN_ROOM.min(limit - n));
            }
            let room = (buf.capacity() - buf.len()).min(limit - n);
            let take = room.min(self.stash.len());
            buf.extend_from_slice(&self.stash[..take]);
            self.stash.advance(take);
            n += take;
            if n == limit || !self.stash.is_empty() {
                break;
            }
            match self.rx.try_recv() {
                Ok(Item::Data(b)) => {
                    self.consumed(b.len());
                    self.stash = b;
                }
                Ok(Item::End(kind)) => {
                    self.ended = Some(kind);
                    break;
                }
                Err(_) => break,
            }
        }
        Ok(n)
    }

    /// Hands `data` to the driver without copying. Waits while the send window is full.
    pub(crate) async fn write_bytes(&mut self, mut data: Bytes) -> io::Result<()> {
        while !data.is_empty() {
            let part = data.split_to(data.len().min(WRITE_CHUNK));
            // At most WRITE_CHUNK, so the cast cannot truncate.
            let permit = Arc::clone(&self.shared.tx)
                .acquire_many_owned(part.len() as u32)
                .await
                .map_err(|_| {
                    stream_error(
                        io::ErrorKind::BrokenPipe,
                        self.shared.pmtu_reset.load(Ordering::SeqCst),
                    )
                })?;
            let now = self
                .counters
                .tx_pending
                .fetch_add(part.len(), Ordering::Relaxed)
                + part.len();
            self.counters
                .tx_pending_max
                .fetch_max(now, Ordering::Relaxed);
            self.cmds
                .send(Cmd::Write {
                    id: self.id,
                    data: part,
                    permit,
                })
                .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))?;
        }
        Ok(())
    }
}

fn end_result(end: Option<io::ErrorKind>, pmtu_reset: bool) -> io::Result<usize> {
    end.map_or(Ok(0), |kind| Err(stream_error(kind, pmtu_reset)))
}

/// The error of a connection that was reset because the path MTU shrank under confirmed
/// probe-sized DATA (nt-utp's `ResetReason::PmtuBlackHole`). It is attached to the
/// `io::Error` of an outgoing stream whose remote address was granted its one PMTU retry:
/// the peer task reports it so the torrent redials at once (see [`is_pmtu_reset`]).
#[derive(Debug)]
pub(crate) struct PmtuReset;

impl std::fmt::Display for PmtuReset {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("path MTU black hole, reconnecting with the retry config")
    }
}

impl std::error::Error for PmtuReset {}

/// Whether `e` came from a stream reset by a PMTU black hole that is worth an immediate redial.
pub(crate) fn is_pmtu_reset(e: &io::Error) -> bool {
    e.get_ref().is_some_and(|inner| inner.is::<PmtuReset>())
}

fn stream_error(kind: io::ErrorKind, pmtu_reset: bool) -> io::Error {
    if pmtu_reset {
        io::Error::new(kind, PmtuReset)
    } else {
        io::Error::from(kind)
    }
}

impl Drop for UtpStream {
    fn drop(&mut self) {
        // Close first so that nothing is added behind the drain, then give back the bytes
        // that were never read.
        self.rx.close();
        while let Ok(item) = self.rx.try_recv() {
            if let Item::Data(b) = item {
                self.shared.rx_queued.fetch_sub(b.len(), Ordering::SeqCst);
                self.counters
                    .rx_queued
                    .fetch_sub(b.len(), Ordering::Relaxed);
            }
        }
        let _ = self.cmds.send(Cmd::Close(self.id));
    }
}

enum Phase {
    /// Outgoing, waiting for the handshake.
    Connecting(oneshot::Sender<io::Result<UtpStream>>),
    /// Incoming SYN accepted, waiting for the initiator's first packet.
    Incoming,
    Open,
}

struct Fwd {
    tx: mpsc::UnboundedSender<Item>,
    shared: Arc<ConnShared>,
}

impl Fwd {
    /// Returns whether all received data has been forwarded or discarded.
    fn forward_received(
        &self,
        counters: &Counters,
        rx_dead: &mut bool,
        mut read: impl FnMut() -> Option<Bytes>,
        #[cfg(test)] mut before_rx_blocked: impl FnMut(),
    ) -> bool {
        loop {
            if *rx_dead {
                while read().is_some() {}
                return true;
            }
            if self.shared.rx_queued.load(Ordering::SeqCst) >= RX_LIMIT {
                #[cfg(test)]
                before_rx_blocked();
                self.shared.rx_blocked.store(true, Ordering::SeqCst);
                // A concurrent reader may have freed space before seeing the blocked flag.
                if self.shared.rx_queued.load(Ordering::SeqCst) >= RX_LIMIT {
                    return false;
                }
                self.shared.rx_blocked.store(false, Ordering::SeqCst);
            }
            let Some(chunk) = read() else {
                return true;
            };
            if chunk.is_empty() {
                continue;
            }
            let len = chunk.len();
            self.shared.rx_queued.fetch_add(len, Ordering::SeqCst);
            let now = counters.rx_queued.fetch_add(len, Ordering::Relaxed) + len;
            counters.rx_queued_max.fetch_max(now, Ordering::Relaxed);
            if self.tx.send(Item::Data(chunk)).is_err() {
                *rx_dead = true;
                self.shared.rx_queued.fetch_sub(len, Ordering::SeqCst);
                counters.rx_queued.fetch_sub(len, Ordering::Relaxed);
            }
        }
    }
}

/// Remote addresses whose connections were reset by a PMTU black hole, and what the next
/// connection to them uses.
///
/// The first black hole of an address (within [`PMTU_MEMORY_TTL`]) grants a retry with
/// nt-utp's retry config. A second one means probing itself keeps breaking that path (lost
/// probes count towards the reset), so it grants one more retry with the config clamped to
/// the floor (no probing, so nothing oversized can be black-holed again). Later ones grant
/// nothing until the entry expires. A full table grants nothing: the bound beats the retry.
#[derive(Default)]
struct PmtuMemory {
    map: HashMap<SocketAddr, PmtuEntry>,
}

struct PmtuEntry {
    config: PmtuConfig,
    hits: u32,
    expires: Instant,
}

impl PmtuMemory {
    fn config_for(&self, addr: SocketAddr, now: Instant) -> Option<PmtuConfig> {
        self.map
            .get(&addr)
            .filter(|e| e.expires > now)
            .map(|e| e.config)
    }

    /// Records a black hole on `addr`; `Some` if this one earns the immediate retry.
    fn black_hole(
        &mut self,
        addr: SocketAddr,
        retry: PmtuConfig,
        now: Instant,
    ) -> Option<PmtuConfig> {
        if let Some(e) = self.map.get_mut(&addr)
            && e.expires > now
        {
            e.config = PmtuConfig {
                initial_payload_size: retry.initial_payload_size,
                max_payload_size: retry.initial_payload_size,
            };
            e.hits += 1;
            e.expires = now + PMTU_MEMORY_TTL;
            return (e.hits == 2).then_some(e.config);
        }
        if self.map.len() >= PMTU_MEMORY_CAP {
            self.map.retain(|_, e| e.expires > now);
            if self.map.len() >= PMTU_MEMORY_CAP {
                return None;
            }
        }
        self.map.insert(
            addr,
            PmtuEntry {
                config: retry,
                hits: 1,
                expires: now + PMTU_MEMORY_TTL,
            },
        );
        Some(retry)
    }
}

struct ConnState {
    phase: Phase,
    /// We dialled this connection.
    outgoing: bool,
    /// The PMTU black hole was already looked at.
    pmtu_checked: bool,
    /// The stream must report [`PmtuReset`].
    pmtu_reset: bool,
    gen_id: u64,
    fwd: Option<Fwd>,
    pending: VecDeque<(Bytes, OwnedSemaphorePermit)>,
    closed: Option<CloseReason>,
    /// The peer's FIN arrived in order: once the data is drained the reader sees EOF.
    read_closed: bool,
    /// The stream was dropped: discard what arrives.
    rx_dead: bool,
    /// The stream asked to close (after the queued writes).
    close_req: bool,
    close_called: bool,
    aborted: bool,
    tx_shut: bool,
    end_sent: bool,
}

impl ConnState {
    fn new(phase: Phase) -> Self {
        Self {
            outgoing: matches!(phase, Phase::Connecting(_)),
            pmtu_checked: false,
            pmtu_reset: false,
            phase,
            gen_id: 0,
            fwd: None,
            pending: VecDeque::new(),
            closed: None,
            read_closed: false,
            rx_dead: false,
            close_req: false,
            close_called: false,
            aborted: false,
            tx_shut: false,
            end_sent: false,
        }
    }
}

fn close_error(reason: CloseReason) -> Option<io::ErrorKind> {
    match reason {
        CloseReason::Finished => None,
        CloseReason::TimedOut => Some(io::ErrorKind::TimedOut),
        CloseReason::PeerReset => Some(io::ErrorKind::ConnectionReset),
        CloseReason::Aborted => Some(io::ErrorKind::ConnectionAborted),
    }
}

/// Starts the driver on the current runtime. `receiver` must be the mux's uTP receiver.
/// Incoming connections arrive on the returned channel once their handshake completed.
pub(crate) fn spawn(
    sender: UdpSender,
    receiver: Receiver,
    config: Config,
    v6: bool,
    nat_simulation: bool,
) -> (UtpHandle, mpsc::Receiver<UtpStream>) {
    let (cmd_tx, cmds) = mpsc::unbounded_channel();
    let (accept_tx, accept_rx) = mpsc::channel(ACCEPT_QUEUE);
    let counters = Arc::new(Counters::default());
    let driver = Driver {
        socket: Socket::new(config),
        sender,
        udp: receiver,
        cmds,
        cmd_tx: cmd_tx.clone(),
        accept_tx,
        conns: HashMap::new(),
        touched: HashSet::new(),
        unreaped: Vec::new(),
        counters: Arc::clone(&counters),
        pmtu_mem: PmtuMemory::default(),
        started: Instant::now(),
        next_gen: 1,
        out: None,
        more: false,
        v6,
        last_timeout: Instant::now(),
        nat: nat_simulation.then(HashSet::new),
    };
    tokio::spawn(driver.run());
    (
        UtpHandle {
            cmds: cmd_tx,
            counters,
            v6,
        },
        accept_rx,
    )
}

struct Driver {
    socket: Socket,
    sender: UdpSender,
    udp: Receiver,
    cmds: mpsc::UnboundedReceiver<Cmd>,
    cmd_tx: mpsc::UnboundedSender<Cmd>,
    accept_tx: mpsc::Sender<UtpStream>,
    conns: HashMap<ConnectionKey, ConnState>,
    /// Connections that got input since they were last serviced.
    touched: HashSet<ConnectionKey>,
    /// Finished connections that were not reapable yet because they still owed a datagram
    /// (RESET, last ACK). Polling that output is what makes them reapable, and nt-utp does
    /// not report that (its terminal deadline fires before the output is polled, once), so
    /// they are looked at once more right after the next transmit pass. No timer involved.
    unreaped: Vec<ConnectionKey>,
    counters: Arc<Counters>,
    pmtu_mem: PmtuMemory,
    started: Instant,
    next_gen: u64,
    /// The one datagram the mux's send queue had no room for, awaited with
    /// `UdpSender::send` in the main `select!` (so receive and timer handling go on while it
    /// waits). The socket is not polled for more output until it is queued: the backlog stays
    /// in nt-utp's per-connection buffers and the congestion windows, not in a second queue.
    out: Option<Transmit>,
    /// Output is left over from a full batch.
    more: bool,
    /// The UDP socket's address family.
    v6: bool,
    last_timeout: Instant,
    /// Test knob (`SessionConfig::nat_simulation`): the endpoints we sent a datagram to. Others
    /// are dropped on arrival, as a port-restricted NAT does.
    nat: Option<HashSet<SocketAddr>>,
}

impl Driver {
    fn time(&self) -> Time {
        let now = Instant::now();
        Time {
            now,
            // Wraps by design: the wire timestamp is the low 32 bits of microseconds.
            timestamp_microseconds: now.duration_since(self.started).as_micros() as u32,
        }
    }

    async fn run(mut self) {
        let sleep = tokio::time::sleep(FAR);
        tokio::pin!(sleep);
        let mut armed: Option<Instant> = None;
        loop {
            let want = self
                .socket
                .poll_timeout()
                .map(|w| w.max(self.last_timeout + MIN_TIMER_GAP));
            if want != armed {
                armed = want;
                sleep.as_mut().reset(tokio::time::Instant::from_std(
                    want.unwrap_or_else(|| Instant::now() + FAR),
                ));
            }
            tokio::select! {
                event = self.udp.recv_event() => match event {
                    Some(ReceiveEvent::Datagram(dg)) => {
                        self.on_datagram(dg.source, dg.payload);
                        for _ in 0..INPUT_BATCH {
                            let Ok(dg) = self.udp.try_recv() else { break };
                            self.on_datagram(dg.source, dg.payload);
                        }
                    }
                    Some(ReceiveEvent::SendFeedback(SendFeedback::TooLarge { dest, size })) => {
                        let changed = self.socket.on_packet_too_large(dest, size, Instant::now());
                        self.touched.extend(changed.iter().copied());
                    }
                    None => return,
                },
                cmd = self.cmds.recv() => {
                    let Some(cmd) = cmd else { return };
                    self.on_cmd(cmd);
                    for _ in 0..INPUT_BATCH {
                        let Ok(cmd) = self.cmds.try_recv() else { break };
                        self.on_cmd(cmd);
                    }
                }
                // Cancel-safe: if another branch wins, the datagram stays in `out` and the
                // send is started again next turn.
                sent = send_out(&self.sender, self.out.as_ref()), if self.out.is_some() => {
                    match sent {
                        Err(TrySendError::Closed(_)) => return,
                        // Wrong family or oversized cannot happen for datagrams we built;
                        // uTP treats a lost datagram as loss.
                        Ok(()) | Err(_) => {
                            if let Some(tx) = self.out.take() {
                                self.note_sent(tx.remote);
                            }
                        }
                    }
                }
                () = std::future::ready(()), if self.more => {
                    self.more = false;
                }
                () = &mut sleep, if armed.is_some() => {
                    armed = None;
                    self.on_timeout();
                }
            }
            let touched: Vec<ConnectionKey> = self.touched.drain().collect();
            for key in touched {
                self.service(key);
            }
            if !self.transmit() {
                return;
            }
            if self.out.is_none() && !self.unreaped.is_empty() {
                for key in std::mem::take(&mut self.unreaped) {
                    self.service(key);
                }
            }
        }
    }

    /// Opens the simulated NAT's mapping for `remote` (bounded: it is a test knob).
    fn note_sent(&mut self, remote: SocketAddr) {
        if let Some(open) = &mut self.nat
            && open.len() < NAT_SIM_CAP
        {
            open.insert(remote);
        }
    }

    fn on_datagram(&mut self, source: SocketAddr, payload: Bytes) {
        if self
            .nat
            .as_ref()
            .is_some_and(|open| !open.contains(&source))
        {
            return;
        }
        let time = self.time();
        match self
            .socket
            .handle_datagram(source, payload, time, rand::random::<u16>)
        {
            Ok(Received::Routed(key)) => {
                self.touched.insert(key);
            }
            Ok(Received::Accepted(key)) => {
                self.enable_pmtu(key);
                self.conns.insert(key, ConnState::new(Phase::Incoming));
                self.counters.connections.fetch_add(1, Ordering::Relaxed);
                self.touched.insert(key);
            }
            Ok(Received::Ignored) | Err(_) => {}
        }
    }

    fn on_cmd(&mut self, cmd: Cmd) {
        match cmd {
            Cmd::Connect {
                remote,
                punch,
                reply,
            } => self.connect(remote, punch, reply),
            Cmd::Write { id, data, permit } => match self.conns.get_mut(&id.key) {
                Some(st) if st.gen_id == id.gen_id && !st.tx_shut => {
                    st.pending.push_back((data, permit));
                    self.touched.insert(id.key);
                }
                _ => {
                    self.counters
                        .tx_pending
                        .fetch_sub(data.len(), Ordering::Relaxed);
                }
            },
            Cmd::Resume(id) => {
                if self
                    .conns
                    .get(&id.key)
                    .is_some_and(|st| st.gen_id == id.gen_id)
                {
                    self.touched.insert(id.key);
                }
            }
            Cmd::Close(id) => {
                if let Some(st) = self.conns.get_mut(&id.key)
                    && st.gen_id == id.gen_id
                {
                    st.close_req = true;
                    st.rx_dead = true;
                    self.touched.insert(id.key);
                }
            }
        }
    }

    fn connect(
        &mut self,
        remote: SocketAddr,
        punch: bool,
        reply: oneshot::Sender<io::Result<UtpStream>>,
    ) {
        if reply.is_closed() {
            return;
        }
        let now = Instant::now();
        for _ in 0..8 {
            let res = if punch {
                self.socket
                    .connect_holepunch(remote, rand::random(), rand::random(), now)
            } else {
                self.socket
                    .connect(remote, rand::random(), rand::random(), now)
            };
            match res {
                Ok(key) => {
                    self.touched.insert(key);
                    // The peer's SYN may have arrived first: its half-open connection is
                    // claimed and becomes this outgoing one.
                    if let Some(st) = self.conns.get_mut(&key) {
                        // Only a connection nobody has taken yet can be claimed; anything
                        // else is already owned by a stream.
                        if matches!(st.phase, Phase::Incoming) {
                            st.phase = Phase::Connecting(reply);
                            st.outgoing = true;
                        } else {
                            let _ = reply.send(Err(io::Error::from(io::ErrorKind::AlreadyExists)));
                        }
                        return;
                    }
                    self.enable_pmtu(key);
                    self.conns
                        .insert(key, ConnState::new(Phase::Connecting(reply)));
                    self.counters.connections.fetch_add(1, Ordering::Relaxed);
                    return;
                }
                Err(ConnectError::IdInUse) => {}
            }
        }
        let _ = reply.send(Err(io::Error::from(io::ErrorKind::AddrInUse)));
    }

    /// Path MTU discovery per connection: the default for the address (see [`pmtu_config`]),
    /// or what its remembered black hole asks for. Applied before the first DATA.
    fn enable_pmtu(&mut self, key: ConnectionKey) {
        let config = self
            .pmtu_mem
            .config_for(key.remote, Instant::now())
            .unwrap_or_else(|| pmtu_config(key.remote, self.v6));
        if let Some(conn) = self.socket.connection_mut(key) {
            conn.set_pmtu_discovery(config);
        }
    }

    fn on_timeout(&mut self) {
        let now = Instant::now();
        self.last_timeout = now;
        // Only the connections whose timers changed something need a look.
        let changed = self.socket.handle_timeout_with_changes(now);
        self.touched.extend(changed.iter().copied());
    }

    /// Hands datagrams to the mux. `false` if the mux is gone.
    fn transmit(&mut self) -> bool {
        if self.out.is_some() {
            return true;
        }
        let time = self.time();
        let mut sent = 0;
        while let Some(Transmit { remote, datagram }) = self.socket.poll_transmit(time) {
            match self.sender.try_send(Class::Utp, remote, datagram) {
                Ok(()) => {
                    sent += 1;
                    self.note_sent(remote);
                }
                Err(TrySendError::Full(datagram)) => {
                    // Wait for room without blocking the loop (see `out`).
                    self.counters.send_blocked.fetch_add(1, Ordering::Relaxed);
                    self.out = Some(Transmit { remote, datagram });
                    return true;
                }
                Err(TrySendError::Closed(_)) => return false,
                Err(TrySendError::TooLarge(_) | TrySendError::WrongAddressFamily(_)) => {}
            }
            if sent >= OUTPUT_BATCH {
                self.more = true;
                return true;
            }
        }
        true
    }

    /// Applies events, moves data both ways and reaps the connection when it is finished.
    fn service(&mut self, key: ConnectionKey) {
        let Some(st) = self.conns.get_mut(&key) else {
            return;
        };
        let Some(conn) = self.socket.connection_mut(key) else {
            self.conns.remove(&key);
            self.counters.connections.fetch_sub(1, Ordering::Relaxed);
            return;
        };

        // A cancelled connect attempt gives up its handshake.
        if let Phase::Connecting(reply) = &st.phase
            && reply.is_closed()
            && !st.aborted
        {
            st.aborted = true;
            conn.abort();
        }

        let mut opened = false;
        while let Some(ev) = conn.poll_stream_event() {
            match ev {
                StreamEvent::Connection(Event::Connected) => opened = true,
                StreamEvent::Connection(Event::Closed { reason }) => st.closed = Some(reason),
                StreamEvent::ReadClosed => st.read_closed = true,
                StreamEvent::Connection(Event::Readable | Event::Writable) => {}
            }
        }

        // A black-holed connection: take nt-utp's retry config before the connection is removed.
        if st.closed.is_some()
            && !st.pmtu_checked
            && conn.reset_reason() == Some(nt_utp::conn::ResetReason::PmtuBlackHole)
        {
            st.pmtu_checked = true;
            self.counters
                .pmtu_black_holes
                .fetch_add(1, Ordering::Relaxed);
            if let Some(retry) = conn.pmtu_retry_config()
                && self
                    .pmtu_mem
                    .black_hole(key.remote, retry, Instant::now())
                    .is_some()
                && st.outgoing
            {
                st.pmtu_reset = true;
                self.counters.pmtu_retries.fetch_add(1, Ordering::Relaxed);
            }
        }

        let mut handed_off = false;
        if opened && !matches!(st.phase, Phase::Open) {
            let shared = Arc::new(ConnShared {
                rx_queued: AtomicUsize::new(0),
                rx_blocked: AtomicBool::new(false),
                tx: Arc::new(Semaphore::new(TX_LIMIT)),
                pmtu_reset: AtomicBool::new(false),
            });
            let (tx, rx) = mpsc::unbounded_channel();
            st.gen_id = self.next_gen;
            self.next_gen += 1;
            let stream = UtpStream {
                id: Ref {
                    key,
                    gen_id: st.gen_id,
                },
                rx,
                stash: Bytes::new(),
                ended: None,
                shared: Arc::clone(&shared),
                counters: Arc::clone(&self.counters),
                cmds: self.cmd_tx.clone(),
            };
            st.fwd = Some(Fwd { tx, shared });
            // A stream that nobody takes is dropped, which closes the connection.
            match std::mem::replace(&mut st.phase, Phase::Open) {
                Phase::Connecting(reply) => {
                    self.counters.connected.fetch_add(1, Ordering::Relaxed);
                    let _ = reply.send(Ok(stream));
                }
                Phase::Incoming => {
                    if self.accept_tx.try_send(stream).is_ok() {
                        handed_off = true;
                        self.counters.accepted.fetch_add(1, Ordering::Relaxed);
                    } else {
                        self.counters.accept_dropped.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Phase::Open => {}
            }
        }

        if let Some(fwd) = &st.fwd {
            if st.pmtu_reset {
                fwd.shared.pmtu_reset.store(true, Ordering::SeqCst);
            }
            // Received data, as far as the reader has room for.
            let drained = fwd.forward_received(
                &self.counters,
                &mut st.rx_dead,
                || conn.read(),
                #[cfg(test)]
                || {},
            );
            // EOF as soon as the peer's FIN is in and everything before it was handed over,
            // not only when the connection is fully closed; an error otherwise.
            if drained && !st.end_sent {
                let end = if st.read_closed {
                    Some(None)
                } else {
                    st.closed.map(close_error)
                };
                if let Some(end) = end {
                    st.end_sent = true;
                    let _ = fwd.tx.send(Item::End(end));
                }
            }

            // Writes the stream queued, as far as nt-utp's send buffer takes them.
            while let Some((data, _)) = st.pending.front_mut() {
                let n = conn.write(data.clone());
                self.counters.tx_pending.fetch_sub(n, Ordering::Relaxed);
                if n == data.len() {
                    st.pending.pop_front();
                } else {
                    data.advance(n);
                    break;
                }
            }
            if st.closed.is_some() && !st.tx_shut {
                // Nothing more will be sent: release blocked writers.
                st.tx_shut = true;
                fwd.shared.tx.close();
                for (data, _) in st.pending.drain(..) {
                    self.counters
                        .tx_pending
                        .fetch_sub(data.len(), Ordering::Relaxed);
                }
            }
            if st.close_req && st.pending.is_empty() && !st.close_called {
                st.close_called = true;
                conn.close();
            }
        }

        // A failed outgoing handshake.
        if st.closed.is_some()
            && matches!(st.phase, Phase::Connecting(_))
            && let Phase::Connecting(reply) = std::mem::replace(&mut st.phase, Phase::Open)
        {
            let kind = match st.closed {
                Some(CloseReason::PeerReset) => io::ErrorKind::ConnectionRefused,
                _ => io::ErrorKind::TimedOut,
            };
            let _ = reply.send(Err(io::Error::from(kind)));
        }

        let finished = match st.phase {
            Phase::Open => st.fwd.is_none() || st.end_sent,
            Phase::Incoming => st.closed.is_some(),
            Phase::Connecting(_) => false,
        };
        if finished && conn.is_reapable() {
            self.socket.remove(key);
            self.conns.remove(&key);
            self.counters.connections.fetch_sub(1, Ordering::Relaxed);
        } else if finished && st.closed.is_some() && !self.unreaped.contains(&key) {
            // Only a connection that is closed can become reapable by polling its output; one
            // that merely saw the peer's FIN (EOF delivered, write side still open) is not
            // re-serviced on every turn.
            self.unreaped.push(key);
        }
        if handed_off {
            self.socket.mark_handed_off(key);
        }
    }
}

/// Waits for room in the mux's send queue and queues `out`; never completes without one.
async fn send_out(sender: &UdpSender, out: Option<&Transmit>) -> Result<(), TrySendError> {
    match out {
        Some(tx) => {
            sender
                .send(Class::Utp, tx.remote, tx.datagram.clone())
                .await
        }
        None => std::future::pending().await,
    }
}

fn pmtu_config(remote: SocketAddr, v6_socket: bool) -> PmtuConfig {
    // Loopback probes up to 16 KiB payloads. Every other peer keeps the 1500-byte link MTU,
    // even with don't-fragment set: probing far above typical Internet MTUs would mostly cost
    // lost probes and RTO waits. Message-size errors from the mux still lower the ceiling.
    if remote.ip().is_loopback() {
        return PmtuConfig::new(MAX_PAYLOAD_SIZE);
    }
    let ip_header = if v6_socket { 40 } else { 20 };
    PmtuConfig::from_link_mtu(LINK_MTU, ip_header).unwrap_or(PmtuConfig::new(SAFE_PAYLOAD_SIZE))
}
