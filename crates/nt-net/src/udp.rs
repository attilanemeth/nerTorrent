//! One asynchronous UDP socket for uTP, DHT and UDP trackers.
//!
//! Bind one mux per address family and port. Spawn [`UdpMux::run`] on the
//! engine runtime and abort that task when the session closes. Incoming
//! queues drop their newest packet when full. Outgoing queue capacity stays
//! charged until the socket accepts or drops the packet.

mod classify;
mod queue;
mod socket;
#[cfg(test)]
mod tests;
mod tracker;

use std::array;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use tokio::sync::{Semaphore, broadcast, mpsc};

use self::classify::{Protocol, classify};
use self::queue::{Inbound, Outbound, ReceiveQueue};
use self::socket::{ReceivePool, Socket};
use self::tracker::{Registration, TrackerTransactions};

pub use self::tracker::{RegisterTrackerError, TrackerTransaction};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Class {
    Utp,
    Dht,
    Tracker,
}

impl Class {
    const ALL: [Self; 3] = [Self::Utp, Self::Dht, Self::Tracker];

    const fn index(self) -> usize {
        self as usize
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    /// Requested SO_RCVBUF and SO_SNDBUF sizes. The OS may cap them.
    /// Defaults to 8 MiB on macOS and 4 MiB elsewhere.
    pub socket_buffer_bytes: usize,
    /// Payload-byte capacity of each receive queue.
    pub receive_queue_bytes: usize,
    /// Total payload-byte capacity across the send queues.
    pub send_queue_bytes: usize,
    /// Bytes each class can enqueue even when other classes use the shared budget.
    pub send_reserved_bytes: usize,
    /// Additional per-class limit on queued messages in each direction.
    pub queue_datagrams_per_class: usize,
    /// Maximum number of simultaneously registered tracker transactions.
    pub tracker_transactions: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            socket_buffer_bytes: if cfg!(target_os = "macos") { 8 } else { 4 } * 1024 * 1024,
            receive_queue_bytes: 1024 * 1024,
            send_queue_bytes: 1024 * 1024,
            send_reserved_bytes: 16 * 1024,
            queue_datagrams_per_class: 1024,
            tracker_transactions: 1024,
        }
    }
}

impl Config {
    fn validate(&self) -> io::Result<()> {
        let max_permits = Semaphore::MAX_PERMITS.min(u32::MAX as usize);
        if self.socket_buffer_bytes == 0
            || self.socket_buffer_bytes > i32::MAX as usize
            || self.receive_queue_bytes == 0
            || self.receive_queue_bytes > max_permits
            || self.send_queue_bytes == 0
            || self.send_queue_bytes > max_permits
            || self.send_reserved_bytes > self.send_queue_bytes / Class::ALL.len()
            || self.queue_datagrams_per_class == 0
            || self.queue_datagrams_per_class > max_permits
            || self.tracker_transactions == 0
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid UDP mux limits",
            ));
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct Datagram {
    pub source: SocketAddr,
    pub payload: Bytes,
}

/// A socket error for a datagram that was accepted into the send queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendFeedback {
    TooLarge {
        dest: SocketAddr,
        /// UDP payload length, in bytes.
        size: usize,
    },
}

#[derive(Debug)]
pub enum ReceiveEvent {
    Datagram(Datagram),
    SendFeedback(SendFeedback),
}

const SEND_FEEDBACK_CAPACITY: usize = 64;

#[derive(Debug)]
pub struct Receivers {
    pub utp: Receiver,
    pub dht: Receiver,
    pub tracker: Receiver,
}

/// Releases the queue's byte budget when a datagram is dequeued.
#[derive(Debug)]
pub struct Receiver(ReceiveQueue, broadcast::Receiver<SendFeedback>);

impl Receiver {
    pub async fn recv(&mut self) -> Option<Datagram> {
        self.0.recv().await.map(|entry| entry.datagram)
    }

    pub fn try_recv(&mut self) -> Result<Datagram, mpsc::error::TryRecvError> {
        self.0.try_recv().map(|entry| entry.datagram)
    }

    /// Receives a datagram or send feedback for this class. Cancel-safe.
    /// The newest 64 feedback events are retained independently of datagrams.
    pub async fn recv_event(&mut self) -> Option<ReceiveEvent> {
        let feedback = async {
            loop {
                match self.1.recv().await {
                    Ok(event) => return Some(event),
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => return None,
                }
            }
        };
        tokio::select! {
            Some(entry) = self.0.recv() => Some(ReceiveEvent::Datagram(entry.datagram)),
            event = feedback => match event {
                Some(event) => Some(ReceiveEvent::SendFeedback(event)),
                None => self.recv().await.map(ReceiveEvent::Datagram),
            },
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ClassStats {
    /// Datagrams accepted by the receive queue.
    pub received: u64,
    /// Classified datagrams rejected by a full or closed receive queue.
    pub receive_dropped: u64,
    /// Datagrams accepted by the socket for transmission.
    pub sent: u64,
    /// Datagrams dropped after a socket send error.
    pub send_errors: u64,
    /// Nonblocking send attempts rejected by the byte budget or a full send queue.
    pub send_backpressure: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StatsSnapshot {
    classes: [ClassStats; 3],
    receive_io_calls: u64,
    pub unknown_dropped: u64,
    pub receive_errors: u64,
}

impl StatsSnapshot {
    pub fn class(&self, class: Class) -> ClassStats {
        self.classes[class.index()]
    }

    /// Counts calls into the socket receive backend, including `WouldBlock`
    /// from batched and ancillary-data reads. One call normally issues one
    /// syscall, but backend-internal retries and readiness checks can differ.
    pub fn receive_io_calls(&self) -> u64 {
        self.receive_io_calls
    }
}

#[derive(Debug, Default)]
struct ClassCounters {
    received: AtomicU64,
    receive_dropped: AtomicU64,
    sent: AtomicU64,
    send_errors: AtomicU64,
    send_backpressure: AtomicU64,
}

#[derive(Debug, Default)]
struct Counters {
    classes: [ClassCounters; 3],
    receive_io_calls: AtomicU64,
    unknown_dropped: AtomicU64,
    receive_errors: AtomicU64,
    receive_slab_bytes: AtomicU64,
    #[cfg(feature = "bench-counters")]
    bench: BenchCounters,
}

#[cfg(feature = "bench-counters")]
#[derive(Debug, Default)]
struct BenchCounters {
    send_io_calls: AtomicU64,
    receive_payload_allocations: AtomicU64,
}

/// Socket and payload allocation counts for isolated benchmarks.
#[cfg(feature = "bench-counters")]
#[derive(Debug, Clone, Copy, Default)]
pub struct BenchCounts {
    /// Send backend invocations, including errors and failed offload attempts.
    pub send_io_calls: u64,
    /// Receive backend invocations. Backend-internal retries may differ.
    pub receive_io_calls: u64,
    /// On-demand receive slabs with their shared owners, plus compact payload copies.
    pub receive_payload_allocations: u64,
}

/// A clonable stats handle that remains readable after the socket task stops.
#[derive(Clone, Debug, Default)]
pub struct Stats(Arc<Counters>);

impl Stats {
    /// Backing bytes of active and parked receive slabs while the mux is running.
    pub fn receive_slab_bytes(&self) -> u64 {
        self.0.receive_slab_bytes.load(Ordering::Relaxed)
    }

    /// Reads per-mux cumulative counters, independently of in-flight updates.
    #[cfg(feature = "bench-counters")]
    pub fn bench_counts(&self) -> BenchCounts {
        BenchCounts {
            send_io_calls: self.0.bench.send_io_calls.load(Ordering::Relaxed),
            receive_io_calls: self.0.receive_io_calls.load(Ordering::Relaxed),
            receive_payload_allocations: self
                .0
                .bench
                .receive_payload_allocations
                .load(Ordering::Relaxed),
        }
    }

    /// Reads counters independently while I/O may be updating them.
    pub fn snapshot(&self) -> StatsSnapshot {
        StatsSnapshot {
            classes: self.0.classes.each_ref().map(|class| ClassStats {
                received: class.received.load(Ordering::Relaxed),
                receive_dropped: class.receive_dropped.load(Ordering::Relaxed),
                sent: class.sent.load(Ordering::Relaxed),
                send_errors: class.send_errors.load(Ordering::Relaxed),
                send_backpressure: class.send_backpressure.load(Ordering::Relaxed),
            }),
            receive_io_calls: self.0.receive_io_calls.load(Ordering::Relaxed),
            unknown_dropped: self.0.unknown_dropped.load(Ordering::Relaxed),
            receive_errors: self.0.receive_errors.load(Ordering::Relaxed),
        }
    }

    fn class(&self, class: Class) -> &ClassCounters {
        &self.0.classes[class.index()]
    }
}

#[derive(Clone, Debug)]
pub struct UdpSender {
    outbound: Outbound,
    tracker: mpsc::Sender<Registration>,
    stats: Stats,
    is_ipv6: bool,
    may_fragment: bool,
}

/// A rejected send returns ownership of the original payload.
#[derive(Debug, Eq, PartialEq)]
pub enum TrySendError {
    Full(Bytes),
    Closed(Bytes),
    TooLarge(Bytes),
    WrongAddressFamily(Bytes),
}

impl UdpSender {
    /// Whether the socket may fragment outgoing IP packets.
    pub fn may_fragment(&self) -> bool {
        self.may_fragment
    }

    /// Tries to queue a datagram immediately. Even a zero-byte datagram consumes one byte.
    pub fn try_send(
        &self,
        class: Class,
        dest: SocketAddr,
        payload: Bytes,
    ) -> Result<(), TrySendError> {
        let payload = self.validate_send(dest, payload)?;
        let result = self.outbound.try_send(class, dest, payload);
        if matches!(result, Err(TrySendError::Full(_))) {
            self.stats
                .class(class)
                .send_backpressure
                .fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    /// Waits for queue capacity and enqueues one datagram. Success means it
    /// was queued for transmission. Dropping a pending send releases its
    /// payload without enqueuing it or holding queue capacity.
    ///
    /// A packet that can never fit in its class's reserved and shared budget
    /// returns `TooLarge` immediately. The socket serves queued classes in
    /// round-robin batches. Waiting producers compete with `try_send` and
    /// each other for free capacity. Admission is best-effort, with no FIFO
    /// guarantee among waiters. Smaller packets can pass a waiting large one.
    pub async fn send(
        &self,
        class: Class,
        dest: SocketAddr,
        payload: Bytes,
    ) -> Result<(), TrySendError> {
        let payload = self.validate_send(dest, payload)?;
        self.outbound.send(class, dest, payload).await
    }

    fn validate_send(&self, dest: SocketAddr, payload: Bytes) -> Result<Bytes, TrySendError> {
        if dest.is_ipv6() != self.is_ipv6 {
            return Err(TrySendError::WrongAddressFamily(payload));
        }
        let max_payload = if self.is_ipv6 { 65_527 } else { 65_507 };
        if payload.len() > max_payload {
            return Err(TrySendError::TooLarge(payload));
        }
        Ok(payload)
    }

    /// Registers a tracker endpoint and BEP 15 transaction before sending its request.
    ///
    /// The mux task must be running. Keep the returned guard until the tracker
    /// client validates a response, cancels the request or times out. Retries
    /// for the same request may reuse the guard.
    pub async fn register_tracker(
        &self,
        source: SocketAddr,
        transaction_id: u32,
    ) -> Result<TrackerTransaction, RegisterTrackerError> {
        if source.is_ipv6() != self.is_ipv6 {
            return Err(RegisterTrackerError::WrongAddressFamily);
        }
        Registration::register(&self.tracker, source, transaction_id).await
    }
}

#[derive(Debug)]
pub struct UdpMux {
    socket: Socket,
    sender: UdpSender,
    inbound: [Inbound; 3],
    outgoing: queue::SendQueues,
    registrations: mpsc::Receiver<Registration>,
    transactions: TrackerTransactions,
}

impl UdpMux {
    /// Binds a nonblocking socket. Call from a Tokio runtime with I/O enabled.
    pub fn bind(addr: SocketAddr, config: Config) -> io::Result<(Self, Receivers)> {
        Self::bind_with(addr, config, |_| Ok(()))
    }

    /// Configures the raw socket before binding it.
    pub fn bind_with(
        addr: SocketAddr,
        config: Config,
        configure: impl FnOnce(&socket2::Socket) -> io::Result<()>,
    ) -> io::Result<(Self, Receivers)> {
        config.validate()?;
        let socket = Socket::bind(addr, config.socket_buffer_bytes, configure)?;
        let (outbound, outgoing) = Outbound::new(&config);
        let (tracker, registrations) = mpsc::channel(config.tracker_transactions.min(64));
        let sender = UdpSender {
            outbound,
            tracker,
            stats: Stats::default(),
            is_ipv6: addr.is_ipv6(),
            may_fragment: socket.may_fragment(),
        };
        let [
            (utp_inbound, utp),
            (dht_inbound, dht),
            (tracker_inbound, tracker),
        ] = array::from_fn(|_| Inbound::new(&config));
        let mux = Self {
            socket,
            sender,
            inbound: [utp_inbound, dht_inbound, tracker_inbound],
            outgoing,
            registrations,
            transactions: TrackerTransactions::new(config.tracker_transactions),
        };
        Ok((mux, Receivers { utp, dht, tracker }))
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.socket.local_addr()
    }

    pub fn sender(&self) -> UdpSender {
        self.sender.clone()
    }

    pub fn stats(&self) -> Stats {
        self.sender.stats.clone()
    }

    /// Runs the socket until cancelled or until a fatal receive error occurs.
    pub async fn run(mut self) -> io::Result<()> {
        let stats = &self.sender.stats;
        let mut buffers = ReceivePool::new();
        let _slab_accounting = buffers.account_slabs(stats);
        let receive = async {
            loop {
                tokio::select! {
                    result = buffers.receive(&self.socket, &self.inbound, &self.transactions, stats) => {
                        if let Err(err) = result {
                            stats.0.receive_errors.fetch_add(1, Ordering::Relaxed);
                            if !socket::transient_receive_error(&err) {
                                return Err(err);
                            }
                        }
                    }
                    Some(registration) = self.registrations.recv() => {
                        self.transactions.register(registration);
                    }
                }
                tokio::task::consume_budget().await;
            }
        };
        tokio::select! {
            result = receive => result,
            () = self.socket.send_loop(&mut self.outgoing, stats, &self.inbound) => Ok(()),
        }
    }
}

fn incoming_class(
    packet: &[u8],
    source: SocketAddr,
    transactions: &TrackerTransactions,
) -> Option<Class> {
    match classify(packet)? {
        Protocol::Utp => Some(Class::Utp),
        Protocol::Dht => Some(Class::Dht),
        Protocol::Tracker(id) => transactions.contains(source, id).then_some(Class::Tracker),
    }
}
