use std::array;
use std::io::{self, IoSliceMut};
use std::net::{SocketAddr, UdpSocket as StdUdpSocket};
use std::sync::atomic::Ordering;

use bytes::{Bytes, BytesMut};
use quinn_udp::{BATCH_SIZE, RecvMeta, Transmit, UdpSocketState};
use socket2::{Domain, Protocol, SockRef, Socket as RawSocket, Type};
use tokio::io::Interest;
use tokio::net::UdpSocket;
use tokio::sync::broadcast;

use super::queue::{Inbound, SEND_BATCH, SendPacket, SendQueues};
use super::tracker::TrackerTransactions;
use super::{Class, ClassCounters, Datagram, SendFeedback, Stats, incoming_class};

// Covers a full UDP datagram and a normal UDP GRO aggregate.
const RECEIVE_WINDOW: usize = 64 * 1024;
// macOS normally returns one datagram per recvmsg. Bound work before the
// task rechecks sends, tracker registrations and Tokio's cooperative budget.
const DRAIN_READS: usize = if cfg!(target_os = "macos") { 32 } else { 1 };
// Pack successive receives into each slab, leaving a full write window at
// the tail. The spare budget remains 2 MiB per mux.
const RECEIVE_SLAB_BYTES: usize = 2 * RECEIVE_WINDOW;
const SPARE_RECEIVE_SLABS: usize = 16;
const MAX_GSO_BYTES: usize = 65_507;

#[derive(Debug)]
pub(super) struct Socket {
    io: UdpSocket,
    state: Option<UdpSocketState>,
    local_addr: SocketAddr,
}

impl Socket {
    pub(super) fn bind(
        addr: SocketAddr,
        buffer_bytes: usize,
        configure: impl FnOnce(&RawSocket) -> io::Result<()>,
    ) -> io::Result<Self> {
        let raw = RawSocket::new(Domain::for_address(addr), Type::DGRAM, Some(Protocol::UDP))?;
        if addr.is_ipv6() {
            raw.set_only_v6(true)?;
        }
        configure(&raw)?;
        raw.bind(&addr.into())?;
        raw.set_nonblocking(true)?;
        let socket: StdUdpSocket = raw.into();
        let local_addr = socket.local_addr()?;
        let state = match UdpSocketState::new((&socket).into()) {
            Ok(state) => Some(state),
            Err(err) if err.kind() == io::ErrorKind::Unsupported => None,
            Err(err) => return Err(err),
        };

        let raw = SockRef::from(&socket);
        configure_buffer(buffer_bytes, raw.recv_buffer_size(), |size| {
            raw.set_recv_buffer_size(size)
        });
        configure_buffer(buffer_bytes, raw.send_buffer_size(), |size| match &state {
            Some(state) => state.set_send_buffer_size((&socket).into(), size),
            None => raw.set_send_buffer_size(size),
        });

        // No transmitted ECN bits, and no ECN feedback is passed to consumers.
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if addr.is_ipv6() {
            let _ = raw.set_recv_tclass_v6(false);
        } else {
            let _ = raw.set_recv_tos_v4(false);
        }

        Ok(Self {
            io: UdpSocket::from_std(socket)?,
            state,
            local_addr,
        })
    }

    pub(super) fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub(super) fn may_fragment(&self) -> bool {
        self.state.as_ref().is_none_or(UdpSocketState::may_fragment)
    }

    pub(super) async fn send_loop(
        &self,
        queues: &mut SendQueues,
        stats: &Stats,
        inbound: &[Inbound; 3],
    ) {
        let mut batch = Vec::with_capacity(SEND_BATCH);
        let mut writer = BatchWriter::default();
        loop {
            let class = queues.next_batch(&mut batch).await;
            let counters = stats.class(class);
            let feedback = &inbound[class.index()].feedback;
            while !batch.is_empty() {
                let result = self
                    .io
                    .async_io(Interest::WRITABLE, || {
                        send_ready(queues, class, &mut batch, counters, feedback, |packets| {
                            writer.send(
                                self,
                                packets,
                                #[cfg(feature = "bench-counters")]
                                stats,
                            )
                        })
                    })
                    .await;
                match result {
                    Ok(()) => {}
                    Err(err) if err.kind() == io::ErrorKind::Interrupted => {
                        tokio::task::consume_budget().await;
                    }
                    Err(_) => {
                        // Readiness itself can fail before the send closure runs.
                        counters.send_errors.fetch_add(1, Ordering::Relaxed);
                        queues.release_prefix(class, &mut batch, 1);
                    }
                }
            }
            tokio::task::consume_budget().await;
        }
    }

    fn send_one(&self, packet: &SendPacket) -> io::Result<usize> {
        if let Some(state) = &self.state
            && !packet.payload.is_empty()
        {
            return self
                .send_transmit(state, packet.dest, &packet.payload, None)
                .map(|()| 1);
        }
        SockRef::from(&self.io)
            .send_to(&packet.payload, &packet.dest.into())
            .map(|_| 1)
    }

    fn send_transmit(
        &self,
        state: &UdpSocketState,
        dest: SocketAddr,
        contents: &[u8],
        segment_size: Option<usize>,
    ) -> io::Result<()> {
        state.try_send(
            (&self.io).into(),
            &Transmit {
                destination: dest,
                ecn: None,
                contents,
                segment_size,
                src_ip: None,
            },
        )
    }
}

fn configure_buffer(
    requested: usize,
    system: io::Result<usize>,
    set: impl Fn(usize) -> io::Result<()>,
) {
    if set(requested).is_ok() {
        return;
    }
    // Some OSes reject sizes above their cap. Find the largest accepted
    // increase while retaining the existing buffer as the lower bound.
    let mut low = system.unwrap_or(0);
    let mut high = requested;
    while high.saturating_sub(low) > 1 {
        let size = low + (high - low) / 2;
        if set(size).is_ok() {
            low = size;
        } else {
            high = size;
        }
    }
}

fn send_ready(
    queues: &SendQueues,
    class: Class,
    batch: &mut Vec<SendPacket>,
    counters: &ClassCounters,
    feedback: &broadcast::Sender<SendFeedback>,
    mut send: impl FnMut(&[SendPacket]) -> io::Result<usize>,
) -> io::Result<()> {
    let mut sent = 0;
    let mut dropped = 0;
    let result = loop {
        let remaining = &batch[sent + dropped..];
        if remaining.is_empty() {
            break Ok(());
        }
        match send(remaining) {
            Ok(count) => sent += count,
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) =>
            {
                break Err(err);
            }
            Err(err) => {
                if quinn_udp::is_msg_size_err(&err) {
                    let packet = &remaining[0];
                    let _ = feedback.send(SendFeedback::TooLarge {
                        dest: packet.dest,
                        size: packet.payload.len(),
                    });
                }
                dropped += 1;
            }
        }
    };
    if sent > 0 {
        counters.sent.fetch_add(sent as u64, Ordering::Relaxed);
    }
    if dropped > 0 {
        counters
            .send_errors
            .fetch_add(dropped as u64, Ordering::Relaxed);
    }
    // Return the completed prefix together, including when the socket stops
    // accepting packets and async_io must wait for another readiness event.
    if sent + dropped > 0 {
        queues.release_prefix(class, batch, sent + dropped);
    }
    result
}

pub(super) fn transient_receive_error(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkUnreachable
            | io::ErrorKind::Interrupted
    )
}

#[derive(Default)]
struct BatchWriter {
    segmented: Vec<u8>,
    #[cfg(target_os = "linux")]
    mmsg_unavailable: bool,
}

impl BatchWriter {
    fn send(
        &mut self,
        socket: &Socket,
        batch: &[SendPacket],
        #[cfg(feature = "bench-counters")] stats: &Stats,
    ) -> io::Result<usize> {
        let first = &batch[0];
        if let Some(state) = &socket.state
            && batch.len() > 1
            && !first.payload.is_empty()
        {
            let size = first.payload.len();
            let limit = state.max_gso_segments().min(MAX_GSO_BYTES / size);
            let count = equal_segment_prefix(batch, size, limit);
            if count > 1 {
                self.segmented.clear();
                for packet in &batch[..count] {
                    self.segmented.extend_from_slice(&packet.payload);
                }
                #[cfg(feature = "bench-counters")]
                stats.0.bench.send_io_calls.fetch_add(1, Ordering::Relaxed);
                match socket.send_transmit(state, first.dest, &self.segmented, Some(size)) {
                    Ok(()) => return Ok(count),
                    Err(err)
                        if matches!(
                            err.kind(),
                            io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                        ) =>
                    {
                        return Err(err);
                    }
                    // A route or driver may reject offload. Retry the same
                    // datagrams individually before reporting any send error.
                    Err(_) => {}
                }
            }
        }

        #[cfg(target_os = "linux")]
        if batch.len() > 1 && !self.mmsg_unavailable {
            use rustix::io::Errno;

            #[cfg(feature = "bench-counters")]
            stats.0.bench.send_io_calls.fetch_add(1, Ordering::Relaxed);
            match send_many(&socket.io, batch) {
                Err(Errno::NOSYS | Errno::OPNOTSUPP | Errno::PERM) => self.mmsg_unavailable = true,
                result => return result.map_err(Into::into),
            }
        }

        #[cfg(feature = "bench-counters")]
        stats.0.bench.send_io_calls.fetch_add(1, Ordering::Relaxed);
        socket.send_one(first)
    }
}

fn equal_segment_prefix(batch: &[SendPacket], size: usize, limit: usize) -> usize {
    let destination = batch[0].dest;
    batch
        .iter()
        .take(limit)
        .take_while(|packet| packet.dest == destination && packet.payload.len() == size)
        .count()
}

#[cfg(target_os = "linux")]
fn send_many(socket: &UdpSocket, batch: &[SendPacket]) -> rustix::io::Result<usize> {
    use rustix::net::{MMsgHdr, SendAncillaryBuffer, SendFlags, SocketAddrAny, sendmmsg};
    use std::io::IoSlice;

    let destinations: [_; SEND_BATCH] =
        array::from_fn(|i| SocketAddrAny::from(batch.get(i).unwrap_or(&batch[0]).dest));
    let buffers: [_; SEND_BATCH] = array::from_fn(|i| {
        [IoSlice::new(
            batch.get(i).map_or(&[], |packet| packet.payload.as_ref()),
        )]
    });
    let mut control: [_; SEND_BATCH] = array::from_fn(|_| SendAncillaryBuffer::default());
    let mut messages = control
        .each_mut()
        .into_iter()
        .zip(&destinations)
        .zip(&buffers)
        .map(|((control, dest), data)| MMsgHdr::new_with_addr(dest, data, control));
    let mut headers: [_; SEND_BATCH] =
        array::from_fn(|_| messages.next().expect("fixed batch length"));
    sendmmsg(socket, &mut headers[..batch.len()], SendFlags::DONTWAIT)
}

pub(super) struct ReceivePool {
    buffers: [BytesMut; BATCH_SIZE],
    meta: [RecvMeta; BATCH_SIZE],
    spares: SpareSlabs,
    batch_unavailable: bool,
    #[cfg(target_os = "linux")]
    control: Vec<u8>,
}

/// Clears the published slab count on cancellation or socket failure.
pub(super) struct SlabAccounting<'a> {
    stats: &'a Stats,
}

impl Drop for SlabAccounting<'_> {
    fn drop(&mut self) {
        self.stats.0.receive_slab_bytes.store(0, Ordering::Relaxed);
    }
}

impl ReceivePool {
    pub(super) fn account_slabs<'a>(&self, stats: &'a Stats) -> SlabAccounting<'a> {
        self.publish_slab_bytes(stats);
        SlabAccounting { stats }
    }

    fn publish_slab_bytes(&self, stats: &Stats) {
        let bytes = (BATCH_SIZE + self.spares.parked.len()) * RECEIVE_SLAB_BYTES;
        stats
            .0
            .receive_slab_bytes
            .store(bytes as u64, Ordering::Relaxed);
    }

    pub(super) fn new() -> Self {
        Self {
            buffers: array::from_fn(|_| receive_slab()),
            meta: [RecvMeta::default(); BATCH_SIZE],
            spares: SpareSlabs::default(),
            batch_unavailable: false,
            #[cfg(target_os = "linux")]
            // Packet info, timestamp, traffic class and GRO stride.
            control: nix::cmsg_space!(
                nix::libc::in6_pktinfo,
                nix::libc::timespec,
                nix::libc::c_int,
                nix::libc::c_int
            ),
        }
    }

    pub(super) async fn receive(
        &mut self,
        socket: &Socket,
        queues: &[Inbound; 3],
        transactions: &TrackerTransactions,
        stats: &Stats,
    ) -> io::Result<()> {
        let dispatch = |pool: &mut Self, count| pool.dispatch(count, queues, transactions, stats);
        if let Some(state) = &socket.state {
            return self
                .receive_with(
                    socket,
                    stats,
                    |bufs, meta| state.recv((&socket.io).into(), bufs, meta),
                    dispatch,
                )
                .await;
        }
        let count = self.read_single(socket, stats).await?;
        dispatch(self, count);
        Ok(())
    }

    async fn receive_with(
        &mut self,
        socket: &Socket,
        stats: &Stats,
        mut recv: impl FnMut(&mut [IoSliceMut<'_>], &mut [RecvMeta]) -> io::Result<usize>,
        mut dispatch: impl FnMut(&mut Self, usize),
    ) -> io::Result<()> {
        if !self.batch_unavailable {
            let result = socket
                .io
                .async_io(Interest::READABLE, || {
                    self.drain(DRAIN_READS, stats, &mut recv, &mut dispatch)
                })
                .await;
            match result {
                Err(err) if batching_unavailable(&err) => {
                    // Android can enable GRO, but only the Linux fallback decodes its strides.
                    #[cfg(target_os = "android")]
                    if socket
                        .state
                        .as_ref()
                        .is_some_and(|state| state.gro_segments() > 1)
                    {
                        return Err(err);
                    }
                    // Consume the batch error and retry via the single-read path now.
                    self.batch_unavailable = true;
                }
                result => return result,
            }
        }
        let count = self.read_single(socket, stats).await?;
        dispatch(self, count);
        Ok(())
    }

    fn drain(
        &mut self,
        limit: usize,
        stats: &Stats,
        mut recv: impl FnMut(&mut [IoSliceMut<'_>], &mut [RecvMeta]) -> io::Result<usize>,
        mut dispatch: impl FnMut(&mut Self, usize),
    ) -> io::Result<()> {
        for _ in 0..limit {
            let mut bufs = self
                .buffers
                .each_mut()
                .map(|buf| IoSliceMut::new(&mut buf[..RECEIVE_WINDOW]));
            stats.0.receive_io_calls.fetch_add(1, Ordering::Relaxed);
            let count = recv(&mut bufs, &mut self.meta)?;
            // Deliver before reusing slabs or returning WouldBlock to Tokio.
            // Cancellation while waiting for readiness cannot undo a read.
            dispatch(self, count);
        }
        Ok(())
    }

    async fn read_single(&mut self, socket: &Socket, stats: &Stats) -> io::Result<usize> {
        #[cfg(target_os = "linux")]
        if socket
            .state
            .as_ref()
            .is_some_and(|state| state.gro_segments() > 1)
        {
            // A single recvmsg retains the stride for any coalesced datagrams.
            return socket
                .io
                .async_io(Interest::READABLE, || {
                    stats.0.receive_io_calls.fetch_add(1, Ordering::Relaxed);
                    recv_single_gro(
                        &socket.io,
                        &mut self.buffers[0][..RECEIVE_WINDOW],
                        &mut self.control,
                        &mut self.meta[0],
                    )
                })
                .await;
        }

        // On Windows, quinn-udp reports a GRO capacity of 64 even though receive
        // coalescing is opt-in and the mux leaves it disabled.
        let result = socket
            .io
            .recv_from(&mut self.buffers[0][..RECEIVE_WINDOW])
            .await;
        stats.0.receive_io_calls.fetch_add(1, Ordering::Relaxed);
        let (len, addr) = result?;
        self.meta[0] = receive_meta(addr, len, len);
        Ok(1)
    }

    fn dispatch(
        &mut self,
        count: usize,
        queues: &[Inbound; 3],
        transactions: &TrackerTransactions,
        stats: &Stats,
    ) {
        let parked_before = self.spares.parked.len();
        for (buffer, meta) in self.buffers.iter_mut().zip(&self.meta).take(count) {
            dispatch_buffer(buffer, meta, &mut self.spares, queues, transactions, stats);
        }
        if self.spares.parked.len() != parked_before {
            self.publish_slab_bytes(stats);
        }
    }
}

fn batching_unavailable(err: &io::Error) -> bool {
    match (err.kind(), err.raw_os_error()) {
        (io::ErrorKind::Unsupported, _) => true,
        #[cfg(target_os = "linux")]
        (_, Some(nix::libc::ENOSYS | nix::libc::EPERM | nix::libc::EOPNOTSUPP)) => true,
        // quinn-udp forwards WSARecvMsg errors. WSAEINVAL is eligible here
        // because this receive path uses an already-bound UDP socket.
        // ERROR_NOT_SUPPORTED, WSAEINVAL, WSAENOPROTOOPT, WSAEOPNOTSUPP.
        #[cfg(windows)]
        (_, Some(50 | 10_022 | 10_042 | 10_045)) => true,
        _ => false,
    }
}

fn receive_meta(addr: SocketAddr, len: usize, stride: usize) -> RecvMeta {
    let mut meta = RecvMeta::default();
    meta.addr = addr;
    meta.len = len;
    meta.stride = stride;
    meta
}

#[cfg(target_os = "linux")]
fn recv_single_gro(
    socket: &UdpSocket,
    buffer: &mut [u8],
    control: &mut [u8],
    meta: &mut RecvMeta,
) -> io::Result<usize> {
    use nix::sys::socket::{ControlMessageOwned, MsgFlags, SockaddrStorage, recvmsg};
    use std::os::fd::AsRawFd;

    let mut bufs = [IoSliceMut::new(buffer)];
    let message = recvmsg::<SockaddrStorage>(
        socket.as_raw_fd(),
        &mut bufs,
        Some(control),
        MsgFlags::MSG_DONTWAIT,
    )?;
    let addr = message.address.and_then(|addr| {
        addr.as_sockaddr_in()
            .copied()
            .map(SocketAddr::from)
            .or_else(|| addr.as_sockaddr_in6().copied().map(SocketAddr::from))
    });
    // Mark unusable records as drops, even when only the control data is truncated.
    *meta = RecvMeta::default();
    if let Some(addr) = addr
        && !message
            .flags
            .intersects(MsgFlags::MSG_TRUNC | MsgFlags::MSG_CTRUNC)
    {
        let stride = message
            .cmsgs()?
            .find_map(|cmsg| match cmsg {
                ControlMessageOwned::UdpGroSegments(stride) => Some(stride.max(0) as usize),
                _ => None,
            })
            .unwrap_or(message.bytes);
        *meta = receive_meta(addr, message.bytes, stride);
    }
    Ok(1)
}

fn receive_slab() -> BytesMut {
    BytesMut::zeroed(RECEIVE_SLAB_BYTES)
}

#[derive(Default)]
struct SpareSlabs {
    parked: Vec<BytesMut>,
}

impl SpareSlabs {
    fn freeze(
        &mut self,
        active: &mut BytesMut,
        len: usize,
        #[cfg(feature = "bench-counters")] stats: &Stats,
    ) -> Option<Bytes> {
        if active.len() - len >= RECEIVE_WINDOW {
            return Some(active.split_to(len).freeze());
        }

        let next = if let Some(index) = self
            .parked
            .iter_mut()
            .position(|slab| slab.try_reclaim(RECEIVE_SLAB_BYTES))
        {
            let mut slab = self.parked.swap_remove(index);
            slab.resize(RECEIVE_SLAB_BYTES, 0);
            slab
        } else if self.parked.len() < SPARE_RECEIVE_SLABS {
            #[cfg(feature = "bench-counters")]
            stats
                .0
                .bench
                .receive_payload_allocations
                .fetch_add(2, Ordering::Relaxed); // slab and its first split's shared owner
            receive_slab()
        } else {
            return None;
        };
        let mut old = std::mem::replace(active, next);
        let frozen = old.split_to(len).freeze();
        // No remaining data needs to move when the last slice is released.
        old.clear();
        self.parked.push(old);
        Some(frozen)
    }
}

fn dispatch_buffer(
    buffer: &mut BytesMut,
    meta: &RecvMeta,
    spares: &mut SpareSlabs,
    queues: &[Inbound; 3],
    transactions: &TrackerTransactions,
    stats: &Stats,
) {
    if meta.len == 0 || meta.len >= RECEIVE_WINDOW || meta.len > buffer.len() || meta.stride == 0 {
        stats.0.unknown_dropped.fetch_add(1, Ordering::Relaxed);
        return;
    }

    let mut frozen: Option<Bytes> = None;
    for start in (0..meta.len).step_by(meta.stride) {
        let end = start + meta.stride.min(meta.len - start);
        let data = frozen.as_deref().unwrap_or(buffer);
        let Some(class) = incoming_class(&data[start..end], meta.addr, transactions) else {
            stats.0.unknown_dropped.fetch_add(1, Ordering::Relaxed);
            continue;
        };

        let counters = stats.class(class);
        let accepted = queues[class.index()].try_send(end - start, || {
            if frozen.is_none() {
                frozen = spares.freeze(
                    buffer,
                    meta.len,
                    #[cfg(feature = "bench-counters")]
                    stats,
                );
            }
            let payload = match &mut frozen {
                // The common single-datagram receive already has the exact
                // bounds. Hand off its reference without another slice.
                Some(bytes) if end - start == meta.len => std::mem::take(bytes),
                Some(bytes) => bytes.slice(start..end),
                // With every spare retained, keep this receive window and
                // copy only the accepted datagram.
                None => {
                    #[cfg(feature = "bench-counters")]
                    stats
                        .0
                        .bench
                        .receive_payload_allocations
                        .fetch_add(1, Ordering::Relaxed);
                    Bytes::copy_from_slice(&buffer[start..end])
                }
            };
            Datagram {
                source: meta.addr,
                payload,
            }
        });
        if accepted {
            counters.received.fetch_add(1, Ordering::Relaxed);
        } else {
            counters.receive_dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddr};
    use std::time::Duration;

    use super::*;
    use crate::udp::{Config, Outbound, TrySendError};

    #[test]
    fn receive_slab_gauge_clears_on_mux_exit() {
        let stats = Stats::default();
        let pool = ReceivePool::new();
        let accounting = pool.account_slabs(&stats);
        assert_eq!(
            stats.receive_slab_bytes(),
            (BATCH_SIZE * RECEIVE_SLAB_BYTES) as u64,
        );
        drop(accounting);
        assert_eq!(stats.receive_slab_bytes(), 0);
    }

    #[test]
    fn classifies_batch_receive_capability_errors() {
        assert!(batching_unavailable(&io::ErrorKind::Unsupported.into()));
        for kind in [
            io::ErrorKind::WouldBlock,
            io::ErrorKind::Interrupted,
            io::ErrorKind::PermissionDenied,
            io::ErrorKind::InvalidInput,
            io::ErrorKind::ConnectionReset,
        ] {
            assert!(!batching_unavailable(&kind.into()), "{kind:?}");
        }

        #[cfg(target_os = "linux")]
        for code in [nix::libc::ENOSYS, nix::libc::EPERM, nix::libc::EOPNOTSUPP] {
            assert!(
                batching_unavailable(&io::Error::from_raw_os_error(code)),
                "{code}"
            );
        }
        #[cfg(windows)]
        for code in [50, 10_022, 10_042, 10_045] {
            assert!(
                batching_unavailable(&io::Error::from_raw_os_error(code)),
                "{code}"
            );
        }
    }

    #[tokio::test]
    async fn unavailable_batch_receive_switches_to_single_reads() {
        let failures = [
            io::Error::from(io::ErrorKind::Unsupported),
            #[cfg(target_os = "linux")]
            io::Error::from_raw_os_error(nix::libc::ENOSYS),
            #[cfg(target_os = "linux")]
            io::Error::from_raw_os_error(nix::libc::EPERM),
            #[cfg(windows)]
            io::Error::from_raw_os_error(10_022), // WSAEINVAL
        ];

        let local = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let peer = UdpSocket::bind(local).await.expect("UDP peer");
        let source = peer.local_addr().expect("peer address");
        for err in failures {
            let socket = Socket::bind(local, 256 * 1024, |_| Ok(())).expect("UDP receiver");
            let mut pool = ReceivePool::new();
            let mut failure = Some(err);
            for payload in [b"da", b"db"] {
                peer.send_to(payload, socket.local_addr())
                    .await
                    .expect("send to mux");
                let mut dispatched = false;
                tokio::time::timeout(
                    Duration::from_secs(3),
                    pool.receive_with(
                        &socket,
                        &Stats::default(),
                        |_, _| Err(failure.take().expect("batch receive tried only once")),
                        |pool, count| {
                            assert_eq!(count, 1);
                            assert_eq!(pool.meta[0].addr, source);
                            assert_eq!(pool.meta[0].stride, payload.len());
                            assert_eq!(&pool.buffers[0][..pool.meta[0].len], payload);
                            dispatched = true;
                        },
                    ),
                )
                .await
                .expect("timely fallback")
                .expect("single receive");
                assert!(dispatched);
            }
            assert!(failure.is_none());
        }
    }

    #[test]
    fn drain_dispatches_in_order_up_to_the_limit_or_would_block() {
        let [(utp, _), (dht, mut dht_rx), (tracker, _)] =
            array::from_fn(|_| Inbound::new(&Config::default()));
        let queues = [utp, dht, tracker];
        let stats = Stats::default();
        let transactions = TrackerTransactions::new(1);
        let source = SocketAddr::from((Ipv4Addr::LOCALHOST, 1234));
        let mut packets = [b"da", b"db", b"dc"].into_iter();
        let mut recv = |bufs: &mut [IoSliceMut<'_>], meta: &mut [RecvMeta]| {
            let payload = packets
                .next()
                .ok_or_else(|| io::Error::from(io::ErrorKind::WouldBlock))?;
            bufs[0][..payload.len()].copy_from_slice(payload);
            meta[0] = receive_meta(source, payload.len(), payload.len());
            Ok(1)
        };
        let dispatch = |pool: &mut ReceivePool, count| {
            pool.dispatch(count, &queues, &transactions, &stats);
        };
        let mut pool = ReceivePool::new();

        pool.drain(2, &stats, &mut recv, dispatch)
            .expect("batch limit reached");
        assert_eq!(stats.snapshot().receive_io_calls(), 2);
        for expected in [b"da", b"db"] {
            let datagram = dht_rx.try_recv().expect("dispatched datagram");
            assert_eq!(datagram.source, source);
            assert_eq!(datagram.payload, expected.as_slice());
        }
        assert!(dht_rx.try_recv().is_err());

        let err = pool
            .drain(2, &stats, recv, dispatch)
            .expect_err("socket became empty");
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
        assert_eq!(stats.snapshot().receive_io_calls(), 4);
        assert_eq!(
            dht_rx.try_recv().expect("last datagram").payload,
            b"dc".as_slice()
        );
        assert!(dht_rx.try_recv().is_err());
    }

    #[test]
    fn buffer_configuration_approaches_a_rejecting_kernel_cap() {
        use std::cell::Cell;

        let cap = 5 * 1024 * 1024;
        let actual = Cell::new(4 * 1024 * 1024);
        configure_buffer(8 * 1024 * 1024, Ok(actual.get()), |size| {
            if size > cap {
                return Err(io::Error::from(io::ErrorKind::InvalidInput));
            }
            actual.set(size);
            Ok(())
        });
        assert_eq!(actual.get(), cap);
    }

    #[test]
    fn buffer_configuration_retries_small_increases() {
        use std::cell::Cell;

        let actual = Cell::new(8 * 1024);
        let cap = 32 * 1024;
        configure_buffer(64 * 1024, Ok(actual.get()), |size| {
            if size > cap {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            actual.set(size);
            Ok(())
        });
        assert_eq!(actual.get(), cap);
    }

    #[tokio::test]
    async fn partial_send_releases_only_completed_packets_before_retry() {
        let class = Class::Dht;
        let dest = SocketAddr::from((Ipv4Addr::LOCALHOST, 1234));
        for retry in [io::ErrorKind::WouldBlock, io::ErrorKind::Interrupted] {
            let (outbound, mut queues) = Outbound::new(&Config {
                send_queue_bytes: 3,
                send_reserved_bytes: 0,
                ..Config::default()
            });
            for payload in [b"a", b"b", b"c"] {
                outbound
                    .try_send(class, dest, Bytes::from_static(payload))
                    .expect("fill send budget");
            }
            let mut batch = Vec::new();
            assert_eq!(queues.next_batch(&mut batch).await, class);

            let stats = Stats::default();
            let counters = stats.class(class);
            let (feedback, mut events) = broadcast::channel(1);
            let mut outcomes =
                [Ok(1), Err(io::ErrorKind::ConnectionRefused), Err(retry)].into_iter();
            let result = send_ready(&queues, class, &mut batch, counters, &feedback, |_| {
                outcomes.next().expect("send attempt").map_err(Into::into)
            });
            assert_eq!(result.expect_err("retry required").kind(), retry);
            assert_eq!(batch.len(), 1);
            assert_eq!(batch[0].payload, b"c".as_slice());
            assert_eq!(stats.snapshot().class(class).sent, 1);
            assert_eq!(stats.snapshot().class(class).send_errors, 1);
            assert_eq!(
                events.try_recv(),
                Err(broadcast::error::TryRecvError::Empty)
            );

            outbound
                .try_send(class, dest, Bytes::from_static(b"de"))
                .expect("two bytes returned before retry");
            let last = Bytes::from_static(b"f");
            assert_eq!(
                outbound.try_send(class, dest, last.clone()),
                Err(TrySendError::Full(last.clone()))
            );
            send_ready(&queues, class, &mut batch, counters, &feedback, |packets| {
                Ok(packets.len())
            })
            .expect("retry sends remaining packet");
            assert!(batch.is_empty());
            assert_eq!(stats.snapshot().class(class).sent, 2);
            outbound
                .try_send(class, dest, last)
                .expect("remaining byte returned after retry");
        }
    }

    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    #[tokio::test]
    async fn message_size_errors_report_the_failed_datagram_and_drop_oldest_feedback() {
        use super::super::{ReceiveEvent, SEND_FEEDBACK_CAPACITY};

        // Native socket error values, as recognized by quinn-udp.
        #[cfg(target_os = "macos")]
        const MSG_SIZE: i32 = 40;
        #[cfg(target_os = "linux")]
        const MSG_SIZE: i32 = rustix::io::Errno::MSGSIZE.raw_os_error();
        #[cfg(windows)]
        const MSG_SIZE: i32 = 10040;

        let config = Config::default();
        let (outbound, mut queues) = Outbound::new(&config);
        let (inbound, mut receiver) = Inbound::new(&config);
        let class = Class::Utp;
        let stats = Stats::default();
        let count = SEND_FEEDBACK_CAPACITY + 2;
        let dest = |i: usize| SocketAddr::from((Ipv4Addr::LOCALHOST, 2000 + i as u16));
        for i in 0..count {
            outbound
                .try_send(class, dest(i), Bytes::from(vec![0; 1400 + i]))
                .unwrap();
        }
        let mut batch = Vec::new();
        let mut remaining = count;
        while remaining > 0 {
            assert_eq!(queues.next_batch(&mut batch).await, class);
            remaining -= batch.len();
            send_ready(
                &queues,
                class,
                &mut batch,
                stats.class(class),
                &inbound.feedback,
                |_| Err(io::Error::from_raw_os_error(MSG_SIZE)),
            )
            .unwrap();
        }
        assert_eq!(stats.snapshot().class(class).send_errors, count as u64);
        drop(inbound);
        for i in 2..count {
            let Some(ReceiveEvent::SendFeedback(event)) = receiver.recv_event().await else {
                panic!("missing send feedback for datagram {i}");
            };
            assert_eq!(
                event,
                SendFeedback::TooLarge {
                    dest: dest(i),
                    size: 1400 + i
                }
            );
        }
        assert!(receiver.recv_event().await.is_none());
    }

    #[test]
    fn gro_dispatches_each_segment_and_keeps_zero_copy_slices() {
        let config = Config {
            receive_queue_bytes: 20,
            ..Config::default()
        };
        let [(utp, mut utp_rx), (dht, mut dht_rx), (tracker, _)] =
            array::from_fn(|_| Inbound::new(&config));
        let queues = [utp, dht, tracker];
        let stats = Stats::default();
        let transactions = TrackerTransactions::new(1);

        let mut spares = SpareSlabs::default();
        let mut buffer = receive_slab();
        let base = buffer.as_ptr();
        buffer[0] = 0x41;
        buffer[20] = 0x41;
        buffer[40..42].copy_from_slice(b"de");
        let meta = receive_meta(SocketAddr::from((Ipv4Addr::LOCALHOST, 1234)), 42, 20);
        dispatch_buffer(
            &mut buffer,
            &meta,
            &mut spares,
            &queues,
            &transactions,
            &stats,
        );

        let utp = utp_rx.try_recv().expect("first segment");
        let dht = dht_rx.try_recv().expect("short final segment");
        assert_eq!(utp.payload.as_ptr(), base);
        assert_eq!(dht.payload.as_ptr(), base.wrapping_add(40));
        assert_eq!(dht.payload, b"de".as_slice());
        assert_eq!(stats.snapshot().class(Class::Utp).receive_dropped, 1);
    }

    #[test]
    fn slow_dht_consumer_cannot_retain_more_than_the_spare_slabs() {
        let config = Config::default();
        let [(utp, mut utp_rx), (dht, mut dht_rx), (tracker, _)] =
            array::from_fn(|_| Inbound::new(&config));
        let queues = [utp, dht, tracker];
        let stats = Stats::default();
        let transactions = TrackerTransactions::new(1);
        let mut spares = SpareSlabs::default();
        let mut buffer = receive_slab();
        let stride = RECEIVE_WINDOW / 2;
        let meta = receive_meta(
            SocketAddr::from((Ipv4Addr::LOCALHOST, 1234)),
            stride + 1,
            stride,
        );
        let mut dispatch = |buffer: &mut BytesMut, spares: &mut SpareSlabs| {
            buffer[0] = 0x41;
            buffer[stride] = b'd';
            dispatch_buffer(buffer, &meta, spares, &queues, &transactions, &stats);
            utp_rx.try_recv().expect("uTP keeps flowing").payload
        };
        for _ in 0..2 * SPARE_RECEIVE_SLABS + 1 {
            let slab = buffer.as_ptr();
            assert_eq!(dispatch(&mut buffer, &mut spares).as_ptr(), slab);
        }
        assert_eq!(spares.parked.len(), SPARE_RECEIVE_SLABS);
        let active = buffer.as_ptr();
        for _ in 0..SPARE_RECEIVE_SLABS {
            assert_ne!(dispatch(&mut buffer, &mut spares).as_ptr(), active);
            assert_eq!(buffer.as_ptr(), active);
        }

        let retained = dht_rx.try_recv().expect("queued DHT").payload;
        assert_eq!(retained, b"d".as_slice());
        drop(dht_rx.try_recv().expect("same slab"));
        assert_ne!(dispatch(&mut buffer, &mut spares).as_ptr(), active);
        let recycled = retained.as_ptr().wrapping_sub(stride);
        drop(retained);
        assert_eq!(dispatch(&mut buffer, &mut spares).as_ptr(), active);
        assert_eq!(buffer.as_ptr(), recycled);
    }
}
