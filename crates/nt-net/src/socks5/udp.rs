use std::{fmt, io, mem, net::SocketAddr, time::Duration};

use bytes::{Buf, Bytes, BytesMut};
use tokio::{io::AsyncReadExt, net::UdpSocket, sync::watch, task::JoinHandle};

use super::{
    CodecError, Credentials, Socks5Error, Socks5Udp, Socks5UdpError, TargetAddr,
    codec::{decode_udp_datagram, encode_udp_datagram},
    udp_associate,
};

const RECEIVE_WINDOW: usize = 64 * 1024;

/// Drop counts for datagrams received from the relay. The socket can filter
/// other sources in the kernel before the adapter sees them.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Socks5UdpDrops {
    pub malformed: u64,
    pub fragmented: u64,
    /// The relay supplied a domain where the receiver needs a socket address.
    pub domain_source: u64,
}

/// An RFC 1928 UDP association with SOCKS5 framing and a monitored TCP lifetime.
/// The adapter buffers one outgoing datagram and up to two receive slabs.
pub struct Socks5UdpSocket {
    relay: Relay,
    send_buffer: Vec<u8>,
    receive: ReceiveState,
}

impl Socks5UdpSocket {
    /// Negotiate a new UDP association through `proxy` and monitor its control connection.
    pub async fn associate(
        proxy: SocketAddr,
        auth: Option<Credentials>,
        timeout: Duration,
    ) -> Result<Self, Socks5Error> {
        Self::from_association(udp_associate(proxy, auth, timeout).await?)
    }

    /// Take ownership of an existing association in the current Tokio runtime.
    /// Its UDP socket must be connected to the declared relay.
    pub fn from_association(association: Socks5Udp) -> Result<Self, Socks5Error> {
        let Socks5Udp {
            mut control,
            relay,
            socket,
        } = association;
        let addr = endpoint(relay);
        if endpoint(socket.peer_addr()?) != addr {
            return Err(Socks5Error::InvalidRelay);
        }
        let max_datagram = if addr.is_ipv4() { 65_507 } else { 65_527 };
        let (open, closed) = watch::channel(());
        let monitor = tokio::spawn(async move {
            // The control stream has no application data after UDP ASSOCIATE.
            // Drain any surplus bytes so EOF or a reset can still be observed.
            let mut discard = [0; 1024];
            while let Ok(1..) = control.read(&mut discard).await {}
            drop(control);
            drop(open);
        });
        Ok(Self {
            relay: Relay {
                socket,
                addr,
                max_datagram,
                closed,
                monitor,
            },
            send_buffer: Vec::new(),
            receive: ReceiveState::new(),
        })
    }

    /// Borrow both directions for concurrent send and receive.
    pub fn split(&mut self) -> (Socks5UdpSender<'_>, Socks5UdpReceiver<'_>) {
        (
            Socks5UdpSender {
                relay: &self.relay,
                buffer: &mut self.send_buffer,
            },
            Socks5UdpReceiver {
                relay: &self.relay,
                state: &mut self.receive,
            },
        )
    }

    /// Send a datagram to an IP address or a proxy-resolved domain. Cancel-safe.
    pub async fn send_to(
        &mut self,
        payload: &[u8],
        dest: impl Into<TargetAddr>,
    ) -> Result<(), Socks5UdpError> {
        self.split().0.send_to(payload, dest).await
    }

    /// Receive a payload and its IP source from the SOCKS5 header. Cancel-safe.
    /// Malformed headers, fragments and domain sources are counted and skipped.
    pub async fn recv_from(&mut self) -> Result<(Bytes, SocketAddr), Socks5UdpError> {
        self.split().1.recv_from().await
    }

    /// Snapshot of datagrams dropped from the relay.
    pub fn drop_counts(&self) -> Socks5UdpDrops {
        self.receive.drops
    }

    /// Wait for the control stream to end. Returns immediately after closure is observed.
    pub async fn closed(&self) {
        self.relay.closed().await;
    }
}

impl fmt::Debug for Socks5UdpSocket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Socks5UdpSocket")
            .field("relay", &self.relay.addr)
            .field("drops", &self.receive.drops)
            .finish_non_exhaustive()
    }
}

/// The send half of a borrowed SOCKS5 UDP association.
pub struct Socks5UdpSender<'a> {
    relay: &'a Relay,
    buffer: &'a mut Vec<u8>,
}

impl Socks5UdpSender<'_> {
    /// Send a datagram to an IP address or a proxy-resolved domain. Cancel-safe.
    pub async fn send_to(
        &mut self,
        payload: &[u8],
        dest: impl Into<TargetAddr>,
    ) -> Result<(), Socks5UdpError> {
        if self.relay.closed.is_closed() {
            return Err(Socks5UdpError::AssociationClosed);
        }
        let dest = dest.into();
        let header_len = dest.udp_header_len();
        let max = self.relay.max_datagram - header_len;
        if payload.len() > max {
            return Err(Socks5UdpError::PayloadTooLarge {
                size: payload.len(),
                max,
            });
        }
        self.buffer.clear();
        self.buffer.reserve_exact(header_len + payload.len());
        encode_udp_datagram(&dest, payload, self.buffer);
        tokio::select! {
            biased;
            () = self.relay.closed() => Err(Socks5UdpError::AssociationClosed),
            result = self.relay.socket.send(self.buffer) => result.map(|_| ()).map_err(Socks5UdpError::Io),
        }
    }
}

impl fmt::Debug for Socks5UdpSender<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Socks5UdpSender").finish_non_exhaustive()
    }
}

/// The receive half of a borrowed SOCKS5 UDP association.
pub struct Socks5UdpReceiver<'a> {
    relay: &'a Relay,
    state: &'a mut ReceiveState,
}

impl Socks5UdpReceiver<'_> {
    /// Receive a payload and its IP source from the SOCKS5 header. Cancel-safe.
    /// Malformed headers, fragments and domain sources are counted and skipped.
    pub async fn recv_from(&mut self) -> Result<(Bytes, SocketAddr), Socks5UdpError> {
        tokio::select! {
            biased;
            () = self.relay.closed() => Err(Socks5UdpError::AssociationClosed),
            result = self.state.recv_from(self.relay) => result.map_err(Socks5UdpError::Io),
        }
    }

    /// Snapshot of datagrams dropped from the relay.
    pub fn drop_counts(&self) -> Socks5UdpDrops {
        self.state.drops
    }
}

impl fmt::Debug for Socks5UdpReceiver<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Socks5UdpReceiver")
            .field("drops", &self.state.drops)
            .finish_non_exhaustive()
    }
}

struct Relay {
    socket: UdpSocket,
    addr: SocketAddr,
    max_datagram: usize,
    closed: watch::Receiver<()>,
    monitor: JoinHandle<()>,
}

impl Relay {
    async fn closed(&self) {
        // The writer only drops the channel. It never publishes a value.
        let _ = self.closed.clone().changed().await;
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.monitor.abort();
    }
}

fn endpoint(addr: SocketAddr) -> SocketAddr {
    match addr {
        SocketAddr::V6(mut addr) => match addr.ip().to_ipv4_mapped() {
            Some(ip) => SocketAddr::from((ip, addr.port())),
            None => {
                addr.set_flowinfo(0);
                addr.into()
            }
        },
        addr => addr,
    }
}

struct ReceiveState {
    buffer: BytesMut,
    spare: Option<BytesMut>,
    drops: Socks5UdpDrops,
}

impl ReceiveState {
    fn new() -> Self {
        Self {
            buffer: BytesMut::with_capacity(RECEIVE_WINDOW),
            spare: None,
            drops: Socks5UdpDrops::default(),
        }
    }

    async fn recv_from(&mut self, relay: &Relay) -> io::Result<(Bytes, SocketAddr)> {
        loop {
            self.buffer.clear();
            let (_, source) = relay.socket.recv_buf_from(&mut self.buffer).await?;
            // Also check datagrams queued before the UDP socket was connected.
            if endpoint(source) != relay.addr {
                continue;
            }
            match decode_udp_datagram(&self.buffer) {
                Ok((TargetAddr::Ip(ip, port), payload)) => {
                    let start = self.buffer.len() - payload.len();
                    let payload = self.take_payload(start);
                    return Ok((payload, SocketAddr::new(ip.to_canonical(), port)));
                }
                Ok((TargetAddr::Domain(..), _)) => self.drops.domain_source += 1,
                Err(CodecError::FragmentationUnsupported(_)) => self.drops.fragmented += 1,
                Err(_) => self.drops.malformed += 1,
            }
        }
    }

    fn take_payload(&mut self, start: usize) -> Bytes {
        if start == self.buffer.len() {
            return Bytes::new();
        }
        let spare = self
            .spare
            .get_or_insert_with(|| BytesMut::with_capacity(RECEIVE_WINDOW));
        if !spare.try_reclaim(RECEIVE_WINDOW) {
            // A retained payload pins the spare slab. Keep receiving with the
            // active slab and copy only the payload until the spare is released.
            return Bytes::copy_from_slice(&self.buffer[start..]);
        }
        let mut packet = self.buffer.split().freeze();
        mem::swap(&mut self.buffer, spare);
        packet.advance(start);
        packet
    }
}

#[cfg(test)]
mod tests {
    use super::ReceiveState;

    #[test]
    fn retained_payloads_pin_at_most_one_spare_slab() {
        let mut state = ReceiveState::new();
        state.buffer.extend_from_slice(b"headerfirst");
        let first_slab = state.buffer.as_ptr();
        let first = state.take_payload(6);
        assert_eq!(first.as_ptr(), first_slab.wrapping_add(6));

        state.buffer.extend_from_slice(b"headersecond");
        let second_slab = state.buffer.as_ptr();
        let second = state.take_payload(6);
        assert_ne!(second.as_ptr(), second_slab.wrapping_add(6));
        assert_eq!(state.buffer.as_ptr(), second_slab);
        assert_eq!(&first[..], b"first");
        assert_eq!(&second[..], b"second");

        drop(first);
        state.buffer.clear();
        state.buffer.extend_from_slice(b"headerthird");
        let third = state.take_payload(6);
        assert_eq!(third.as_ptr(), second_slab.wrapping_add(6));
        assert_eq!(state.buffer.as_ptr(), first_slab);
        assert_eq!(&third[..], b"third");
    }
}
