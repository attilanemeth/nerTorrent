//! Local Service Discovery ([BEP 14](https://www.bittorrent.org/beps/bep_0014.html)) in the
//! session: one task owns the sans-IO `nt_net::lsd::Lsd` state machine and its multicast UDP
//! sockets.
//!
//! # Multicast sockets
//!
//! The session's shared UDP socket sits on the listen port and, for uTP, is not joined to a
//! multicast group; BEP 14 traffic goes to port 6771, which many clients share on a host
//! (`SO_REUSEADDR` plus `SO_REUSEPORT` where supported). The task binds `0.0.0.0:6771` that way,
//! joins `239.192.152.143` and sets multicast TTL 1 with loopback delivery on (so a second client
//! on the same host hears us). A separate IPv6-only socket binds `[::]:6771` and uses the OS
//! default multicast interface (index 0) to join and send to `ff15::efc0:988f`, with hop
//! limit 1 and loopback delivery on. If IPv6 setup fails, the task logs a warning once at
//! startup and continues with IPv4. An explicit test bind keeps the driver IPv4-only.
//!
//! # Rules kept here
//!
//! * Only torrents that call [`LsdHandle::track`] are announced. The torrent actor never does
//!   so for a private torrent (BEP 27), a paused one or one still checking.
//! * A magnet checks its saved info dictionary first. If the cache has no metadata, LAN
//!   discovery can find peers that have it. The torrent untracks once it learns that the
//!   metadata is private.
//! * An announce carries the TCP listen port. The session's listener must be reachable in
//!   the announced address family for remote peers to connect. Discovered peers arrive at
//!   the torrent as [`TorrentMsg::LsdPeers`]. The state machine rate-limits per source and
//!   accepts only IPv4 private, IPv6 unique-local, link-local and loopback sources. The
//!   torrent skips the public-address filter for them (re-checked here).
//! * Send errors and a failed IPv4 group join are logged and never stop the task: a laptop
//!   without a default route still talks to the unicast test destinations.
//!
//! The driver has one timer, for the state machine's next deadline, and no locks.

use std::collections::HashMap;
use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV6};
use std::num::NonZeroU16;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use nt_core::Id20;
use nt_net::lsd::{Config as LsdConfig, Family, Lsd, MAX_DATAGRAM_SIZE};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tracing::{debug, trace, warn};

use crate::addr::is_public;
use crate::torrent::TorrentMsg;

/// The well-known LSD port.
pub(crate) const LSD_PORT: u16 = 6771;
const DEFAULT_MULTICAST_INTERFACE_V6: u32 = 0;

/// What the session needs to start the driver.
pub(crate) struct Params {
    pub(crate) listen_port: NonZeroU16,
    /// IPv4 test bind. `None` uses the well-known port on both families.
    pub(crate) bind: Option<SocketAddr>,
    /// Test unicast destinations that get a copy of announces in their address family.
    pub(crate) extra_dests: Vec<SocketAddr>,
}

/// LSD counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LsdStats {
    /// Swarm IDs announced right now.
    pub tracked: usize,
    /// Announce datagrams sent (each copy to the group or a test destination counts).
    pub sent: u64,
    /// Datagrams received (ours and others', before any filtering).
    pub received: u64,
    /// Peer addresses handed to torrents.
    pub peers_delivered: u64,
}

#[derive(Default)]
struct Counters {
    tracked: std::sync::atomic::AtomicUsize,
    sent: AtomicU64,
    received: AtomicU64,
    peers_delivered: AtomicU64,
}

#[derive(Debug)]
pub(crate) enum Cmd {
    Track(Id20, mpsc::Sender<TorrentMsg>),
    Untrack(Id20),
}

/// Handle of the LSD task.
pub(crate) struct LsdHandle {
    cmds: mpsc::UnboundedSender<Cmd>,
    counters: Arc<Counters>,
}

impl LsdHandle {
    #[cfg(test)]
    pub(crate) fn test_channel() -> (Self, mpsc::UnboundedReceiver<Cmd>) {
        let (cmds, rx) = mpsc::unbounded_channel();
        (
            Self {
                cmds,
                counters: Arc::default(),
            },
            rx,
        )
    }

    /// Announces `info_hash` from now on; peers found are sent to `events`.
    pub(crate) fn track(&self, info_hash: Id20, events: mpsc::Sender<TorrentMsg>) {
        let _ = self.cmds.send(Cmd::Track(info_hash, events));
    }

    pub(crate) fn untrack(&self, info_hash: Id20) {
        let _ = self.cmds.send(Cmd::Untrack(info_hash));
    }

    pub(crate) fn stats(&self) -> LsdStats {
        let c = &self.counters;
        LsdStats {
            tracked: c.tracked.load(Ordering::Relaxed),
            sent: c.sent.load(Ordering::Relaxed),
            received: c.received.load(Ordering::Relaxed),
            peers_delivered: c.peers_delivered.load(Ordering::Relaxed),
        }
    }
}

fn bind_shared_socket(domain: Domain, bind: SocketAddr) -> io::Result<Socket> {
    let raw = Socket::new(domain, Type::DGRAM, Some(Protocol::UDP))?;
    if domain == Domain::IPV6 {
        raw.set_only_v6(true)?;
    }
    raw.set_reuse_address(true)?;
    #[cfg(all(unix, not(any(target_os = "solaris", target_os = "illumos"))))]
    raw.set_reuse_port(true)?;
    raw.bind(&bind.into())?;
    raw.set_nonblocking(true)?;
    Ok(raw)
}

fn bind_ipv4(bind: SocketAddr) -> io::Result<UdpSocket> {
    let raw = bind_shared_socket(Domain::IPV4, bind)?;
    raw.set_multicast_loop_v4(true)?;
    raw.set_multicast_ttl_v4(1)?;
    let SocketAddr::V4(group) = Family::V4.group() else {
        return Err(io::Error::other("no IPv4 LSD group"));
    };
    if let Err(e) = raw.join_multicast_v4(group.ip(), &Ipv4Addr::UNSPECIFIED) {
        // No multicast-capable interface: keep going, sends to unicast destinations work.
        warn!(error = %e, "cannot join the LSD multicast group");
    }
    UdpSocket::from_std(raw.into())
}

fn bind_ipv6(bind: SocketAddrV6, interface: u32) -> io::Result<UdpSocket> {
    let raw = bind_shared_socket(Domain::IPV6, bind.into())?;
    raw.set_multicast_loop_v6(true)?;
    raw.set_multicast_hops_v6(1)?;
    // With index 0, let the OS choose the interface for both joining and sending.
    if interface != DEFAULT_MULTICAST_INTERFACE_V6 {
        raw.set_multicast_if_v6(interface)?;
    }
    let SocketAddr::V6(group) = Family::V6.group() else {
        return Err(io::Error::other("no IPv6 LSD group"));
    };
    raw.join_multicast_v6(group.ip(), interface)?;
    UdpSocket::from_std(raw.into())
}

fn configure_ipv6(
    config: &mut LsdConfig,
    setup: impl FnOnce() -> io::Result<UdpSocket>,
) -> Option<UdpSocket> {
    let socket = match setup() {
        Ok(socket) => Some(socket),
        Err(e) => {
            warn!(error = %e, "IPv6 LSD multicast unavailable, continuing with IPv4");
            None
        }
    };
    config.ipv6 = socket.is_some();
    socket
}

/// Starts the task. IPv4 socket setup errors are returned to the caller.
pub(crate) fn spawn(params: Params) -> io::Result<(LsdHandle, tokio::task::JoinHandle<()>)> {
    let bind = params
        .bind
        .unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], LSD_PORT)));
    let ipv4 = bind_ipv4(bind)?;
    let mut config = LsdConfig::new(params.listen_port);
    let ipv6 = if params.bind.is_none() {
        configure_ipv6(&mut config, || {
            bind_ipv6(
                SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, LSD_PORT, 0, 0),
                DEFAULT_MULTICAST_INTERFACE_V6,
            )
        })
    } else {
        config.ipv6 = false;
        None
    };
    let (tx, rx) = mpsc::unbounded_channel();
    let counters = Arc::new(Counters::default());
    let lsd = Lsd::new(config, rand::random());
    let task = Task {
        lsd,
        ipv4,
        ipv6,
        extra: params.extra_dests,
        torrents: HashMap::new(),
        counters: Arc::clone(&counters),
    };
    let task = tokio::spawn(task.run(rx));
    Ok((LsdHandle { cmds: tx, counters }, task))
}

struct Task {
    lsd: Lsd,
    ipv4: UdpSocket,
    ipv6: Option<UdpSocket>,
    extra: Vec<SocketAddr>,
    torrents: HashMap<[u8; 20], mpsc::Sender<TorrentMsg>>,
    counters: Arc<Counters>,
}

impl Task {
    async fn run(mut self, mut cmds: mpsc::UnboundedReceiver<Cmd>) {
        let mut buf4 = [0; MAX_DATAGRAM_SIZE + 1];
        let mut buf6 = [0; MAX_DATAGRAM_SIZE + 1];
        loop {
            self.flush().await;
            let sleep = match self.lsd.poll_timeout() {
                Some(at) => tokio::time::sleep_until(tokio::time::Instant::from_std(at)),
                None => tokio::time::sleep(Duration::from_secs(3600)),
            };
            let (recv, buf) = tokio::select! {
                cmd = cmds.recv() => {
                    match cmd {
                        Some(Cmd::Track(ih, tx)) => {
                            self.lsd.add_torrent(ih.0);
                            self.torrents.insert(ih.0, tx);
                        }
                        Some(Cmd::Untrack(ih)) => {
                            self.lsd.remove_torrent(ih.0);
                            self.torrents.remove(&ih.0);
                        }
                        None => return,
                    }
                    self.update_tracked();
                    continue;
                }
                recv = self.ipv4.recv_from(&mut buf4) => (recv, &buf4),
                recv = async {
                    match &self.ipv6 {
                        Some(socket) => socket.recv_from(&mut buf6).await,
                        None => std::future::pending().await,
                    }
                } => (recv, &buf6),
                () = sleep => continue,
            };
            match recv {
                Ok((n, src)) => self.on_datagram(src, &buf[..n]),
                Err(e) => {
                    debug!(error = %e, "LSD receive failed");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }

    fn update_tracked(&self) {
        self.counters
            .tracked
            .store(self.torrents.len(), Ordering::Relaxed);
    }

    /// Sends what the state machine has due.
    async fn flush(&mut self) {
        while let Some((dest, packet)) = self.lsd.poll_transmit(std::time::Instant::now()) {
            let socket = if dest.is_ipv4() {
                &self.ipv4
            } else if let Some(socket) = &self.ipv6 {
                socket
            } else {
                continue;
            };
            let dests = std::iter::once(dest).chain(
                self.extra
                    .iter()
                    .copied()
                    .filter(|extra| extra.is_ipv4() == dest.is_ipv4()),
            );
            for d in dests {
                match socket.send_to(&packet, d).await {
                    Ok(_) => {
                        self.counters.sent.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(e) => trace!(%d, error = %e, "LSD send failed"),
                }
            }
        }
    }

    fn on_datagram(&mut self, src: SocketAddr, bytes: &[u8]) {
        self.counters.received.fetch_add(1, Ordering::Relaxed);
        let found = self
            .lsd
            .handle_datagram(src, bytes, std::time::Instant::now());
        for d in found {
            // LAN addresses only; the state machine already guarantees it.
            if is_public(d.peer.ip()) {
                continue;
            }
            if let Some(tx) = self.torrents.get(&d.info_hash)
                && tx
                    .try_send(TorrentMsg::LsdPeers(Id20(d.info_hash), vec![d.peer]))
                    .is_ok()
            {
                self.counters
                    .peers_delivered
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use nt_net::lsd::build_announce;

    use super::*;

    const LISTEN_PORT: NonZeroU16 = NonZeroU16::new(6881).expect("nonzero port");
    const HASH: [u8; 20] = [0xa5; 20];

    #[test]
    fn ipv6_setup_errors_leave_ipv4_discovery_enabled() {
        let ipv4_peer = SocketAddr::from((Ipv4Addr::LOCALHOST, LSD_PORT));
        let ipv6_peer = SocketAddr::from((Ipv6Addr::LOCALHOST, LSD_PORT));
        let announce_v4 =
            build_announce(Family::V4, LISTEN_PORT, &[HASH], 2).expect("peer's IPv4 announce");
        let announce_v6 =
            build_announce(Family::V6, LISTEN_PORT, &[HASH], 2).expect("peer's IPv6 announce");
        for kind in [
            io::ErrorKind::Unsupported,
            io::ErrorKind::AddrInUse,
            io::ErrorKind::AddrNotAvailable,
            io::ErrorKind::PermissionDenied,
        ] {
            let mut config = LsdConfig::new(LISTEN_PORT);
            assert!(configure_ipv6(&mut config, || Err(kind.into())).is_none());
            let mut lsd = Lsd::new(config, 1);
            lsd.add_torrent(HASH);
            let now = Instant::now();
            let (dest, _) = lsd.poll_transmit(now).expect("IPv4 announce");
            assert_eq!(dest, Family::V4.group());
            assert!(lsd.poll_transmit(now).is_none(), "{kind:?}");

            assert_eq!(lsd.handle_datagram(ipv4_peer, &announce_v4, now).len(), 1);
            assert!(lsd.handle_datagram(ipv6_peer, &announce_v6, now).is_empty());
        }
    }

    #[tokio::test]
    async fn ipv6_multicast_round_trip_on_loopback() {
        // Loopback is usually interface 1 on macOS, Linux and Windows. Bind the sender
        // to ::1 so the probe can only work on loopback.
        const LOOPBACK_INTERFACE: u32 = 1;
        let receiver = match bind_ipv6(
            SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, 0, 0, 0),
            LOOPBACK_INTERFACE,
        ) {
            Ok(socket) => socket,
            Err(e) => {
                eprintln!("Skipping IPv6 multicast: loopback receiver setup failed: {e}");
                return;
            }
        };
        let sender = match bind_ipv6(
            SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0),
            LOOPBACK_INTERFACE,
        ) {
            Ok(socket) => socket,
            Err(e) => {
                eprintln!("Skipping IPv6 multicast: loopback sender setup failed: {e}");
                return;
            }
        };
        let mut sending_lsd = Lsd::new(LsdConfig::new(LISTEN_PORT), 1);
        sending_lsd.add_torrent(HASH);
        let now = Instant::now();
        let (ipv4_dest, _) = sending_lsd.poll_transmit(now).expect("IPv4 announce");
        assert_eq!(ipv4_dest, Family::V4.group());
        let (mut dest, packet) = sending_lsd.poll_transmit(now).expect("IPv6 announce");
        assert_eq!(dest, Family::V6.group());
        dest.set_port(receiver.local_addr().expect("receiver address").port());
        if let Err(e) = sender.send_to(&packet, dest).await {
            eprintln!("Skipping IPv6 multicast: loopback send failed: {e}");
            return;
        }
        let mut buf = [0; MAX_DATAGRAM_SIZE + 1];
        let Ok(received) =
            tokio::time::timeout(Duration::from_secs(1), receiver.recv_from(&mut buf)).await
        else {
            eprintln!("Skipping IPv6 multicast: no loopback delivery within 1 second");
            return;
        };
        let (len, mut src) = received.expect("receive datagram");
        assert_eq!(src.ip(), Ipv6Addr::LOCALHOST);
        assert_eq!(&buf[..len], packet.as_ref());

        let now = Instant::now();
        assert!(
            sending_lsd
                .handle_datagram(src, &buf[..len], now)
                .is_empty()
        );
        let mut receiving_lsd = Lsd::new(LsdConfig::new(LISTEN_PORT), 2);
        receiving_lsd.add_torrent(HASH);
        let peers = receiving_lsd.handle_datagram(src, &buf[..len], now);
        assert_eq!(peers.len(), 1);
        assert_eq!(peers[0].info_hash, HASH);
        src.set_port(LISTEN_PORT.get());
        assert_eq!(peers[0].peer, src);
    }
}
