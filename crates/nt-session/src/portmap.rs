//! Automatic port forwarding: the async driver around the sans-IO [`nt_portmap::mapper::Mapper`].
//!
//! One task owns a UDP socket (NAT-PMP, PCP and SSDP), spawns short HTTP/1.1 exchanges for UPnP
//! SOAP, and feeds everything to the mapper with real time. The mapper decides what to send,
//! when to renew (at half the lease) and what to delete on shutdown. The task publishes the
//! outcome on a `watch` channel and, when asked, the external TCP port that trackers should
//! hear about.
//!
//! Everything here is best effort: the gateway may be missing, silent, hostile or malformed.
//! Failures are logged at `debug` and never surface as errors; nothing blocks the session.
//!
//! The task never gives up for good. A forwarding rule is what lets peers connect to us, so a
//! seed without one may upload nothing at all. When no gateway is found or every protocol
//! failed for a mapping, the task starts over after a backoff (30 s, doubling up to 30 min).
//! It also starts over at once when our local address changes (another network) and after
//! the system slept: the monotonic clock stops during sleep on macOS, so the router may have
//! dropped a lease that we still think is valid. Restarts reuse the PCP nonces, so the
//! gateway treats them as renewals of the same rules.
//!
//! Gateway discovery: the default IPv4 gateway comes from the OS routing table
//! ([`gateway`]), our address from a connected UDP socket. NAT-PMP and PCP talk to that
//! gateway; UPnP uses SSDP multicast and talks HTTP only to the host that answered.

mod gateway;

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nt_portmap::Protocol;
use nt_portmap::mapper::{Action, Event, Mapper, Mapping, RequestId, Via};
use nt_portmap::{natpmp, upnp};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, UdpSocket};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{debug, trace};

use crate::util::random_u64;

/// How long shutdown waits for deletions (UPnP SOAP) before giving up.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);
/// Whole-exchange limit for one UPnP HTTP request.
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);
/// First wait before starting over when no mapping could be made; doubles up to [`RETRY_MAX`].
const RETRY_MIN: Duration = if cfg!(test) {
    Duration::from_millis(300)
} else {
    Duration::from_secs(30)
};
/// Longest wait between two attempts.
const RETRY_MAX: Duration = Duration::from_secs(30 * 60);
/// How often the task checks for a new local address or a system sleep.
const WATCH_INTERVAL: Duration = if cfg!(test) {
    Duration::from_millis(300)
} else {
    Duration::from_secs(60)
};
/// Wall-clock time beyond the monotonic time between two checks that counts as a sleep.
const SLEEP_GAP: Duration = Duration::from_secs(30);

/// Address the mapper believes the gateway has when a test gateway is injected.
const VIRTUAL_GATEWAY: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 1);
/// Address the mapper believes we have when a test gateway is injected.
const VIRTUAL_CLIENT: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 2);

/// A gateway to use instead of the discovered default gateway (tests, unusual networks).
///
/// The mapper refuses loopback addresses, so the driver shows it stand-in addresses and
/// translates in both directions; the real gateway may therefore be on `127.0.0.1`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PortmapGateway {
    /// Where the gateway's NAT-PMP / PCP socket listens.
    pub addr: SocketAddr,
    /// Where SSDP M-SEARCH datagrams go instead of the multicast group. `None` disables UPnP
    /// discovery (nothing is sent to the real multicast group).
    pub ssdp: Option<SocketAddr>,
}

/// Protocol that established a mapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PortmapVia {
    /// Port Control Protocol.
    Pcp,
    /// NAT-PMP.
    NatPmp,
    /// UPnP IGD.
    Upnp,
}

impl From<Via> for PortmapVia {
    fn from(via: Via) -> Self {
        match via {
            Via::Pcp => Self::Pcp,
            Via::NatPmp => Self::NatPmp,
            Via::Upnp => Self::Upnp,
        }
    }
}

impl std::fmt::Display for PortmapVia {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Pcp => "PCP",
            Self::NatPmp => "NAT-PMP",
            Self::Upnp => "UPnP",
        })
    }
}

/// One live forwarding rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PortmapEntry {
    /// Public address and port the gateway assigned.
    pub external: SocketAddr,
    /// Protocol that created the rule.
    pub via: PortmapVia,
}

/// What the port-mapping task currently knows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PortmapState {
    /// Still waiting for the first answer (or failure) for at least one requested mapping.
    pub searching: bool,
    /// The TCP listen port's rule.
    pub tcp: Option<PortmapEntry>,
    /// The UDP rule, if one was requested.
    pub udp: Option<PortmapEntry>,
}

impl PortmapState {
    const SEARCHING: Self = Self {
        searching: true,
        tcp: None,
        udp: None,
    };
}

/// Inputs for [`Portmap::start`].
#[derive(Debug)]
pub(crate) struct Params {
    pub(crate) tcp_port: u16,
    /// Also forward this UDP port (same number externally if possible).
    pub(crate) udp_port: Option<u16>,
    pub(crate) lease_secs: u32,
    pub(crate) gateway: Option<PortmapGateway>,
    /// Receives the external TCP port, or `announce_default` while no mapping exists.
    pub(crate) announce: Option<Arc<watch::Sender<u16>>>,
    pub(crate) announce_default: u16,
}

/// Handle to the running driver task.
#[derive(Debug)]
pub(crate) struct Portmap {
    state: watch::Receiver<PortmapState>,
    stop: watch::Sender<bool>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl Portmap {
    /// Spawns the driver. Must run inside a tokio runtime; returns immediately.
    pub(crate) fn start(params: Params) -> Self {
        let (state_tx, state) = watch::channel(PortmapState::SEARCHING);
        let (stop, stop_rx) = watch::channel(false);
        let task = tokio::spawn(run(params, state_tx, stop_rx));
        Self {
            state,
            stop,
            task: Mutex::new(Some(task)),
        }
    }

    pub(crate) fn state(&self) -> watch::Receiver<PortmapState> {
        self.state.clone()
    }

    /// Asks the driver to delete its mappings and waits (bounded) for it to finish.
    pub(crate) async fn shutdown(&self) {
        let _ = self.stop.send(true);
        let task = self.task.lock().ok().and_then(|mut t| t.take());
        if let Some(task) = task {
            let _ = tokio::time::timeout(SHUTDOWN_GRACE + Duration::from_secs(1), task).await;
        }
    }
}

impl Drop for Portmap {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
    }
}

/// Maps between the addresses the mapper sees and the real sockets.
#[derive(Debug, Clone, Copy)]
struct Translate {
    mapper_ip: IpAddr,
    real_ip: IpAddr,
    /// Real SSDP responder in test mode.
    ssdp_real: Option<SocketAddr>,
    /// True when the mapper's SSDP multicast must not reach the network.
    ssdp_blocked: bool,
}

impl Translate {
    fn identity(gateway: IpAddr) -> Self {
        Self {
            mapper_ip: gateway,
            real_ip: gateway,
            ssdp_real: None,
            ssdp_blocked: false,
        }
    }

    /// Mapper-visible destination to real destination; `None` means do not send.
    fn to_real(self, dest: SocketAddr) -> Option<SocketAddr> {
        if dest == SocketAddr::from(upnp::SSDP_DEST) {
            if self.ssdp_blocked {
                return None;
            }
            return Some(self.ssdp_real.unwrap_or(dest));
        }
        if dest.ip() == self.mapper_ip {
            return Some(SocketAddr::new(self.real_ip, dest.port()));
        }
        // The mapper only addresses the gateway and the SSDP group; refuse anything else.
        None
    }

    fn to_mapper(self, src: SocketAddr) -> SocketAddr {
        if Some(src) == self.ssdp_real {
            return SocketAddr::new(self.mapper_ip, upnp::SSDP_DEST.port());
        }
        if src.ip() == self.real_ip {
            return SocketAddr::new(self.mapper_ip, src.port());
        }
        src
    }

    /// Only the gateway and hosts on the local network may answer. The mapper connects its
    /// UPnP HTTP client to whichever host sent an SSDP reply, so a datagram spoofed or sent
    /// from the wider internet (when we have a public address) must not get that far.
    fn accepts(self, src: SocketAddr) -> bool {
        src.ip() == self.mapper_ip
            || match src.ip() {
                IpAddr::V4(ip) => ip.is_private() || ip.is_link_local(),
                IpAddr::V6(_) => false,
            }
    }

    fn peer_to_real(&self, peer: IpAddr) -> IpAddr {
        if peer == self.mapper_ip {
            self.real_ip
        } else {
            peer
        }
    }
}

struct Setup {
    mapper: Mapper,
    sock: UdpSocket,
    tr: Translate,
    /// Where NAT-PMP / PCP datagrams really go: the address the watch checks our route to.
    gateway: SocketAddr,
    /// Our address towards the gateway when the mapper started.
    client: IpAddr,
}

async fn setup(p: &Params, wanted: &[Mapping], now: Instant) -> Option<Setup> {
    let (gw_mapper, client_mapper, client_real, tr) = if let Some(g) = p.gateway {
        let tr = Translate {
            mapper_ip: VIRTUAL_GATEWAY.into(),
            real_ip: g.addr.ip(),
            ssdp_real: g.ssdp,
            ssdp_blocked: g.ssdp.is_none(),
        };
        let client_real = gateway::local_addr_towards(g.addr).await?;
        (
            SocketAddr::new(VIRTUAL_GATEWAY.into(), g.addr.port()),
            IpAddr::from(VIRTUAL_CLIENT),
            client_real,
            tr,
        )
    } else {
        let found = tokio::task::spawn_blocking(gateway::default_gateway_blocking)
            .await
            .ok()
            .flatten();
        let gw_ip = match found {
            Some(ip) => ip,
            None => {
                // Guess from our own address (routed towards a public address; nothing is sent).
                let probe = SocketAddr::from((Ipv4Addr::new(192, 0, 2, 1), natpmp::PORT));
                let IpAddr::V4(local) = gateway::local_addr_towards(probe).await? else {
                    return None;
                };
                gateway::guess_gateway(local)?
            }
        };
        let gw = SocketAddr::new(gw_ip.into(), natpmp::PORT);
        let client = gateway::local_addr_towards(gw).await?;
        (gw, client, client, Translate::identity(gw_ip.into()))
    };
    debug!(gateway = %gw_mapper, client = %client_real, "portmap: starting");
    let sock = UdpSocket::bind(SocketAddr::new(client_real, 0))
        .await
        .ok()?;
    let mapper = match Mapper::new(gw_mapper, client_mapper, wanted.iter().copied(), now) {
        Ok(m) => m,
        Err(e) => {
            debug!(error = %e, "portmap: mapper rejected configuration");
            return None;
        }
    };
    let gateway = tr.to_real(gw_mapper)?;
    Some(Setup {
        mapper,
        sock,
        tr,
        gateway,
        client: client_real,
    })
}

/// The rules to ask for, with nonces that stay the same for the life of the task.
fn wanted(p: &Params) -> Vec<Mapping> {
    let mut wanted = vec![mapping(p.tcp_port, Protocol::Tcp, p.lease_secs)];
    if let Some(port) = p.udp_port {
        wanted.push(mapping(port, Protocol::Udp, p.lease_secs));
    }
    wanted
}

/// The system slept between two checks: wall-clock time ran on while the monotonic clock
/// (which stops during sleep on macOS) did not. A wall clock set backwards never counts.
fn slept(wall: Option<Duration>, monotonic: Duration) -> bool {
    wall.is_some_and(|wall| wall.saturating_sub(monotonic) > SLEEP_GAP)
}

/// Why one mapper's run ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    /// The session is shutting down; deletions were sent.
    Stopped,
    /// No usable gateway or local address: start over after the backoff.
    NoGateway,
    /// A wanted rule could not be made and the backoff has passed: start over now.
    Retry,
    /// The network or the clock changed under the mapper: start over now.
    Restart {
        /// Our local address changed, so the old rules point at nothing.
        network: bool,
    },
}

fn mapping(port: u16, proto: Protocol, lifetime: u32) -> Mapping {
    let (a, b) = (random_u64().to_be_bytes(), random_u64().to_be_bytes());
    let mut nonce = [0u8; 12];
    nonce[..8].copy_from_slice(&a);
    nonce[8..].copy_from_slice(&b[..4]);
    Mapping {
        proto,
        internal_port: port,
        external_port: port,
        lifetime,
        nonce,
    }
}

/// HTTP replies delivered to the driver: `None` is a transport failure.
type HttpDone = (RequestId, Option<Vec<u8>>);

struct Driver {
    mapper: Mapper,
    sock: UdpSocket,
    tr: Translate,
    http_tx: mpsc::Sender<HttpDone>,
    inflight: usize,
    state_tx: watch::Sender<PortmapState>,
    want_udp: bool,
    tcp_known: bool,
    udp_known: bool,
    announce: Option<Arc<watch::Sender<u16>>>,
    announce_default: u16,
    /// This mapper reported that it could not make (or keep) the TCP rule.
    tcp_failed: bool,
    /// The same for the UDP rule.
    udp_failed: bool,
    /// When to give up on this mapper and start over, while a wanted rule is missing.
    retry_at: Option<tokio::time::Instant>,
}

async fn run(p: Params, state_tx: watch::Sender<PortmapState>, mut stop: watch::Receiver<bool>) {
    let wanted = wanted(&p);
    let mut backoff = RETRY_MIN;
    let mut first = true;
    loop {
        let outcome = match setup(&p, &wanted, Instant::now()).await {
            Some(setup) => drive(&p, setup, &state_tx, &mut stop, &mut backoff, first).await,
            None => {
                debug!("portmap: no usable gateway");
                state_tx.send_modify(|s| {
                    s.searching = false;
                    s.tcp = None;
                    s.udp = None;
                });
                publish_announce(p.announce.as_deref(), &state_tx, p.announce_default);
                Outcome::NoGateway
            }
        };
        first = false;
        let wait = match outcome {
            Outcome::Stopped => break,
            Outcome::Restart { network } => {
                if network {
                    // The old rules were made for another address: they are gone or useless.
                    state_tx.send_modify(|s| {
                        s.tcp = None;
                        s.udp = None;
                    });
                    publish_announce(p.announce.as_deref(), &state_tx, p.announce_default);
                }
                backoff = RETRY_MIN;
                Duration::ZERO
            }
            Outcome::Retry => {
                // `drive` already waited the backoff while the old mapper kept its other rules.
                backoff = (backoff * 2).min(RETRY_MAX);
                Duration::ZERO
            }
            Outcome::NoGateway => {
                let wait = backoff;
                backoff = (backoff * 2).min(RETRY_MAX);
                wait
            }
        };
        if *stop.borrow() {
            break;
        }
        debug!(?outcome, ?wait, "portmap: starting over");
        tokio::select! {
            () = tokio::time::sleep(wait) => {}
            _ = stop.changed() => break,
        }
    }
    debug!("portmap: stopped");
}

/// Runs one mapper until the session stops, it should start over, or no mapping could be made.
async fn drive(
    p: &Params,
    setup: Setup,
    state_tx: &watch::Sender<PortmapState>,
    stop: &mut watch::Receiver<bool>,
    backoff: &mut Duration,
    first: bool,
) -> Outcome {
    let (http_tx, mut http_rx) = mpsc::channel::<HttpDone>(16);
    let mut d = Driver {
        mapper: setup.mapper,
        sock: setup.sock,
        tr: setup.tr,
        http_tx,
        inflight: 0,
        state_tx: state_tx.clone(),
        want_udp: p.udp_port.is_some(),
        // After a restart the rules are known (made or failed) until an event says otherwise:
        // the UI must not go back to "searching" on every attempt.
        tcp_known: !first,
        udp_known: !first,
        announce: p.announce.clone(),
        announce_default: p.announce_default,
        tcp_failed: false,
        udp_failed: false,
        retry_at: None,
    };
    let mut buf = vec![0u8; upnp::MAX_SSDP_BYTES + 1];
    let mut watch = tokio::time::interval(WATCH_INTERVAL);
    watch.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut last_check = (Instant::now(), std::time::SystemTime::now());
    let outcome = loop {
        d.pump().await;
        if d.missing() {
            if d.retry_at.is_none() {
                d.retry_at = Some(tokio::time::Instant::now() + *backoff);
            }
        } else {
            d.retry_at = None;
            if d.all_mapped() {
                *backoff = RETRY_MIN;
            }
        }
        let deadline = d.mapper.poll_timeout();
        let sleep = async {
            match deadline {
                Some(at) => tokio::time::sleep_until(tokio::time::Instant::from_std(at)).await,
                None => std::future::pending().await,
            }
        };
        let retry = async {
            match d.retry_at {
                Some(at) => tokio::time::sleep_until(at).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            r = d.sock.recv_from(&mut buf) => match r {
                Ok((n, src)) => {
                    trace!(%src, bytes = n, "portmap: udp datagram");
                    let src = d.tr.to_mapper(src);
                    if d.tr.accepts(src) {
                        d.mapper.handle_udp(src, &buf[..n], Instant::now());
                    }
                }
                Err(e) => {
                    debug!(error = %e, "portmap: udp receive failed");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            },
            Some((id, reply)) = http_rx.recv() => {
                d.inflight = d.inflight.saturating_sub(1);
                d.handle_http(id, reply);
            }
            () = sleep => d.mapper.handle_timeout(Instant::now()),
            () = retry => break Outcome::Retry,
            _ = watch.tick() => {
                let now = (Instant::now(), std::time::SystemTime::now());
                let monotonic = now.0.saturating_duration_since(last_check.0);
                let wall = now.1.duration_since(last_check.1).ok();
                last_check = now;
                if slept(wall, monotonic) {
                    break Outcome::Restart { network: false };
                }
                if gateway::local_addr_towards(setup.gateway).await != Some(setup.client) {
                    break Outcome::Restart { network: true };
                }
            }
            _ = stop.changed() => break Outcome::Stopped,
        }
    };
    if outcome != Outcome::Stopped {
        // Starting over: keep the rules on the gateway (the next mapper renews them).
        return outcome;
    }
    // Shutdown: let the mapper emit deletions and wait (bounded) for in-flight HTTP.
    d.mapper.shutdown();
    let grace = tokio::time::Instant::now() + SHUTDOWN_GRACE;
    loop {
        d.pump().await;
        if d.inflight == 0 {
            break;
        }
        tokio::select! {
            Some((id, reply)) = http_rx.recv() => {
                d.inflight = d.inflight.saturating_sub(1);
                d.handle_http(id, reply);
            }
            () = tokio::time::sleep_until(grace) => break,
        }
    }
    Outcome::Stopped
}

impl Driver {
    fn handle_http(&mut self, id: RequestId, reply: Option<Vec<u8>>) {
        trace!(id, ok = reply.is_some(), "portmap: http reply");
        let now = Instant::now();
        match reply {
            Some(bytes) => self.mapper.handle_http_response(id, &bytes, now),
            None => self.mapper.handle_http_failure(id, now),
        }
    }

    /// Performs every pending action and publishes every pending event.
    async fn pump(&mut self) {
        while let Some(action) = self.mapper.poll_action() {
            match action {
                Action::SendUdp { dest, bytes } => {
                    trace!(%dest, bytes = bytes.len(), "portmap: udp send");
                    if let Some(real) = self.tr.to_real(dest)
                        && let Err(e) = self.sock.send_to(&bytes, real).await
                    {
                        debug!(error = %e, %real, "portmap: udp send failed");
                    }
                }
                Action::HttpRequest {
                    request_id,
                    url,
                    peer,
                    bytes,
                } => {
                    trace!(%url, %peer, "portmap: http request");
                    let port = url.port_or_known_default();
                    let plain = url.scheme() == "http";
                    let tx = self.http_tx.clone();
                    let peer = self.tr.peer_to_real(peer);
                    self.inflight += 1;
                    tokio::spawn(async move {
                        let reply = match (plain, port) {
                            (true, Some(port)) => {
                                http_exchange(SocketAddr::new(peer, port), &bytes).await
                            }
                            _ => None,
                        };
                        let _ = tx.send((request_id, reply)).await;
                    });
                }
            }
        }
        let mut changed = false;
        while let Some(event) = self.mapper.poll_event() {
            changed |= self.apply(event);
        }
        if changed {
            self.publish_announce();
        }
    }

    fn apply(&mut self, event: Event) -> bool {
        match event {
            Event::Mapped {
                proto,
                internal_port,
                external_addr,
                via,
            } => {
                debug!(?proto, internal_port, %external_addr, ?via, "portmap: mapped");
                self.set_failed(proto, false);
                let entry = PortmapEntry {
                    external: external_addr,
                    via: via.into(),
                };
                self.update(proto, Some(entry));
                true
            }
            Event::Failed {
                proto,
                internal_port,
                reason,
            } => {
                debug!(?proto, internal_port, ?reason, "portmap: no mapping");
                self.set_failed(proto, true);
                self.update(proto, None);
                true
            }
            Event::ExternalIpChanged { via, current, .. } => {
                debug!(?via, %current, "portmap: external address changed");
                false
            }
        }
    }

    fn update(&mut self, proto: Protocol, entry: Option<PortmapEntry>) {
        match proto {
            Protocol::Tcp => self.tcp_known = true,
            Protocol::Udp => self.udp_known = true,
        }
        let searching = !self.tcp_known || (self.want_udp && !self.udp_known);
        self.state_tx.send_modify(|s| {
            match proto {
                Protocol::Tcp => s.tcp = entry,
                Protocol::Udp => s.udp = entry,
            }
            s.searching = searching;
        });
    }

    fn publish_announce(&self) {
        publish_announce(
            self.announce.as_deref(),
            &self.state_tx,
            self.announce_default,
        );
    }

    /// This mapper failed a wanted rule: every protocol failed for it, or its lease ran out.
    fn missing(&self) -> bool {
        self.tcp_failed || (self.want_udp && self.udp_failed)
    }

    /// Every wanted rule is in place.
    fn all_mapped(&self) -> bool {
        let s = self.state_tx.borrow();
        s.tcp.is_some() && (!self.want_udp || s.udp.is_some())
    }

    fn set_failed(&mut self, proto: Protocol, failed: bool) {
        match proto {
            Protocol::Tcp => self.tcp_failed = failed,
            Protocol::Udp => self.udp_failed = failed,
        }
    }
}

/// Tells trackers the external TCP port, or `default` while there is no TCP rule.
fn publish_announce(
    announce: Option<&watch::Sender<u16>>,
    state: &watch::Sender<PortmapState>,
    default: u16,
) {
    let Some(tx) = announce else { return };
    let port = state.borrow().tcp.map_or(default, |e| e.external.port());
    tx.send_if_modified(|p| {
        let changed = *p != port;
        *p = port;
        changed
    });
}

/// One HTTP/1.1 exchange: connect straight to `peer` (no DNS, no redirects), send `request`
/// and read until the response is complete. We ask for `Connection: close`, but real routers
/// answer `Keep-Alive` and leave the socket open, so completeness comes from the framing, not
/// from EOF. Never buffers more than the mapper accepts (plus one read), and the whole
/// exchange, trickling senders included, is bounded by [`HTTP_TIMEOUT`].
async fn http_exchange(peer: SocketAddr, request: &[u8]) -> Option<Vec<u8>> {
    let work = async {
        let mut stream = TcpStream::connect(peer).await.ok()?;
        stream.write_all(request).await.ok()?;
        let mut out = Vec::new();
        let mut framer = Framer::default();
        let mut chunk = [0u8; 4096];
        while out.len() <= upnp::MAX_HTTP_BYTES {
            let n = stream.read(&mut chunk).await.ok()?;
            if n == 0 {
                break;
            }
            out.extend_from_slice(&chunk[..n]);
            if let Some(end) = framer.complete_len(&out) {
                out.truncate(end);
                break;
            }
        }
        Some(out)
    };
    tokio::time::timeout(HTTP_TIMEOUT, work)
        .await
        .ok()
        .flatten()
}

/// Longest header line we look at while framing.
const MAX_FRAMING_LINE: usize = 512;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Body {
    /// Head not complete yet.
    #[default]
    Unknown,
    /// Total response length (head included) announced by `Content-Length`.
    Length(usize),
    /// Chunked; the offset is where the next chunk-size line starts.
    Chunked(usize),
    /// No framing headers: complete only at EOF.
    Eof,
    /// Unparseable framing; stop reading and let the mapper reject it.
    Broken,
}

/// Incremental HTTP/1.1 response framing. Each [`Framer::complete_len`] call looks only at
/// bytes it has not seen, so the cost over a whole response is linear however the router
/// slices it. Every offset is computed with checked arithmetic and clamped by `buf.len()`.
#[derive(Debug, Default)]
struct Framer {
    scanned: usize,
    head_end: usize,
    body: Body,
}

impl Framer {
    /// Returns the length of the complete response at the start of `buf`, if known.
    /// `Broken` framing reports the whole buffer so the caller stops and the mapper fails it.
    fn complete_len(&mut self, buf: &[u8]) -> Option<usize> {
        if self.body == Body::Unknown {
            let from = self.scanned.saturating_sub(3);
            let pos = buf.get(from..)?.windows(4).position(|w| w == b"\r\n\r\n");
            let Some(pos) = pos else {
                self.scanned = buf.len();
                return None;
            };
            self.head_end = from + pos + 4;
            self.body = Self::frame_head(&buf[..self.head_end]);
            if let Body::Chunked(_) = self.body {
                self.body = Body::Chunked(self.head_end);
            }
        }
        match self.body {
            Body::Unknown | Body::Eof => None,
            Body::Broken => Some(buf.len()),
            Body::Length(total) => (buf.len() >= total).then_some(total),
            Body::Chunked(pos) => self.walk_chunks(buf, pos),
        }
    }

    fn frame_head(head: &[u8]) -> Body {
        let mut chunked = false;
        let mut length = None;
        for line in head.split(|&b| b == b'\n').skip(1) {
            if line.len() > MAX_FRAMING_LINE {
                continue;
            }
            let line = String::from_utf8_lossy(line).to_ascii_lowercase();
            if let Some(v) = line.strip_prefix("content-length:") {
                match v.trim().parse::<usize>() {
                    Ok(n) if length.is_none() => length = Some(n),
                    _ => return Body::Broken,
                }
            } else if line.starts_with("transfer-encoding:") {
                chunked = true;
            }
        }
        match (chunked, length) {
            (true, Some(_)) => Body::Broken,
            (true, None) => Body::Chunked(0),
            (false, Some(n)) => head.len().checked_add(n).map_or(Body::Broken, Body::Length),
            (false, None) => Body::Eof,
        }
    }

    /// Advances over whole chunks; complete at the terminating zero chunk (`0\r\n\r\n`).
    fn walk_chunks(&mut self, buf: &[u8], mut pos: usize) -> Option<usize> {
        loop {
            let rest = buf.get(pos..)?;
            let Some(eol) = rest.iter().take(32).position(|&b| b == b'\n') else {
                if rest.len() >= 32 {
                    self.body = Body::Broken;
                    return Some(buf.len());
                }
                self.body = Body::Chunked(pos);
                return None;
            };
            let line = &rest[..eol];
            let size = line.split(|&b| b == b';').next().unwrap_or_default();
            let size = std::str::from_utf8(size).unwrap_or_default().trim();
            let Ok(size) = usize::from_str_radix(size, 16) else {
                self.body = Body::Broken;
                return Some(buf.len());
            };
            let Some(data) = pos.checked_add(eol + 1) else {
                self.body = Body::Broken;
                return Some(buf.len());
            };
            if size == 0 {
                // No trailers are accepted: the final CRLF must follow.
                return (buf.len() >= data + 2).then_some(data + 2);
            }
            // Chunk data and its CRLF. Anything past the cap can never be accepted.
            let Some(next) = data
                .checked_add(size)
                .and_then(|n| n.checked_add(2))
                .filter(|&n| n <= upnp::MAX_HTTP_BYTES.saturating_add(2))
            else {
                self.body = Body::Broken;
                return Some(buf.len());
            };
            if buf.len() < next {
                self.body = Body::Chunked(pos);
                return None;
            }
            pos = next;
        }
    }
}

/// True once `buf` holds a whole response whose end is announced by its framing.
#[cfg(test)]
fn response_complete(buf: &[u8]) -> bool {
    Framer::default()
        .complete_len(buf)
        .is_some_and(|n| n <= buf.len())
}

#[cfg(test)]
mod tests;
