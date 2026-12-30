//! NAT traversal by hole punching (BEP 55, `ut_holepunch`). The message codec and the sans-IO
//! state machines of the three roles live in `nt_wire::holepunch`; this module is the torrent
//! actor's policy around them. Nothing here blocks or holds state outside the actor.
//!
//! * **Relay.** A connected peer that sent `rendezvous` for another connected peer gets a
//!   `connect` for each side, or the BEP's error. Each initiating IP address may ask 8 times a
//!   minute and at most [`MAX_RELAY_INITIATORS`] addresses are tracked. The endpoint we give a
//!   target for a peer is the UDP endpoint we see for a uTP connection, and `ip:listen port`
//!   for a TCP one (uTP shares the listener's port number).
//! * **Initiator.** When a direct dial of an address fails and a peer that supports
//!   `ut_holepunch` told us (through PEX, flag 0x08) about that address, we ask that peer for
//!   an introduction. At most [`MAX_PENDING_RENDEZVOUS`] requests are outstanding, each times
//!   out after 10 s, and a target that failed is left alone for 60 s.
//! * **Target** (and the initiator once its relay answered): on `connect` both ends open a uTP
//!   connection to each other at once ([`crate::peer::Conn::Holepunch`]). The attempts are
//!   capped per torrent and per relay, deduplicated, and subject to the same IP filter, ban,
//!   connection-limit and private-address rules as any other outgoing connection.
//!
//! Holepunch connections are plaintext (see `DECISIONS.md`) and are shown as
//! `PeerSource::Holepunch` with the `holepunched` flag. Private torrents never take part.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::time::{Duration, Instant};

use nt_wire::holepunch::{
    Action, Holepunch as Initiator, HolepunchConfig, HolepunchMessage, Relay, RelayConfig,
    RelayDecision, Target, TargetConfig, TargetStatus,
};
use tracing::{debug, trace};

use super::{Actor, BanKey, Conn, PeerEntry, Source};
use crate::addr::is_public;
use crate::config::{EncryptionPolicy, SessionConfig, UtpPolicy};
use crate::peer::PeerCmd;
use crate::stats::TorrentState;
use crate::transport::TransportKind;

/// Initiating IP addresses a torrent keeps a rendezvous quota for.
const MAX_RELAY_INITIATORS: usize = 64;
/// Rendezvous requests answered per initiating IP address and minute.
const RELAY_REQUESTS_PER_MINUTE: usize = 8;
/// Rendezvous requests of ours awaiting an answer, per torrent.
const MAX_PENDING_RENDEZVOUS: usize = 4;
/// Targets (pending and in backoff) the initiator remembers.
const MAX_TRACKED_RENDEZVOUS: usize = 64;
/// uTP attempts started on `connect` messages at once, per torrent.
const MAX_PUNCH_DIALS: usize = 8;
/// Remembered punch endpoints (running and recent), per torrent.
const MAX_TRACKED_PUNCH: usize = 128;
/// Punch dials one relay peer may have running at once (it could name any endpoint).
const MAX_DIALS_PER_RELAY: usize = 2;

/// A running BEP 55 dial, kept in the peer entry until it connects or fails.
#[derive(Clone, Copy, Debug)]
pub(super) struct PunchDial {
    /// The endpoint we dial, as the relay named it.
    pub(super) endpoint: SocketAddr,
    /// The relay connection that sent the `connect`.
    pub(super) relay: u32,
}

/// The state machines of the three roles for one torrent.
pub(super) struct Punch {
    relay: Relay<IpAddr>,
    pub(super) target: Target,
    initiator: Initiator<u32>,
}

impl Punch {
    pub(super) fn busy(&self) -> bool {
        self.target.pending_count() != 0 || self.initiator.pending_count() != 0
    }

    pub(super) fn new() -> Self {
        Self {
            relay: Relay::with_config(RelayConfig {
                max_initiators: MAX_RELAY_INITIATORS,
                max_requests_per_window: RELAY_REQUESTS_PER_MINUTE,
                window: Duration::from_secs(60),
            })
            .unwrap_or_default(),
            target: Target::with_config(TargetConfig {
                max_pending: MAX_PUNCH_DIALS,
                max_tracked: MAX_TRACKED_PUNCH,
                ..TargetConfig::default()
            })
            .unwrap_or_default(),
            initiator: Initiator::with_config(HolepunchConfig {
                max_pending: MAX_PENDING_RENDEZVOUS,
                max_tracked: MAX_TRACKED_RENDEZVOUS,
                ..HolepunchConfig::default()
            })
            .unwrap_or_default(),
        }
    }
}

/// What the relay needs to know about a connected peer.
#[derive(Clone, Copy, Debug)]
pub(super) struct View {
    pub(super) key: u32,
    /// The address of the connection.
    pub(super) addr: SocketAddr,
    /// Where the peer accepts connections, if known.
    pub(super) listen: Option<SocketAddr>,
    pub(super) utp: bool,
    /// Both sides negotiated `ut_holepunch`.
    pub(super) holepunch: bool,
}

fn canon(a: SocketAddr) -> SocketAddr {
    SocketAddr::new(a.ip().to_canonical(), a.port())
}

impl View {
    /// The endpoint a third peer should dial to reach this one.
    fn endpoint(&self) -> Option<SocketAddr> {
        if self.utp {
            Some(self.addr)
        } else {
            self.listen
        }
    }

    /// Whether `endpoint` is this peer's address or listen address.
    fn is(&self, endpoint: SocketAddr) -> bool {
        let key = canon(endpoint);
        canon(self.addr) == key || self.listen.is_some_and(|l| canon(l) == key)
    }
}

/// The connected peers of the torrent as the relay sees them.
fn views(
    peers: &HashMap<u32, PeerEntry>,
    swarm_id: nt_core::Id20,
) -> impl Iterator<Item = View> + Clone + '_ {
    peers
        .iter()
        .filter(move |(_, p)| p.connected && !p.closing && p.swarm_id == swarm_id)
        .map(|(&key, p)| View {
            key,
            addr: p.addr,
            listen: p.listen,
            utp: p.transport == TransportKind::Utp,
            holepunch: p.holepunch,
        })
}

/// Address rules for the endpoints a relay may name.
pub(super) struct Policy<'a> {
    /// Private and loopback endpoints are allowed (a local-only session, or a peer on the LAN).
    pub(super) local: bool,
    /// The session's IP filter.
    pub(super) blocked: &'a dyn Fn(IpAddr) -> bool,
}

/// Handles one `rendezvous` as a relay: the messages to send, as (peer key, message). Empty
/// for anything that is ignored silently (a quota that is used up, a message from a peer
/// without `ut_holepunch`, an initiator whose endpoint is unknown).
pub(super) fn plan_rendezvous<'a, I>(
    relay: &mut Relay<IpAddr>,
    peers: I,
    from: u32,
    msg: HolepunchMessage,
    policy: &Policy<'_>,
    now: Instant,
) -> Vec<(u32, HolepunchMessage)>
where
    I: Iterator<Item = View> + Clone + 'a,
{
    let HolepunchMessage::Rendezvous(target) = msg else {
        return Vec::new();
    };
    let Some(me) = peers.clone().find(|v| v.key == from && v.holepunch) else {
        return Vec::new();
    };
    let Some(initiator) = me.endpoint() else {
        return Vec::new();
    };
    let found = peers.clone().find(|v| v.key != from && v.is(target));
    let status = if me.is(target) {
        TargetStatus::SelfEndpoint
    } else if canon(target).is_ipv6() != canon(initiator).is_ipv6() {
        // A punch needs both ends on one address family.
        TargetStatus::Invalid
    } else if !(policy.local || is_public(target.ip())) || (policy.blocked)(target.ip()) {
        TargetStatus::Invalid
    } else if let Some(t) = &found {
        TargetStatus::Connected {
            supports_holepunch: t.holepunch,
        }
    } else {
        TargetStatus::Disconnected
    };
    let quota_key = me.addr.ip().to_canonical();
    match relay.on_message(quota_key, initiator, msg, status, true, now) {
        Some(RelayDecision::ConnectBoth {
            to_initiator,
            to_target,
        }) => match found {
            Some(t) => vec![(from, to_initiator), (t.key, to_target)],
            None => Vec::new(),
        },
        Some(RelayDecision::Reply(reply)) => vec![(from, reply)],
        None => Vec::new(),
    }
}

/// Whether a dial of ours may be a simultaneous open: uTP is up and the policies allow a
/// plaintext uTP connection (holepunch connections are never encrypted). One check for both
/// sides of the promise: what we advertise (`ut_holepunch`) and what we admit.
pub(crate) fn punch_dial_allowed(cfg: &SessionConfig, utp_up: bool) -> bool {
    utp_up && cfg.utp != UtpPolicy::Disabled && cfg.encryption != EncryptionPolicy::Required
}

/// Whether we advertise `ut_holepunch` to a peer: enabled, not a private torrent, and a
/// holepunch dial would be admitted. A peer must not be sent to us for a connection we refuse.
pub(crate) fn holepunch_advertised(cfg: &SessionConfig, private: bool, utp_up: bool) -> bool {
    cfg.enable_holepunch && !private && punch_dial_allowed(cfg, utp_up)
}

impl Actor {
    /// Whether this torrent takes part in BEP 55 right now.
    fn holepunch_on(&self) -> bool {
        self.shared.cfg.enable_holepunch
            && !self.private
            && self.network.as_ref().is_some_and(|n| n.has_utp())
            && !self.paused
            && !self.queued
            && matches!(
                self.state,
                TorrentState::Downloading | TorrentState::Seeding | TorrentState::Finished
            )
    }

    /// Whether a dial of ours to `endpoint` may use the simultaneous open: the uTP driver of
    /// its family is up and the policies allow plaintext uTP.
    fn can_punch(&self, endpoint: SocketAddr) -> bool {
        punch_dial_allowed(
            &self.shared.cfg,
            self.network
                .as_ref()
                .is_some_and(|n| !n.cancel.is_cancelled() && n.utp_for(endpoint).is_some()),
        )
    }

    /// A BEP 55 message from a connected peer that negotiated the extension.
    pub(super) fn on_holepunch_msg(&mut self, key: u32, msg: HolepunchMessage) {
        if !self.holepunch_on() {
            return;
        }
        let Some(from) = self.peers.get(&key) else {
            return;
        };
        if !from.connected || from.closing || !from.holepunch {
            return;
        }
        let now = super::maintenance::now();
        match msg {
            HolepunchMessage::Rendezvous(_) => self.relay_rendezvous(key, msg, now),
            HolepunchMessage::Connect(endpoint) => {
                match self.hp.initiator.on_message(key, msg, now) {
                    Some(Action::ConnectUtp(target)) => self.punch_dial(target, key, now),
                    // No request of ours: the relay introduces us to the endpoint (target role).
                    _ => self.punch_dial(endpoint, key, now),
                }
            }
            HolepunchMessage::Error { .. } => {
                if let Some(Action::Failed { target, reason }) =
                    self.hp.initiator.on_message(key, msg, now)
                {
                    debug!(%target, ?reason, "holepunch rendezvous refused");
                }
            }
        }
    }

    fn relay_rendezvous(&mut self, key: u32, msg: HolepunchMessage, now: Instant) {
        let Some(from) = self.peers.get(&key) else {
            return;
        };
        let local = self.local_only() || !is_public(from.addr.ip());
        let swarm_id = from.swarm_id;
        let filter = self.shared.ip_filter.snapshot();
        let blocked = |ip: IpAddr| filter.is_blocked(ip);
        let plan = plan_rendezvous(
            &mut self.hp.relay,
            views(&self.peers, swarm_id),
            key,
            msg,
            &Policy {
                local,
                blocked: &blocked,
            },
            now,
        );
        for (to, m) in plan {
            if let Some(p) = self.peers.get(&to) {
                // A full mailbox drops it: the initiator times out.
                let _ = p.tx.send(PeerCmd::Holepunch(m));
            }
        }
    }

    /// Starts the simultaneous uTP open to `endpoint`, named by relay `relay`, if every rule
    /// for an outgoing connection allows it.
    fn punch_dial(&mut self, endpoint: SocketAddr, relay: u32, now: Instant) {
        let Some(relay_peer) = self.peers.get(&relay) else {
            return;
        };
        let relay_ip = relay_peer.addr.ip();
        let swarm_id = relay_peer.swarm_id;
        let local = self.local_only() || !is_public(relay_ip);
        let cap = self.shared.cfg.max_peers_per_torrent;
        let strict = self.shared.cfg.strict_loopback_per_ip;
        if !self.can_punch(endpoint)
            || self.fd_starved(super::maintenance::now())
            || self.live_peers() >= cap
            || !(local || is_public(endpoint.ip()))
            || self.banned.contains(&BanKey::of(endpoint))
            || Self::ip_taken(&self.peers, endpoint, strict)
        {
            return;
        }
        let dials = self
            .peers
            .values()
            .filter(|p| p.punch.is_some_and(|d| d.relay == relay))
            .count();
        if dials >= MAX_DIALS_PER_RELAY {
            return;
        }
        let filter = self.shared.ip_filter.snapshot();
        if filter.is_blocked(endpoint.ip()) {
            self.shared.ip_filter.note_blocked(1);
            return;
        }
        let connected = views(&self.peers, swarm_id).any(|v| v.is(endpoint));
        let Some(permit) = self.shared.admission.try_conn() else {
            return;
        };
        let msg = HolepunchMessage::Connect(endpoint);
        if self
            .hp
            .target
            .on_message(msg, connected, Some(relay_ip), now)
            .is_none()
        {
            return;
        }
        // Remember the address like any other peer (its failures count), but never queue it
        // for a direct dial.
        self.known.insert(endpoint, Source::Pex, swarm_id);
        if let Some(info) = self.known.get_mut(&endpoint) {
            info.active = true;
        }
        debug!(%endpoint, "holepunch: opening uTP connection");
        let key = self.spawn_peer(endpoint, Conn::Holepunch(swarm_id), permit, None);
        if let Some(p) = self.peers.get_mut(&key) {
            p.holepunched = true;
            p.punch = Some(PunchDial { endpoint, relay });
        }
    }

    /// A direct dial of `addr` failed: ask the peer that told us it supports BEP 55 to
    /// introduce us.
    pub(super) fn try_rendezvous(&mut self, addr: SocketAddr) {
        if !self.holepunch_on() || self.state != TorrentState::Downloading || !self.can_punch(addr)
        {
            return;
        }
        let Some(via) = self.known.get(&addr).and_then(|i| i.holepunch_via) else {
            return;
        };
        let usable = self
            .peers
            .get(&via)
            .is_some_and(|p| p.connected && !p.closing && p.holepunch && p.addr != addr);
        if !usable || self.live_peers() >= self.shared.cfg.max_peers_per_torrent {
            return;
        }
        match self
            .hp
            .initiator
            .start(addr, via, super::maintenance::now())
        {
            Ok(Action::Send { relay, message }) => {
                if let Some(p) = self.peers.get(&relay) {
                    debug!(%addr, "holepunch: asking a relay for an introduction");
                    let _ = p.tx.send(PeerCmd::Holepunch(message));
                }
            }
            Ok(_) => {}
            Err(e) => trace!(%addr, error = %e, "holepunch: no rendezvous"),
        }
    }

    /// Expires rendezvous requests whose relay never answered.
    pub(super) fn holepunch_tick(&mut self, now: Instant) {
        for action in self.hp.initiator.tick(now) {
            if let Action::Failed { target, reason } = action {
                debug!(%target, ?reason, "holepunch rendezvous failed");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use nt_wire::holepunch::{ErrorCode, StartError};

    use super::*;

    #[test]
    fn holepunch_is_advertised_only_when_a_dial_would_be_admitted() {
        let cfg = |enc, utp| SessionConfig {
            encryption: enc,
            utp,
            ..SessionConfig::default()
        };
        let plain = cfg(EncryptionPolicy::Disabled, UtpPolicy::Enabled);
        assert!(holepunch_advertised(&plain, false, true));
        // Every case the admission refuses is not advertised either.
        let required = cfg(EncryptionPolicy::Required, UtpPolicy::Enabled);
        assert!(!punch_dial_allowed(&required, true));
        assert!(!holepunch_advertised(&required, false, true));
        let no_utp = cfg(EncryptionPolicy::Disabled, UtpPolicy::Disabled);
        assert!(!holepunch_advertised(&no_utp, false, true));
        assert!(!holepunch_advertised(&plain, false, false));
        assert!(!holepunch_advertised(&plain, true, true));
    }

    fn ep(last: u8, port: u16) -> SocketAddr {
        SocketAddr::from((Ipv4Addr::new(203, 0, 113, last), port))
    }

    fn pub_ep(a: u8, port: u16) -> SocketAddr {
        SocketAddr::from((Ipv4Addr::new(8, 8, a, 1), port))
    }

    fn view(key: u32, addr: SocketAddr, holepunch: bool) -> View {
        View {
            key,
            addr,
            listen: Some(addr),
            utp: true,
            holepunch,
        }
    }

    fn plan(
        relay: &mut Relay<IpAddr>,
        peers: &[View],
        from: u32,
        target: SocketAddr,
        local: bool,
    ) -> Vec<(u32, HolepunchMessage)> {
        plan_rendezvous(
            relay,
            peers.iter().copied(),
            from,
            HolepunchMessage::Rendezvous(target),
            &Policy {
                local,
                blocked: &|ip| ip == IpAddr::from(Ipv4Addr::new(8, 8, 66, 1)),
            },
            Instant::now(),
        )
    }

    fn error(target: SocketAddr, code: ErrorCode) -> HolepunchMessage {
        HolepunchMessage::Error { target, code }
    }

    #[test]
    fn relay_introduces_two_connected_peers() {
        let (a, b) = (pub_ep(1, 1000), pub_ep(2, 2000));
        let peers = [view(1, a, true), view(2, b, true)];
        let mut relay = Relay::default();
        assert_eq!(
            plan(&mut relay, &peers, 1, b, false),
            vec![
                (1, HolepunchMessage::Connect(b)),
                (2, HolepunchMessage::Connect(a)),
            ]
        );
    }

    #[test]
    fn relay_answers_with_the_errors_of_the_bep() {
        let (a, b, c) = (pub_ep(1, 1000), pub_ep(2, 2000), pub_ep(3, 3000));
        let peers = [view(1, a, true), view(2, b, false)];
        let mut relay = Relay::default();
        // Not connected, no extension on the target, the initiator itself, a blocked address
        // and a private one on a public session.
        for (target, code) in [
            (c, ErrorCode::NotConnected),
            (b, ErrorCode::NoSupport),
            (a, ErrorCode::NoSelf),
            (pub_ep(66, 1), ErrorCode::NoSuchPeer),
            (SocketAddr::from(([10, 0, 0, 1], 5)), ErrorCode::NoSuchPeer),
        ] {
            assert_eq!(
                plan(&mut relay, &peers, 1, target, false),
                vec![(1, error(target, code))],
                "{target}"
            );
        }
        // A local session may name private endpoints.
        let lan = SocketAddr::from(([10, 0, 0, 1], 5));
        assert_eq!(
            plan(&mut relay, &peers, 1, lan, true),
            vec![(1, error(lan, ErrorCode::NotConnected))]
        );
    }

    #[test]
    fn relay_ignores_peers_without_the_extension_and_unknown_endpoints() {
        let (a, b) = (pub_ep(1, 1000), pub_ep(2, 2000));
        let mut relay = Relay::default();
        let peers = [view(1, a, false), view(2, b, true)];
        assert!(plan(&mut relay, &peers, 1, b, false).is_empty());
        // A TCP peer that never told us its listen port has no endpoint to give.
        let mut tcp = view(1, a, true);
        tcp.utp = false;
        tcp.listen = None;
        let peers = [tcp, view(2, b, true)];
        assert!(plan(&mut relay, &peers, 1, b, false).is_empty());
        // Other messages are not for the relay.
        let peers = [view(1, a, true), view(2, b, true)];
        assert!(
            plan_rendezvous(
                &mut relay,
                peers.iter().copied(),
                1,
                HolepunchMessage::Connect(b),
                &Policy {
                    local: false,
                    blocked: &|_| false
                },
                Instant::now()
            )
            .is_empty()
        );
    }

    #[test]
    fn relay_uses_the_listen_port_of_a_tcp_peer() {
        let (a, b) = (pub_ep(1, 1000), pub_ep(2, 2000));
        // `a` connected over TCP from an ephemeral port and announced port 6881.
        let tcp = View {
            key: 1,
            addr: pub_ep(1, 50_000),
            listen: Some(pub_ep(1, 6881)),
            utp: false,
            holepunch: true,
        };
        let peers = [tcp, view(2, b, true)];
        let mut relay = Relay::default();
        assert_eq!(
            plan(&mut relay, &peers, 1, b, false),
            vec![
                (1, HolepunchMessage::Connect(b)),
                (2, HolepunchMessage::Connect(pub_ep(1, 6881))),
            ]
        );
        let _ = a;
    }

    #[test]
    fn relay_rate_limits_each_initiator_and_bounds_its_table() {
        let (a, b) = (pub_ep(1, 1000), pub_ep(2, 2000));
        let peers = [view(1, a, true), view(2, b, true)];
        let mut relay = Punch::new().relay;
        for _ in 0..RELAY_REQUESTS_PER_MINUTE {
            assert!(!plan(&mut relay, &peers, 1, b, false).is_empty());
        }
        assert!(plan(&mut relay, &peers, 1, b, false).is_empty());
        // Many initiators: the table never outgrows its bound.
        for i in 0..200u8 {
            let init = pub_ep(100 + (i % 100), 1000 + u16::from(i));
            let peers = [view(1, init, true), view(2, b, true)];
            let _ = plan(&mut relay, &peers, 1, b, false);
            assert!(relay.tracked_initiators() <= MAX_RELAY_INITIATORS);
        }
    }

    #[test]
    fn initiator_is_bounded_and_backs_off() {
        let mut hp = Punch::new().initiator;
        let t0 = Instant::now();
        for i in 0..MAX_PENDING_RENDEZVOUS {
            assert!(hp.start(ep(i as u8, 6881), 7, t0).is_ok());
        }
        assert_eq!(
            hp.start(ep(200, 6881), 7, t0).unwrap_err(),
            StartError::AtCapacity
        );
        assert_eq!(
            hp.start(ep(0, 6881), 8, t0).unwrap_err(),
            StartError::AlreadyPending
        );
        // Unanswered requests time out and the target is left alone for a while.
        let later = t0 + Duration::from_secs(11);
        assert_eq!(hp.tick(later).len(), MAX_PENDING_RENDEZVOUS);
        assert_eq!(
            hp.start(ep(0, 6881), 7, later).unwrap_err(),
            StartError::Backoff
        );
        assert!(hp.start(ep(200, 6881), 7, later).is_ok());
        assert!(
            hp.start(ep(0, 6881), 7, later + Duration::from_secs(61))
                .is_ok()
        );
    }

    #[test]
    fn target_dials_are_capped_and_deduplicated() {
        let mut t = Punch::new().target;
        let now = Instant::now();
        let relay_ip = Some(IpAddr::from([8, 8, 1, 1]));
        let connect = |n: u16| HolepunchMessage::Connect(pub_ep(9, 1000 + n));
        assert!(t.on_message(connect(0), false, relay_ip, now).is_some());
        // The same endpoint again, an endpoint we are connected to, and the other family.
        assert!(t.on_message(connect(0), false, relay_ip, now).is_none());
        assert!(t.on_message(connect(1), true, relay_ip, now).is_none());
        let v6 = HolepunchMessage::Connect("[2001:db8::1]:5".parse().unwrap());
        assert!(t.on_message(v6, false, relay_ip, now).is_none());
        for n in 1..MAX_PUNCH_DIALS as u16 {
            assert!(t.on_message(connect(n), false, relay_ip, now).is_some());
        }
        assert!(t.on_message(connect(99), false, relay_ip, now).is_none());
        assert_eq!(t.pending_count(), MAX_PUNCH_DIALS);
        t.finish(pub_ep(9, 1000), now);
        assert!(t.on_message(connect(99), false, relay_ip, now).is_some());
    }
}
