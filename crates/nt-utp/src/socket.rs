//! Address and connection-ID routing for a caller-owned UDP socket.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::num::NonZeroU8;
use std::time::Instant;

use bytes::Bytes;
use thiserror::Error;

use crate::conn::{Connection, State};
use crate::packet::{Datagram, Header, PacketError, PacketType};
use crate::pmtu::PmtuConfig;
use crate::{Config, IncomingConfig, Time};

mod challenge;
mod encode;
mod holepunch;
#[cfg(test)]
mod holepunch_tests;

use self::challenge::Challenges;
use self::encode::Encoder;

/// Stable key for a connection while it is registered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConnectionKey {
    /// Remote UDP endpoint.
    pub remote: SocketAddr,
    /// The initial local receive ID. A holepunch merge can change the wire ID
    /// returned by [Connection::recv_id] while leaving this key stable.
    pub recv_id: u16,
}

/// Result of routing an incoming datagram.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Received {
    /// The datagram was routed to an existing connection. The key may have
    /// been removed if a half-open connection could not be promoted.
    Routed(ConnectionKey),
    /// An incoming SYN or its overflow confirmation created a connection.
    Accepted(ConnectionKey),
    /// No connection matched or was created. A stateless reply may be pending.
    Ignored,
}

/// Connection registration failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum ConnectError {
    /// One of the adjacent connection IDs, or the requested holepunch slot,
    /// is in use at the same address.
    #[error("uTP connection ID collision")]
    IdInUse,
}

/// An encoded datagram and its destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Transmit {
    /// The remote UDP endpoint.
    pub remote: SocketAddr,
    /// Encoded uTP datagram.
    pub datagram: Bytes,
}

#[derive(Debug)]
struct Entry {
    connection: Connection,
    // Routing reservations are independent of the connection returned by connection_mut.
    alias_id: u16,
    wire_recv_id: u16,
    slot: Slot,
    deadline: Option<Instant>,
    queued: bool,
    borrowed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Slot {
    Outgoing,
    HalfOpen,
    Pending,
    HandedOff,
}

#[derive(Debug, Default, Clone, Copy)]
struct IncomingSlots {
    total: usize,
    half_open: usize,
    pending: usize,
}

enum Output<'a> {
    Connection(&'a mut Connection),
    Challenge(Header),
}

// Exactly one ordered entry per indexed connection with an armed timer.
type Deadline = (Instant, SocketAddr, u16);

impl Entry {
    fn clear_deadline(&mut self, key: ConnectionKey, deadlines: &mut BTreeSet<Deadline>) {
        if let Some(when) = self.deadline.take() {
            deadlines.remove(&(when, key.remote, key.recv_id));
        }
    }

    fn refresh(
        &mut self,
        key: ConnectionKey,
        deadlines: &mut BTreeSet<Deadline>,
        ready: &mut VecDeque<ConnectionKey>,
    ) {
        if !self.borrowed {
            let next = self.connection.poll_timeout();
            if self.deadline != next {
                self.clear_deadline(key, deadlines);
                if let Some(when) = next {
                    deadlines.insert((when, key.remote, key.recv_id));
                }
                self.deadline = next;
            }
        }

        // Check for output after input or a successful transmit. A peer that
        // cannot send parks until the next input. Keep at most one key per peer.
        if !self.queued {
            ready.push_back(key);
            self.queued = true;
        }
    }
}

/// Demultiplexes uTP datagrams and polls transmissions in round-robin order.
#[derive(Debug)]
pub struct Socket {
    config: Config,
    pmtu: Option<PmtuConfig>,
    connections: HashMap<ConnectionKey, Entry>,
    aliases: HashMap<ConnectionKey, ConnectionKey>,
    // Only merged responders whose receive ID differs from their stable key.
    recv_routes: HashMap<ConnectionKey, ConnectionKey>,
    holepunch: HashMap<SocketAddr, ConnectionKey>,
    deadlines: BTreeSet<Deadline>,
    ready: VecDeque<ConnectionKey>,
    borrowed: Vec<ConnectionKey>,
    changed_connections: Vec<ConnectionKey>,
    incoming_config: IncomingConfig,
    incoming: usize,
    incoming_by_ip: HashMap<IpAddr, IncomingSlots>,
    half_open: usize,
    challenges: Challenges,
    challenge_turn: bool,
    encoder: Encoder,
}

impl Socket {
    /// Creates an empty demultiplexer using the supplied connection defaults.
    pub fn new(config: Config) -> Self {
        Self::with_incoming_config(config, IncomingConfig::default())
    }

    /// Creates a demultiplexer with separate half-open and established limits.
    /// On overflow, eligible SYNs receive a bounded, stateless STATE reply.
    pub fn with_incoming_config(mut config: Config, incoming_config: IncomingConfig) -> Self {
        let incoming_config = incoming_config.normalize();
        config.delayed_ack_packets = config.delayed_ack_packets.or(NonZeroU8::new(4));
        Self {
            config,
            pmtu: None,
            connections: HashMap::new(),
            aliases: HashMap::new(),
            recv_routes: HashMap::new(),
            holepunch: HashMap::new(),
            deadlines: BTreeSet::new(),
            ready: VecDeque::new(),
            borrowed: Vec::new(),
            changed_connections: Vec::new(),
            incoming_config,
            incoming: 0,
            incoming_by_ip: HashMap::new(),
            half_open: 0,
            challenges: Challenges::new(incoming_config.syn_recv_timeout),
            challenge_turn: false,
            encoder: Encoder::default(),
        }
    }

    /// Enables automatic path MTU discovery on subsequently registered connections.
    /// See [`PmtuConfig`] for the link MTU and IP fragmentation requirements.
    /// macOS loopback peers are capped at the default 16 KiB link MTU minus
    /// the IPv4 or IPv6, UDP, and uTP headers. Smaller configured limits
    /// and ordinary probe-loss fallback still apply.
    /// Use [Connection::set_pmtu_discovery] for an existing connection.
    pub fn set_pmtu_discovery(&mut self, config: PmtuConfig) {
        self.pmtu = Some(config);
    }

    /// Applies a UDP socket's message-size error to PMTU-enabled connections for `remote`.
    /// `size` is the rejected UDP payload length, including the uTP header.
    /// Rejected padded probes retry their DATA immediately with the same sequence.
    /// Two reports of the same size at or below the confirmed MTU trigger fallback
    /// to the safe floor, lowered if the reported limit rules out that floor.
    /// Returns the keys with PMTU changes, pending output or new stream events.
    pub fn on_packet_too_large(
        &mut self,
        remote: SocketAddr,
        size: usize,
        now: Instant,
    ) -> &[ConnectionKey] {
        self.changed_connections.clear();
        for (&key, entry) in &mut self.connections {
            if key.remote == remote && entry.connection.on_packet_too_large(size, now) {
                entry.refresh(key, &mut self.deadlines, &mut self.ready);
                self.changed_connections.push(key);
            }
        }
        &self.changed_connections
    }

    /// Registers a new outgoing connection with caller-generated ID and sequence.
    pub fn connect(
        &mut self,
        remote: SocketAddr,
        recv_id: u16,
        initial_seq: u16,
        now: Instant,
    ) -> Result<ConnectionKey, ConnectError> {
        let connection = Connection::connect(self.config.clone(), recv_id, initial_seq, now);
        self.insert(remote, connection, Slot::Outgoing)
    }

    /// Routes a datagram and consumes the supplied random sequence only to accept a stateful SYN.
    pub fn handle_datagram(
        &mut self,
        remote: SocketAddr,
        datagram: Bytes,
        time: Time,
        initial_seq: impl FnOnce() -> u16,
    ) -> Result<Received, PacketError> {
        let datagram = Datagram::decode(datagram)?;
        let header = datagram.header();
        let wire_key = ConnectionKey {
            remote,
            recv_id: header.connection_id,
        };
        let kind = header.packet_type;

        let alias = if matches!(kind, PacketType::Syn | PacketType::Reset) {
            self.aliases.get(&wire_key).copied()
        } else {
            None
        };
        let key = alias.unwrap_or(wire_key);
        if kind == PacketType::Syn
            && let Some(&punch) = self.holepunch.get(&remote)
        {
            // Still allow a SYN retransmit on a separate inbound handshake
            // that was already registered through the ordinary accept path.
            let existing_responder = if let Some(key) = alias.filter(|&key| key != punch) {
                let Some(connection) = self.connection(key) else {
                    self.clear_stale_route(wire_key, key);
                    return Ok(Received::Ignored);
                };
                connection.state() == State::SynRecv
            } else {
                false
            };
            if !existing_responder {
                return Ok(self.handle_holepunch_syn(punch, datagram, time));
            }
        }
        let (key, entry) = if let Some(entry) = self.connections.get_mut(&key) {
            (key, Some(entry))
        } else if alias.is_some() {
            self.clear_stale_route(wire_key, key);
            return Ok(Received::Ignored);
        } else if let Some(&mapped) = self.recv_routes.get(&wire_key) {
            let Some(entry) = self.connections.get_mut(&mapped) else {
                self.clear_stale_route(wire_key, mapped);
                return Ok(Received::Ignored);
            };
            (mapped, Some(entry))
        } else {
            (key, None)
        };
        if let Some(entry) = entry {
            entry.connection.handle_owned(datagram, time);
            let promoted =
                entry.slot == Slot::HalfOpen && entry.connection.state() == State::Connected;
            if promoted {
                let ip = host_key(remote);
                let slots = self.incoming_by_ip.get_mut(&ip);
                if self.incoming >= self.config.max_incoming_connections
                    || (!ip.is_loopback()
                        && slots.as_ref().is_some_and(|slots| {
                            slots.pending >= self.config.max_pending_incoming_per_ip
                        }))
                {
                    self.remove(key);
                    return Ok(Received::Routed(key));
                }
                entry.slot = Slot::Pending;
                self.incoming += 1;
                self.half_open -= 1;
                if let Some(slots) = slots {
                    slots.half_open -= 1;
                    slots.pending += 1;
                }
            }
            entry.refresh(key, &mut self.deadlines, &mut self.ready);
            return Ok(Received::Routed(key));
        }

        let ip = host_key(remote);
        let slots = self.incoming_by_ip.get(&ip).copied().unwrap_or_default();
        if self.incoming >= self.config.max_incoming_connections
            || (!ip.is_loopback() && slots.total >= self.config.max_incoming_per_ip)
        {
            return Ok(Received::Ignored);
        }
        if kind != PacketType::Syn {
            if !ip.is_loopback() && slots.pending >= self.config.max_pending_incoming_per_ip {
                return Ok(Received::Ignored);
            }
            // A previously issued overflow challenge cannot register a second
            // stream after an explicit holepunch has reserved the endpoint.
            if self.holepunch.contains_key(&remote) {
                return Ok(Received::Ignored);
            }
            let Some(seq) = self.challenges.confirm(wire_key, header, time.now) else {
                return Ok(Received::Ignored);
            };
            if self.occupied(wire_key)
                || self.occupied(ConnectionKey {
                    remote,
                    recv_id: wire_key.recv_id.wrapping_sub(1),
                })
            {
                return Ok(Received::Ignored);
            }
            let connection =
                Connection::confirm_stateless(self.config.clone(), datagram, seq, time);
            self.challenges.cancel(wire_key);
            return Ok(self
                .insert(remote, connection, Slot::Pending)
                .map_or(Received::Ignored, Received::Accepted));
        }
        let recv_key = ConnectionKey {
            remote,
            recv_id: wire_key.recv_id.wrapping_add(1),
        };
        let packet = datagram.as_packet();
        if self.occupied(recv_key) || !packet.payload.is_empty() {
            return Ok(Received::Ignored);
        }
        // Keep challenge mode for this source until its replies expire so a
        // duplicate SYN cannot register the same key with a different sequence.
        // Stateful SYN-ACKs stay on the connection ready queue.
        if self.half_open >= self.incoming_config.max_half_open
            || slots.half_open >= self.incoming_config.max_half_open_per_ip
            || self.challenges.active(remote.ip().to_canonical(), time.now)
        {
            self.challenges.enqueue(recv_key, header, time.now);
            return Ok(Received::Ignored);
        }
        let Some(connection) = Connection::accept_with_incoming_config(
            self.config.clone(),
            self.incoming_config,
            packet,
            initial_seq(),
            time,
        ) else {
            return Ok(Received::Ignored);
        };
        Ok(self
            .insert(remote, connection, Slot::HalfOpen)
            .map_or(Received::Ignored, Received::Accepted))
    }

    /// Gets a registered connection by its stable key.
    pub fn connection(&self, key: ConnectionKey) -> Option<&Connection> {
        self.connections.get(&key).map(|entry| &entry.connection)
    }

    /// Gets a registered connection for application operations and event polling.
    ///
    /// The next transmit or timeout step reindexes the connection. Until then
    /// [`Self::poll_timeout`] checks its current deadline directly.
    pub fn connection_mut(&mut self, key: ConnectionKey) -> Option<&mut Connection> {
        let entry = self.connections.get_mut(&key)?;
        if !entry.borrowed {
            entry.clear_deadline(key, &mut self.deadlines);
            self.borrowed.push(key);
            entry.borrowed = true;
        }
        Some(&mut entry.connection)
    }

    /// Releases the pending handoff slot once the caller takes ownership of a
    /// confirmed incoming stream. The total incoming slot is held until removal.
    pub fn mark_handed_off(&mut self, key: ConnectionKey) {
        if let Some(entry) = self.connections.get_mut(&key)
            && entry.slot == Slot::Pending
        {
            entry.slot = Slot::HandedOff;
            if let Some(slots) = self.incoming_by_ip.get_mut(&host_key(key.remote)) {
                slots.pending -= 1;
            }
        }
    }

    /// Removes a connection and releases its ID pair and any incoming slot.
    ///
    /// Use [`Connection::is_reapable`] to preserve closure events, unread bytes,
    /// and acknowledgment of late FIN retransmissions.
    pub fn remove(&mut self, key: ConnectionKey) -> Option<Connection> {
        let mut entry = self.connections.remove(&key)?;
        self.clear_routes(key, entry.alias_id, entry.wire_recv_id);
        if self.holepunch.get(&key.remote) == Some(&key) {
            self.holepunch.remove(&key.remote);
        }
        entry.clear_deadline(key, &mut self.deadlines);
        if entry.queued {
            self.ready.retain(|&candidate| candidate != key);
        }
        if entry.borrowed {
            self.borrowed.retain(|&candidate| candidate != key);
        }
        self.release_incoming(key.remote, entry.slot);
        Some(entry.connection)
    }

    fn clear_routes(&mut self, key: ConnectionKey, alias_id: u16, wire_recv_id: u16) {
        self.aliases.remove(&ConnectionKey {
            recv_id: alias_id,
            ..key
        });
        if wire_recv_id != key.recv_id {
            self.recv_routes.remove(&ConnectionKey {
                recv_id: wire_recv_id,
                ..key
            });
        }
    }

    // The missing entry no longer has its wire IDs. Clean up the matching
    // routes we can identify without walking the tables.
    fn clear_stale_route(&mut self, wire: ConnectionKey, key: ConnectionKey) {
        if self.aliases.get(&wire) == Some(&key) {
            self.aliases.remove(&wire);
        }
        if self.recv_routes.get(&wire) == Some(&key) {
            self.recv_routes.remove(&wire);
        }
        if self.holepunch.get(&key.remote) == Some(&key) {
            self.holepunch.remove(&key.remote);
        }
    }

    /// Produces one owned datagram, rotating peers with pending output in FIFO order.
    /// Datagrams normally share reusable encoding slabs. If callers retain
    /// every slab, new datagrams use individually owned storage.
    pub fn poll_transmit(&mut self, time: Time) -> Option<Transmit> {
        self.poll_output(time, |output, encoder| match output {
            Output::Connection(connection) => connection
                .poll_output(time, |header, sack, payload, padding| {
                    encoder.encode(header, sack, payload, padding)
                }),
            Output::Challenge(header) => Some(encoder.encode(header, None, &[], 0)),
        })
        .map(|(key, datagram)| Transmit {
            remote: key.remote,
            datagram,
        })
    }

    /// Encodes a datagram into reusable storage and returns its routing key.
    /// A stateless handshake response has no registered connection yet.
    /// On success, send the new contents to the key's remote address. See
    /// [Connection::poll_transmit_into] for the buffer contract.
    pub fn poll_transmit_into(
        &mut self,
        time: Time,
        datagram: &mut Vec<u8>,
    ) -> Option<ConnectionKey> {
        self.poll_output(time, |output, _| match output {
            Output::Connection(connection) => {
                connection.poll_transmit_into(time, datagram).then_some(())
            }
            Output::Challenge(header) => {
                datagram.clear();
                header.write_datagram(datagram, None, &[], 0);
                Some(())
            }
        })
        .map(|(key, ())| key)
    }

    fn poll_output<T>(
        &mut self,
        time: Time,
        mut transmit: impl FnMut(Output<'_>, &mut Encoder) -> Option<T>,
    ) -> Option<(ConnectionKey, T)> {
        self.reconcile_borrows();
        let window = self.config.receive_buffer_bytes;
        let pending_challenge = self.challenges.has_pending();
        if pending_challenge && self.challenge_turn {
            self.challenge_turn = false;
            if let Some((key, header)) = self.challenges.poll(time, window) {
                return transmit(Output::Challenge(header), &mut self.encoder).map(|tx| (key, tx));
            }
        }
        while let Some(key) = self.ready.pop_front() {
            let Some(entry) = self.connections.get_mut(&key) else {
                continue;
            };
            entry.queued = false;
            if let Some(tx) = transmit(Output::Connection(&mut entry.connection), &mut self.encoder)
            {
                self.challenge_turn = pending_challenge;
                entry.refresh(key, &mut self.deadlines, &mut self.ready);
                return Some((key, tx));
            }
        }
        if !pending_challenge {
            return None;
        }
        let (key, header) = self.challenges.poll(time, window)?;
        transmit(Output::Challenge(header), &mut self.encoder).map(|tx| (key, tx))
    }

    /// Returns the earliest deadline across all registered connections.
    pub fn poll_timeout(&self) -> Option<Instant> {
        let indexed = self.deadlines.first().map(|deadline| deadline.0);
        indexed
            .into_iter()
            .chain(
                self.borrowed
                    .iter()
                    .filter_map(|&key| self.connection(key)?.poll_timeout()),
            )
            .min()
    }

    /// Drives expired timers across all registered connections.
    pub fn handle_timeout(&mut self, now: Instant) {
        self.handle_timeout_with_changes(now);
    }

    /// Drives expired timers and returns the connections that need service as
    /// a result. Each appears once, in deadline order. The returned keys may
    /// have new output, events or become eligible for removal. Expired half-open
    /// connections are removed here and their keys are included for caller cleanup.
    pub fn handle_timeout_with_changes(&mut self, now: Instant) -> &[ConnectionKey] {
        self.reconcile_borrows();
        // Take every expired entry out of the index first, then service each
        // connection exactly once. A connection whose deadline stays at or
        // before `now` after servicing (for example one that only advances
        // once its output is transmitted) is reindexed but not revisited in
        // this call, so the loop always terminates.
        let mut changes = std::mem::take(&mut self.changed_connections);
        changes.clear();
        while let Some(&(when, remote, recv_id)) = self.deadlines.first() {
            if when > now {
                break;
            }
            self.deadlines.pop_first();
            changes.push(ConnectionKey { remote, recv_id });
        }
        changes.retain(|&key| {
            let Some(entry) = self.connections.get_mut(&key) else {
                return false;
            };
            entry.deadline = None;
            let half_open_expired =
                entry.slot == Slot::HalfOpen && entry.connection.handshake_expired(now);
            let changed = entry.connection.service_timeout(now);
            if half_open_expired {
                self.remove(key);
                return true;
            }
            entry.refresh(key, &mut self.deadlines, &mut self.ready);
            changed
        });
        self.changed_connections = changes;
        &self.changed_connections
    }

    fn reconcile_borrows(&mut self) {
        for key in self.borrowed.drain(..) {
            let Some(entry) = self.connections.get_mut(&key) else {
                continue;
            };
            entry.borrowed = false;
            entry.refresh(key, &mut self.deadlines, &mut self.ready);
        }
    }

    fn occupied(&self, key: ConnectionKey) -> bool {
        self.connections.contains_key(&key)
            || self.aliases.contains_key(&key)
            || self.recv_routes.contains_key(&key)
    }

    fn release_incoming(&mut self, remote: SocketAddr, slot: Slot) {
        match slot {
            Slot::Outgoing => return,
            Slot::HalfOpen => self.half_open -= 1,
            Slot::Pending | Slot::HandedOff => self.incoming -= 1,
        }
        if let std::collections::hash_map::Entry::Occupied(mut entry) =
            self.incoming_by_ip.entry(host_key(remote))
        {
            let slots = entry.get_mut();
            slots.total -= 1;
            slots.half_open -= usize::from(slot == Slot::HalfOpen);
            slots.pending -= usize::from(slot == Slot::Pending);
            if slots.total == 0 {
                entry.remove();
            }
        }
    }

    fn insert(
        &mut self,
        remote: SocketAddr,
        mut connection: Connection,
        slot: Slot,
    ) -> Result<ConnectionKey, ConnectError> {
        let key = ConnectionKey {
            remote,
            recv_id: connection.recv_id(),
        };
        let alias = ConnectionKey {
            remote,
            recv_id: connection.send_id(),
        };
        if self.occupied(key) || self.occupied(alias) {
            return Err(ConnectError::IdInUse);
        }
        connection.set_path_payload_ceiling(PmtuConfig::socket_payload_ceiling(remote));
        if let Some(config) = self.pmtu {
            connection.set_pmtu_discovery(config);
        }
        let mut entry = Entry {
            connection,
            alias_id: alias.recv_id,
            wire_recv_id: key.recv_id,
            slot,
            deadline: None,
            queued: false,
            borrowed: false,
        };
        entry.refresh(key, &mut self.deadlines, &mut self.ready);
        self.connections.insert(key, entry);
        self.aliases.insert(alias, key);
        if slot != Slot::Outgoing {
            let slots = self.incoming_by_ip.entry(host_key(remote)).or_default();
            slots.total += 1;
            slots.half_open += usize::from(slot == Slot::HalfOpen);
            slots.pending += usize::from(slot == Slot::Pending);
        }
        match slot {
            Slot::Outgoing => {}
            Slot::HalfOpen => self.half_open += 1,
            Slot::Pending | Slot::HandedOff => self.incoming += 1,
        }
        Ok(key)
    }
}

fn host_key(remote: SocketAddr) -> IpAddr {
    match remote.ip().to_canonical() {
        IpAddr::V6(ip) if !ip.is_loopback() => {
            IpAddr::V6(Ipv6Addr::from_bits(ip.to_bits() & (u128::MAX << 64)))
        }
        ip => ip,
    }
}
