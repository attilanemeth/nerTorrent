use std::net::SocketAddr;
use std::time::Instant;

use bytes::Bytes;

use crate::Time;
use crate::conn::State;
use crate::packet::Datagram;

use super::{ConnectError, ConnectionKey, Received, Slot, Socket};

impl Socket {
    /// Opens one BEP 55 connection to an endpoint. Generate independent random
    /// values for `recv_id` and `initial_seq`, as for [Self::connect].
    ///
    /// Of two emitted SYNs, the lexicographically smaller (ID, sequence) wins.
    /// This compares the same wire values behind NAT. Exactly equal proposals
    /// keep retransmitting until timeout. An incoming SYN can win immediately
    /// if our SYN has yet to be emitted. The loser responds with standard BEP 29
    /// IDs and keeps its connection key, pending bytes and application events.
    /// For SYN ID N, the responder sends STATE with N and receives DATA with
    /// N + 1 (wrapping), as in libtorrent's ordinary incoming handshake.
    /// Regular [Self::connect] calls do not opt into this arbitration.
    ///
    /// An already registered incoming handshake can be claimed with its own
    /// key, up to and including confirmation if its Connected event is still
    /// pending. Treat confirmed incoming connections as owned once that event
    /// has been polled. The endpoint's holepunch registration suppresses new
    /// incoming streams while the connection is registered.
    pub fn connect_holepunch(
        &mut self,
        remote: SocketAddr,
        recv_id: u16,
        initial_seq: u16,
        now: Instant,
    ) -> Result<ConnectionKey, ConnectError> {
        if let Some(&key) = self.holepunch.get(&remote) {
            let Some(connection) = self.connection(key) else {
                self.holepunch.remove(&remote);
                return Err(ConnectError::IdInUse);
            };
            if !matches!(connection.state(), State::Closed | State::Reset) {
                return Err(ConnectError::IdInUse);
            }
        }
        let key = if let Some(key) = self.early_incoming(remote, now) {
            let claim = self
                .connections
                .get_mut(&key)
                .filter(|entry| entry.slot != Slot::Outgoing);
            debug_assert!(claim.is_some(), "selected incoming connection is claimable");
            let entry = claim.ok_or(ConnectError::IdInUse)?;
            let slot = entry.slot;
            entry.slot = Slot::Outgoing;
            entry.connection.claim_incoming();
            self.release_incoming(remote, slot);
            key
        } else {
            self.connect(remote, recv_id, initial_seq, now)?
        };
        self.challenges.cancel_remote(remote);
        self.holepunch.insert(remote, key);
        Ok(key)
    }

    fn early_incoming(&self, remote: SocketAddr, now: Instant) -> Option<ConnectionKey> {
        if self.half_open == 0 && self.incoming == 0 {
            return None;
        }
        self.connections
            .iter()
            .filter(|(key, entry)| {
                key.remote == remote
                    && match entry.slot {
                        Slot::HalfOpen => {
                            entry.connection.state() == State::SynRecv
                                && !entry.connection.handshake_expired(now)
                        }
                        Slot::Pending => {
                            entry.connection.state() == State::Connected
                                && entry.connection.has_connected_event()
                        }
                        Slot::Outgoing | Slot::HandedOff => false,
                    }
            })
            .map(|(&key, _)| key)
            .min_by_key(|key| key.recv_id)
    }

    pub(super) fn handle_holepunch_syn(
        &mut self,
        key: ConnectionKey,
        datagram: Datagram<Bytes>,
        time: Time,
    ) -> Received {
        if !datagram.as_packet().payload.is_empty() {
            return Received::Ignored;
        }
        let header = datagram.header();
        let Some(entry) = self.connections.get_mut(&key) else {
            let wire = ConnectionKey {
                recv_id: header.connection_id,
                ..key
            };
            self.clear_stale_route(wire, key);
            return Received::Ignored;
        };
        let conn = &entry.connection;
        if conn.state() == State::SynRecv && conn.send_id() == header.connection_id {
            entry.connection.handle_owned(datagram, time);
            entry.refresh(key, &mut self.deadlines, &mut self.ready);
            return Received::Routed(key);
        }
        if conn.state() != State::SynSent
            || conn
                .sent_syn()
                .is_some_and(|local| local <= (header.connection_id, header.seq_nr))
        {
            return Received::Ignored;
        }
        let send = ConnectionKey {
            recv_id: header.connection_id,
            ..key
        };
        let recv = ConnectionKey {
            recv_id: header.connection_id.wrapping_add(1),
            ..key
        };
        let (alias_id, wire_recv_id) = (entry.alias_id, entry.wire_recv_id);
        if self.occupied_by_other(send, key) || self.occupied_by_other(recv, key) {
            return Received::Ignored;
        }

        let entry = self.connections.get_mut(&key);
        debug_assert!(
            entry.is_some(),
            "connection remains registered during SYN merge"
        );
        let Some(entry) = entry else {
            self.clear_stale_route(send, key);
            return Received::Ignored;
        };
        entry.alias_id = send.recv_id;
        entry.wire_recv_id = recv.recv_id;
        entry
            .connection
            .adopt_syn(self.incoming_config, header, time);
        entry.refresh(key, &mut self.deadlines, &mut self.ready);
        self.clear_routes(key, alias_id, wire_recv_id);
        self.aliases.insert(send, key);
        if recv != key {
            self.recv_routes.insert(recv, key);
        }
        Received::Routed(key)
    }

    fn occupied_by_other(&self, wire: ConnectionKey, key: ConnectionKey) -> bool {
        (wire != key && self.connections.contains_key(&wire))
            || self.aliases.get(&wire).is_some_and(|owner| *owner != key)
            || self
                .recv_routes
                .get(&wire)
                .is_some_and(|owner| *owner != key)
    }
}
