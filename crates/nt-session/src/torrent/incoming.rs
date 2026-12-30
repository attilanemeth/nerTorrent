//! Routed inbound sockets can wait briefly with the torrent actor for a queue grant.

use std::net::SocketAddr;
use std::time::Duration;

use bytes::BytesMut;
use nt_wire::Handshake;
use tokio::sync::OwnedSemaphorePermit;
use tokio::time::Instant;

use super::{Actor, BanKey, TorrentState};
use crate::admission::ConnPermit;
use crate::crypt::Crypto;
use crate::peer::Conn;
use crate::transport::Transport;

const MAX_PENDING: usize = 4;
const QUEUE_GRACE: Duration = Duration::from_secs(2);

#[derive(Debug)]
pub(crate) struct Incoming {
    pub(crate) cancel: tokio_util::sync::CancellationToken,
    pub(crate) stream: Transport,
    pub(crate) addr: SocketAddr,
    pub(crate) remote: Handshake,
    pub(crate) buf: BytesMut,
    pub(crate) crypto: Box<Crypto>,
    /// Held until the connection closes, including while waiting for a queue grant.
    pub(crate) permit: ConnPermit,
}

pub(super) struct PendingIncoming {
    pub(super) peer: Incoming,
    pub(super) deadline: Instant,
    _slot: OwnedSemaphorePermit,
}

impl Actor {
    pub(super) fn on_incoming(&mut self, peer: Incoming) {
        self.sync_private_tracker();
        let addr = peer.addr;
        if peer.cancel.is_cancelled()
            || matches!(self.state, TorrentState::Checking | TorrentState::Error)
            || self.user_paused
            || self.mv.is_some()
            || self.removal.is_some()
            || self.held_metadata.is_some()
            || self.banned.contains(&BanKey::of(addr))
            || self.fd_starved(super::maintenance::now())
        {
            return;
        }
        // The session checked the filter at accept time; a reload during the handshake
        // would otherwise leave this peer connected (the reload sweep never sees it).
        if self.shared.ip_filter.snapshot().is_blocked(addr.ip()) {
            self.shared.ip_filter.note_blocked(1);
            return;
        }
        if self.paused || self.queued {
            if self.queued && (!self.paused || !self.is_finished()) {
                self.expire_pending_incoming();
                if self.pending_incoming.len() < MAX_PENDING
                    && let Some(slot) = self.shared.admission.try_queue_waiter()
                {
                    self.pending_incoming.push_back(PendingIncoming {
                        peer,
                        deadline: Instant::now() + QUEUE_GRACE,
                        _slot: slot,
                    });
                    self.publish_seed_demand();
                    // Downloads still use the existing bounded queue-waiter signal.
                    self.queue_stats.publish_incoming(true);
                }
            }
            return;
        }
        if self.admit_incoming(addr, peer.remote.peer_id) {
            let peer_id = Some(peer.remote.peer_id);
            self.spawn_peer(
                addr,
                Conn::Incoming {
                    stream: peer.stream,
                    remote: peer.remote,
                    buf: peer.buf,
                    crypto: peer.crypto,
                },
                peer.permit,
                peer_id,
            );
        }
    }

    pub(super) fn expire_pending_incoming(&mut self) {
        let was_waiting = !self.pending_incoming.is_empty();
        let now = Instant::now();
        while self
            .pending_incoming
            .pop_front_if(|p| p.deadline <= now)
            .is_some()
        {}
        if was_waiting && self.pending_incoming.is_empty() {
            self.queue_stats.publish_incoming(false);
            self.publish_seed_demand();
        }
    }

    pub(super) fn start_pending_incoming(&mut self) {
        if self.queued || self.paused {
            return;
        }
        self.sync_private_tracker();
        while let Some(pending) = self.pending_incoming.pop_front() {
            if pending.deadline > Instant::now() {
                self.on_incoming(pending.peer);
            }
        }
        self.publish_seed_demand();
    }
}
