//! Seed availability is independent of permission to transfer payload.

use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use tokio::sync::oneshot;

use super::{Actor, PeerCmd, TorrentState, maintenance};
use crate::queue::SeedAdmission;

/// A grant may discover interest, but repeated handshakes cannot extend its lease.
const NEGOTIATION_LEASE: Duration = Duration::from_secs(5);
/// A pending storage read protects its grant only while it can demonstrate progress.
const UPLOAD_PROGRESS_LEASE: Duration = Duration::from_secs(5);

pub(super) struct SeedHold {
    epoch: u64,
    peers: HashSet<u32>,
    reply: oneshot::Sender<()>,
}

impl Actor {
    pub(super) fn seed_available(&self) -> bool {
        self.is_finished()
            && self.meta.is_some()
            && !self.paused
            && !self.user_paused
            && self.mv.is_none()
            && self.removal.is_none()
            && self.held_metadata.is_none()
    }

    pub(super) fn payload_upload_allowed(&self) -> bool {
        !self.paused
            && !self.queued
            && !self.user_paused
            && self.mv.is_none()
            && self.removal.is_none()
            && self.held_metadata.is_none()
            && matches!(
                self.state,
                TorrentState::Downloading | TorrentState::Seeding | TorrentState::Finished
            )
    }

    pub(super) fn sync_upload_gate(&self) {
        let suspended = !self.payload_upload_allowed();
        for peer in self.peers.values() {
            peer.counters
                .upload_suspended
                .store(suspended, Ordering::Release);
        }
    }

    pub(super) fn begin_seed_negotiation(&mut self) {
        if self.seed_available()
            && !self.queued
            && (!self.peers.is_empty()
                || !self.pending_incoming.is_empty()
                || !self.candidates.is_empty())
        {
            self.seed_negotiating_until
                .get_or_insert_with(|| maintenance::now() + NEGOTIATION_LEASE);
        }
    }

    fn seed_upload_work(&self) -> bool {
        self.peers
            .values()
            .any(|peer| peer.counters.upload_work.load(Ordering::Acquire) != 0)
    }

    pub(super) fn sample_seed_activity(&mut self, now: Instant) {
        let uploaded = self.ctx.uploaded.load(Ordering::Acquire);
        if uploaded > self.seed_uploaded_seen {
            self.seed_last_activity = Some(now);
            self.seed_work_started = Some(now);
        }
        self.seed_uploaded_seen = uploaded;
        if self.seed_upload_work() {
            self.seed_work_started.get_or_insert(now);
        } else {
            self.seed_work_started = None;
        }
    }

    pub(super) fn seed_admission(&self, now: Instant) -> SeedAdmission {
        if !self.seed_available() {
            return SeedAdmission::default();
        }
        let interested = self.peers.values().any(|peer| {
            peer.connected && !peer.closing && peer.peer_interested && !peer.upload_only
        });
        let recent = |at: Instant| now.saturating_duration_since(at) < UPLOAD_PROGRESS_LEASE;
        let uploading = self.ctx.uploaded.load(Ordering::Acquire) > self.seed_uploaded_seen
            || self.seed_last_activity.is_some_and(recent)
            || (self.seed_upload_work() && self.seed_work_started.is_none_or(recent));
        let candidates = self.candidates.iter().any(|addr| {
            self.known.get(addr).is_some_and(|info| {
                !info.active
                    && !info.is_dead()
                    && !info.known_seed
                    && info.retry_at().is_none()
                    && (!self.private
                        || self
                            .last_tracker
                            .is_some_and(|id| info.supplied_by(id, info.swarm_id)))
            })
        });
        SeedAdmission {
            incoming: !self.pending_incoming.is_empty(),
            candidates,
            interested,
            uploading,
            negotiating_until: self.seed_negotiating_until.filter(|&until| until > now),
            last_activity: self.seed_last_activity,
        }
    }

    pub(super) fn publish_seed_demand(&self) {
        self.queue_stats
            .publish_seed_admission(self.seed_admission(maintenance::now()));
    }

    /// Applying a hold closes the atomic upload gate first. Each peer acknowledges only
    /// after its previous socket write finished and queued/in-flight payload was discarded.
    /// Reads can finish later, but their results cannot be sent. Closing peers acknowledge
    /// through their normal disconnect, without forcing any other connection to close.
    pub(super) fn acknowledge_seed_hold(&mut self, reply: oneshot::Sender<()>) {
        self.seed_hold_epoch = self.seed_hold_epoch.wrapping_add(1);
        let epoch = self.seed_hold_epoch;
        let peers = self.peers.keys().copied().collect();
        self.seed_hold = Some(SeedHold {
            epoch,
            peers,
            reply,
        });
        for peer in self.peers.values() {
            let _ = peer.tx.send(PeerCmd::SuspendUploads(epoch));
        }
        self.finish_seed_hold();
    }

    pub(super) fn seed_peer_suspended(&mut self, key: u32, epoch: Option<u64>) {
        if let Some(hold) = &mut self.seed_hold
            && epoch.is_none_or(|epoch| hold.epoch == epoch)
        {
            hold.peers.remove(&key);
        }
        self.finish_seed_hold();
    }

    fn finish_seed_hold(&mut self) {
        if self
            .seed_hold
            .as_ref()
            .is_some_and(|hold| hold.peers.is_empty())
            && let Some(hold) = self.seed_hold.take()
        {
            let _ = hold.reply.send(());
        }
    }
}
