use std::io;
use std::sync::Arc;

use nt_storage::bound::BoundFileStorage;
use tokio::sync::oneshot;

use super::{Actor, FilePreparation, PieceState, ShutdownRequest};

pub(crate) type PrepareReply = oneshot::Sender<io::Result<PreparedPayloadRemoval>>;

#[derive(Debug)]
enum Decision {
    Restore(oneshot::Sender<()>),
    Shutdown(oneshot::Sender<io::Result<()>>),
}

/// A live torrent with its payload and symlink work suspended for journal capture.
#[derive(Debug)]
#[must_use]
pub struct PreparedPayloadRemoval {
    storage: Option<Arc<BoundFileStorage>>,
    decision: oneshot::Sender<Decision>,
}

impl PreparedPayloadRemoval {
    /// The bound storage, if metadata has been installed.
    #[must_use]
    pub fn storage(&self) -> Option<&Arc<BoundFileStorage>> {
        self.storage.as_ref()
    }

    /// Restore the torrent after a rejected deletion.
    pub async fn restore(self) {
        let (reply, restored) = oneshot::channel();
        if self.decision.send(Decision::Restore(reply)).is_ok() {
            let _ = restored.await;
        }
    }

    /// Keep payload I/O suspended after the removal has been published.
    pub fn commit(self) -> CommittedPayloadRemoval {
        CommittedPayloadRemoval(Some(self.decision))
    }
}

/// A published removal. Even if its cleanup task is dropped, the torrent shuts down.
#[derive(Debug)]
#[must_use]
pub struct CommittedPayloadRemoval(Option<oneshot::Sender<Decision>>);

impl CommittedPayloadRemoval {
    /// Shut down and wait for the final checkpoint and flush.
    pub async fn shutdown(mut self) {
        let stopped = self.request_shutdown();
        let _ = stopped.await;
    }

    fn request_shutdown(&mut self) -> oneshot::Receiver<io::Result<()>> {
        let (reply, stopped) = oneshot::channel();
        if let Some(decision) = self.0.take() {
            let _ = decision.send(Decision::Shutdown(reply));
        }
        stopped
    }
}

impl Drop for CommittedPayloadRemoval {
    fn drop(&mut self) {
        if self.0.is_some() {
            drop(self.request_shutdown());
        }
    }
}

impl Actor {
    pub(super) fn prepare_payload_removal(&mut self, reply: PrepareReply) {
        if self.seed_only() {
            let _ = reply.send(Err(io::Error::other(
                "seed-only storage cannot delete shared payload",
            )));
            return;
        }
        if self.mv.is_some() || self.removal.is_some() {
            let _ = reply.send(Err(io::Error::other("a storage operation is in progress")));
            return;
        }
        self.removal = Some(reply);
        self.apply_pause();
    }

    /// Work admitted before a pause can still touch storage while it drains.
    pub(super) fn payload_io_drained(&self) -> bool {
        self.peers.is_empty()
            && self.check_in_flight == 0
            && !self.resume_pending
            && !self.binding_pending
            && self.file_preparation != FilePreparation::Pending
            && !self.lengths_pending
            && !self.select.busy
            && !self.links.busy()
            && !self.ckpt.in_flight
            && !self.recheck_invalidating
            && self.range_reads == 0
            && self.reads.idle()
            && !self.flush_retry
            && self.flush_pending.is_none()
            && self.pending_disk.is_empty()
            && self.pending_checks.is_empty()
            && self.pending_hash.is_empty()
            && self.pending_v2.is_empty()
            && self.pieces.values().all(|piece| match piece {
                PieceState::Mem(_) => true,
                PieceState::Spill(spill) => spill.pending == 0 && !spill.hashing,
                PieceState::Hashing { .. }
                | PieceState::Writing
                | PieceState::VerifyWriting { .. } => false,
            })
    }

    pub(super) fn removal_ready(&self) -> bool {
        self.removal.as_ref().is_some_and(|reply| {
            reply.is_closed()
                || (!self.metadata_binding
                    && !self.saved_metadata_pending
                    && self.storage_lost.as_ref().is_none_or(|lost| !lost.probing)
                    && self.payload_io_drained())
        })
    }

    /// The library owns the journal decision. While it inspects storage and publishes
    /// the record, process no events that could create new work against the snapshot.
    pub(super) async fn hold_payload_for_removal(&mut self) -> Option<ShutdownRequest> {
        let reply = self.removal.take()?;
        let (decision, decided) = oneshot::channel();
        let storage = self.bound.as_ref().map(|bound| Arc::clone(&bound.storage));
        let decision = if reply
            .send(Ok(PreparedPayloadRemoval { storage, decision }))
            .is_ok()
        {
            decided.await.ok()
        } else {
            None
        };
        let restored = match decision {
            Some(Decision::Shutdown(reply)) => return Some(ShutdownRequest::Plain(reply)),
            Some(Decision::Restore(reply)) => Some(reply),
            None => None,
        };
        self.apply_pause();
        self.pump_select();
        if !self.queued || self.user_paused {
            self.start_deferred_check();
        }
        self.pump_check();
        self.pump_readers();
        if std::mem::take(&mut self.links.again) {
            self.create_links();
        }
        self.run_link_removal();
        if let Some(reply) = restored {
            let _ = reply.send(());
        }
        None
    }
}
