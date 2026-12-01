//! Moving a torrent's files to another save directory
//! (`TorrentHandle::move_storage`; the actor drives it through `advance_move`).
//!
//! # Protocol
//!
//! 1. **Pause and drain.** The torrent is paused like a user pause (no peers, no web seeds,
//!    no new blocks) and the move waits until nothing can touch the files any more: no
//!    peer, no disk or hash job, no checkpoint, no initial check, and the completion flush
//!    is done. Partial pieces held in memory stay as they are (they hold no file state);
//!    incomplete write-through pieces only need their writes to have landed. A spill
//!    accepted for read-back finishes on the old storage, including any FD retry. Its one
//!    verdict updates the picker before the storage swap.
//! 2. **Prepare** (blocking thread): open the new [`SaveDirectory`] (created if missing)
//!    and compute the layout's [`PreparedLayout`] there. If it is the directory the
//!    torrent already uses (same directory identity, however spelled), the move is a no-op.
//!    Otherwise the new keys are reserved
//!    session-wide, atomically, under a *shadow owner* while the old reservation stays:
//!    a clash with another torrent is [`MoveError::PathConflict`] and nothing has been
//!    touched. (A clash with the torrent's own old keys counts too, so a move into the
//!    torrent's own file tree is refused.)
//! 3. **Relocate** (blocking thread, never a tokio worker): `BoundFileStorage::relocate_with_journal`
//!    renames each existing payload on the same filesystem, otherwise copies it to a
//!    staging file, syncs, publishes and removes the source, one file at a time. Missing
//!    payloads stay missing; directories the torrent created are pruned from the old tree.
//! 4. **Swap** (actor): the new storage is wrapped in the *same* [`OutputGuard`] as the old
//!    one (the guard stands for the torrent's registration and reservation, so the torrent
//!    is unregistered only once the last holder of either storage is gone), the table's
//!    entry for the torrent is replaced by the new keys (the shadow reservation is
//!    dropped), the context is rebuilt around the new storage (counters carried over), the
//!    save path changes, and a checkpoint with the new path is written and awaited.
//! 5. **Resume** unless the torrent was paused before the call, or the user paused it while
//!    the move ran. A `resume` during the move only clears the "stay paused" wish.
//!
//! # Failure
//!
//! * Before relocation starts (cannot open the directory, conflict): nothing changed, the
//!   torrent resumes in place.
//! * Relocation fails part-way: the storage journal undoes changes made by this attempt.
//!   If that works the torrent runs from the old directory again (rebuilt storage, fresh keys) and
//!   the caller gets [`MoveError::Failed`]. If it does not, data may be in both
//!   directories: the torrent is left paused in the error state, both reservations stay
//!   held until it is removed, and the caller gets [`MoveError::Inconsistent`].
//! * A crash mid-move leaves the resume record with the old save path: the next start finds
//!   that path inconsistent with the files and checks the torrent again (never trusts the
//!   old record for files that are not there). A leftover `.nt-relocate-*.tmp` staging file
//!   may remain in the destination.
//! * Shutting the torrent down while a move runs drops the move's reply (the caller sees
//!   [`MoveError::Stopped`]). A relocation already running on its blocking thread is awaited
//!   (bounded) first, and no final flush or record is written against the old storage; the
//!   record on disk is the one from before the move, so the next start checks the torrent
//!   again. The shadow reservation is released when the relocation ends.

use std::io;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, PoisonError};

use nt_core::Id20;
use nt_storage::Storage;
use nt_storage::bound::{BoundFileStorage, PreparedLayout, SaveDirectory};
use tokio::sync::oneshot;
use tracing::{info, warn};

use super::{Actor, IoEvent, PieceState, make_ctx};
use crate::guard::{GuardedStorage, OutputGuard};
use crate::outputs::{OutputTable, shadow_owner};
use crate::session::stat_fn;
use crate::stats::TorrentState;

/// Why `TorrentHandle::move_storage` failed.
#[derive(Debug, thiserror::Error)]
pub enum MoveError {
    /// The torrent was shut down before the move finished.
    #[error("the torrent has been shut down")]
    Stopped,
    /// Another move of this torrent is running.
    #[error("another move of this torrent is already running")]
    InProgress,
    /// The torrent cannot be moved in its current state (failed, or still being set up).
    #[error("the torrent cannot be moved now: {0}")]
    BadState(&'static str),
    /// Another torrent (or this one, if the target lies inside its own files) holds the
    /// target paths. Nothing was moved.
    #[error("the target paths conflict with torrent {other}")]
    PathConflict {
        /// The torrent that holds the conflicting path.
        other: Id20,
    },
    /// The target directory could not be opened or prepared. Nothing was moved.
    #[error("cannot use the target directory: {0}")]
    Target(io::Error),
    /// The files were moved and the torrent runs from the new directory, but the resume
    /// record with the new path could not be written. The write is retried at every
    /// checkpoint interval; until one succeeds, a restart that reads the old record checks
    /// the torrent again instead of trusting it. A caller that keeps its own save path must
    /// store the new one.
    #[error("the files were moved, but the resume record with the new path could not be saved")]
    NotRecorded,
    /// Moving the files failed and the files were put back: the torrent is unchanged.
    #[error("moving the files failed (the torrent stays where it was): {0}")]
    Failed(io::Error),
    /// Moving the files failed and could not be undone: files may be in both directories.
    /// The torrent is paused in the error state until it is removed.
    #[error("moving the files failed ({error}) and could not be undone ({rollback})")]
    Inconsistent {
        /// What stopped the move.
        error: io::Error,
        /// Why putting the files back failed.
        rollback: io::Error,
    },
}

/// The concrete storage of a torrent and the guard that keeps its registration and output
/// reservation alive (see `guard.rs`). A storage swap wraps the new storage in the same guard.
#[derive(Clone)]
pub(crate) struct Bound {
    pub(crate) storage: Arc<BoundFileStorage>,
    pub(crate) guard: Arc<OutputGuard>,
}

/// The reservation of a move target, held beside the torrent's current one. Released when
/// dropped (also if the actor goes away while the relocation still runs).
pub(crate) struct Shadow {
    outputs: Arc<Mutex<OutputTable>>,
    owner: Id20,
}

impl std::fmt::Debug for Shadow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Shadow")
    }
}

impl Drop for Shadow {
    fn drop(&mut self) {
        if let Ok(mut t) = self.outputs.lock() {
            t.release(&self.owner);
        }
    }
}

type Reply = oneshot::Sender<Result<(), MoveError>>;

pub(super) struct MoveJob {
    dir: PathBuf,
    allowed_save_root: Option<PathBuf>,
    reply: Option<Reply>,
    /// Stay paused afterwards (it was paused before, or the user paused it meanwhile).
    keep_paused: bool,
    phase: Phase,
    /// What to answer once the checkpoint with the new path is written.
    outcome: Option<Result<(), MoveError>>,
    /// The blocking relocation, awaited by shutdown so that no final flush or record touches
    /// the files while they are being moved.
    relocation: Option<tokio::task::JoinHandle<()>>,
}

enum Phase {
    /// Paused; waiting for in-flight work to finish.
    Draining,
    /// Opening the target on a blocking thread.
    Preparing,
    /// Files are being moved on a blocking thread.
    Relocating,
    /// The swap is done; waiting for the record with the new path.
    Checkpointing,
}

/// What the blocking relocation ended with.
pub(crate) enum MoveOutcome {
    /// Every file is in the new directory.
    Moved(PreparedLayout),
    /// It failed, and the files are back in the old directory.
    RolledBack {
        error: io::Error,
        restored: PreparedLayout,
    },
    /// It failed and could not be undone.
    Stuck {
        error: io::Error,
        rollback: io::Error,
    },
}

impl std::fmt::Debug for MoveOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MoveOutcome")
    }
}

type Prepared = io::Result<(SaveDirectory, PreparedLayout)>;

impl Actor {
    /// A move is past the drain: the old storage is being used by the blocking thread, so
    /// no disk job may start.
    pub(super) fn move_io_busy(&self) -> bool {
        self.mv
            .as_ref()
            .is_some_and(|j| matches!(j.phase, Phase::Preparing | Phase::Relocating))
    }

    /// `pause`/`resume` while a move runs only change what happens afterwards.
    pub(super) fn move_wish_paused(&mut self, paused: bool) -> bool {
        if let Some(job) = &mut self.mv {
            job.keep_paused = paused;
            return true;
        }
        false
    }

    pub(super) fn start_move(
        &mut self,
        dir: PathBuf,
        allowed_save_root: Option<PathBuf>,
        before_metadata: bool,
        reply: Reply,
    ) {
        if self.mv.is_some() {
            let _ = reply.send(Err(MoveError::InProgress));
            return;
        }
        if self.state == TorrentState::Error {
            let _ = reply.send(Err(MoveError::BadState(
                "the torrent is in the error state",
            )));
            return;
        }
        if self.meta.is_none() {
            // Nothing is on disk yet: the new path is used when the metadata arrives.
            if self.fetch.is_some() || self.layer_fetch.is_some() {
                info!(dir = %dir.display(), "save path changed before the metadata is known");
                self.save_dir = dir;
                self.allowed_save_root = allowed_save_root;
                let _ = reply.send(Ok(()));
            } else {
                let _ = reply.send(Err(MoveError::BadState(
                    "the metadata is being set up; try again",
                )));
            }
            return;
        }
        if before_metadata {
            let _ = reply.send(Err(MoveError::BadState(
                "metadata arrived during the path change; try again",
            )));
            return;
        }
        if self.bound.is_none() {
            let _ = reply.send(Err(MoveError::BadState("the storage is not ready")));
            return;
        }
        info!(name = %self.name(), dir = %dir.display(), "moving the torrent's files");
        // Only the user's pause is a wish to keep: a queue hold is applied again by the
        // resume at the end, and the queue's later grants take effect then.
        let keep_paused = self.user_paused;
        self.pause();
        self.mv = Some(MoveJob {
            dir,
            allowed_save_root,
            reply: Some(reply),
            keep_paused,
            phase: Phase::Draining,
            outcome: None,
            relocation: None,
        });
        self.publish();
        self.advance_move();
    }

    /// Everything that could still touch the files is finished. Like the recheck drain,
    /// except that partial pieces without a write in flight may stay.
    fn move_drained(&self) -> bool {
        self.state != TorrentState::Checking
            && !self.selecting()
            && (self.state != TorrentState::Seeding || self.durable)
            && self.peers.is_empty()
            && self.check_in_flight == 0
            && !self.resume_pending
            && self.file_preparation != super::FilePreparation::Pending
            && !self.lengths_pending
            && !self.links.busy()
            && !self.ckpt.in_flight
            && !self.recheck_drain
            && !self.recheck_invalidating
            && self.range_reads == 0
            && self.reads.idle()
            && !self.flush_retry
            && self.pending_disk.is_empty()
            && self.pending_checks.is_empty()
            && self.pending_hash.is_empty()
            && self.pending_v2.is_empty()
            && self.pieces.values().all(|p| match p {
                PieceState::Mem(_) => true,
                PieceState::Spill(s) => s.pending == 0 && !s.hashing,
                PieceState::Hashing { .. }
                | PieceState::Writing
                | PieceState::VerifyWriting { .. } => false,
            })
    }

    /// Called after every message, I/O event and tick while a move runs.
    pub(super) fn advance_move(&mut self) {
        let Some(job) = &self.mv else {
            return;
        };
        match job.phase {
            Phase::Draining => {
                if self.state == TorrentState::Error {
                    self.finish_move(
                        Err(MoveError::BadState("the torrent is in the error state")),
                        true,
                    );
                } else if self.move_drained() {
                    self.prepare_move();
                }
            }
            Phase::Checkpointing => {
                if !self.ckpt.in_flight && !self.links.busy() {
                    let outcome = self.mv.as_mut().and_then(|j| j.outcome.take());
                    self.finish_move(outcome.unwrap_or(Ok(())), true);
                }
            }
            Phase::Preparing | Phase::Relocating => {}
        }
    }

    fn prepare_move(&mut self) {
        let Some(job) = &mut self.mv else {
            return;
        };
        job.phase = Phase::Preparing;
        let dir = job.dir.clone();
        let allowed_save_root = job.allowed_save_root.clone();
        let layout = self.ctx.storage.layout().clone();
        let io = self.ctx.io.clone();
        tokio::task::spawn_blocking(move || {
            let prepared: Prepared =
                SaveDirectory::open_within(&dir, allowed_save_root.as_deref(), true).and_then(
                    |root| {
                        let prepared = layout.output_path_keys_in(&root)?;
                        Ok((root, prepared))
                    },
                );
            let _ = io.send(IoEvent::MovePrepared(Box::new(prepared)));
        });
    }

    pub(super) fn on_move_prepared(&mut self, prepared: Prepared) {
        if !matches!(self.mv.as_ref().map(|j| &j.phase), Some(Phase::Preparing)) {
            return;
        }
        let (root, prepared) = match prepared {
            Ok(p) => p,
            Err(e) => {
                self.finish_move(Err(MoveError::Target(e)), true);
                return;
            }
        };
        let owner = self.ctx.info_hash;
        let keys: Vec<_> = prepared.keys().cloned().collect();
        let same_root = self
            .bound
            .as_ref()
            .is_some_and(|b| b.storage.save_directory().same_directory(&root));
        let reserved = {
            let mut t = self
                .shared
                .outputs
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if same_root {
                None
            } else {
                Some(t.reserve(shadow_owner(owner), &keys))
            }
        };
        match reserved {
            None => {
                info!(name = %self.name(), "the torrent already lives in that directory");
                self.finish_move(Ok(()), true);
                return;
            }
            Some(Err(other)) => {
                self.finish_move(Err(MoveError::PathConflict { other }), true);
                return;
            }
            Some(Ok(())) => {}
        }
        let shadow = Arc::new(Shadow {
            outputs: Arc::clone(&self.shared.outputs),
            owner: shadow_owner(owner),
        });
        let (Some(bound), Some(job)) = (self.bound.clone(), self.mv.as_mut()) else {
            return;
        };
        job.phase = Phase::Relocating;
        let io = self.ctx.io.clone();
        let gate = self.shared.cfg.move_gate.clone();
        let handle = tokio::task::spawn_blocking(move || {
            if let Some(gate) = gate {
                gate.wait();
            }
            // Held until the relocation is over, so neither the torrent's registration and
            // reservation nor the target reservation can go while files are moving.
            let _hold = bound.guard.clone();
            let outcome = run_move(&bound.storage, &root, &prepared);
            let _ = io.send(IoEvent::MoveDone(Box::new(outcome), shadow));
        });
        if let Some(job) = self.mv.as_mut() {
            job.relocation = Some(handle);
        }
    }

    /// Shutdown: waits (bounded) for a running relocation to end. Returns whether the files
    /// were being moved, in which case the caller must not flush or write a record against
    /// the old storage (the record on disk is the one from before the move).
    pub(super) async fn await_relocation(&mut self) -> bool {
        let Some(job) = self.mv.as_mut() else {
            return false;
        };
        let Some(handle) = job.relocation.take() else {
            return false;
        };
        if tokio::time::timeout(std::time::Duration::from_secs(30), handle)
            .await
            .is_err()
        {
            warn!("a storage move is still running at shutdown; stopping without waiting");
        }
        true
    }

    pub(super) fn on_move_done(&mut self, outcome: MoveOutcome, shadow: Arc<Shadow>) {
        if !matches!(self.mv.as_ref().map(|j| &j.phase), Some(Phase::Relocating)) {
            return;
        }
        let Some(dir) = self.mv.as_ref().map(|j| j.dir.clone()) else {
            return;
        };
        match outcome {
            MoveOutcome::Moved(fresh) => {
                info!(name = %self.name(), dir = %dir.display(), "files moved");
                self.install_storage(fresh, dir, Ok(()));
                drop(shadow);
            }
            MoveOutcome::RolledBack { error, restored } => {
                warn!(name = %self.name(), error = %error, "moving the files failed; they were put back");
                let old = self.save_dir.clone();
                self.install_storage(restored, old, Err(MoveError::Failed(error)));
                drop(shadow);
            }
            MoveOutcome::Stuck { error, rollback } => {
                warn!(
                    name = %self.name(), error = %error, rollback = %rollback,
                    "moving the files failed and could not be undone"
                );
                // Both reservations stay (the old one with the torrent, the target one in
                // the actor) until the torrent is removed.
                self.stuck_shadow = Some(shadow);
                self.fail(format!(
                    "moving the files failed ({error}) and could not be undone ({rollback}); \
                     files may be in both directories"
                ));
                self.finish_move(Err(MoveError::Inconsistent { error, rollback }), false);
            }
        }
    }

    /// Replaces the storage by one over `prepared` (files now under `dir`), keeping the
    /// torrent's guard, and writes a checkpoint with the new save path.
    fn install_storage(
        &mut self,
        prepared: PreparedLayout,
        dir: PathBuf,
        outcome: Result<(), MoveError>,
    ) {
        let Some(bound) = self.bound.clone() else {
            return;
        };
        let owner = self.ctx.info_hash;
        let keys: Vec<_> = prepared.keys().cloned().collect();
        self.log_preallocation_fallback();
        let (calls, bytes) = bound.storage.write_counts();
        self.write_calls_before_move += calls;
        self.write_call_bytes_before_move += bytes;
        let storage = self.shared.bound_storage(prepared, self.preallocation);
        let stat = stat_fn(&storage);
        self.shared
            .outputs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .promote(owner, &shadow_owner(owner), &keys);
        // The selection layer (skipped files, parts store) is rebuilt around the new storage.
        let selective: Arc<dyn Storage> = match self.select.selection.take() {
            Some(sel) => {
                let sel = sel.rebind(Arc::clone(&storage));
                let layer = sel.storage();
                self.select.selection = Some(sel);
                layer
            }
            None => Arc::clone(&storage) as Arc<dyn Storage>,
        };
        let guarded: Arc<dyn Storage> =
            Arc::new(GuardedStorage::new(selective, Arc::clone(&bound.guard)));
        let old = Arc::clone(&self.ctx);
        let mut ctx = make_ctx(
            &self.shared,
            owner,
            self.meta.as_deref(),
            guarded,
            stat,
            old.events.clone(),
            old.io.clone(),
        );
        if let Some(c) = Arc::get_mut(&mut ctx) {
            c.downloaded
                .store(old.downloaded.load(Ordering::Relaxed), Ordering::Relaxed);
            c.unrequested
                .store(old.unrequested.load(Ordering::Relaxed), Ordering::Relaxed);
            c.uploaded
                .store(old.uploaded.load(Ordering::Relaxed), Ordering::Relaxed);
            c.webseed_downloaded.store(
                old.webseed_downloaded.load(Ordering::Relaxed),
                Ordering::Relaxed,
            );
            c.hash_server = Arc::clone(&old.hash_server);
        }
        drop(old);
        self.ctx = ctx;
        self.bound = Some(Bound {
            storage,
            guard: bound.guard,
        });
        self.save_dir = dir;
        // The owned links moved with the files: record them at their new place (the move
        // reply waits for it).
        self.persist_links();
        if let Some(job) = &mut self.mv {
            job.phase = Phase::Checkpointing;
            job.outcome = Some(outcome);
        }
        // The record carries the save path: write it now and wait for it.
        self.ckpt.dirty = true;
        self.ckpt.urgent = true;
        self.dispatch_checkpoint(super::maintenance::now());
        if self.ckpt.dir.is_some() && !self.ckpt.in_flight {
            // The record could not even be started: it stays dirty and is retried.
            self.move_record_failed();
        }
        self.advance_move();
    }

    /// The checkpoint that carries a move's new save path failed (or never started): the
    /// files are in place and the torrent runs from there, but a restart would read the old
    /// path. The record stays dirty and is retried; the caller is told it is not durable yet.
    pub(super) fn move_record_failed(&mut self) {
        if let Some(job) = &mut self.mv
            && matches!(job.phase, Phase::Checkpointing)
            && matches!(job.outcome, Some(Ok(())))
        {
            job.outcome = Some(Err(MoveError::NotRecorded));
            warn!("the resume record with the new save path could not be written");
        }
    }

    fn finish_move(&mut self, result: Result<(), MoveError>, resume: bool) {
        let Some(mut job) = self.mv.take() else {
            return;
        };
        if resume && !job.keep_paused {
            self.resume();
        }
        self.publish();
        self.pump_select();
        // `read_range` calls that waited for the move go on against the (new) storage.
        self.pump_readers();
        if let Some(reply) = job.reply.take() {
            let _ = reply.send(result);
        }
        // A removal that waited for the move.
        self.run_link_removal();
    }
}

/// The blocking part: move, and undo on failure.
fn run_move(
    source: &BoundFileStorage,
    root: &SaveDirectory,
    destination: &PreparedLayout,
) -> MoveOutcome {
    match source.relocate_with_journal(root, destination) {
        Ok(fresh) => MoveOutcome::Moved(fresh),
        Err(mut failure) => {
            let error = failure.source;
            match failure.journal.undo() {
                Ok(restored) => MoveOutcome::RolledBack { error, restored },
                Err(rollback) => MoveOutcome::Stuck { error, rollback },
            }
        }
    }
}
