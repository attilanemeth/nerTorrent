//! Moving a torrent's files to another save directory
//! (`TorrentHandle::move_storage`; the actor drives it through `advance_move`).
//!
//! # Protocol
//!
//! 1. **Pause and drain.** The torrent is paused like a user pause (no peers, no web seeds,
//!    no new blocks) and the move waits until nothing can touch the files any more: no
//!    peer, no disk or hash job, no checkpoint, no running initial check, and the completion flush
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
//! 3. **Relocate** (blocking thread, never a tokio worker): `BoundFileStorage::relocate_reversibly_with_recovery`
//!    renames each existing payload on the same filesystem, otherwise copies it to a
//!    staging file, syncs, publishes and removes the source, one file at a time. Missing
//!    payloads stay missing; directories the torrent created are pruned from the old tree.
//!    A library can supply copy evidence for a retry and acknowledge durable publication
//!    of new off-length copies before their source names are removed.
//! 4. **Approve** (optional): a library owner can save the new path before the actor
//!    swaps storage. Both reservations and the journal stay held, and payload I/O
//!    stays paused. If the owner rejects the move, the blocking worker undoes it.
//!    A metadata-less magnet defers metadata binding until the path is decided.
//! 5. **Swap** (actor): the new storage is wrapped in the *same* [`OutputGuard`] as the old
//!    one (the guard stands for the torrent's registration and reservation, so the torrent
//!    is unregistered only once the last holder of either storage is gone), the table's
//!    entry for the torrent is replaced by the new keys (the shadow reservation is
//!    dropped), the context is rebuilt around the new storage (counters carried over), the
//!    save path changes. Uncertain pieces are invalidated and verified through the new
//!    storage before a checkpoint with the new path is written and awaited.
//!    If the initial check has yet to start, the move writes an invalidated resume
//!    record and the check writes the first checkpoint with verified progress.
//! 6. **Resume** unless the torrent was paused before the call, or the user paused it while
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
//!   old record for files that are not there). A library with a durable copy record can
//!   reopen the torrent with its initial check deferred and retry the move. The installed
//!   storage is then checked at the destination. A leftover `.nt-relocate-*.tmp` staging
//!   file may remain in the destination.
//! * Shutting the torrent down while a move runs drops the move's reply (the caller sees
//!   [`MoveError::Stopped`]). A relocation already running on its blocking thread is awaited
//!   (bounded) first, and no final flush or record is written against the old storage; the
//!   record on disk is the one from before the move, so the next start checks the torrent
//!   again. A staged relocation without approval is undone at shutdown. The shadow
//!   reservation is released when the relocation or undo ends.

use std::io;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use nt_core::{Bitfield, Id20, PieceIndex};
use nt_storage::Storage;
use nt_storage::bound::{
    BoundFileStorage, PreparedLayout, RelocateJournal, RelocateRecovery, RelocateVerification,
    SaveDirectory,
};
use tokio::sync::oneshot;
use tracing::{info, warn};

use super::{Actor, IoEvent, make_ctx};
use crate::guard::{GuardedStorage, OutputGuard};
use crate::outputs::{OutputTable, shadow_owner};
use crate::session::{stat_fn, with_output_table};
use crate::stats::TorrentState;
use crate::{SaveLocation, SaveVolume, save_volume};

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
    /// record with the new path could not be written. Checkpointing is retried once the
    /// torrent is eligible. A caller that keeps its own save path must store the new one.
    #[error("the files were moved, but the resume record with the new path could not be saved")]
    NotRecorded,
    /// The chosen location was installed, but the old resume record could not be durably
    /// invalidated before the deferred initial check. A restart may still see the old record.
    #[error("cannot invalidate the resume record after relocating the files: {0}")]
    ResumeInvalidation(io::Error),
    /// The chosen location was installed, but verification stopped with a torrent error.
    #[error("verifying the files after relocation failed: {0}")]
    Verification(String),
    /// Moving the files failed and the torrent was restored to its original location.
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
        with_output_table(&self.outputs, |table| {
            table.release(&self.owner);
        });
    }
}

type Reply = oneshot::Sender<Result<(), MoveError>>;
pub(crate) type DestinationBinding = (SaveVolume, bool);
type MoveReady = oneshot::Sender<(oneshot::Sender<bool>, Option<DestinationBinding>)>;

#[derive(Debug)]
pub(crate) struct MoveApproval {
    pub(crate) ready: MoveReady,
    pub(crate) recovery: Option<RelocateRecovery>,
    pub(crate) pinned: Option<DestinationBinding>,
}

/// A storage move awaiting the result of an external library save.
/// Dropping it before deciding rejects the move.
#[derive(Debug)]
pub struct PendingStorageMove {
    pub(crate) decision: oneshot::Sender<bool>,
    pub(crate) done: oneshot::Receiver<Result<(), MoveError>>,
    pub(crate) destination: Option<DestinationBinding>,
}

impl PendingStorageMove {
    /// Returns the destination volume and whether its directory has yet to be
    /// created. Save both with the destination path before committing the move.
    /// For an unresolved magnet staying at the same path, returns `None` to
    /// keep the existing binding.
    #[must_use]
    pub fn destination_binding(&self) -> Option<&(SaveVolume, bool)> {
        self.destination.as_ref()
    }

    /// Commits the move if `saved` is true, otherwise restores the original storage.
    /// The returned future resolves after the session settles the move.
    ///
    /// # Errors
    /// Returns an error if the session stopped, the chosen storage could not be
    /// verified or checkpointed, or the rejected move could not be undone.
    pub fn finish(self, saved: bool) -> impl Future<Output = Result<(), MoveError>> {
        let _ = self.decision.send(saved);
        async move { self.done.await.map_err(|_| MoveError::Stopped)? }
    }
}

pub(super) struct MoveJob {
    dir: PathBuf,
    allowed_save_root: Option<PathBuf>,
    destination: Option<DestinationBinding>,
    reply: Option<Reply>,
    ready: Option<MoveReady>,
    recovery: Option<RelocateRecovery>,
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
    /// The library owner is saving the proposed path. Keep the old storage unmodified
    /// in the actor and keep its I/O closed until the decision arrives.
    AwaitingCommit {
        decision: oneshot::Receiver<bool>,
        moved: Option<Box<PendingRelocation>>,
    },
    /// The installed storage is being checked while transfers remain paused.
    Verifying,
    /// The swap is done; waiting for the record with the new path.
    Checkpointing,
}

struct PendingRelocation {
    fresh: PreparedLayout,
    journal: RelocateJournal,
    shadow: Arc<Shadow>,
}

/// What the blocking relocation ended with.
pub(crate) enum MoveOutcome {
    /// Relocation completed. Keep its journal until the winning layout is decided.
    Moved(PreparedLayout, RelocateJournal),
    /// The approved layout and the evidence established by the completed move.
    Install(PreparedLayout, Vec<Option<RelocateVerification>>),
    /// It failed, and the files are back in the old directory.
    RolledBack {
        error: Option<io::Error>,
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

pub(crate) type Prepared = io::Result<(SaveDirectory, PreparedLayout, SaveVolume)>;

impl Actor {
    /// A move is past the drain: the old storage is being used by the blocking thread, so
    /// no disk job may start.
    pub(super) fn move_io_busy(&self) -> bool {
        self.mv.as_ref().is_some_and(|j| {
            matches!(
                j.phase,
                Phase::Preparing | Phase::Relocating | Phase::AwaitingCommit { .. }
            )
        })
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
        destination: Option<io::Result<DestinationBinding>>,
        before_metadata: bool,
        approval: Option<MoveApproval>,
        reply: Reply,
    ) {
        if self.seed_only() {
            let _ = reply.send(Err(MoveError::BadState(
                "seed-only torrents cannot move shared payload",
            )));
            return;
        }
        let (ready, recovery, pinned) = approval.map_or((None, None, None), |approval| {
            (Some(approval.ready), approval.recovery, approval.pinned)
        });
        if self.mv.is_some() || self.removal.is_some() {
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
                let destination =
                    if crate::resume::absolute(&dir) == crate::resume::absolute(&self.save_dir) {
                        // The path can now be an empty mount point on the system disk.
                        None
                    } else {
                        match destination.transpose() {
                            Ok(binding) => binding,
                            Err(error) => {
                                let _ = reply.send(Err(MoveError::Target(error)));
                                return;
                            }
                        }
                    };
                if let Some(ready) = ready {
                    self.mv = Some(MoveJob {
                        dir,
                        allowed_save_root,
                        destination,
                        reply: Some(reply),
                        ready: Some(ready),
                        recovery,
                        keep_paused: true,
                        phase: Phase::Draining,
                        outcome: None,
                        relocation: None,
                    });
                    self.await_move_commit(None);
                } else {
                    self.set_magnet_move_path(dir, allowed_save_root, destination);
                    let _ = reply.send(Ok(()));
                }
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
        if self.defer_check_for_move && self.storage_lost.is_some() {
            let _ = reply.send(Err(MoveError::BadState(
                "the recorded source is unavailable",
            )));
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
            destination: pinned,
            reply: Some(reply),
            ready,
            recovery,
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
        (self.state != TorrentState::Checking || self.check_deferred)
            && (self.defer_check_for_move || !self.selecting())
            && (!self.is_finished() || self.durable)
            && !self.recheck_drain
            && self.payload_io_drained()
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
            Phase::Verifying => match self.state {
                TorrentState::Checking => {}
                TorrentState::Error => {
                    let error = self
                        .error
                        .clone()
                        .unwrap_or_else(|| "torrent stopped".into());
                    self.finish_move(Err(MoveError::Verification(error)), false);
                }
                _ => self.checkpoint_move(),
            },
            Phase::Preparing | Phase::Relocating | Phase::AwaitingCommit { .. } => {}
        }
    }

    fn prepare_move(&mut self) {
        let Some(job) = &mut self.mv else {
            return;
        };
        job.phase = Phase::Preparing;
        let dir = job.dir.clone();
        let allowed_save_root = job.allowed_save_root.clone();
        let pinned = job.destination.clone();
        let retry = job
            .recovery
            .as_ref()
            .is_some_and(RelocateRecovery::is_retry);
        let layout = self.ctx.storage.layout().clone();
        let io = self.ctx.io.clone();
        let output_mutations = self.output_mutations.clone();
        tokio::task::spawn_blocking(move || {
            let prepared = (|| {
                let allowed = allowed_save_root.as_deref();
                let root = if let Some((volume, create_missing)) = &pinned {
                    crate::resume::open_save_location_tracked(
                        &dir,
                        allowed,
                        Some(volume),
                        *create_missing && !retry,
                        output_mutations.clone(),
                    )?
                } else {
                    SaveDirectory::open_within_tracked(
                        &dir,
                        allowed,
                        !retry,
                        output_mutations.clone(),
                    )?
                };
                let volume = save_volume(&root, &dir)?;
                if pinned
                    .as_ref()
                    .is_some_and(|(expected, _)| *expected != volume)
                {
                    return Err(io::Error::other(
                        "a different volume is mounted at the target path",
                    ));
                }
                let prepared = layout.output_path_keys_in_partial(&root)?;
                Ok((root, prepared, volume))
            })();
            let _ = io.send(IoEvent::MovePrepared(Box::new(prepared)));
        });
    }

    pub(super) fn on_move_prepared(&mut self, prepared: Prepared) {
        if !matches!(self.mv.as_ref().map(|j| &j.phase), Some(Phase::Preparing)) {
            return;
        }
        let (root, prepared, volume) = match prepared {
            Ok(p) => p,
            Err(e) => {
                self.finish_move(Err(MoveError::Target(e)), true);
                return;
            }
        };
        if let Some(job) = &mut self.mv {
            job.destination = Some((volume, false));
        }
        let owner = self.ctx.info_hash;
        let keys: Vec<_> = prepared.keys().cloned().collect();
        let same_root = self
            .bound
            .as_ref()
            .is_some_and(|b| b.storage.save_directory().same_directory(&root));
        let reserved = self.shared.with_outputs(|table| {
            if same_root {
                None
            } else {
                Some(table.reserve(shadow_owner(owner), &keys))
            }
        });
        match reserved {
            None => {
                if self.defer_check_for_move {
                    self.finish_move(
                        Err(MoveError::BadState(
                            "the recorded move roots now refer to the same directory",
                        )),
                        false,
                    );
                    return;
                }
                info!(name = %self.name(), "the torrent already lives in that directory");
                if self.mv.as_ref().is_some_and(|job| job.ready.is_some()) {
                    self.await_move_commit(None);
                } else {
                    self.finish_move(Ok(()), true);
                }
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
        let staged = job.ready.is_some();
        let io = self.ctx.io.clone();
        let gate = self.shared.cfg.move_gate.clone();
        let mut recovery = job.recovery.take();
        let handle = tokio::task::spawn_blocking(move || {
            // Held until the relocation is over, so neither the torrent's registration and
            // reservation nor the target reservation can go while files are moving.
            let _hold = bound.guard.clone();
            let mut run = || run_move(&bound.storage, &root, &prepared, recovery.as_mut());
            let outcome = match gate {
                Some(gate) => gate.relocate(run),
                None => run(),
            };
            if let Err(undeliverable) = io.send(IoEvent::MoveDone(Box::new(outcome), shadow))
                && staged
                && let IoEvent::MoveDone(outcome, _shadow) = undeliverable.0
                && let MoveOutcome::Moved(_, mut journal) = *outcome
                && let Err(error) = journal.undo()
            {
                warn!(%error, "cannot undo the unapproved storage move at shutdown");
            }
        });
        if let Some(job) = self.mv.as_mut() {
            job.relocation = Some(handle);
        }
    }

    /// Shutdown: waits (bounded) for a running relocation to end. Returns whether the files
    /// were being moved, in which case the caller must not flush or write a record against
    /// the old storage (the record on disk is the one from before the move).
    pub(super) async fn await_relocation(
        &mut self,
        io_rx: &mut tokio::sync::mpsc::UnboundedReceiver<IoEvent>,
    ) -> bool {
        if let Some(Phase::AwaitingCommit { decision, .. }) =
            self.mv.as_mut().map(|job| &mut job.phase)
        {
            let saved = decision.try_recv().unwrap_or(false);
            self.settle_move(saved);
        }
        if self
            .mv
            .as_ref()
            .is_some_and(|job| job.ready.is_some() && job.relocation.is_some())
        {
            // If the forward result is still with the worker, a closed receiver makes
            // it undo there. If the result was already sent, use the queued journal.
            io_rx.close();
            while let Ok(event) = io_rx.try_recv() {
                if let IoEvent::MoveDone(outcome, shadow) = event {
                    if let MoveOutcome::Moved(_, journal) = *outcome {
                        self.start_move_undo(journal, shadow);
                    }
                    break;
                }
            }
        }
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
        let Some(job) = self.mv.as_mut() else {
            return;
        };
        job.relocation = None;
        match outcome {
            MoveOutcome::Moved(fresh, journal) => {
                if job.ready.is_some() {
                    self.await_move_commit(Some(Box::new(PendingRelocation {
                        fresh,
                        journal,
                        shadow,
                    })));
                } else {
                    self.accept_relocation(fresh, journal, shadow);
                }
            }
            MoveOutcome::Install(fresh, verification) => {
                let dir = job.dir.clone();
                // A later re-bind of this location (`rebind.rs`) stays confined the same way.
                self.allowed_save_root = job.allowed_save_root.clone();
                self.save_volume = job.destination.as_ref().map(|(volume, _)| volume.clone());
                info!(name = %self.name(), dir = %dir.display(), "files moved");
                let recovering = std::mem::take(&mut self.defer_check_for_move);
                self.install_storage(fresh, verification, dir, Ok(()), recovering);
                drop(shadow);
            }
            MoveOutcome::RolledBack { error, restored } => {
                if let Some(error) = &error {
                    warn!(name = %self.name(), %error, "moving the files failed; they were put back");
                }
                let old = self.save_dir.clone();
                let verification = restored.relocation_verification();
                self.install_storage(
                    restored,
                    verification,
                    old,
                    error.map_or(Ok(()), |e| Err(MoveError::Failed(e))),
                    false,
                );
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

    fn set_magnet_move_path(
        &mut self,
        dir: PathBuf,
        allowed_save_root: Option<PathBuf>,
        destination: Option<DestinationBinding>,
    ) {
        info!(dir = %dir.display(), "save path changed before the metadata is known");
        if crate::resume::absolute(&dir) != crate::resume::absolute(&self.save_dir) {
            self.magnet_save_location =
                destination.map_or(SaveLocation::Unspecified, |(volume, create_missing)| {
                    SaveLocation::Library {
                        volume: Some(volume),
                        create_missing,
                    }
                });
        }
        self.save_dir = dir;
        self.allowed_save_root = allowed_save_root;
    }

    fn await_move_commit(&mut self, moved: Option<Box<PendingRelocation>>) {
        let Some(job) = self.mv.as_mut() else {
            return;
        };
        let (sender, decision) = oneshot::channel();
        job.phase = Phase::AwaitingCommit { decision, moved };
        if let Some(ready) = job.ready.take() {
            let _ = ready.send((sender, job.destination.clone()));
        }
    }

    pub(super) fn awaiting_move_commit(&self) -> bool {
        matches!(
            self.mv.as_ref().map(|job| &job.phase),
            Some(Phase::AwaitingCommit { .. })
        )
    }

    pub(super) async fn move_decision(job: &mut Option<MoveJob>) -> bool {
        match job.as_mut().map(|job| &mut job.phase) {
            Some(Phase::AwaitingCommit { decision, .. }) => decision.await.unwrap_or(false),
            _ => std::future::pending().await,
        }
    }

    pub(super) fn settle_move(&mut self, saved: bool) {
        let Some(job) = self.mv.as_mut() else {
            return;
        };
        let Phase::AwaitingCommit { moved, .. } = &mut job.phase else {
            return;
        };
        let Some(moved) = moved.take() else {
            if saved && self.meta.is_none() {
                let dir = job.dir.clone();
                let allowed_save_root = job.allowed_save_root.clone();
                let destination = job.destination.clone();
                self.set_magnet_move_path(dir, allowed_save_root, destination);
            }
            self.finish_move(Ok(()), true);
            return;
        };
        let PendingRelocation {
            fresh,
            journal,
            shadow,
        } = *moved;
        if saved {
            self.accept_relocation(fresh, journal, shadow);
            return;
        }
        self.start_move_undo(journal, shadow);
    }

    fn start_move_undo(&mut self, mut journal: RelocateJournal, shadow: Arc<Shadow>) {
        let Some(job) = self.mv.as_mut() else {
            return;
        };
        job.phase = Phase::Relocating;
        let io = self.ctx.io.clone();
        let guard = self.bound.as_ref().map(|bound| Arc::clone(&bound.guard));
        job.relocation = Some(tokio::task::spawn_blocking(move || {
            let _hold = guard;
            let outcome = match journal.undo() {
                Ok(restored) => MoveOutcome::RolledBack {
                    error: None,
                    restored,
                },
                Err(rollback) => MoveOutcome::Stuck {
                    error: io::Error::other("the torrent list change was rejected"),
                    rollback,
                },
            };
            let _ = io.send(IoEvent::MoveDone(Box::new(outcome), shadow));
        }));
    }

    fn accept_relocation(
        &mut self,
        fresh: PreparedLayout,
        journal: RelocateJournal,
        shadow: Arc<Shadow>,
    ) {
        let Some(job) = &mut self.mv else {
            return;
        };
        job.phase = Phase::Relocating;
        let io = self.ctx.io.clone();
        let guard = self.bound.as_ref().map(|bound| Arc::clone(&bound.guard));
        job.relocation = Some(tokio::task::spawn_blocking(move || {
            let _hold = guard;
            let verification = journal.verification(&fresh);
            let outcome = MoveOutcome::Install(fresh, verification);
            let _ = io.send(IoEvent::MoveDone(Box::new(outcome), shadow));
        }));
    }

    /// Replaces the storage by one over `prepared` (files now under `dir`), keeping the
    /// torrent's guard, and writes a checkpoint with the new save path.
    fn install_storage(
        &mut self,
        prepared: PreparedLayout,
        verification: Vec<Option<RelocateVerification>>,
        dir: PathBuf,
        outcome: Result<(), MoveError>,
        recovering: bool,
    ) {
        let Some(bound) = self.bound.clone() else {
            return;
        };
        let owner = self.ctx.info_hash;
        let keys: Vec<_> = prepared.keys().cloned().collect();
        self.log_preallocation_fallback();
        let storage = self.shared.bound_storage(prepared, self.preallocation);
        let mutation_guards = crate::session::guard_storage_roots(
            &self.shared.outputs,
            &[owner, shadow_owner(owner)],
            &[bound.storage.as_ref(), storage.as_ref()],
        );
        self.shared
            .with_outputs(|table| table.promote(owner, &shadow_owner(owner), &keys));
        self.swap_storage(&bound, storage, dir);
        crate::session::finish_storage_guards(mutation_guards);
        let (affected, missing) = self.move_piece_masks(verification);
        if let Some(job) = &mut self.mv {
            job.outcome = Some(outcome);
        }
        for piece in affected.iter_ones() {
            self.publication
                .verdict(self.ctx.storage.layout(), piece, false);
            self.picker.invalidate_piece(PieceIndex(piece));
            self.pieces.remove(&piece);
            self.leaves.remove(&piece);
        }
        self.lengths_ok = false;
        self.durable = false;
        if !affected.none() {
            self.refresh_wanted_bytes();
        }
        // The owned links moved with the files: record them at their new place (the move
        // reply waits for it).
        self.persist_links();
        let mut mask = if self.check_deferred {
            // The first check has no verified baseline, even for renames.
            Bitfield::full(self.ctx.num_pieces)
        } else {
            affected
        };
        // Recovery stages selection on the new root before scanning. A missing
        // skipped file may still supply a wanted boundary piece from the parts store.
        if !recovering {
            for piece in missing.iter_ones() {
                mask.clear(piece);
            }
        }
        self.check_next = if mask.none() { self.ctx.num_pieces } else { 0 };
        self.check_mask = Some(mask);
        self.check_deferred &= !recovering;
        if self.check_deferred {
            self.checkpoint_move();
        } else {
            if let Some(job) = &mut self.mv {
                job.phase = Phase::Verifying;
            }
            // Preparation and the seeding length gate also apply when no pieces need hashing.
            self.set_state(TorrentState::Checking);
            self.prepare_check();
            self.pump_select();
            self.pump_check();
            self.publish();
        }
    }

    fn move_piece_masks(
        &self,
        verification: Vec<Option<RelocateVerification>>,
    ) -> (Bitfield, Bitfield) {
        let layout = self.ctx.storage.layout();
        let diverted = self
            .select
            .selection
            .as_ref()
            .and_then(|sel| sel.diverted_files());
        let mut affected = Bitfield::new(layout.num_pieces());
        let mut missing = Bitfield::new(layout.num_pieces());
        let mut offset = 0;
        let piece_len = u64::from(layout.piece_length());
        for (index, ((file, mut range), evidence)) in layout
            .files()
            .iter()
            .zip(super::resume::piece_ranges(layout))
            .zip(verification)
            .enumerate()
        {
            let start = offset;
            offset += file.length;
            match evidence {
                None => continue,
                Some(RelocateVerification::Renamed(prefix)) if prefix >= file.length => continue,
                Some(RelocateVerification::Renamed(prefix)) => {
                    range.start = ((start + prefix) / piece_len) as u32;
                }
                Some(RelocateVerification::Missing) => {
                    let diverted = diverted.as_ref().is_some_and(|files| files[index]);
                    let first = range.start;
                    let last = range.end.saturating_sub(1);
                    for piece in range.clone() {
                        // Only shared boundary pieces can be backed by parts. A
                        // diverted file need not have stored bytes in either slot.
                        let from_parts = diverted
                            && (piece == first || piece == last)
                            && !crate::select::Selection::interior(layout, PieceIndex(piece));
                        if !from_parts {
                            missing.set(piece);
                        }
                    }
                }
                Some(RelocateVerification::Recheck) => {}
            }
            for piece in range {
                affected.set(piece);
            }
        }
        (affected, missing)
    }

    pub(super) fn move_verifying(&self) -> bool {
        self.mv
            .as_ref()
            .is_some_and(|job| matches!(job.phase, Phase::Verifying))
    }

    fn checkpoint_move(&mut self) {
        if let Some(job) = &mut self.mv {
            job.phase = Phase::Checkpointing;
        }
        self.ckpt.dirty = true;
        self.ckpt.urgent = true;
        if self.check_deferred {
            // A restart must also inspect the moved data. Fence the old have-set before
            // acknowledging the move, without checkpointing files that have yet to be checked.
            let paused = self.mv.as_ref().is_some_and(|job| job.keep_paused);
            let io = self.ctx.io.clone();
            self.ckpt.in_flight =
                self.invalidate_resume(paused, true, move |result, sequential| {
                    let _ = io.send(IoEvent::MoveResumeInvalidated { result, sequential });
                });
        } else {
            self.dispatch_checkpoint(super::maintenance::now());
            if self.ckpt.dir.is_some() && !self.ckpt.in_flight {
                // The record could not even be started: it stays dirty and is retried.
                self.move_record_failed();
            }
        }
        self.advance_move();
    }

    pub(super) fn on_move_resume_invalidated(
        &mut self,
        result: io::Result<()>,
        sequential: Option<bool>,
    ) {
        self.ckpt.in_flight = false;
        if let Some(sequential) = sequential {
            self.restore_sequential(sequential);
        }
        if let Err(error) = result
            && let Some(job) = &mut self.mv
            && matches!(job.outcome, Some(Ok(())))
        {
            job.outcome = Some(Err(MoveError::ResumeInvalidation(error)));
        }
    }

    /// Makes `storage` (already reserved in the output table) the torrent's storage: the
    /// selection layer and the context are rebuilt around it with the counters carried
    /// over, the old storage's pooled handles and read-cache entries are closed, and the
    /// save path becomes `dir`. The caller's `old` is the torrent's current [`Bound`], whose
    /// guard the new storage shares. Used by a storage move and by re-binding a save
    /// location that came back (`rebind.rs`).
    pub(super) fn swap_storage(
        &mut self,
        old: &Bound,
        storage: Arc<BoundFileStorage>,
        dir: PathBuf,
    ) {
        let owner = self.ctx.info_hash;
        let (calls, bytes) = old.storage.write_counts();
        self.write_calls_before_move += calls;
        self.write_call_bytes_before_move += bytes;
        let stat = stat_fn(&storage);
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
            Arc::new(GuardedStorage::new(selective, Arc::clone(&old.guard)));
        let old_ctx = Arc::clone(&self.ctx);
        let mut ctx = make_ctx(
            &self.shared,
            owner,
            self.meta.as_deref(),
            guarded,
            stat,
            old_ctx.events.clone(),
            old_ctx.io.clone(),
        );
        if let Some(c) = Arc::get_mut(&mut ctx) {
            c.storage_check = self.save_volume.as_ref().map(|volume| {
                Arc::new(super::StorageCheck::new(
                    storage.save_directory(),
                    &dir,
                    self.allowed_save_root.as_deref(),
                    volume,
                ))
            });
            c.downloaded.store(
                old_ctx.downloaded.load(Ordering::Relaxed),
                Ordering::Relaxed,
            );
            c.unrequested.store(
                old_ctx.unrequested.load(Ordering::Relaxed),
                Ordering::Relaxed,
            );
            c.uploaded
                .store(old_ctx.uploaded.load(Ordering::Relaxed), Ordering::Relaxed);
            c.webseed_downloaded.store(
                old_ctx.webseed_downloaded.load(Ordering::Relaxed),
                Ordering::Relaxed,
            );
            c.hash_server = Arc::clone(&old_ctx.hash_server);
        }
        drop(old_ctx);
        self.install_storage_context(ctx);
        self.bound = Some(Bound {
            storage,
            guard: Arc::clone(&old.guard),
        });
        old.storage.close_handles();
        self.save_dir = dir;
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
        if !self.queued {
            self.start_deferred_check();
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
    recovery: Option<&mut RelocateRecovery>,
) -> MoveOutcome {
    match source.relocate_reversibly_with_recovery(root, destination, recovery) {
        Ok((fresh, journal)) => MoveOutcome::Moved(fresh, journal),
        Err(mut failure) => {
            let error = failure.source;
            match failure.journal.undo() {
                Ok(restored) => MoveOutcome::RolledBack {
                    error: Some(error),
                    restored,
                },
                Err(rollback) => MoveOutcome::Stuck { error, rollback },
            }
        }
    }
}
