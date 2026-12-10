//! User control of a running torrent: pause, resume, recheck and a forced reannounce
//! (`TorrentHandle::{pause, resume, recheck, reannounce}`; the actor applies them in `on_msg`).
//!
//! * **Pause** keeps the torrent registered: the output reservation, the info hash entry and
//!   the picker's have-state stay. Every peer and web seed is told to close, no connection is
//!   made or accepted, the trackers get `stopped`, the DHT forgets the torrent, no new block
//!   is taken (late ones are dropped), and a resume record with `paused` set is written (disk
//!   jobs already running finish first, as usual). A torrent paused during its initial check
//!   finishes the read-only check and then stays quiet; its paused bit is written right after
//!   that check (a crash before then restarts it unpaused: no record exists yet to carry it).
//!   The session does not decide what a restart does with a record that says paused beyond
//!   restoring it; callers that always want to run (the CLI) call `resume` after adding.
//! * **Queue hold** (`Ctl::Queue`, from the session's queue task) is a second, transient cause
//!   of the same quiet state: the effective `paused` is `user_paused || queued`. Only the
//!   user's part is written to the resume record and published as `state == Paused`; a held
//!   torrent reports `queued`. A torrent from a file starts held, with its initial check
//!   waiting for its slot. A managed torrent that needs to download after a check waits
//!   for a new grant. Existing metadata connections stay metadata-only until that decision.
//! * **Resume** undoes it: trackers `started`, DHT registered again, connections again. The
//!   state it returns to is the underlying `state`, which pause never touched.
//! * **Recheck** closes the peers and cancels verification ranges and reservations. It waits
//!   for issued writes, hashes, reads and the checkpoint to return, then replaces the picker
//!   and re-runs the full initial check (reading
//!   every piece, ignoring the resume record, which is first replaced by an empty one that
//!   keeps only the counters, bans and paused bit, so a crash mid-recheck restarts with a full
//!   check, never from the old have-set). Pieces that fail stay missing and are fetched
//!   again; partial-piece state is dropped and rebuilt (nothing is restored from the old
//!   record). The torrent returns to downloading or seeding, or stays paused if it was.
//! * **Reannounce** forces an announce to the trackers and a DHT lookup now. It clears the
//!   scheduler's failure backoff and timer, but a tracker's own `min interval` (and our
//!   configured floor) is still respected, like libtorrent's `force_reannounce`. A paused or
//!   still-checking torrent ignores it (nothing is registered to announce).

use std::sync::Arc;
use std::{io, time::Duration};

use nt_storage::bound::BoundFileStorage;
use tracing::{info, warn};

use super::{Actor, AvailabilityWithdrawal, DiskErr, IoEvent, PieceState, make_picker};
use crate::resume;
use crate::stats::TorrentState;

/// How often a recheck that cannot start (work in flight) says so in the log.
const DRAIN_WARN: Duration = Duration::from_secs(30);

impl Actor {
    /// The user paused the torrent (`TorrentHandle::pause`).
    pub(super) fn pause(&mut self) {
        self.pause_decided = true;
        self.move_wish_paused(true);
        if self.user_paused {
            return;
        }
        self.user_paused = true;
        self.pending_incoming.clear();
        self.request_checkpoint();
        self.apply_pause();
        // A paused torrent is outside the queue, which would never grant it the slot its
        // check waits for: the (read-only) check runs now, as it always did when paused.
        self.start_deferred_check();
    }

    /// Keep a manual pause as the cause if it won the race with a queued goal stop.
    pub(super) fn pause_for_seeding_goal(&mut self) {
        if !self.user_paused {
            self.seeding_goal_reached = true;
        }
        self.pause();
    }

    /// The user resumed the torrent (`TorrentHandle::resume`). An auto-managed torrent the
    /// queue holds back stays held back until the queue gives it a slot.
    pub(super) fn resume(&mut self) {
        // A torrent waiting for its save location looks for it now.
        self.probe_storage_now(false);
        self.pause_decided = true;
        self.seeding_goal_reached = false;
        // During a storage move the torrent stays paused until the move ends.
        if self.move_wish_paused(false) {
            return;
        }
        if !self.user_paused {
            return;
        }
        self.user_paused = false;
        // While the user's pause kept the torrent outside the queue, its slot may have gone
        // to another torrent, so any earlier grant is void: stay held back until the queue
        // grants one for the new generation. Also covers the resume that ends a move.
        if self.state != TorrentState::Error {
            self.await_queue_grant();
        }
        self.request_checkpoint();
        self.apply_pause();
    }

    /// Discard in-flight queue decisions when handing a slot back or rejoining the queue.
    pub(super) fn await_queue_grant(&mut self) {
        self.queue_generation = self.queue_generation.wrapping_add(1);
        self.queued = true;
    }

    /// The queue manager (re)allocated this torrent's slot: `queued` means it must not run.
    /// A torrent whose initial check is still waiting for its slot starts it now.
    pub(super) fn set_queued(&mut self, queued: bool) {
        if queued {
            self.cancel_metadata_handoff();
        } else {
            self.metadata_handoff = false;
        }
        self.queued = queued;
        // During a storage move nothing may touch the files: the queue's grant only changes
        // `queued`, and the move's own resume applies it afterwards.
        if !queued && self.mv.is_none() {
            self.start_deferred_check();
        }
        self.apply_pause();
    }

    pub(super) fn start_deferred_check(&mut self) {
        if self.check_deferred
            && !self.defer_check_for_move
            && !self.binding_pending
            && self.mv.is_none()
            && self.removal.is_none()
            && !(self.confirmed_file_selection && self.user_paused)
        {
            self.check_deferred = false;
            if self.meta.is_some() && self.state == TorrentState::Checking {
                info!(name = %self.name(), "checking existing data");
                self.start_check();
            }
        }
    }

    /// Applies user pause, queue hold, and a pending file selection with verified metadata
    /// to the torrent's effective pause.
    pub(super) fn apply_pause(&mut self) {
        let stopped = self.user_paused || self.held_metadata.is_some() || self.removal.is_some();
        if stopped {
            self.cancel_metadata_handoff();
        }
        let want = stopped || self.queued;
        if want == self.paused {
            self.sync_transfer_clocks();
            self.publish();
            return;
        }
        if want {
            self.enter_pause();
        } else {
            self.leave_pause();
        }
        self.sync_upload_only();
    }

    fn enter_pause(&mut self) {
        info!(name = %self.name(), user = self.user_paused, "torrent paused");
        self.paused = true;
        self.sync_downloading();
        self.sync_transfer_clocks();
        self.rechoke_now(super::maintenance::now());
        // Preserve the window if this pause can be rolled back with the removal.
        if self.removal.is_none() {
            self.stream = None;
        }
        if !self.metadata_handoff {
            self.close_paused_peers();
        }
        self.web_close_all();
        if self.trackers_started
            && let Some(trackers) = self.network.as_ref().and_then(|n| n.trackers.as_ref())
        {
            trackers.pause(self.ctx.info_hash);
        }
        self.stop_discovery();
        self.request_checkpoint();
        self.publish();
    }

    pub(super) fn cancel_metadata_handoff(&mut self) {
        if std::mem::take(&mut self.metadata_handoff) {
            self.upgrade_peers = false;
            self.close_paused_peers();
        }
    }

    fn close_paused_peers(&mut self) {
        let keys: Vec<u32> = self.peers.keys().copied().collect();
        for key in keys {
            self.mark_closing_with(key, AvailabilityWithdrawal::OnDisconnect);
        }
    }

    fn leave_pause(&mut self) {
        info!(name = %self.name(), "torrent resumed");
        self.paused = false;
        self.sync_downloading();
        self.sync_transfer_clocks();
        self.activate_deferred_window();
        if self.state == TorrentState::Error {
            self.publish();
            return;
        }
        if self.trackers_started
            && let Some(trackers) = self.network.as_ref().and_then(|n| n.trackers.as_ref())
        {
            let complete = self.meta.is_some() && self.picker.is_complete();
            trackers.resume(self.ctx.info_hash, complete);
        }
        if self.state != TorrentState::Checking {
            self.upgrade_metadata_peers();
            // A torrent that was paused before its trackers started registers now.
            self.start_trackers();
            self.start_discovery();
        }
        self.request_checkpoint();
        self.update_control();
        // The peers closed by the pause are redialed now, not after their backoff.
        let queued: std::collections::HashSet<_> = self.candidates.iter().copied().collect();
        let mut idle = self.known.take_idle();
        idle.retain(|a| !queued.contains(a));
        crate::util::shuffle(&mut idle);
        idle.truncate(super::addrbook::TOTAL_BUDGET.saturating_sub(self.candidates.len()));
        self.candidates.extend(idle);
        self.start_pending_incoming();
        self.connect_peers(super::maintenance::now());
        self.publish();
    }

    pub(super) fn reannounce(&mut self) {
        if self.paused || self.state == TorrentState::Checking || self.state == TorrentState::Error
        {
            return;
        }
        if self.trackers_started {
            self.update_control();
            if let Some(trackers) = self.network.as_ref().and_then(|n| n.trackers.as_ref()) {
                trackers.reannounce(self.ctx.info_hash);
            }
        }
        if self.dht_tracked {
            self.refresh_dht(super::maintenance::now());
        }
    }

    pub(super) fn recheck(&mut self) {
        // The save location is gone: look for it now, and check everything once it is back.
        if self.probe_storage_now(true) {
            return;
        }
        if self.binding_pending {
            if self.state == TorrentState::Checking {
                self.recheck_drain = true;
            }
            return;
        }
        // Nothing to read without metadata; a recheck already waiting is that recheck.
        // Of the error states only a lost local file is recoverable: a recheck reads what is
        // there and downloads the rest (decided 2026-11-25, libtorrent-compatible).
        if self.meta.is_none()
            || (self.state == TorrentState::Error && !self.file_error)
            || self.recheck_drain
            || self.mv.is_some()
            || self.removal.is_some()
        {
            return;
        }
        if self.state == TorrentState::Error {
            info!(name = %self.name(), "recheck clears the file error");
            self.error = None;
            self.file_error = false;
        }
        info!(name = %self.name(), "recheck requested");
        self.cancel_metadata_handoff();
        self.recheck_drain = true;
        self.flush_retry = false;
        self.cancel_checks();
        self.recheck_warned = super::maintenance::now();
        self.set_state(TorrentState::Checking);
        self.pending_incoming.clear();
        self.rechoke_now(super::maintenance::now());
        let keys: Vec<u32> = self.peers.keys().copied().collect();
        for key in keys {
            self.mark_closing_with(key, AvailabilityWithdrawal::OnDisconnect);
        }
        self.web_close_all();
        self.publish();
    }

    /// Everything the old picker's pieces could still touch is finished.
    fn drained(&self) -> bool {
        self.peers.is_empty()
            && self.check_in_flight == 0
            && !self.resume_pending
            && !self.binding_pending
            && self.file_preparation != super::FilePreparation::Pending
            && !self.lengths_pending
            && !self.select.busy
            && self.range_reads == 0
            && !self.links.busy()
            && !self.ckpt.in_flight
            && self.flush_pending.is_none()
            && self.reads.idle()
            && self.pending_disk.is_empty()
            && self.pending_checks.is_empty()
            && self.pending_hash.is_empty()
            && self.pending_v2.is_empty()
            && self.pieces.is_empty()
    }

    /// Called every tick while a recheck waits: once drained, replaces the resume record by
    /// one that trusts nothing (so a crash during the recheck cannot bring the old have-set
    /// back), then resets the torrent's piece state and starts the full check.
    ///
    /// The wait has no deadline: giving up would leave work running that still touches the
    /// old picker's pieces. A disk job that never returns is logged every `DRAIN_WARN`.
    pub(super) fn restart_check(&mut self) {
        // Pieces held in memory only, and write-through entries whose I/O has drained (no
        // write or hash outstanding: a restored partial piece, or one whose writes all
        // landed), are simply dropped; the picker is replaced anyway.
        if self.peers.is_empty() {
            self.pieces.retain(|_, s| match s {
                PieceState::Mem(_) => false,
                PieceState::Spill(sp) => sp.pending > 0 || sp.hashing,
                PieceState::Hashing { .. }
                | PieceState::Writing
                | PieceState::VerifyWriting { .. } => true,
            });
            self.leaves.clear();
        }
        if self.recheck_invalidating {
            return;
        }
        if !self.drained() {
            let now = super::maintenance::now();
            if now.duration_since(self.recheck_warned) >= DRAIN_WARN {
                self.recheck_warned = now;
                warn!(
                    name = %self.name(),
                    peers = self.peers.len(),
                    check_in_flight = self.check_in_flight,
                    checkpoint = self.ckpt.in_flight,
                    pieces = self.pieces.len(),
                    pending_disk = self.pending_disk.len(),
                    "recheck is still waiting for in-flight work to finish"
                );
            }
            return;
        }
        if self.writeback_failed() {
            if !self.fd_starved(super::maintenance::now()) {
                self.reopen_recheck_storage();
            }
            return;
        }
        if self.selecting() {
            self.start_select();
            return;
        }
        let io = self.ctx.io.clone();
        self.recheck_invalidating = self.invalidate_resume(self.user_paused, false, move |_, _| {
            let _ = io.send(IoEvent::RecordInvalidated);
        });
        if !self.recheck_invalidating {
            self.begin_recheck();
        }
    }

    fn reopen_recheck_storage(&mut self) {
        let Some(bound) = self.bound.as_ref() else {
            return;
        };
        let Some(check) = self.ctx.storage_check.clone() else {
            self.fail_payload_file("cannot verify the save root for recheck".into());
            return;
        };
        let storage = Arc::clone(&bound.storage);
        let io = self.ctx.io.clone();
        let payload = self.ctx.disk_payload();
        self.recheck_invalidating = true;
        self.state_writes.retain(|job| !job.is_finished());
        self.state_writes.push(tokio::task::spawn_blocking(move || {
            let result = check
                .verify()
                .map_err(|error| DiskErr::root_error("reopen storage for recheck", error))
                .and_then(|()| {
                    storage
                        .reopen_for_recheck()
                        .map(Arc::new)
                        .inspect(|_| storage.close_handles())
                        .map_err(|error| payload.error("resync before recheck", None, &error, true))
                });
            let _ = io.send(IoEvent::RecheckStorage(result));
        }));
    }

    pub(super) fn on_recheck_storage(&mut self, result: Result<Arc<BoundFileStorage>, DiskErr>) {
        self.recheck_invalidating = false;
        if !self.recheck_drain || self.removal.is_some() {
            return;
        }
        match result {
            Ok(storage) => {
                if let Some(old) = self.bound.clone() {
                    self.swap_storage(&old, storage, self.save_dir.clone());
                    self.stage_merge_replay();
                    self.restart_check();
                }
            }
            Err(error) if self.apply_storage_decision(&error) => {}
            Err(error) if error.transient => self.fd_backoff(),
            Err(error) => {
                let reason = format!("cannot reopen storage for recheck: {error}");
                self.fail_queued_selection(&reason);
                self.fail_queued_reads(&reason);
                self.fail_payload_file(reason);
            }
        }
    }

    /// Persists the path, volume and settings of a binding whose data still needs a check.
    /// The caller has drained any older checkpoint before starting this write.
    pub(super) fn invalidate_resume(
        &mut self,
        paused: bool,
        restore_sequential: bool,
        done: impl FnOnce(io::Result<()>, Option<bool>) + Send + 'static,
    ) -> bool {
        let (Some(dir), Some(meta)) = (self.ckpt.dir.clone(), self.meta.as_ref()) else {
            return false;
        };
        let info_hash = meta.info_hash;
        let save_path = resume::absolute(&self.save_dir);
        let stats = self.record_stats();
        let bans = self.banned.snapshot();
        let mut kept = resume::Kept {
            file_priorities: self.priority_bytes(),
            sequential: self.sequential,
            save_volume: self.save_volume.clone(),
        };
        let restore_sequential = restore_sequential && !self.sequential_decided;
        let write = self.ckpt.next_write();
        #[cfg(test)]
        let ih = self.ctx.info_hash;
        self.state_writes.retain(|w| !w.is_finished());
        self.state_writes.push(tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            super::write_gate::pass(super::write_gate::Point::Invalidate, ih);
            // A deferred move supplies its own check mask, so the initial check won't
            // load the old record. Preserve its setting independently of its save path.
            let mut saved_sequential = None;
            let result = write.commit(|| {
                if restore_sequential {
                    saved_sequential = nt_resume::load(&dir, info_hash)
                        .ok()
                        .flatten()
                        .map(|record| record.sequential);
                    if let Some(sequential) = saved_sequential {
                        kept.sequential = sequential;
                    }
                }
                resume::write_invalidated(&dir, info_hash, save_path, stats, bans, paused, kept)
            });
            if let Err(error) = &result {
                warn!(%error, "could not invalidate the resume record");
            }
            done(result, saved_sequential);
        }));
        true
    }

    /// The old record is gone (or could not be replaced: the recheck goes on regardless, a
    /// crash before it ends then falls back to the old record).
    pub(super) fn on_record_invalidated(&mut self) {
        self.recheck_invalidating = false;
        if self.recheck_drain {
            self.begin_recheck();
        }
    }

    fn begin_recheck(&mut self) {
        info!(name = %self.name(), "recheck: reading every piece");
        self.recheck_drain = false;
        self.reset_check_state();
        self.full_recheck = true;
        self.pump_select();
        self.start_check();
        self.publish();
    }

    /// Forgets what an earlier check established: a new picker, the check starts at piece 0.
    pub(super) fn reset_check_state(&mut self) {
        self.picker = make_picker(&self.ctx);
        self.reset_picker_modes();
        self.apply_piece_priorities();
        self.restored_partial.clear();
        self.check_next = 0;
        self.check_mask = None;
        self.check_candidates = None;
        self.pieces_resumed = 0;
        self.pieces_rechecked = 0;
        self.lengths_ok = false;
        self.durable = false;
    }

    /// Writes a resume record at the next tick without waiting for the checkpoint interval.
    fn request_checkpoint(&mut self) {
        self.ckpt.dirty = true;
        self.ckpt.urgent = true;
        self.dispatch_checkpoint(super::maintenance::now());
    }
}
