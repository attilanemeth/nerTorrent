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
//!   waiting for its slot, and hands its slot back when the check ends.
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

use tracing::{info, warn};

use std::time::Duration;

use super::{Actor, IoEvent, PieceState, make_picker};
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

    /// The user resumed the torrent (`TorrentHandle::resume`). An auto-managed torrent the
    /// queue holds back stays held back until the queue gives it a slot.
    pub(super) fn resume(&mut self) {
        self.pause_decided = true;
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
        // grants one (`Ctl::Queue(false)`, which follows publication at once if a slot is free
        // or the torrent is not auto-managed). Also covers the resume that ends a move.
        if self.state != TorrentState::Error {
            self.queued = true;
        }
        self.request_checkpoint();
        self.apply_pause();
    }

    /// The queue manager (re)allocated this torrent's slot: `queued` means it must not run.
    /// A torrent whose initial check is still waiting for its slot starts it now.
    pub(super) fn set_queued(&mut self, queued: bool) {
        self.queued = queued;
        // During a storage move nothing may touch the files: the queue's grant only changes
        // `queued`, and the move's own resume applies it afterwards.
        if !queued && self.mv.is_none() {
            self.start_deferred_check();
        }
        self.apply_pause();
    }

    pub(super) fn start_deferred_check(&mut self) {
        if self.check_deferred && self.mv.is_none() {
            self.check_deferred = false;
            if self.meta.is_some() && self.state == TorrentState::Checking {
                info!(name = %self.name(), "checking existing data");
                self.start_check();
            }
        }
    }

    /// Brings the effective pause (`paused`) in line with its two causes, the user's pause
    /// (persisted in the resume record) and the queue's hold (not persisted).
    pub(super) fn apply_pause(&mut self) {
        self.sync_queue_seed();
        let want = self.user_paused || self.queued;
        if want == self.paused {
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
        self.ckpt.stop_clocks(super::maintenance::now());
        self.rechoke_now(super::maintenance::now());
        // The window's deadlines cannot be met while paused; every peer is closing anyway.
        self.stream = None;
        let keys: Vec<u32> = self.peers.keys().copied().collect();
        for key in keys {
            self.mark_closing(key);
        }
        self.web_close_all();
        if self.trackers_started
            && let Some(trackers) = &self.shared.trackers
        {
            trackers.pause(self.ctx.info_hash);
        }
        self.stop_discovery();
        self.request_checkpoint();
        self.publish();
    }

    fn leave_pause(&mut self) {
        info!(name = %self.name(), "torrent resumed");
        self.paused = false;
        self.sync_downloading();
        self.ckpt.start_clocks(super::maintenance::now());
        if self.state == TorrentState::Error {
            self.publish();
            return;
        }
        if self.trackers_started
            && let Some(trackers) = &self.shared.trackers
        {
            let complete = self.meta.is_some() && self.picker.is_complete();
            trackers.resume(self.ctx.info_hash, complete);
        }
        if self.state != TorrentState::Checking {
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
            if let Some(trackers) = &self.shared.trackers {
                trackers.reannounce(self.ctx.info_hash);
            }
        }
        if self.dht_tracked {
            self.refresh_dht(super::maintenance::now());
        }
    }

    pub(super) fn recheck(&mut self) {
        // Nothing to read without metadata; a recheck already waiting is that recheck.
        // Of the error states only a lost local file is recoverable: a recheck reads what is
        // there and downloads the rest (decided 2026-11-25, libtorrent-compatible).
        if self.meta.is_none()
            || (self.state == TorrentState::Error && !self.file_error)
            || self.recheck_drain
            || self.mv.is_some()
        {
            return;
        }
        if self.state == TorrentState::Error {
            info!(name = %self.name(), "recheck clears the file error");
            self.error = None;
            self.file_error = false;
        }
        info!(name = %self.name(), "recheck requested");
        self.recheck_drain = true;
        self.cancel_checks();
        self.recheck_warned = super::maintenance::now();
        self.set_state(TorrentState::Checking);
        self.pending_incoming.clear();
        self.rechoke_now(super::maintenance::now());
        let keys: Vec<u32> = self.peers.keys().copied().collect();
        for key in keys {
            self.mark_closing(key);
        }
        self.web_close_all();
        self.publish();
    }

    /// Everything the old picker's pieces could still touch is finished.
    fn drained(&self) -> bool {
        self.peers.is_empty()
            && self.check_in_flight == 0
            && !self.resume_pending
            && self.file_preparation != super::FilePreparation::Pending
            && !self.lengths_pending
            && !self.selecting()
            && !self.ckpt.in_flight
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
        let (Some(dir), Some(meta)) = (self.ckpt.dir.clone(), self.meta.as_ref()) else {
            self.begin_recheck();
            return;
        };
        self.recheck_invalidating = true;
        let info_hash = meta.info_hash;
        let save_path = resume::absolute(&self.save_dir);
        let stats = self.record_stats();
        let bans = self.banned.snapshot();
        let paused = self.user_paused;
        let priorities = self.priority_bytes();
        let sequential = self.sequential;
        let io = self.ctx.io.clone();
        #[cfg(test)]
        let ih = self.ctx.info_hash;
        self.state_writes.retain(|w| !w.is_finished());
        self.state_writes.push(tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            super::write_gate::pass(super::write_gate::Point::Invalidate, ih);
            let ok = match resume::write_invalidated(
                &dir,
                info_hash,
                save_path,
                stats,
                bans,
                paused,
                resume::Kept {
                    file_priorities: priorities,
                    sequential,
                },
            ) {
                Ok(()) => true,
                Err(e) => {
                    warn!(error = %e, "could not invalidate the resume record before a recheck");
                    false
                }
            };
            let _ = io.send(IoEvent::RecordInvalidated { ok });
        }));
    }

    /// The old record is gone (or could not be replaced: the recheck goes on regardless, a
    /// crash before it ends then falls back to the old record).
    pub(super) fn on_record_invalidated(&mut self, _ok: bool) {
        self.recheck_invalidating = false;
        if self.recheck_drain {
            self.begin_recheck();
        }
    }

    fn begin_recheck(&mut self) {
        info!(name = %self.name(), "recheck: reading every piece");
        self.recheck_drain = false;
        self.picker = make_picker(&self.ctx);
        self.reset_picker_modes();
        self.apply_piece_priorities();
        self.restored_partial.clear();
        self.check_next = 0;
        self.check_mask = None;
        self.pieces_resumed = 0;
        self.pieces_rechecked = 0;
        self.lengths_ok = false;
        self.durable = false;
        self.ckpt.seeding_since = None;
        self.skip_resume = true;
        self.start_check();
        self.publish();
    }

    /// Writes a resume record at the next tick without waiting for the checkpoint interval.
    fn request_checkpoint(&mut self) {
        self.ckpt.dirty = true;
        self.ckpt.urgent = true;
        self.dispatch_checkpoint(super::maintenance::now());
    }
}
