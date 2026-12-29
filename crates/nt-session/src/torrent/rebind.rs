//! A save location that disappears and comes back (an external drive that is unplugged and
//! plugged in again, a network share that goes stale).
//!
//! When a payload error prompts a failed check of the bound save root, the torrent
//! stops in [`TorrentState::Error`] and marks its last resume record for revalidation.
//! Startup enters the same recovery when it cannot bind the expected save location.
//!
//! # Recovery
//!
//! While it waits, the torrent closes its idle file descriptors into the lost location: at
//! the loss and again before every probe. They are useless once the volume is gone, and on
//! Windows an open file keeps a directory above it from being renamed or removed. A
//! descriptor still in use by an operation in flight, or holding unsynced writes, stays
//! open until the swap. The save root's own directory handle stays open too.
//!
//! 1. **Probe.** On the maintenance tick, first about [`FIRST_PROBE`] after the loss, then
//!    with the gap doubling up to [`MAX_PROBE`], a blocking job binds the save path *by
//!    name* without creating it (`create = false`, confined like the original bind), prepares
//!    the layout there only after matching the expected volume. A legacy checkpoint
//!    without a volume pin needs matching payload evidence before it can establish one.
//!    The probe checks for files holding verified pieces, builds the new storage and
//!    imports the torrent's symlink ownership. A failed probe only schedules the next one.
//!    `resume` and `recheck` probe at once (a recheck's probe also accepts a location whose
//!    files are gone, and is followed by the usual full recheck).
//! 2. **Swap.** Once nothing touches the old storage any more (the same drain as a
//!    recheck), the new keys replace the torrent's output reservation (a clash with
//!    another torrent keeps it waiting), and the storage is swapped like at the end of a
//!    move (`relocate::swap_storage`: same guard, counters carried over, old handles
//!    closed).
//! 3. **Verify.** Reset the picker in the same actor turn as the swap. Read and hash
//!    the pieces the torrent had before the loss, including skipped pieces. A torrent
//!    that never finished its first check scans wanted pieces and saved candidates.
//!    The usual end of a check returns it to downloading or seeding, restarts trackers and
//!    peers and requests a checkpoint.

use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nt_core::Bitfield;
use nt_metainfo::Metainfo;
use nt_resume::SaveVolume;
use nt_storage::Storage;
use nt_storage::bound::{BoundFileStorage, OutputPathKey, PreparedLayout};
use tracing::{debug, info, warn};

use super::{Actor, IoEvent, maintenance};
use crate::fdlimit::DiskErr;
use crate::resume;
use crate::session::{SaveBinding, SaveBindingFailure, stat_fn, wants_links};
use crate::stats::TorrentState;

/// The first probe, counted from the loss.
const FIRST_PROBE: Duration = Duration::from_secs(5);
/// The longest gap between two probes.
const MAX_PROBE: Duration = Duration::from_secs(60);

/// How to start checking after a real binding is ready to use.
#[derive(Debug)]
pub(crate) enum BindingStart {
    File,
    Magnet,
    Recovery,
}

/// What to do once the location is back.
#[derive(Debug)]
enum Resume {
    /// The torrent had finished checking: hash the have-set from before the loss.
    Revalidate(Bitfield),
    /// A check was running (or never started): run it again.
    Check,
}

#[derive(Debug, PartialEq, Eq)]
enum LossMarker {
    Pending,
    Writing(u64),
    Recorded,
}

/// The state of a torrent waiting for its save location.
#[derive(Debug)]
pub(super) struct StorageLost {
    next_probe: Instant,
    /// The gap that follows the next probe if it fails.
    interval: Duration,
    pub(super) probing: bool,
    /// Probe at the next tick, whatever `next_probe` says.
    probe_now: bool,
    /// The probe accepts a location without the torrent's files (a user recheck).
    lenient: bool,
    create_missing: bool,
    /// The startup binding was never recorded in the session checkpoint.
    record_binding: bool,
    /// Do the usual full recheck once the location is back.
    full_recheck: bool,
    resume: Resume,
    marker: LossMarker,
    /// A successful probe waiting for the old storage to go quiet.
    ready: Option<Probed>,
    /// The idle descriptors were closed since the last operation on the old storage ended.
    released: bool,
}

/// A save location found again: the storage over it and the keys that reserve its files.
pub(crate) struct Probed {
    storage: Arc<BoundFileStorage>,
    keys: Vec<OutputPathKey>,
    volume: SaveVolume,
}

impl Probed {
    pub(super) fn new(
        shared: &crate::session::Shared,
        prepared: PreparedLayout,
        preallocation: nt_storage::Preallocation,
        volume: SaveVolume,
        read_only: bool,
    ) -> Self {
        Self {
            keys: prepared.keys().cloned().collect(),
            storage: shared.bound_storage_with_access(prepared, preallocation, read_only),
            volume,
        }
    }

    /// An explicit recheck accepts missing files, but no other inspection errors.
    pub(super) fn check_readable(&self) -> io::Result<()> {
        for (i, file) in self.storage.layout().files().iter().enumerate() {
            if !file.pad {
                self.storage.file_stat(i)?;
            }
        }
        Ok(())
    }
}

impl std::fmt::Debug for Probed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Probed")
    }
}

impl Actor {
    pub(super) fn start_save_binding(&mut self, binding: SaveBinding, start: BindingStart) {
        match binding {
            SaveBinding::Waiting {
                expected,
                create_missing,
                record_binding,
                reason,
            } => {
                self.save_volume = expected;
                match reason {
                    SaveBindingFailure::Bind(error) => self.fail_storage_unavailable(&error),
                    SaveBindingFailure::LegacyStat(error) => {
                        self.wait_for_save_location(&error, &resume::NO_LEGACY_PAYLOAD);
                    }
                }
                if let Some(lost) = &mut self.storage_lost {
                    lost.create_missing = create_missing;
                    lost.record_binding = record_binding;
                }
            }
            SaveBinding::Ready(volume) => {
                self.save_volume = Some(volume);
                self.on_binding_recorded(start, Ok(()));
            }
            SaveBinding::Unrecorded(volume) => {
                self.save_volume = Some(volume);
                self.binding_pending = true;
                let io = self.ctx.io.clone();
                self.record_save_binding(move |result| {
                    let _ = io.send(IoEvent::BindingRecorded(start, result));
                });
            }
        }
    }

    /// Track the first pin's state write so shutdown or removal cannot race publication.
    fn record_save_binding(&mut self, done: impl FnOnce(io::Result<()>) + Send + 'static) {
        let (Some(dir), Some(meta), Some(volume)) = (
            self.ckpt.dir.clone(),
            self.meta.as_ref(),
            self.save_volume.clone(),
        ) else {
            done(Ok(()));
            return;
        };
        let hash = meta.info_hash;
        let pieces = meta.num_pieces();
        let added_at = self.ckpt.base.added_at;
        let path = resume::absolute(&self.save_dir);
        let write = self.ckpt.next_write();
        self.state_writes.retain(|job| !job.is_finished());
        self.state_writes.push(tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            super::write_gate::pass(super::write_gate::Point::RecordBinding, hash.wire_id());
            done(
                write.commit(|| resume::write_binding(&dir, hash, path, volume, pieces, added_at)),
            );
        }));
    }

    pub(super) fn on_binding_recorded(&mut self, start: BindingStart, result: io::Result<()>) {
        self.binding_pending = false;
        if self.storage_lost.is_some() {
            return;
        }
        if let Err(error) = result {
            self.recheck_drain = false;
            self.file_error = false;
            let reason = format!("cannot record the save volume: {error}");
            self.fail_queued_selection(&reason);
            self.fail(reason);
            return;
        }
        if std::mem::take(&mut self.recheck_drain) {
            if matches!(start, BindingStart::Recovery) {
                self.full_recheck = true;
            } else {
                self.recheck();
                return;
            }
        }
        self.pump_select();
        if self.defer_check_for_move {
            self.check_deferred = true;
            self.publish();
            return;
        }
        match start {
            BindingStart::File if self.queued && !self.user_paused => {
                info!(name = %self.name(), info_hash = %self.ctx.info_hash, pieces = self.ctx.num_pieces, "torrent added; waiting for a queue slot");
                self.check_deferred = true;
                self.probe_empty_storage();
                self.publish();
            }
            BindingStart::Magnet => {
                self.check_deferred = self.confirmed_file_selection && self.user_paused;
                self.publish();
                if !self.check_deferred {
                    self.start_check();
                }
            }
            BindingStart::Recovery => {
                if self.full_recheck
                    || !(self.check_deferred && self.confirmed_file_selection && self.user_paused)
                {
                    if self.rebind_known.is_none() {
                        self.prepare_check();
                        self.load_resume_for_check();
                    } else {
                        self.start_check();
                    }
                }
            }
            BindingStart::File => self.start_check(),
        }
    }

    /// The save location is gone (volume unmounted or remounted, device unplugged). Retrying
    /// or counting pieces as bad would only make things worse: stop with an error that
    /// says what is wrong, keep the old resume record and wait for the location (see the
    /// module documentation). Later reports of the same loss change nothing.
    pub(super) fn fail_storage_unavailable(&mut self, error: &DiskErr) {
        self.wait_for_save_location(error, error);
    }

    fn wait_for_save_location(&mut self, error: &DiskErr, reason: &impl std::fmt::Display) {
        if self.storage_lost.is_some() {
            return;
        }
        let path = self.save_dir.display().to_string();
        let msg =
            format!("Save location unavailable: {path} ({reason}). Waiting for it to come back.");
        let resume = match (self.rebind_known.take(), self.state) {
            (Some(known), _) => Resume::Revalidate(known),
            (None, TorrentState::Checking) => Resume::Check,
            (None, _) => Resume::Revalidate(self.picker.we_have().clone()),
        };
        let full_recheck = std::mem::take(&mut self.recheck_drain) || self.full_recheck;
        error.log_storage_loss(self.name(), &path);
        self.fail_queued_selection(&msg);
        self.durable = false;
        self.flush_retry = false;
        // Only a torrent with a bound storage and metadata can recover.
        let loss = (self.bound.is_some() && self.meta.is_some()).then(|| StorageLost {
            next_probe: maintenance::now() + FIRST_PROBE,
            interval: FIRST_PROBE,
            probing: false,
            probe_now: false,
            lenient: full_recheck,
            create_missing: false,
            record_binding: false,
            full_recheck,
            resume,
            marker: LossMarker::Pending,
            ready: None,
            released: false,
        });
        // The first error snapshot must already include the recovery state.
        self.fail_with_storage_loss(msg, loss);
        if self.storage_lost.is_some() {
            self.record_storage_loss();
            self.pump_readers();
            self.release_lost_storage();
        }
    }

    /// Commit the marker alongside checkpoints, without waiting for a flush on the lost
    /// volume. A checkpoint already writing finishes first. Older queued writes are fenced.
    fn record_storage_loss(&mut self) {
        let Some(lost) = &mut self.storage_lost else {
            return;
        };
        let (Some(dir), Some(meta)) = (self.ckpt.dir.clone(), self.meta.as_ref()) else {
            lost.marker = LossMarker::Recorded;
            return;
        };
        let hash = meta.info_hash;
        let path = resume::absolute(&self.save_dir);
        let write = self.ckpt.next_write();
        let seq = write.seq;
        lost.marker = LossMarker::Writing(seq);
        let io = self.ctx.io.clone();
        self.state_writes.retain(|job| !job.is_finished());
        self.state_writes.push(tokio::task::spawn_blocking(move || {
            let result = write.commit(|| resume::mark_storage_loss(&dir, hash, &path));
            if let Err(error) = &result {
                warn!(info_hash = %hash.wire_id(), %error, "could not mark the resume record for revalidation");
            }
            let _ = io.send(IoEvent::StorageLossRecorded { seq, result });
        }));
    }

    pub(super) fn on_storage_loss_recorded(&mut self, seq: u64, result: io::Result<()>) {
        let Some(lost) = self
            .storage_lost
            .as_mut()
            .filter(|lost| lost.marker == LossMarker::Writing(seq))
        else {
            return;
        };
        match result {
            Ok(()) => lost.marker = LossMarker::Recorded,
            Err(_) => {
                lost.marker = LossMarker::Pending;
                lost.probe_now = false;
                lost.interval = (lost.interval * 2).min(MAX_PROBE);
                lost.next_probe = maintenance::now() + lost.interval;
            }
        }
    }

    /// Shutdown has no later tick. Finish the marker or move the checkpoint to recovery.
    pub(super) async fn finish_storage_loss_marker(&mut self) -> io::Result<()> {
        let (Some(lost), Some(dir), Some(meta)) = (
            self.storage_lost.as_ref(),
            self.ckpt.dir.clone(),
            self.meta.as_ref(),
        ) else {
            return Ok(());
        };
        let write = match lost.marker {
            LossMarker::Recorded => return Ok(()),
            // The write may have succeeded without the actor consuming its reply yet.
            // Reuse its sequence so a successful commit is skipped by the writer fence.
            LossMarker::Writing(seq) => self.ckpt.write_at(seq),
            LossMarker::Pending => self.ckpt.next_write(),
        };
        let hash = meta.info_hash;
        let path = resume::absolute(&self.save_dir);
        let job = tokio::task::spawn_blocking(move || {
            write.commit(|| {
                if let Err(mark_error) = resume::mark_storage_loss(&dir, hash, &path) {
                    nt_resume::move_checkpoint_to_recovery(&dir, hash).map_err(|recovery_error| {
                        io::Error::new(recovery_error.kind(), format!(
                            "marker write failed: {mark_error}; checkpoint recovery rename failed: {recovery_error}"
                        ))
                    })?;
                }
                Ok(())
            })
        });
        tokio::time::timeout(Duration::from_secs(30), job)
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    "timed out recording storage loss during shutdown",
                )
            })?
            .map_err(io::Error::other)??;
        if let Some(lost) = &mut self.storage_lost {
            lost.marker = LossMarker::Recorded;
        }
        Ok(())
    }

    /// Closes the idle descriptors into the lost location (see the module documentation),
    /// on a blocking thread: closing a file on a stale network share can block. Operations
    /// still in flight keep theirs; a probe closes again what has gone idle since.
    fn release_lost_storage(&self) {
        if let Some(bound) = &self.bound {
            let storage = Arc::clone(&bound.storage);
            tokio::task::spawn_blocking(move || storage.close_idle_handles());
        }
    }

    /// Operations that were in flight at the loss (an initial check's reads, range reads)
    /// keep their descriptors and leave them pooled when they end. Close those once the old
    /// storage is quiet, so no descriptor into the lost location outlives the loss until
    /// the next probe (Windows refuses to rename or eject a directory with a file open).
    pub(super) fn release_quiet_lost_storage(&mut self) {
        let quiet = self.check_in_flight == 0 && self.range_reads == 0 && self.reads.idle();
        let Some(lost) = &mut self.storage_lost else {
            return;
        };
        if !quiet {
            lost.released = false;
        } else if !lost.released {
            lost.released = true;
            self.release_lost_storage();
        }
    }

    /// Applies a verdict produced by the worker, after the caller retires the job.
    pub(super) fn apply_storage_decision(&mut self, error: &super::DiskErr) -> bool {
        if self.storage_lost.is_some() {
            return true;
        }
        if error.unavailable() {
            self.fail_storage_unavailable(error);
            return true;
        }
        error.log_decision(self.name());
        false
    }

    pub(super) fn fail_payload_file(&mut self, msg: String) {
        self.file_error = true;
        self.fail(msg);
    }

    pub(super) fn on_payload_read_error(&mut self, generation: u64, error: &super::DiskErr) {
        if generation == self.storage_generation
            && self.state != TorrentState::Error
            && self.meta.is_some()
            && !self.apply_storage_decision(error)
            && !error.transient
            && !self.recheck_drain
        {
            self.fail_payload_file(format!("cannot read verified payload: {error}"));
        }
    }

    /// `resume` and `recheck` of a torrent that waits for its save location: look for it at
    /// the next tick instead of at the backoff. Returns whether it was waiting. `recheck`
    /// also accepts a location without the torrent's files and checks everything once bound.
    pub(super) fn probe_storage_now(&mut self, recheck: bool) -> bool {
        let Some(lost) = &mut self.storage_lost else {
            return false;
        };
        lost.probe_now = true;
        if recheck {
            lost.lenient = true;
            lost.full_recheck = true;
        }
        true
    }

    /// Called on every maintenance tick: probe when due, and swap once a probe has found
    /// the location and the old storage is quiet.
    pub(super) fn storage_tick(&mut self, now: Instant) {
        if self.removal.is_some() {
            return;
        }
        let Some(lost) = &mut self.storage_lost else {
            return;
        };
        if lost.ready.is_some() {
            self.advance_rebind();
            return;
        }
        if lost.probing || self.mv.is_some() || (!lost.probe_now && now < lost.next_probe) {
            return;
        }
        if matches!(lost.marker, LossMarker::Writing(_)) {
            return;
        }
        if lost.marker == LossMarker::Pending {
            self.record_storage_loss();
            return;
        }
        lost.probe_now = false;
        lost.probing = true;
        let Some(meta) = self.meta.clone() else {
            return;
        };
        let job = ProbeJob {
            old: self.bound.as_ref().map(|b| Arc::clone(&b.storage)),
            shared: Arc::clone(&self.shared),
            meta,
            dir: self.save_dir.clone(),
            allowed: self.allowed_save_root.clone(),
            expected: self.save_volume.clone(),
            have: match &lost.resume {
                Resume::Revalidate(have) => have.clone(),
                Resume::Check => Bitfield::new(self.ctx.num_pieces),
            },
            lenient: lost.lenient,
            create_missing: lost.create_missing,
            preallocation: self.preallocation,
            symlinks: self.symlinks,
            output_mutations: self.output_mutations.clone(),
        };
        let layout = self.ctx.storage.layout().clone();
        let io = self.ctx.io.clone();
        tokio::task::spawn_blocking(move || {
            let _ = io.send(IoEvent::StorageProbed(Box::new(job.run(layout))));
        });
    }

    pub(super) fn on_storage_probed(&mut self, result: io::Result<Probed>) {
        let Some(lost) = &mut self.storage_lost else {
            return;
        };
        lost.probing = false;
        match result {
            Ok(probed) => {
                lost.ready = Some(probed);
                self.advance_rebind();
            }
            Err(error) => {
                debug!(%error, "the save location is still unavailable");
                lost.interval = (lost.interval * 2).min(MAX_PROBE);
                lost.next_probe = maintenance::now() + lost.interval;
            }
        }
    }

    /// A probe found the location: swap as soon as nothing touches the old storage.
    fn advance_rebind(&mut self) {
        if self.mv.is_some()
            || self.removal.is_some()
            || self
                .storage_lost
                .as_ref()
                .is_none_or(|lost| lost.marker != LossMarker::Recorded)
        {
            return;
        }
        // Pieces held in memory only hold no file state; they are refetched.
        self.pieces.retain(|_, s| match s {
            super::PieceState::Mem(_) => false,
            super::PieceState::Spill(sp) => sp.pending > 0 || sp.hashing,
            super::PieceState::Hashing { .. }
            | super::PieceState::Writing
            | super::PieceState::VerifyWriting { .. } => true,
        });
        self.leaves.clear();
        // Old writes can still touch the files. A permanently hung kernel call
        // therefore prevents resumption even after the save location returns.
        if !self.rebind_drained() {
            return;
        }
        let Some(mut lost) = self.storage_lost.take() else {
            return;
        };
        let Some(probed) = lost.ready.take() else {
            self.storage_lost = Some(lost);
            return;
        };
        let Some(old) = self.bound.clone() else {
            return;
        };
        let volume = probed.volume.clone();
        if let Err(other) = self.install_probed(&old, probed) {
            warn!(name = %self.name(), %other, "the save location is back, but another torrent holds its paths");
            lost.interval = (lost.interval * 2).min(MAX_PROBE);
            lost.next_probe = maintenance::now() + lost.interval;
            self.storage_lost = Some(lost);
            return;
        }
        self.reset_check_state();
        self.set_state(TorrentState::Checking);
        self.full_recheck = lost.full_recheck;
        self.rebind_known = match lost.resume {
            Resume::Revalidate(known) => Some(known),
            Resume::Check => None,
        };
        self.revalidate_resume = self.rebind_known.is_none();
        self.ckpt.urgent = true;
        info!(name = %self.name(), path = %self.save_dir.display(), "the save location is back");
        self.error = None;
        self.start_save_binding(
            if lost.record_binding && self.ckpt.dir.is_some() {
                SaveBinding::Unrecorded(volume)
            } else {
                SaveBinding::Ready(volume)
            },
            BindingStart::Recovery,
        );
        self.publish();
    }

    /// Commit the new file identities before any I/O can use them. A conflict
    /// leaves both the previous reservation and the actor's binding unchanged.
    pub(super) fn install_probed(
        &mut self,
        old: &super::Bound,
        probed: Probed,
    ) -> Result<(), nt_core::Id20> {
        let mutation_guards = crate::session::guard_storage_roots(
            &self.shared.outputs,
            &[self.ctx.info_hash],
            &[old.storage.as_ref(), probed.storage.as_ref()],
        );
        self.shared
            .with_outputs(|table| table.replace(self.ctx.info_hash, &probed.keys))?;
        self.save_volume = Some(probed.volume);
        self.swap_storage(old, probed.storage, self.save_dir.clone());
        crate::session::finish_storage_guards(mutation_guards);
        self.stage_merge_replay();
        Ok(())
    }

    /// Nothing can touch the old storage any more (the drain a recheck waits for).
    fn rebind_drained(&self) -> bool {
        self.peers.is_empty()
            && self.check_in_flight == 0
            && !self.resume_pending
            && !self.binding_pending
            && !self.recheck_invalidating
            && self.file_preparation != super::FilePreparation::Pending
            && !self.lengths_pending
            && !self.select.busy
            && !self.ckpt.in_flight
            && self.flush_pending.is_none()
            && self.range_reads == 0
            && self.reads.idle()
            && self.pending_disk.is_empty()
            && self.pending_checks.is_empty()
            && self.pending_hash.is_empty()
            && self.pending_v2.is_empty()
            && self.pieces.is_empty()
    }
}

/// What a probe needs, moved to the blocking thread.
struct ProbeJob {
    /// The storage over the lost location: its idle handles are closed before each probe.
    old: Option<Arc<BoundFileStorage>>,
    shared: Arc<crate::session::Shared>,
    meta: Arc<Metainfo>,
    dir: std::path::PathBuf,
    allowed: Option<std::path::PathBuf>,
    expected: Option<SaveVolume>,
    have: Bitfield,
    lenient: bool,
    create_missing: bool,
    preallocation: nt_storage::Preallocation,
    symlinks: nt_storage::SymlinkPolicy,
    output_mutations: Option<nt_storage::OutputMutationTracker>,
}

impl ProbeJob {
    /// Binds the save path without creating it and checks the volume before inspecting
    /// files. The layout and any subsequent I/O stay on this handle. Blocking.
    fn run(self, layout: nt_storage::StorageLayout) -> io::Result<Probed> {
        if let Some(old) = &self.old {
            old.close_idle_handles();
        }
        let root = resume::open_save_location_tracked(
            &self.dir,
            self.allowed.as_deref(),
            self.expected.as_ref(),
            self.create_missing,
            self.output_mutations.clone(),
        )?;
        let volume = resume::save_volume(&root, &self.dir)?;
        if self
            .expected
            .as_ref()
            .is_some_and(|expected| *expected != volume)
        {
            return Err(io::Error::other(
                "a different volume is mounted at the save path",
            ));
        }
        let prepared = layout.clone().output_path_keys_in_partial(&root)?;
        let read_only = self
            .old
            .as_ref()
            .is_some_and(|storage| storage.is_read_only());
        let probed = Probed::new(
            &self.shared,
            prepared,
            self.preallocation,
            volume.clone(),
            read_only,
        );
        let stat = stat_fn(&probed.storage);
        if self.expected.is_none() {
            let state = self
                .shared
                .cfg
                .state_dir
                .as_deref()
                .ok_or_else(|| io::Error::other("cannot determine the expected save volume"))?;
            let path = resume::absolute(&self.dir);
            let record = nt_resume::load_record(&resume::dir(state), self.meta.info_hash)
                .map_err(io::Error::other)?
                .filter(|record| record.data.save_path == path)
                .ok_or_else(|| io::Error::other(resume::NO_LEGACY_PAYLOAD))?;
            let matches = match record
                .data
                .save_volume
                .as_ref()
                .filter(|pin| pin.is_durable())
            {
                Some(expected) => *expected == volume,
                None => resume::legacy_payload_matches(&record.data, &layout, &stat)?,
            };
            if !matches {
                return Err(io::Error::other(resume::NO_LEGACY_PAYLOAD));
            }
        } else if self.lenient {
            probed.check_readable()?;
        } else {
            resume::trustworthy_file_states(&layout, &stat, &self.have)?;
        }
        if wants_links(&self.meta, self.symlinks) {
            self.shared
                .import_links(&probed.storage, self.meta.info_hash.wire_id());
        }
        Ok(probed)
    }
}

#[cfg(test)]
impl Actor {
    /// When the next probe is due and the gap after it, while the torrent waits.
    pub(super) fn probe_schedule(&self) -> Option<(Instant, Duration, bool)> {
        self.storage_lost
            .as_ref()
            .map(|l| (l.next_probe, l.interval, l.probing))
    }
}
