//! File selection in the torrent actor: file priorities, `Finished` and BEP 53 `so=`.
//!
//! Priorities are kept per layout file (`Actor::file_prio`) and turned into piece priorities
//! with [`select::piece_priorities`]: a piece takes the highest priority of the real files it
//! overlaps. A change runs in two phases so that storage and picker never disagree: first the
//! storage side ([`Selection::apply`]: divert newly skipped files that are absent, merge
//! newly wanted ones; blocking, on the blocking pool), then, back on the actor, the picker
//! (`Picker::set_priorities`), the per-peer interest counts, and the completion state.
//! Requests queue behind a running change; the initial check waits for them, because a check
//! that read a skipped file before it was diverted would only find it missing anyway, but
//! one that ran after a merge must see the real file.
//!
//! State semantics (libtorrent's): when every wanted piece is verified (and the wanted files
//! pass `VerifyLengths`) the torrent is [`TorrentState::Seeding`] if it has every piece, and
//! [`TorrentState::Finished`] otherwise. Wanting a skipped file again moves `Finished` back to
//! `Downloading`; skipping the rest of what is missing moves `Downloading` to `Finished`.

use std::collections::{HashSet, VecDeque};
use std::ops::RangeInclusive;
use std::sync::Arc;

use nt_core::{Bitfield, PieceIndex};
use nt_metainfo::Metainfo;
use nt_picker::Priority;
use nt_storage::StorageLayout;
use tokio::sync::oneshot;
use tracing::{info, warn};

use super::{Actor, AvailabilityWithdrawal, IoEvent};
use crate::select::{self, Selection};
use crate::session::{AddTorrentError, FilePriorityError};
use crate::stats::TorrentState;

/// A change to one property of a selected group of files.
#[derive(Debug, Clone, Copy)]
pub enum FileSelectionAction {
    /// Set whether the files are wanted. Re-wanting a skipped file starts at normal priority.
    Wanted(bool),
    /// Set low priority for wanted files.
    Low,
    /// Set normal priority for wanted files.
    Normal,
    /// Set high priority for wanted files.
    High,
}

/// One selection edit targeting metainfo indices.
#[derive(Debug, Clone)]
pub struct FileSelectionEdit {
    /// Property to update.
    pub action: FileSelectionAction,
    /// Target metainfo indices, including explicit padding. An empty list targets every file.
    pub indices: Vec<u64>,
}

impl FileSelectionEdit {
    /// Bytes owned by an edit batch, charged against each actor's selection mailbox.
    #[must_use]
    pub fn batch_bytes(edits: &Vec<Self>) -> usize {
        edits.iter().fold(
            edits.capacity().saturating_mul(size_of::<Self>()),
            |sum, edit| {
                sum.saturating_add(edit.indices.capacity().saturating_mul(size_of::<u64>()))
            },
        )
    }
}

/// The result of resolving the ordered lists of selection edits.
#[derive(Debug, Default)]
pub struct FileSelectionResult {
    /// The first invalid list still applies its valid targets. Later lists are omitted.
    pub invalid_index: bool,
    /// Changed metainfo priorities, if requested by the caller for persistence.
    pub changed: Vec<(usize, Priority)>,
}

/// What a caller asks to change, by metainfo file index.
#[derive(Debug)]
pub(crate) enum Change {
    All(Vec<Priority>),
    One(usize, Priority),
    Sparse(Vec<(usize, Priority)>),
    Edit {
        edits: Vec<FileSelectionEdit>,
        report_changes: bool,
        resolved: oneshot::Sender<FileSelectionResult>,
    },
}

pub(crate) type Reply = oneshot::Sender<Result<(), FilePriorityError>>;

/// A priority change waiting for its storage phase. `prios` is per layout file. Requests that
/// queue behind a running change coalesce into one job: every request builds its target on
/// the previous one, so the last target is the whole truth and all callers share the result.
#[derive(Debug)]
pub(crate) struct SelectJob {
    pub(crate) prios: Vec<Priority>,
    pub(crate) replies: Vec<Reply>,
    /// Internal priorities to retain if coalesced caller requests fail.
    internal: Option<Vec<Priority>>,
}

/// Callers that may wait on queued changes at once; past it a request is refused as busy
/// (a move can hold the selection back for a long time).
pub(crate) const MAX_PENDING_REPLIES: usize = 64;

/// Selection state of the actor.
#[derive(Debug, Default)]
pub(crate) struct SelectState {
    pub(crate) selection: Option<Arc<Selection>>,
    /// The storage phase of a change is running.
    pub(crate) busy: bool,
    /// The target of the running storage phase: not applied yet, so a request that arrives
    /// meanwhile has to build on it.
    pub(crate) inflight: Option<Vec<Priority>>,
    /// At most one coalesced job behind the job waiting for a retry.
    pub(crate) queue: VecDeque<SelectJob>,
    /// Priorities to restore after a failed storage phase partially changed the selection.
    pub(super) recovery: Option<Vec<Priority>>,

    /// Bumped whenever the selection is about to change or has changed; a result computed
    /// under an older value (`VerifyLengths`) may describe a different wanted set.
    pub(crate) generation: u64,
    /// Verified bits saved before a diverted merge drains and replaces the picker. The merge
    /// still needs exact reads for these ranges, while the ensuing full check trusts none of
    /// the old bits. Edits coalesced before that scan starts share it; a later merge drains again.
    pub(super) merge_recheck_verified: Option<Bitfield>,
    /// The initial selection already incorporated saved priorities.
    pub(super) initial_resolved: bool,
}

/// The priorities BEP 53 `so=` asks for: files in `ranges` stay `Normal`, all others are
/// skipped. A selection that names no file of the torrent selects everything.
pub(crate) fn select_only(files: usize, ranges: &[RangeInclusive<u32>]) -> Option<Vec<Priority>> {
    let hit = |i: usize| u32::try_from(i).is_ok_and(|i| ranges.iter().any(|r| r.contains(&i)));
    if ranges.is_empty() || !(0..files).any(hit) {
        return None;
    }
    Some(
        (0..files)
            .map(|i| {
                if hit(i) {
                    Priority::Normal
                } else {
                    Priority::Skip
                }
            })
            .collect(),
    )
}

/// Validates sparse indices against the metainfo, before storage binding.
pub(crate) fn validate_initial(
    files: usize,
    overrides: &[(usize, Priority)],
) -> Result<(), AddTorrentError> {
    if let Some(&(index, _)) = overrides.iter().find(|&&(index, _)| index >= files) {
        return Err(AddTorrentError::InvalidFileIndex { index, files });
    }
    Ok(())
}

/// Resolves explicit priorities and BEP 53 against the layout. Saved priorities take precedence.
pub(crate) fn initial_priorities(
    meta: &Metainfo,
    layout: &StorageLayout,
    ranges: &[RangeInclusive<u32>],
    overrides: Vec<(usize, Priority)>,
    saved: Option<&[u8]>,
) -> Option<Vec<Priority>> {
    let by_meta = select_only(meta.files.len(), ranges);
    if let Some(priorities) = saved.and_then(|bytes| select::saved_priorities(layout, bytes)) {
        return Some(priorities);
    }

    select::add_priorities(meta, layout, by_meta, &overrides)
}

fn apply_edits(
    priorities: &mut [Priority],
    map: &[usize],
    edits: Vec<FileSelectionEdit>,
    report_changes: bool,
) -> FileSelectionResult {
    let mut result = FileSelectionResult::default();
    let mut selection: Vec<_> = priorities
        .iter()
        .map(|&priority| {
            if priority == Priority::Skip {
                (false, Priority::Normal)
            } else {
                (true, priority)
            }
        })
        .collect();
    for FileSelectionEdit { action, indices } in edits {
        let apply = |file: &mut (bool, Priority)| match action {
            FileSelectionAction::Wanted(wanted) => file.0 = wanted,
            FileSelectionAction::Low => file.1 = Priority::Low,
            FileSelectionAction::Normal => file.1 = Priority::Normal,
            FileSelectionAction::High => file.1 = Priority::High,
        };
        if indices.is_empty() {
            for &layout in map {
                apply(&mut selection[layout]);
            }
        } else {
            for index in indices {
                if let Some(&layout) = usize::try_from(index).ok().and_then(|i| map.get(i)) {
                    apply(&mut selection[layout]);
                } else {
                    result.invalid_index = true;
                }
            }
        }
        if result.invalid_index {
            break;
        }
    }
    for (index, &layout) in map.iter().enumerate() {
        let (wanted, priority) = selection[layout];
        let resolved = if wanted { priority } else { Priority::Skip };
        if report_changes && priorities[layout] != resolved {
            result.changed.push((index, resolved));
        }
        priorities[layout] = resolved;
    }
    result
}

impl SelectState {
    /// The newest requested priorities: the queued job's, else the running one's, else the
    /// applied ones.
    fn latest<'a>(&'a self, applied: &'a [Priority]) -> &'a [Priority] {
        self.queue
            .back()
            .map(|j| &j.prios)
            .or(self.inflight.as_ref())
            .or(self.recovery.as_ref())
            .map_or(applied, Vec::as_slice)
    }

    /// Queues `prios` (built on [`latest`](Self::latest)): it replaces the waiting job's
    /// target and joins its callers.
    fn push(&mut self, prios: Vec<Priority>, reply: Option<Reply>) {
        if let Some(back) = self.queue.back_mut() {
            if reply.is_some() && back.replies.is_empty() {
                back.internal = Some(std::mem::replace(&mut back.prios, prios));
            } else {
                if reply.is_none() && !back.replies.is_empty() {
                    back.internal = Some(prios.clone());
                }
                back.prios = prios;
            }
            back.replies.extend(reply);
        } else {
            self.queue.push_back(SelectJob {
                prios,
                replies: reply.into_iter().collect(),
                internal: None,
            });
        }
    }

    fn pending_replies(&self) -> usize {
        self.queue.iter().map(|j| j.replies.len()).sum()
    }
}

impl Actor {
    /// The initial check has passed its start-up (queue slot, resume record). Files are
    /// prepared by `pump_check` itself, after the selection is resolved.
    pub(super) fn check_scanning(&self) -> bool {
        !self.check_deferred && !self.resume_pending
    }

    /// The layout's files, all `Normal`: the state before any priority is set.
    pub(super) fn init_file_prio(&mut self) {
        self.file_prio = vec![Priority::Normal; self.ctx.storage.layout().files().len()];
        self.skip_mask = Bitfield::new(self.ctx.num_pieces);
        self.refresh_wanted_bytes();
    }

    /// Stages the resolved selection before the initial check or any caller's edit.
    pub(super) fn stage_initial_priorities(&mut self, priorities: Option<Vec<Priority>>) {
        if let Some(priorities) = priorities {
            self.select.initial_resolved = true;
            if priorities != self.file_prio {
                self.select.push(priorities, None);
            }
        }
    }

    /// A caller's request (metainfo indices).
    pub(super) fn on_select(&mut self, change: Change, reply: Reply) {
        if self.seed_only() {
            let _ = reply.send(Err(FilePriorityError::Storage(
                "seed-only mode requires all payload files".into(),
            )));
            return;
        }
        if self.storage_lost.is_some() || (self.state == TorrentState::Error && !self.file_error) {
            let reason = self.error.as_deref().unwrap_or("save location unavailable");
            let _ = reply.send(Err(FilePriorityError::Storage(reason.to_owned())));
            return;
        }
        let Some(meta) = self
            .meta
            .as_ref()
            .filter(|_| self.select.selection.is_some() && !self.file_prio.is_empty())
        else {
            if let Change::Edit {
                edits, resolved, ..
            } = change
            {
                let _ = resolved.send(FileSelectionResult {
                    invalid_index: edits.iter().any(|edit| !edit.indices.is_empty()),
                    ..FileSelectionResult::default()
                });
                let _ = reply.send(Ok(()));
            } else {
                let _ = reply.send(Err(FilePriorityError::NoMetadata));
            }
            return;
        };
        let layout = self.ctx.storage.layout();
        let map = select::meta_to_layout(meta, layout);
        if self.select.pending_replies() >= MAX_PENDING_REPLIES {
            let _ = reply.send(Err(FilePriorityError::Busy));
            return;
        }
        // Changes stack: a single-file change builds on the latest request (queued, else the
        // running one), not on the applied priorities.
        let mut prios = self.select.latest(&self.file_prio).to_vec();
        match change {
            Change::All(list) => {
                if list.len() != map.len() {
                    let _ = reply.send(Err(FilePriorityError::BadLength {
                        expected: map.len(),
                    }));
                    return;
                }
                for (&l, p) in map.iter().zip(list) {
                    prios[l] = p;
                }
            }
            Change::One(i, p) => {
                let Some(&l) = map.get(i) else {
                    let _ = reply.send(Err(FilePriorityError::BadIndex));
                    return;
                };
                prios[l] = p;
            }
            Change::Sparse(list) => {
                for (i, p) in list {
                    let Some(&l) = map.get(i) else {
                        let _ = reply.send(Err(FilePriorityError::BadIndex));
                        return;
                    };
                    prios[l] = p;
                }
            }
            Change::Edit {
                edits,
                report_changes,
                resolved,
            } => {
                let result = apply_edits(&mut prios, &map, edits, report_changes);
                let _ = resolved.send(result);
                if !self.selecting()
                    && prios == self.file_prio
                    && self.select.merge_recheck_verified.is_none()
                {
                    let _ = reply.send(Ok(()));
                    return;
                }
            }
        }
        self.queue_select(prios, Some(reply));
    }

    pub(super) fn queue_select(&mut self, prios: Vec<Priority>, reply: Option<Reply>) {
        self.select.push(prios, reply);
        self.pump_select();
    }

    /// True while a change is running or waiting: the initial check holds back.
    pub(super) fn selecting(&self) -> bool {
        if self.recheck_drain && self.select.merge_recheck_verified.is_some() {
            // restart_check must invalidate the old resume record before running this queued
            // merge. The drain itself fences readers, checkpoints and new payload work.
            return self.select.busy;
        }
        self.select.busy
            || !self.select.queue.is_empty()
            || (self.state != TorrentState::Error && self.select.recovery.is_some())
    }

    /// A deferred materialize or failed merge needs its boundary bytes replayed before the
    /// recovery check, even when the payload write did not come with a selection request.
    pub(super) fn stage_merge_replay(&mut self) {
        if self.select.queue.is_empty() && self.select.recovery.is_none() {
            let prios = self.select.latest(&self.file_prio).to_vec();
            let skipped: Vec<bool> = prios.iter().map(|&p| p == Priority::Skip).collect();
            if self
                .select
                .selection
                .as_ref()
                .is_some_and(|sel| sel.needs_merge_recheck(&skipped))
            {
                self.select.push(prios, None);
            }
        }
    }

    pub(super) fn fail_queued_selection(&mut self, reason: &str) {
        self.select.queue.retain_mut(|job| {
            if job.replies.is_empty() {
                return true;
            }
            for reply in job.replies.drain(..) {
                let _ = reply.send(Err(FilePriorityError::Storage(reason.to_owned())));
            }
            if let Some(internal) = job.internal.take() {
                job.prios = internal;
                return true;
            }
            false
        });
    }

    pub(super) fn pump_select(&mut self) {
        if !self.recheck_drain {
            self.start_select();
        }
    }

    /// Drains old payload work before a diverted merge changes verified backing bytes. Unlike
    /// a user recheck, this needs no storage probe or fresh reservation: the binding is unchanged.
    fn start_merge_recheck(&mut self) {
        info!(name = %self.name(), "selection merge requires a recheck");
        if self.state == TorrentState::Error {
            self.error = None;
            self.file_error = false;
        }
        self.cancel_metadata_handoff();
        self.recheck_drain = true;
        // restart_check normally reopens storage for an explicit recheck. This drain only needs
        // the old work to finish, then it invalidates the resume record before the merge.
        self.recheck_storage_fresh = true;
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

    pub(super) fn start_select(&mut self) {
        // Stage changes while storage moves, awaits a volume, or records its first pin.
        if self.select.busy
            || self.defer_check_for_move
            || self.move_io_busy()
            || self.removal.is_some()
            || self.storage_lost.is_some()
            || (self.state == TorrentState::Error && !self.file_error && self.error.is_some())
            || self.binding_pending
            || self.start_binding.is_some()
            || self.fd_starved(super::maintenance::now())
        {
            return;
        }
        let job = match self.select.recovery.take() {
            Some(prios) => Some(SelectJob {
                prios,
                replies: Vec::new(),
                internal: None,
            }),
            None => self.select.queue.pop_front(),
        };
        let Some(job) = job else {
            return;
        };
        let Some(sel) = self.select.selection.clone() else {
            for r in job.replies {
                let _ = r.send(Err(FilePriorityError::NoMetadata));
            }
            return;
        };
        let skipped: Vec<bool> = job.prios.iter().map(|&p| p == Priority::Skip).collect();
        if sel.needs_merge_recheck(&skipped) && (!self.full_recheck || self.pieces_rechecked != 0) {
            // Withdraw the old have-set before changing its backing store. The normal recheck
            // drain closes peers, invalidates the resume record and replaces the picker. The
            // saved bits are used only to require exact sidecar reads during the merge. If this
            // edit reached an already-running scan, its newest bits are saved and it drains again.
            self.select.merge_recheck_verified = Some(self.picker.we_have().clone());
            self.select.queue.push_front(job);
            self.start_merge_recheck();
            return;
        }
        let verified = self
            .select
            .merge_recheck_verified
            .clone()
            .unwrap_or_else(|| self.picker.we_have().clone());
        self.select.busy = true;
        self.select.inflight = Some(job.prios.clone());
        self.select.generation += 1;
        // The storage Arc keeps the output reservation alive for the blocking task.
        let ctx = Arc::clone(&self.ctx);
        let io = self.ctx.io.clone();
        tokio::task::spawn_blocking(move || {
            let result =
                sel.apply_with_verified(&skipped, &verified)
                    .map_err(|error| match error {
                        select::ApplyError::Payload(file, error) => {
                            let path = file.map(|i| ctx.storage.layout().files()[i].path.as_path());
                            ctx.disk_payload()
                                .error("apply selection", path, &error, false)
                        }
                        select::ApplyError::Parts(error) => {
                            let mut error = super::DiskErr::from(error);
                            error.parts_store = true;
                            error
                        }
                    });
            drop(ctx);
            let _ = io.send(IoEvent::SelectionApplied { job, result });
        });
    }

    pub(super) fn on_selection_applied(
        &mut self,
        job: SelectJob,
        result: Result<(), super::DiskErr>,
    ) {
        self.select.busy = false;
        self.select.inflight = None;
        self.select.generation += 1;
        if let Err(error) = &result
            && error.transient
            && !self.apply_storage_decision(error)
        {
            self.select.queue.push_front(job);
            self.fd_backoff();
            return;
        }
        let SelectJob {
            prios,
            replies,
            internal,
        } = job;
        match result {
            Ok(()) => {
                let changed = prios != self.file_prio;
                let newly_wanted = self
                    .file_prio
                    .iter()
                    .zip(&prios)
                    .any(|(&old, &new)| old == Priority::Skip && new != Priority::Skip);
                self.file_prio = prios;
                if changed {
                    if newly_wanted {
                        // Wanted-set expansion invalidates the old exact-length and durability
                        // verdicts in every state, with or without symlinks or diverted data.
                        self.lengths_ok = false;
                        self.durable = false;
                        self.completion_generation = self.completion_generation.wrapping_add(1);
                    }
                    if self.state == TorrentState::Checking
                        && self.preallocation == nt_storage::Preallocation::Full
                        && self.file_preparation == super::FilePreparation::Ready
                    {
                        self.file_preparation = super::FilePreparation::Needed;
                    }
                    self.apply_piece_priorities();
                    self.priorities_changed();
                    if newly_wanted
                        && matches!(self.state, TorrentState::Finished | TorrentState::Seeding)
                    {
                        self.create_links();
                    }
                }
                if !self.full_recheck {
                    self.select.merge_recheck_verified = None;
                }
                for r in replies {
                    let _ = r.send(Ok(()));
                }
            }
            Err(e) => {
                self.select.merge_recheck_verified = None;
                warn!(error = %e, "applying the file selection failed");
                let reason = e.to_string();
                let internal = if replies.is_empty() {
                    Some(prios)
                } else {
                    internal
                };
                for r in replies {
                    let _ = r.send(Err(FilePriorityError::Storage(reason.clone())));
                }
                if !self.apply_storage_decision(&e) {
                    self.fail_queued_selection(&reason);
                    if !e.parts_store {
                        self.fail_payload_file(format!(
                            "cannot apply the file selection: {reason}"
                        ));
                    } else {
                        self.fail(format!("cannot apply the file selection: {reason}"));
                    }
                }
                if self.select.queue.is_empty() {
                    // Retry internal priorities, or restore the last acknowledged selection
                    // if only a caller's request failed.
                    self.select.recovery = Some(internal.unwrap_or_else(|| self.file_prio.clone()));
                }
                return;
            }
        }
        self.pump_select();
        self.pump_readers();
        // Only a check that is already scanning may continue: one that still waits for its
        // queue slot, its file preparation or its resume record starts itself when ready.
        if self.state == TorrentState::Checking && !self.selecting() && self.check_scanning() {
            self.pump_check();
        }
    }

    /// Pushes the file priorities down to the picker (also after the picker was replaced).
    pub(super) fn apply_piece_priorities(&mut self) {
        let n = self.ctx.num_pieces;
        if n == 0 || self.file_prio.is_empty() {
            return;
        }
        let pieces = select::piece_priorities(self.ctx.storage.layout(), &self.file_prio);
        let mut skip = Bitfield::new(n);
        for (i, &p) in pieces.iter().enumerate() {
            if p == Priority::Skip {
                skip.set(i as u32);
            }
        }
        self.picker.set_priorities(PieceIndex(0), &pieces);
        self.skip_mask = skip;
        self.refresh_wanted_bytes();
        let mut wanted = self.file_prio.iter().filter(|&&p| p != Priority::Skip);
        let first = wanted.next();
        self.prio_mixed = wanted.any(|p| Some(p) != first);
    }

    /// Rebuild the counters when the selection or picker is replaced. Only shortened
    /// pieces need individual lengths. The picker already counts full-size pieces.
    pub(super) fn refresh_wanted_bytes(&mut self) {
        let piece_len = u64::from(self.ctx.piece_length);
        self.wanted_bytes = u64::from(self.picker.wanted_count()) * piece_len;
        self.wanted_left = u64::from(self.picker.remaining_count()) * piece_len;
        for &(piece, len) in self.ctx.short.iter() {
            if !self.skip_mask.get(piece) {
                let deficit = piece_len - u64::from(len);
                self.wanted_bytes -= deficit;
                if !self.picker.have(PieceIndex(piece)) {
                    self.wanted_left -= deficit;
                }
            }
        }
    }

    pub(super) fn mark_checked_piece(&mut self, piece: u32) {
        let remaining = self.picker.remaining_count();
        self.picker.set_have(PieceIndex(piece));
        self.on_wanted_verified(piece, remaining);
    }

    pub(super) fn on_wanted_verified(&mut self, piece: u32, previous_remaining: u32) {
        if self.picker.remaining_count() < previous_remaining {
            self.wanted_left -= u64::from(self.ctx.piece_len(piece));
        }
    }

    pub(super) fn desired_available(&self) -> u64 {
        if self.paused || self.state != TorrentState::Downloading {
            0
        } else {
            self.picker.available_missing_bytes()
        }
    }

    /// The resume record's priority bytes, one per layout file.
    pub(super) fn priority_bytes(&self) -> Vec<u8> {
        self.file_prio
            .iter()
            .map(|&p| select::priority_byte(p))
            .collect()
    }

    /// Restores the priorities for torrents without an explicit initial selection.
    pub(super) fn restore_priorities(&mut self, bytes: &[u8]) {
        if self.select.initial_resolved || bytes.is_empty() || bytes.len() != self.file_prio.len() {
            return;
        }
        let prios: Vec<Priority> = bytes.iter().map(|&b| select::byte_priority(b)).collect();
        if prios != self.file_prio {
            self.queue_select(prios, None);
        }
    }

    /// The selection changed: recount interest, wake peers, settle the completion state.
    fn priorities_changed(&mut self) {
        self.ckpt.dirty = true;
        if self.state != TorrentState::Checking {
            self.settle_completion();
            let keys: Vec<u32> = self.peers.keys().copied().collect();
            for k in keys {
                if let Some(p) = self.peers.get_mut(&k) {
                    p.need = if p.seed {
                        crate::interest::Need::all_wanted(self.picker.we_have(), &self.skip_mask)
                    } else {
                        crate::interest::Need::scan_wanted(
                            self.picker.we_have(),
                            &self.skip_mask,
                            &p.bitfield,
                        )
                    };
                }
                self.update_interest(k);
            }
            self.wake_idle_where(|q| q.need.any());
        }
        self.update_control();
        self.publish();
    }

    /// After a selection change outside the initial check: moves between `Downloading`,
    /// `Finished` and `Seeding` as the wanted set dictates.
    fn settle_completion(&mut self) {
        if self.meta.is_none() {
            return;
        }
        let complete = self.picker.is_complete();
        if complete
            && !self.lengths_ok
            && matches!(
                self.state,
                TorrentState::Downloading | TorrentState::Finished | TorrentState::Seeding
            )
        {
            // In particular, an already Seeding/Finished torrent must not keep advertising
            // completion while a newly wanted file's exact length is unknown. This is only a
            // local gate: a paused torrent stays paused and has no peers to start downloading.
            if self.state != TorrentState::Downloading {
                self.set_state(TorrentState::Downloading);
            }
            self.on_complete();
            return;
        }
        match self.state {
            TorrentState::Downloading if complete => self.on_complete(),
            TorrentState::Finished if !complete => {
                info!(name = %self.name(), "a skipped file is wanted again; downloading");
                self.set_state(TorrentState::Downloading);
                self.lengths_ok = false;
                self.durable = false;
                let mut seeds = self.known.take_deferred_seeds();
                if !seeds.is_empty() {
                    // The dial queue can contain evicted addresses or duplicates. Keeping
                    // only unique address book entries leaves room for every released seed.
                    let mut queued = HashSet::with_capacity(self.candidates.len());
                    self.candidates
                        .retain(|addr| self.known.get(addr).is_some() && queued.insert(*addr));
                    seeds.retain(|addr| !queued.contains(addr));
                    crate::util::shuffle(&mut seeds);
                    self.candidates.extend(seeds);
                }
                self.connect_peers(super::maintenance::now());
            }
            TorrentState::Finished if self.have_all() => {
                self.set_state(TorrentState::Seeding);
            }
            _ => {}
        }
    }

    /// Every piece of the torrent is verified.
    pub(super) fn have_all(&self) -> bool {
        self.picker.we_have().count_ones() == self.ctx.num_pieces
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queued_requests_coalesce_into_one_job_and_keep_every_caller() {
        let mut st = SelectState::default();
        let applied = vec![Priority::Normal; 3];
        let mut rxs = Vec::new();
        for i in 0..1000usize {
            let mut prios = st.latest(&applied).to_vec();
            prios[i % 3] = if i % 2 == 0 {
                Priority::Skip
            } else {
                Priority::High
            };
            let (tx, rx) = oneshot::channel();
            rxs.push(rx);
            st.push(prios, Some(tx));
            assert_eq!(st.queue.len(), 1);
        }
        assert_eq!(st.pending_replies(), 1000);
        // The last request saw every earlier one.
        let want = (0..1000usize).fold(applied.clone(), |mut p, i| {
            p[i % 3] = if i % 2 == 0 {
                Priority::Skip
            } else {
                Priority::High
            };
            p
        });
        assert_eq!(st.queue[0].prios, want);
    }

    #[test]
    fn a_request_builds_on_the_running_change() {
        let mut st = SelectState::default();
        let applied = vec![Priority::Normal; 2];
        st.inflight = Some(vec![Priority::Skip, Priority::Normal]);
        assert_eq!(st.latest(&applied), [Priority::Skip, Priority::Normal]);
        st.push(vec![Priority::Skip, Priority::High], None);
        assert_eq!(st.latest(&applied), [Priority::Skip, Priority::High]);
    }
}

#[cfg(test)]
mod generation_tests {
    #![allow(clippy::unwrap_used)]

    use std::path::PathBuf;
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    use nt_bencode::OwnedValue;
    use nt_metainfo::Metainfo;

    use crate::select::{VERIFY_HOLDS, VerifyHold};
    use crate::{FilePriority, Session, SessionConfig, TorrentState};

    const PIECE: usize = 16 * 1024;
    const NAME: &str = "generation-test";

    fn payload(len: usize, seed: u8) -> Vec<u8> {
        (0..len).map(|i| (i as u8).wrapping_mul(7) ^ seed).collect()
    }

    /// A length verdict computed under an older selection is discarded and the verdict is
    /// decided again: a stale failure must not stop a torrent that is fine for its
    /// current wanted set.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_stale_length_verdict_is_discarded_after_a_selection_change() {
        let files = [("a.bin", payload(40_000, 1)), ("b.bin", payload(50_000, 2))];
        let all: Vec<u8> = files.iter().flat_map(|(_, d)| d.clone()).collect();
        let pieces: Vec<u8> = all.chunks(PIECE).flat_map(|c| nt_hash::sha1(c).0).collect();
        let list: Vec<OwnedValue> = files
            .iter()
            .map(|(n, d)| {
                OwnedValue::dict()
                    .with("length", d.len() as i64)
                    .with("path", vec![OwnedValue::from(*n)])
            })
            .collect();
        let info = OwnedValue::dict()
            .with("files", list)
            .with("name", NAME)
            .with("piece length", PIECE as i64)
            .with("pieces", pieces);
        let torrent = OwnedValue::dict().with("info", info).to_bytes();
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join(NAME)).unwrap();
        for (n, d) in &files {
            std::fs::write(dir.path().join(NAME).join(n), d).unwrap();
        }

        let (entered_tx, entered_rx) = mpsc::channel();
        let (verdict_tx, verdict_rx) = mpsc::channel();
        VERIFY_HOLDS.lock().unwrap().push((
            PathBuf::from(NAME).join("a.bin"),
            VerifyHold {
                entered: entered_tx,
                verdict: verdict_rx,
            },
        ));
        let session = Session::new(SessionConfig {
            listen_addr: None,
            enable_trackers: false,
            enable_dht: false,
            enable_portmap: false,
            ..SessionConfig::default()
        })
        .await
        .unwrap();
        let h = session
            .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
            .unwrap();
        // The first length check is held on a disk worker, its verdict still unknown.
        tokio::task::spawn_blocking(move || {
            entered_rx.recv_timeout(Duration::from_secs(20)).unwrap();
        })
        .await
        .unwrap();
        h.set_file_priority(1, FilePriority::Skip).await.unwrap();
        // The held check fails, as it could have for the old wanted set.
        verdict_tx
            .send(Err(std::io::Error::other("stale failure")))
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let s = h.stats();
            assert_ne!(s.state, TorrentState::Error, "stale verdict applied: {s:?}");
            if matches!(s.state, TorrentState::Seeding | TorrentState::Finished) {
                break;
            }
            assert!(Instant::now() < deadline, "no progress: {s:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        h.shutdown().await;
    }
}
