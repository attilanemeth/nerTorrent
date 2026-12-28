//! Ordered verification ranges for initial checks and completed write-through pieces.
//! Spill checks allow one read ahead of the ordered hash and collect attribution evidence
//! on a second pass after an untracked failure. A directly attributable solo failure
//! needs only digest confirmation on that pass.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use bytes::Bytes;
use nt_core::{BLOCK_SIZE, Id20, InfoHash, PieceIndex};
use nt_hash::v2::{VerificationJob, VerifyError};
use nt_hash::{BlockDigests, PieceCheck, PieceCheckResult, PieceDigest};
use nt_storage::{DiskJob, FileCheck, Permit, Storage, StoreBuffer};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tracing::warn;

use super::{
    Actor, DiskErr, DiskPayload, IoEvent, PieceState, PieceVerdict, TorrentState, check_cap,
};
use crate::VerificationState;
use crate::memory::{ByteCharge, Gauge, MemoryCounters};
use crate::piece_buf::PartialBudget;

/// Largest single verification read.
const MAX_CHUNK: usize = 256 * 1024;
/// Upper bound of the session-wide spill range budget.
const MAX_VERIFY_BYTES: usize = 4 * 1024 * 1024;
/// Per actor: room for at least one maximum-size piece, or 16 pieces of 16 MiB.
const MAX_EVIDENCE_BYTES: usize =
    nt_metainfo::MAX_PIECE_LENGTH.div_ceil(BLOCK_SIZE) as usize * size_of::<u64>();

/// Positive stores share this budget for spill ranges only. With a zero store,
/// one fully charged slot serves both kinds of check, including short ranges.
#[derive(Debug)]
pub(crate) struct VerifyBudget(StoreBuffer);

impl VerifyBudget {
    /// Sizes the budget from the store: one block for a zero store, otherwise
    /// `min(4 MiB, read_limit)`.
    pub(crate) fn new(store: &StoreBuffer, partial: &PartialBudget) -> Self {
        let capacity = store.capacity();
        let limit = if capacity == 0 {
            BLOCK_SIZE as usize
        } else {
            MAX_VERIFY_BYTES.min(partial.read_limit(capacity))
        };
        Self(StoreBuffer::new(limit))
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum Purpose {
    Initial,
    Spill,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum Pass {
    Verify,
    Evidence,
}

/// Initial reads use the recheck generation. Spill callbacks identify an attempt, pass and range.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) struct ReadKey {
    purpose: Purpose,
    piece: u32,
    attempt: u64,
    pass: Pass,
    offset: u32,
}

impl ReadKey {
    fn current_generation(self, generation: u64) -> bool {
        self.purpose == Purpose::Spill || self.attempt == generation
    }
}

/// Outcome of hashing one range: the next range, or the piece verdict with its evidence.
#[derive(Debug)]
pub(crate) enum CheckProgress {
    /// More ranges remain; the hash state is handed back to the actor.
    Continue(CheckState),
    /// The piece verdict, with fingerprints when this pass computed them.
    Done(PieceVerdict, Option<FinishedEvidence>),
    /// An untracked spill failed its hash; the digest fences the evidence pass.
    Capture(PieceDigest),
    /// The check cannot be trusted for peer attribution (digest mismatch, invalid geometry,
    /// or a hybrid disagreement on the evidence pass). The piece is reopened.
    Unattributed,
}

/// Live per-block fingerprints of one spill attempt and the reservation behind them.
#[derive(Debug)]
struct Evidence {
    digests: BlockDigests,
    permit: EvidencePermit,
}

#[derive(Debug)]
struct EvidencePermit {
    _bytes: Permit,
    _charge: ByteCharge,
}

/// Completed fingerprints in piece order; the reservation is held until dropped.
#[derive(Debug)]
pub(crate) struct FinishedEvidence {
    digests: Vec<u64>,
    _permit: EvidencePermit,
}

/// Per-torrent accounting shared by the waiter, actor and hash worker.
#[derive(Debug, Default)]
struct RangeBytes {
    live: AtomicUsize,
    peak: AtomicUsize,
}

/// Budget held by one range from reservation to its last payload owner.
#[derive(Debug)]
pub(crate) struct RangePermit {
    accounting: Arc<RangeBytes>,
    store: Permit,
    verify: Option<Permit>,
    spill: Option<ByteCharge>,
}

impl RangePermit {
    fn new(store: Permit, verify: Option<Permit>, accounting: Arc<RangeBytes>) -> Self {
        let permit = Self {
            store,
            verify,
            accounting,
            spill: None,
        };
        let bytes = permit.bytes();
        let live = permit.accounting.live.fetch_add(bytes, Ordering::Relaxed) + bytes;
        permit.accounting.peak.fetch_max(live, Ordering::Relaxed);
        permit
    }

    fn bytes(&self) -> usize {
        self.verify.as_ref().unwrap_or(&self.store).bytes()
    }
}

impl Drop for RangePermit {
    fn drop(&mut self) {
        // Decrement before dropping the permits can wake another range waiter.
        self.accounting
            .live
            .fetch_sub(self.bytes(), Ordering::Relaxed);
    }
}

/// A disk read can run independently of the hash state for this range.
#[derive(Clone, Copy, Debug)]
pub(crate) struct CheckRead {
    key: ReadKey,
    len: u32,
}

impl CheckRead {
    fn len(&self) -> u32 {
        self.len
    }

    fn disk_job(
        self,
        storage: Arc<dyn Storage>,
        mut permit: RangePermit,
        memory: Option<Arc<MemoryCounters>>,
        io: mpsc::UnboundedSender<IoEvent>,
        check: Option<(DiskPayload, bool)>,
    ) -> DiskJob {
        DiskJob::VerifyRead {
            storage,
            piece: PieceIndex(self.key.piece),
            offset: self.key.offset,
            len: self.len(),
            on_done: Box::new(move |result| {
                if let (Some(memory), Ok(data)) = (memory, &result) {
                    permit.spill = Some(memory.charge(Gauge::Spill, data.len()));
                }
                let result = result.map_err(|error| {
                    let Some((payload, required)) = check else {
                        return error.into();
                    };
                    let piece = PieceIndex(self.key.piece);
                    payload.range_error(
                        "check read",
                        piece,
                        self.key.offset,
                        self.len(),
                        &error,
                        required,
                    )
                });
                let _ = io.send(IoEvent::CheckRead {
                    result,
                    read: self,
                    permit,
                });
            }),
        }
    }
}

/// The ordered hash state, either waiting for its next range or owned by the hasher.
#[derive(Debug)]
pub(crate) struct CheckState {
    read: CheckRead,
    chunk: u32,
    hash: PieceCheck,
    /// The digest from the verification pass, also required for a digest-only confirmation.
    compare: Option<PieceDigest>,
    evidence: Option<Evidence>,
}

impl CheckState {
    fn new(key: ReadKey, limit: usize, hash: PieceCheck) -> Self {
        let total = hash.remaining();
        let chunk = if key.purpose == Purpose::Initial && total as usize <= limit {
            total
        } else {
            limit.min(MAX_CHUNK) as u32
        };
        Self {
            read: CheckRead {
                key,
                len: total.min(chunk),
            },
            chunk,
            hash,
            compare: None,
            evidence: None,
        }
    }

    fn next_range(&self) -> Option<CheckRead> {
        let remaining = self.hash.remaining() - self.read.len;
        (remaining != 0).then_some(CheckRead {
            key: ReadKey {
                offset: self.read.key.offset + self.read.len,
                ..self.read.key
            },
            len: remaining.min(self.chunk),
        })
    }

    fn hash_job(
        self,
        next: Option<CheckRead>,
        data: Bytes,
        permit: RangePermit,
        charge: ByteCharge,
        io: mpsc::UnboundedSender<IoEvent>,
    ) -> VerificationJob {
        let Self {
            read,
            chunk,
            hash,
            compare,
            evidence,
        } = self;
        let key = read.key;
        let finish = move |result, evidence: Option<Evidence>| {
            // The hash worker has dropped the payload before invoking this callback.
            drop(charge);
            drop(permit);
            let result = match result {
                PieceCheckResult::More(hash) => CheckProgress::Continue(Self {
                    read: next.expect("incomplete check has a next range"),
                    chunk,
                    hash,
                    compare,
                    evidence,
                }),
                PieceCheckResult::Done { digest, .. }
                    if compare.is_some_and(|expected| expected != digest) =>
                {
                    CheckProgress::Unattributed
                }
                PieceCheckResult::Done { ok: false, digest }
                    if key.purpose == Purpose::Spill
                        && key.pass == Pass::Verify
                        && evidence.is_none() =>
                {
                    CheckProgress::Capture(digest)
                }
                PieceCheckResult::Done { ok, .. } => CheckProgress::Done(
                    PieceVerdict::Checked(ok && key.pass == Pass::Verify),
                    evidence.map(|Evidence { digests, permit }| FinishedEvidence {
                        digests: digests.finish(),
                        _permit: permit,
                    }),
                ),
                PieceCheckResult::Inconsistent if key.pass == Pass::Verify => {
                    CheckProgress::Done(PieceVerdict::InconsistentHybrid, None)
                }
                PieceCheckResult::Inconsistent | PieceCheckResult::InvalidInput => {
                    CheckProgress::Unattributed
                }
            };
            let _ = io.send(IoEvent::CheckHashed { key, result });
        };
        match evidence {
            Some(Evidence {
                digests,
                permit: evidence_permit,
            }) => VerificationJob::check_range_with_digests(
                hash,
                data,
                digests,
                move |result, digests| {
                    finish(
                        result,
                        Some(Evidence {
                            digests,
                            permit: evidence_permit,
                        }),
                    );
                },
            ),
            None => VerificationJob::check_range(hash, data, move |result| finish(result, None)),
        }
    }
}

struct Waiter {
    read: CheckRead,
    _task: ReservationTask,
}

pub(super) struct ReservationTask(pub(super) JoinHandle<()>);

impl Drop for ReservationTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

enum Stage {
    Disk,
    Hash,
    Buffered(Bytes, RangePermit),
}

struct Flight {
    stage: Stage,
    bytes: usize,
    cancelled: bool,
}

#[derive(Clone, Copy)]
struct SpillStart {
    key: ReadKey,
    compare: Option<PieceDigest>,
}

enum Ready {
    Range(CheckRead),
    Spill(SpillStart),
}

impl Ready {
    fn key(&self) -> ReadKey {
        match self {
            Self::Range(read) => read.key,
            Self::Spill(start) => start.key,
        }
    }
}

/// Verification range state owned by the torrent actor.
pub(super) struct Reads {
    generation: u64,
    /// The current scan has admitted a read. Ordinary inter-range waits remain checking.
    initial_started: bool,
    next_spill: u64,
    /// Round-robin across landed pieces and eligible ranges, including prefetch.
    ready: VecDeque<Ready>,
    /// Starts fenced behind the evidence budget. Issued ranges can always advance.
    evidence_wait: VecDeque<SpillStart>,
    retry: Vec<CheckRead>,
    waiter: Option<Waiter>,
    /// Hash state parked until the range arrives. A prefetch can arrive first instead.
    states: HashMap<ReadKey, CheckState>,
    /// One entry per issued range. Cancelled entries remain until their disk/hash job
    /// returns, so drain checks still see work that can touch the old storage.
    flights: HashMap<ReadKey, Flight>,
    evidence: StoreBuffer,
    check_held: usize,
    range_bytes: Arc<RangeBytes>,
}

impl Default for Reads {
    fn default() -> Self {
        Self {
            generation: 0,
            initial_started: false,
            next_spill: 0,
            ready: VecDeque::new(),
            evidence_wait: VecDeque::new(),
            retry: Vec::new(),
            waiter: None,
            states: HashMap::new(),
            flights: HashMap::new(),
            evidence: StoreBuffer::new(MAX_EVIDENCE_BYTES),
            check_held: 0,
            range_bytes: Arc::default(),
        }
    }
}

impl Reads {
    pub(super) fn disk_admitted(&mut self, piece: PieceIndex, offset: u32) {
        self.initial_started = self.initial_started
            || self.flights.iter().any(|(key, flight)| {
                key.purpose == Purpose::Initial
                    && key.current_generation(self.generation)
                    && key.piece == piece.0
                    && key.offset == offset
                    && !flight.cancelled
            });
    }

    pub(super) fn peak(&self) -> usize {
        self.range_bytes.peak.load(Ordering::Relaxed)
    }

    pub(super) fn idle(&self) -> bool {
        self.ready.is_empty()
            && self.evidence_wait.is_empty()
            && self.retry.is_empty()
            && self.waiter.is_none()
            && self.states.is_empty()
            && self.flights.is_empty()
    }

    fn cancel(&mut self, matches: impl Fn(ReadKey) -> bool) {
        self.ready.retain(|work| !matches(work.key()));
        self.evidence_wait.retain(|start| !matches(start.key));
        self.retry.retain(|read| !matches(read.key));
        self.states.retain(|&key, _| !matches(key));
        if self.waiter.as_ref().is_some_and(|w| matches(w.read.key)) {
            self.waiter = None;
        }
        self.flights.retain(|&key, flight| {
            if !matches(key) {
                return true;
            }
            flight.cancelled = true;
            // Buffered ranges are owned by the actor and have no outstanding callback.
            !matches!(flight.stage, Stage::Buffered(..))
        });
    }

    fn complete(&mut self, key: ReadKey) {
        if let Some(flight) = self.flights.remove(&key)
            && key.purpose == Purpose::Initial
        {
            self.check_held -= flight.bytes;
        }
    }
}

impl Actor {
    /// Report checker admission, not transfer state or the number of completed pieces.
    /// A user pause suppresses transfers but does not stop an explicitly requested check.
    pub(super) fn verification_state(&self) -> VerificationState {
        if self.state != TorrentState::Checking
            || self.removal.is_some()
            || self.defer_check_for_move
            || self.held_metadata.is_some()
            || (self.check_deferred
                && self.confirmed_file_selection
                && self.user_paused
                && !self.recheck_drain)
        {
            return VerificationState::Idle;
        }
        if self.recheck_drain || self.check_deferred || self.binding_pending {
            return VerificationState::Queued;
        }
        let checking_lengths = self.lengths_pending
            && !self
                .pending_checks
                .iter()
                .any(|job| matches!(job.check, FileCheck::VerifyLengths));
        let preparing = self.file_preparation == super::FilePreparation::Pending
            && !self
                .pending_checks
                .iter()
                .any(|job| matches!(job.check, FileCheck::PrepareFiles));
        // Selection changes hold new pieces, but do not cancel admitted reads or hashes.
        if self.reads.initial_started || self.resume_pending || checking_lengths || preparing {
            VerificationState::Checking
        } else {
            // Includes first-range permit waits and descriptor backoff before admission.
            VerificationState::Queued
        }
    }

    pub(super) fn publish_verification_change(&self) {
        let changed = self.stats_tx.borrow().verification != self.verification_state();
        if changed {
            self.publish();
        }
    }

    /// Starts a new initial-check generation; reads of older ones are ignored.
    pub(super) fn next_check_generation(&mut self) {
        self.reads.generation += 1;
        self.reads.initial_started = false;
    }

    /// Cancels every queued and issued range; issued ones stay tracked until they return.
    pub(super) fn cancel_checks(&mut self) {
        self.reads.cancel(|_| true);
        self.check_in_flight = 0;
        self.pieces
            .retain(|_, state| !matches!(state, PieceState::Spill(sp) if sp.hashing));
    }

    /// Cancels the queued or issued ranges of one spill attempt.
    pub(super) fn cancel_spill_read(&mut self, piece: u32) {
        self.reads
            .cancel(|key| key.purpose == Purpose::Spill && key.piece == piece);
    }

    /// Starts the initial check of one piece.
    pub(super) fn check_piece(&mut self, piece: u32) {
        let key = ReadKey {
            purpose: Purpose::Initial,
            piece,
            attempt: self.reads.generation,
            pass: Pass::Verify,
            offset: 0,
        };
        match self.piece_check(piece) {
            Ok(hash) => {
                let state = CheckState::new(key, self.check_read_limit(Purpose::Initial), hash);
                self.enqueue_check(state);
                self.pump_reads();
            }
            Err(verdict) => {
                // Use the fenced completion path even when hashes are unavailable, so
                // the initial check window still bounds work done in a single actor pass.
                self.reads.flights.insert(
                    key,
                    Flight {
                        stage: Stage::Hash,
                        bytes: 0,
                        cancelled: false,
                    },
                );
                let _ = self.ctx.io.send(IoEvent::CheckHashed {
                    key,
                    result: CheckProgress::Done(verdict, None),
                });
            }
        }
    }

    fn piece_check(&self, piece: u32) -> Result<PieceCheck, PieceVerdict> {
        if self.v2 {
            return self
                .v2_piece(piece)
                .map(PieceCheck::v2)
                .map_err(|_| PieceVerdict::Checked(false));
        }
        let len = self.ctx.piece_len(piece);
        let meta = self.meta.as_ref().ok_or(PieceVerdict::Checked(false))?;
        let expected = meta
            .piece_hash_v1(PieceIndex(piece))
            .copied()
            .map(Id20)
            .ok_or(PieceVerdict::Checked(false))?;
        if matches!(meta.info_hash, InfoHash::Hybrid { .. }) {
            match self.v2_piece(piece) {
                Ok(geometry) => return Ok(PieceCheck::hybrid(len, expected, geometry)),
                Err(VerifyError::MissingPieceLayer) => {} // Only the v1 hash is available.
                Err(error) => return Err(PieceVerdict::InvalidGeometry(error)),
            }
        }
        Ok(PieceCheck::v1(len, expected))
    }

    fn check_read_limit(&self, purpose: Purpose) -> usize {
        let capacity = self.shared.store.capacity();
        if capacity == 0 {
            return self.shared.verify.0.capacity();
        }
        let limit = match purpose {
            Purpose::Initial => self.shared.partial.read_limit(capacity),
            Purpose::Spill => self.shared.verify.0.capacity(),
        };
        limit.min(capacity)
    }

    /// Queues a landed write-through piece for bounded read-back verification.
    pub(super) fn queue_spill_read(&mut self, piece: u32) {
        if self.recheck_drain || self.state == TorrentState::Error {
            self.pieces.remove(&piece);
            return;
        }
        self.reads.next_spill += 1;
        self.reads.ready.push_back(Ready::Spill(SpillStart {
            key: ReadKey {
                purpose: Purpose::Spill,
                piece,
                attempt: self.reads.next_spill,
                pass: Pass::Verify,
                offset: 0,
            },
            compare: None,
        }));
        self.pump_reads();
    }

    fn enqueue_check(&mut self, state: CheckState) {
        self.reads.ready.push_back(Ready::Range(state.read));
        self.reads.states.insert(state.read.key, state);
    }

    /// Build a running check only once its fingerprints, if needed, are affordable.
    fn start_spill_check(&mut self, start: SpillStart) -> Result<Option<CheckRead>, SpillStart> {
        let SpillStart { key, compare } = start;
        let Some(PieceState::Spill(spill)) = self.pieces.get_mut(&key.piece) else {
            return Ok(None);
        };
        let fingerprints = match key.pass {
            Pass::Verify if self.smart.tracks(key.piece) => true,
            Pass::Verify => {
                // Only this untracked admission may retain a direct ban address.
                // The completed spill carries the decision across FD retries and pass two.
                spill.sole_source = spill
                    .sole_source
                    .filter(|(peer, addr)| self.key_addrs.get(&peer.0) == Some(addr));
                false
            }
            Pass::Evidence => spill.sole_source.is_none(),
        };
        if fingerprints
            && self
                .reads
                .evidence_wait
                .front()
                .is_some_and(|head| head.key != key)
        {
            return Err(start);
        }
        let hash = match self.piece_check(key.piece) {
            Ok(hash) => hash,
            Err(verdict) => {
                self.count_spill_readback(key.piece);
                if key.pass == Pass::Verify {
                    self.piece_verdict(key.piece, verdict);
                }
                if self.state != TorrentState::Error {
                    self.reopen_spill(key.piece);
                }
                return Ok(None);
            }
        };
        let evidence = if fingerprints {
            let len = hash.remaining();
            let bytes = len.div_ceil(BLOCK_SIZE) as usize * size_of::<u64>();
            let permit = self.reads.evidence.try_reserve(bytes).ok_or(start)?;
            Some(Evidence {
                permit: EvidencePermit {
                    _bytes: permit,
                    _charge: self.shared.memory.charge(Gauge::Spill, bytes),
                },
                digests: BlockDigests::new(len),
            })
        } else {
            None
        };
        let state = CheckState {
            compare,
            evidence,
            ..CheckState::new(key, self.check_read_limit(Purpose::Spill), hash)
        };
        let read = state.read;
        self.reads.states.insert(key, state);
        Ok(Some(read))
    }

    fn next_ready_read(&mut self, cap: usize) -> Option<CheckRead> {
        while let Some(&start) = self.reads.evidence_wait.front() {
            let Ok(read) = self.start_spill_check(start) else {
                break;
            };
            // A geometry error can stop the torrent and clear the queue.
            self.reads.evidence_wait.pop_front();
            if read.is_some() {
                return read;
            }
        }
        while let Some(work) = self.reads.ready.front() {
            if let Ready::Range(read) = work
                && read.key.purpose == Purpose::Initial
                && self.reads.check_held > 0
                && self.reads.check_held + read.len() as usize > cap
            {
                return None;
            }
            match self.reads.ready.pop_front()? {
                Ready::Range(read) => return Some(read),
                Ready::Spill(start) => match self.start_spill_check(start) {
                    Ok(Some(read)) => return Some(read),
                    Ok(None) => {}
                    Err(start) => self.reads.evidence_wait.push_back(start),
                },
            }
        }
        None
    }

    /// Once the initial fast path has to wait, it enters the same FIFO as spills and peers.
    /// No actor retries an unsuccessful store reservation by polling it.
    pub(super) fn pump_reads(&mut self) {
        let now = super::maintenance::now();
        if self.recheck_drain || self.state == TorrentState::Error || self.fd_starved(now) {
            return;
        }
        let capacity = self.shared.store.capacity();
        let cap = check_cap(capacity, self.ctx.piece_length);
        while self.reads.waiter.is_none() {
            let Some(read) = self.next_ready_read(cap) else {
                return;
            };
            let bytes = read.len() as usize;
            let spill = read.key.purpose == Purpose::Spill;
            if capacity > 0
                && !spill
                && let Some(store) = self.shared.store.try_reserve(bytes)
            {
                self.issue_check_read(
                    read,
                    RangePermit::new(store, None, Arc::clone(&self.reads.range_bytes)),
                );
                continue;
            }

            let verify_bytes = if capacity == 0 {
                BLOCK_SIZE as usize
            } else {
                bytes
            };
            let verify = (capacity == 0 || spill).then(|| self.shared.verify.0.clone());
            let store = self.shared.store.clone();
            let key = read.key;
            let io = self.ctx.io.clone();
            let accounting = Arc::clone(&self.reads.range_bytes);
            let task = tokio::spawn(async move {
                let verify = match verify {
                    Some(budget) => Some(budget.reserve(verify_bytes).await),
                    None => None,
                };
                let store = store.reserve(bytes).await;
                let permit = RangePermit::new(store, verify, accounting);
                let _ = io.send(IoEvent::CheckGranted { key, permit });
            });
            self.reads.waiter = Some(Waiter {
                read,
                _task: ReservationTask(task),
            });
        }
    }

    /// Requeues ranges that hit descriptor exhaustion once the backoff has ended.
    pub(super) fn retry_check_reads(&mut self, now: Instant) {
        if !self.fd_starved(now) && self.fd_backoff_until.take().is_some() {
            self.reads
                .ready
                .extend(self.reads.retry.drain(..).map(Ready::Range));
            self.pump_reads();
        }
    }

    /// A waiting range got its budget; issue it unless it was cancelled or replaced.
    pub(super) fn on_check_granted(&mut self, key: ReadKey, permit: RangePermit) {
        let Some(waiter) = &self.reads.waiter else {
            return;
        };
        if waiter.read.key != key || !key.current_generation(self.reads.generation) {
            return;
        }
        let Some(Waiter { read, .. }) = self.reads.waiter.take() else {
            return;
        };
        if self.fd_starved(super::maintenance::now()) {
            drop(permit);
            self.reads.retry.push(read);
        } else {
            self.issue_check_read(read, permit);
        }
        self.pump_reads();
    }

    fn issue_check_read(&mut self, read: CheckRead, permit: RangePermit) {
        let key = read.key;
        let bytes = permit.bytes();
        if key.purpose == Purpose::Initial {
            self.reads.check_held += bytes;
        }
        self.reads.flights.insert(
            key,
            Flight {
                stage: Stage::Disk,
                bytes,
                cancelled: false,
            },
        );
        let memory = (key.purpose == Purpose::Spill).then(|| Arc::clone(&self.shared.memory));
        let required = key.purpose == Purpose::Spill
            || self
                .check_candidates
                .as_ref()
                .is_some_and(|have| have.get(key.piece));
        self.submit_disk(read.disk_job(
            Arc::clone(&self.ctx.storage),
            permit,
            memory,
            self.ctx.io.clone(),
            Some((self.ctx.disk_payload(), required)),
        ));
    }

    fn prefetch_enabled(&self, key: ReadKey) -> bool {
        key.purpose == Purpose::Spill && self.shared.store.capacity() != 0
    }

    fn submit_check_hash(&mut self, state: CheckState, data: Bytes, permit: RangePermit) {
        let next = state.next_range();
        if self.prefetch_enabled(state.read.key)
            && let Some(next) = next
        {
            self.reads.ready.push_back(Ready::Range(next));
        }
        let charge = self.shared.memory.charge(Gauge::Hash, data.len());
        self.submit_v2(state.hash_job(next, data, permit, charge, self.ctx.io.clone()));
    }

    /// A range was read. Hash it in order, or hold one prefetch while the hash runs.
    /// Descriptor exhaustion retries the read independently of the hash state.
    pub(super) fn on_check_read(
        &mut self,
        read: CheckRead,
        permit: RangePermit,
        result: Result<Bytes, DiskErr>,
    ) {
        let key = read.key;
        let Some(flight) = self
            .reads
            .flights
            .get_mut(&key)
            .filter(|f| matches!(f.stage, Stage::Disk))
        else {
            drop(result);
            return;
        };
        if flight.cancelled || !key.current_generation(self.reads.generation) {
            drop(result);
            drop(permit);
            self.reads.complete(key);
            self.pump_reads();
            return;
        }
        match result {
            Ok(data) if data.len() == read.len() as usize => {
                if let Some(state) = self.reads.states.remove(&key) {
                    flight.stage = Stage::Hash;
                    self.submit_check_hash(state, data, permit);
                    if self.prefetch_enabled(key) {
                        self.pump_reads();
                    }
                } else {
                    flight.stage = Stage::Buffered(data, permit);
                }
            }
            Err(e) if e.transient => {
                drop(permit);
                self.reads.complete(key);
                e.log_decision(self.name());
                self.fd_backoff();
                self.reads.retry.push(read);
            }
            other => {
                if key.purpose == Purpose::Spill {
                    match &other {
                        Err(error) => warn!(
                            %error,
                            piece = key.piece,
                            pass = ?key.pass,
                            offset = key.offset,
                            "reading spill for verification failed"
                        ),
                        Ok(_) => warn!(
                            piece = key.piece,
                            pass = ?key.pass,
                            offset = key.offset,
                            "short spill verification read"
                        ),
                    }
                }
                drop(permit);
                self.reads.complete(key);
                if let Err(error) = &other
                    && self.apply_storage_decision(error)
                {
                    // A partial check of an unavailable volume must never be checkpointed.
                    self.reads.states.remove(&key);
                    return;
                }
                drop(other);
                self.fail_check_read(key);
                self.pump_reads();
            }
        }
    }

    /// A range was hashed: queue the next one or apply the verdict once.
    pub(super) fn on_check_hashed(&mut self, key: ReadKey, result: CheckProgress) {
        let Some(flight) = self
            .reads
            .flights
            .get(&key)
            .filter(|f| matches!(f.stage, Stage::Hash))
        else {
            return;
        };
        let cancelled = flight.cancelled || !key.current_generation(self.reads.generation);
        self.reads.complete(key);
        if cancelled {
            drop(result);
        } else {
            match result {
                CheckProgress::Continue(state) => {
                    if self.prefetch_enabled(key) {
                        let next = state.read.key;
                        if let Some(flight) = self.reads.flights.get_mut(&next)
                            && matches!(flight.stage, Stage::Buffered(..))
                            && let Stage::Buffered(data, permit) =
                                std::mem::replace(&mut flight.stage, Stage::Hash)
                        {
                            self.submit_check_hash(state, data, permit);
                        } else {
                            self.reads.states.insert(next, state);
                        }
                    } else {
                        self.enqueue_check(state);
                    }
                }
                CheckProgress::Done(verdict, evidence) => match key.purpose {
                    Purpose::Initial => {
                        let ok = self.piece_verdict(key.piece, verdict);
                        self.on_checked(key.piece, ok);
                    }
                    Purpose::Spill => self.finish_spill(key.piece, verdict, evidence),
                },
                CheckProgress::Capture(digest) => {
                    // The worker has already released the last verification range. Keep
                    // the completed spill closed to writes until the evidence pass ends.
                    self.reads.ready.push_back(Ready::Spill(SpillStart {
                        key: ReadKey {
                            pass: Pass::Evidence,
                            offset: 0,
                            ..key
                        },
                        compare: Some(digest),
                    }));
                }
                CheckProgress::Unattributed => {
                    if key.pass == Pass::Evidence {
                        warn!(
                            piece = key.piece,
                            "spill evidence did not match verification"
                        );
                    }
                    self.fail_check_read(key);
                }
            }
        }
        self.pump_reads();
    }

    fn fail_check_read(&mut self, key: ReadKey) {
        self.reads.states.remove(&key);
        match key.purpose {
            Purpose::Initial => self.on_checked(key.piece, false),
            Purpose::Spill => {
                // A failed prefetch can return before the preceding hash callback.
                self.cancel_spill_read(key.piece);
                self.count_spill_readback(key.piece);
                if key.pass == Pass::Evidence {
                    self.hash_failures += 1;
                }
                self.reopen_spill(key.piece);
            }
        }
    }

    fn count_spill_readback(&mut self, piece: u32) {
        // Count one logical piece at the terminal outcome, including terminal read errors.
        self.spill_readback_bytes += u64::from(self.ctx.piece_len(piece));
    }

    fn reopen_spill(&mut self, piece: u32) {
        self.pieces.remove(&piece);
        self.leaves.remove(&piece);
        self.picker.on_hash_result(PieceIndex(piece), false);
        self.stream_piece_result(piece, false);
        self.wake_idle_peers(&[piece]);
    }

    fn finish_spill(
        &mut self,
        piece: u32,
        verdict: PieceVerdict,
        evidence: Option<FinishedEvidence>,
    ) {
        let Some(PieceState::Spill(spill)) = self.pieces.remove(&piece) else {
            return;
        };
        self.count_spill_readback(piece);
        self.leaves.remove(&piece);
        let ok = self.piece_verdict(piece, verdict);
        if self.state == TorrentState::Error {
            return;
        }
        if ok {
            if let Some(FinishedEvidence { digests, _permit }) = evidence {
                let guilty = self.smart.verified_digests(piece, digests);
                self.ban_digest_mismatches(piece, guilty);
            }
            self.piece_verified(piece);
        } else if let Some(FinishedEvidence { digests, _permit }) = evidence {
            let attempt = self.smart.failed(piece, spill.senders);
            let guilty = self.smart.failed_digests(piece, attempt, digests);
            self.ban_digest_mismatches(piece, guilty);
            self.on_hash_failed(piece, None);
        } else {
            self.on_hash_failed(piece, spill.sole_source);
        }
    }
}

#[cfg(test)]
mod tests;
