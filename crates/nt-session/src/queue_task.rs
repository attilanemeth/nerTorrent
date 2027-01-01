//! The session's queue task: the one owner of the activation policy ([`crate::queue`]), the
//! per-torrent queue settings and the seeding goals.
//!
//! Torrent actors stay independent of it. The task watches each torrent's published
//! queue stats, feeds the state and rates to the [`QueueManager`], and applies its
//! decisions with `Ctl::Queue` control messages (try-send: a full mailbox is retried at the
//! next step). Publications, requests and deadlines drive steps. The policy evaluates on scheduling
//! changes (a torrent added, its state changed, a queue move, a setting) and every 30 s.
//!
//! * A torrent added from a `.torrent` file starts *held back* (queued) and runs once the
//!   queue grants its slot, so a restored list of hundreds of torrents does not check or
//!   connect them all at once. A magnet starts running (it must fetch its metadata); the queue
//!   holds it back after the metadata arrived if it has no slot.
//! * The user's own pause is outside the queue: a user-paused torrent uses no slot and is
//!   never resumed by the queue (`TorrentStats::state == Paused`). When the user resumes an
//!   auto-managed torrent it rejoins the queue, so it may be held back (`queued`) again.
//! * A torrent that is not auto-managed runs in every state but paused and uses no slot.
//! * Seeding goals (share ratio, seeding time; the torrent's own, else the session's): when
//!   a seeding torrent reaches one, it is made not auto-managed and paused like a user
//!   pause (written to its resume record). A user resume waives the reached goal until a goal
//!   is changed.
//!
//! State is persisted in `queue.state` (see [`crate::queue_state`]); torrents that are not in
//! the session right now keep their last known entry.
//!
//! Not done: the "inactive torrent" exemption is the queue manager's own (a slow transfer
//! stops counting against its class limit after a grace period); an already started
//! initial check is never interrupted, even if the queue would now hold it back.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use nt_core::Id20;
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::task::JoinHandle;

mod actor_stats;
pub(crate) use actor_stats::ActorStats;
use actor_stats::{OBSERVE_INTERVAL, Observation, SeedRun};

use crate::queue::{
    QueueConfig, QueueManager, SeedAdmission, TorrentId as QId, TorrentInfo,
    TorrentState as QState, TorrentStats as QStats,
};
use crate::queue_state::{self, Saved};
use crate::stats::{TorrentState, TorrentStats};
use crate::torrent::{Ctl, TorrentMsg};
use crate::trackers::swarm::Source as SwarmSource;

/// Retry pending controls well inside the two-second incoming grant grace.
const CONTROL_RETRY: Duration = Duration::from_millis(250);
const INCOMING_RETRY: Duration = Duration::from_secs(1);
const PRESSURE_LOG_INTERVAL: Duration = Duration::from_secs(60);
/// Messages the task's channel holds before senders wait (or, for the synchronous senders,
/// hand the message to a short-lived task).
const CHANNEL_CAP: usize = 1024;
/// Messages applied per turn before the policy gets its step, so a flood of requests cannot
/// keep the task from scheduling.
const BATCH: usize = 128;
/// Time-only changes (seeded time) are written at most this often; everything else at once.
const WRITE_INTERVAL: Duration = Duration::from_secs(30);

/// Settings the session starts the task with.
#[derive(Debug, Clone)]
pub(crate) struct Settings {
    pub(crate) config: QueueConfig,
    pub(crate) share_ratio_limit: Option<f64>,
    pub(crate) seed_time_limit: Option<Duration>,
    pub(crate) state_dir: Option<PathBuf>,
}

/// Queue settings readable without asking the task.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct View {
    registered: bool,
    goal_paused: bool,
    pub(crate) position: Option<u32>,
    pub(crate) auto_managed: bool,
    pub(crate) share_ratio_limit: Option<f64>,
    pub(crate) seed_time_limit: Option<Duration>,
}

impl View {
    fn offline(saved: Saved) -> Self {
        Self {
            registered: false,
            goal_paused: saved.goal_paused,
            position: None,
            auto_managed: saved.auto_managed,
            share_ratio_limit: saved.ratio,
            seed_time_limit: saved.seed_time,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Move {
    Up,
    Down,
    Top,
    Bottom,
}

#[derive(Debug)]
pub(crate) enum Msg {
    ReserveRestoreOrder(Vec<Id20>, Arc<()>),
    ReleaseRestoreOrder(Arc<()>),
    Register {
        ih: Id20,
        tx: mpsc::Sender<TorrentMsg>,
        stats: watch::Receiver<Snap>,
        swarm: watch::Receiver<Option<SwarmSource>>,
    },
    Move(Id20, Move, oneshot::Sender<bool>),
    AutoManaged(Id20, bool, oneshot::Sender<bool>),
    ShareRatio(Id20, Option<f64>, oneshot::Sender<bool>),
    SeedTime(Id20, Option<Duration>, oneshot::Sender<bool>),
    /// Both thresholds of one torrent at once, so the policy never sees one of them changed
    /// and the other not yet.
    SeedingGoals(Id20, Option<f64>, Option<Duration>, oneshot::Sender<bool>),
    Forget(Id20),
    /// Write the final state and end the task.
    Close(oneshot::Sender<()>),
}

/// The newest of the settings that replace each other (latest wins, so a burst of calls
/// takes one slot and can neither fill the channel nor be applied out of order).
#[derive(Debug, Default)]
struct Slots {
    config: Option<QueueConfig>,
    goals: Option<(Option<f64>, Option<Duration>)>,
    /// `Register` and `Forget` in the order they were sent. They cannot share the bounded
    /// channel with a fallback: a message handed to a task that waits for room could be
    /// overtaken by a later one (a `Forget` of a torrent re-added right away would then
    /// remove the new registration). Bounded in practice by the number of add/remove calls
    /// the task has not yet applied, each a few dozen bytes. The task applies this lane
    /// before anything it takes from the channel.
    lifecycle: std::collections::VecDeque<Msg>,
}

/// Sender side of the task plus the read view of the handles. Cheap to clone.
///
/// The channel is bounded. Async callers (`request`, `flush`) wait for room, which is the
/// back-pressure on API calls; they are cancel-safe. Synchronous callers must neither block
/// nor drop a message: settings that replace each other and the wakeup go through
/// coalescing slots, the two that cannot be coalesced (`Register`, `Forget`: one per torrent)
/// go through an ordered lane of their own that takes no channel room.
#[derive(Debug, Clone)]
pub(crate) struct QueueHandle {
    tx: mpsc::Sender<Msg>,
    wake: Arc<Notify>,
    clock: watch::Receiver<Observation>,
    slots: Arc<Mutex<Slots>>,
    view: Arc<Mutex<HashMap<Id20, View>>>,
    join: Arc<Mutex<Option<JoinHandle<()>>>>,
    #[cfg(test)]
    steps: Arc<TestStepCounts>,
}

/// An order reservation has no actor, output claim, or admission slot.
/// Dropping the batch discards ranks of failed/cancelled preparations.
pub(crate) struct RestoreOrder {
    queue: QueueHandle,
    batch: Arc<()>,
}

impl Drop for RestoreOrder {
    fn drop(&mut self) {
        self.queue
            .lifecycle(Msg::ReleaseRestoreOrder(Arc::clone(&self.batch)));
    }
}

impl QueueHandle {
    pub(crate) fn reserve_restored_order(&self, hashes: &[Id20]) -> RestoreOrder {
        let batch = Arc::new(());
        self.lifecycle(Msg::ReserveRestoreOrder(
            hashes.to_vec(),
            Arc::clone(&batch),
        ));
        RestoreOrder {
            queue: self.clone(),
            batch,
        }
    }

    pub(crate) fn register(
        &self,
        ih: Id20,
        tx: mpsc::Sender<TorrentMsg>,
        stats: watch::Receiver<Snap>,
        swarm: watch::Receiver<Option<SwarmSource>>,
    ) {
        self.lifecycle(Msg::Register {
            ih,
            tx,
            stats,
            swarm,
        });
    }

    /// A torrent was removed for good: drop what the queue remembers about it.
    pub(crate) fn forget(&self, ih: Id20) {
        self.lifecycle(Msg::Forget(ih));
    }

    fn lifecycle(&self, msg: Msg) {
        self.slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .lifecycle
            .push_back(msg);
        self.wake.notify_one();
    }

    pub(crate) fn actor_stats(&self, stats: &TorrentStats) -> ActorStats {
        ActorStats::new(stats, self.clock.clone(), Arc::clone(&self.wake))
    }

    pub(crate) fn seed_seconds_at(&self, stats: &watch::Receiver<Snap>, now: Instant) -> u64 {
        let snap = *stats.borrow();
        snap.lifetime_seed_elapsed(self.clock.borrow().elapsed_at(now))
            .unwrap_or_default()
            .as_secs()
    }

    /// The new queue limits; replaces any not yet applied ones.
    pub(crate) fn set_config(&self, config: QueueConfig) {
        self.slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .config = Some(config);
        self.wake.notify_one();
    }

    /// The new session-wide goals; replace any not yet applied ones.
    pub(crate) fn set_global_goals(&self, ratio: Option<f64>, time: Option<Duration>) {
        self.slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .goals = Some((ratio, time));
        self.wake.notify_one();
    }

    pub(crate) fn view(&self, ih: &Id20) -> Option<View> {
        self.view_with_saved(ih).filter(|v| v.registered)
    }

    pub(crate) fn view_with_saved(&self, ih: &Id20) -> Option<View> {
        self.view
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(ih)
            .copied()
    }

    pub(crate) fn saved_goal_pause(&self, ih: &Id20) -> bool {
        self.view_with_saved(ih)
            .is_some_and(|view| !view.registered && view.goal_paused)
    }

    /// Sends a request and waits until the task applied it. `false`: the torrent is not in
    /// the session (any more).
    pub(crate) async fn request(&self, make: impl FnOnce(oneshot::Sender<bool>) -> Msg) -> bool {
        let (tx, rx) = oneshot::channel();
        self.tx.send(make(tx)).await.is_ok() && rx.await.unwrap_or(false)
    }

    /// Writes the final state and waits until the task has ended: no write is in flight and
    /// none can follow (session shutdown). Harmless to call twice.
    pub(crate) async fn close(&self) {
        // Taken first and aborted if this future is dropped (the caller's timeout), so a
        // timed-out close never leaves the task running to write later.
        let join = self
            .join
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let mut join = AbortOnDrop(join);
        let (tx, rx) = oneshot::channel();
        if self.tx.send(Msg::Close(tx)).await.is_ok() {
            let _ = rx.await;
        }
        if let Some(h) = join.0.as_mut() {
            let _ = h.await;
        }
        join.0 = None;
    }
}

/// Aborts the task it holds when dropped before it finished.
struct AbortOnDrop(Option<JoinHandle<()>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(h) = &self.0 {
            h.abort();
        }
    }
}

struct Entry {
    ih: Id20,
    tx: mpsc::Sender<TorrentMsg>,
    stats: watch::Receiver<Snap>,
    swarm: watch::Receiver<Option<SwarmSource>>,
    snap: Option<Snap>,
    auto_managed: bool,
    management_dirty: bool,
    ratio: Option<f64>,
    ratio_dirty: bool,
    seed_time: Option<Duration>,
    /// Seed time carried forward from earlier registrations.
    seeded: Duration,
    goal_paused: bool,
    goal_waived: bool,
    /// The paused state was seen after the goal paused the torrent (so a later resume is the
    /// user's).
    seen_paused: bool,
    /// The goal pause was decided but its message did not fit the mailbox yet.
    pause_pending: bool,
    /// The hold requested by the manager's last evaluation.
    desired_hold: bool,
    /// A hold or grant already in the actor's mailbox.
    hold_ack: Option<oneshot::Receiver<()>>,
    /// Reserves capacity while a grant is in flight, before the actor publishes it.
    hold_in_flight: Option<bool>,
    /// The acknowledgement of the goal pause (the actor answers once it applied it).
    pause_ack: Option<oneshot::Receiver<()>>,
    /// The saved position this torrent is ordered by until the user moves anything.
    restore_key: Option<(u32, u32)>,
}

struct Sampled {
    state_changed: bool,
    reentered: bool,
    settled_changed: bool,
    explicit_resume: bool,
}

impl Entry {
    /// Returns any update and whether the sender has closed.
    fn sample(&mut self) -> (Option<Sampled>, bool) {
        let closed = match self.stats.has_changed() {
            Ok(false) if self.snap.is_some() => return (None, false),
            Ok(_) => false,
            Err(_) => true,
        };
        let snap = {
            // has_changed reports closure even with an unseen final publication.
            let stats = self.stats.borrow_and_update();
            if self.snap.is_some() && !stats.has_changed() {
                return (None, closed);
            }
            *stats
        };
        let previous = self.snap.as_ref();
        self.ratio_dirty |= previous.is_none_or(|old| {
            !old.running_seed() && snap.running_seed() || old.ratio_inputs() != snap.ratio_inputs()
        });
        let state = queue_state_of(snap.state).0;
        let state_changed = previous.is_none_or(|old| queue_state_of(old.state).0 != state);
        let sampled = Sampled {
            state_changed,
            reentered: !state_changed
                && !snap.outside()
                && previous.is_some_and(|old| old.generation != snap.generation),
            settled_changed: previous.map_or(Duration::ZERO, |old| old.seed.settled)
                != snap.seed.settled,
            explicit_resume: snap.explicit_resume
                && previous.is_none_or(|old| !old.explicit_resume),
        };
        self.snap = Some(snap);
        (Some(sampled), closed)
    }

    fn rearm_goals(&mut self) {
        self.goal_waived = false;
        self.ratio_dirty = true;
    }

    fn set_auto_managed(&mut self, on: bool) -> bool {
        if self.auto_managed == on {
            return false;
        }
        self.auto_managed = on;
        self.management_dirty = true;
        true
    }

    fn hold_update(&self, force: bool) -> Option<Ctl> {
        let snap = self.snap.as_ref().filter(|s| {
            !s.outside()
                && (s.metadata_handoff
                    || s.queued != self.desired_hold
                    || (self.hold_in_flight.is_some() && self.hold_ack.is_none()))
        })?;
        Some(Ctl::Queue {
            held: self.desired_hold,
            generation: snap.generation,
            force: self.desired_hold && force,
        })
    }

    fn poll_pause_ack(&mut self) {
        if let Some(ack) = &mut self.pause_ack {
            match ack.try_recv() {
                Ok(()) => {
                    self.seen_paused = true;
                    self.pause_ack = None;
                }
                Err(oneshot::error::TryRecvError::Closed) => {
                    self.pause_ack = None;
                    self.pause_pending = self.goal_paused && !self.seen_paused;
                }
                Err(oneshot::error::TryRecvError::Empty) => {}
            }
        }
    }

    fn poll_hold_ack(&mut self) {
        if let Some(ack) = &mut self.hold_ack {
            match ack.try_recv() {
                Ok(()) => {
                    self.hold_ack = None;
                    self.hold_in_flight = None;
                }
                Err(oneshot::error::TryRecvError::Closed) => {
                    // A dropped reply is not proof that admitted writes drained.
                    // Retry the control and keep its reservation until acknowledged.
                    self.hold_ack = None;
                }
                Err(oneshot::error::TryRecvError::Empty) => {}
            }
        }
    }

    fn occupies_seed_slot(&self) -> bool {
        self.auto_managed
            && self.snap.is_some_and(|snap| {
                queue_state_of(snap.state).0 == QState::Seeding
                    && (!snap.queued || self.hold_in_flight.is_some())
            })
    }

    /// Records a goal pause or its subsequent user resume. The ack can prove the pause
    /// even if the watch coalesced it with the user's resume. On a new registration an
    /// explicit resume can supersede the restored pause before it is ever published.
    fn observe_goal_pause(&mut self, state: TorrentState, explicit_resume: bool) -> bool {
        if !self.goal_paused {
            return false;
        }
        if state == TorrentState::Paused {
            self.seen_paused = true;
            self.pause_pending = false;
        } else if self.seen_paused
            || (explicit_resume && self.pause_ack.is_none() && !self.pause_pending)
        {
            self.goal_paused = false;
            self.goal_waived = true;
            return true;
        }
        false
    }

    fn reached_ratio(&mut self, global: Option<f64>, snap: &Snap) -> bool {
        std::mem::take(&mut self.ratio_dirty)
            && self.ratio.or(global).is_some_and(|limit| {
                ratio(
                    snap.total_uploaded,
                    snap.total_downloaded,
                    snap.verified_bytes,
                ) >= limit
            })
    }

    fn time_goal(&self, global: Option<Duration>) -> Option<Duration> {
        self.seed_time
            .or(global)
            // The first whole elapsed second strictly greater than the limit.
            .and_then(|limit| limit.as_secs().checked_add(1))
            .map(Duration::from_secs)
    }

    fn elapsed(&self, seed_now: Duration) -> Duration {
        self.seeded.saturating_add(
            self.snap
                .map_or(Duration::ZERO, |s| s.seed.elapsed(seed_now)),
        )
    }

    fn saved(&self, position: Option<usize>, seed_now: Duration) -> Saved {
        Saved {
            position: position.and_then(|p| u32::try_from(p).ok()),
            auto_managed: self.auto_managed,
            ratio: self.ratio,
            seed_time: self.seed_time,
            seeded: self.elapsed(seed_now),
            goal_paused: self.goal_paused,
            goal_waived: self.goal_waived,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct RatioInputs {
    uploaded: u64,
    downloaded: u64,
    verified: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Snap {
    state: TorrentState,
    queued: bool,
    generation: u64,
    /// A magnet waiting to promote or close its metadata connections needs an explicit decision.
    metadata_handoff: bool,
    down_rate: u64,
    up_rate: u64,
    total_uploaded: u64,
    total_downloaded: u64,
    verified_bytes: u64,
    total: u64,
    complete: bool,
    durable: bool,
    incoming: bool,
    seed_admission: SeedAdmission,
    explicit_resume: bool,
    seed: SeedRun,
    /// Lifetime seed time carried into this actor from its resume record.
    seed_base: Option<Duration>,
}

impl From<&TorrentStats> for Snap {
    fn from(s: &TorrentStats) -> Self {
        Self {
            state: s.state,
            queued: s.queued,
            generation: 0,
            metadata_handoff: false,
            down_rate: s.download_rate,
            up_rate: s.upload_rate,
            total_uploaded: s.total_uploaded,
            total_downloaded: s.total_downloaded,
            verified_bytes: s.verified_bytes,
            total: s.total_bytes,
            complete: s.state != TorrentState::FetchingMetadata && s.pieces_remaining == 0,
            durable: s.is_durable_finished(),
            incoming: false,
            seed_admission: SeedAdmission::default(),
            explicit_resume: false,
            seed: SeedRun::default(),
            seed_base: None,
        }
    }
}

impl Snap {
    pub(crate) fn with_seed_admission(mut self, admission: SeedAdmission) -> Self {
        self.seed_admission = admission;
        self
    }

    /// The internal transfer hold differs from public `queued` for standby seeds.
    pub(crate) fn with_queue_hold(mut self, held: bool) -> Self {
        self.queued = held;
        self
    }

    pub(crate) fn with_generation(mut self, generation: u64) -> Self {
        self.generation = generation;
        self
    }

    pub(crate) fn with_metadata_handoff(mut self, pending: bool) -> Self {
        self.metadata_handoff = pending;
        self
    }

    pub(crate) fn with_seed_base(mut self, secs: u64) -> Self {
        self.seed_base = Some(Duration::from_secs(secs));
        self
    }

    fn lifetime_seed_elapsed(self, seed_now: Duration) -> Option<Duration> {
        self.seed_base
            .map(|base| base.saturating_add(self.seed.elapsed(seed_now)))
    }

    fn running_seed(&self) -> bool {
        self.seed.since.is_some()
    }

    fn ratio_inputs(&self) -> RatioInputs {
        RatioInputs {
            uploaded: self.total_uploaded,
            downloaded: self.total_downloaded,
            verified: self.verified_bytes,
        }
    }

    fn needs_wake(self, next: Self) -> bool {
        // Rate samples are consumed at the next policy evaluation.
        self.state != next.state
            || self.queued != next.queued
            || self.generation != next.generation
            || self.metadata_handoff != next.metadata_handoff
            || self.complete != next.complete
            || self.durable != next.durable
            || self.incoming != next.incoming
            || self.seed_admission != next.seed_admission
            || self.seed != next.seed
            || self.seed_base != next.seed_base
            || (next.running_seed() && self.ratio_inputs() != next.ratio_inputs())
    }

    fn outside(self) -> bool {
        matches!(self.state, TorrentState::Paused | TorrentState::Error)
    }

    fn queue_stats(self, seeded: Duration) -> QStats {
        QStats {
            down_rate: self.down_rate,
            up_rate: self.up_rate,
            swarm: None,
            total_uploaded: self.total_uploaded,
            total_size: self.total,
            seeding_time: seeded,
        }
    }
}

#[cfg(test)]
#[derive(Default, Debug, PartialEq, Eq)]
pub(crate) struct StepCounts {
    pub(crate) sampled: usize,
    pub(crate) set_state: usize,
    pub(crate) update_stats: usize,
    pub(crate) hold_attempts: usize,
    pub(crate) pause_attempts: usize,
    pub(crate) view_publications: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub(crate) enum StepCause {
    Command,
    Wake,
    Policy,
    Goal,
    Persistence,
    WriteComplete,
    ControlRetry,
    Incoming,
    Shutdown,
}

const STEP_CAUSES: usize = StepCause::Shutdown as usize + 1;

#[cfg(test)]
type TestStepCounts = [std::sync::atomic::AtomicU64; STEP_CAUSES];

#[derive(Clone, Copy)]
struct Deadline {
    at: Instant,
    cause: StepCause,
}

impl Deadline {
    fn include(&mut self, at: Option<Instant>, cause: StepCause) {
        if let Some(at) = at.filter(|&at| at < self.at) {
            *self = Self { at, cause };
        }
    }
}

struct RestoreRank {
    raw: u32,
    position: u32,
    saved_position: Option<u32>,
    registered: bool,
    batch: Arc<()>,
}

struct Task {
    mgr: QueueManager,
    entries: BTreeMap<u32, Entry>,
    /// Entries whose reported hold differs from policy, retried without a watch change.
    pending_holds: BTreeSet<u32>,
    by_hash: HashMap<Id20, u32>,
    next_id: u32,
    /// Stable initial-check IDs, allocated in library order before binding.
    /// Entries are absent from the policy until their actors actually register.
    restore_order: HashMap<Id20, RestoreRank>,
    /// Last known state of every torrent seen, in the session or not.
    saved: HashMap<Id20, Saved>,
    global_ratio: Option<f64>,
    global_time: Option<Duration>,
    dir: Option<PathBuf>,
    view: Arc<Mutex<HashMap<Id20, View>>>,
    slots: Arc<Mutex<Slots>>,
    view_dirty: bool,
    /// A torrent stopped: the saved positions of the others are kept as they were, so they
    /// stay comparable with the stopped ones' (positions compact when one leaves the queue).
    frozen: bool,
    clock: watch::Sender<Observation>,
    persist_dirty: bool,
    persist_urgent: bool,
    last_write: Instant,
    write: Option<JoinHandle<()>>,
    replies: Vec<(oneshot::Sender<bool>, bool)>,
    /// A `Close` was received: write the final state and end.
    closing: bool,
    last_pressure_log: Option<Instant>,
    #[cfg(test)]
    counts: StepCounts,
    #[cfg(test)]
    steps: Arc<TestStepCounts>,
}

/// Loads the saved state and starts the task.
pub(crate) async fn spawn(settings: Settings) -> QueueHandle {
    let saved = match settings.state_dir.clone() {
        Some(dir) => tokio::task::spawn_blocking(move || queue_state::load(&dir))
            .await
            .unwrap_or_default(),
        None => HashMap::new(),
    };
    let (tx, rx) = mpsc::channel(CHANNEL_CAP);
    let wake = Arc::new(Notify::new());
    let view = Arc::new(Mutex::new(
        saved
            .iter()
            .map(|(&ih, &record)| (ih, View::offline(record)))
            .collect(),
    ));
    let slots = Arc::new(Mutex::new(Slots::default()));
    let task = Task::new(settings, saved, Arc::clone(&view), Arc::clone(&slots));
    let clock = task.clock.subscribe();
    #[cfg(test)]
    let steps = Arc::clone(&task.steps);
    let join = tokio::spawn(task.run(rx, Arc::clone(&wake)));
    QueueHandle {
        join: Arc::new(Mutex::new(Some(join))),
        tx,
        wake,
        clock,
        slots,
        view,
        #[cfg(test)]
        steps,
    }
}

impl Task {
    fn new(
        settings: Settings,
        saved: HashMap<Id20, Saved>,
        view: Arc<Mutex<HashMap<Id20, View>>>,
        slots: Arc<Mutex<Slots>>,
    ) -> Self {
        let now = tokio::time::Instant::now().into_std();
        Self {
            mgr: QueueManager::new(settings.config),
            entries: BTreeMap::new(),
            pending_holds: BTreeSet::new(),
            by_hash: HashMap::new(),
            next_id: 0,
            restore_order: HashMap::new(),
            saved,
            global_ratio: settings.share_ratio_limit,
            global_time: settings.seed_time_limit,
            dir: settings.state_dir,
            view,
            slots,
            view_dirty: false,
            frozen: false,
            clock: watch::Sender::new(Observation::new(now)),
            persist_dirty: false,
            persist_urgent: false,
            last_write: now,
            write: None,
            replies: Vec::new(),
            closing: false,
            last_pressure_log: None,
            #[cfg(test)]
            counts: StepCounts::default(),
            #[cfg(test)]
            steps: Arc::default(),
        }
    }
}

fn queue_state_of(state: TorrentState) -> (QState, bool) {
    match state {
        // Fetching metadata is a download that must not wait for a slot.
        TorrentState::FetchingMetadata => (QState::Downloading, true),
        TorrentState::Checking => (QState::Checking, false),
        TorrentState::Downloading => (QState::Downloading, false),
        // Finished (wanted pieces done, some files skipped) uploads like a seed.
        TorrentState::Seeding | TorrentState::Finished => (QState::Seeding, false),
        TorrentState::Paused | TorrentState::Error => (QState::Paused, false),
    }
}

/// Share ratio: uploaded over downloaded, or over the complete size for a torrent that was
/// found complete (nothing downloaded), like libtorrent.
fn ratio(uploaded: u64, downloaded: u64, verified: u64) -> f64 {
    uploaded as f64 / downloaded.max(verified).max(1) as f64
}

impl Task {
    async fn run(mut self, mut rx: mpsc::Receiver<Msg>, wake: Arc<Notify>) {
        let started = self.clock.borrow().at;
        let mut observation_due = started + OBSERVE_INTERVAL;
        let mut deadline = Deadline {
            at: started,
            cause: StepCause::Policy,
        };
        let sleep = tokio::time::sleep_until(deadline.at.into());
        tokio::pin!(sleep);
        let mut totals = [0u64; STEP_CAUSES];
        let mut flushes = Vec::new();
        loop {
            let at = deadline.at.min(observation_due).into();
            if sleep.deadline() != at {
                sleep.as_mut().reset(at);
            }
            let mut command = None;
            let cause = tokio::select! {
                msg = rx.recv() => {
                    if let Some(msg) = msg {
                        command = Some(msg);
                        StepCause::Command
                    } else {
                        self.closing = true;
                        StepCause::Shutdown
                    }
                }
                () = wake.notified() => StepCause::Wake,
                _ = &mut sleep => {
                    if tokio::time::Instant::now().into_std() < deadline.at {
                        // The clock observation is constant work, even with thousands of seeds.
                        observation_due = self.observe_clock().0 + OBSERVE_INTERVAL;
                        continue;
                    }
                    deadline.cause
                }
                () = async {
                    if let Some(write) = &mut self.write {
                        let _ = write.await;
                    }
                }, if self.write.is_some() => {
                    self.write = None;
                    StepCause::WriteComplete
                }
            };
            let (now, seed_now) = self.observe_clock();
            observation_due = now + OBSERVE_INTERVAL;
            if let Some(msg) = command {
                self.take_lifecycle();
                self.on_msg(msg, &mut flushes);
                self.drain_batch(&mut rx, &mut flushes);
            }
            deadline = self.step_at(now, seed_now);
            let cause = if self.closing {
                StepCause::Shutdown
            } else {
                cause
            };
            totals[cause as usize] += 1;
            #[cfg(test)]
            self.steps[cause as usize].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            for (reply, ok) in self.replies.drain(..) {
                let _ = reply.send(ok);
            }
            if self.closing {
                self.write_now(seed_now).await;
                for reply in flushes.drain(..) {
                    let _ = reply.send(());
                }
                // The final state is written and no write is in flight: end here, so nothing
                // can touch the state file after the closer saw this reply.
                break;
            }
        }
        let elapsed = tokio::time::Instant::now()
            .into_std()
            .duration_since(started);
        let total: u64 = totals.iter().sum();
        tracing::trace!(
            steps = total,
            steps_per_second = total as f64 / elapsed.as_secs_f64().max(f64::EPSILON),
            command = totals[StepCause::Command as usize],
            wake = totals[StepCause::Wake as usize],
            policy = totals[StepCause::Policy as usize],
            goal = totals[StepCause::Goal as usize],
            persistence = totals[StepCause::Persistence as usize],
            write_complete = totals[StepCause::WriteComplete as usize],
            control_retry = totals[StepCause::ControlRetry as usize],
            incoming = totals[StepCause::Incoming as usize],
            shutdown = totals[StepCause::Shutdown as usize],
            "queue step totals"
        );
    }

    fn observe_clock(&self) -> (Instant, Duration) {
        let mut observed = None;
        self.clock.send_modify(|clock| {
            let now = tokio::time::Instant::now().into_std();
            observed = Some((now, clock.observe(now)));
        });
        observed.expect("the clock is observed synchronously")
    }

    /// Applies what is already waiting, at most [`BATCH`] messages in all (the one received
    /// by the caller counts as the first): the rest waits for the next turn, after a step.
    /// Returns how many were applied here.
    fn drain_batch(
        &mut self,
        rx: &mut mpsc::Receiver<Msg>,
        flushes: &mut Vec<oneshot::Sender<()>>,
    ) -> usize {
        let mut n = 0;
        while n + 1 < BATCH {
            let Ok(msg) = rx.try_recv() else { break };
            self.on_msg(msg, flushes);
            n += 1;
        }
        n
    }

    /// Applies the registrations and removals the handle queued, in order.
    fn take_lifecycle(&mut self) {
        let lane = std::mem::take(
            &mut self
                .slots
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .lifecycle,
        );
        for msg in lane {
            self.on_msg(msg, &mut Vec::new());
        }
    }

    /// The settings the handle left in the coalescing slots.
    fn take_slots(&mut self) {
        self.take_lifecycle();
        let (config, goals) = {
            let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
            (slots.config.take(), slots.goals.take())
        };
        if let Some(config) = config {
            self.mgr.set_config(config);
        }
        if let Some((ratio, time)) = goals {
            self.global_ratio = ratio.filter(|r| !r.is_nan()).map(|r| r.max(0.0));
            self.global_time = time;
            for e in self.entries.values_mut() {
                self.persist_dirty |= e.goal_waived;
                self.persist_urgent |= e.goal_waived;
                e.rearm_goals();
            }
        }
    }

    fn on_msg(&mut self, msg: Msg, flushes: &mut Vec<oneshot::Sender<()>>) {
        match msg {
            Msg::ReserveRestoreOrder(hashes, batch) => {
                let unsaved_position = self
                    .saved
                    .values()
                    .filter_map(|saved| saved.position)
                    .max()
                    .map_or(0, |position| position.saturating_add(1));
                for ih in hashes {
                    if self.by_hash.contains_key(&ih) || self.restore_order.contains_key(&ih) {
                        continue;
                    }
                    self.restore_order.insert(
                        ih,
                        RestoreRank {
                            raw: self.next_id,
                            saved_position: self.saved.get(&ih).and_then(|saved| saved.position),
                            position: self
                                .saved
                                .get(&ih)
                                .and_then(|saved| saved.position)
                                .unwrap_or_else(|| unsaved_position.saturating_add(self.next_id)),
                            registered: false,
                            batch: Arc::clone(&batch),
                        },
                    );
                    self.next_id += 1;
                }
            }
            Msg::ReleaseRestoreOrder(batch) => {
                let before = self.restore_order.len();
                self.restore_order
                    .retain(|_, rank| !Arc::ptr_eq(&rank.batch, &batch));
                // Compact persisted positions only after the whole batch has
                // settled; an intermediate crash must retain earlier ranks.
                if self.restore_order.len() != before {
                    self.persist_dirty = true;
                    self.persist_urgent = true;
                }
            }
            Msg::Register {
                ih,
                tx,
                stats,
                swarm,
            } => self.register(ih, tx, stats, swarm),
            Msg::Move(ih, mv, reply) => {
                let ok = self.with_entry(ih, |t, id, e| {
                    t.view_dirty |= match mv {
                        Move::Up => t.mgr.move_up(id),
                        Move::Down => t.mgr.move_down(id),
                        Move::Top => t.mgr.move_top(id),
                        Move::Bottom => t.mgr.move_bottom(id),
                    };
                    // The user's order is the order now; saved positions no longer apply.
                    t.frozen = false;
                    t.restore_order.clear();
                    e.restore_key = None;
                    for other in t.entries.values_mut() {
                        other.restore_key = None;
                    }
                });
                self.replies.push((reply, ok));
            }
            Msg::AutoManaged(ih, on, reply) => {
                let ok = self.with_entry(ih, |t, _, e| t.view_dirty |= e.set_auto_managed(on));
                self.replies.push((reply, ok));
            }
            Msg::ShareRatio(ih, limit, reply) => {
                let limit = limit.filter(|r| !r.is_nan()).map(|r| r.max(0.0));
                let ok = self.with_entry(ih, |t, _, e| {
                    t.view_dirty |= e.ratio != limit;
                    e.ratio = limit;
                    e.rearm_goals();
                });
                self.replies.push((reply, ok));
            }
            Msg::SeedTime(ih, limit, reply) => {
                let ok = self.with_entry(ih, |t, _, e| {
                    t.view_dirty |= e.seed_time != limit;
                    e.seed_time = limit;
                    e.rearm_goals();
                });
                self.replies.push((reply, ok));
            }
            Msg::SeedingGoals(ih, ratio, time, reply) => {
                let ratio = ratio.filter(|r| !r.is_nan()).map(|r| r.max(0.0));
                let ok = self.with_entry(ih, |t, _, e| {
                    t.view_dirty |= e.ratio != ratio || e.seed_time != time;
                    e.ratio = ratio;
                    e.seed_time = time;
                    e.rearm_goals();
                });
                self.replies.push((reply, ok));
            }
            Msg::Forget(ih) => {
                // The entry (if the actor's death was not reaped yet) and the record go in
                // one operation: the next step must not write the record back.
                if let Some(&raw) = self.by_hash.get(&ih) {
                    self.retire(&[raw], false);
                }
                self.saved.remove(&ih);
                self.restore_order.remove(&ih);
                self.view
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&ih);
                self.persist_dirty = true;
                self.persist_urgent = true;
            }
            Msg::Close(reply) => {
                self.closing = true;
                flushes.push(reply);
            }
        }
    }

    /// Runs `f` on a live torrent and marks the state file dirty. `false` if unknown.
    fn with_entry(&mut self, ih: Id20, f: impl FnOnce(&mut Self, QId, &mut Entry)) -> bool {
        let Some(&raw) = self.by_hash.get(&ih) else {
            return false;
        };
        let Some(mut entry) = self.entries.remove(&raw) else {
            return false;
        };
        f(self, QId(raw), &mut entry);
        self.entries.insert(raw, entry);
        self.persist_dirty = true;
        self.persist_urgent = true;
        true
    }

    fn register(
        &mut self,
        ih: Id20,
        tx: mpsc::Sender<TorrentMsg>,
        stats: watch::Receiver<Snap>,
        swarm: watch::Receiver<Option<SwarmSource>>,
    ) {
        if let Some(&old) = self.by_hash.get(&ih) {
            // The session never has two live torrents of one hash, so a registration for a
            // known hash is either a repeat of the same one or the successor of one whose
            // actor is gone (or going) but not yet reaped: the old registration retires, its
            // record stays for the new one to inherit.
            if let Some(e) = self.entries.get_mut(&old) {
                if e.tx.same_channel(&tx) {
                    return;
                }
                e.poll_pause_ack();
                let (sampled, _) = e.sample();
                if let Some(snap) = e.snap {
                    e.observe_goal_pause(snap.state, sampled.is_some_and(|s| s.explicit_resume));
                }
            }
            self.retire(&[old], true);
        }
        let saved = self.saved.get(&ih).copied().unwrap_or_default();
        let (state, forced) = queue_state_of(stats.borrow().state);
        let reserved = self
            .restore_order
            .get_mut(&ih)
            .filter(|rank| !rank.registered)
            .map(|rank| {
                rank.registered = true;
                (rank.raw, rank.position)
            });
        let raw = reserved.as_ref().map_or_else(
            || {
                let raw = self.next_id;
                self.next_id += 1;
                raw
            },
            |(raw, _)| *raw,
        );
        let id = QId(raw);
        let info = TorrentInfo {
            state,
            auto_managed: saved.auto_managed && !forced,
        };
        let restore_key = if let Some((_, position)) = reserved {
            self.mgr.add_restored(id, info);
            // Saved user positions precede entries without a queue record;
            // ties and missing positions retain library order.
            Some((position, raw))
        } else {
            self.mgr.add(id, info);
            saved.position.map(|position| (position, raw))
        };
        self.entries.insert(
            raw,
            Entry {
                ih,
                tx,
                stats,
                swarm,
                snap: None,
                auto_managed: saved.auto_managed,
                management_dirty: false,
                ratio: saved.ratio,
                ratio_dirty: true,
                seed_time: saved.seed_time,
                seeded: saved.seeded,
                goal_paused: saved.goal_paused,
                goal_waived: saved.goal_waived,
                seen_paused: false,
                pause_pending: false,
                desired_hold: true,
                hold_ack: None,
                hold_in_flight: None,
                pause_ack: None,
                restore_key,
            },
        );
        self.by_hash.insert(ih, raw);
        self.frozen = false;
        if let Some(key) = restore_key
            && self.mgr.position(id).is_some()
        {
            // Before the first torrent that is still ordered by a later saved position.
            let order = self.mgr.download_order();
            let target = order
                .iter()
                .filter(|&&o| o != id)
                .position(|o| {
                    self.entries
                        .get(&o.0)
                        .and_then(|e| e.restore_key)
                        .is_some_and(|k| k > key)
                })
                .unwrap_or(order.len());
            self.mgr.move_to(id, target);
        }
        self.view_dirty = true;
        self.persist_dirty = true;
        self.persist_urgent = true;
    }

    /// Removes registrations. The positions of all entries are saved first (removing one shifts
    /// the others; once frozen, the positions saved then are kept, or torrents that stop over
    /// several steps would save shifted, colliding positions). With `keep_record` the removed
    /// entries' own records stay in `saved` for a restart or a successor, else they go.
    fn retire(&mut self, raws: &[u32], keep_record: bool) {
        if raws.is_empty() {
            return;
        }
        let seed_now = self.clock.borrow().elapsed;
        for (&raw, e) in &self.entries {
            let mut saved = e.saved(self.mgr.position(QId(raw)), seed_now);
            if saved.position.is_some()
                && let Some(rank) = self.restore_order.get(&e.ih)
            {
                saved.position = rank.saved_position;
            } else if self.frozen
                && let Some(old) = self.saved.get(&e.ih).and_then(|s| s.position)
            {
                saved.position = Some(old);
            }
            self.saved.insert(e.ih, saved);
        }
        self.frozen = true;
        for &raw in raws {
            if let Some(e) = self.entries.remove(&raw) {
                self.pending_holds.remove(&raw);
                if self.by_hash.get(&e.ih) == Some(&raw) {
                    self.by_hash.remove(&e.ih);
                }
                self.mgr.remove(QId(raw));
                let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
                if keep_record {
                    view.insert(e.ih, View::offline(self.saved[&e.ih]));
                } else {
                    self.saved.remove(&e.ih);
                    view.remove(&e.ih);
                }
                self.persist_dirty = true;
                self.persist_urgent = true;
                self.view_dirty = true;
            }
        }
    }

    #[cfg(test)]
    fn step(&mut self) {
        let (now, seed_now) = self.observe_clock();
        self.step_at(now, seed_now);
    }

    fn step_at(&mut self, now: Instant, seed_now: Duration) -> Deadline {
        #[cfg(test)]
        {
            self.counts = StepCounts::default();
        }
        self.take_slots();
        let mut dead = Vec::new();
        let mut goal = None;
        let mut running = false;
        let mut incoming = false;
        let mut pending_pause = false;
        // An ack can arrive before sampling a publication that reports the applied hold.
        for raw in &self.pending_holds {
            if let Some(e) = self.entries.get_mut(raw) {
                e.poll_hold_ack();
            }
        }
        for (&raw, e) in &mut self.entries {
            // The actor publishes the pause before replying. Poll the ack first so the
            // state read below cannot mistake a pre-pause publication for a user resume.
            e.poll_pause_ack();
            let (sampled, closed) = e.sample();
            #[cfg(test)]
            {
                self.counts.sampled += usize::from(sampled.is_some());
            }
            let Some(snap) = e.snap else { continue };
            self.persist_dirty |= sampled.as_ref().is_some_and(|s| s.settled_changed);
            if e.observe_goal_pause(
                snap.state,
                sampled.as_ref().is_some_and(|s| s.explicit_resume),
            ) {
                self.persist_dirty = true;
                self.persist_urgent = true;
            }
            if closed {
                dead.push(raw);
                continue;
            }

            let id = QId(raw);
            incoming |= snap.incoming;
            if let Some(update) = &sampled {
                if update.state_changed || update.reentered {
                    let (state, _) = queue_state_of(snap.state);
                    let position = (!self.view_dirty).then(|| self.mgr.position(id));
                    #[cfg(test)]
                    {
                        self.counts.set_state += 1;
                    }
                    if update.reentered {
                        // The watch coalesced a pause and resume. Reset the activity grace
                        // period without moving the torrent in the download order.
                        self.mgr.set_state(id, QState::Paused);
                    }
                    if self.mgr.set_state(id, state)
                        && let Some(position) = position
                    {
                        self.view_dirty |= self.mgr.position(id) != position;
                    }
                }
                #[cfg(test)]
                {
                    self.counts.update_stats += 1;
                }
                self.mgr
                    .update_stats(id, snap.queue_stats(e.elapsed(seed_now)));
                self.mgr.update_seed_admission(id, snap.seed_admission, now);
                self.mgr.set_seed_admitted(id, !snap.queued, now);
                if e.hold_update(self.mgr.force_seed_hold(id)).is_some() {
                    self.pending_holds.insert(raw);
                }
            }
            if sampled.is_some() || e.management_dirty {
                let (_, forced) = queue_state_of(snap.state);
                self.mgr.set_auto_managed(id, e.auto_managed && !forced);
                e.management_dirty = false;
            }

            if snap.running_seed() {
                running = true;
                if !self.closing && !e.goal_waived && !e.pause_pending && e.pause_ack.is_none() {
                    let reason = if e.reached_ratio(self.global_ratio, &snap) {
                        Some("share ratio")
                    } else if let Some(target) = e.time_goal(self.global_time) {
                        // The lifetime total (also sampled by RPC) uses the resume baseline.
                        // The independently checkpointed queue total still governs ranking.
                        let elapsed = snap
                            .lifetime_seed_elapsed(seed_now)
                            .unwrap_or_else(|| e.elapsed(seed_now));
                        if elapsed >= target {
                            Some("seeding time")
                        } else {
                            if let Some(at) = now.checked_add(target - elapsed) {
                                goal = Some(goal.map_or(at, |earliest: Instant| earliest.min(at)));
                            }
                            None
                        }
                    } else {
                        None
                    };
                    if let Some(reason) = reason {
                        tracing::info!(info_hash = %e.ih, reason, "seeding goal reached; pausing");
                        self.view_dirty |= e.set_auto_managed(false);
                        e.goal_paused = true;
                        e.seen_paused = false;
                        e.pause_pending = true;
                        self.persist_dirty = true;
                        self.persist_urgent = true;
                    }
                }
            }
            if e.pause_pending {
                #[cfg(test)]
                {
                    self.counts.pause_attempts += 1;
                }
                if let Ok(permit) = e.tx.try_reserve() {
                    let (reply, ack) = oneshot::channel();
                    permit.send(TorrentMsg::Control(Ctl::PauseForSeedingGoal, reply));
                    e.pause_pending = false;
                    e.pause_ack = Some(ack);
                }
            }
            pending_pause |= e.pause_pending || e.pause_ack.is_some();
        }
        self.retire(&dead, true);
        if self
            .mgr
            .next_evaluation()
            .is_none_or(|deadline| now >= deadline)
        {
            for (&raw, e) in &self.entries {
                if let Some(snap) = e.snap
                    && matches!(snap.state, TorrentState::Seeding | TorrentState::Finished)
                {
                    let counts = e
                        .swarm
                        .borrow()
                        .as_ref()
                        .and_then(|source| source.counts_at(now));
                    self.mgr
                        .refresh_seed_inputs(QId(raw), e.elapsed(seed_now), counts);
                }
            }
            for change in self.mgr.evaluate(now) {
                if let Some(e) = self.entries.get_mut(&change.id.0) {
                    e.desired_hold = !change.active;
                    if e.hold_update(false).is_some() {
                        self.pending_holds.insert(change.id.0);
                    }
                }
            }
            self.log_seed_pressure(now);
        }
        self.apply_holds();
        if self.view_dirty {
            self.publish_view();
        }
        if !self.closing {
            self.persist(now, seed_now, running);
        }
        let mut deadline = Deadline {
            at: self.mgr.next_evaluation().unwrap_or(now),
            cause: StepCause::Policy,
        };
        deadline.include(goal, StepCause::Goal);
        deadline.include(self.persist_deadline(now, running), StepCause::Persistence);
        if pending_pause || !self.pending_holds.is_empty() {
            deadline.include(now.checked_add(CONTROL_RETRY), StepCause::ControlRetry);
        }
        if incoming {
            deadline.include(now.checked_add(INCOMING_RETRY), StepCause::Incoming);
        }
        deadline
    }

    /// Applies holds first. A demotion keeps its slot until the actor acknowledges
    /// draining uploads; unrelated downloads, checks and free slots proceed.
    fn apply_holds(&mut self) {
        let capacity = self.mgr.seed_capacity();
        let mut occupied = self
            .entries
            .values()
            .filter(|e| e.occupies_seed_slot())
            .count();
        let mut pending: Vec<_> = self.pending_holds.iter().copied().collect();
        pending.sort_by_key(|raw| {
            let Some(e) = self.entries.get(raw) else {
                return (0, 0);
            };
            if e.desired_hold {
                (0, 0)
            } else if e.auto_managed
                && e.snap
                    .is_some_and(|snap| queue_state_of(snap.state).0 == QState::Seeding)
            {
                (
                    2,
                    self.mgr
                        .seed_grant_order()
                        .iter()
                        .position(|id| id.0 == *raw)
                        .unwrap_or(usize::MAX),
                )
            } else {
                (1, 0)
            }
        });
        for raw in pending {
            if !self.apply_hold(raw, capacity, &mut occupied) {
                self.pending_holds.remove(&raw);
            }
        }
    }

    fn apply_hold(&mut self, raw: u32, capacity: usize, occupied: &mut usize) -> bool {
        let force = self.mgr.force_seed_hold(QId(raw));
        let Some(e) = self.entries.get_mut(&raw) else {
            return false;
        };
        if e.hold_ack.is_some() {
            return true;
        }
        if e.hold_in_flight == Some(false) && e.snap.is_some_and(|snap| !snap.queued) {
            // An applied grant needs no drain barrier. Its publication proves
            // admission even if the acknowledgement sender was dropped.
            e.hold_in_flight = None;
        }
        let Some(control) = e.hold_update(force) else {
            return false;
        };
        let reserves_seed_slot = !e.desired_hold
            && e.auto_managed
            && e.snap
                .is_some_and(|snap| queue_state_of(snap.state).0 == QState::Seeding)
            && !e.occupies_seed_slot();
        if reserves_seed_slot && *occupied >= capacity {
            return true;
        }
        #[cfg(test)]
        {
            self.counts.hold_attempts += 1;
        }
        if let Ok(permit) = e.tx.try_reserve() {
            let (reply, ack) = oneshot::channel();
            permit.send(TorrentMsg::Control(control, reply));
            e.hold_ack = Some(ack);
            e.hold_in_flight = Some(e.desired_hold);
            *occupied += usize::from(reserves_seed_slot);
        }
        true
    }

    fn seed_pressure(&self, now: Instant) -> crate::queue::SeedPressure {
        let mut pressure = self.mgr.seed_pressure(now);
        pressure.protected_transfers = 0;
        pressure.pending_requests = 0;
        for (&raw, e) in &self.entries {
            let Some(snap) = e
                .snap
                .filter(|snap| e.auto_managed && queue_state_of(snap.state).0 == QState::Seeding)
            else {
                continue;
            };
            let retiring =
                e.occupies_seed_slot() && (e.desired_hold || e.hold_in_flight == Some(true));
            let protected = retiring || self.mgr.seed_is_protected(QId(raw), now);
            pressure.protected_transfers += usize::from(protected);
            pressure.pending_requests += usize::from(
                !protected
                    && snap.queued
                    && (snap.seed_admission.incoming || snap.seed_admission.interested),
            );
        }
        pressure.estimated_needed = pressure
            .protected_transfers
            .saturating_add(pressure.pending_requests);
        pressure.additional_slots_needed = pressure
            .estimated_needed
            .saturating_sub(self.mgr.seed_capacity());
        pressure
    }

    fn log_seed_pressure(&mut self, now: Instant) {
        if self
            .last_pressure_log
            .is_some_and(|last| now.saturating_duration_since(last) < PRESSURE_LOG_INTERVAL)
        {
            return;
        }
        let pressure = self.seed_pressure(now);
        if pressure.pending_requests == 0 || pressure.additional_slots_needed == 0 {
            return;
        }
        self.last_pressure_log = Some(now);
        tracing::warn!(
            configured_seed_slots = pressure.configured_slots,
            effective_seed_capacity = self.mgr.seed_capacity(),
            eligible_seeds = pressure.eligible_seeds,
            protected_seed_transfers = pressure.protected_transfers,
            pending_seed_requests = pressure.pending_requests,
            estimated_needed = pressure.estimated_needed,
            additional_slots_needed = pressure.additional_slots_needed,
            "seed transfer capacity exhausted; incoming peers are waiting"
        );
    }

    fn publish_view(&mut self) {
        #[cfg(test)]
        {
            self.counts.view_publications += 1;
        }
        self.view_dirty = false;
        let mut view = self.view.lock().unwrap_or_else(PoisonError::into_inner);
        // Retired entries keep their settings here until `Forget`, without a live position.
        for (&raw, e) in &self.entries {
            view.insert(
                e.ih,
                View {
                    registered: true,
                    goal_paused: e.goal_paused,
                    position: self
                        .mgr
                        .position(QId(raw))
                        .and_then(|p| u32::try_from(p).ok()),
                    auto_managed: e.auto_managed,
                    share_ratio_limit: e.ratio,
                    seed_time_limit: e.seed_time,
                },
            );
        }
    }

    /// The text of the state file for the torrents known now.
    fn snapshot(&mut self, seed_now: Duration) -> String {
        for (&raw, e) in &self.entries {
            let position = self.mgr.position(QId(raw));
            let mut saved = e.saved(position, seed_now);
            if saved.position.is_some()
                && let Some(rank) = self.restore_order.get(&e.ih)
            {
                saved.position = rank.saved_position;
            } else if self.frozen
                && let Some(old) = self.saved.get(&e.ih).and_then(|s| s.position)
            {
                saved.position = Some(old);
            }
            self.saved.insert(e.ih, saved);
        }
        queue_state::encode(&self.saved)
    }

    fn persist_deadline(&self, now: Instant, running: bool) -> Option<Instant> {
        if self.dir.is_none() || self.write.is_some() || !(self.persist_dirty || running) {
            return None;
        }
        if self.persist_urgent {
            Some(now)
        } else {
            self.last_write.checked_add(WRITE_INTERVAL)
        }
    }

    fn persist(&mut self, now: Instant, seed_now: Duration, running: bool) {
        if self
            .persist_deadline(now, running)
            .is_none_or(|at| at > now)
        {
            return;
        }
        let Some(dir) = self.dir.clone() else {
            return;
        };
        let text = self.snapshot(seed_now);
        self.persist_dirty = false;
        self.persist_urgent = false;
        self.last_write = now;
        self.write = Some(tokio::task::spawn_blocking(move || {
            if let Err(e) = queue_state::save(&dir, &text) {
                tracing::warn!(error = %e, "could not write the queue state");
            }
        }));
    }

    /// Writes the file now (after any write in flight), whether or not it changed.
    async fn write_now(&mut self, seed_now: Duration) {
        if let Some(w) = self.write.take() {
            let _ = w.await;
        }
        let Some(dir) = self.dir.clone() else {
            return;
        };
        let text = self.snapshot(seed_now);
        let _ = tokio::task::spawn_blocking(move || {
            if let Err(e) = queue_state::save(&dir, &text) {
                tracing::warn!(error = %e, "could not write the queue state");
            }
        })
        .await;
    }
}

/// In-memory fixture for measuring the real queue step between policy evaluations.
#[doc(hidden)]
pub struct QueueStepBench {
    task: Task,
    stats: Vec<watch::Sender<Snap>>,
    _mailboxes: Vec<mpsc::Receiver<TorrentMsg>>,
    now: Instant,
}

impl std::fmt::Debug for QueueStepBench {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueueStepBench")
            .field("torrents", &self.stats.len())
            .finish_non_exhaustive()
    }
}

impl QueueStepBench {
    pub fn new(torrents: u32) -> Self {
        let mut task = Task::new(
            Settings {
                config: QueueConfig::unlimited(),
                share_ratio_limit: None,
                seed_time_limit: None,
                state_dir: None,
            },
            HashMap::new(),
            Arc::default(),
            Arc::default(),
        );
        let mut stats = Vec::new();
        let mut mailboxes = Vec::new();
        for n in 0..torrents {
            let mut ih = [0; 20];
            ih[..4].copy_from_slice(&n.to_le_bytes());
            let (tx, rx) = mpsc::channel(1);
            let (stx, srx) = watch::channel(Snap {
                seed: SeedRun {
                    since: Some(Duration::ZERO),
                    ..SeedRun::default()
                },
                ..Snap::from(&TorrentStats::new(TorrentState::Seeding, 64, 1 << 24))
            });
            task.register(Id20(ih), tx, srx, watch::channel(None).1);
            stats.push(stx);
            mailboxes.push(rx);
        }
        let now = task.clock.borrow().at;
        task.step_at(now, Duration::ZERO);
        Self {
            task,
            stats,
            _mailboxes: mailboxes,
            now: now + CONTROL_RETRY,
        }
    }

    pub fn publish(&self, changed: usize) {
        for stats in self.stats.iter().take(changed) {
            stats.send_modify(|s| s.total_uploaded += 1);
        }
    }

    pub fn step(&mut self) {
        // Replay a normal tick's elapsed time while staying between policy evaluations.
        self.task.step_at(self.now, CONTROL_RETRY);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
