//! Session-level torrent activation policy.
//!
//! The caller owns the clock and applies the resulting activity changes to the
//! checker and the schedulers for connections, announces and unchokes. Evaluate
//! after a scheduling mutation, then again at the returned deadline.

use std::cmp::{Ordering, Reverse};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

#[doc(hidden)]
pub use crate::queue_task::QueueStepBench;

pub const EVALUATION_INTERVAL: Duration = Duration::from_secs(30);
const SLOW_RATE: u64 = 2 * 1024;
const RECOVERY_RATE: u64 = SLOW_RATE + 256;
const DEFAULT_SLOW_GRACE_PERIOD: Duration = Duration::from_secs(120);
/// Gives an admitted peer time to express interest and begin transferring.
pub const SEED_NEGOTIATION_GRACE: Duration = Duration::from_secs(5);

/// Limits for auto-managed torrents. Zero disables the corresponding slots;
/// `usize::MAX` means unlimited. The defaults are libtorrent's (3 downloads, 5 seeds,
/// 1 check, 500 active in all).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QueueConfig {
    pub active_downloads: usize,
    pub active_seeds: usize,
    pub active_checking: usize,
    /// Includes slow downloads and checking torrents. Discoverable standby seeds use no slots.
    pub active_limit: usize,
    /// Continuous active download time before a slow download can be exempt
    /// from its class limit.
    pub slow_grace_period: Duration,
    /// Protects newly active seeds from ordinary ranking changes and lowers the
    /// priority of displaced seeds for this long. Incoming demand can displace an
    /// idle seed immediately. The shared active limit still takes precedence.
    pub seed_hysteresis_period: Duration,
}

impl QueueConfig {
    /// No limit on any class: every auto-managed torrent runs (CLI, benchmarks, tests).
    #[must_use]
    pub fn unlimited() -> Self {
        Self {
            active_downloads: usize::MAX,
            active_seeds: usize::MAX,
            active_checking: usize::MAX,
            active_limit: usize::MAX,
            ..Self::default()
        }
    }
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            active_downloads: 3,
            active_seeds: 5,
            active_checking: 1,
            active_limit: 500,
            slow_grace_period: DEFAULT_SLOW_GRACE_PERIOD,
            seed_hysteresis_period: DEFAULT_SLOW_GRACE_PERIOD,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TorrentId(pub u32);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TorrentState {
    Checking,
    Downloading,
    Seeding,
    Paused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TorrentInfo {
    pub state: TorrentState,
    /// Forced torrents are active in every state except paused and use no slots.
    pub auto_managed: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TorrentStats {
    /// Payload bytes per second.
    pub down_rate: u64,
    /// Payload bytes per second.
    pub up_rate: u64,
    /// Recent tracker counts, or `None` if the swarm size is unknown.
    pub swarm: Option<SwarmCounts>,
    pub total_uploaded: u64,
    pub total_size: u64,
    pub seeding_time: Duration,
}

/// Actor-observed demand, separate from sampled rates and tracker ranking.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SeedAdmission {
    /// At least one inbound peer is waiting for transfer admission.
    pub incoming: bool,
    /// An eligible peer wants our data, even if it is currently choked.
    pub interested: bool,
    /// Payload is being sent or upload work is in flight, including between rate samples.
    pub uploading: bool,
    /// There is an actionable outbound peer candidate.
    pub candidates: bool,
    /// The actor's bounded handshake/interest lease.
    pub negotiating_until: Option<Instant>,
    /// Last useful upload activity; announces and grants do not refresh this.
    pub last_activity: Option<Instant>,
}

/// A point-in-time estimate of seed transfer demand, not library size.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SeedPressure {
    pub configured_slots: usize,
    pub eligible_seeds: usize,
    pub protected_transfers: usize,
    pub pending_requests: usize,
    pub estimated_needed: usize,
    pub additional_slots_needed: usize,
}

/// Tracker-reported peer counts used to rank seeds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SwarmCounts {
    /// Complete peers reported by the tracker.
    pub seeders: u32,
    /// Incomplete peers reported by the tracker.
    pub leechers: u32,
}

impl SwarmCounts {
    fn compare_ratio(self, other: Self) -> Ordering {
        let ratio = u64::from(self.seeders) * u64::from(other.leechers.max(1));
        let other_ratio = u64::from(other.seeders) * u64::from(self.leechers.max(1));
        ratio.cmp(&other_ratio)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Change {
    pub id: TorrentId,
    pub active: bool,
}

#[derive(Debug)]
struct Torrent {
    // An active removal keeps its last reported activity until the next evaluation.
    info: Option<TorrentInfo>,
    stats: TorrentStats,
    active: bool,
    selected: bool,
    // Start in the current state when active, last stop for inactive seeds.
    activity_changed_at: Option<Instant>,
    slow: bool,
    admission: SeedAdmission,
    incoming_since: Option<Instant>,
    candidate_since: Option<Instant>,
    /// An applied actor grant, distinct from the policy's selected reservation.
    admitted: bool,
    /// The last evaluation knowingly reclaimed a productive seed for a hard limit.
    force_hold: bool,
    /// Starts once per applied admission; repeated demand cannot renew this lease.
    negotiation_until: Option<Instant>,
}

impl Torrent {
    fn seed_protected(&self, now: Instant) -> bool {
        self.admission.uploading
            || (self.admitted && self.negotiation_until.is_some_and(|until| now < until))
    }

    fn update_slow(&mut self, info: TorrentInfo, now: Instant, grace: Duration) {
        let rate = match info.state {
            TorrentState::Downloading => self.stats.down_rate,
            TorrentState::Seeding | TorrentState::Checking | TorrentState::Paused => return,
        };
        let threshold = if self.slow { RECOVERY_RATE } else { SLOW_RATE };
        self.slow = self.active
            && self
                .activity_changed_at
                .is_some_and(|start| now.duration_since(start) >= grace)
            && rate < threshold;
    }
}

#[derive(Clone, Copy, Debug)]
struct SeedRank {
    id: TorrentId,
    position: usize,
    stats: TorrentStats,
    active: bool,
    preference: SeedPreference,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum SeedPreference {
    Protected,
    Ranked,
    RecentlyStopped,
}

impl SeedRank {
    fn compare_baseline(&self, other: &Self) -> Ordering {
        self.preference
            .cmp(&other.preference)
            .then_with(|| self.compare_ties(other))
    }

    /// Used only when both candidates have counts.
    fn compare_known(&self, other: &Self) -> Ordering {
        self.preference
            .cmp(&other.preference)
            .then_with(|| {
                self.stats
                    .swarm
                    .zip(other.stats.swarm)
                    .map_or(Ordering::Equal, |(a, b)| a.compare_ratio(b))
            })
            .then_with(|| self.compare_ties(other))
    }

    fn compare_ties(&self, other: &Self) -> Ordering {
        let a = self.stats;
        let b = other.stats;
        let ratio = u128::from(a.total_uploaded) * u128::from(b.total_size.max(1));
        let other_ratio = u128::from(b.total_uploaded) * u128::from(a.total_size.max(1));
        ratio
            .cmp(&other_ratio)
            .then_with(|| a.seeding_time.cmp(&b.seeding_time))
            .then_with(|| other.active.cmp(&self.active))
            .then_with(|| self.position.cmp(&other.position))
    }
}

fn order_seeds(seeds: &mut [SeedRank], known: &mut Vec<SeedRank>) {
    let known_count = seeds
        .iter()
        .filter(|seed| seed.stats.swarm.is_some())
        .count();
    if known_count == seeds.len() {
        seeds.sort_unstable_by(SeedRank::compare_known);
    } else {
        seeds.sort_unstable_by(SeedRank::compare_baseline);
        if known_count > 1 {
            known.clear();
            known.extend(
                seeds
                    .iter()
                    .copied()
                    .filter(|seed| seed.stats.swarm.is_some()),
            );
            // Both sorts group by protection class. Refilling only known positions
            // preserves those classes and every unknown candidate's baseline position.
            known.sort_unstable_by(SeedRank::compare_known);
            for (slot, seed) in seeds
                .iter_mut()
                .filter(|seed| seed.stats.swarm.is_some())
                .zip(known.drain(..))
            {
                *slot = seed;
            }
        }
    }
}

/// Allocates the shared active slots to checking, downloading, then seeding.
/// Checking is FIFO. Downloading follows the user-controlled queue order.
/// `QueueConfig::seed_hysteresis_period` gives recently started seeds first
/// priority and recently displaced seeds last priority, so they can still fill
/// an available slot. Within each group, the baseline order is ascending share
/// ratio (`total_uploaded / max(1, total_size)`), then seeding time. Ties favor
/// active seeds, then FIFO. Seeds with counts compete for the known positions
/// by ascending `seeders / max(1, leechers)`, with ties in baseline order.
/// Both ratios are compared exactly. Unknown counts keep their baseline position.
///
/// An active download can become slow after its grace period at less than
/// 2048 B/s. It remains slow below 2304 B/s. Only already-active transfers
/// qualify, so a waiting torrent's zero rate cannot bypass the class limit.
/// Pausing, losing the active slot or changing state resets the grace period.
/// Seeds retain a strict transfer limit: unselected seeds remain discoverable
/// through the caller's standby mode. Incoming demand displaces the least
/// recently used idle seed, but not a protected upload or admission lease.
/// Explicit class limits and higher-priority shared capacity retain precedence.
#[derive(Debug)]
pub struct QueueManager {
    config: QueueConfig,
    torrents: BTreeMap<TorrentId, Torrent>,
    checking: Vec<TorrentId>,
    download_order: Vec<TorrentId>,
    seeding: Vec<TorrentId>,
    ranked_seeds: Vec<SeedRank>,
    known_seeds: Vec<SeedRank>,
    changes: Vec<Change>,
    last_evaluation: Option<Instant>,
    dirty: bool,
    seed_capacity: usize,
    admission_deadline: Option<Instant>,
    seed_grant_order: Vec<TorrentId>,
}

impl QueueManager {
    pub fn new(config: QueueConfig) -> Self {
        Self {
            config,
            torrents: BTreeMap::new(),
            checking: Vec::new(),
            download_order: Vec::new(),
            seeding: Vec::new(),
            ranked_seeds: Vec::new(),
            known_seeds: Vec::new(),
            changes: Vec::new(),
            last_evaluation: None,
            dirty: true,
            seed_capacity: 0,
            admission_deadline: None,
            seed_grant_order: Vec::new(),
        }
    }

    /// Adds a torrent at the tail of its state queue. Checking and paused torrents also
    /// take a download position (the queue position every unfinished torrent has, as in
    /// libtorrent); a seed has none until it needs a download again. Returns false for a
    /// live ID.
    pub fn add(&mut self, id: TorrentId, info: TorrentInfo) -> bool {
        let active = match self.torrents.get(&id) {
            Some(torrent) if torrent.info.is_some() => return false,
            Some(torrent) => torrent.active,
            None => false,
        };
        self.torrents.insert(
            id,
            Torrent {
                info: Some(info),
                stats: TorrentStats::default(),
                active,
                selected: false,
                activity_changed_at: None,
                slow: false,
                admission: SeedAdmission::default(),
                incoming_since: None,
                candidate_since: None,
                admitted: false,
                force_hold: false,
                negotiation_until: None,
            },
        );
        match info.state {
            TorrentState::Checking => {
                self.checking.push(id);
                self.download_order.push(id);
            }
            TorrentState::Downloading | TorrentState::Paused => self.download_order.push(id),
            TorrentState::Seeding => self.seeding.push(id),
        }
        self.dirty = true;
        true
    }

    /// A startup ID was reserved before storage preparation. Only ready actors
    /// enter the manager; a missing earlier ID consumes no slot. Restore FIFO
    /// among ready initial checks without changing runtime recheck ordering.
    pub(crate) fn add_restored(&mut self, id: TorrentId, info: TorrentInfo) -> bool {
        if !self.add(id, info) {
            return false;
        }
        if info.state == TorrentState::Checking {
            self.checking.pop();
            // A late ready binding must not revoke a check already admitted.
            let position = self
                .checking
                .iter()
                .position(|other| other.0 > id.0 && !self.torrents[other].active)
                .unwrap_or(self.checking.len());
            self.checking.insert(position, id);
        }
        true
    }

    /// Removes a torrent. The next evaluation reports deactivation if needed.
    pub fn remove(&mut self, id: TorrentId) -> bool {
        let Some(torrent) = self.torrents.get_mut(&id) else {
            return false;
        };
        let Some(info) = torrent.info.take() else {
            return false;
        };
        if !torrent.active {
            self.torrents.remove(&id);
        }
        self.leave_state_queue(info.state, id);
        remove_from_queue(&mut self.download_order, id);
        self.dirty = true;
        true
    }

    /// Replaces the statistics used at the next evaluation without requesting one.
    pub fn update_stats(&mut self, id: TorrentId, stats: TorrentStats) -> bool {
        let Some(torrent) = self.torrents.get_mut(&id).filter(|t| t.info.is_some()) else {
            return false;
        };
        torrent.stats = stats;
        true
    }

    /// Publishes live seed demand and requests immediate evaluation when it changes.
    /// Repeating an observation never extends a negotiation lease.
    pub fn update_seed_admission(
        &mut self,
        id: TorrentId,
        admission: SeedAdmission,
        now: Instant,
    ) -> bool {
        let Some(torrent) = self.torrents.get_mut(&id).filter(|torrent| {
            torrent
                .info
                .is_some_and(|info| info.state == TorrentState::Seeding)
        }) else {
            return false;
        };
        if torrent.admission == admission {
            return false;
        }
        let demand = admission.incoming || admission.interested;
        let previous_demand = torrent.admission.incoming || torrent.admission.interested;
        if demand && !previous_demand {
            torrent.incoming_since = Some(now);
        } else if !demand {
            torrent.incoming_since = None;
        }
        if admission.candidates && !torrent.admission.candidates {
            torrent.candidate_since = Some(now);
        } else if !admission.candidates {
            torrent.candidate_since = None;
        }
        if torrent.admitted
            && (admission.interested
                || admission.candidates
                || admission.negotiating_until.is_some_and(|until| now < until))
            && torrent.negotiation_until.is_none()
        {
            torrent.negotiation_until = admission
                .negotiating_until
                .or_else(|| now.checked_add(SEED_NEGOTIATION_GRACE));
        }
        let changed = SeedAdmission {
            last_activity: admission.last_activity,
            ..torrent.admission
        } != admission;
        torrent.admission = admission;
        self.dirty |= changed;
        changed
    }

    /// Confirms the actor's applied transfer gate. A selected reservation alone
    /// must neither consume a negotiation lease nor move a request behind others.
    pub fn set_seed_admitted(&mut self, id: TorrentId, admitted: bool, now: Instant) -> bool {
        let Some(torrent) = self.torrents.get_mut(&id).filter(|torrent| {
            torrent
                .info
                .is_some_and(|info| info.state == TorrentState::Seeding)
        }) else {
            return false;
        };
        if torrent.admitted == admitted {
            return false;
        }
        torrent.admitted = admitted;
        torrent.negotiation_until = (admitted
            && (torrent.admission.incoming
                || torrent.admission.interested
                || torrent.admission.candidates
                || torrent
                    .admission
                    .negotiating_until
                    .is_some_and(|until| now < until)))
        .then(|| {
            torrent
                .admission
                .negotiating_until
                .or_else(|| now.checked_add(SEED_NEGOTIATION_GRACE))
        })
        .flatten();
        self.dirty |= !admitted || torrent.negotiation_until.is_some();
        true
    }

    pub fn seed_pressure(&self, now: Instant) -> SeedPressure {
        let mut pressure = SeedPressure {
            configured_slots: self.config.active_seeds,
            ..SeedPressure::default()
        };
        for torrent in self.torrents.values().filter(|torrent| {
            torrent
                .info
                .is_some_and(|info| info.auto_managed && info.state == TorrentState::Seeding)
        }) {
            pressure.eligible_seeds += 1;
            pressure.protected_transfers += usize::from(torrent.seed_protected(now));
            pressure.pending_requests += usize::from(
                !torrent.admitted
                    && !torrent.seed_protected(now)
                    && (torrent.admission.incoming || torrent.admission.interested),
            );
        }
        pressure.estimated_needed = pressure
            .protected_transfers
            .saturating_add(pressure.pending_requests);
        pressure.additional_slots_needed =
            pressure.estimated_needed.saturating_sub(self.seed_capacity);
        pressure
    }

    pub(crate) fn seed_capacity(&self) -> usize {
        self.seed_capacity
    }

    pub(crate) fn seed_grant_order(&self) -> &[TorrentId] {
        &self.seed_grant_order
    }

    pub(crate) fn seed_is_protected(&self, id: TorrentId, now: Instant) -> bool {
        self.torrents
            .get(&id)
            .is_some_and(|torrent| torrent.seed_protected(now))
    }

    pub(crate) fn force_seed_hold(&self, id: TorrentId) -> bool {
        self.torrents
            .get(&id)
            .is_some_and(|torrent| torrent.force_hold)
    }

    /// Refreshes inputs that change with elapsed time even without new actor stats.
    pub(crate) fn refresh_seed_inputs(
        &mut self,
        id: TorrentId,
        seeding_time: Duration,
        swarm: Option<SwarmCounts>,
    ) {
        if let Some(torrent) = self.torrents.get_mut(&id) {
            torrent.stats.seeding_time = seeding_time;
            torrent.stats.swarm = swarm;
        }
    }

    /// Enters a new state and requests evaluation. A position is assigned on
    /// entering the download queue and retained until removal or seeding.
    /// Returns false for a missing ID or an unchanged state.
    pub fn set_state(&mut self, id: TorrentId, state: TorrentState) -> bool {
        let Some(torrent) = self.torrents.get_mut(&id) else {
            return false;
        };
        let Some(info) = torrent.info.as_mut().filter(|info| info.state != state) else {
            return false;
        };
        let previous = std::mem::replace(&mut info.state, state);
        torrent.activity_changed_at = None;
        torrent.slow = false;
        torrent.admission = SeedAdmission::default();
        torrent.incoming_since = None;
        torrent.candidate_since = None;
        torrent.admitted = false;
        torrent.force_hold = false;
        torrent.negotiation_until = None;
        self.leave_state_queue(previous, id);
        match state {
            TorrentState::Checking => self.checking.push(id),
            TorrentState::Downloading => {
                if !self.download_order.contains(&id) {
                    self.download_order.push(id);
                }
            }
            TorrentState::Seeding => {
                remove_from_queue(&mut self.download_order, id);
                self.seeding.push(id);
            }
            TorrentState::Paused => {}
        }
        self.dirty = true;
        true
    }

    /// Changes whether the torrent participates in the active slot limits.
    /// Returns false for a missing ID or an unchanged flag.
    pub fn set_auto_managed(&mut self, id: TorrentId, auto_managed: bool) -> bool {
        let Some(info) = self.torrents.get_mut(&id).and_then(|t| t.info.as_mut()) else {
            return false;
        };
        if info.auto_managed == auto_managed {
            return false;
        }
        info.auto_managed = auto_managed;
        self.dirty = true;
        true
    }

    /// Moves a download one position earlier. Returns true if the order changed.
    pub fn move_up(&mut self, id: TorrentId) -> bool {
        self.move_download(id, |position, _| position.saturating_sub(1))
    }

    /// Moves a download one position later. Returns true if the order changed.
    pub fn move_down(&mut self, id: TorrentId) -> bool {
        self.move_download(id, |position, last| (position + 1).min(last))
    }

    /// Moves a download to the front. Returns true if the order changed.
    pub fn move_top(&mut self, id: TorrentId) -> bool {
        self.move_download(id, |_, _| 0)
    }

    /// Moves a download to the tail. Returns true if the order changed.
    pub fn move_bottom(&mut self, id: TorrentId) -> bool {
        self.move_download(id, |_, last| last)
    }

    /// Whether the last evaluation left `id` active (`false` for an unknown ID).
    pub fn is_active(&self, id: TorrentId) -> bool {
        self.torrents
            .get(&id)
            .is_some_and(|t| t.active && t.info.is_some())
    }

    /// The download queue, front first. Holds every torrent that is not a seed (checking and
    /// paused ones too), whatever its state.
    pub fn download_order(&self) -> &[TorrentId] {
        &self.download_order
    }

    /// The torrent's index in [`Self::download_order`]; `None` for a seed or an unknown ID.
    pub fn position(&self, id: TorrentId) -> Option<usize> {
        self.download_order.iter().position(|&queued| queued == id)
    }

    /// Moves a download to `position` (clamped to the tail). Returns true if the order changed.
    pub fn move_to(&mut self, id: TorrentId, position: usize) -> bool {
        self.move_download(id, |_, last| position.min(last))
    }

    /// Replaces the limits and requests an evaluation.
    pub fn set_config(&mut self, config: QueueConfig) {
        if self.config != config {
            self.config = config;
            self.dirty = true;
        }
    }

    /// The next periodic evaluation deadline. `None` means evaluate immediately.
    pub fn next_evaluation(&self) -> Option<Instant> {
        if self.dirty {
            return None;
        }
        let periodic = self.last_evaluation?.checked_add(EVALUATION_INTERVAL)?;
        Some(
            self.admission_deadline
                .map_or(periodic, |at| periodic.min(at)),
        )
    }

    /// Evaluates a dirty or due queue and commits the new active set.
    /// Only activity changes are returned, with deactivations before activations
    /// and IDs in ascending order within each group. Consume the iterator before
    /// the next mutation to apply all changes. A call before the deadline is a no-op.
    pub fn evaluate(&mut self, now: Instant) -> impl Iterator<Item = Change> + '_ {
        if self
            .next_evaluation()
            .is_none_or(|deadline| now >= deadline)
        {
            let now = self.last_evaluation.map_or(now, |last| now.max(last));
            self.select(now);
            self.commit(now);
            self.last_evaluation = Some(now);
            self.dirty = false;
        }
        self.changes.drain(..)
    }

    fn leave_state_queue(&mut self, state: TorrentState, id: TorrentId) {
        match state {
            TorrentState::Checking => remove_from_queue(&mut self.checking, id),
            TorrentState::Seeding => remove_from_queue(&mut self.seeding, id),
            TorrentState::Downloading | TorrentState::Paused => {}
        }
    }

    fn move_download(
        &mut self,
        id: TorrentId,
        destination: impl FnOnce(usize, usize) -> usize,
    ) -> bool {
        let Some(from) = self.download_order.iter().position(|&queued| queued == id) else {
            return false;
        };
        let to = destination(from, self.download_order.len() - 1);
        match from.cmp(&to) {
            Ordering::Less => self.download_order[from..=to].rotate_left(1),
            Ordering::Greater => self.download_order[to..=from].rotate_right(1),
            Ordering::Equal => return false,
        }
        self.dirty = true;
        true
    }

    fn select(&mut self, now: Instant) {
        let mut slots = ActiveSlots {
            total: self.config.active_limit,
            grace: self.config.slow_grace_period,
            now,
        };
        slots.select(
            &mut self.torrents,
            self.checking.iter().copied(),
            TorrentState::Checking,
            self.config.active_checking,
        );
        slots.select(
            &mut self.torrents,
            self.download_order.iter().copied(),
            TorrentState::Downloading,
            self.config.active_downloads,
        );
        self.seed_capacity = slots.total.min(self.config.active_seeds);
        self.ranked_seeds.clear();
        if slots.total == 0 {
            return;
        }
        let seed_cutoff = now.checked_sub(self.config.seed_hysteresis_period);
        self.ranked_seeds.extend(
            self.seeding
                .iter()
                .enumerate()
                .filter_map(|(position, &id)| {
                    let torrent = self.torrents.get(&id)?;
                    if !torrent.info?.auto_managed {
                        return None;
                    }
                    let recent = torrent
                        .activity_changed_at
                        .is_some_and(|since| seed_cutoff.is_none_or(|cutoff| since > cutoff));
                    let preference = match (torrent.active, recent) {
                        (true, true) => SeedPreference::Protected,
                        (false, true) => SeedPreference::RecentlyStopped,
                        (_, false) => SeedPreference::Ranked,
                    };
                    Some(SeedRank {
                        id,
                        position,
                        stats: torrent.stats,
                        active: torrent.active,
                        preference,
                    })
                }),
        );
        order_seeds(&mut self.ranked_seeds, &mut self.known_seeds);
        let has_waiters = self.ranked_seeds.iter().any(|seed| {
            let torrent = &self.torrents[&seed.id];
            (!torrent.active || !torrent.admitted)
                && (torrent.admission.incoming
                    || torrent.admission.interested
                    || torrent.admission.candidates)
        });
        // Compute one key per seed instead of looking up both torrents on every
        // comparison. Stable ties preserve the established swarm ranking.
        self.ranked_seeds.sort_by_cached_key(|seed| {
            let torrent = &self.torrents[&seed.id];
            if torrent.seed_protected(now) {
                (0, None, Reverse(None))
            } else if (!torrent.active || !torrent.admitted)
                && (torrent.admission.incoming || torrent.admission.interested)
            {
                (1, torrent.incoming_since, Reverse(None))
            } else if (!torrent.active || !torrent.admitted) && torrent.admission.candidates {
                (2, torrent.candidate_since, Reverse(None))
            } else if has_waiters && torrent.active {
                (3, None, Reverse(torrent.admission.last_activity))
            } else if torrent.admission.candidates {
                (4, None, Reverse(None))
            } else {
                (5, None, Reverse(None))
            }
        });
        slots.select(
            &mut self.torrents,
            self.ranked_seeds.iter().map(|seed| seed.id),
            TorrentState::Seeding,
            self.config.active_seeds,
        );
    }

    fn commit(&mut self, now: Instant) {
        self.admission_deadline = None;
        self.torrents.retain(|&id, torrent| {
            let forced = torrent
                .info
                .is_some_and(|info| !info.auto_managed && info.state != TorrentState::Paused);
            let active = std::mem::take(&mut torrent.selected) || forced;
            torrent.force_hold = !active
                && torrent.admission.uploading
                && torrent
                    .info
                    .is_some_and(|info| info.state == TorrentState::Seeding);
            if active != torrent.active {
                self.changes.push(Change { id, active });
                let stopped_seeding = torrent.activity_changed_at.is_some()
                    && torrent
                        .info
                        .is_some_and(|info| info.state == TorrentState::Seeding);
                torrent.activity_changed_at = (active || stopped_seeding).then_some(now);
                if !active && torrent.admitted {
                    if torrent.admission.incoming || torrent.admission.interested {
                        // A serviced but silent peer rejoins behind existing waiters.
                        // Keeping its original arrival would starve later demands.
                        torrent.incoming_since = Some(now);
                    }
                    if torrent.admission.candidates {
                        torrent.candidate_since = Some(now);
                    }
                }
                torrent.active = active;
            } else if active {
                torrent.activity_changed_at.get_or_insert(now);
            }
            torrent.slow &= active;
            if torrent.admitted
                && let Some(until) = torrent.negotiation_until.filter(|&until| until > now)
            {
                self.admission_deadline = Some(
                    self.admission_deadline
                        .map_or(until, |earliest| earliest.min(until)),
                );
            }
            torrent.info.is_some()
        });
        self.changes
            .sort_unstable_by_key(|change| (change.active, change.id));
        self.seed_grant_order.clear();
        self.seed_grant_order.extend(
            self.ranked_seeds
                .iter()
                .filter(|seed| {
                    self.torrents
                        .get(&seed.id)
                        .is_some_and(|torrent| torrent.active)
                })
                // Ranked seeds are auto-managed and cannot exceed this capacity.
                .take(self.seed_capacity)
                .map(|seed| seed.id),
        );
    }
}

fn remove_from_queue(queue: &mut Vec<TorrentId>, id: TorrentId) {
    if let Some(position) = queue.iter().position(|&queued| queued == id) {
        queue.remove(position);
    }
}

struct ActiveSlots {
    total: usize,
    grace: Duration,
    now: Instant,
}

impl ActiveSlots {
    fn select(
        &mut self,
        torrents: &mut BTreeMap<TorrentId, Torrent>,
        ids: impl Iterator<Item = TorrentId>,
        state: TorrentState,
        mut class: usize,
    ) {
        for id in ids {
            // Only downloads can bypass their class limit through the slow exemption.
            if self.total == 0 || (class == 0 && state != TorrentState::Downloading) {
                break;
            }
            let Some(torrent) = torrents.get_mut(&id) else {
                continue;
            };
            let Some(info) = torrent
                .info
                .filter(|info| info.auto_managed && info.state == state)
            else {
                continue;
            };
            torrent.update_slow(info, self.now, self.grace);
            if torrent.slow || class > 0 {
                class -= usize::from(!torrent.slow);
                self.total -= 1;
                torrent.selected = true;
            }
        }
    }
}

#[cfg(test)]
#[path = "queue/tests.rs"]
mod tests;
