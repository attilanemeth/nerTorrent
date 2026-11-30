//! Upload slot scheduler driven by peer snapshots and caller-supplied time.
//!
//! Torrent actors use [`Choker::for_torrent`] to allocate their own regular slots and one
//! optimistic slot. The multi-torrent policy below is available through [`Choker::new`].
//!
//! # Slot allocation
//!
//! The default of 64 slots covers eight active downloads at eight peers each
//! (ARCHITECTURE.md §6). The cap is fixed for the session, and peer bookkeeping is
//! proportional to the connections registered by the caller.
//!
//! Each round gives downloading torrents up to two slots in two passes, so every
//! download gets a first slot before any gets a second. A rotating cursor shares
//! scarce slots among downloads. Seeds then receive up to one slot each, rotating
//! among seed torrents if necessary. Any remaining slots are apportioned by unmet
//! interested-peer demand using largest remainders with rotating tie-breaks.
//!
//! Equal shares would give a small swarm as much capacity as a large swarm even
//! when the latter has substantially more unmet demand. Pure demand weighting
//! would let large swarms crowd out small downloads before they can reciprocate.
//! The download floor protects that exchange. The seed floor gives even a small
//! swarm a turn once the download floor is met.
//!
//! Optimistic trials count toward each torrent's allocation. The session targets
//! one fifth of its slots (rounded down, with one for small nonzero limits), shared
//! round-robin across oversubscribed torrents. A torrent with multiple slots
//! keeps a regular slot for reciprocation or seed rotation. Single-slot downloads
//! can run trials, and single-slot seeds can cover any shortfall while at least
//! one regular slot remains in the session. An optimistic-only wake keeps the
//! regular round's torrent quotas. A connection has triple weight during its
//! first optimistic interval (30 seconds). See [BEP 3] and the [libtorrent settings]
//! for the reference policies.
//!
//! [BEP 3]: https://www.bittorrent.org/beps/bep_0003.html
//! [libtorrent settings]: https://www.libtorrent.org/reference-Settings.html

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};
use std::time::{Duration, Instant};

mod allocation;
mod per_torrent;
mod selection;

use allocation::{Allocator, Plan};
use selection::{Candidate, Round, SplitMix64, fill_regular, select_peers};

pub const ROUND_INTERVAL: Duration = Duration::from_secs(15);
pub const OPTIMISTIC_INTERVAL: Duration = Duration::from_secs(30);

const SNUB_TIMEOUT: Duration = Duration::from_secs(60);
const SEED_TIME_CAP: Duration = Duration::from_secs(60);
const SEED_PIECE_QUOTA: u32 = 20;
const DOWNLOAD_MINIMUM: usize = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TorrentId(pub u32);

/// Identifies a connection uniquely within the session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PeerId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TorrentState {
    Leeching,
    Seeding,
}

#[derive(Debug, Clone, Copy)]
pub struct Config {
    /// Upload slots. Includes optimistic slots for [`Choker::new`]. With
    /// [`Choker::for_torrent`], counts regular slots. Zero disables unchoking in both policies.
    pub slots: usize,
    /// Fill vacant slots between rounds without replacing any eligible unchoked peer.
    /// Enabled by default.
    pub fill_free_slots: bool,
    /// Seed for deterministic optimistic draws. Supply a session-specific value in production.
    pub rng_seed: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            slots: 64,
            fill_free_slots: true,
            rng_seed: 0,
        }
    }
}

/// Latest snapshot of a connection. Byte counters are cumulative since connection.
#[derive(Debug, Default, Clone, Copy)]
pub struct PeerStats {
    pub interested: bool,
    pub is_seed: bool,
    pub uploaded_to_us_bytes: u64,
    /// Available for telemetry. Seed rotation uses complete pieces and elapsed time.
    pub downloaded_from_us_bytes: u64,
    /// Reset at each choke-to-unchoke transition.
    pub pieces_sent_since_unchoke: u32,
    /// Time of the last received piece data (including blocks of an incomplete piece).
    pub last_piece_received_at: Option<Instant>,
    pub snubbed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decision {
    pub peer: PeerId,
    pub choke: bool,
}

#[derive(Debug)]
struct Torrent {
    state: TorrentState,
    peers: Vec<PeerId>,
    eligible: BTreeSet<PeerId>,
    candidates: Vec<Candidate>,
    // Counted from the retained active slots on an event-driven or trial-only tick.
    held: usize,
}

#[derive(Debug)]
struct Peer {
    torrent: TorrentId,
    index: usize,
    connected_at: Instant,
    stats: PeerStats,
    sampled_uploaded_bytes: u64,
    interval_bytes: u64,
    seed_wait_order: u64,
    last_unchoked_at: Option<Instant>,
}

impl Peer {
    fn eligible(&self, state: TorrentState) -> bool {
        self.stats.interested && (state == TorrentState::Leeching || !self.stats.is_seed)
    }

    fn sample_rate(&mut self) {
        let uploaded = self.stats.uploaded_to_us_bytes;
        self.interval_bytes = uploaded.saturating_sub(self.sampled_uploaded_bytes);
        self.sampled_uploaded_bytes = uploaded;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Slot {
    Regular,
    Optimistic,
}

/// The single-owner state machine for choosing upload permissions.
#[derive(Debug)]
pub struct Choker {
    config: Config,
    /// An independent torrent's bandwidth-derived limit, including the trial.
    slot_capacity: Option<usize>,
    torrents: BTreeMap<TorrentId, Torrent>,
    peers: BTreeMap<PeerId, Peer>,
    active: BTreeMap<PeerId, Slot>,
    plans: Vec<Plan>,
    allocator: Allocator,
    seed_wait_sequence: u64,
    rng: SplitMix64,
    last_tick: Option<Instant>,
    next_round: Option<Instant>,
    next_trial: Option<Instant>,
    dirty: bool,
}

impl Choker {
    pub fn new(config: Config) -> Self {
        Self {
            config,
            slot_capacity: None,
            torrents: BTreeMap::new(),
            peers: BTreeMap::new(),
            active: BTreeMap::new(),
            plans: Vec::new(),
            allocator: Allocator::default(),
            seed_wait_sequence: 0,
            rng: SplitMix64(config.rng_seed),
            last_tick: None,
            next_round: None,
            next_trial: None,
            dirty: false,
        }
    }

    /// Registers an active torrent. Returns false for a duplicate ID or if this is an
    /// independent choker that already has a torrent.
    pub fn add_torrent(&mut self, id: TorrentId, state: TorrentState) -> bool {
        if self.slot_capacity.is_some() && !self.torrents.is_empty() {
            return false;
        }
        let Entry::Vacant(entry) = self.torrents.entry(id) else {
            return false;
        };
        entry.insert(Torrent {
            state,
            peers: Vec::new(),
            eligible: BTreeSet::new(),
            candidates: Vec::new(),
            held: 0,
        });
        true
    }

    /// Updates a torrent's mode. Returns false for an unknown ID.
    pub fn set_torrent_state(&mut self, id: TorrentId, state: TorrentState) -> bool {
        let Some(torrent) = self.torrents.get_mut(&id) else {
            return false;
        };
        if torrent.state != state {
            self.dirty = true;
            torrent.state = state;
            torrent.eligible = torrent
                .peers
                .iter()
                .copied()
                .filter(|id| self.peers.get(id).is_some_and(|peer| peer.eligible(state)))
                .collect();
        }
        true
    }

    /// Removes a torrent and its disconnected peers, freeing their slots.
    pub fn remove_torrent(&mut self, id: TorrentId) -> bool {
        let Some(torrent) = self.torrents.remove(&id) else {
            return false;
        };
        for peer in torrent.peers {
            self.peers.remove(&peer);
            self.dirty |= self.active.remove(&peer).is_some() && self.config.fill_free_slots;
        }
        true
    }

    /// Registers an initially choked peer. Returns false for a duplicate peer or unknown torrent.
    pub fn add_peer(&mut self, torrent: TorrentId, id: PeerId, now: Instant) -> bool {
        let Some(owner) = self.torrents.get_mut(&torrent) else {
            return false;
        };
        let Entry::Vacant(entry) = self.peers.entry(id) else {
            return false;
        };
        entry.insert(Peer {
            torrent,
            index: owner.peers.len(),
            connected_at: now,
            stats: PeerStats::default(),
            sampled_uploaded_bytes: 0,
            interval_bytes: 0,
            seed_wait_order: 0,
            last_unchoked_at: None,
        });
        owner.peers.push(id);
        true
    }

    /// Removes a disconnected peer and frees its slot immediately. A closed connection
    /// needs no choke decision. Apply pending decisions before reusing its ID.
    pub fn remove_peer(&mut self, id: PeerId) -> bool {
        let Some(peer) = self.peers.remove(&id) else {
            return false;
        };
        self.dirty |= self.active.remove(&id).is_some() && self.config.fill_free_slots;
        if let Some(torrent) = self.torrents.get_mut(&peer.torrent) {
            torrent.eligible.remove(&id);
            torrent.peers.swap_remove(peer.index);
            if let Some(swapped) = torrent.peers.get(peer.index)
                && let Some(swapped) = self.peers.get_mut(swapped)
            {
                swapped.index = peer.index;
            }
        }
        true
    }

    /// Stores a full snapshot. Feed changes in interest to `tick` promptly.
    /// Returns false for a disconnected or unknown peer.
    pub fn update_peer(&mut self, id: PeerId, stats: PeerStats) -> bool {
        let Some(peer) = self.peers.get_mut(&id) else {
            return false;
        };
        let eligibility_changed =
            peer.stats.interested != stats.interested || peer.stats.is_seed != stats.is_seed;
        if stats.interested && (!peer.stats.interested || (peer.stats.is_seed && !stats.is_seed)) {
            self.seed_wait_sequence = self.seed_wait_sequence.saturating_add(1);
            peer.seed_wait_order = self.seed_wait_sequence;
        }
        peer.stats = stats;
        if eligibility_changed && let Some(torrent) = self.torrents.get_mut(&peer.torrent) {
            if peer.eligible(torrent.state) {
                let slots = self.slot_capacity.map_or(self.config.slots, |capacity| {
                    capacity.min(self.config.slots.saturating_add(1))
                });
                self.dirty |= torrent.eligible.insert(id)
                    && self.config.fill_free_slots
                    && self.active.len() < slots;
            } else {
                self.dirty |= torrent.eligible.remove(&id) && self.active.contains_key(&id);
            }
        }
        true
    }

    /// Next wake time after the initial tick. Pending interest work returns the last tick
    /// time so the caller can run an immediate tick. `None` before initialization means
    /// the caller should tick once to start the schedule.
    pub fn next_deadline(&self) -> Option<Instant> {
        if self.dirty {
            return self.last_tick;
        }
        self.next_round.into_iter().chain(self.next_trial).min()
    }

    /// Whether this connection holds an optimistic upload slot.
    pub fn is_optimistic(&self, peer: PeerId) -> bool {
        self.active.get(&peer) == Some(&Slot::Optimistic)
    }

    /// Advances with monotonic caller time and returns the changes to apply in order
    /// (chokes first). One pass handles a delayed wake, with the rate sample spanning the
    /// elapsed regular interval. Regressing timestamps leave state unchanged.
    ///
    /// Seed quota and time-cap checks run during scheduled evaluations. An exhausted
    /// seed turn can continue if there is no waiting replacement. Lost interest
    /// revokes a slot on the next call, even between scheduled evaluations.
    pub fn tick(&mut self, now: Instant) -> std::vec::IntoIter<Decision> {
        if self.last_tick.is_some_and(|last| now < last) {
            return Vec::new().into_iter();
        }
        let first = self.last_tick.is_none();
        let regular = first || self.next_round.is_some_and(|deadline| now >= deadline);
        let trial = first || self.next_trial.is_some_and(|deadline| now >= deadline);
        self.last_tick = Some(now);
        if regular {
            self.next_round = now.checked_add(ROUND_INTERVAL);
        }
        let dirty = std::mem::take(&mut self.dirty);
        if let Some(capacity) = self.slot_capacity {
            if regular || trial || dirty {
                let selected = self.select_torrent(now, capacity, regular, trial);
                return self.apply(now, selected).into_iter();
            }
            return Vec::new().into_iter();
        }
        if trial {
            self.next_trial = now.checked_add(OPTIMISTIC_INTERVAL);
        }
        let selected = if regular {
            self.select_round(now, trial)
        } else if trial || dirty {
            let mut selected = self.retain_active();
            if dirty && self.config.fill_free_slots && selected.len() < self.config.slots {
                self.fill_vacancies(now, &mut selected);
            }
            if trial {
                self.rotate_trials(now, &mut selected);
            }
            selected
        } else {
            return Vec::new().into_iter();
        };
        self.apply(now, selected).into_iter()
    }

    fn select_round(&mut self, now: Instant, rotate_trials: bool) -> BTreeMap<PeerId, Slot> {
        for torrent in self.torrents.values_mut() {
            torrent.candidates.clear();
        }
        // Sample each connection once during the regular round.
        for (&peer_id, peer) in &mut self.peers {
            peer.sample_rate();
            if let Some(torrent) = self.torrents.get_mut(&peer.torrent)
                && peer.eligible(torrent.state)
            {
                let prior = self.active.get(&peer_id).copied();
                torrent
                    .candidates
                    .push(Candidate::new(peer_id, peer, prior, torrent.state, now));
            }
        }
        self.plans.clear();
        for (&id, torrent) in &self.torrents {
            if !torrent.candidates.is_empty() {
                self.plans
                    .push(Plan::new(id, torrent.state, 0, torrent.candidates.len()));
            }
        }

        self.allocator.allocate(&mut self.plans, self.config.slots);
        let round = if rotate_trials {
            self.reserve_trials();
            Round::Combined
        } else {
            Round::Regular
        };
        let mut selected = BTreeMap::new();
        for plan in &self.plans {
            if plan.quota > 0
                && let Some(torrent) = self.torrents.get_mut(&plan.id)
            {
                select_peers(
                    &mut torrent.candidates,
                    plan,
                    round,
                    &mut self.rng,
                    &mut selected,
                );
            }
        }
        selected
    }

    fn retain_active(&mut self) -> BTreeMap<PeerId, Slot> {
        for torrent in self.torrents.values_mut() {
            torrent.held = 0;
        }
        self.active
            .iter()
            .filter_map(|(&id, &slot)| {
                let peer = self.peers.get(&id)?;
                let torrent = self.torrents.get_mut(&peer.torrent)?;
                if !peer.eligible(torrent.state) {
                    return None;
                }
                torrent.held += 1;
                Some((id, slot))
            })
            .collect()
    }

    fn fill_vacancies(&mut self, now: Instant, selected: &mut BTreeMap<PeerId, Slot>) {
        self.plans.clear();
        for (&id, torrent) in &self.torrents {
            let demand = torrent.eligible.len() - torrent.held;
            if demand > 0 {
                self.plans
                    .push(Plan::new(id, torrent.state, torrent.held, demand));
            }
        }
        // Vacancy fills use a copy of the scheduled allocation cursors.
        let mut allocator = self.allocator;
        allocator.allocate(&mut self.plans, self.config.slots - selected.len());
        for plan in &self.plans {
            if plan.quota > 0
                && let Some(torrent) = self.torrents.get_mut(&plan.id)
            {
                torrent.candidates.clear();
                torrent
                    .candidates
                    .extend(torrent.eligible.iter().filter_map(|&id| {
                        if selected.contains_key(&id) {
                            return None;
                        }
                        let peer = self.peers.get(&id)?;
                        Some(Candidate::new(id, peer, None, torrent.state, now))
                    }));
                fill_regular(&mut torrent.candidates, plan.quota, selected);
                torrent.held += plan.quota;
            }
        }
    }

    fn rotate_trials(&mut self, now: Instant, selected: &mut BTreeMap<PeerId, Slot>) {
        self.plans.clear();
        for (&id, torrent) in &self.torrents {
            if torrent.held > 0 {
                let mut plan = Plan::new(id, torrent.state, 0, torrent.eligible.len());
                plan.quota = torrent.held;
                self.plans.push(plan);
            }
        }
        self.reserve_trials();
        for slot in selected.values_mut() {
            *slot = Slot::Regular;
        }
        for plan in &self.plans {
            if plan.trials > 0
                && let Some(torrent) = self.torrents.get_mut(&plan.id)
            {
                torrent.candidates.clear();
                torrent
                    .candidates
                    .extend(torrent.eligible.iter().filter_map(|&id| {
                        let peer = self.peers.get(&id)?;
                        let prior = selected
                            .remove(&id)
                            .map(|slot| self.active.get(&id).copied().unwrap_or(slot));
                        Some(Candidate::new(id, peer, prior, torrent.state, now))
                    }));
                select_peers(
                    &mut torrent.candidates,
                    plan,
                    Round::Optimistic,
                    &mut self.rng,
                    selected,
                );
            }
        }
    }

    fn reserve_trials(&mut self) {
        if self.config.slots > 0 {
            self.allocator
                .reserve_trials(&mut self.plans, (self.config.slots / 5).max(1));
        }
    }

    fn apply(&mut self, now: Instant, selected: BTreeMap<PeerId, Slot>) -> Vec<Decision> {
        let mut decisions = Vec::new();
        for &peer in self.active.keys() {
            if !selected.contains_key(&peer) {
                if let Some(waiting) = self.peers.get_mut(&peer) {
                    self.seed_wait_sequence = self.seed_wait_sequence.saturating_add(1);
                    waiting.seed_wait_order = self.seed_wait_sequence;
                }
                decisions.push(Decision { peer, choke: true });
            }
        }
        for &id in selected.keys() {
            if !self.active.contains_key(&id)
                && let Some(peer) = self.peers.get_mut(&id)
            {
                peer.last_unchoked_at = Some(now);
                peer.stats.pieces_sent_since_unchoke = 0;
                decisions.push(Decision {
                    peer: id,
                    choke: false,
                });
            }
        }
        self.active = selected;
        decisions
    }
}

#[cfg(test)]
mod properties;
#[cfg(test)]
mod tests;
