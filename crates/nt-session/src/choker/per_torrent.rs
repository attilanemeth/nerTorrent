use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use super::selection::select_torrent_peers;
use super::{Candidate, Choker, Config, OPTIMISTIC_INTERVAL, PeerId, Slot};

/// Preserve a new grant across a scheduled round that follows close behind a vacancy fill.
/// Eligibility and a reduced bandwidth budget take precedence over the minimum.
pub(super) const MIN_UNCHOKE: Duration = Duration::from_secs(1);

impl Choker {
    /// Creates an independent choker for one torrent, with up to `config.slots` regular
    /// unchokes and one additional optimistic unchoke when there is excess demand.
    pub fn for_torrent(config: Config) -> Self {
        let mut choker = Self::new(config);
        choker.slot_capacity = Some(config.slots.saturating_add(1));
        choker
    }

    /// Caps the independent torrent's concurrent unchokes, including the optimistic slot.
    /// Returns true if the cap changed. A shared choker uses its configured allocation.
    pub fn set_slot_capacity(&mut self, capacity: usize) -> bool {
        let Some(current) = &mut self.slot_capacity else {
            return false;
        };
        let capacity = capacity.min(self.config.slots.saturating_add(1));
        if *current == capacity {
            return false;
        }
        *current = capacity;
        self.dirty = true;
        true
    }

    /// Whether a scheduled evaluation (the first tick, a regular round or a trial rotation)
    /// is due at `now`. Event-driven ticks use it to tell when peer snapshots must be fresh.
    pub fn scheduled_due(&self, now: Instant) -> bool {
        self.last_tick.is_none()
            || self
                .next_round
                .into_iter()
                .chain(self.next_trial)
                .any(|at| now >= at)
    }

    pub(super) fn select_torrent(
        &mut self,
        now: Instant,
        capacity: usize,
        regular: bool,
        rotate_trial: bool,
    ) -> BTreeMap<PeerId, Slot> {
        if regular {
            for peer in self.peers.values_mut() {
                peer.sample_rate();
            }
        }
        let Some(torrent) = self.torrents.values_mut().next() else {
            self.next_trial = None;
            return BTreeMap::new();
        };
        let slots = capacity.min(self.config.slots);
        if slots == 0 {
            self.next_trial = None;
            return BTreeMap::new();
        }

        torrent.candidates.clear();
        torrent
            .candidates
            .extend(torrent.eligible.iter().filter_map(|&id| {
                let peer = self.peers.get(&id)?;
                let prior = self.active.get(&id).copied();
                if !regular && !rotate_trial && !self.config.fill_free_slots && prior.is_none() {
                    return None;
                }
                Some(Candidate::new(id, peer, prior, torrent.state, now))
            }));
        let trial = capacity > slots && torrent.candidates.len() > slots;
        let selected = select_torrent_peers(
            &mut torrent.candidates,
            slots,
            trial,
            regular,
            rotate_trial,
            &mut self.rng,
        );
        let trial_peer = |slots: &BTreeMap<PeerId, Slot>| {
            slots
                .iter()
                .find_map(|(&id, &slot)| (slot == Slot::Optimistic).then_some(id))
        };
        match trial_peer(&selected) {
            None => self.next_trial = None,
            id if rotate_trial || id != trial_peer(&self.active) => {
                self.next_trial = now.checked_add(OPTIMISTIC_INTERVAL);
            }
            _ => {}
        }
        selected
    }
}
