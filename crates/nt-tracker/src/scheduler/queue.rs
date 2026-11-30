use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Instant;

use super::torrent::Tracker;
use super::{Schedule, TrackerKey, Transport};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Queued {
    pub schedule: Schedule,
    pub order: u64,
    pub key: TrackerKey,
}

#[derive(Debug, Default)]
struct HostQueue {
    pending: [BTreeSet<Queued>; 2],
    in_flight: usize,
}

impl HostQueue {
    fn heads(&self, limit: usize) -> [Option<Queued>; 2] {
        if self.in_flight >= limit {
            return [None; 2];
        }
        self.pending.each_ref().map(|jobs| jobs.first().copied())
    }
}

/// The global index contains only the head of each non-saturated host/transport queue.
/// Saturating a host hides its backlog in O(log n), regardless of the number of torrents.
#[derive(Debug)]
pub(super) struct AnnounceQueue {
    hosts: HashMap<Arc<str>, HostQueue>,
    heads: [BTreeSet<Queued>; 2],
    in_flight: [usize; 2],
    limits: [usize; 2],
    host_limit: usize,
    order: u64,
}

impl AnnounceQueue {
    pub fn new(limits: [usize; 2], host_limit: usize) -> Self {
        Self {
            hosts: HashMap::new(),
            heads: Default::default(),
            in_flight: [0; 2],
            limits,
            host_limit,
            order: 0,
        }
    }

    fn update_host(&mut self, host: &Arc<str>, update: impl FnOnce(&mut HostQueue)) {
        let host_queue = self.hosts.entry(Arc::clone(host)).or_default();
        let old = host_queue.heads(self.host_limit);
        update(host_queue);
        let new = host_queue.heads(self.host_limit);
        for (heads, (old, new)) in self.heads.iter_mut().zip(old.into_iter().zip(new)) {
            if old == new {
                continue;
            }
            if let Some(old) = old {
                heads.remove(&old);
            }
            if let Some(new) = new {
                heads.insert(new);
            }
        }
        if host_queue.in_flight == 0 && host_queue.pending.iter().all(BTreeSet::is_empty) {
            self.hosts.remove(host);
        }
    }

    pub fn schedule(&mut self, key: TrackerKey, tracker: &mut Tracker, schedule: Option<Schedule>) {
        let index = tracker.transport as usize;
        let schedule = schedule.filter(|_| self.limits[index] > 0 && self.host_limit > 0);
        if tracker.queued.map(|queued| queued.schedule) == schedule {
            return;
        }
        let next = schedule.map(|schedule| {
            self.order = self.order.wrapping_add(1);
            Queued {
                schedule,
                order: self.order,
                key,
            }
        });
        self.update_host(&tracker.host, |state| {
            let pending = &mut state.pending[index];
            if let Some(old) = tracker.queued {
                pending.remove(&old);
            }
            if let Some(next) = next {
                pending.insert(next);
            }
        });
        tracker.queued = next;
    }

    fn available_heads(&self) -> impl Iterator<Item = Queued> + '_ {
        self.heads
            .iter()
            .enumerate()
            .filter(|(index, _)| self.in_flight[*index] < self.limits[*index])
            .filter_map(|(_, heads)| heads.first().copied())
    }

    pub fn next(&self, now: Instant) -> Option<Queued> {
        self.available_heads()
            .filter(|job| job.schedule.when <= now)
            .min()
    }

    pub fn next_deadline(&self) -> Option<Instant> {
        self.available_heads().map(|job| job.schedule.when).min()
    }

    pub fn dispatch(&mut self, host: &Arc<str>, transport: Transport, queued: Queued) {
        let index = transport as usize;
        self.update_host(host, |state| {
            state.pending[index].remove(&queued);
            state.in_flight += 1;
        });
        self.in_flight[index] += 1;
    }

    pub fn release(&mut self, host: &Arc<str>, transport: Transport) {
        self.in_flight[transport as usize] -= 1;
        self.update_host(host, |state| state.in_flight -= 1);
    }
}
