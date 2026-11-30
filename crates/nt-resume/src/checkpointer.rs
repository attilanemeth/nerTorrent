use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use nt_core::InfoHash;

/// Interval between periodic rounds of resume checkpoints.
pub const CHECKPOINT_INTERVAL: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy)]
enum State {
    Waiting { order: u64, urgent: bool },
    InFlight { changed: bool, urgent: bool },
}

/// Single-owner scheduler for dirty resume snapshots. Each torrent has at most
/// one waiting entry across both queues, so the session's torrent count bounds
/// the waiting set. The caller owns the snapshots and the disk queue's byte budget.
#[derive(Debug)]
pub struct Checkpointer {
    round_started: Instant,
    max_writes: usize,
    in_flight: usize,
    shutting_down: bool,
    next_order: u64,
    states: HashMap<InfoHash, State>,
    urgent: BTreeMap<u64, InfoHash>,
    periodic: BTreeMap<u64, InfoHash>,
}

impl Checkpointer {
    /// Starts the cadence at `now` and limits both dispatch and outstanding writes.
    #[must_use]
    pub fn new(now: Instant, max_writes: NonZeroUsize) -> Self {
        Self {
            round_started: now,
            max_writes: max_writes.get(),
            in_flight: 0,
            shutting_down: false,
            next_order: 0,
            states: HashMap::new(),
            urgent: BTreeMap::new(),
            periodic: BTreeMap::new(),
        }
    }

    /// Marks a torrent dirty. Repeated marks coalesce until a snapshot is dispatched.
    pub fn mark_dirty(&mut self, torrent: InfoHash) {
        self.mark(torrent, false);
    }

    /// Requests a snapshot on pause or remove, even if the torrent was clean.
    /// If a write is already in flight, the next write waits for its completion.
    pub fn request_immediate(&mut self, torrent: InfoHash) {
        self.mark(torrent, true);
    }

    /// Enters shutdown mode for the rest of this scheduler's lifetime. Pending
    /// work, retries, and changes during a write are eligible as slots free up.
    pub fn request_shutdown(&mut self) {
        self.shutting_down = true;
    }

    /// Dispatches urgent writes first and periodic writes every 30 seconds,
    /// both in arrival order. Work beyond the limit carries over to later rounds.
    /// During shutdown both queues are eligible and dispatch in arrival order.
    /// Each dispatched torrent must be reported back with [`Self::complete`].
    pub fn take_due(&mut self, now: Instant) -> Vec<InfoHash> {
        let slots = self.max_writes - self.in_flight;
        let periodic_due = slots > self.urgent.len()
            && now.saturating_duration_since(self.round_started) >= CHECKPOINT_INTERVAL;
        if periodic_due {
            self.round_started = now;
        }
        let mut eligible = self.urgent.len();
        if periodic_due || self.shutting_down {
            eligible += self.periodic.len();
        }
        let count = slots.min(eligible);
        let mut due = Vec::with_capacity(count);
        for _ in 0..count {
            let Some((_, torrent)) = self.pop_waiting() else {
                break;
            };
            self.states.insert(
                torrent,
                State::InFlight {
                    changed: false,
                    urgent: false,
                },
            );
            due.push(torrent);
        }
        self.in_flight += due.len();
        due
    }

    fn pop_waiting(&mut self) -> Option<(u64, InfoHash)> {
        if self.shutting_down
            && let (Some((periodic_order, _)), Some((urgent_order, _))) = (
                self.periodic.first_key_value(),
                self.urgent.first_key_value(),
            )
            && periodic_order < urgent_order
        {
            return self.periodic.pop_first();
        }
        self.urgent
            .pop_first()
            .or_else(|| self.periodic.pop_first())
    }

    /// Reports completion of a dispatched write. Returns false for a torrent
    /// with no write in flight. Failed writes are retried at the periodic
    /// cadence, or earlier on an explicit urgent request or during shutdown.
    pub fn complete(&mut self, torrent: InfoHash, succeeded: bool) -> bool {
        let Some(State::InFlight { changed, urgent }) = self.states.get(&torrent).copied() else {
            return false;
        };
        self.in_flight -= 1;
        self.states.remove(&torrent);
        if !succeeded || changed {
            self.mark(torrent, urgent);
        }
        true
    }

    fn mark(&mut self, torrent: InfoHash, immediate: bool) {
        match self.states.get_mut(&torrent) {
            Some(State::Waiting { order, urgent }) => {
                if immediate && !*urgent {
                    *urgent = true;
                    self.periodic.remove(order);
                    self.urgent.insert(*order, torrent);
                }
            }
            Some(State::InFlight { changed, urgent }) => {
                *changed = true;
                *urgent |= immediate;
            }
            None => {
                let order = self.next_order;
                self.next_order += 1;
                self.states.insert(
                    torrent,
                    State::Waiting {
                        order,
                        urgent: immediate,
                    },
                );
                let queue = if immediate {
                    &mut self.urgent
                } else {
                    &mut self.periodic
                };
                queue.insert(order, torrent);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use nt_core::Id20;

    use super::*;

    fn torrent(id: u8) -> InfoHash {
        InfoHash::V1(Id20([id; 20]))
    }

    #[test]
    fn cadence_bounded_batch_and_fifo_carryover() {
        let start = Instant::now();
        let mut scheduler = Checkpointer::new(start, NonZeroUsize::MIN);
        let [first, second, third] = [torrent(1), torrent(2), torrent(3)];
        scheduler.mark_dirty(first);
        scheduler.mark_dirty(first);
        scheduler.mark_dirty(second);
        assert!(scheduler.take_due(start).is_empty());
        assert!(
            scheduler
                .take_due(start + Duration::from_secs(29))
                .is_empty()
        );
        let due = start + CHECKPOINT_INTERVAL;
        assert_eq!(scheduler.take_due(due), vec![first]);
        assert!(scheduler.take_due(due + CHECKPOINT_INTERVAL).is_empty());
        assert!(scheduler.complete(first, true));
        assert!(!scheduler.complete(first, true));

        scheduler.mark_dirty(third);
        assert!(scheduler.take_due(due).is_empty());
        assert_eq!(scheduler.take_due(due + CHECKPOINT_INTERVAL), vec![second]);
        assert!(scheduler.complete(second, true));
        assert_eq!(
            scheduler.take_due(due + CHECKPOINT_INTERVAL * 2),
            vec![third]
        );
        assert!(scheduler.complete(third, true));
        assert!(scheduler.take_due(due + CHECKPOINT_INTERVAL * 3).is_empty());
    }

    #[test]
    fn lifecycle_events_are_urgent_and_shutdown_drains() {
        let start = Instant::now();
        let mut scheduler = Checkpointer::new(start, NonZeroUsize::MIN);
        let [dirty, paused, removed] = [torrent(1), torrent(2), torrent(3)];
        scheduler.mark_dirty(dirty);
        scheduler.request_immediate(paused);
        assert_eq!(scheduler.take_due(start), vec![paused]);
        scheduler.request_immediate(removed);
        assert!(scheduler.take_due(start).is_empty());
        assert!(scheduler.complete(paused, true));
        assert_eq!(scheduler.take_due(start), vec![removed]);
        assert!(scheduler.complete(removed, true));
        assert!(scheduler.take_due(start).is_empty());

        scheduler.request_shutdown();
        assert_eq!(scheduler.take_due(start), vec![dirty]);
        assert!(scheduler.complete(dirty, true));
        assert!(scheduler.take_due(start).is_empty());
    }

    #[test]
    fn promotion_preserves_arrival_order_and_coalesces_requests() {
        let start = Instant::now();
        let mut scheduler = Checkpointer::new(start, NonZeroUsize::MIN);
        let [first, periodic, later] = [torrent(1), torrent(2), torrent(3)];
        scheduler.mark_dirty(first);
        scheduler.mark_dirty(periodic);
        scheduler.request_immediate(later);
        scheduler.request_immediate(first);
        scheduler.request_immediate(first);

        assert_eq!(scheduler.take_due(start), vec![first]);
        assert!(scheduler.complete(first, true));
        assert_eq!(scheduler.take_due(start), vec![later]);
        assert!(scheduler.complete(later, true));
        assert!(scheduler.take_due(start).is_empty());
        assert_eq!(
            scheduler.take_due(start + CHECKPOINT_INTERVAL),
            vec![periodic]
        );
    }

    #[test]
    fn shutdown_retries_failed_writes_without_waiting_for_a_round() {
        let start = Instant::now();
        let mut scheduler = Checkpointer::new(start, NonZeroUsize::MIN);
        let torrent = torrent(1);
        scheduler.mark_dirty(torrent);
        scheduler.request_shutdown();
        assert_eq!(scheduler.take_due(start), vec![torrent]);
        assert!(scheduler.complete(torrent, false));
        assert_eq!(scheduler.take_due(start), vec![torrent]);
        scheduler.mark_dirty(torrent);
        assert!(scheduler.complete(torrent, true));
        assert_eq!(scheduler.take_due(start), vec![torrent]);
        assert!(scheduler.complete(torrent, true));
        assert!(scheduler.take_due(start).is_empty());
    }

    #[test]
    fn shutdown_retries_write_already_in_flight() {
        let start = Instant::now();
        let mut scheduler = Checkpointer::new(start, NonZeroUsize::MIN);
        let [first, periodic, urgent] = [torrent(1), torrent(2), torrent(3)];
        scheduler.request_immediate(first);
        assert_eq!(scheduler.take_due(start), vec![first]);
        scheduler.mark_dirty(periodic);
        scheduler.request_immediate(urgent);
        scheduler.request_shutdown();
        assert!(scheduler.complete(first, false));

        for torrent in [periodic, urgent, first] {
            assert_eq!(scheduler.take_due(start), vec![torrent]);
            assert!(scheduler.complete(torrent, true));
        }
        assert!(scheduler.take_due(start).is_empty());
    }

    #[test]
    fn dirtying_in_flight_and_failures_are_retried() {
        let start = Instant::now();
        let mut scheduler = Checkpointer::new(start, NonZeroUsize::MIN);
        let torrent = torrent(1);
        scheduler.request_immediate(torrent);
        assert_eq!(scheduler.take_due(start), vec![torrent]);
        scheduler.mark_dirty(torrent);
        assert!(scheduler.complete(torrent, true));
        assert!(scheduler.take_due(start).is_empty());

        let next_round = start + CHECKPOINT_INTERVAL;
        assert_eq!(scheduler.take_due(next_round), vec![torrent]);
        assert!(scheduler.complete(torrent, false));
        assert!(scheduler.take_due(next_round).is_empty());
        assert_eq!(
            scheduler.take_due(next_round + CHECKPOINT_INTERVAL),
            vec![torrent]
        );

        scheduler.request_immediate(torrent);
        assert!(scheduler.take_due(next_round).is_empty());
        assert!(scheduler.complete(torrent, true));
        assert_eq!(scheduler.take_due(next_round), vec![torrent]);

        scheduler.mark_dirty(torrent);
        scheduler.request_shutdown();
        assert!(scheduler.complete(torrent, true));
        assert_eq!(scheduler.take_due(next_round), vec![torrent]);
    }
}
