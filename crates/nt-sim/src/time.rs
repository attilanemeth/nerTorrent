use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::ops::Add;
use std::time::Duration;

/// A point in virtual time (nanoseconds since the start of the simulation).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
pub struct SimInstant(u64);

impl SimInstant {
    /// Start of the simulation.
    pub const ZERO: Self = Self(0);

    /// Nanoseconds since start.
    #[must_use]
    pub const fn as_nanos(self) -> u64 {
        self.0
    }

    /// Time elapsed since `earlier` (saturating).
    #[must_use]
    pub fn duration_since(self, earlier: Self) -> Duration {
        Duration::from_nanos(self.0.saturating_sub(earlier.0))
    }
}

impl Add<Duration> for SimInstant {
    type Output = Self;
    fn add(self, d: Duration) -> Self {
        let nanos = u64::try_from(d.as_nanos()).unwrap_or(u64::MAX);
        Self(self.0.saturating_add(nanos))
    }
}

/// A discrete event queue ordered by time; ties are broken by insertion order so the
/// simulation is deterministic.
#[derive(Debug)]
pub struct EventQueue<E> {
    heap: BinaryHeap<Reverse<(SimInstant, u64, Slot<E>)>>,
    seq: u64,
    now: SimInstant,
}

/// Wrapper so events don't need `Ord`; ordering uses only time and sequence number.
#[derive(Debug)]
struct Slot<E>(E);

impl<E> PartialEq for Slot<E> {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}
impl<E> Eq for Slot<E> {}
impl<E> PartialOrd for Slot<E> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl<E> Ord for Slot<E> {
    fn cmp(&self, _: &Self) -> std::cmp::Ordering {
        std::cmp::Ordering::Equal
    }
}

impl<E> Default for EventQueue<E> {
    fn default() -> Self {
        Self {
            heap: BinaryHeap::new(),
            seq: 0,
            now: SimInstant::ZERO,
        }
    }
}

impl<E> EventQueue<E> {
    /// Empty queue at time zero.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Current virtual time (time of the last popped event).
    #[must_use]
    pub fn now(&self) -> SimInstant {
        self.now
    }

    /// Schedules `event` at `at` (clamped to now: no events in the past).
    pub fn schedule(&mut self, at: SimInstant, event: E) {
        let at = at.max(self.now);
        self.heap.push(Reverse((at, self.seq, Slot(event))));
        self.seq += 1;
    }

    /// Schedules `event` after `delay`.
    pub fn schedule_in(&mut self, delay: Duration, event: E) {
        self.schedule(self.now + delay, event);
    }

    /// Pops the next event and advances time to it.
    pub fn pop(&mut self) -> Option<(SimInstant, E)> {
        let Reverse((at, _, Slot(e))) = self.heap.pop()?;
        self.now = at;
        Some((at, e))
    }

    /// Number of pending events.
    #[must_use]
    pub fn len(&self) -> usize {
        self.heap.len()
    }

    /// True if no events are pending.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordered_by_time_then_insertion() {
        let mut q = EventQueue::new();
        q.schedule(SimInstant::ZERO + Duration::from_millis(5), "b");
        q.schedule(SimInstant::ZERO + Duration::from_millis(1), "a");
        q.schedule(SimInstant::ZERO + Duration::from_millis(5), "c");
        let order: Vec<_> = std::iter::from_fn(|| q.pop().map(|(_, e)| e)).collect();
        assert_eq!(order, ["a", "b", "c"]);
        assert_eq!(q.now().as_nanos(), 5_000_000);
    }
}
