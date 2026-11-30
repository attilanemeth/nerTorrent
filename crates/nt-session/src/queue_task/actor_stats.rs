//! Queue inputs published by a torrent actor, with a wake after publication or closure.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{Notify, watch};

use super::Snap;
use crate::stats::TorrentStats;

/// Observe before the cap, leaving headroom for ordinary timer and scheduler latency.
pub(super) const OBSERVE_INTERVAL: Duration = Duration::from_secs(4);
const MAX_GAP: Duration = Duration::from_secs(5);

/// A session-local monotonic clock with long observation gaps capped at five seconds.
/// The queue owns the observations. Actors read the same clock at applied transitions
/// so coalesced publications preserve every completed seed interval.
#[derive(Clone, Copy, Debug)]
pub(super) struct Observation {
    pub(super) at: Instant,
    pub(super) elapsed: Duration,
}

impl Observation {
    pub(super) fn new(at: Instant) -> Self {
        Self {
            at,
            elapsed: Duration::ZERO,
        }
    }

    pub(super) fn elapsed_at(self, now: Instant) -> Duration {
        self.elapsed + now.saturating_duration_since(self.at).min(MAX_GAP)
    }

    pub(super) fn observe(&mut self, now: Instant) -> Duration {
        self.elapsed = self.elapsed_at(now);
        self.at = now;
        self.elapsed
    }
}

/// Elapsed queue seed time on this actor, in units of the session seed clock.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct SeedRun {
    pub(super) settled: Duration,
    pub(super) since: Option<Duration>,
}

impl SeedRun {
    pub(super) fn elapsed(self, now: Duration) -> Duration {
        self.settled
            + self
                .since
                .map_or(Duration::ZERO, |at| now.saturating_sub(at))
    }

    fn set_running(&mut self, running: bool, now: Duration) {
        if running {
            self.since.get_or_insert(now);
        } else {
            self.settled = self.elapsed(now);
            self.since = None;
        }
    }
}

/// The actor owns both the transition ledger and the only sender for its queue stats.
pub(crate) struct ActorStats {
    tx: Option<watch::Sender<Snap>>,
    clock: watch::Receiver<Observation>,
    wake: Arc<Notify>,
    seed: SeedRun,
}

impl ActorStats {
    pub(super) fn new(
        stats: &TorrentStats,
        clock: watch::Receiver<Observation>,
        wake: Arc<Notify>,
    ) -> Self {
        Self {
            tx: Some(watch::Sender::new(Snap::from(stats))),
            clock,
            wake,
            seed: SeedRun::default(),
        }
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<Snap> {
        self.sender().subscribe()
    }

    fn sender(&self) -> &watch::Sender<Snap> {
        self.tx.as_ref().expect("actor stats sender is live")
    }

    pub(crate) fn set_seeding(&mut self, running: bool) {
        if running != self.seed.since.is_some() {
            let clock = self.clock.borrow();
            let now = tokio::time::Instant::now().into_std();
            self.seed.set_running(running, clock.elapsed_at(now));
        }
    }

    pub(crate) fn snapshot(&self, stats: &TorrentStats, incoming: bool) -> Snap {
        Snap {
            seed: self.seed,
            incoming,
            ..Snap::from(stats)
        }
    }

    pub(crate) fn publish(&self, next: Snap) {
        let mut wake = false;
        self.sender().send_if_modified(|current| {
            if *current == next {
                return false;
            }
            wake = current.needs_wake(next);
            *current = next;
            true
        });
        if wake {
            self.wake.notify_one();
        }
    }

    pub(crate) fn publish_incoming(&self, incoming: bool) {
        if self.sender().send_if_modified(|current| {
            let changed = current.incoming != incoming;
            current.incoming = incoming;
            changed
        }) {
            self.wake.notify_one();
        }
    }
}

impl Drop for ActorStats {
    fn drop(&mut self) {
        self.set_seeding(false);
        if let Some(tx) = self.tx.take() {
            tx.send_if_modified(|current| {
                let changed = current.seed != self.seed;
                current.seed = self.seed;
                changed
            });
            drop(tx);
            self.wake.notify_one();
        }
    }
}
