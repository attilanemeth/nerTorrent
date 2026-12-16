//! Tracker observations for the seed queue, scoped to one live registration.

use std::sync::Arc;
use std::time::{Duration, Instant};

use nt_core::Id20;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use url::Url;

use super::MAX_TRACKERS;
use crate::queue::SwarmCounts;

const FRESH_FOR: Duration = Duration::from_secs(75 * 60);
const MAX_OBSERVATIONS: usize = 2 * MAX_TRACKERS;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Observation {
    counts: SwarmCounts,
    observed_at: Instant,
}

impl Observation {
    pub(crate) fn new(counts: SwarmCounts, observed_at: Instant) -> Self {
        Self {
            counts,
            observed_at,
        }
    }
}

pub(crate) type Snapshot = Arc<[Observation]>;

/// One subscription per tracker registration. Cancellation invalidates it even
/// before the torrent actor processes the network replacement.
#[derive(Debug)]
pub(crate) struct Source {
    receiver: watch::Receiver<Snapshot>,
    network_cancel: CancellationToken,
}

impl Source {
    pub(crate) fn new(
        receiver: watch::Receiver<Snapshot>,
        network_cancel: CancellationToken,
    ) -> Self {
        Self {
            receiver,
            network_cancel,
        }
    }

    pub(crate) fn counts_at(&self, now: Instant) -> Option<SwarmCounts> {
        let snapshot = self.receiver.borrow();
        if self.network_cancel.is_cancelled() {
            return None;
        }
        aggregate(&snapshot, now)
    }
}

fn aggregate(samples: &[Observation], now: Instant) -> Option<SwarmCounts> {
    samples
        .iter()
        .filter_map(|sample| {
            let age = now.checked_duration_since(sample.observed_at)?;
            (age < FRESH_FOR).then_some(sample.counts)
        })
        .reduce(max_counts)
}

pub(super) fn counts(seeders: Option<u32>, leechers: Option<u32>) -> Option<SwarmCounts> {
    Some(SwarmCounts {
        seeders: seeders?,
        leechers: leechers?,
    })
}

pub(super) fn max_counts(a: SwarmCounts, b: SwarmCounts) -> SwarmCounts {
    SwarmCounts {
        seeders: a.seeders.max(b.seeders),
        leechers: a.leechers.max(b.leechers),
    }
}

/// Only the driver updates the endpoint keys. The published value contains
/// at most two swarms' worth of counts and timestamps.
pub(super) struct Observations {
    entries: Vec<(Id20, Arc<Url>, Observation)>,
    sender: watch::Sender<Snapshot>,
}

impl Observations {
    pub(super) fn new(sender: watch::Sender<Snapshot>) -> Self {
        Self {
            entries: Vec::new(),
            sender,
        }
    }

    pub(super) fn record(&mut self, hash: Id20, url: &Arc<Url>, counts: SwarmCounts, now: Instant) {
        let sample = Observation::new(counts, now);
        if let Some((_, _, previous)) = self
            .entries
            .iter_mut()
            .find(|(h, u, _)| *h == hash && u == url)
        {
            if previous.observed_at > now {
                return;
            }
            *previous = sample;
        } else if self.entries.len() < MAX_OBSERVATIONS {
            self.entries.push((hash, Arc::clone(url), sample));
        } else {
            return;
        }
        self.publish();
    }

    pub(super) fn retain_urls(&mut self, keep: impl Fn(&Arc<Url>) -> bool) {
        let len = self.entries.len();
        self.entries.retain(|(_, url, _)| keep(url));
        if self.entries.len() != len {
            self.publish();
        }
    }

    pub(super) fn clear(&mut self) {
        self.retain_urls(|_| false);
    }

    fn publish(&self) {
        self.sender
            .send_replace(self.entries.iter().map(|(_, _, sample)| *sample).collect());
    }
}

#[cfg(test)]
mod tests;
