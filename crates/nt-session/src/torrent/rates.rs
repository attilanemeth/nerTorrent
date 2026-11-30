//! Rates derived from the torrent's cumulative payload counters.

use std::time::{Duration, Instant};

const MIN_SAMPLE_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Debug)]
pub(super) struct TransferRates {
    sampled_at: Instant,
    pub(super) down: Direction,
    pub(super) up: Direction,
}

impl TransferRates {
    pub(super) fn new(now: Instant) -> Self {
        Self {
            sampled_at: now,
            down: Direction::default(),
            up: Direction::default(),
        }
    }

    pub(super) fn sample(&mut self, now: Instant, downloaded: u64, uploaded: u64) {
        let elapsed = now.saturating_duration_since(self.sampled_at);
        if elapsed < MIN_SAMPLE_INTERVAL {
            return;
        }
        self.sampled_at = now;
        self.down.sample(downloaded, elapsed);
        self.up.sample(uploaded, elapsed);
    }
}

#[derive(Debug, Default)]
pub(super) struct Direction {
    total: u64,
    rate: u64,
}

impl Direction {
    fn sample(&mut self, total: u64, elapsed: Duration) {
        let delta = total.saturating_sub(self.total);
        self.total = total;
        let rate = u128::from(delta) * Duration::from_secs(1).as_nanos() / elapsed.as_nanos();
        self.rate = u64::try_from(rate).unwrap_or(u64::MAX);
    }

    /// Invalidate the rate when the last source for this direction disconnects.
    pub(super) fn clear(&mut self, total: u64) {
        *self = Self { total, rate: 0 };
    }

    pub(super) fn bytes_per_second(&self) -> u64 {
        self.rate
    }
}
