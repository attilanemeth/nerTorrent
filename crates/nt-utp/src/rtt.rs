//! Round-trip time and retransmission timeout estimation.

use std::time::Duration;

/// BEP 29 smoothed RTT and mean deviation estimator.
#[derive(Debug, Clone)]
pub struct Rtt {
    estimates: Option<(Duration, Duration)>,
    min_timeout: Duration,
}

impl Default for Rtt {
    fn default() -> Self {
        Self::new(Duration::from_millis(500))
    }
}

impl Rtt {
    /// Creates an estimator with the supplied timeout floor.
    pub fn new(min_timeout: Duration) -> Self {
        Self {
            estimates: None,
            min_timeout,
        }
    }

    /// Updates both estimates with a sample from a packet sent exactly once.
    pub fn update(&mut self, sample: Duration) {
        let (rtt, variation) = match self.estimates {
            None => (sample, sample / 2),
            Some((rtt, variation)) => (
                weighted(rtt, sample, 8),
                weighted(variation, rtt.abs_diff(sample), 4),
            ),
        };
        self.estimates = Some((rtt, variation));
    }

    /// Returns the smoothed round-trip time once sampled.
    pub fn rtt(&self) -> Option<Duration> {
        self.estimates.map(|(rtt, _)| rtt)
    }

    /// Returns the smoothed absolute RTT deviation once sampled.
    pub fn rtt_var(&self) -> Option<Duration> {
        self.estimates.map(|(_, variance)| variance)
    }

    /// Returns max(SRTT + 4 × deviation, minimum), initially at least one second.
    pub fn rto(&self) -> Duration {
        let estimate = self
            .estimates
            .map_or(Duration::from_secs(1), |(rtt, variation)| {
                rtt.saturating_add(variation.saturating_mul(4))
            });
        estimate.max(self.min_timeout)
    }
}

fn weighted(old: Duration, sample: Duration, divisor: u32) -> Duration {
    let delta = old.abs_diff(sample) / divisor;
    if sample >= old {
        old + delta
    } else {
        old - delta
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn estimates_in_bep_order_and_respects_floor() {
        let ms = Duration::from_millis;
        let mut rtt = Rtt::default();
        assert_eq!(rtt.rto(), ms(1000));
        rtt.update(ms(400));
        assert_eq!(rtt.rtt(), Some(ms(400)));
        assert_eq!(rtt.rtt_var(), Some(ms(200)));
        assert_eq!(rtt.rto(), ms(1200));
        rtt.update(ms(200));
        assert_eq!(rtt.rtt(), Some(ms(375)));
        assert_eq!(rtt.rtt_var(), Some(ms(200)));
        assert_eq!(rtt.rto(), ms(1175));

        let mut small = Rtt::default();
        small.update(ms(10));
        assert_eq!(small.rto(), ms(500));
    }
}
