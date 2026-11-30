//! Delay-based congestion control using caller-supplied one-way delay samples.

use std::time::{Duration, Instant};

use crate::Config;

const BUCKET_INTERVAL: Duration = Duration::from_secs(120);
const BASE_BUCKETS: usize = 13;
const CURRENT_SAMPLES: usize = 3;
const SAMPLE_GAP: Duration = Duration::from_secs(1);

/// Byte-based LEDBAT congestion window.
///
/// With slow start enabled, the initial window is configurable (four MSS by
/// default). Each ACK that acknowledges payload with a filtered delay sample
/// adds the newly acknowledged bytes if the sender is congestion-window-limited.
/// Slow start ends when the filtered queueing delay exceeds 90% of the target,
/// or when the window reaches the slow-start threshold or local send limit.
/// Growth in slow start stops at those window limits.
///
/// In congestion avoidance, each payload ACK changes the window by
/// `gain * ((target - delay) / target) * (acked / cwnd)`. Positive changes
/// require a congestion-window-limited sender and are capped at `gain` bytes
/// per RTT. A sender limited by the application or peer window can still shrink.
///
/// Fast loss detection replaces the ACK adjustment with a reduction to half
/// the current window (at least one MSS), sets that value as the slow-start
/// threshold, and enters congestion avoidance. A retransmission timeout sets
/// the same threshold, resets the window to one MSS, and restarts slow start
/// if it is enabled and the threshold is above one MSS. With slow start
/// disabled, the connection starts at one MSS in congestion avoidance. The
/// window is always bounded by one MSS and the local send limit (at least one MSS).
#[derive(Debug, Clone)]
pub struct Ledbat {
    target_us: f64,
    gain: f64,
    mss: usize,
    send_limit: usize,
    cwnd: f64,
    ssthresh: f64,
    slow_start_enabled: bool,
    in_slow_start: bool,
    delay: DelayHistory,
    growth_epoch: Option<Instant>,
    growth: f64,
}

impl Ledbat {
    /// Starts with the default slow-start settings and the specified byte and delay limits.
    pub fn new(target: Duration, gain: u32, mss: usize, send_limit: usize) -> Self {
        Self::from_config(&Config {
            target_delay: target,
            gain,
            max_payload_size: mss,
            send_buffer_bytes: send_limit,
            ..Config::default()
        })
    }

    pub(crate) fn from_config(config: &Config) -> Self {
        let mss = config.max_payload_size.max(1);
        let send_limit = config.send_buffer_bytes;
        let initial_cwnd = if config.slow_start {
            mss.saturating_mul(config.initial_cwnd_mss.max(1))
                .min(send_limit.max(mss))
        } else {
            mss
        };
        Self {
            target_us: config.target_delay.as_micros().max(1) as f64,
            gain: f64::from(config.gain),
            mss,
            send_limit,
            cwnd: initial_cwnd as f64,
            ssthresh: f64::INFINITY,
            slow_start_enabled: config.slow_start,
            in_slow_start: config.slow_start && initial_cwnd < send_limit,
            delay: DelayHistory::default(),
            growth_epoch: None,
            growth: 0.0,
        }
    }

    /// Returns the congestion window in payload bytes, rounded down.
    pub fn cwnd(&self) -> usize {
        self.cwnd as usize
    }

    /// Returns the most recent filtered queueing delay.
    pub fn queue_delay(&self) -> Option<Duration> {
        self.delay
            .queue_delay()
            .map(|delay| Duration::from_micros(u64::from(delay)))
    }

    /// Records a wrapping one-way delay sample in microseconds.
    pub fn observe_delay(&mut self, now: Instant, sample: u32) {
        self.delay.observe(now, sample);
    }

    /// Applies the congestion adjustment for newly acknowledged payload bytes.
    ///
    /// Set `window_limited` when the sender had enough data and receiver credit
    /// to fill the congestion window.
    pub fn on_ack(&mut self, now: Instant, rtt: Duration, acked: usize, window_limited: bool) {
        let Some(delay) = self.delay.queue_delay() else {
            return;
        };
        if acked == 0 {
            return;
        }
        let limit = self.send_limit.max(self.mss) as f64;
        if self.in_slow_start {
            let threshold = self.ssthresh.min(limit);
            if f64::from(delay) <= self.target_us * 0.9 && self.cwnd < threshold {
                if window_limited {
                    self.cwnd = (self.cwnd + acked as f64).min(threshold);
                    self.in_slow_start = self.cwnd < threshold;
                }
                return;
            }
            self.in_slow_start = false;
        }

        if self.growth_epoch.is_none_or(|epoch| {
            now.saturating_duration_since(epoch) >= rtt.max(Duration::from_millis(1))
        }) {
            self.growth_epoch = Some(now);
            self.growth = 0.0;
        }

        let off_target = self.target_us - f64::from(delay);
        let mut change = self.gain * (off_target / self.target_us) * (acked as f64 / self.cwnd);
        if change > 0.0 {
            if !window_limited {
                return;
            }
            change = change.min(self.gain - self.growth);
        }
        let updated = (self.cwnd + change).clamp(self.mss as f64, limit);
        self.growth += (updated - self.cwnd).max(0.0);
        self.cwnd = updated;
    }

    /// Halves the congestion window after fast loss detection, down to one MSS.
    pub fn on_loss(&mut self) {
        self.ssthresh = (self.cwnd / 2.0).max(self.mss as f64);
        self.cwnd = self.ssthresh;
        self.in_slow_start = false;
    }

    /// Collapses the congestion window to one MSS and restarts slow start when enabled.
    pub fn on_timeout(&mut self) {
        self.ssthresh = (self.cwnd / 2.0).max(self.mss as f64);
        self.cwnd = self.mss as f64;
        self.in_slow_start = self.slow_start_enabled && self.cwnd < self.ssthresh;
    }

    pub(crate) fn set_mss(&mut self, mss: usize) {
        self.mss = mss;
        self.cwnd = self.cwnd.clamp(mss as f64, self.send_limit.max(mss) as f64);
    }
}

#[derive(Debug, Clone, Default)]
struct DelayHistory {
    buckets: [Option<u32>; BASE_BUCKETS],
    current: [Option<u32>; CURRENT_SAMPLES],
    bucket_start: Option<Instant>,
    bucket: usize,
    sample_index: usize,
    last_sample: Option<Instant>,
}

impl DelayHistory {
    fn observe(&mut self, now: Instant, sample: u32) {
        if self
            .last_sample
            .is_some_and(|last| now.saturating_duration_since(last) > SAMPLE_GAP)
        {
            self.current.fill(None);
        }
        self.last_sample = Some(now);
        let start = *self.bucket_start.get_or_insert(now);
        let elapsed = now.saturating_duration_since(start);
        let buckets = elapsed.as_secs() / BUCKET_INTERVAL.as_secs();
        if buckets > 0 {
            let remainder = Duration::new(
                elapsed.as_secs() % BUCKET_INTERVAL.as_secs(),
                elapsed.subsec_nanos(),
            );
            self.bucket_start = now.checked_sub(remainder);
            if buckets >= BASE_BUCKETS as u64 {
                self.buckets.fill(None);
            } else {
                for _ in 0..buckets {
                    self.bucket = (self.bucket + 1) % BASE_BUCKETS;
                    self.buckets[self.bucket] = None;
                }
            }
        }
        self.buckets[self.bucket] =
            Some(self.buckets[self.bucket].map_or(sample, |previous| earlier(previous, sample)));
        self.current[self.sample_index] = Some(sample);
        self.sample_index = (self.sample_index + 1) % CURRENT_SAMPLES;
    }

    fn queue_delay(&self) -> Option<u32> {
        let base = self.buckets.iter().flatten().copied().reduce(earlier)?;
        self.current
            .iter()
            .flatten()
            .map(|sample| (sample.wrapping_sub(base) as i32).max(0) as u32)
            .min()
    }
}

fn earlier(a: u32, b: u32) -> u32 {
    if (a.wrapping_sub(b) as i32) <= 0 {
        a
    } else {
        b
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn congestion_window_grows_shrinks_and_collapses() {
        let now = Instant::now();
        let rtt = Duration::from_millis(100);
        let mut cc = Ledbat::from_config(&Config {
            slow_start: false,
            max_payload_size: 1200,
            ..Config::default()
        });
        cc.observe_delay(now, 10_000);
        cc.on_ack(now, rtt, 1200, false);
        assert_eq!(cc.cwnd(), 1200);
        cc.on_ack(now, rtt, 1200, true);
        assert_eq!(cc.cwnd(), 4200);
        cc.on_ack(now, rtt, 4200, true);
        assert_eq!(cc.cwnd(), 4200);
        for _ in 0..3 {
            cc.observe_delay(now + rtt, 160_000);
        }
        cc.on_ack(now + rtt, rtt, 4200, true);
        assert_eq!(cc.cwnd(), 2700);
        cc.on_loss();
        assert_eq!(cc.cwnd(), 1350);
        cc.on_timeout();
        assert_eq!(cc.cwnd(), 1200);
        assert!(!cc.in_slow_start);
    }

    #[test]
    fn slow_start_doubles_when_window_limited_and_exits_on_filtered_delay() {
        let now = Instant::now();
        let rtt = Duration::from_millis(100);
        let config = Config {
            initial_cwnd_mss: 3,
            max_payload_size: 1000,
            ..Config::default()
        };
        let mut cc = Ledbat::from_config(&config);
        assert_eq!(cc.cwnd(), 3000);
        cc.observe_delay(now, 10_000);
        cc.on_ack(now, rtt, 3000, false);
        assert_eq!(cc.cwnd(), 3000);
        for _ in 0..3 {
            cc.on_ack(now, rtt, 1000, true);
        }
        assert_eq!(cc.cwnd(), 6000);

        let now = now + rtt;
        cc.observe_delay(now, 101_000);
        cc.on_ack(now, rtt, 1000, true);
        assert_eq!(cc.cwnd(), 7000);
        for _ in 0..2 {
            cc.observe_delay(now, 101_000);
        }
        cc.on_ack(now, rtt, 1000, true);
        assert!(!cc.in_slow_start);
        assert!(cc.cwnd() < 7100);
    }

    #[test]
    fn fast_loss_exits_and_timeout_restarts_slow_start_at_one_mss() {
        let now = Instant::now();
        let rtt = Duration::from_millis(100);
        let mut cc = Ledbat::new(rtt, 3000, 1000, 1024 * 1024);
        assert_eq!(cc.cwnd(), 4000);
        cc.observe_delay(now, 10_000);
        cc.on_ack(now, rtt, 4000, true);
        cc.on_ack(now + rtt, rtt, 8000, true);
        assert_eq!(cc.cwnd(), 16_000);

        cc.on_loss();
        assert_eq!(cc.cwnd(), 8000);
        assert_eq!(cc.ssthresh, 8000.0);
        assert!(!cc.in_slow_start);

        cc.on_timeout();
        assert_eq!(cc.cwnd(), 1000);
        assert_eq!(cc.ssthresh, 4000.0);
        assert!(cc.in_slow_start);
        cc.on_ack(now + 2 * rtt, rtt, 1000, true);
        assert_eq!(cc.cwnd(), 2000);
        cc.on_ack(now + 3 * rtt, rtt, 3000, true);
        assert_eq!(cc.cwnd(), 4000);
        assert!(!cc.in_slow_start);
    }

    #[test]
    fn slow_start_respects_the_send_limit() {
        let now = Instant::now();
        let rtt = Duration::from_millis(100);
        let mut cc = Ledbat::new(rtt, 3000, 1000, 7000);
        cc.observe_delay(now, 10_000);
        cc.on_ack(now, rtt, 4000, true);
        assert_eq!(cc.cwnd(), 7000);
        assert!(!cc.in_slow_start);
        assert_eq!(Ledbat::new(rtt, 3000, 1000, 2000).cwnd(), 2000);
    }

    #[test]
    fn delay_wrap_and_bucket_expiry_preserve_the_baseline() {
        let now = Instant::now();
        let mut history = DelayHistory::default();
        history.observe(now, u32::MAX - 19);
        for _ in 0..3 {
            history.observe(now + BUCKET_INTERVAL, 30);
        }
        assert_eq!(history.queue_delay(), Some(50));
        for _ in 0..3 {
            history.observe(now + BUCKET_INTERVAL * BASE_BUCKETS as u32, 90);
        }
        assert_eq!(history.queue_delay(), Some(60));
        history.observe(now + BUCKET_INTERVAL * (2 * BASE_BUCKETS as u32), 120);
        assert_eq!(history.queue_delay(), Some(0));
    }
}
