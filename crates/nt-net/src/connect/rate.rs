use std::time::{Duration, Instant};

/// Integer credit in billionths of a token. Each elapsed nanosecond earns
/// `rate` units, so fractional credit is preserved across calls.
const TOKEN: u128 = 1_000_000_000;

#[derive(Debug)]
pub(super) struct TokenBucket {
    rate: u128,
    capacity: u128,
    credit: u128,
    now: Option<Instant>,
}

impl TokenBucket {
    pub fn new(rate: u32, burst: u32) -> Self {
        let capacity = u128::from(burst) * TOKEN;
        Self {
            rate: u128::from(rate),
            capacity,
            credit: capacity,
            now: None,
        }
    }

    pub fn advance(&mut self, now: Instant) -> Instant {
        if let Some(previous) = self.now {
            if now <= previous {
                return previous;
            }
            let earned = now.duration_since(previous).as_nanos() * self.rate;
            self.credit = (self.credit + earned).min(self.capacity);
        }
        self.now = Some(now);
        now
    }

    pub fn now(&self) -> Option<Instant> {
        self.now
    }

    pub fn has_token(&self) -> bool {
        self.rate != 0 && self.credit >= TOKEN
    }

    pub fn consume(&mut self) {
        self.credit -= TOKEN;
    }

    pub fn next_token(&self) -> Option<Instant> {
        let now = self.now?;
        if self.rate == 0 || self.capacity == 0 {
            return None;
        }
        let nanos = TOKEN.saturating_sub(self.credit).div_ceil(self.rate);
        now.checked_add(Duration::from_nanos(nanos as u64))
    }
}
