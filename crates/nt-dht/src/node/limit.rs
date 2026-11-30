use std::{
    collections::{BTreeMap, btree_map::Entry},
    net::IpAddr,
    time::{Duration, Instant},
};

/// Default maximum simultaneous replies admitted for one source IP.
pub const REPLY_BURST: u32 = 16;
/// Default sustained replies per second admitted for one source IP.
pub const REPLIES_PER_SECOND: u32 = 8;
const TOKEN: u64 = 1_000_000_000;

/// Query admission budgets for a DHT node.
#[derive(Debug, Clone, Copy)]
pub struct QueryRates {
    /// Maximum source IPs tracked at once. Default: 4096.
    pub sources: usize,
    /// Sustained queries per second for one source IP. Default: eight.
    pub per_source_per_second: u32,
    /// Max query burst for one source IP. Default: 16. Zero disables queries.
    pub per_source_burst: u32,
    /// Sustained queries per second across all source IPs. Default: 512.
    pub total_per_second: u32,
    /// Max query burst across all source IPs. Default: 512. Zero disables queries.
    pub total_burst: u32,
}

impl Default for QueryRates {
    fn default() -> Self {
        Self {
            sources: 4096,
            per_source_per_second: REPLIES_PER_SECOND,
            per_source_burst: REPLY_BURST,
            total_per_second: 512,
            total_burst: 512,
        }
    }
}

pub(super) enum Admission {
    NewSource,
    ExistingSource,
}

#[derive(Debug)]
pub(super) struct ReplyLimiter {
    sources: BTreeMap<IpAddr, Bucket>,
    last_cleanup: Instant,
    total: Bucket,
    limits: QueryRates,
}

impl ReplyLimiter {
    pub fn new(now: Instant, limits: QueryRates) -> Self {
        Self {
            sources: BTreeMap::new(),
            last_cleanup: now,
            total: Bucket::full(limits.total_burst, now),
            limits,
        }
    }

    pub(super) fn restrict_to(&mut self, other: QueryRates) {
        let limits = self.limits;
        *self = Self::new(
            self.last_cleanup,
            QueryRates {
                sources: limits.sources.min(other.sources),
                per_source_per_second: limits
                    .per_source_per_second
                    .min(other.per_source_per_second),
                per_source_burst: limits.per_source_burst.min(other.per_source_burst),
                total_per_second: limits.total_per_second.min(other.total_per_second),
                total_burst: limits.total_burst.min(other.total_burst),
            },
        );
    }

    pub fn admit(&mut self, ip: IpAddr, now: Instant) -> Option<Admission> {
        if self.limits.per_source_burst == 0 {
            return None;
        }
        self.total
            .refill(now, self.limits.total_per_second, self.limits.total_burst);
        if self.total.credit < TOKEN {
            return None;
        }
        if self.sources.len() >= self.limits.sources && !self.sources.contains_key(&ip) {
            self.cleanup(now);
            if self.sources.len() >= self.limits.sources {
                return None;
            }
        }
        let admission = match self.sources.entry(ip) {
            Entry::Occupied(mut entry) => {
                let bucket = entry.get_mut();
                bucket.refill(
                    now,
                    self.limits.per_source_per_second,
                    self.limits.per_source_burst,
                );
                if bucket.credit < TOKEN {
                    return None;
                }
                bucket.credit -= TOKEN;
                Admission::ExistingSource
            }
            Entry::Vacant(entry) => {
                let mut bucket = Bucket::full(self.limits.per_source_burst, now);
                bucket.credit -= TOKEN;
                entry.insert(bucket);
                Admission::NewSource
            }
        };
        self.total.credit -= TOKEN;
        Some(admission)
    }

    pub fn refund(&mut self, ip: IpAddr, admission: Admission) {
        self.total.refund(self.limits.total_burst);
        match admission {
            Admission::NewSource => {
                self.sources.remove(&ip);
            }
            Admission::ExistingSource => {
                if let Some(bucket) = self.sources.get_mut(&ip) {
                    bucket.refund(self.limits.per_source_burst);
                }
            }
        }
    }

    pub fn cleanup(&mut self, now: Instant) {
        let rate = u64::from(self.limits.per_source_per_second);
        if rate == 0 || now.saturating_duration_since(self.last_cleanup) < Duration::from_secs(1) {
            return;
        }
        self.last_cleanup = now;
        let expiry =
            Duration::from_nanos((u64::from(self.limits.per_source_burst) * TOKEN).div_ceil(rate));
        self.sources
            .retain(|_, bucket| now.saturating_duration_since(bucket.last_update) < expiry);
    }
}

#[derive(Debug)]
struct Bucket {
    credit: u64,
    last_update: Instant,
}

impl Bucket {
    fn full(burst: u32, now: Instant) -> Self {
        Self {
            credit: u64::from(burst) * TOKEN,
            last_update: now,
        }
    }

    fn refill(&mut self, now: Instant, rate: u32, burst: u32) {
        let elapsed = now.saturating_duration_since(self.last_update);
        let refill = u64::try_from(elapsed.as_nanos() * u128::from(rate)).unwrap_or(u64::MAX);
        self.credit = self
            .credit
            .saturating_add(refill)
            .min(u64::from(burst) * TOKEN);
        self.last_update = self.last_update.max(now);
    }

    fn refund(&mut self, burst: u32) {
        self.credit = (self.credit + TOKEN).min(u64::from(burst) * TOKEN);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_table_burst_and_global_burst_are_bounded_and_refill() {
        let now = Instant::now();
        let a = [192, 0, 2, 1].into();
        let b = [192, 0, 2, 2].into();
        let c = [192, 0, 2, 3].into();
        let limits = QueryRates {
            sources: 2,
            per_source_per_second: 2,
            per_source_burst: 2,
            total_per_second: 4,
            total_burst: 3,
        };
        let mut limiter = ReplyLimiter::new(now, limits);
        assert!(limiter.admit(a, now).is_some());
        assert!(limiter.admit(a, now).is_some());
        assert!(limiter.admit(a, now).is_none());
        assert!(limiter.admit(b, now).is_some());
        assert!(limiter.admit(b, now).is_none());
        let half = now + Duration::from_millis(500);
        assert!(limiter.admit(c, half).is_none());
        assert!(limiter.admit(a, half).is_some());
        let later = now + Duration::from_secs(2);
        assert!(limiter.admit(c, later).is_some());
        assert_eq!(limiter.sources.len(), 1);
    }
}
