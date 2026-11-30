use std::collections::{BTreeMap, VecDeque};
use std::net::IpAddr;
use std::time::{Duration, Instant};

pub(super) const WINDOW: Duration = Duration::from_secs(1);
/// Maximum datagrams processed from a source IP in a rolling second.
pub const MAX_INCOMING_PER_SOURCE: usize = 8;
/// Maximum distinct source IPs admitted in a rolling second.
pub const MAX_INCOMING_SOURCES: usize = 1024;

#[derive(Debug, Default)]
pub(super) struct Sources {
    counts: BTreeMap<IpAddr, usize>,
    // At most MAX_INCOMING_PER_SOURCE * MAX_INCOMING_SOURCES entries.
    admitted: VecDeque<(Instant, IpAddr)>,
}

impl Sources {
    pub(super) fn admit(&mut self, ip: IpAddr, now: Instant) -> bool {
        while let Some((_, expired)) = self
            .admitted
            .pop_front_if(|(at, _)| now.saturating_duration_since(*at) >= WINDOW)
        {
            if let Some(count) = self.counts.get_mut(&expired) {
                *count -= 1;
                if *count == 0 {
                    self.counts.remove(&expired);
                }
            }
        }
        if self.counts.len() == MAX_INCOMING_SOURCES && !self.counts.contains_key(&ip) {
            return false;
        }
        let count = self.counts.entry(ip).or_default();
        if *count == MAX_INCOMING_PER_SOURCE {
            return false;
        }
        *count += 1;
        self.admitted.push_back((now, ip));
        true
    }
}
