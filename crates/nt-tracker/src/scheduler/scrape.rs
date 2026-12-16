use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::Arc;
use std::time::{Duration, Instant};

use nt_core::{Id20, SwarmKind};
use url::Url;

use crate::udp::MAX_SCRAPE_HASHES;
use crate::udp_client::UdpTrackerError;
use crate::{ScrapeEntry, ScrapeResponse, TrackerError, policy::log_origin};

use super::{AnnounceScheduler, ScrapeJob, TrackerKey, torrent::Swarm};

const MAX_RETRY_EXPONENT: u32 = 3;
/// Longest `min_request_interval` a tracker may impose (larger values are clamped, so a
/// hostile or buggy tracker can neither overflow the deadline nor disable scraping for good).
pub(crate) const MAX_MIN_REQUEST_INTERVAL: Duration = Duration::from_secs(24 * 3600);
/// Shortest scrape interval used, whatever the configuration says (zero still disables).
pub(crate) const MIN_SCRAPE_INTERVAL: Duration = Duration::from_secs(10);

/// The configured scrape interval with the floor applied; zero (disabled) stays zero.
pub(crate) fn effective_scrape_interval(configured: Duration) -> Duration {
    if configured.is_zero() {
        configured
    } else {
        configured.max(MIN_SCRAPE_INTERVAL)
    }
}

/// Swarm counts and their source. HTTP responses can omit either peer count.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScrapeCounts {
    /// Seeders, leechers and completed downloads from a scrape response.
    Scrape(ScrapeEntry),
    /// The tracker supplied counts in an announce response.
    Announce {
        /// Seeders, when reported.
        complete: Option<u32>,
        /// Leechers, when reported.
        incomplete: Option<u32>,
    },
}

/// The latest usable counts and when the scheduler received them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScrapeSample {
    /// Counts reported by the tracker.
    pub counts: ScrapeCounts,
    /// Time the response was applied.
    pub observed_at: Instant,
}

/// Scrape failure suitable for a status display.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ScrapeError {
    /// The request timed out.
    #[error("tracker scrape timed out")]
    Timeout,
    /// The tracker rejected the request.
    #[error("tracker rejected the scrape")]
    Rejected,
    /// The response was malformed or exceeded a limit.
    #[error("invalid tracker scrape response")]
    InvalidResponse,
    /// The response omitted this hash.
    #[error("tracker scrape omitted this torrent")]
    MissingEntry,
    /// The request failed locally or in transit.
    #[error("tracker scrape request failed")]
    RequestFailed,
}

impl From<&TrackerError> for ScrapeError {
    fn from(error: &TrackerError) -> Self {
        match error {
            TrackerError::Timeout => Self::Timeout,
            error if error.failure_reason().is_some() => Self::Rejected,
            TrackerError::InvalidResponse(_)
            | TrackerError::ResponseTooLarge
            | TrackerError::ScrapeCountMismatch { .. } => Self::InvalidResponse,
            _ => Self::RequestFailed,
        }
    }
}

impl From<&UdpTrackerError> for ScrapeError {
    fn from(error: &UdpTrackerError) -> Self {
        match error {
            UdpTrackerError::Timeout => Self::Timeout,
            UdpTrackerError::TrackerFailure(_) => Self::Rejected,
            UdpTrackerError::Protocol(error) => error.into(),
            _ => Self::RequestFailed,
        }
    }
}

/// One swarm's cached scrape status for a tracker.
#[derive(Clone, Copy)]
pub struct ScrapeView<'a> {
    /// Tracker announce URL, as exposed by the announce scheduler.
    pub url: &'a Url,
    /// Latest reported stats. A scrape takes precedence over announce counts once received.
    pub sample: Option<ScrapeSample>,
    /// Most recent scrape failure for this hash, cleared by a successful scrape.
    pub last_error: Option<ScrapeError>,
    /// When the next scrape is eligible. `None` if there is no scheduled scrape.
    pub next_scrape: Option<Instant>,
}

impl fmt::Debug for ScrapeView<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScrapeView")
            .field("origin", &log_origin(self.url))
            .field("sample", &self.sample)
            .field("last_error", &self.last_error)
            .field("next_scrape", &self.next_scrape)
            .finish()
    }
}

// The wire can address a hash only once per endpoint. Keep a separate subscription
// for each tracker/swarm, including those that may resume after a pause or failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Subscription {
    Suspended,
    Active,
    Pending,
}

#[derive(Debug, Default)]
struct HashSchedule {
    subscribers: BTreeMap<TrackerKey, Subscription>,
    active_subscribers: usize,
    next: Option<Instant>,
    sent_at: Option<Instant>,
    missing_replies: u32,
}

#[derive(Debug, Default)]
struct Endpoint {
    deadlines: BTreeSet<(Instant, Id20)>,
    hashes: HashMap<Id20, HashSchedule>,
    last_dispatch: Option<Instant>,
    // Dispatch time of the request that supplied the minimum, followed by that minimum.
    min_interval: Option<(Instant, Duration)>,
    retry: Option<(Instant, Duration)>,
    request_failures: u32,
}

impl Endpoint {
    fn schedule(&mut self, hash: Id20, next: Option<Instant>) {
        let Some(schedule) = self.hashes.get_mut(&hash) else {
            return;
        };
        if let Some(previous) = std::mem::replace(&mut schedule.next, next) {
            self.deadlines.remove(&(previous, hash));
        }
        if let Some(next) = next {
            self.deadlines.insert((next, hash));
        }
    }

    fn deactivate(&mut self, hash: Id20, key: TrackerKey, remove: bool) {
        let Some(schedule) = self.hashes.get_mut(&hash) else {
            return;
        };
        let Some(subscription) = schedule.subscribers.get_mut(&key) else {
            return;
        };
        if *subscription != Subscription::Suspended {
            schedule.active_subscribers -= 1;
            *subscription = Subscription::Suspended;
        }
        if remove {
            schedule.subscribers.remove(&key);
        }
        if schedule.active_subscribers == 0 {
            schedule.sent_at = None;
            let empty = schedule.subscribers.is_empty();
            self.schedule(hash, None);
            if empty {
                self.hashes.remove(&hash);
            }
        }
    }

    fn request_deadline(&self, when: Instant) -> Option<Instant> {
        let mut when = when;
        if let Some(sent_at) = self.last_dispatch
            && let Some((_, minimum)) = self.min_interval
        {
            when = when.max(sent_at.checked_add(minimum)?);
        }
        if let Some((failed_at, delay)) = self.retry {
            when = when.max(failed_at.checked_add(delay)?);
        }
        Some(when)
    }

    fn deadline(&self) -> Option<Instant> {
        self.request_deadline(self.deadlines.first()?.0)
    }
}

#[derive(Debug, Default)]
pub(super) struct Scrapes {
    endpoints: HashMap<Arc<Url>, Endpoint>,
    heads: BTreeSet<(Instant, Arc<Url>)>,
}

impl Scrapes {
    fn update(&mut self, url: &Arc<Url>, update: impl FnOnce(&mut Endpoint)) {
        let Some(endpoint) = self.endpoints.get_mut(url) else {
            return;
        };
        let old = endpoint.deadline();
        update(endpoint);
        let new = endpoint.deadline();
        if old != new {
            if let Some(old) = old {
                self.heads.remove(&(old, Arc::clone(url)));
            }
            if let Some(new) = new {
                self.heads.insert((new, Arc::clone(url)));
            }
        }
        if endpoint.hashes.is_empty() {
            self.endpoints.remove(url);
        }
    }

    pub fn enroll(
        &mut self,
        url: &Arc<Url>,
        hash: Id20,
        key: TrackerKey,
        now: Instant,
        interval: Duration,
    ) {
        self.endpoints.entry(Arc::clone(url)).or_default();
        self.update(url, |endpoint| {
            let schedule = endpoint.hashes.entry(hash).or_default();
            let subscription = schedule
                .subscribers
                .entry(key)
                .or_insert(Subscription::Suspended);
            if *subscription != Subscription::Suspended {
                return;
            }
            *subscription = Subscription::Active;
            schedule.active_subscribers += 1;
            if schedule.active_subscribers == 1 {
                schedule.missing_replies = 0;
                // Join the next future batch so staggered announces can share a scrape.
                let when = endpoint
                    .deadline()
                    .filter(|&when| when > now)
                    .or_else(|| {
                        endpoint
                            .deadlines
                            .range((Excluded((now, Id20([u8::MAX; 20]))), Unbounded))
                            .next()
                            .map(|&(when, _)| when)
                    })
                    .or_else(|| now.checked_add(interval));
                endpoint.schedule(hash, when);
            }
        });
    }

    pub fn remap_subscriptions<'a>(
        &mut self,
        hash: Id20,
        moves: impl Iterator<Item = (&'a Url, TrackerKey, TrackerKey)>,
    ) {
        // Vacate every old index before inserting, so retained URLs can swap indices.
        // Moving the entries directly preserves the hash's counts and scrape schedule.
        let moved: Vec<_> = moves
            .filter_map(|(url, from, to)| {
                let schedule = self.endpoints.get_mut(url)?.hashes.get_mut(&hash)?;
                let subscription = schedule.subscribers.remove(&from)?;
                Some((url, to, subscription))
            })
            .collect();
        for (url, to, subscription) in moved {
            let schedule = self
                .endpoints
                .get_mut(url)
                .and_then(|endpoint| endpoint.hashes.get_mut(&hash))
                .expect("remap retains the scrape schedule");
            schedule.subscribers.insert(to, subscription);
        }
    }

    pub fn suspend(&mut self, url: &Arc<Url>, hash: Id20, key: TrackerKey) {
        self.update(url, |endpoint| endpoint.deactivate(hash, key, false));
    }

    pub fn remove(&mut self, url: &Arc<Url>, hash: Id20, key: TrackerKey) {
        self.update(url, |endpoint| endpoint.deactivate(hash, key, true));
    }

    fn first_eligible(&self, eligible: impl Fn(&Url) -> bool) -> Option<&(Instant, Arc<Url>)> {
        self.heads.iter().find(|(_, url)| eligible(url))
    }

    pub fn poll(
        &mut self,
        now: Instant,
        interval: Duration,
        eligible: impl Fn(&Url) -> bool,
    ) -> Option<ScrapeJob> {
        let (when, url) = self.first_eligible(eligible)?;
        if *when > now {
            return None;
        }
        let url = Arc::clone(url);
        let mut info_hashes = Vec::new();
        let next = now.checked_add(interval);
        self.update(&url, |endpoint| {
            while info_hashes.len() < MAX_SCRAPE_HASHES {
                let Some(&(_, hash)) = endpoint.deadlines.first().filter(|(when, _)| *when <= now)
                else {
                    break;
                };
                endpoint.schedule(hash, next);
                if let Some(schedule) = endpoint.hashes.get_mut(&hash) {
                    schedule.sent_at = Some(now);
                    for subscription in schedule.subscribers.values_mut() {
                        if *subscription != Subscription::Suspended {
                            *subscription = Subscription::Pending;
                        }
                    }
                }
                info_hashes.push(hash);
            }
            endpoint.last_dispatch = Some(now);
        });
        Some(ScrapeJob { url, info_hashes })
    }

    pub fn next_deadline(&self, eligible: impl Fn(&Url) -> bool) -> Option<Instant> {
        self.first_eligible(eligible).map(|&(when, _)| when)
    }

    fn next_for(&self, url: &Url, hash: Id20) -> Option<Instant> {
        let endpoint = self.endpoints.get(url)?;
        endpoint.request_deadline(endpoint.hashes.get(&hash)?.next?)
    }
}

impl AnnounceScheduler {
    /// The torrent, wire hash and configured tracker URL of each pending subscriber to a batch.
    pub fn scrape_subscribers<'a>(
        &'a self,
        job: &'a ScrapeJob,
        sent_at: Instant,
    ) -> impl Iterator<Item = (Id20, Id20, &'a Arc<Url>)> + 'a {
        job.info_hashes.iter().flat_map(move |&hash| {
            self.scrapes
                .endpoints
                .get(&job.url)
                .and_then(|endpoint| endpoint.hashes.get(&hash))
                .filter(|schedule| schedule.sent_at == Some(sent_at))
                .into_iter()
                .flat_map(move |schedule| {
                    schedule
                        .subscribers
                        .iter()
                        .filter_map(move |(key, subscription)| {
                            if *subscription != Subscription::Pending {
                                return None;
                            }
                            let tracker = self
                                .torrents
                                .get(&key.swarm.torrent)?
                                .swarms
                                .get(key.swarm.index)?
                                .trackers
                                .get(key.index)?;
                            Some((key.swarm.torrent, hash, &tracker.url))
                        })
                })
        })
    }

    /// Iterate over the primary swarm's trackers and cached counts, keyed by announce URL.
    /// An unknown torrent yields an empty iterator.
    pub fn scrape_state(&self, id: Id20) -> impl Iterator<Item = ScrapeView<'_>> {
        self.scrape_views(
            self.torrents
                .get(&id)
                .and_then(|torrent| torrent.swarms.first()),
        )
    }

    /// Iterate over the cached tracker counts for one swarm of a torrent registered
    /// with an [nt_core::InfoHash]. An unknown torrent or swarm yields an empty iterator.
    pub fn scrape_state_for_swarm(
        &self,
        id: Id20,
        kind: SwarmKind,
    ) -> impl Iterator<Item = ScrapeView<'_>> {
        self.scrape_views(
            self.torrents
                .get(&id)
                .and_then(|torrent| torrent.swarms.iter().find(|swarm| swarm.kind == Some(kind))),
        )
    }

    fn scrape_views<'a>(
        &'a self,
        swarm: Option<&'a Swarm>,
    ) -> impl Iterator<Item = ScrapeView<'a>> {
        swarm.into_iter().flat_map(move |swarm| {
            swarm.trackers.iter().map(move |tracker| ScrapeView {
                url: &tracker.url,
                sample: tracker.scrape_sample,
                last_error: tracker.scrape_error,
                next_scrape: if tracker.scraping {
                    tracker
                        .scrape_url
                        .as_deref()
                        .and_then(|url| self.scrapes.next_for(url, swarm.id))
                } else {
                    None
                },
            })
        })
    }

    /// Apply a scrape outcome. Pass the batch and the exact instant supplied to
    /// [Self::poll_scrape]. Duplicate or superseded outcomes are ignored.
    ///
    /// Request failures back off the endpoint. An omitted entry backs off only its hash.
    /// Each failure doubles its retry interval, up to eight times the base interval.
    /// A successful reply resets the corresponding failure count. Samples survive failures.
    pub fn on_scrape_response(
        &mut self,
        job: ScrapeJob,
        sent_at: Instant,
        result: Result<&ScrapeResponse, ScrapeError>,
        now: Instant,
    ) {
        let entries =
            result.map(|response| response.entries.iter().copied().collect::<HashMap<_, _>>());
        let interval = effective_scrape_interval(self.config.scrape_interval);
        self.scrapes.update(&job.url, |endpoint| {
            let mut accepted = false;
            for hash in job.info_hashes {
                let Some(schedule) = endpoint.hashes.get_mut(&hash) else {
                    continue;
                };
                if schedule.sent_at != Some(sent_at) {
                    continue;
                }
                schedule.sent_at = None;
                let outcome = entries
                    .as_ref()
                    .map_err(|&error| error)
                    .and_then(|entries| {
                        entries.get(&hash).copied().ok_or(ScrapeError::MissingEntry)
                    });
                let mut received = false;
                for (key, subscription) in &mut schedule.subscribers {
                    if *subscription != Subscription::Pending {
                        continue;
                    }
                    *subscription = Subscription::Active;
                    let Some(tracker) = self
                        .torrents
                        .get_mut(&key.swarm.torrent)
                        .and_then(|torrent| torrent.swarms.get_mut(key.swarm.index))
                        .and_then(|swarm| swarm.trackers.get_mut(key.index))
                    else {
                        continue;
                    };
                    received = true;
                    match outcome {
                        Ok(entry) => {
                            tracker.scrape_sample = Some(ScrapeSample {
                                counts: ScrapeCounts::Scrape(entry),
                                observed_at: now,
                            });
                            tracker.scrape_error = None;
                        }
                        Err(error) => tracker.scrape_error = Some(error),
                    }
                }
                if !received {
                    continue;
                }
                accepted = true;
                match outcome {
                    Ok(_) => schedule.missing_replies = 0,
                    Err(ScrapeError::MissingEntry) if result.is_ok() => {
                        schedule.missing_replies =
                            (schedule.missing_replies + 1).min(MAX_RETRY_EXPONENT);
                    }
                    Err(_) => {}
                }
                let delay = interval.saturating_mul(1 << schedule.missing_replies);
                endpoint.schedule(hash, now.checked_add(delay));
            }
            if accepted {
                match result {
                    Ok(response) => {
                        endpoint.request_failures = 0;
                        if matches!(job.url.scheme(), "http" | "https")
                            && let Some(seconds) = response.min_request_interval
                        {
                            let minimum = (
                                sent_at,
                                Duration::from_secs(seconds.into()).min(MAX_MIN_REQUEST_INTERVAL),
                            );
                            // Responses from requests dispatched at the same instant may arrive
                            // in either order. Use the stricter limit in that case.
                            if endpoint
                                .min_interval
                                .is_none_or(|previous| minimum > previous)
                            {
                                endpoint.min_interval = Some(minimum);
                            }
                        }
                    }
                    Err(_) => {
                        endpoint.request_failures =
                            (endpoint.request_failures + 1).min(MAX_RETRY_EXPONENT);
                        endpoint.retry =
                            Some((now, interval.saturating_mul(1 << endpoint.request_failures)));
                    }
                }
            }
        });
    }
}

#[cfg(test)]
mod bounds_tests {
    use std::time::Duration;

    use super::{MIN_SCRAPE_INTERVAL, effective_scrape_interval};

    #[test]
    fn the_scrape_interval_has_a_floor_and_zero_still_disables() {
        assert_eq!(effective_scrape_interval(Duration::ZERO), Duration::ZERO);
        assert_eq!(
            effective_scrape_interval(Duration::from_secs(1)),
            MIN_SCRAPE_INTERVAL
        );
        assert_eq!(
            effective_scrape_interval(Duration::from_secs(3600)),
            Duration::from_secs(3600)
        );
    }
}
