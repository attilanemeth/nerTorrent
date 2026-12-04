use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nt_core::{Id20, SwarmKind};
use rand::{RngExt, SeedableRng, rngs::SmallRng, seq::SliceRandom};
use url::Url;

use crate::{AnnounceResponse, Event, TrackerError, http};

use super::queue::Queued;
use super::{AnnouncePolicy, SchedulerConfig, ScrapeCounts, ScrapeError, ScrapeSample, Transport};

const BACKOFF_CAP_MS: u64 = 3_600_000;

#[derive(Clone, Debug)]
pub(super) struct Tracker {
    pub tier: usize,
    pub source_index: usize,
    previous_in_tier: Option<usize>,
    next_in_tier: Option<usize>,
    pub url: Arc<Url>,
    pub host: Arc<str>,
    pub transport: Transport,
    pub scrape_url: Option<Arc<Url>>,
    pub scraping: bool,
    pub scrape_sample: Option<ScrapeSample>,
    pub scrape_error: Option<ScrapeError>,
    pub identity: Option<AnnounceIdentity>,
    pub queued: Option<Queued>,
    pub flight: Option<Flight>,
    // A started announce succeeded in the current tracker session.
    pub registered: bool,
    completed_sent: bool,
    pub failures: u32,
    min_interval: Duration,
    // Minimum-interval gate and requested schedule, respectively. An overflowing
    // instant is represented by None.
    earliest: Option<Instant>,
    due: Option<Instant>,
    forced_in_flight: bool,
}

#[derive(Clone, Debug)]
pub(super) struct AnnounceIdentity {
    pub key: u32,
    pub tracker_id: Option<Arc<str>>,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Flight {
    pub token: u64,
    pub event: Option<Event>,
    // Expiring a stop window disarms a late started response while retaining its slot.
    pub register_on_success: bool,
    // A policy change can move this tracker to standby while the request runs.
    pub selection_invalidated: bool,
}

impl Tracker {
    fn new(mut url: Url, tier: usize, now: Instant, min_interval: Duration) -> Option<Self> {
        url.set_fragment(None);
        let url = Arc::new(url);
        let url_host = url.host_str()?;
        let host: Arc<str> = url_host.trim_end_matches('.').to_ascii_lowercase().into();
        let (transport, scrape_url) = match url.scheme() {
            "http" | "https" => (
                Transport::Http,
                http::scrape_url(url.as_str()).map(|_| Arc::clone(&url)),
            ),
            "udp" => {
                let port = url.port()?;
                let last_label = host
                    .rsplit_once('.')
                    .map_or(host.as_ref(), |(_, label)| label);
                let numeric_label = match last_label.strip_prefix("0x") {
                    Some(hex) => {
                        !hex.is_empty() && hex.bytes().all(|byte| byte.is_ascii_hexdigit())
                    }
                    None => {
                        !last_label.is_empty()
                            && last_label.bytes().all(|byte| byte.is_ascii_digit())
                    }
                };
                // System resolvers may treat a numeric name without its root dot
                // as an IPv4 address, including legacy short and hex forms.
                let endpoint_host = if url_host.ends_with('.') && numeric_label {
                    url_host
                } else {
                    &host
                };
                let endpoint = Url::parse(&format!("udp://{endpoint_host}:{port}/")).ok()?;
                (Transport::Udp, Some(Arc::new(endpoint)))
            }
            _ => return None,
        };
        Some(Self {
            tier,
            source_index: 0,
            previous_in_tier: None,
            next_in_tier: None,
            url,
            host,
            transport,
            scrape_url,
            scraping: false,
            scrape_sample: None,
            scrape_error: None,
            identity: None,
            queued: None,
            flight: None,
            registered: false,
            completed_sent: false,
            failures: 0,
            min_interval,
            earliest: Some(now),
            due: Some(now),
            forced_in_flight: false,
        })
    }

    pub fn record_announce_counts(&mut self, response: &AnnounceResponse, now: Instant) {
        if (response.complete.is_some() || response.incomplete.is_some())
            && !self
                .scrape_sample
                .is_some_and(|sample| matches!(sample.counts, ScrapeCounts::Scrape(_)))
        {
            self.scrape_sample = Some(ScrapeSample {
                counts: ScrapeCounts::Announce {
                    complete: response.complete,
                    incomplete: response.incomplete,
                },
                observed_at: now,
            });
        }
    }

    fn announce_in_flight(&self) -> bool {
        self.flight
            .is_some_and(|flight| flight.event != Some(Event::Stopped))
    }

    pub fn deadline(
        &self,
        completed: Option<Instant>,
        config: &SchedulerConfig,
    ) -> Option<Instant> {
        if self.flight.is_some() || self.failures >= config.max_failures {
            return None;
        }
        if self.failures == 0
            && self.registered
            && !self.completed_sent
            && let Some(completed) = completed
        {
            return self.earliest.map(|when| when.max(completed));
        }
        self.due
            .zip(self.earliest)
            .map(|(due, earliest)| due.max(earliest))
    }

    pub fn dispatch(
        &mut self,
        token: u64,
        now: Instant,
        completed: bool,
        stopping: bool,
    ) -> Flight {
        let event = if stopping {
            self.registered = false;
            Some(Event::Stopped)
        } else {
            self.earliest = now.checked_add(self.min_interval);
            if !self.registered {
                Some(Event::Started)
            } else if completed && !self.completed_sent {
                self.completed_sent = true;
                Some(Event::Completed)
            } else {
                None
            }
        };
        let flight = Flight {
            token,
            event,
            register_on_success: event == Some(Event::Started),
            selection_invalidated: false,
        };
        self.flight = Some(flight);
        flight
    }

    pub fn cancel_unstarted(&mut self, flight: Flight, now: Instant) {
        self.flight = None;
        self.earliest = Some(now);
        if flight.event == Some(Event::Completed) {
            self.completed_sent = false;
        }
    }

    pub fn start(&mut self, now: Instant) {
        if self.failures == 0 {
            self.due = Some(now);
        }
    }

    pub fn force(&mut self, now: Instant) {
        self.failures = 0;
        self.start(now);
        self.forced_in_flight = self.announce_in_flight();
    }

    pub fn stopped_response(
        &mut self,
        response: &AnnounceResponse,
        now: Instant,
        config: &SchedulerConfig,
    ) {
        if let Some(minimum) = response.min_interval {
            self.min_interval = config
                .min_interval
                .max(Duration::from_secs(u64::from(minimum)));
            // A stopped job can run before the previous minimum has elapsed.
            self.earliest = self
                .earliest
                .zip(now.checked_add(self.min_interval))
                .map(|(previous, received)| previous.max(received));
        }
    }

    pub fn response(
        &mut self,
        result: Result<&AnnounceResponse, &TrackerError>,
        now: Instant,
        config: &SchedulerConfig,
        rng: &mut SmallRng,
    ) {
        match result {
            Ok(response) => {
                self.failures = 0;
                self.min_interval = config.min_interval.max(Duration::from_secs(u64::from(
                    response.min_interval.unwrap_or_default(),
                )));
                self.earliest = now.checked_add(self.min_interval);
                // The stop window can expire while this announce is in flight.
                self.due = if self.registered {
                    now.checked_add(Duration::from_secs(u64::from(response.interval)))
                } else {
                    Some(now)
                };
            }
            Err(error) => {
                self.failures = self.failures.saturating_add(1);
                let base = if error.failure_reason().is_some() {
                    600_000
                } else {
                    60_000
                };
                let exponent = (self.failures - 1).min(6);
                let delay = (base << exponent).min(BACKOFF_CAP_MS);
                let max_jitter = (delay / 4).min(BACKOFF_CAP_MS - delay);
                let backoff = Duration::from_millis(delay + rng.random_range(0..=max_jitter));
                self.due = now.checked_add(backoff);
            }
        }
        if std::mem::take(&mut self.forced_in_flight) {
            self.force(now);
        }
    }

    pub fn disabled(&self, config: &SchedulerConfig) -> bool {
        self.failures >= config.max_failures
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Activity {
    Active,
    Paused,
    Removed,
}

#[derive(Clone, Debug)]
pub(super) struct StopWindow {
    pub since: Instant,
    pub deadline: Instant,
    // Undispatched stops, including in-flight started announces that may still succeed.
    pub remaining: usize,
}

pub(super) struct Torrent {
    pub swarms: Vec<Swarm>,
    /// Unknown until a magnet verifies its metadata.
    pub private: Option<bool>,
    /// The last endpoint selected by fallback, shared by both swarms.
    pub active_tracker: Option<usize>,
}

impl Torrent {
    pub fn is_public(&self) -> bool {
        self.private == Some(false)
    }
}

#[derive(Clone, Debug)]
pub(super) struct Swarm {
    pub id: Id20,
    pub kind: Option<SwarmKind>,
    pub trackers: Vec<Tracker>,
    // Each entry is the head of a tier's promotion order. Links use stable tracker indices.
    tier_heads: Vec<usize>,
    pub rng: SmallRng,
    pub activity: Activity,
    pub completed: Option<Instant>,
    pub stopping: Option<StopWindow>,
}

#[derive(Default)]
struct TierChoice {
    // Populated only in single-tracker mode.
    tracker: Option<usize>,
    next: Option<Instant>,
    working: bool,
    busy: bool,
}

impl Swarm {
    pub fn new(
        id: Id20,
        tiers: Vec<Vec<Url>>,
        seed: u64,
        now: Instant,
        config: &SchedulerConfig,
        limits: super::MetadataLimits,
    ) -> Self {
        let mut rng = SmallRng::seed_from_u64(seed);
        let mut trackers: Vec<Tracker> = Vec::new();
        let mut seen: HashSet<Arc<Url>> = HashSet::new();
        let mut tier_heads = Vec::new();
        let mut remaining_urls = limits.urls;
        for tier in tiers.into_iter().take(limits.tiers) {
            let mut indices = Vec::new();
            for url in tier.into_iter().take(remaining_urls) {
                if trackers.len() == config.max_trackers_per_torrent {
                    break;
                }
                remaining_urls -= 1;
                if url.as_str().len() > limits.url_bytes {
                    continue;
                }
                let Some(mut tracker) =
                    Tracker::new(url, tier_heads.len(), now, config.min_interval)
                else {
                    continue;
                };
                if match tracker.transport {
                    Transport::Http => config.http_limit == 0,
                    Transport::Udp => config.udp_limit == 0,
                } {
                    continue;
                }
                if seen.insert(Arc::clone(&tracker.url)) {
                    let index = trackers.len();
                    tracker.source_index = index;
                    indices.push(index);
                    trackers.push(tracker);
                }
            }
            if !indices.is_empty() {
                indices.shuffle(&mut rng);
                indices.sort_by_key(|&index| trackers[index].transport == Transport::Http);
                for pair in indices.windows(2) {
                    trackers[pair[0]].next_in_tier = Some(pair[1]);
                    trackers[pair[1]].previous_in_tier = Some(pair[0]);
                }
                tier_heads.push(indices[0]);
            }
            if remaining_urls == 0 || trackers.len() == config.max_trackers_per_torrent {
                break;
            }
        }
        Self {
            id,
            kind: None,
            trackers,
            tier_heads,
            rng,
            activity: Activity::Active,
            completed: None,
            stopping: None,
        }
    }

    /// Reuse a tracker session with its new tier links and queue position.
    pub fn restore_tracker(&mut self, index: usize, mut previous: Tracker) {
        let target = &mut self.trackers[index];
        previous.tier = target.tier;
        previous.previous_in_tier = target.previous_in_tier;
        previous.next_in_tier = target.next_in_tier;
        if let Some(flight) = &mut previous.flight {
            flight.selection_invalidated = true;
        }
        *target = previous;
    }

    pub fn set_identity(&mut self, kind: SwarmKind, id: Id20, rng: &mut SmallRng) {
        self.id = id;
        self.kind = Some(kind);
        for tracker in &mut self.trackers {
            tracker.identity = Some(AnnounceIdentity {
                key: rng.random(),
                tracker_id: None,
            });
        }
    }

    pub fn tier_count(&self) -> usize {
        self.tier_heads.len()
    }

    pub fn invalidate_selection(&mut self) {
        for tracker in &mut self.trackers {
            if let Some(flight) = &mut tracker.flight {
                flight.selection_invalidated = true;
            }
        }
    }

    fn tier_members(&self, head: usize) -> impl Iterator<Item = usize> + '_ {
        std::iter::successors(Some(head), |&index| self.trackers[index].next_in_tier)
    }

    /// Tracker indices in tier and promotion order.
    pub fn ordered_trackers(&self) -> impl Iterator<Item = usize> + '_ {
        self.tier_heads
            .iter()
            .flat_map(|&head| self.tier_members(head))
    }

    fn choice(&self, head: usize, policy: AnnouncePolicy, config: &SchedulerConfig) -> TierChoice {
        if !policy.all_trackers
            && let Some(index) = self
                .tier_members(head)
                .find(|&index| self.trackers[index].flight.is_some())
        {
            return TierChoice {
                tracker: Some(index),
                working: true,
                busy: true,
                next: None,
            };
        }
        let mut choice = TierChoice::default();
        for index in self.tier_members(head) {
            let tracker = &self.trackers[index];
            let busy = tracker.announce_in_flight();
            let next = tracker.deadline(self.completed, config);
            let working = busy || (next.is_some() && tracker.failures == 0);
            if !policy.all_trackers && working {
                return TierChoice {
                    tracker: Some(index),
                    next,
                    working,
                    busy,
                };
            }
            choice.busy |= busy;
            choice.working |= working;
            if let Some(next) = next
                && choice.next.is_none_or(|previous| next < previous)
            {
                choice.tracker = Some(index);
                choice.next = Some(next);
            }
        }
        choice
    }

    /// Pick one tier. An earlier tier with only cooling-down trackers can recover on
    /// its retry deadline. A live request keeps the rest of the tiers on standby.
    fn preferred_tier(&self, policy: AnnouncePolicy, config: &SchedulerConfig) -> Option<usize> {
        if let Some(tier) = self.tier_heads.iter().position(|&head| {
            self.tier_members(head)
                .any(|index| self.trackers[index].announce_in_flight())
        }) {
            return Some(tier);
        }
        let mut best = None;
        let mut earliest = None;
        for (tier, &head) in self.tier_heads.iter().enumerate() {
            let choice = self.choice(head, policy, config);
            if choice.busy {
                return Some(tier);
            }
            if let Some(next) = choice.next
                && earliest.is_none_or(|previous| next < previous)
            {
                best = Some(tier);
                earliest = Some(next);
            }
            if choice.working {
                break;
            }
        }
        best
    }

    pub fn schedule(
        &mut self,
        config: &SchedulerConfig,
        mut update: impl FnMut(usize, &mut Tracker, Option<Instant>),
    ) {
        let policy = AnnouncePolicy::public(config);
        let preferred = if policy.all_tiers {
            None
        } else {
            self.preferred_tier(policy, config)
        };
        for (tier, &head) in self.tier_heads.iter().enumerate() {
            let selected =
                self.activity == Activity::Active && (policy.all_tiers || preferred == Some(tier));
            let chosen = if selected && !policy.all_trackers {
                self.choice(head, policy, config).tracker
            } else {
                None
            };
            let mut next = Some(head);
            while let Some(index) = next {
                let tracker = &mut self.trackers[index];
                next = tracker.next_in_tier;
                let deadline = if selected && (policy.all_trackers || chosen == Some(index)) {
                    tracker.deadline(self.completed, config)
                } else {
                    None
                };
                update(index, tracker, deadline);
            }
        }
    }

    /// Read-only view of every tracker in tier and promotion order, with queued deadlines.
    pub fn views(&self) -> Vec<super::TrackerView> {
        let mut out = Vec::with_capacity(self.trackers.len());
        for (tier, &head) in self.tier_heads.iter().enumerate() {
            for index in self.tier_members(head) {
                let tracker = &self.trackers[index];
                let next = tracker
                    .queued
                    .filter(|q| q.schedule.regular)
                    .map(|q| q.schedule.when);
                out.push(super::TrackerView {
                    url: Arc::clone(&tracker.url),
                    endpoint_index: tracker.source_index,
                    tier,
                    registered: tracker.registered,
                    in_flight: tracker.announce_in_flight(),
                    failures: tracker.failures,
                    next,
                });
            }
        }
        out
    }

    pub fn promote(&mut self, index: usize) {
        let tracker = &self.trackers[index];
        let Some(previous) = tracker.previous_in_tier else {
            return;
        };
        let head = &mut self.tier_heads[tracker.tier];
        let next = tracker.next_in_tier;
        self.trackers[previous].next_in_tier = next;
        if let Some(next) = next {
            self.trackers[next].previous_in_tier = Some(previous);
        }
        self.trackers[*head].previous_in_tier = Some(index);
        self.trackers[index].next_in_tier = Some(*head);
        self.trackers[index].previous_in_tier = None;
        *head = index;
    }

    pub fn removable(&self) -> bool {
        self.activity == Activity::Removed
            && self.stopping.is_none()
            && self.trackers.iter().all(|tracker| tracker.flight.is_none())
    }
}

#[cfg(test)]
mod tests {
    use super::super::MetadataLimits;
    use super::*;

    fn build(tiers: &[&[&str]], config: &SchedulerConfig, limits: MetadataLimits) -> Swarm {
        let tiers = tiers
            .iter()
            .map(|tier| tier.iter().map(|url| Url::parse(url).unwrap()).collect())
            .collect();
        Swarm::new(Id20([0; 20]), tiers, 0, Instant::now(), config, limits)
    }

    fn announce_urls(torrent: &Swarm) -> Vec<&str> {
        torrent
            .trackers
            .iter()
            .map(|tracker| tracker.url.as_str())
            .collect()
    }

    #[test]
    fn udp_announce_urls_keep_paths_and_serialized_queries() {
        let announce = "udp://10.0.0.5:6969/announce";
        let urls = [
            "udp://10.0.0.5:6969/custom",
            announce,
            "udp://10.0.0.5:6969/announce?",
            "udp://10.0.0.5:6969/announce/",
            "udp://10.0.0.5:6969/announce?key=%2f&x=1",
            "udp://10.0.0.5:6969/announce?x=1&key=%2f",
            "udp://10.0.0.5:6969/announce?key=%2F&x=1",
        ];
        let torrent = build(
            &[&urls],
            &SchedulerConfig::default(),
            MetadataLimits::default(),
        );
        assert_eq!(announce_urls(&torrent), urls);
        assert!(torrent.trackers.iter().all(|tracker| {
            tracker.scrape_url.as_ref().unwrap().as_str() == "udp://10.0.0.5:6969/"
        }));
    }

    #[test]
    fn duplicate_announce_urls_keep_the_first_tier_and_ignore_fragments() {
        let first_udp = "udp://tracker.example:6969/first";
        let second_udp = "udp://tracker.example:6969/second";
        let fragmented_first_udp = "udp://tracker.example:6969/first#ignored";
        let first_http = "https://tracker.example/announce?key=1";
        let second_http = "https://tracker.example/announce";
        let torrent = build(
            &[
                &[fragmented_first_udp, first_http],
                &[first_udp, second_udp, first_http, second_http],
            ],
            &SchedulerConfig::default(),
            MetadataLimits::default(),
        );
        assert_eq!(
            announce_urls(&torrent),
            [first_udp, first_http, second_udp, second_http]
        );
        assert_eq!(torrent.trackers[0].tier, 0);
        assert_eq!(torrent.trackers[2].tier, 1);
    }

    #[test]
    fn later_udp_announce_urls_cannot_displace_the_first_admitted_at_capacity() {
        let custom = "udp://tracker.lan:6969/custom";
        let announce = "udp://tracker.lan:6969/announce";
        let same_tier = "udp://same-tier.example:6969/announce";
        let next_tier = "https://next-tier.example/announce";
        let overflow = "https://overflow.example/announce";
        let config = SchedulerConfig {
            max_trackers_per_torrent: 3,
            ..SchedulerConfig::default()
        };
        let limits = MetadataLimits::default();
        let tiers: &[&[&str]] = &[&[custom, same_tier], &[next_tier], &[overflow, announce]];
        let torrent = build(tiers, &config, limits);
        let expected = build(&[&[custom, same_tier], &[next_tier]], &config, limits);

        assert_eq!(announce_urls(&torrent), [custom, same_tier, next_tier]);
        assert_eq!(torrent.tier_heads, expected.tier_heads);
        for (&head, &expected_head) in torrent.tier_heads.iter().zip(&expected.tier_heads) {
            assert!(
                torrent
                    .tier_members(head)
                    .eq(expected.tier_members(expected_head))
            );
        }
        assert_eq!(torrent.trackers[0].tier, 0);

        let bounded = build(tiers, &config, MetadataLimits { urls: 4, ..limits });
        assert_eq!(announce_urls(&bounded), [custom, same_tier, next_tier]);
    }
}
