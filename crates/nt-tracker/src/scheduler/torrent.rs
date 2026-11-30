use std::collections::{HashMap, hash_map::Entry};
use std::sync::Arc;
use std::time::{Duration, Instant};

use nt_core::{Id20, SwarmKind};
use rand::{RngExt, SeedableRng, rngs::SmallRng, seq::SliceRandom};
use url::Url;

use crate::policy::is_bare_announce;
use crate::{AnnounceResponse, Event, TrackerError, http};

use super::queue::Queued;
use super::{SchedulerConfig, ScrapeCounts, ScrapeError, ScrapeSample, Transport};

const BACKOFF_CAP_MS: u64 = 3_600_000;

#[derive(Clone, Debug)]
pub(super) struct Tracker {
    pub tier: usize,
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
    failures: u32,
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
}

impl Tracker {
    fn new(mut url: Url, tier: usize, now: Instant, min_interval: Duration) -> Option<Self> {
        url.set_fragment(None);
        let url = Arc::new(url);
        let host: Arc<str> = url
            .host_str()?
            .trim_end_matches('.')
            .to_ascii_lowercase()
            .into();
        let (transport, scrape_url) = match url.scheme() {
            "http" | "https" => (
                Transport::Http,
                http::scrape_url(url.as_str()).map(|_| Arc::clone(&url)),
            ),
            "udp" => {
                let port = url.port()?;
                let endpoint = Url::parse(&format!("udp://{host}:{port}/")).ok()?;
                (Transport::Udp, Some(Arc::new(endpoint)))
            }
            _ => return None,
        };
        Some(Self {
            tier,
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
        };
        self.flight = Some(flight);
        flight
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
        let mut tracker_indices: HashMap<_, usize> = HashMap::new();
        let mut tier_heads = Vec::new();
        let mut remaining_urls = limits.urls;
        // Even after filling the endpoint budget, look for preferred UDP aliases
        // within the metadata scan limits.
        for tier in tiers.into_iter().take(limits.tiers) {
            let mut indices = Vec::new();
            for url in tier.into_iter().take(remaining_urls) {
                remaining_urls -= 1;
                if url.as_str().len() > limits.url_bytes {
                    continue;
                }
                let Some(tracker) = Tracker::new(url, tier_heads.len(), now, config.min_interval)
                else {
                    continue;
                };
                if match tracker.transport {
                    Transport::Http => config.http_limit == 0,
                    Transport::Udp => config.udp_limit == 0,
                } {
                    continue;
                }
                let key = tracker.scrape_url.as_ref().unwrap_or(&tracker.url);
                match tracker_indices.entry(Arc::clone(key)) {
                    Entry::Occupied(entry) => {
                        let kept = &mut trackers[*entry.get()];
                        // Prefer the URL eligible for the LAN exception without knowing
                        // the client policy or DNS result. UDP sends neither path nor query,
                        // so this also works for clients that opt in to local trackers.
                        if tracker.transport == Transport::Udp
                            && is_bare_announce(&tracker.url)
                            && !is_bare_announce(&kept.url)
                        {
                            kept.url = tracker.url;
                        }
                    }
                    Entry::Vacant(entry) if trackers.len() < config.max_trackers_per_torrent => {
                        let index = trackers.len();
                        entry.insert(index);
                        indices.push(index);
                        trackers.push(tracker);
                    }
                    Entry::Vacant(_) => {}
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
            if remaining_urls == 0 {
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

    fn tier_members(&self, head: usize) -> impl Iterator<Item = usize> + '_ {
        std::iter::successors(Some(head), |&index| self.trackers[index].next_in_tier)
    }

    fn choice(&self, head: usize, config: &SchedulerConfig) -> TierChoice {
        if !config.announce_to_all_trackers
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
            if !config.announce_to_all_trackers && working {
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
    fn preferred_tier(&self, config: &SchedulerConfig) -> Option<usize> {
        if let Some(tier) = self.tier_heads.iter().position(|&head| {
            self.tier_members(head)
                .any(|index| self.trackers[index].announce_in_flight())
        }) {
            return Some(tier);
        }
        let mut best = None;
        let mut earliest = None;
        for (tier, &head) in self.tier_heads.iter().enumerate() {
            let choice = self.choice(head, config);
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
        let preferred = if config.announce_to_all_tiers {
            None
        } else {
            self.preferred_tier(config)
        };
        for (tier, &head) in self.tier_heads.iter().enumerate() {
            let selected = self.activity == Activity::Active
                && (config.announce_to_all_tiers || preferred == Some(tier));
            let chosen = if selected && !config.announce_to_all_trackers {
                self.choice(head, config).tracker
            } else {
                None
            };
            let mut next = Some(head);
            while let Some(index) = next {
                let tracker = &mut self.trackers[index];
                next = tracker.next_in_tier;
                let deadline =
                    if selected && (config.announce_to_all_trackers || chosen == Some(index)) {
                        tracker.deadline(self.completed, config)
                    } else {
                        None
                    };
                update(index, tracker, deadline);
            }
        }
    }

    /// Read-only view of every tracker in tier and promotion order. `next` is set only for the
    /// tracker the scheduler would announce to next in its tier (a standby tier has none).
    pub fn views(&self, config: &SchedulerConfig) -> Vec<super::TrackerView> {
        let preferred = if config.announce_to_all_tiers {
            None
        } else {
            self.preferred_tier(config)
        };
        let mut out = Vec::with_capacity(self.trackers.len());
        for (tier, &head) in self.tier_heads.iter().enumerate() {
            let selected = self.activity == Activity::Active
                && (config.announce_to_all_tiers || preferred == Some(tier));
            let chosen = if selected && !config.announce_to_all_trackers {
                self.choice(head, config).tracker
            } else {
                None
            };
            for index in self.tier_members(head) {
                let tracker = &self.trackers[index];
                let next = if selected && (config.announce_to_all_trackers || chosen == Some(index))
                {
                    tracker.deadline(self.completed, config)
                } else {
                    None
                };
                out.push(super::TrackerView {
                    url: Arc::clone(&tracker.url),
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
    fn udp_duplicates_prefer_bare_announce_in_either_order() {
        let announce = "udp://10.0.0.5:6969/announce";
        for custom in [
            "udp://10.0.0.5:6969/abc?key=1",
            "udp://10.0.0.5:6969/announce?",
            "udp://10.0.0.5:6969/announce/",
        ] {
            for urls in [[custom, announce], [announce, custom]] {
                let torrent = build(
                    &[&urls],
                    &SchedulerConfig::default(),
                    MetadataLimits::default(),
                );
                assert_eq!(announce_urls(&torrent), [announce]);
                assert_eq!(
                    torrent.trackers[0].scrape_url.as_ref().unwrap().as_str(),
                    "udp://10.0.0.5:6969/"
                );
            }
        }
    }

    #[test]
    fn custom_udp_paths_still_deduplicate_and_http_keeps_distinct_urls() {
        let first_udp = "udp://tracker.example:6969/first";
        let second_udp = "udp://tracker.example:6969/second";
        let first_http = "https://tracker.example/announce?key=1";
        let second_http = "https://tracker.example/announce";
        let torrent = build(
            &[&[first_udp, second_udp, first_http, first_http, second_http]],
            &SchedulerConfig::default(),
            MetadataLimits::default(),
        );
        assert_eq!(
            announce_urls(&torrent),
            [first_udp, first_http, second_http]
        );
    }

    #[test]
    fn later_udp_duplicate_updates_the_first_slot_even_at_capacity() {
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
        let expected = build(&[&[announce, same_tier], &[next_tier]], &config, limits);

        assert_eq!(announce_urls(&torrent), [announce, same_tier, next_tier]);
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
