//! Session-wide, sans-IO tracker announce and scrape scheduling.
//!
//! Supply nondecreasing instants from one clock. Drain [AnnounceScheduler::poll] and
//! [AnnounceScheduler::poll_scrape] when woken by [AnnounceScheduler::next_deadline]
//! or by a state change or response. Report one result for every issued announce, including
//! cancellations and timeouts. A stopped job has a deadline the caller should enforce.
//! For scrape counts, send the batches via [crate::TrackerClient::scrape_with_metadata]
//! and pass the outcomes to [AnnounceScheduler::on_scrape_response] with the instant used to
//! poll each batch. Read cached counts with [AnnounceScheduler::scrape_state] or
//! [AnnounceScheduler::scrape_state_for_swarm].
//! The caller owns transport, peer counters and UDP connection caching. For registrations
//! made with [AnnounceScheduler::add_torrent_with_info_hash], use [AnnounceJob::request]
//! to populate the swarm and tracker identity, then supply the transfer counters. Use
//! [AnnounceScheduler::on_response_with_peers] to receive peers with their swarm tag.
//! With [AnnounceScheduler::add_torrent], the caller can keep building requests and
//! handling tracker IDs and peers directly.
//!
//! Each tracker/swarm pair has at most one queued or in-flight announce, and each
//! enrolled endpoint/hash has one scrape deadline. A hybrid can double the number of
//! announces and per-torrent scheduling entries. Both swarms share the same global and
//! per-host concurrency limits. Public torrents select tiers per swarm. Private torrents
//! and magnets with unknown privacy share one selected tracker across both swarms.

mod private;
mod queue;
mod replacement;
mod scrape;
mod torrent;

#[cfg(test)]
mod tests;

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nt_core::{Id20, InfoHash, MAX_TRACKER_URL_BYTES, PeerId, SwarmKind};
use rand::{RngExt, SeedableRng, rngs::SmallRng};
use url::Url;

use crate::policy::log_origin;
use crate::{AnnounceRequest, AnnounceResponse, Event, TrackerError};

use self::queue::AnnounceQueue;
use self::scrape::Scrapes;
use self::torrent::{Activity, AnnounceIdentity, StopWindow, Swarm, Torrent, Tracker};

pub use self::scrape::{ScrapeCounts, ScrapeError, ScrapeSample, ScrapeView};

const MAX_HTTP_IN_FLIGHT: usize = 50;
const ANNOUNCE_IDENTITY_SEED_SALT: u64 = 0x30e2_34ab_3031_a943;

/// Tracker policy for one session.
#[derive(Clone, Debug)]
pub struct SchedulerConfig {
    /// For public torrents, announce to every tier independently (default: true).
    pub announce_to_all_tiers: bool,
    /// For public torrents, announce to every tracker in a selected tier (default: false).
    pub announce_to_all_trackers: bool,
    /// Maximum distinct supported announce URLs admitted per torrent. Defaults to 128.
    /// Earlier URLs in the supplied tier order take priority. Zero admits no trackers.
    pub max_trackers_per_torrent: usize,
    /// Minimum time between non-stopped announces to the same tracker for one swarm.
    /// The tracker may raise this floor with `min_interval`; it is never capped by
    /// the regular interval or the retry backoff ceiling.
    pub min_interval: Duration,
    /// Consecutive failures before disabling a tracker. Values below one are treated as one.
    pub max_failures: u32,
    /// Concurrent announces per hostname, across ports and transports. Zero disables announces.
    pub per_host_limit: usize,
    /// Concurrent HTTP(S) announces. Clamped to 50. Zero disables HTTP(S) announces.
    pub http_limit: usize,
    /// Concurrent UDP announces. Zero disables UDP announces.
    pub udp_limit: usize,
    /// Time allowed to dispatch and finish best-effort stopped announces after pause/removal.
    pub stop_timeout: Duration,
    /// Base time between scrapes for a hash at an endpoint. Defaults to one hour.
    /// HTTP trackers may impose a longer minimum. Zero disables scrape requests.
    pub scrape_interval: Duration,
    /// Peers requested in active announces. None lets the tracker choose.
    pub num_want: Option<u32>,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            announce_to_all_tiers: true,
            announce_to_all_trackers: false,
            max_trackers_per_torrent: 128,
            min_interval: Duration::from_secs(300),
            max_failures: 8,
            per_host_limit: 4,
            http_limit: MAX_HTTP_IN_FLIGHT,
            udp_limit: 50,
            stop_timeout: Duration::from_secs(3),
            scrape_interval: Duration::from_secs(3600),
            num_want: None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct AnnouncePolicy {
    all_tiers: bool,
    all_trackers: bool,
}

impl AnnouncePolicy {
    fn public(config: &SchedulerConfig) -> Self {
        Self {
            all_tiers: config.announce_to_all_tiers,
            all_trackers: config.announce_to_all_trackers,
        }
    }
}

/// Scan and memory budgets for tracker metadata.
#[derive(Clone, Copy, Debug)]
pub struct MetadataLimits {
    /// Maximum tiers examined per torrent, including empty tiers. Default: 128.
    pub tiers: usize,
    /// Maximum URLs examined across the examined tiers, including duplicates. Default: 512.
    pub urls: usize,
    /// Maximum serialized bytes per URL. Default: 4096.
    pub url_bytes: usize,
}

impl Default for MetadataLimits {
    fn default() -> Self {
        Self {
            tiers: 128,
            urls: 512,
            url_bytes: MAX_TRACKER_URL_BYTES,
        }
    }
}

/// Desired torrent activity from the scheduler's caller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TorrentState {
    /// Actively downloading.
    Downloading,
    /// Serving data the torrent already has, including torrents added with all data present.
    Seeding,
    /// Suspend announces and send a best-effort stopped event to successfully registered trackers.
    Paused,
    /// The download just finished. Remain active and send a completed event once per tracker/swarm.
    Completed,
}

/// One announce ready to hand to the tracker client.
#[derive(Clone)]
pub struct AnnounceJob {
    /// Logical torrent handle, equal to the wire hash for a single-swarm registration.
    pub torrent: Id20,
    /// Tracker announce endpoint.
    pub url: Arc<Url>,
    /// Started, completed or stopped announce, or None for a regular announce.
    pub event: Option<Event>,
    /// Value for [crate::AnnounceRequest::numwant].
    pub num_want: Option<u32>,
    /// Dispatch and completion deadline for a best-effort stopped announce.
    pub deadline: Option<Instant>,
    swarm_id: Id20,
    swarm_kind: Option<SwarmKind>,
    identity: Option<AnnounceIdentity>,
    key: TrackerKey,
    endpoint_index: usize,
    token: u64,
}

impl AnnounceJob {
    /// Stable index of this endpoint within the torrent registration, shared by its swarms.
    pub const fn tracker_index(&self) -> usize {
        self.endpoint_index
    }

    /// The 20-byte info hash to send to this tracker.
    #[must_use]
    pub const fn swarm_id(&self) -> Id20 {
        self.swarm_id
    }

    /// The swarm protocol version, if the torrent was registered with an [InfoHash].
    #[must_use]
    pub const fn swarm_kind(&self) -> Option<SwarmKind> {
        self.swarm_kind
    }

    /// Build a request with the scheduled swarm, event and peer count. Set the transfer
    /// counters before sending. An [InfoHash] registration supplies the key and tracker ID
    /// for this tracker/swarm pair. Raw hash registrations leave these at their defaults.
    #[must_use]
    pub fn request(&self, peer_id: PeerId, port: u16) -> AnnounceRequest {
        let mut request = AnnounceRequest::new(self.swarm_id, peer_id, port);
        request.event = self.event;
        request.numwant = self.num_want;
        if let Some(identity) = &self.identity {
            request.key = identity.key;
            request.tracker_id = identity.tracker_id.as_deref().map(str::to_owned);
        }
        request
    }
}

impl fmt::Debug for AnnounceJob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AnnounceJob")
            .field("torrent", &self.torrent)
            .field("swarm_id", &self.swarm_id)
            .field("swarm_kind", &self.swarm_kind)
            .field("origin", &log_origin(&self.url))
            .field("event", &self.event)
            .field("num_want", &self.num_want)
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

/// Peer addresses from one accepted announce response, with their routing identifiers.
///
/// The scheduler is sans-IO and keeps no peer state, so it does not deduplicate across the
/// swarms of a hybrid. The consumer must merge by canonical address (the torrent actor's
/// `known` table does), so a peer present in both swarms is dialed once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SwarmPeers<'a> {
    /// Logical torrent handle used by the scheduler.
    pub torrent: Id20,
    /// The announced 20-byte info hash.
    pub swarm_id: Id20,
    /// The swarm protocol version, if the torrent was registered with an [InfoHash].
    pub swarm_kind: Option<SwarmKind>,
    /// Peer addresses borrowed from the response.
    pub peers: &'a [SocketAddr],
}

/// A batch of wire info hashes for one tracker endpoint.
#[derive(Clone)]
pub struct ScrapeJob {
    /// Announce URL accepted by [crate::TrackerClient::scrape].
    ///
    /// URLs on the same HTTP host with distinct paths or credentials remain separate.
    /// UDP batches are grouped by host and port.
    pub url: Arc<Url>,
    /// Up to [crate::udp::MAX_SCRAPE_HASHES] unique hashes.
    pub info_hashes: Vec<Id20>,
}

impl fmt::Debug for ScrapeJob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScrapeJob")
            .field("origin", &log_origin(&self.url))
            .field("hash_count", &self.info_hashes.len())
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Transport {
    Http,
    Udp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct SwarmKey {
    torrent: Id20,
    index: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct TrackerKey {
    swarm: SwarmKey,
    index: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Schedule {
    // Stopped jobs are immediately eligible and have a short window.
    regular: bool,
    when: Instant,
}

/// A tracker of one torrent as the scheduler sees it, for status displays.
#[derive(Clone, Debug)]
pub struct TrackerView {
    /// The announce URL, with its fragment removed. Repeated announce URLs share one row.
    pub url: Arc<Url>,
    /// Stable source index while the endpoint remains configured.
    pub endpoint_index: usize,
    /// Zero-based tier among the tiers that kept at least one usable tracker.
    pub tier: usize,
    /// A `started` announce succeeded in the current tracker session.
    pub registered: bool,
    /// A regular announce (not `stopped`) is in flight.
    pub in_flight: bool,
    /// Consecutive failed announces.
    pub failures: u32,
    /// When the next announce is due; `None` if the tracker is on standby or not scheduled.
    pub next: Option<Instant>,
}

/// Single-owner scheduler for all torrents in a session.
pub struct AnnounceScheduler {
    config: SchedulerConfig,
    metadata_limits: MetadataLimits,
    torrents: HashMap<Id20, Torrent>,
    announces: AnnounceQueue,
    stop_expirations: BTreeSet<(Instant, SwarmKey)>,
    scrapes: Scrapes,
    retiring: replacement::Retiring,
    token: u64,
}

impl fmt::Debug for AnnounceScheduler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AnnounceScheduler")
            .field("config", &self.config)
            .field("torrent_count", &self.torrents.len())
            .field("next_deadline", &self.next_deadline())
            .finish_non_exhaustive()
    }
}

impl AnnounceScheduler {
    /// Construct an empty scheduler.
    #[must_use]
    pub fn new(config: SchedulerConfig) -> Self {
        Self::new_with_metadata_limits(config, MetadataLimits::default())
    }

    /// Creates a scheduler with explicit metadata scan budgets.
    pub fn new_with_metadata_limits(
        mut config: SchedulerConfig,
        metadata_limits: MetadataLimits,
    ) -> Self {
        config.http_limit = config.http_limit.min(MAX_HTTP_IN_FLIGHT);
        config.max_failures = config.max_failures.max(1);
        Self {
            announces: AnnounceQueue::new(
                [config.http_limit, config.udp_limit],
                config.per_host_limit,
            ),
            config,
            metadata_limits,
            torrents: HashMap::new(),
            stop_expirations: BTreeSet::new(),
            scrapes: Scrapes::default(),
            retiring: replacement::Retiring::default(),
            token: 0,
        }
    }

    /// Add an active torrent, ready to announce at the supplied instant. Returns false for an
    /// existing key, including a removed torrent whose jobs are still being drained.
    ///
    /// The seed determines the initial shuffle and backoff jitter. UDP URLs are preferred
    /// within each tier. Unsupported and repeated announce URLs are skipped. Excess URLs
    /// beyond [SchedulerConfig::max_trackers_per_torrent] are dropped before shuffling.
    pub fn add_torrent(&mut self, id: Id20, tiers: Vec<Vec<Url>>, seed: u64, now: Instant) -> bool {
        self.add_registration(id, None, tiers, Some(false), seed, now)
    }

    /// Register every swarm in `info_hash` under the single handle [InfoHash::wire_id].
    /// Pass that handle to state changes, forced reannounces and removal. Returns false
    /// if that handle is already registered or its previous jobs are still draining.
    ///
    /// Each swarm runs the configured tier policy over the same bounded tracker list.
    /// A hybrid can issue twice as many announces as a single-swarm torrent. All announce
    /// concurrency limits still apply across both swarms. Use a randomly chosen seed to
    /// initialize shuffle, jitter and per-tracker/swarm announce keys.
    pub fn add_torrent_with_info_hash(
        &mut self,
        info_hash: InfoHash,
        tiers: Vec<Vec<Url>>,
        seed: u64,
        now: Instant,
    ) -> bool {
        self.add_torrent_with_privacy(info_hash, tiers, Some(false), seed, now)
    }

    /// Registers the swarms in `info_hash`. Private torrents and magnets whose privacy
    /// is unknown (`None`) use BEP 12 fallback. See [Self::add_torrent_with_info_hash].
    pub fn add_torrent_with_privacy(
        &mut self,
        info_hash: InfoHash,
        tiers: Vec<Vec<Url>>,
        private: Option<bool>,
        seed: u64,
        now: Instant,
    ) -> bool {
        self.add_registration(
            info_hash.wire_id(),
            Some(info_hash),
            tiers,
            private,
            seed,
            now,
        )
    }

    /// Replans scheduled announces for public torrents. Omitted values keep their current
    /// settings. Existing flights, tracker sessions, minimum intervals and backoff are retained.
    pub fn set_public_announce_policy(
        &mut self,
        all_tiers: Option<bool>,
        all_trackers: Option<bool>,
    ) {
        let all_tiers = all_tiers.unwrap_or(self.config.announce_to_all_tiers);
        let all_trackers = all_trackers.unwrap_or(self.config.announce_to_all_trackers);
        if (all_tiers, all_trackers)
            == (
                self.config.announce_to_all_tiers,
                self.config.announce_to_all_trackers,
            )
        {
            return;
        }
        self.config.announce_to_all_tiers = all_tiers;
        self.config.announce_to_all_trackers = all_trackers;
        let mut keys = Vec::new();
        for (&id, torrent) in &mut self.torrents {
            if torrent.is_public() {
                for (index, swarm) in torrent.swarms.iter_mut().enumerate() {
                    if swarm.activity == Activity::Active {
                        swarm.invalidate_selection();
                        keys.push(SwarmKey { torrent: id, index });
                    }
                }
            }
        }
        for key in keys {
            self.refresh(key);
        }
    }

    /// Applies the privacy confirmed by a magnet's metadata. Pass the tracker that supplied
    /// the retained peers, when known, to keep using it in private mode. In-flight requests
    /// drain before a new fallback announce. A public torrent uses the current session policy.
    pub fn set_privacy(&mut self, id: Id20, private: bool, preferred: Option<usize>) {
        let Some(torrent) = self.torrents.get_mut(&id) else {
            return;
        };
        if torrent.private == Some(private) {
            return;
        }
        torrent.private = Some(private);
        if private {
            torrent.active_tracker = preferred
                .and_then(|index| {
                    torrent.swarms[0]
                        .trackers
                        .iter()
                        .position(|t| t.source_index == index)
                })
                .or(torrent.active_tracker);
            let active = torrent.active_tracker;
            self.retire_inactive_trackers(id, active);
        } else {
            torrent.active_tracker = None;
            for swarm in &mut torrent.swarms {
                swarm.invalidate_selection();
            }
        }
        for key in self.swarm_keys(id) {
            self.refresh(key);
        }
    }

    /// Adds the second swarm after a single-topic magnet resolves to a hybrid. The existing
    /// handle and its tracker sessions, queued jobs and scrapes keep their identities.
    /// Returns false unless the handle is an existing, matching single-swarm registration.
    pub fn join_hybrid_swarm(
        &mut self,
        id: Id20,
        info_hash: InfoHash,
        seed: u64,
        now: Instant,
    ) -> bool {
        let Some(torrent) = self.torrents.get_mut(&id) else {
            return false;
        };
        let swarms = &mut torrent.swarms;
        let [primary] = swarms.as_slice() else {
            return false;
        };
        if !matches!(info_hash, InfoHash::Hybrid { .. })
            || primary.activity == Activity::Removed
            || !info_hash
                .swarm_ids()
                .any(|(kind, hash)| primary.kind == Some(kind) && hash == id)
        {
            return false;
        }
        let Some((kind, hash)) = info_hash
            .swarm_ids()
            .find(|(kind, _)| Some(*kind) != primary.kind)
        else {
            return false;
        };
        let mut tiers = vec![Vec::new(); primary.tier_count()];
        for tracker in &primary.trackers {
            tiers[tracker.tier].push(tracker.url.as_ref().clone());
        }
        let mut sibling = Swarm::new(hash, tiers, seed, now, &self.config, self.metadata_limits);
        let mut rng = SmallRng::seed_from_u64(seed ^ ANNOUNCE_IDENTITY_SEED_SALT);
        sibling.set_identity(kind, hash, &mut rng);
        for (tracker, original) in sibling.trackers.iter_mut().zip(&primary.trackers) {
            tracker.source_index = original.source_index;
        }
        sibling.activity = primary.activity;
        sibling.completed = primary.completed;
        swarms.push(sibling);
        self.refresh(SwarmKey {
            torrent: id,
            index: 1,
        });
        true
    }

    fn add_registration(
        &mut self,
        id: Id20,
        info_hash: Option<InfoHash>,
        tiers: Vec<Vec<Url>>,
        private: Option<bool>,
        seed: u64,
        now: Instant,
    ) -> bool {
        let std::collections::hash_map::Entry::Vacant(entry) = self.torrents.entry(id) else {
            return false;
        };
        let primary = Swarm::new(id, tiers, seed, now, &self.config, self.metadata_limits);
        let mut swarms = vec![primary];
        if let Some(info_hash) = info_hash {
            let mut identities = info_hash.swarm_ids();
            let mut rng = SmallRng::seed_from_u64(seed ^ ANNOUNCE_IDENTITY_SEED_SALT);
            if let Some((kind, swarm_id)) = identities.next() {
                swarms[0].set_identity(kind, swarm_id, &mut rng);
            }
            if let Some((kind, swarm_id)) = identities.next() {
                let mut secondary = swarms[0].clone();
                secondary.rng = SmallRng::seed_from_u64(rng.random());
                secondary.set_identity(kind, swarm_id, &mut rng);
                swarms.push(secondary);
            }
        }
        entry.insert(Torrent {
            swarms,
            private,
            active_tracker: None,
        });
        for key in self.swarm_keys(id) {
            self.refresh(key);
        }
        true
    }

    fn swarm_keys(&self, id: Id20) -> impl Iterator<Item = SwarmKey> + use<> {
        let count = self
            .torrents
            .get(&id)
            .map_or(0, |torrent| torrent.swarms.len());
        (0..count).map(move |index| SwarmKey { torrent: id, index })
    }

    fn swarm_mut(&mut self, key: SwarmKey) -> Option<&mut Swarm> {
        self.torrents
            .get_mut(&key.torrent)?
            .swarms
            .get_mut(key.index)
    }

    /// Remove a torrent after its best-effort stopped jobs for successfully registered
    /// trackers are dispatched or expire.
    /// In-flight jobs retain their slots until the caller reports their results.
    pub fn remove_torrent(&mut self, id: Id20, now: Instant) {
        for key in self.swarm_keys(id) {
            if let Some(swarm) = self.swarm_mut(key)
                && swarm.activity != Activity::Removed
            {
                swarm.activity = Activity::Removed;
                self.begin_stop(key, now);
            }
        }
    }

    /// Set activity for an existing torrent. Repeating a state change does not repeat events.
    /// Resuming starts a new tracker session after the pending stopped jobs are sent or expire.
    pub fn set_state(&mut self, id: Id20, state: TorrentState, now: Instant) {
        for key in self.swarm_keys(id) {
            let Some(swarm) = self.swarm_mut(key) else {
                continue;
            };
            if swarm.activity == Activity::Removed {
                continue;
            }
            if state == TorrentState::Paused {
                if swarm.activity != Activity::Paused {
                    swarm.activity = Activity::Paused;
                    self.begin_stop(key, now);
                }
                continue;
            }
            if state == TorrentState::Completed {
                swarm.completed.get_or_insert(now);
            }
            if swarm.activity == Activity::Paused {
                swarm.activity = Activity::Active;
                for tracker in &mut swarm.trackers {
                    tracker.start(now);
                }
            }
            self.refresh(key);
        }
    }

    /// Re-enable disabled trackers and request an announce as soon as the applicable minimum
    /// interval allows. A request issued during an announce takes effect after its result.
    pub fn force_reannounce(&mut self, id: Id20, now: Instant) {
        for key in self.swarm_keys(id) {
            if let Some(swarm) = self.swarm_mut(key)
                && swarm.activity != Activity::Removed
            {
                for tracker in &mut swarm.trackers {
                    tracker.force(now);
                }
                self.refresh(key);
            }
        }
    }

    /// Return the highest-priority dispatchable announce due at the supplied instant, if any.
    ///
    /// Active announces carry `started` until the tracker successfully accepts one. Failures,
    /// timeouts and cancellations use the usual retry policy. A `completed` event is dispatched
    /// at most once per tracker/swarm. On pause or removal, `stopped` requires a successful
    /// `started` for that pair, which may still arrive while the stop window is open.
    pub fn poll(&mut self, now: Instant) -> Option<AnnounceJob> {
        self.expire_stops(now);
        self.expire_replaced_trackers(now);
        let queued = self.announces.next(now)?;
        if !queued.schedule.regular
            && let Some(job) = self.dispatch_replaced_stop(queued, now)
        {
            return Some(job);
        }
        let TrackerKey { swarm: key, index } = queued.key;
        if queued.schedule.regular {
            let torrent = self.torrents.get_mut(&key.torrent)?;
            if !torrent.is_public() && torrent.active_tracker != Some(index) {
                torrent.active_tracker = Some(index);
                if torrent.private == Some(true) {
                    self.retire_inactive_trackers(key.torrent, Some(index));
                }
            }
        }
        let swarm = &mut self.torrents.get_mut(&key.torrent)?.swarms[key.index];
        let tracker = &mut swarm.trackers[index];
        let stop_deadline = swarm.stopping.as_ref().map(|stop| stop.deadline);
        self.token = self.token.wrapping_add(1);
        let flight = tracker.dispatch(
            self.token,
            now,
            swarm.completed.is_some(),
            stop_deadline.is_some(),
        );
        self.announces
            .dispatch(&tracker.host, tracker.transport, queued);
        tracker.queued = None;
        let job = AnnounceJob {
            torrent: key.torrent,
            url: Arc::clone(&tracker.url),
            event: flight.event,
            num_want: if stop_deadline.is_some() {
                Some(0)
            } else {
                self.config.num_want
            },
            deadline: stop_deadline,
            swarm_id: swarm.id,
            swarm_kind: swarm.kind,
            identity: tracker.identity.clone(),
            key: queued.key,
            endpoint_index: tracker.source_index,
            token: flight.token,
        };
        if let Some(stop) = &mut swarm.stopping {
            stop.remaining -= 1;
            if stop.remaining == 0 {
                self.finish_stop(key, now);
                self.refresh(key);
            }
        }
        Some(job)
    }

    /// Return a regular job that the caller did not send. Keep its previous announce
    /// status and release its concurrency slot without a failure or interval penalty.
    pub fn cancel_unstarted_announce(&mut self, job: AnnounceJob, now: Instant) {
        if job.event == Some(Event::Stopped) || self.finish_replaced_flight(&job, None, now) {
            return;
        }
        let Some(index) = self.current_announce_index(&job) else {
            return;
        };
        let key = job.key.swarm;
        let tracker = &mut self
            .torrents
            .get_mut(&key.torrent)
            .expect("current announce")
            .swarms[key.index]
            .trackers[index];
        let Some(flight) = tracker
            .flight
            .filter(|f| f.token == job.token && f.event != Some(Event::Stopped))
        else {
            return;
        };
        tracker.cancel_unstarted(flight, now);
        let host = Arc::clone(&tracker.host);
        let transport = tracker.transport;
        self.announces.release(&host, transport);
        self.refresh(key);
    }

    /// Release the job's slot and apply its result. Duplicate or stale results are ignored.
    /// Reads scheduling fields and swarm counts. Peers remain with the caller.
    /// Use [Self::on_response_with_peers] to obtain the peer addresses with their swarm tag.
    pub fn on_response(
        &mut self,
        job: AnnounceJob,
        result: Result<&AnnounceResponse, &TrackerError>,
        now: Instant,
    ) {
        self.on_response_with_peers(job, result, now);
    }

    /// Apply an announce result and return the peers from a current, successful active job.
    /// The addresses borrow the response, so consumers can route them without copying them
    /// through the scheduler. Always report failed and stopped jobs here or via [Self::on_response].
    pub fn on_response_with_peers<'a>(
        &mut self,
        job: AnnounceJob,
        result: Result<&'a AnnounceResponse, &TrackerError>,
        now: Instant,
    ) -> Option<SwarmPeers<'a>> {
        if self.finish_replaced_flight(&job, result.ok(), now) {
            return None;
        }
        let index = self.current_announce_index(&job)?;
        let key = job.key.swarm;
        let tracker_key = TrackerKey { swarm: key, index };
        let torrent = self.torrents.get_mut(&key.torrent)?;
        let public = torrent.is_public();
        let selected = torrent.private != Some(true) || torrent.active_tracker == Some(index);
        let swarm = torrent.swarms.get_mut(key.index)?;
        let tracker = swarm.trackers.get_mut(index)?;
        let flight = tracker.flight.filter(|flight| flight.token == job.token)?;
        tracker.flight = None;
        self.announces.release(&tracker.host, tracker.transport);
        let stopped = flight.event == Some(Event::Stopped);
        let success = !stopped && result.is_ok();
        if let Some(identity) = &mut tracker.identity
            && let Ok(response) = result
            && let Some(tracker_id) = &response.tracker_id
        {
            identity.tracker_id = Some(Arc::from(tracker_id.as_str()));
        }
        // A stop window opened before the privacy update owns its existing cleanup.
        let can_register = selected || swarm.stopping.is_some();
        if stopped {
            if let Ok(response) = result {
                tracker.stopped_response(response, now, &self.config);
            }
        } else {
            if flight.register_on_success && success && can_register {
                tracker.registered = true;
            }
            tracker.response(result, now, &self.config, &mut swarm.rng);
            if swarm.activity == Activity::Active
                && swarm.stopping.is_none()
                && selected
                && tracker.registered
                && let Ok(response) = result
            {
                tracker.record_announce_counts(response, now);
                if !tracker.scraping
                    && !self.config.scrape_interval.is_zero()
                    && let Some(url) = &tracker.scrape_url
                {
                    self.scrapes.enroll(
                        url,
                        swarm.id,
                        tracker_key,
                        now,
                        scrape::effective_scrape_interval(self.config.scrape_interval),
                    );
                    tracker.scraping = true;
                }
            }
            if tracker.disabled(&self.config) {
                suspend_scrape(&mut self.scrapes, swarm.id, tracker_key, tracker);
            }
        }

        if flight.register_on_success
            && !(success && can_register)
            && let Some(stop) = &mut swarm.stopping
        {
            stop.remaining -= 1;
            if stop.remaining == 0 {
                self.finish_stop(key, now);
                self.refresh(key);
                return None;
            }
        }

        let tier = tracker.tier;
        let deadline = tracker.deadline(swarm.completed, &self.config);
        // A successful registered tracker stays selected after promotion. In fallback
        // mode a working primary tier also keeps precedence over every lower tier.
        let keeps_selection = success && tracker.registered && deadline.is_some();
        let active = swarm.activity == Activity::Active && swarm.stopping.is_none();
        let peers = if active && selected && !stopped && tracker.registered {
            result.ok().map(|response| SwarmPeers {
                torrent: key.torrent,
                swarm_id: swarm.id,
                swarm_kind: swarm.kind,
                peers: &response.peers,
            })
        } else {
            None
        };
        let policy = AnnouncePolicy::public(&self.config);
        let independent_tier = policy.all_tiers || swarm.tier_count() == 1;
        let local_update = active
            && public
            && !flight.selection_invalidated
            && ((independent_tier && policy.all_trackers)
                || (keeps_selection && (independent_tier || tier == 0)));
        if success && selected {
            swarm.promote(index);
        }
        if local_update {
            self.announces.schedule(
                tracker_key,
                &mut swarm.trackers[index],
                deadline.map(|when| Schedule {
                    regular: true,
                    when,
                }),
            );
        } else {
            self.refresh(key);
        }
        peers
    }

    /// Whether any swarm of the torrent still has `stopped` announces waiting to be
    /// dispatched (its stop window is open). Dispatched jobs are the caller's to track.
    #[must_use]
    pub fn stops_pending(&self, id: Id20) -> bool {
        self.torrents
            .get(&id)
            .is_some_and(|torrent| torrent.swarms.iter().any(|swarm| swarm.stopping.is_some()))
            || self.retiring.has_pending(id)
    }

    /// The primary swarm's trackers in tier order, or nothing for an unknown torrent.
    #[must_use]
    pub fn tracker_views(&self, id: Id20) -> Vec<TrackerView> {
        self.torrents
            .get(&id)
            .and_then(|torrent| torrent.swarms.first())
            .map(Swarm::views)
            .unwrap_or_default()
    }

    /// Tracker status for one swarm of a torrent registered with an [InfoHash].
    #[must_use]
    pub fn tracker_views_for_swarm(&self, id: Id20, kind: SwarmKind) -> Vec<TrackerView> {
        self.torrents
            .get(&id)
            .and_then(|torrent| torrent.swarms.iter().find(|swarm| swarm.kind == Some(kind)))
            .map(Swarm::views)
            .unwrap_or_default()
    }

    /// Return one due scrape batch. Only active, successfully contacted trackers are enrolled.
    /// The caller takes ownership of the batch and controls its I/O concurrency.
    pub fn poll_scrape(&mut self, now: Instant) -> Option<ScrapeJob> {
        self.poll_scrape_where(now, |_| true)
    }

    /// Return a due scrape batch whose endpoint is available to the caller.
    /// Exclude in-flight endpoints until their responses can update the scrape schedule.
    pub fn poll_scrape_where(
        &mut self,
        now: Instant,
        eligible: impl Fn(&Url) -> bool,
    ) -> Option<ScrapeJob> {
        self.expire_stops(now);
        self.scrapes.poll(
            now,
            scrape::effective_scrape_interval(self.config.scrape_interval),
            eligible,
        )
    }

    /// Next wake-up for a dispatchable announce, scrape or pending stop expiration.
    /// Saturated queues become visible again when the caller reports a result.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Instant> {
        self.next_deadline_with_scrapes(Some(|_: &Url| true))
    }

    /// Next wake-up for announces, stop expiration or a scrape at an eligible endpoint.
    /// Pass `None` when there is no capacity for any scrape.
    #[must_use]
    pub fn next_deadline_with_scrapes(
        &self,
        eligible: Option<impl Fn(&Url) -> bool>,
    ) -> Option<Instant> {
        [
            self.announces.next_deadline(),
            eligible.and_then(|filter| self.scrapes.next_deadline(filter)),
            self.stop_expirations.first().map(|&(deadline, _)| deadline),
            self.retiring.deadline(),
        ]
        .into_iter()
        .flatten()
        .min()
    }

    fn begin_stop(&mut self, key: SwarmKey, now: Instant) {
        let Some(torrent) = self.torrents.get_mut(&key.torrent) else {
            return;
        };
        let swarm = &mut torrent.swarms[key.index];
        if swarm.stopping.is_none() {
            let mut remaining = 0;
            for (index, tracker) in swarm.trackers.iter_mut().enumerate() {
                suspend_scrape(
                    &mut self.scrapes,
                    swarm.id,
                    TrackerKey { swarm: key, index },
                    tracker,
                );
                let awaiting_registration = tracker
                    .flight
                    .is_some_and(|flight| flight.register_on_success);
                remaining += usize::from(tracker.registered || awaiting_registration);
            }
            if remaining > 0 {
                let deadline = now.checked_add(self.config.stop_timeout).unwrap_or(now);
                swarm.stopping = Some(StopWindow {
                    since: now,
                    deadline,
                    remaining,
                });
                self.stop_expirations.insert((deadline, key));
            }
        }
        self.refresh(key);
    }

    fn finish_stop(&mut self, key: SwarmKey, now: Instant) {
        if let Some(swarm) = self
            .torrents
            .get_mut(&key.torrent)
            .and_then(|torrent| torrent.swarms.get_mut(key.index))
            && let Some(stop) = swarm.stopping.take()
        {
            self.stop_expirations.remove(&(stop.deadline, key));
            for tracker in &mut swarm.trackers {
                tracker.registered = false;
                if let Some(flight) = &mut tracker.flight {
                    flight.register_on_success = false;
                }
                if swarm.activity == Activity::Active {
                    tracker.start(now);
                }
            }
        }
    }

    fn expire_stops(&mut self, now: Instant) {
        while let Some(&(deadline, key)) = self.stop_expirations.first() {
            if deadline > now {
                break;
            }
            self.finish_stop(key, now);
            self.refresh(key);
        }
    }

    fn refresh(&mut self, key: SwarmKey) {
        let Some(torrent) = self.torrents.get_mut(&key.torrent) else {
            return;
        };
        let public = torrent.is_public();
        if !public {
            private::schedule_fallback(&mut self.announces, key.torrent, torrent, &self.config);
        }
        let swarms = &mut torrent.swarms;
        let swarm = &mut swarms[key.index];
        let announces = &mut self.announces;
        let mut schedule = |index, tracker: &mut Tracker, schedule| {
            announces.schedule(TrackerKey { swarm: key, index }, tracker, schedule);
        };
        if let Some(stop) = &swarm.stopping {
            for (index, tracker) in swarm.trackers.iter_mut().enumerate() {
                let ready = tracker.flight.is_none() && tracker.registered;
                schedule(
                    index,
                    tracker,
                    ready.then_some(Schedule {
                        regular: false,
                        when: stop.since,
                    }),
                );
            }
        } else if public {
            swarm.schedule(&self.config, |index, tracker, deadline| {
                schedule(
                    index,
                    tracker,
                    deadline.map(|when| Schedule {
                        regular: true,
                        when,
                    }),
                );
            });
        }
        if swarm.removable() && swarms.iter().all(Swarm::removable) {
            for (swarm_index, swarm) in swarms.iter().enumerate() {
                let swarm_key = SwarmKey {
                    torrent: key.torrent,
                    index: swarm_index,
                };
                for (index, tracker) in swarm.trackers.iter().enumerate() {
                    if let Some(url) = &tracker.scrape_url {
                        self.scrapes.remove(
                            url,
                            swarm.id,
                            TrackerKey {
                                swarm: swarm_key,
                                index,
                            },
                        );
                    }
                }
            }
            self.torrents.remove(&key.torrent);
        }
    }
}

fn suspend_scrape(scrapes: &mut Scrapes, hash: Id20, key: TrackerKey, tracker: &mut Tracker) {
    if std::mem::take(&mut tracker.scraping)
        && let Some(url) = &tracker.scrape_url
    {
        scrapes.suspend(url, hash, key);
    }
}
