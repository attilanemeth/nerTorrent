//! Tracker announces and scrapes for every torrent of the session.
//!
//! One driver task owns `nt_tracker::scheduler::AnnounceScheduler`: BEP 12 tiers (try the
//! trackers of a tier in order after one shuffle, promote the one that works, fall to the
//! next tier only when a whole tier fails), the tracker's `interval` and `min_interval` next
//! to our own floor, per-host and global concurrency caps, failure backoff, and the
//! started / completed / stopped events. Torrents register with the driver and watch nothing
//! else of it; the driver sends the peers an announce returned straight to the torrent actor.
//!
//! HTTP(S) goes through `nt_tracker::TrackerClient` built with a [`TrackerPolicy`], which
//! checks the destination, the DNS answer and every redirect. `udp://` goes through the
//! session's UDP socket (`UdpTrackerHandle`) when there is one, to an address the same client
//! resolved under the same policy. Logs name a tracker by scheme, host and port only
//! (`tracker_log_origin`): announce URLs carry passkeys.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nt_core::{Id20, InfoHash, PeerId, SwarmKind};
use nt_tracker::scheduler::{
    AnnounceJob, AnnounceScheduler, SchedulerConfig, ScrapeCounts, ScrapeError, ScrapeJob,
    TorrentState as SchedState,
};
use nt_tracker::udp_client::UdpTrackerHandle;
use nt_tracker::{
    AnnounceRequest, AnnounceResponse, Event, HttpTrackerSource, ScrapeResponse, TrackerClient,
    TrackerError, is_public_peer_addr, tracker_log_origin,
};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::{Id, JoinSet};
use tracing::debug;
use url::Url;

use crate::addr::url_is_local;
use crate::detail::{TrackerDetail, TrackerState};
use crate::torrent::{Control, TorrentMsg};
use crate::util::random_u64;

mod failure;
pub(crate) use failure::Issues;
pub use failure::TrackerIssue;
use failure::{FailureReporter, Operation, failure_message};

/// Upper bound on tracker URLs a torrent announces to.
pub(crate) const MAX_TRACKERS: usize = 32;
/// Peers asked for in every regular announce.
const NUM_WANT: u32 = 200;
/// Longest a regular announce may take.
const ANNOUNCE_TIMEOUT: Duration = Duration::from_secs(60);
/// Scrapes have their own I/O budget so announce and stopped jobs can still run.
const SCRAPES_IN_FLIGHT: usize = 8;
const SCRAPE_TIMEOUT: Duration = Duration::from_secs(30);
/// Quiet time before re-announcing because the mapped port changed (coalesces flapping).
const PORT_CHANGE_DEBOUNCE: Duration = Duration::from_secs(2);
/// Time `stopped` announces get after a torrent is removed or the session shuts down.
const STOP_TIMEOUT: Duration = Duration::from_secs(3);
/// Longest wait a tracker can impose between two announces (a hostile or buggy `interval`
/// of years would silence the torrent for good).
const MAX_TRACKER_INTERVAL: u32 = 2 * 60 * 60;
/// Longest an announce waits for room in the torrent's mailbox before dropping its peers.
const DELIVERY_WAIT: Duration = Duration::from_secs(5);
/// Bound on the command queue; registration commands are rare and small.
const COMMANDS: usize = 256;

/// What the driver needs to know about a torrent.
pub(crate) struct Registration {
    pub info_hash: InfoHash,
    /// Tiers of announce URLs as the torrent or magnet link gave them.
    pub tiers: Vec<Vec<String>>,
    pub peer_id: PeerId,
    /// Current swarm identity and transfer counters.
    pub ctl: watch::Receiver<Control>,
    /// Peers an announce returns go here.
    pub events: mpsc::Sender<TorrentMsg>,
    /// Current user-actionable rejections, shared with the torrent handle.
    pub issues: watch::Sender<Issues>,
    /// The torrent has everything already: no `completed` event is due.
    pub complete: bool,
}

enum Cmd {
    Add(Registration),
    JoinHybridSwarm(Id20),
    Completed(Id20),
    /// Suspend announces and send `stopped` to the trackers contacted; the registration stays.
    Pause(Id20),
    /// Undo `Pause`: a new tracker session (`started`); `complete` picks seeding.
    Resume(Id20, bool),
    /// Announce now (the tracker's `min interval` still applies, see `force_reannounce`).
    Reannounce(Id20),
    Remove(Id20, oneshot::Sender<()>),
    /// The state of the torrent's trackers (empty for an unknown torrent).
    Query(Id20, oneshot::Sender<Vec<TrackerDetail>>),
}

/// What torrents announce through. Clones share the driver.
#[derive(Clone)]
pub(crate) struct Trackers {
    tx: mpsc::Sender<Cmd>,
}

impl std::fmt::Debug for Trackers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Trackers").finish_non_exhaustive()
    }
}

/// Settings of the driver.
pub(crate) struct Params {
    pub client: TrackerClient,
    /// One client per UDP socket (IPv4 first, then IPv6 on a dual-stack session).
    pub udp: Vec<(UdpTrackerHandle, bool)>,
    /// Refuse `udp://` trackers (they cannot go through a proxy and must not go direct).
    pub block_udp: bool,
    /// Announce to HTTP(S) trackers once over IPv4 and once over IPv6 (dual-stack session).
    pub http_dual: bool,
    /// Our own floor between two announces to one tracker.
    pub min_interval: Duration,
    pub scrape_interval: Duration,
    /// The port announced; changes make the driver announce again.
    pub port: watch::Receiver<u16>,
}

impl Trackers {
    #[cfg(test)]
    pub(crate) fn capture_completions() -> (Self, impl FnMut(Id20) -> usize) {
        let (tx, mut rx) = mpsc::channel(COMMANDS);
        let count = move |id| {
            std::iter::from_fn(|| rx.try_recv().ok())
                .filter(|cmd| matches!(cmd, Cmd::Completed(torrent) if *torrent == id))
                .count()
        };
        (Self { tx }, count)
    }

    /// Starts the driver task; it ends once every clone of the handle is gone and the
    /// `stopped` announces are out.
    pub(crate) fn spawn(params: Params) -> Self {
        let (tx, rx) = mpsc::channel(COMMANDS);
        let (done_tx, done_rx) = mpsc::channel(256);
        let transport = Arc::new(Transport {
            client: params.client,
            udp: params
                .udp
                .into_iter()
                .map(|(handle, v6)| Udp { handle, v6 })
                .collect(),
            block_udp: params.block_udp,
            http_dual: params.http_dual,
        });
        let config = SchedulerConfig {
            // BEP 12: lower tiers are fallbacks, one working tracker per tier.
            announce_to_all_tiers: false,
            announce_to_all_trackers: false,
            max_trackers_per_torrent: MAX_TRACKERS,
            min_interval: params.min_interval,
            // Keep retrying a tracker that is down (backoff tops out at an hour).
            max_failures: u32::MAX,
            stop_timeout: STOP_TIMEOUT,
            scrape_interval: params.scrape_interval,
            num_want: Some(NUM_WANT),
            ..SchedulerConfig::default()
        };
        let driver = Driver {
            transport,
            sched: AnnounceScheduler::new(config),
            live: HashMap::new(),
            deferred: HashMap::new(),
            inflight: HashMap::new(),
            seen: HashMap::new(),
            failures: FailureReporter::default(),
            stopping: HashMap::new(),
            port: params.port,
            port_due: None,
            done_tx,
        };
        tokio::spawn(driver.run(rx, done_rx));
        Self { tx }
    }

    /// Starts announcing for a torrent.
    pub(crate) fn add(&self, reg: Registration) {
        self.send(Cmd::Add(reg));
    }

    pub(crate) fn join_hybrid_swarm(&self, id: Id20) {
        self.send(Cmd::JoinHybridSwarm(id));
    }

    /// The torrent finished downloading: tell every tracker it announced to.
    pub(crate) fn completed(&self, info_hash: Id20) {
        self.send(Cmd::Completed(info_hash));
    }

    /// Suspends the torrent's announces and sends `stopped` to the trackers contacted; the
    /// registration is kept for [`Self::resume`].
    pub(crate) fn pause(&self, info_hash: Id20) {
        self.send(Cmd::Pause(info_hash));
    }

    /// Ends a [`Self::pause`]: announces `started` again.
    pub(crate) fn resume(&self, info_hash: Id20, complete: bool) {
        self.send(Cmd::Resume(info_hash, complete));
    }

    /// Announces to the trackers as soon as their minimum interval allows (the scheduler's
    /// `force_reannounce`: it clears our failure backoff and the regular timer, but a tracker's
    /// own `min interval` and our configured floor still hold, as in libtorrent).
    pub(crate) fn reannounce(&self, info_hash: Id20) {
        self.send(Cmd::Reannounce(info_hash));
    }

    /// Stops announcing and sends `stopped` to the trackers contacted. Resolves once those
    /// are out, or after a short timeout.
    pub(crate) async fn remove(&self, info_hash: Id20) {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(Cmd::Remove(info_hash, tx)).await.is_ok() {
            let _ = tokio::time::timeout(STOP_TIMEOUT + Duration::from_secs(1), rx).await;
        }
    }

    /// The torrent's trackers with the outcome of their announces; empty if the torrent is
    /// not registered (or the driver is gone).
    pub(crate) async fn query(&self, info_hash: Id20) -> Vec<TrackerDetail> {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(Cmd::Query(info_hash, tx)).await.is_err() {
            return Vec::new();
        }
        rx.await.unwrap_or_default()
    }

    fn send(&self, cmd: Cmd) {
        if let Err(mpsc::error::TrySendError::Full(cmd)) = self.tx.try_send(cmd) {
            // A burst of registrations: wait for room instead of losing one.
            let tx = self.tx.clone();
            tokio::spawn(async move {
                let _ = tx.send(cmd).await;
            });
        }
    }
}

struct Udp {
    handle: UdpTrackerHandle,
    /// The mux socket's address family.
    v6: bool,
}

/// The wires: HTTP(S) client and the session's UDP socket.
struct Transport {
    client: TrackerClient,
    udp: Vec<Udp>,
    block_udp: bool,
    /// Announce to HTTP(S) trackers once per address family.
    http_dual: bool,
}

type AnnounceResult = Result<(AnnounceResponse, bool), TrackerError>;

impl Transport {
    /// Announces to `url`. Also says whether the tracker that answered is on the local
    /// network, so that private peers in its answer are believable.
    ///
    /// A dual-stack session announces once per address family (HTTP: one connection over
    /// IPv4 and one over IPv6; UDP: one exchange from each socket) and merges the answers, as
    /// libtorrent does per listen socket. A tracker only learns the address a request comes
    /// from and mostly answers with peers of that family, so a single announce over IPv6
    /// alone hid the (usually much larger) IPv4 half of the swarm.
    async fn announce(
        &self,
        url: &Url,
        req: &AnnounceRequest,
        observed: &mut [Option<TrackerError>; 2],
    ) -> AnnounceResult {
        match url.scheme() {
            "http" | "https" if self.http_dual => {
                let tracker = self.client.http_tracker(url.as_str());
                let local = |r: Result<(AnnounceResponse, HttpTrackerSource), TrackerError>| {
                    r.map(|(resp, source)| (resp, source_is_local(source, url.as_str())))
                };
                let on = async |v6, slot: &mut Option<TrackerError>| {
                    let result = tracker.announce_with_source_over(req, v6).await;
                    record_failure(Some(local(result)), slot)
                };
                let [first, second] = observed;
                let (v4, v6) = tokio::join!(on(false, first), on(true, second));
                merge_announces(v4, v6)
            }
            "http" | "https" => {
                let (resp, source) = self
                    .client
                    .http_tracker(url.as_str())
                    .announce_with_source(req)
                    .await?;
                Ok((resp, source_is_local(source, url.as_str())))
            }
            "udp" if self.block_udp => Err(TrackerError::Network(
                "UDP trackers are not used with force_proxy".into(),
            )),
            "udp" => {
                // One exchange from each socket whose family the tracker has an address in.
                let on = async |udp: Option<&Udp>| match udp {
                    Some(udp) => self.udp_announce(udp, url, req).await,
                    None => None,
                };
                let [first, second] = observed;
                let (first, second) = tokio::join!(
                    async { record_failure(on(self.udp.first()).await, first) },
                    async { record_failure(on(self.udp.get(1)).await, second) },
                );
                if first.is_some() || second.is_some() {
                    return merge_announces(first, second);
                }
                // No UDP socket, or the tracker is only reachable in the other address
                // family: a one-off socket. Resolve once (any family) and announce to that
                // address, so the address that answers is the one judged for locality (no
                // second lookup a rebinding DNS could answer differently).
                let Some(addr) = self.client.resolve_udp_endpoint(url.as_str(), None).await? else {
                    return Err(TrackerError::Network(
                        "no permitted UDP tracker address".into(),
                    ));
                };
                let resp = self.client.announce_to(addr, url, req).await?;
                Ok((resp, endpoint_is_local(addr)))
            }
            other => Err(TrackerError::UnsupportedScheme(other.to_owned())),
        }
    }

    /// Announces from one UDP socket; `None` when the tracker has no address in its family.
    async fn udp_announce(
        &self,
        udp: &Udp,
        url: &Url,
        req: &AnnounceRequest,
    ) -> Option<Result<(AnnounceResponse, bool), TrackerError>> {
        let addr = match self
            .client
            .resolve_udp_endpoint(url.as_str(), Some(udp.v6))
            .await
        {
            Ok(Some(addr)) => addr,
            Ok(None) => return None,
            Err(e) => return Some(Err(e)),
        };
        Some(
            udp.handle
                .announce(addr, req.clone())
                .await
                .map(|resp| (resp, endpoint_is_local(addr)))
                .map_err(udp_error),
        )
    }

    async fn scrape(&self, job: &ScrapeJob) -> Result<ScrapeResponse, TrackerError> {
        let url = job.url.as_str();
        // Guard both the shared socket and the one-off UDP fallback before resolving the URL.
        if self.block_udp && job.url.scheme() == "udp" {
            return Err(TrackerError::Network(
                "UDP trackers are not used with force_proxy".into(),
            ));
        }
        if job.url.scheme() == "udp" {
            for udp in &self.udp {
                let Some(addr) = self.client.resolve_udp_endpoint(url, Some(udp.v6)).await? else {
                    continue;
                };
                // The scheduler holds wire hashes, so wrap them without changing their bytes.
                let hashes: Vec<_> = job.info_hashes.iter().copied().map(InfoHash::V1).collect();
                let entries = udp.handle.scrape(addr, &hashes).await.map_err(udp_error)?;
                return Ok(ScrapeResponse {
                    entries: entries
                        .into_iter()
                        .map(|(h, entry)| (h.wire_id(), entry))
                        .collect(),
                    min_request_interval: None,
                });
            }
        }
        // HTTP(S) uses the same policy and configured proxy client as announces.
        self.client
            .scrape_with_metadata(url, &job.info_hashes)
            .await
    }
}

fn udp_error(error: nt_tracker::udp_client::UdpTrackerError) -> TrackerError {
    use nt_tracker::udp_client::UdpTrackerError;
    match error {
        UdpTrackerError::Timeout => TrackerError::Timeout,
        UdpTrackerError::TrackerFailure(reason) => TrackerError::Failure(reason),
        UdpTrackerError::Protocol(error) => error,
        other => TrackerError::Network(other.to_string()),
    }
}

/// Whether peers from an HTTP tracker may be private addresses. The address that answered
/// (after redirects) decides; the URL's host text is only the fallback when it is unknown.
fn source_is_local(source: HttpTrackerSource, url: &str) -> bool {
    match source {
        HttpTrackerSource::Public => false,
        HttpTrackerSource::NonPublic => true,
        HttpTrackerSource::Unknown => url_is_local(url),
    }
}

/// Merges the answers of one announce sent over each address family (`None`: not sent).
/// Succeeds if either answer did: peers of both (without duplicates; non-public ones only
/// from an answer that came from the local network), the shorter interval, the stricter
/// minimum interval and the larger swarm counts. With both failed, prefer an actual request
/// failure over an address family that had no usable address.
fn merge_announces(
    first: Option<AnnounceResult>,
    second: Option<AnnounceResult>,
) -> AnnounceResult {
    let (a, b) = match (first, second) {
        (Some(Ok(a)), Some(Ok(b))) => (a, b),
        (Some(Ok(a)), _) | (_, Some(Ok(a))) => return Ok(a),
        (Some(Err(TrackerError::NoAddressForFamily)), Some(Err(e))) => return Err(e),
        (Some(Err(e)), _) | (None, Some(Err(e))) => return Err(e),
        (None, None) => {
            return Err(TrackerError::Network("no permitted tracker address".into()));
        }
    };
    let ((mut resp, a_local), (other, b_local)) = (a, b);
    let local = a_local || b_local;
    if local && !a_local {
        resp.peers.retain(|p| is_public_peer_addr(*p));
    }
    let seen: std::collections::HashSet<SocketAddr> = resp.peers.iter().copied().collect();
    resp.peers.extend(
        other
            .peers
            .into_iter()
            .filter(|p| !seen.contains(p) && (b_local || !local || is_public_peer_addr(*p))),
    );
    resp.interval = resp.interval.min(other.interval);
    resp.min_interval = resp.min_interval.max(other.min_interval);
    resp.complete = resp.complete.max(other.complete);
    resp.incomplete = resp.incomplete.max(other.incomplete);
    resp.warning = resp.warning.or(other.warning);
    resp.tracker_id = resp.tracker_id.or(other.tracker_id);
    Ok((resp, local))
}

/// Retain the outcome of each request even if the overall announce times out.
fn record_failure(
    result: Option<AnnounceResult>,
    slot: &mut Option<TrackerError>,
) -> Option<AnnounceResult> {
    if let Some(Err(error)) = &result
        && *error != TrackerError::NoAddressForFamily
    {
        *slot = Some(error.clone());
    }
    result
}

fn endpoint_is_local(addr: SocketAddr) -> bool {
    !is_public_peer_addr(addr)
}

struct Done {
    job: AnnounceJob,
    result: AnnounceResult,
    extra_failures: [Option<TrackerError>; 2],
    issues: watch::Sender<Issues>,
    /// Space reserved by the announce task before it releases its scheduler slot.
    delivery: Option<mpsc::OwnedPermit<TorrentMsg>>,
}

fn scrape_endpoint_idle(active: &HashMap<Id, (ScrapeJob, Instant)>, url: &Url) -> bool {
    !active.values().any(|(job, _)| job.url.as_ref() == url)
}

/// What the last announces to one tracker URL for one swarm showed.
#[derive(Default)]
struct Seen {
    /// When the last regular announce was started.
    attempt: Option<Instant>,
    /// The last finished announce: `Err` holds the (cleaned) message.
    result: Option<Result<(), String>>,
    seeders: Option<u32>,
    leechers: Option<u32>,
}

struct Live {
    info_hash: InfoHash,
    peer_id: PeerId,
    ctl: watch::Receiver<Control>,
    events: mpsc::Sender<TorrentMsg>,
    issues: watch::Sender<Issues>,
}

struct Driver {
    transport: Arc<Transport>,
    sched: AnnounceScheduler,
    live: HashMap<Id20, Live>,
    /// Torrents re-added while their previous run's `stopped` jobs still drain.
    deferred: HashMap<Id20, Registration>,
    inflight: HashMap<Id20, usize>,
    /// Announce outcomes per torrent, swarm and tracker URL, for [`Cmd::Query`].
    seen: HashMap<Id20, HashMap<(Id20, Arc<Url>), Seen>>,
    failures: FailureReporter,
    /// Removals waiting for their `stopped` announces, with the give-up time.
    stopping: HashMap<Id20, (Vec<oneshot::Sender<()>>, Instant)>,
    port: watch::Receiver<u16>,
    port_due: Option<Instant>,
    done_tx: mpsc::Sender<Done>,
}

impl Driver {
    async fn run(mut self, mut rx: mpsc::Receiver<Cmd>, mut done_rx: mpsc::Receiver<Done>) {
        self.port.borrow_and_update();
        let mut port_alive = true;
        let mut closing_since: Option<Instant> = None;
        let mut scrapes = JoinSet::new();
        let mut active_scrapes = HashMap::<Id, (ScrapeJob, Instant)>::new();
        loop {
            let now = Instant::now();
            self.retry_deferred(now);
            if self.port_due.is_some_and(|due| due <= now) {
                self.port_due = None;
                let ids: Vec<Id20> = self.live.keys().copied().collect();
                for id in ids {
                    self.sched.force_reannounce(id, now);
                }
            }
            self.dispatch(now);
            if closing_since.is_none() {
                self.dispatch_scrapes(now, &mut scrapes, &mut active_scrapes);
            }
            self.finish_stops(now);
            if let Some(since) = closing_since
                && ((self.inflight.values().all(|n| *n == 0)
                    && !self.live.keys().any(|id| self.sched.stops_pending(*id)))
                    || now.duration_since(since) > STOP_TIMEOUT + Duration::from_secs(1))
            {
                return;
            }
            let scrape_eligible = (scrapes.len() < SCRAPES_IN_FLIGHT && closing_since.is_none())
                .then_some(|url: &Url| scrape_endpoint_idle(&active_scrapes, url));
            let wake = [
                self.sched.next_deadline_with_scrapes(scrape_eligible),
                self.port_due,
                self.stopping.values().map(|(_, d)| *d).min(),
                (!self.deferred.is_empty()).then(|| now + Duration::from_secs(1)),
            ]
            .into_iter()
            .flatten()
            .min();
            let sleep = async {
                match wake {
                    Some(at) => tokio::time::sleep(at.saturating_duration_since(now)).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                cmd = rx.recv(), if closing_since.is_none() => match cmd {
                    Some(cmd) => self.command(cmd, Instant::now()),
                    None => {
                        // The session is gone: say goodbye to what is still registered.
                        let now = Instant::now();
                        closing_since = Some(now);
                        scrapes.abort_all();
                        let ids: Vec<Id20> = self.live.keys().copied().collect();
                        for id in ids {
                            self.sched.remove_torrent(id, now);
                        }
                    }
                },
                Some(done) = done_rx.recv() => self.on_done(done),
                done = scrapes.join_next_with_id(), if !scrapes.is_empty() => {
                    if let Some(done) = done {
                        let (id, result) = match done {
                            Ok((id, result)) => (id, result),
                            Err(error) if error.is_cancelled() => {
                                active_scrapes.remove(&error.id());
                                continue;
                            }
                            Err(error) => (error.id(), Err(TrackerError::Network("scrape task failed".into()))),
                        };
                        let Some((job, sent_at)) = active_scrapes.remove(&id) else {
                            continue;
                        };
                        self.on_scrape_done(job, sent_at, result);
                    }
                }
                r = self.port.changed(), if port_alive => {
                    if r.is_err() {
                        port_alive = false;
                    } else {
                        self.port_due.get_or_insert(Instant::now() + PORT_CHANGE_DEBOUNCE);
                    }
                }
                () = sleep => {}
            }
        }
    }

    fn command(&mut self, cmd: Cmd, now: Instant) {
        match cmd {
            Cmd::Add(reg) => self.add(reg, now),
            Cmd::JoinHybridSwarm(id) => self.sync_swarms(id, now),
            Cmd::Completed(id) => {
                if self.live.contains_key(&id) {
                    self.sched.set_state(id, SchedState::Completed, now);
                }
            }
            Cmd::Pause(id) => {
                if self.live.contains_key(&id) && !self.stopping.contains_key(&id) {
                    self.sched.set_state(id, SchedState::Paused, now);
                }
            }
            Cmd::Resume(id, complete) => {
                if self.live.contains_key(&id) && !self.stopping.contains_key(&id) {
                    let state = if complete {
                        SchedState::Seeding
                    } else {
                        SchedState::Downloading
                    };
                    self.sched.set_state(id, state, now);
                }
            }
            Cmd::Reannounce(id) => {
                if self.live.contains_key(&id) && !self.stopping.contains_key(&id) {
                    self.sched.force_reannounce(id, now);
                }
            }
            Cmd::Query(id, reply) => {
                let _ = reply.send(self.details(id, now));
            }
            Cmd::Remove(id, done) => {
                self.deferred.remove(&id);
                self.sched.remove_torrent(id, now);
                if self.live.contains_key(&id) {
                    let entry = self.stopping.entry(id).or_insert_with(|| {
                        (Vec::new(), now + STOP_TIMEOUT + Duration::from_millis(500))
                    });
                    entry.0.push(done);
                } else {
                    let _ = done.send(());
                }
            }
        }
    }

    fn add(&mut self, reg: Registration, now: Instant) {
        let id = reg.info_hash.wire_id();
        if self.live.contains_key(&id) {
            if self.stopping.contains_key(&id) {
                // Removed a moment ago and re-added: start once the old run is stopped.
                self.deferred.insert(id, reg);
            }
            return;
        }
        let tiers: Vec<Vec<Url>> = reg
            .tiers
            .iter()
            .map(|tier| tier.iter().filter_map(|u| Url::parse(u).ok()).collect())
            .collect();
        let seed = random_u64();
        let added = self
            .sched
            .add_torrent_with_info_hash(reg.info_hash, tiers, seed, now);
        if !added {
            self.deferred.insert(id, reg);
            return;
        }
        if reg.complete {
            self.sched.set_state(id, SchedState::Seeding, now);
        }
        self.live.insert(
            id,
            Live {
                info_hash: reg.info_hash,
                peer_id: reg.peer_id,
                ctl: reg.ctl,
                events: reg.events,
                issues: reg.issues,
            },
        );
        // A promotion can arrive before a deferred add has reached the scheduler.
        self.sync_swarms(id, now);
    }

    fn sync_swarms(&mut self, id: Id20, now: Instant) {
        if let Some(live) = self.live.get_mut(&id)
            && !self.stopping.contains_key(&id)
        {
            let hash = live.ctl.borrow().swarm_hash;
            if hash != live.info_hash && self.sched.join_hybrid_swarm(id, hash, random_u64(), now) {
                live.info_hash = hash;
            }
        }
    }

    fn retry_deferred(&mut self, now: Instant) {
        if self.deferred.is_empty() {
            return;
        }
        let ids: Vec<Id20> = self.deferred.keys().copied().collect();
        for id in ids {
            if self.live.contains_key(&id) {
                continue;
            }
            if let Some(reg) = self.deferred.remove(&id) {
                self.add(reg, now);
            }
        }
    }

    /// Starts every announce that is due.
    fn dispatch(&mut self, now: Instant) {
        while let Some(job) = self.sched.poll(now) {
            let Some(live) = self.live.get(&job.torrent) else {
                self.sched.on_response(
                    job,
                    Err(&TrackerError::Network("torrent gone".into())),
                    now,
                );
                continue;
            };
            let c = *live.ctl.borrow();
            let mut req = job.request(live.peer_id, *self.port.borrow());
            req.left = c.left;
            req.downloaded = c.downloaded;
            req.uploaded = c.uploaded;
            if job.event != Some(Event::Stopped) {
                self.seen
                    .entry(job.torrent)
                    .or_default()
                    .entry((job.swarm_id(), Arc::clone(&job.url)))
                    .or_default()
                    .attempt = Some(now);
            }
            *self.inflight.entry(job.torrent).or_default() += 1;
            let transport = Arc::clone(&self.transport);
            let events = live.events.clone();
            let issues = live.issues.clone();
            let done = self.done_tx.clone();
            tokio::spawn(announce_task(transport, job, req, events, issues, done));
        }
    }

    fn dispatch_scrapes(
        &mut self,
        now: Instant,
        tasks: &mut JoinSet<Result<ScrapeResponse, TrackerError>>,
        active: &mut HashMap<Id, (ScrapeJob, Instant)>,
    ) {
        while tasks.len() < SCRAPES_IN_FLIGHT {
            // The response may introduce or extend an endpoint's minimum before the next batch.
            let Some(job) = self
                .sched
                .poll_scrape_where(now, |url| scrape_endpoint_idle(active, url))
            else {
                break;
            };
            let transport = Arc::clone(&self.transport);
            let request = job.clone();
            let task = tasks.spawn(async move {
                tokio::time::timeout(SCRAPE_TIMEOUT, transport.scrape(&request))
                    .await
                    .unwrap_or(Err(TrackerError::Timeout))
            });
            active.insert(task.id(), (job, now));
        }
    }

    fn on_done(&mut self, done: Done) {
        let now = Instant::now();
        let hash = done.job.swarm_id();
        let failures = || {
            done.result
                .as_ref()
                .err()
                .into_iter()
                .chain(done.extra_failures.iter().flatten())
        };
        for error in failures() {
            self.failures
                .log(Operation::Announce, &done.job.url, &[hash], error, now);
        }
        let id = done.job.torrent;
        let live = self
            .live
            .get(&id)
            .filter(|live| live.issues.same_channel(&done.issues));
        if live.is_some()
            && let Some(n) = self.inflight.get_mut(&id)
        {
            *n = n.saturating_sub(1);
            if *n == 0 {
                self.inflight.remove(&id);
            }
        }
        if done.job.event != Some(Event::Stopped)
            && let Some(live) = live
            && !self.stopping.contains_key(&id)
        {
            self.failures.update_issues(
                &live.issues,
                Operation::Announce,
                &done.job.url,
                hash,
                failures(),
            );
            let seen = self
                .seen
                .entry(id)
                .or_default()
                .entry((done.job.swarm_id(), Arc::clone(&done.job.url)))
                .or_default();
            match &done.result {
                Ok((resp, _)) => {
                    seen.result = Some(Ok(()));
                    seen.seeders = resp.complete.or(seen.seeders);
                    seen.leechers = resp.incomplete.or(seen.leechers);
                }
                Err(e) => {
                    seen.result = Some(Err(failure_message(&done.job.url, e)));
                }
            }
        }
        let response = done.result.as_ref().map(|(resp, _)| resp);
        let peers_for = self
            .sched
            .on_response_with_peers(done.job, response, now)
            .filter(|tagged| !tagged.peers.is_empty())
            .map(|tagged| (tagged.torrent, tagged.swarm_id));
        if let Some((id, swarm_id)) = peers_for
            && !self.stopping.contains_key(&id)
            && let Ok((resp, local)) = done.result
            && let Some(delivery) = done.delivery
        {
            delivery.send(TorrentMsg::TrackerPeers {
                swarm_id,
                peers: resp.peers,
                local,
            });
        }
    }

    fn on_scrape_done(
        &mut self,
        job: ScrapeJob,
        sent_at: Instant,
        result: Result<ScrapeResponse, TrackerError>,
    ) {
        let now = Instant::now();
        if let Err(error) = &result {
            self.failures
                .log(Operation::Scrape, &job.url, &job.info_hashes, error, now);
        } else if let Ok(response) = &result {
            let missing: Vec<_> = job
                .info_hashes
                .iter()
                .copied()
                .filter(|hash| {
                    !response
                        .entries
                        .iter()
                        .any(|(received, _)| received == hash)
                })
                .collect();
            if !missing.is_empty() {
                let error = TrackerError::InvalidResponse("scrape omitted requested info hashes");
                self.failures
                    .log(Operation::Scrape, &job.url, &missing, &error, now);
            }
        }
        for (id, hash, url) in self.sched.scrape_subscribers(&job, sent_at) {
            if let Some(live) = self.live.get(&id) {
                self.failures.update_issues(
                    &live.issues,
                    Operation::Scrape,
                    url,
                    hash,
                    result.as_ref().err(),
                );
            }
        }
        self.sched.on_scrape_response(
            job,
            sent_at,
            result.as_ref().map_err(ScrapeError::from),
            now,
        );
    }

    /// One row per URL. Status covers both swarms and counts prefer v1 when available.
    fn details(&self, id: Id20, now: Instant) -> Vec<TrackerDetail> {
        let Some(live) = self.live.get(&id) else {
            return Vec::new();
        };
        if self.stopping.contains_key(&id) {
            return Vec::new();
        }
        let seen = self.seen.get(&id);
        let hybrid = matches!(live.info_hash, InfoHash::Hybrid { .. });
        let (views, secondary) = if hybrid {
            let secondary = self
                .sched
                .tracker_views_for_swarm(id, SwarmKind::V2)
                .into_iter()
                .map(|view| (Arc::clone(&view.url), view))
                .collect();
            (
                self.sched.tracker_views_for_swarm(id, SwarmKind::V1),
                secondary,
            )
        } else {
            (self.sched.tracker_views(id), HashMap::new())
        };
        let primary_kind = if live.info_hash.v1().is_some() {
            SwarmKind::V1
        } else {
            SwarmKind::V2
        };
        let primary_id = live.info_hash.wire_id();
        let secondary_id = hybrid.then(|| live.info_hash.v2_swarm_id()).flatten();
        let mut downloaded = HashMap::new();
        for view in self.sched.scrape_state_for_swarm(id, primary_kind).chain(
            hybrid
                .then(|| self.sched.scrape_state_for_swarm(id, SwarmKind::V2))
                .into_iter()
                .flatten(),
        ) {
            if let Some(sample) = view.sample
                && let ScrapeCounts::Scrape(entry) = sample.counts
            {
                downloaded
                    .entry(view.url.as_str())
                    .or_insert(entry.downloaded);
            }
        }
        views
            .into_iter()
            .map(|v| {
                let other = secondary.get(&v.url);
                let seen_by_swarm =
                    |swarm_id| seen.and_then(|m| m.get(&(swarm_id, Arc::clone(&v.url))));
                let samples = [
                    seen_by_swarm(primary_id),
                    secondary_id.and_then(seen_by_swarm),
                ];
                let working = samples.iter().flatten().any(|s| s.result == Some(Ok(())));
                let error = samples
                    .iter()
                    .flatten()
                    .find_map(|s| s.result.as_ref()?.as_ref().err());
                let updating = v.in_flight || other.is_some_and(|view| view.in_flight);
                let state = if updating {
                    TrackerState::Updating
                } else if working {
                    TrackerState::Working
                } else if error.is_some() {
                    TrackerState::Error
                } else {
                    TrackerState::NotContacted
                };
                let next = v
                    .next
                    .into_iter()
                    .chain(other.and_then(|view| view.next))
                    .min();
                TrackerDetail {
                    url: v.url.as_str().to_owned(),
                    tier: u32::try_from(v.tier).unwrap_or(u32::MAX),
                    state,
                    last_error: if working { None } else { error.cloned() },
                    seeders: samples.iter().flatten().find_map(|s| s.seeders),
                    leechers: samples.iter().flatten().find_map(|s| s.leechers),
                    downloaded: downloaded.get(v.url.as_str()).copied(),
                    next_announce_in: next.map(|t| t.saturating_duration_since(now)),
                    last_announce_ago: samples
                        .iter()
                        .flatten()
                        .filter_map(|s| s.attempt)
                        .max()
                        .map(|t| now.saturating_duration_since(t)),
                }
            })
            .collect()
    }

    /// Answers removals whose `stopped` announces have all finished (or ran out of time).
    fn finish_stops(&mut self, now: Instant) {
        let ready: Vec<Id20> = self
            .stopping
            .iter()
            .filter(|(id, (_, deadline))| {
                // Queued stops (held back by the per-host or global limits) count too:
                // forgetting the torrent now would drop them as "torrent gone".
                (!self.inflight.contains_key(id) && !self.sched.stops_pending(**id))
                    || *deadline <= now
            })
            .map(|(id, _)| *id)
            .collect();
        for id in ready {
            self.live.remove(&id);
            self.seen.remove(&id);
            self.inflight.remove(&id);
            if let Some((waiters, _)) = self.stopping.remove(&id) {
                for w in waiters {
                    let _ = w.send(());
                }
            }
        }
    }
}

/// One announce: send it and return the response to the scheduler and peer discovery.
async fn announce_task(
    transport: Arc<Transport>,
    job: AnnounceJob,
    req: AnnounceRequest,
    events: mpsc::Sender<TorrentMsg>,
    issues: watch::Sender<Issues>,
    done: mpsc::Sender<Done>,
) {
    let limit = job.deadline.map_or(ANNOUNCE_TIMEOUT, |d| {
        d.saturating_duration_since(Instant::now())
    });
    let origin = tracker_log_origin(job.url.as_str()).unwrap_or_default();
    let mut extra_failures = [None, None];
    let outcome = match tokio::time::timeout(
        limit,
        transport.announce(&job.url, &req, &mut extra_failures),
    )
    .await
    {
        Ok(r) => r,
        Err(_) => Err(TrackerError::Timeout),
    };
    let result = match outcome {
        Ok((mut resp, local)) => {
            debug!(
                tracker = %origin,
                peers = resp.peers.len(),
                interval = resp.interval,
                min_interval = resp.min_interval,
                local,
                "announce ok"
            );
            resp.interval = resp.interval.min(MAX_TRACKER_INTERVAL);
            resp.min_interval = resp.min_interval.map(|m| m.min(MAX_TRACKER_INTERVAL));
            Ok((resp, local))
        }
        Err(e) => Err(e),
    };
    if let Err(error) = &result
        && let Some(slot) = extra_failures
            .iter_mut()
            .find(|failure| failure.as_ref() == Some(error))
    {
        // The driver's primary result will report this one.
        *slot = None;
    }
    let delivery = if job.event != Some(Event::Stopped)
        && result
            .as_ref()
            .is_ok_and(|(resp, _)| !resp.peers.is_empty())
    {
        // Backpressure occupies this announce's slot, while the driver can still poll
        // other trackers. The driver sends only if the scheduler accepts the response.
        // Bounded: a full actor mailbox must not hold the announce slot forever.
        match tokio::time::timeout(DELIVERY_WAIT, events.reserve_owned()).await {
            Ok(permit) => permit.ok(),
            Err(_) => {
                debug!(tracker = %origin, "torrent mailbox stayed full; dropping the announced peers");
                None
            }
        }
    } else {
        None
    };
    let _ = done
        .send(Done {
            job,
            result,
            extra_failures,
            issues,
            delivery,
        })
        .await;
}

#[cfg(test)]
mod tests {
    use nt_tracker::{HttpTrackerSource, TrackerPolicy};
    use tokio::net::UdpSocket;

    use super::*;

    fn resp(interval: u32, peers: &[&str]) -> AnnounceResponse {
        AnnounceResponse {
            interval,
            min_interval: None,
            complete: None,
            incomplete: None,
            peers: peers.iter().map(|p| p.parse().unwrap()).collect(),
            warning: None,
            tracker_id: None,
        }
    }

    #[test]
    fn merged_announce_has_the_peers_of_both_families() {
        let mut v4 = resp(1800, &["1.2.3.4:6881", "5.6.7.8:6881"]);
        v4.complete = Some(10);
        v4.min_interval = Some(60);
        let mut v6 = resp(900, &["[2001:db8::1]:6881", "1.2.3.4:6881"]);
        v6.complete = Some(12);
        v6.min_interval = Some(300);
        v6.tracker_id = Some("t".into());
        let (merged, local) =
            merge_announces(Some(Ok((v4, false))), Some(Ok((v6, false)))).unwrap();
        assert!(!local);
        assert_eq!(merged.peers.len(), 3, "the duplicate is dropped");
        assert_eq!(merged.interval, 900);
        assert_eq!(merged.min_interval, Some(300));
        assert_eq!(merged.complete, Some(12));
        assert_eq!(merged.tracker_id.as_deref(), Some("t"));
    }

    #[test]
    fn merged_announce_survives_one_failed_family() {
        let v4 = resp(1800, &["1.2.3.4:6881"]);
        let (merged, _) =
            merge_announces(Some(Ok((v4, false))), Some(Err(TrackerError::Timeout))).unwrap();
        assert_eq!(merged.peers.len(), 1);
        let v6 = resp(1800, &["[2001:db8::1]:6881"]);
        let (merged, _) = merge_announces(None, Some(Ok((v6, false)))).unwrap();
        assert_eq!(merged.peers.len(), 1);
        let err = merge_announces(
            Some(Err(TrackerError::Timeout)),
            Some(Err(TrackerError::Network("x".into()))),
        )
        .unwrap_err();
        assert_eq!(err, TrackerError::Timeout);
        assert!(merge_announces(None, None).is_err());
    }

    #[test]
    fn merged_announce_keeps_private_peers_only_from_a_local_answer() {
        let public = resp(1800, &["1.2.3.4:6881", "192.168.1.9:6881"]);
        let local = resp(1800, &["192.168.1.10:6881"]);
        let (merged, is_local) =
            merge_announces(Some(Ok((public, false))), Some(Ok((local, true)))).unwrap();
        assert!(is_local);
        let peers: Vec<String> = merged.peers.iter().map(ToString::to_string).collect();
        assert_eq!(peers, ["1.2.3.4:6881", "192.168.1.10:6881"]);
    }

    #[tokio::test]
    async fn force_proxy_blocks_even_a_scheduled_udp_scrape() {
        let tracker = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("udp://{}/", tracker.local_addr().unwrap())).unwrap();
        let transport = Transport {
            client: TrackerClient::new_with_policy(
                nt_tracker::ClientConfig::default(),
                TrackerPolicy {
                    allow_local_trackers: true,
                },
            )
            .unwrap(),
            udp: Vec::new(),
            block_udp: true,
            http_dual: false,
        };
        let job = ScrapeJob {
            url: Arc::new(url),
            info_hashes: vec![Id20([1; 20])],
        };
        let result = tokio::time::timeout(Duration::from_secs(1), transport.scrape(&job))
            .await
            .expect("force_proxy must reject UDP without waiting for a tracker");
        assert_eq!(
            ScrapeError::from(&result.unwrap_err()),
            ScrapeError::RequestFailed
        );
        let err = tracker.try_recv_from(&mut [0; 64]).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::WouldBlock);
    }

    #[test]
    fn responder_decides_locality_not_the_url_text() {
        // A public-looking name that answered from a private address (opt-in LAN setup).
        assert!(source_is_local(
            HttpTrackerSource::NonPublic,
            "http://tracker.example.org/announce"
        ));
        // A local-looking URL that redirected to a public tracker.
        assert!(!source_is_local(
            HttpTrackerSource::Public,
            "http://127.0.0.1/announce"
        ));
        // Unknown responder: fall back to the URL.
        assert!(source_is_local(
            HttpTrackerSource::Unknown,
            "http://192.168.1.2/announce"
        ));
        assert!(!source_is_local(
            HttpTrackerSource::Unknown,
            "http://tracker.example.org/announce"
        ));
    }

    #[test]
    fn udp_endpoint_locality() {
        assert!(endpoint_is_local("127.0.0.1:6969".parse().unwrap()));
        assert!(endpoint_is_local("[fd00::1]:6969".parse().unwrap()));
        assert!(!endpoint_is_local("93.184.216.34:6969".parse().unwrap()));
    }
}
