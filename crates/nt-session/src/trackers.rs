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

use std::collections::{HashMap, HashSet};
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
use tokio::task::{Id, JoinError, JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;
use tracing::debug;
use url::Url;

use crate::addr::url_is_local;
use crate::detail::{TrackerDetail, TrackerState};
use crate::queue::SwarmCounts;
use crate::session::TorrentStopped;
use crate::session::network::GenerationTasks;
use crate::torrent::{Control, TorrentMsg};
use crate::util::random_u64;

mod edit;
mod failure;
pub(crate) mod swarm;
pub use edit::{MAX_EDITED_TRACKERS, MAX_TRACKER_URL_BYTES, validate_tracker_tiers};
pub(crate) use failure::Issues;
pub use failure::TrackerIssue;
use failure::{FailureReporter, Operation, failure_message};

/// Upper bound on tracker URLs a torrent announces to.
pub(crate) const MAX_TRACKERS: usize = MAX_EDITED_TRACKERS;

/// A bounded endpoint index, stable across the swarms of one registration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TrackerId(u8);

impl TrackerId {
    pub(crate) const fn new(index: usize) -> Option<Self> {
        if index < MAX_TRACKERS {
            Some(Self(index as u8))
        } else {
            None
        }
    }

    pub(crate) const fn mask(self) -> u32 {
        1 << self.0
    }

    pub(crate) const fn index(self) -> usize {
        self.0 as usize
    }
}

/// A private tracker's turn. A new turn invalidates queued peer lists even if the
/// scheduler has come back to the same tracker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ActiveTracker {
    pub tracker: TrackerId,
    pub generation: u64,
}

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
    /// The original swarm identity. Its wire ID is the stable key for driver commands.
    pub info_hash: InfoHash,
    /// Tiers of announce URLs as the torrent or magnet link gave them.
    pub tiers: watch::Receiver<(u64, Vec<Vec<String>>)>,
    pub peer_id: PeerId,
    /// Current swarm identity, privacy and transfer counters.
    pub ctl: watch::Receiver<Control>,
    /// Peers an announce returns go here.
    pub events: mpsc::Sender<TorrentMsg>,
    /// Selection changes are delivered even if the new tracker supplies no peers.
    pub active_tracker: watch::Sender<Option<ActiveTracker>>,
    /// Current user-actionable rejections, shared with the torrent handle.
    pub issues: watch::Sender<Issues>,
    /// Recent counts for queue policy, independent of peer delivery.
    pub swarm: watch::Sender<swarm::Snapshot>,
    /// The torrent has everything already: no `completed` event is due.
    pub complete: bool,
}

pub(crate) enum Cmd {
    Add(Registration),
    SyncRegistration(Id20),
    Replace(Id20, oneshot::Sender<Option<u32>>),
    SyncPublicAnnouncePolicy(oneshot::Sender<()>),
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
    drained: watch::Receiver<bool>,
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
    pub shared_udp_only: bool,
    pub cancel: tokio_util::sync::CancellationToken,
    pub http_tasks: Option<Arc<GenerationTasks>>,
    /// Announce to HTTP(S) trackers once over IPv4 and once over IPv6 (dual-stack session).
    pub http_dual: bool,
    /// Our own floor between two announces to one tracker.
    pub min_interval: Duration,
    pub scrape_interval: Duration,
    pub announce_policy: watch::Receiver<(bool, bool)>,
    /// The port announced; changes make the driver announce again.
    pub port: watch::Receiver<u16>,
}

impl Trackers {
    #[cfg(test)]
    pub(crate) fn test_channel() -> (Self, mpsc::Receiver<Cmd>) {
        let (tx, rx) = mpsc::channel(COMMANDS);
        (
            Self {
                tx,
                drained: watch::channel(false).1,
            },
            rx,
        )
    }

    #[cfg(test)]
    pub(crate) fn capture_completions() -> (Self, impl FnMut(Id20) -> usize) {
        let (trackers, mut rx) = Self::test_channel();
        let count = move |id| {
            std::iter::from_fn(|| rx.try_recv().ok())
                .filter(|cmd| matches!(cmd, Cmd::Completed(torrent) if *torrent == id))
                .count()
        };
        (trackers, count)
    }

    #[cfg(test)]
    pub(crate) fn capture_registrations() -> (Self, impl FnMut() -> Option<Registration>) {
        let (trackers, mut rx) = Self::test_channel();
        let next = move || {
            std::iter::from_fn(|| rx.try_recv().ok()).find_map(|cmd| match cmd {
                Cmd::Add(registration) => Some(registration),
                _ => None,
            })
        };
        (trackers, next)
    }

    /// Starts the driver task; it ends once every clone of the handle is gone and the
    /// `stopped` announces are out.
    pub(crate) fn spawn(params: Params) -> Self {
        let (tx, rx) = mpsc::channel(COMMANDS);
        let (drained_tx, drained) = watch::channel(false);
        let Ok(task) = GenerationTasks::admit(params.http_tasks.as_ref()) else {
            drained_tx.send_replace(true);
            return Self { tx, drained };
        };
        let transport = Arc::new(Transport {
            client: params.client,
            udp: params
                .udp
                .into_iter()
                .map(|(handle, v6)| Udp { handle, v6 })
                .collect(),
            block_udp: params.block_udp,
            shared_udp_only: params.shared_udp_only,
            cancel: params.cancel.clone(),
            http_dual: params.http_dual,
        });
        let (announce_to_all_tiers, announce_to_all_trackers) = *params.announce_policy.borrow();
        let config = SchedulerConfig {
            announce_to_all_tiers,
            announce_to_all_trackers,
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
            http_tasks: params.http_tasks,
            sched: AnnounceScheduler::new(config),
            live: HashMap::new(),
            deferred: HashMap::new(),
            announces: JoinSet::new(),
            flights: HashMap::new(),
            edits: HashMap::new(),
            announce_task_failed: false,
            seen: HashMap::new(),
            failures: FailureReporter::default(),
            stopping: HashMap::new(),
            announce_policy: params.announce_policy,
            port: params.port,
            port_due: None,
        };
        tokio::spawn(task.run(async move {
            if driver.run(rx).await {
                drained_tx.send_replace(true);
            }
        }));
        Self { tx, drained }
    }

    /// Starts announcing for a torrent. Returns the send task if the queue was full.
    pub(crate) fn add(&self, reg: Registration) -> Option<JoinHandle<()>> {
        self.enqueue(Cmd::Add(reg))
    }

    pub(crate) fn sync_registration(&self, id: Id20) {
        self.send(Cmd::SyncRegistration(id));
    }

    pub(crate) async fn sync_public_announce_policy(&self) {
        let (reply, done) = oneshot::channel();
        if self
            .tx
            .send(Cmd::SyncPublicAnnouncePolicy(reply))
            .await
            .is_ok()
        {
            let _ = done.await;
        }
    }

    pub(crate) async fn replace(&self, id: Id20) -> Result<u32, TorrentStopped> {
        let (reply, result) = oneshot::channel();
        if self.tx.send(Cmd::Replace(id, reply)).await.is_ok()
            && let Ok(retained) = result.await
        {
            return retained.ok_or(TorrentStopped);
        }
        // A retiring network may close its command queue before it drains its flights.
        self.wait_drained().await.map(|()| 0)
    }

    pub(crate) async fn wait_drained(&self) -> Result<(), TorrentStopped> {
        self.drained
            .clone()
            .wait_for(|drained| *drained)
            .await
            .map(|_| ())
            .map_err(|_| TorrentStopped)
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

    /// Cancels and drains regular announces before the torrent can release its registration.
    /// Best-effort `stopped` announces have a separate deadline.
    pub(crate) async fn remove(&self, info_hash: Id20, pending_add: Option<JoinHandle<()>>) {
        // A send spawned for a full queue may not have requested capacity yet.
        // Wait for this registration before Remove can take a place in the queue.
        if let Some(add) = pending_add {
            let _ = add.await;
        }
        let (tx, rx) = oneshot::channel();
        if self.tx.send(Cmd::Remove(info_hash, tx)).await.is_err() || rx.await.is_err() {
            let _ = self.wait_drained().await;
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
        drop(self.enqueue(cmd));
    }

    fn enqueue(&self, cmd: Cmd) -> Option<JoinHandle<()>> {
        if let Err(mpsc::error::TrySendError::Full(cmd)) = self.tx.try_send(cmd) {
            let tx = self.tx.clone();
            Some(tokio::spawn(async move {
                let _ = tx.send(cmd).await;
            }))
        } else {
            None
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
    shared_udp_only: bool,
    cancel: tokio_util::sync::CancellationToken,
    /// Announce to HTTP(S) trackers once per address family.
    http_dual: bool,
}

type AnnounceResult = Result<(AnnounceResponse, bool), TrackerError>;

#[derive(Default)]
struct FamilyAnnounce {
    result: Option<AnnounceResult>,
    udp_receipt: Option<oneshot::Receiver<()>>,
}

impl Transport {
    /// Announces to `url`. Also says whether the tracker that answered is on the local
    /// network, so that private peers in its answer are believable.
    ///
    /// A dual-stack session announces once per address family (HTTP: one connection over
    /// IPv4 and one over IPv6; UDP: one exchange from each socket) and merges the answers, as
    /// libtorrent does per listen socket. A tracker only learns the address a request comes
    /// from and mostly answers with peers of that family, so a single announce over IPv6
    /// alone hid the (usually much larger) IPv4 half of the swarm.
    async fn announce(&self, url: &Url, req: &AnnounceRequest, families: &mut [FamilyAnnounce; 2]) {
        let [first, second] = families;
        let result = match url.scheme() {
            "http" | "https" if self.http_dual => {
                let tracker = self.client.http_tracker(url.as_str());
                let local = |r: Result<(AnnounceResponse, HttpTrackerSource), TrackerError>| {
                    r.map(|(resp, source)| (resp, source_is_local(source, url.as_str())))
                };
                let on = async |v6, family: &mut FamilyAnnounce| {
                    let result = tracker.announce_with_source_over(req, v6).await;
                    family.result = Some(local(result));
                };
                tokio::join!(on(false, first), on(true, second));
                return;
            }
            "http" | "https" => self
                .client
                .http_tracker(url.as_str())
                .announce_with_source(req)
                .await
                .map(|(resp, source)| (resp, source_is_local(source, url.as_str()))),
            "udp" if self.block_udp => Err(TrackerError::Network(
                "UDP trackers are not used with force_proxy".into(),
            )),
            "udp" => {
                // One exchange from each socket whose family the tracker has an address in.
                let on = async |udp: Option<&Udp>, family: &mut FamilyAnnounce| {
                    if let Some(udp) = udp {
                        family.result = self
                            .udp_announce(udp, url, req, &mut family.udp_receipt)
                            .await;
                    }
                };
                tokio::join!(
                    on(self.udp.first(), &mut *first),
                    on(self.udp.get(1), &mut *second),
                );
                if first.result.is_some() || second.result.is_some() {
                    return;
                }
                self.one_off_udp_announce(url, req).await
            }
            other => Err(TrackerError::UnsupportedScheme(other.to_owned())),
        };
        first.result = Some(result);
    }

    async fn one_off_udp_announce(&self, url: &Url, req: &AnnounceRequest) -> AnnounceResult {
        if self.shared_udp_only {
            return Err(TrackerError::NoAddressForFamily);
        }
        // Resolve once, so the address that answers is the one judged for locality.
        let Some(addr) = self.client.resolve_udp_endpoint(url.as_str(), None).await? else {
            return Err(TrackerError::Network(
                "no permitted UDP tracker address".into(),
            ));
        };
        let resp = self.client.announce_to(addr, url, req).await?;
        Ok((resp, endpoint_is_local(addr)))
    }

    /// Announces from one UDP socket; `None` when the tracker has no address in its family.
    async fn udp_announce(
        &self,
        udp: &Udp,
        url: &Url,
        req: &AnnounceRequest,
        receipt: &mut Option<oneshot::Receiver<()>>,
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
                .announce_with_url_and_receipt(addr, url, req.clone(), receipt)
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
            if self.shared_udp_only {
                return Err(TrackerError::NoAddressForFamily);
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

fn announce_swarm_counts(results: &[Option<AnnounceResult>; 2]) -> Option<SwarmCounts> {
    // Merge only complete pairs for queueing. Two partial replies cannot make
    // one valid observation, even if they happen to supply complementary fields.
    results
        .iter()
        .flatten()
        .filter_map(|result| {
            let (response, _) = result.as_ref().ok()?;
            swarm::counts(response.complete, response.incomplete)
        })
        .reduce(swarm::max_counts)
}

fn parse_tiers(tiers: &[Vec<String>]) -> Vec<Vec<Url>> {
    tiers
        .iter()
        .map(|tier| tier.iter().filter_map(|url| Url::parse(url).ok()).collect())
        .collect()
}

fn endpoint_is_local(addr: SocketAddr) -> bool {
    !is_public_peer_addr(addr)
}

struct Flight {
    job: AnnounceJob,
    generation: Option<u64>,
    issues: watch::Sender<Issues>,
    cancel: CancellationToken,
}

struct Done {
    result: AnnounceResult,
    swarm: Option<SwarmCounts>,
    extra_failures: [Option<TrackerError>; 2],
    /// Space reserved by the announce task before it releases its scheduler slot.
    delivery: Option<mpsc::OwnedPermit<TorrentMsg>>,
}

struct PendingEdit {
    waiting: HashSet<Id>,
    retained: Option<u32>,
    reply: oneshot::Sender<Option<u32>>,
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
    privacy: Option<bool>,
    active_tracker: watch::Sender<Option<ActiveTracker>>,
    active_url: Option<Arc<Url>>,
    swarm: swarm::Observations,
    generation: u64,
    tiers: watch::Receiver<(u64, Vec<Vec<String>>)>,
    tracker_epoch: u64,
}

impl Live {
    fn sync_privacy(
        &mut self,
        scheduler: &mut AnnounceScheduler,
        id: Id20,
        control: Control,
    ) -> bool {
        let Some(private) = control.private else {
            return false;
        };
        if self.privacy == Some(private) {
            return false;
        }
        self.privacy = Some(private);
        if private {
            self.swarm.clear();
        }
        scheduler.set_privacy(id, private, control.preferred_tracker.map(TrackerId::index));
        true
    }

    fn select_tracker(&mut self, tracker: TrackerId, url: &Arc<Url>) -> Option<u64> {
        if self.privacy != Some(true) {
            return None;
        }
        let current = *self.active_tracker.borrow();
        if let Some(active) = current
            && active.tracker == tracker
            && self.active_url.as_ref() == Some(url)
        {
            return Some(active.generation);
        }
        self.generation = self.generation.wrapping_add(1).max(1);
        let generation = self.generation;
        if self.active_url.as_ref() != Some(url) {
            self.swarm.clear();
        }
        self.active_url = Some(Arc::clone(url));
        self.active_tracker.send_replace(Some(ActiveTracker {
            tracker,
            generation,
        }));
        Some(generation)
    }
}

struct Driver {
    transport: Arc<Transport>,
    http_tasks: Option<Arc<GenerationTasks>>,
    sched: AnnounceScheduler,
    live: HashMap<Id20, Live>,
    /// Torrents re-added while their previous run's `stopped` jobs still drain.
    deferred: HashMap<Id20, Registration>,
    announces: JoinSet<Option<Done>>,
    flights: HashMap<Id, Flight>,
    edits: HashMap<Id20, PendingEdit>,
    announce_task_failed: bool,
    /// Announce outcomes per torrent, swarm and tracker URL, for [`Cmd::Query`].
    seen: HashMap<Id20, HashMap<(Id20, Arc<Url>), Seen>>,
    failures: FailureReporter,
    /// Removals waiting for their `stopped` announces, with the give-up time.
    stopping: HashMap<Id20, (Vec<oneshot::Sender<()>>, Instant)>,
    announce_policy: watch::Receiver<(bool, bool)>,
    port: watch::Receiver<u16>,
    port_due: Option<Instant>,
}

impl Driver {
    async fn run(mut self, mut rx: mpsc::Receiver<Cmd>) -> bool {
        self.port.borrow_and_update();
        let mut port_alive = true;
        let mut closing_since: Option<Instant> = None;
        let mut scrapes = JoinSet::new();
        let mut active_scrapes = HashMap::<Id, (ScrapeJob, Instant)>::new();
        let cancel = self.transport.cancel.clone();
        loop {
            if cancel.is_cancelled() {
                break;
            }
            let now = Instant::now();
            self.sync_public_announce_policy();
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
                && ((self.flights.is_empty()
                    && !self.live.keys().any(|id| self.sched.stops_pending(*id)))
                    || now.duration_since(since) > STOP_TIMEOUT + Duration::from_secs(1))
            {
                break;
            }
            let scrape_eligible = (scrapes.len() < SCRAPES_IN_FLIGHT && closing_since.is_none())
                .then_some(|url: &Url| scrape_endpoint_idle(&active_scrapes, url));
            let wake = [
                self.sched.next_deadline_with_scrapes(scrape_eligible),
                self.port_due,
                self.stopping
                    .values()
                    .map(|(_, deadline)| *deadline)
                    .filter(|deadline| *deadline > now)
                    .min(),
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
                () = cancel.cancelled() => break,
                cmd = rx.recv(), if closing_since.is_none() => match cmd {
                    Some(cmd) => self.command(cmd, Instant::now()),
                    None => {
                        // The session is gone: say goodbye to what is still registered.
                        let now = Instant::now();
                        closing_since = Some(now);
                        scrapes.abort_all();
                        for (&id, live) in &mut self.live {
                            live.swarm.clear();
                            self.sched.remove_torrent(id, now);
                        }
                    }
                },
                Some(done) = self.announces.join_next_with_id() => self.on_join(done, Instant::now()),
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
                        self.on_scrape_done(job, sent_at, result, Instant::now());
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
        rx.close();
        // On network retirement, scrape tasks observe the same cancellation token.
        if !cancel.is_cancelled() {
            scrapes.abort_all();
        }
        for flight in self.flights.values() {
            flight.cancel.cancel();
        }
        // A closed command queue is an acknowledgement only after the transports drain.
        while let Some(done) = self.announces.join_next_with_id().await {
            self.on_join(done, Instant::now());
        }
        while scrapes.join_next().await.is_some() {}
        !self.announce_task_failed
    }

    fn command(&mut self, cmd: Cmd, now: Instant) {
        match cmd {
            Cmd::Add(reg) => self.add(reg, now),
            Cmd::SyncRegistration(id) => self.sync_registration(id, now),
            Cmd::Replace(id, reply) => self.replace(id, reply, now),
            Cmd::SyncPublicAnnouncePolicy(done) => {
                self.sync_public_announce_policy();
                let _ = done.send(());
            }
            Cmd::Completed(id) => {
                if self.live.contains_key(&id) {
                    self.sched.set_state(id, SchedState::Completed, now);
                }
            }
            Cmd::Pause(id) => {
                self.sync_registration(id, now);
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
                self.sync_registration(id, now);
                self.deferred.remove(&id);
                self.sched.remove_torrent(id, now);
                for flight in self.flights.values().filter(|flight| {
                    flight.job.torrent == id && flight.job.event != Some(Event::Stopped)
                }) {
                    flight.cancel.cancel();
                }
                if let Some(live) = self.live.get_mut(&id) {
                    live.swarm.clear();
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

    fn sync_public_announce_policy(&mut self) {
        let (all_tiers, all_trackers) = *self.announce_policy.borrow_and_update();
        self.sched
            .set_public_announce_policy(Some(all_tiers), Some(all_trackers));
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
        let (tracker_epoch, tiers) = {
            let tiers = reg.tiers.borrow();
            (tiers.0, parse_tiers(&tiers.1))
        };
        let seed = random_u64();
        let private = reg.ctl.borrow().private;
        let added = self
            .sched
            .add_torrent_with_privacy(reg.info_hash, tiers, private, seed, now);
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
                privacy: private,
                active_tracker: reg.active_tracker,
                active_url: None,
                swarm: swarm::Observations::new(reg.swarm),
                generation: 0,
                tiers: reg.tiers,
                tracker_epoch,
            },
        );
        // Metadata can arrive before a deferred add has reached the scheduler.
        self.sync_registration(id, now);
    }

    fn replace(&mut self, id: Id20, reply: oneshot::Sender<Option<u32>>, now: Instant) {
        self.sync_registration(id, now);
        let retained = self.replace_tiers(id, now);
        let live = self.live.get(&id);
        let stopping = self.stopping.contains_key(&id);
        let waiting: HashSet<_> = self
            .flights
            .iter()
            .filter(|(_, flight)| {
                flight.job.torrent == id
                    && flight.job.event != Some(Event::Stopped)
                    && (stopping
                        || live.is_none_or(|live| !flight.issues.same_channel(&live.issues))
                        || self.sched.current_announce_source(&flight.job).is_none())
            })
            .map(|(&task, flight)| {
                flight.cancel.cancel();
                task
            })
            .collect();
        if waiting.is_empty() {
            let _ = reply.send(Some(retained));
        } else {
            // The torrent actor awaits this reply before it can request another edit.
            self.edits.insert(
                id,
                PendingEdit {
                    waiting,
                    retained: Some(retained),
                    reply,
                },
            );
        }
    }

    fn replace_tiers(&mut self, id: Id20, now: Instant) -> u32 {
        let Some(live) = self
            .live
            .get_mut(&id)
            .filter(|_| !self.stopping.contains_key(&id))
        else {
            // A queued or deferred registration reads the latest tiers when it starts.
            return 0;
        };
        let (epoch, tiers) = {
            let tiers = live.tiers.borrow();
            (tiers.0, parse_tiers(&tiers.1))
        };
        let before = self.sched.tracker_views(id);
        if live.tracker_epoch != epoch {
            self.sched.replace_trackers(id, &tiers, random_u64(), now);
            live.tracker_epoch = epoch;
        }
        let after = self.sched.tracker_views(id);
        let mut retained = 0;
        let mut removed = Vec::new();
        for old in before {
            if after.iter().any(|new| new.url == old.url) {
                if let Some(source) = TrackerId::new(old.endpoint_index) {
                    retained |= source.mask();
                }
            } else {
                removed.push(old.url);
            }
        }
        if live
            .active_url
            .as_ref()
            .is_some_and(|url| removed.contains(url))
        {
            live.active_url = None;
            live.active_tracker.send_replace(None);
        }
        if let Some(seen) = self.seen.get_mut(&id) {
            seen.retain(|(_, url), _| !removed.contains(url));
        }
        live.swarm.retain_urls(|url| !removed.contains(url));
        self.failures.remove_issues(&live.issues, &removed);
        retained
    }

    fn sync_registration(&mut self, id: Id20, now: Instant) {
        if let Some(live) = self.live.get_mut(&id)
            && !self.stopping.contains_key(&id)
        {
            let control = *live.ctl.borrow();
            live.sync_privacy(&mut self.sched, id, control);
            let hash = control.swarm_hash;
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
            let Ok(task) = GenerationTasks::admit(self.http_tasks.as_ref()) else {
                return;
            };
            let Some(live) = self.live.get_mut(&job.torrent) else {
                self.sched.on_response(
                    job,
                    Err(&TrackerError::Network("torrent gone".into())),
                    now,
                );
                continue;
            };
            let c = *live.ctl.borrow();
            if live.sync_privacy(&mut self.sched, job.torrent, c)
                && job.event != Some(Event::Stopped)
            {
                // Metadata changed the plan while the driver was polling this job.
                self.sched.cancel_unstarted_announce(job, now);
                continue;
            }
            let mut req = job.request(live.peer_id, *self.port.borrow());
            req.left = c.left;
            req.downloaded = c.downloaded;
            req.uploaded = c.uploaded;
            let mut generation = None;
            if job.event != Some(Event::Stopped) {
                generation = TrackerId::new(job.tracker_index())
                    .and_then(|id| live.select_tracker(id, &job.url));
                self.seen
                    .entry(job.torrent)
                    .or_default()
                    .entry((job.swarm_id(), Arc::clone(&job.url)))
                    .or_default()
                    .attempt = Some(now);
            }
            let transport = Arc::clone(&self.transport);
            let events = live.events.clone();
            let issues = live.issues.clone();
            let cancel = transport.cancel.child_token();
            let task = self.announces.spawn(task.run(announce_task(
                transport,
                job.clone(),
                req,
                events,
                cancel.clone(),
            )));
            self.flights.insert(
                task.id(),
                Flight {
                    job,
                    generation,
                    issues,
                    cancel,
                },
            );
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
            let Ok(task) = GenerationTasks::admit(self.http_tasks.as_ref()) else {
                return;
            };
            let transport = Arc::clone(&self.transport);
            let request = job.clone();
            let task = tasks.spawn(task.run(async move {
                tokio::select! {
                    biased;
                    () = transport.cancel.cancelled() => {
                        Err(TrackerError::NetworkClosed)
                    }
                    result = tokio::time::timeout(SCRAPE_TIMEOUT, transport.scrape(&request)) => {
                        result.unwrap_or(Err(TrackerError::Timeout))
                    }
                }
            }));
            active.insert(task.id(), (job, now));
        }
    }

    fn on_join(&mut self, joined: Result<(Id, Option<Done>), JoinError>, now: Instant) {
        let (task, outcome, failed) = match joined {
            Ok((task, outcome)) => (task, outcome, false),
            Err(error) => {
                self.announce_task_failed = true;
                let outcome = Some(Done {
                    result: Err(TrackerError::Network("announce task failed".into())),
                    swarm: None,
                    extra_failures: [None, None],
                    delivery: None,
                });
                (error.id(), outcome, true)
            }
        };
        let Some(flight) = self.flights.remove(&task) else {
            return;
        };
        let id = flight.job.torrent;
        self.on_done(flight, outcome, now);
        if let Some(edit) = self.edits.get_mut(&id)
            && edit.waiting.remove(&task)
        {
            if failed {
                // A failed task did not confirm that its UDP commands drained.
                edit.retained = None;
            }
            if edit.waiting.is_empty()
                && let Some(edit) = self.edits.remove(&id)
            {
                let _ = edit.reply.send(edit.retained);
            }
        }
    }

    fn on_done(&mut self, flight: Flight, outcome: Option<Done>, now: Instant) {
        if self.transport.cancel.is_cancelled() {
            return;
        }
        let Flight {
            job,
            generation,
            issues,
            cancel,
        } = flight;
        let done = match outcome {
            Some(done) if !cancel.is_cancelled() || done.result.is_ok() => done,
            _ => {
                if job.event == Some(Event::Stopped) {
                    self.sched.on_response(
                        job,
                        Err(&TrackerError::Network("announce cancelled".into())),
                        now,
                    );
                } else {
                    self.sched.cancel_unstarted_announce(job, now);
                }
                return;
            }
        };
        let hash = job.swarm_id();
        let failures = || {
            done.result
                .as_ref()
                .err()
                .into_iter()
                .chain(done.extra_failures.iter().flatten())
        };
        if !cancel.is_cancelled() {
            for error in failures() {
                self.failures
                    .log(Operation::Announce, &job.url, &[hash], error, now);
            }
        }
        let id = job.torrent;

        let mut live = self
            .live
            .get_mut(&id)
            .filter(|live| !cancel.is_cancelled() && live.issues.same_channel(&issues));
        if let Some(live) = &mut live {
            let control = *live.ctl.borrow();
            live.sync_privacy(&mut self.sched, id, control);
        }
        let tracker = self
            .sched
            .current_announce_source(&job)
            .and_then(TrackerId::new);
        if job.event != Some(Event::Stopped)
            && tracker.is_some()
            && let Some(live) = &live
            && !self.stopping.contains_key(&id)
        {
            self.failures.update_issues(
                &live.issues,
                Operation::Announce,
                &job.url,
                hash,
                failures(),
            );
            let seen = self
                .seen
                .entry(id)
                .or_default()
                .entry((hash, Arc::clone(&job.url)))
                .or_default();
            match &done.result {
                Ok((resp, _)) => {
                    seen.result = Some(Ok(()));
                    seen.seeders = resp.complete.or(seen.seeders);
                    seen.leechers = resp.incomplete.or(seen.leechers);
                }
                Err(e) => {
                    seen.result = Some(Err(failure_message(&job.url, e)));
                }
            }
        }
        let response = done.result.as_ref().map(|(resp, _)| resp);
        let url = Arc::clone(&job.url);
        let peers_for = self
            .sched
            .on_response_with_peers(job, response, now)
            .map(|tagged| (tagged.torrent, tagged.swarm_id));
        if let Some((id, swarm_id)) = peers_for
            && let Some(live) = live
            && let Some(tracker) = tracker
            && !self.stopping.contains_key(&id)
        {
            // The scheduler accepted this reply from the selected tracker. An announce
            // sent before privacy was known can establish the first private generation.
            let generation = generation.or_else(|| live.select_tracker(tracker, &url));
            if let Some(counts) = done.swarm
                && (live.privacy != Some(true)
                    || (live.active_url.as_ref() == Some(&url)
                        && live.active_tracker.borrow().map(|active| active.generation)
                            == generation))
            {
                live.swarm.record(swarm_id, &url, counts, now);
            }
            if let Ok((resp, local)) = done.result
                && let Some(delivery) = done.delivery
            {
                delivery.send(TorrentMsg::TrackerPeers {
                    network_cancel: self.transport.cancel.clone(),
                    tracker,
                    generation,
                    tracker_epoch: live.tracker_epoch,
                    swarm_id,
                    peers: resp.peers,
                    local,
                });
            }
        }
    }

    fn on_scrape_done(
        &mut self,
        job: ScrapeJob,
        sent_at: Instant,
        result: Result<ScrapeResponse, TrackerError>,
        now: Instant,
    ) {
        if self.transport.cancel.is_cancelled() {
            return;
        }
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
            if let Some(live) = self.live.get_mut(&id) {
                self.failures.update_issues(
                    &live.issues,
                    Operation::Scrape,
                    url,
                    hash,
                    result.as_ref().err(),
                );
                if !self.stopping.contains_key(&id)
                    && (live.ctl.borrow().private != Some(true)
                        || live.active_url.as_ref() == Some(url))
                    && let Ok(response) = &result
                    && let Some((_, entry)) = response
                        .entries
                        .iter()
                        .rfind(|(received, _)| *received == hash)
                    && let Some(counts) = swarm::counts(entry.complete, entry.incomplete)
                {
                    live.swarm.record(hash, url, counts, now);
                }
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

    /// Answers removals after regular announces drain and the best-effort stop window ends.
    fn finish_stops(&mut self, now: Instant) {
        let ready: Vec<Id20> =
            self.stopping
                .iter()
                .filter(|(id, (_, deadline))| {
                    let stop_window_open = *deadline > now;
                    // Regular flights must drain even when the best-effort stop window expires.
                    // While it is still open, queued stops held back by concurrency limits count too.
                    !self.flights.values().any(|flight| {
                        flight.job.torrent == **id
                            && (flight.job.event != Some(Event::Stopped)
                                || (stop_window_open
                                    && self.live.get(id).is_some_and(|live| {
                                        live.issues.same_channel(&flight.issues)
                                    })))
                    }) && (!stop_window_open || !self.sched.stops_pending(**id))
                })
                .map(|(id, _)| *id)
                .collect();
        for id in ready {
            self.live.remove(&id);
            self.seen.remove(&id);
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
    cancel: CancellationToken,
) -> Option<Done> {
    let limit = job.deadline.map_or(ANNOUNCE_TIMEOUT, |d| {
        d.saturating_duration_since(Instant::now())
    });
    let mut families = <[FamilyAnnounce; 2]>::default();
    let completed = tokio::select! {
        biased;
        () = cancel.cancelled() => false,
        result = tokio::time::timeout(limit, transport.announce(&job.url, &req, &mut families)) => {
            result.is_ok()
        }
    };
    // Dropping the transport future closes the UDP replies. Wait until both actor
    // commands have released any pending mux sends before settling this flight.
    for family in &mut families {
        if let Some(receipt) = family.udp_receipt.take() {
            let _ = receipt.await;
        }
    }
    let results = families.map(|family| family.result);
    let known_success = results.iter().flatten().any(Result::is_ok);
    if cancel.is_cancelled() && !known_success {
        return None;
    }
    let extra_failures = results.each_ref().map(|result| {
        result
            .as_ref()?
            .as_ref()
            .err()
            .filter(|error| **error != TrackerError::NoAddressForFamily)
            .cloned()
    });
    let swarm = announce_swarm_counts(&results);
    let [first, second] = results;
    let outcome = if completed || known_success {
        merge_announces(first, second)
    } else {
        Err(TrackerError::Timeout)
    };
    Some(finish_announce(&job, outcome, swarm, extra_failures, events, &cancel).await)
}

async fn finish_announce(
    job: &AnnounceJob,
    outcome: AnnounceResult,
    swarm: Option<SwarmCounts>,
    mut extra_failures: [Option<TrackerError>; 2],
    events: mpsc::Sender<TorrentMsg>,
    cancel: &CancellationToken,
) -> Done {
    let origin = tracker_log_origin(job.url.as_str()).unwrap_or_default();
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
        tokio::select! {
            biased;
            () = cancel.cancelled() => None,
            result = tokio::time::timeout(DELIVERY_WAIT, events.reserve_owned()) => match result {
                Ok(permit) => permit.ok(),
                Err(_) => {
                    debug!(tracker = %origin, "torrent mailbox stayed full; dropping the announced peers");
                    None
                }
            },
        }
    } else {
        None
    };
    Done {
        result,
        swarm,
        extra_failures,
        delivery,
    }
}

#[cfg(test)]
mod tests {
    use std::task::{Context, Poll, Waker};

    use nt_net::udp::{Config, UdpMux};
    use nt_tracker::udp::{
        UdpRequest, decode_request, encode_announce_response_v4, encode_connect_response,
    };
    use nt_tracker::udp_client::{UdpTrackerClient, UdpTrackerConfig};
    use nt_tracker::{ClientConfig, HttpTrackerSource, TrackerPolicy};
    use tokio::net::UdpSocket;

    use super::*;

    mod swarm_queue;

    #[test]
    fn private_tracker_turn_includes_endpoint_identity_at_the_same_index() {
        let swarm = InfoHash::V1(Id20([1; 20]));
        let (_, ctl) = watch::channel(Control {
            private: Some(true),
            preferred_tracker: None,
            swarm_hash: swarm,
            left: 1,
            downloaded: 0,
            uploaded: 0,
        });
        let (events, _) = mpsc::channel(1);
        let (issues, _) = watch::channel(Issues::default());
        let (active_tracker, active) = watch::channel(None);
        let (samples, receiver) = watch::channel(Default::default());
        let source = swarm::Source::new(receiver, CancellationToken::new());
        let mut live = Live {
            info_hash: swarm,
            peer_id: Id20([2; 20]),
            ctl,
            events,
            issues,
            privacy: Some(true),
            active_tracker,
            active_url: None,
            swarm: swarm::Observations::new(samples),
            generation: 0,
            tiers: watch::channel((0, Vec::new())).1,
            tracker_epoch: 0,
        };
        let index = TrackerId::new(0).expect("tracker index");
        let primary =
            Arc::new(Url::parse("https://primary.example/announce").expect("primary URL"));
        let backup = Arc::new(Url::parse("https://backup.example/announce").expect("backup URL"));
        assert_eq!(live.select_tracker(index, &primary), Some(1));
        let now = Instant::now();
        let counts = SwarmCounts {
            seeders: 6,
            leechers: 7,
        };
        live.swarm.record(swarm.wire_id(), &primary, counts, now);
        assert_eq!(live.select_tracker(index, &primary), Some(1));
        assert_eq!(source.counts_at(now), Some(counts));
        assert_eq!(live.select_tracker(index, &backup), Some(2));
        assert_eq!(source.counts_at(now), None);
        assert_eq!(
            *active.borrow(),
            Some(ActiveTracker {
                tracker: index,
                generation: 2
            })
        );
    }

    #[test]
    fn private_magnet_first_announce_delivers_peers_from_the_selected_tracker() {
        let swarm = InfoHash::V1(Id20([1; 20]));
        let (ctl_tx, ctl) = watch::channel(Control {
            private: None,
            preferred_tracker: None,
            swarm_hash: swarm,
            left: 1,
            downloaded: 0,
            uploaded: 0,
        });
        let (events, mut mailbox) = mpsc::channel(1);
        let (issues, _) = watch::channel(Issues::default());
        let (active_tracker, active) = watch::channel(None);
        let mut driver = offline_driver();
        let now = Instant::now();
        driver.add(
            Registration {
                info_hash: swarm,
                tiers: watch::channel((0, vec![vec!["https://first.example/announce".to_owned()]]))
                    .1,
                peer_id: Id20([2; 20]),
                ctl,
                events: events.clone(),
                active_tracker,
                issues: issues.clone(),
                swarm: watch::channel(Default::default()).0,
                complete: false,
            },
            now,
        );
        let job = driver.sched.poll(now).expect("first announce");
        let tracker = TrackerId::new(job.tracker_index()).expect("tracker index");
        ctl_tx.send_modify(|ctl| ctl.private = Some(true));

        let response = resp(MAX_TRACKER_INTERVAL, &["93.184.216.34:6881"]);
        let peers = response.peers.clone();
        driver.on_done(
            Flight {
                job,
                generation: None,
                issues,
                cancel: CancellationToken::new(),
            },
            Some(Done {
                result: Ok((response, false)),
                swarm: None,
                extra_failures: [None, None],
                delivery: Some(events.try_reserve_owned().expect("mailbox permit")),
            }),
            now,
        );

        assert!(matches!(
            mailbox.try_recv().expect("peers from the in-flight announce"),
            TorrentMsg::TrackerPeers {
                tracker: sender,
                generation: Some(1),
                swarm_id,
                peers: received,
                local: false,
                ..
            } if sender == tracker && swarm_id == swarm.wire_id() && received == peers
        ));
        assert_eq!(
            *active.borrow(),
            Some(ActiveTracker {
                tracker,
                generation: 1,
            })
        );
    }

    fn offline_driver() -> Driver {
        let (_, port) = watch::channel(6881);
        let (_, announce_policy) = watch::channel((true, false));
        Driver {
            transport: Arc::new(Transport {
                client: TrackerClient::new(Default::default()).expect("tracker client"),
                udp: Vec::new(),
                block_udp: true,
                shared_udp_only: false,
                cancel: tokio_util::sync::CancellationToken::new(),
                http_dual: false,
            }),
            http_tasks: None,
            sched: AnnounceScheduler::new(SchedulerConfig::default()),
            live: HashMap::new(),
            deferred: HashMap::new(),
            announces: JoinSet::new(),
            flights: HashMap::new(),
            edits: HashMap::new(),
            announce_task_failed: false,
            seen: HashMap::new(),
            failures: FailureReporter::default(),
            stopping: HashMap::new(),
            announce_policy,
            port,
            port_due: None,
        }
    }

    fn registration(
        swarm: InfoHash,
        tiers: watch::Receiver<(u64, Vec<Vec<String>>)>,
    ) -> Registration {
        let (events, _) = mpsc::channel(1);
        let (issues, _) = watch::channel(Issues::default());
        Registration {
            info_hash: swarm,
            tiers,
            peer_id: Id20([2; 20]),
            ctl: watch::channel(Control {
                private: Some(true),
                preferred_tracker: None,
                swarm_hash: swarm,
                left: 1,
                downloaded: 0,
                uploaded: 0,
            })
            .1,
            events,
            issues,
            active_tracker: watch::channel(None).0,
            swarm: watch::channel(Default::default()).0,
            complete: false,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn full_tracker_queue_orders_registration_before_removal_and_readd() {
        let swarm = InfoHash::V1(Id20([1; 20]));
        let id = swarm.wire_id();
        let old = "https://old.example/announce";
        let new = "https://new.example/announce";
        let now = Instant::now();
        let mut driver = offline_driver();
        let (tx, mut commands) = mpsc::channel(1);
        let trackers = Trackers {
            tx,
            drained: watch::channel(false).1,
        };
        trackers.reannounce(id);
        let (_old_list, old_tiers) = watch::channel((0, vec![vec![old.to_owned()]]));
        let pending_add = trackers.add(registration(swarm, old_tiers));
        let mut removing = std::pin::pin!(trackers.remove(id, pending_add));

        // Poll Remove before the runtime first polls the spawned Add send.
        let mut cx = Context::from_waker(Waker::noop());
        assert!(removing.as_mut().poll(&mut cx).is_pending());
        let filler = commands.try_recv().expect("command that filled the queue");
        driver.command(filler, now);
        assert!(removing.as_mut().poll(&mut cx).is_pending());

        let first = commands.recv().await.expect("first lifecycle command");
        driver.command(first, now);
        tokio::join!(removing, async {
            let second = commands.recv().await.expect("second lifecycle command");
            driver.command(second, now);
            driver.finish_stops(now);
        });

        let (list, new_tiers) = watch::channel((0, Vec::new()));
        assert!(trackers.add(registration(swarm, new_tiers)).is_none());
        let add = commands.try_recv().expect("same-hash re-add");
        driver.command(add, now);
        list.send_replace((1, vec![vec![new.to_owned()]]));
        let (applied, ()) = tokio::join!(trackers.replace(id), async {
            let replace = commands.recv().await.expect("tracker edit command");
            driver.command(replace, now);
        });
        applied.expect("tracker edit acknowledged");

        let job = driver.sched.poll(now).expect("edited tracker is due");
        assert_eq!(job.event, Some(Event::Started));
        assert_eq!(job.url.as_str(), new);
        assert!(driver.sched.poll(now).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn reregistered_tracker_edit_waits_for_the_previous_announce_to_drain() {
        let swarm = InfoHash::V1(Id20([1; 20]));
        let id = swarm.wire_id();
        let old = "https://old.example/announce".to_owned();
        let new = "https://new.example/announce".to_owned();
        let now = Instant::now();
        let mut driver = offline_driver();
        let (_old_list, old_tiers) = watch::channel((0, vec![vec![old]]));
        driver.add(registration(swarm, old_tiers), now);
        let job = driver.sched.poll(now).expect("old tracker is due");
        assert_eq!(job.event, Some(Event::Started));
        let (settle, gate) = oneshot::channel();
        let task = driver.announces.spawn(async move {
            gate.await.expect("release cancelled flight");
            None
        });
        let cancel = driver.transport.cancel.child_token();
        driver.flights.insert(
            task.id(),
            Flight {
                job,
                generation: None,
                issues: driver.live[&id].issues.clone(),
                cancel: cancel.clone(),
            },
        );

        let (done, mut removed) = oneshot::channel();
        driver.command(Cmd::Remove(id, done), now);
        let expired = now + STOP_TIMEOUT + Duration::from_secs(1);
        assert!(driver.sched.poll(expired).is_none());
        driver.finish_stops(expired);
        let (list, new_tiers) = watch::channel((0, Vec::new()));
        driver.command(Cmd::Add(registration(swarm, new_tiers)), expired);
        list.send_replace((1, vec![vec![new.clone()]]));
        let (reply, mut applied) = oneshot::channel();
        driver.command(Cmd::Replace(id, reply), expired);
        assert_eq!(applied.try_recv(), Err(oneshot::error::TryRecvError::Empty));
        assert_eq!(removed.try_recv(), Err(oneshot::error::TryRecvError::Empty));
        assert!(cancel.is_cancelled());

        settle.send(()).expect("cancelled flight is still live");
        let joined = driver
            .announces
            .join_next_with_id()
            .await
            .expect("old task");
        driver.on_join(joined, expired);
        driver.finish_stops(expired);
        assert_eq!(removed.try_recv(), Ok(()));
        assert_eq!(applied.try_recv(), Ok(Some(0)));
        driver.retry_deferred(expired);
        let job = driver.sched.poll(expired).expect("new tracker is due");
        assert_eq!(job.url.as_str(), new);
        assert_eq!(job.event, Some(Event::Started));
    }

    #[tokio::test(start_paused = true)]
    async fn tracker_edit_waits_for_both_removed_hybrid_flights() {
        let swarm = InfoHash::Hybrid {
            v1: Id20([1; 20]),
            v2: nt_core::Id32([2; 32]),
        };
        let id = swarm.wire_id();
        let other = InfoHash::V1(Id20([3; 20]));
        let old = "https://old.example/announce".to_owned();
        let kept = "https://kept.example/announce".to_owned();
        let new = "https://old.example/replacement".to_owned();
        let now = Instant::now();
        let mut driver = offline_driver();
        driver.sched = AnnounceScheduler::new(SchedulerConfig {
            per_host_limit: 3,
            http_limit: 5,
            ..SchedulerConfig::default()
        });
        let add = |driver: &mut Driver, swarm, tiers| {
            let (list, tiers) = watch::channel((0, tiers));
            let (events, mailbox) = mpsc::channel(1);
            let (issues, _) = watch::channel(Issues::default());
            driver.add(
                Registration {
                    info_hash: swarm,
                    tiers,
                    peer_id: Id20([4; 20]),
                    ctl: watch::channel(Control {
                        private: Some(false),
                        preferred_tracker: None,
                        swarm_hash: swarm,
                        left: 1,
                        downloaded: 0,
                        uploaded: 0,
                    })
                    .1,
                    events,
                    issues,
                    active_tracker: watch::channel(None).0,
                    swarm: watch::channel(Default::default()).0,
                    complete: false,
                },
                now,
            );
            (list, mailbox)
        };
        let (list, mut mailbox) = add(
            &mut driver,
            swarm,
            vec![vec![old.clone()], vec![kept.clone()]],
        );
        let (_other_list, _other_mailbox) = add(&mut driver, other, vec![vec![old.clone()]]);
        let mut removed = Vec::new();
        let mut untouched = Vec::new();
        let (at_mailbox, waiting_for_mailbox) = oneshot::channel();
        let mut at_mailbox = Some(at_mailbox);
        while let Some(job) = driver.sched.poll(now) {
            let live = &driver.live[&job.torrent];
            let cancel = driver.transport.cancel.child_token();
            let task = if job.torrent == id && job.url.as_str() == old {
                let (settle, gate) = oneshot::channel();
                removed.push((settle, cancel.clone()));
                if let Some(at_mailbox) = at_mailbox.take() {
                    let events = live.events.clone();
                    events
                        .try_send(TorrentMsg::AddPeers(Vec::new()))
                        .expect("fill actor mailbox");
                    let cancel = cancel.clone();
                    let job = job.clone();
                    driver.announces.spawn(async move {
                        let response = resp(600, &["93.184.216.34:6881"]);
                        let mut done = std::pin::pin!(finish_announce(
                            &job,
                            Ok((response, false)),
                            None,
                            [None, None],
                            events,
                            &cancel
                        ));
                        assert!(
                            done.as_mut()
                                .poll(&mut Context::from_waker(Waker::noop()))
                                .is_pending()
                        );
                        at_mailbox
                            .send(())
                            .expect("test waits for mailbox backpressure");
                        gate.await.expect("release successful flight");
                        let Poll::Ready(done) = done.poll(&mut Context::from_waker(Waker::noop()))
                        else {
                            panic!("edit must interrupt delivery to a full mailbox");
                        };
                        assert!(done.delivery.is_none());
                        Some(done)
                    })
                } else {
                    driver.announces.spawn(async move {
                        gate.await.expect("release cancelled flight");
                        None
                    })
                }
            } else {
                untouched.push(cancel.clone());
                driver.announces.spawn(std::future::pending())
            };
            driver.flights.insert(
                task.id(),
                Flight {
                    job,
                    generation: None,
                    issues: live.issues.clone(),
                    cancel,
                },
            );
        }
        assert_eq!(removed.len(), 2);
        assert_eq!(untouched.len(), 3);
        waiting_for_mailbox
            .await
            .expect("a received response filled the delivery path");
        list.send_replace((1, vec![vec![kept], vec![new.clone()]]));
        let (reply, mut applied) = oneshot::channel();
        driver.command(Cmd::Replace(id, reply), now);
        assert_eq!(applied.try_recv(), Err(oneshot::error::TryRecvError::Empty));
        assert!(removed.iter().all(|(_, token)| token.is_cancelled()));
        assert!(untouched.iter().all(|token| !token.is_cancelled()));
        assert!(
            driver.sched.poll(now).is_none(),
            "retired flights still own their slots"
        );

        let (settle, _) = removed.pop().expect("cancelled sibling");
        settle.send(()).expect("cancelled flight is still live");
        let joined = driver
            .announces
            .join_next_with_id()
            .await
            .expect("cancelled task");
        driver.on_join(joined, now);
        assert_eq!(applied.try_recv(), Err(oneshot::error::TryRecvError::Empty));

        let (settle, _) = removed.pop().expect("successful sibling");
        settle.send(()).expect("successful flight is still live");
        let joined = driver
            .announces
            .join_next_with_id()
            .await
            .expect("successful task");
        driver.on_join(joined, now);
        assert_eq!(applied.try_recv().expect("both flights settled"), Some(2));
        assert!(driver.live[&id].issues.borrow().current().is_empty());
        assert!(matches!(mailbox.try_recv(), Ok(TorrentMsg::AddPeers(_))));
        assert!(
            mailbox.try_recv().is_err(),
            "removed peers must stay out of the mailbox"
        );

        let stopped = driver
            .sched
            .poll(now)
            .expect("known registration gets its stopped");
        assert_eq!(stopped.url.as_str(), old);
        assert_eq!(stopped.event, Some(Event::Stopped));
        let started = driver
            .sched
            .poll(now)
            .expect("new tracker can use the released slot");
        assert_eq!(started.url.as_str(), new);
        assert_eq!(started.event, Some(Event::Started));
    }

    #[tokio::test]
    async fn tracker_edit_with_a_closed_command_queue_waits_for_generation_drain() {
        let (tx, rx) = mpsc::channel(1);
        let (drain, drained) = watch::channel(false);
        let trackers = Trackers { tx, drained };
        drop(rx);
        let mut applied = std::pin::pin!(trackers.replace(Id20([1; 20])));
        assert!(
            applied
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        drain.send_replace(true);
        assert_eq!(applied.await, Ok(0));
    }

    #[test]
    fn driver_replacement_stops_removed_url_and_keeps_status_of_unchanged_url() {
        let swarm = InfoHash::V1(Id20([3; 20]));
        let id = swarm.wire_id();
        let old = "https://old.example/announce".to_owned();
        let kept = "https://kept.example/announce".to_owned();
        let new = "https://new.example/announce".to_owned();
        let (_control, ctl) = watch::channel(Control {
            private: Some(false),
            preferred_tracker: None,
            swarm_hash: swarm,
            left: 1,
            downloaded: 0,
            uploaded: 0,
        });
        let (events, _) = mpsc::channel(1);
        let (issues, _) = watch::channel(Issues::default());
        let (selection, _) = watch::channel(None);
        let (list, tiers) = watch::channel((0, vec![vec![old.clone()], vec![kept.clone()]]));
        let now = Instant::now();
        let mut driver = offline_driver();
        driver.add(
            Registration {
                info_hash: swarm,
                tiers,
                peer_id: Id20([2; 20]),
                ctl,
                events,
                active_tracker: selection,
                issues: issues.clone(),
                swarm: watch::channel(Default::default()).0,
                complete: false,
            },
            now,
        );
        for _ in 0..2 {
            let job = driver.sched.poll(now).expect("an original tracker is due");
            driver.on_done(
                Flight {
                    job,
                    generation: None,
                    issues: issues.clone(),
                    cancel: CancellationToken::new(),
                },
                Some(Done {
                    result: Ok((resp(600, &[]), false)),
                    swarm: None,
                    extra_failures: [None, None],
                    delivery: None,
                }),
                now,
            );
        }
        let status = driver.details(id, now);
        let initial = status
            .iter()
            .find(|row| row.url == kept)
            .expect("retained tracker");
        assert_eq!(initial.state, TrackerState::Working);
        list.send_replace((1, vec![vec![kept.clone()], vec![new.clone()]]));
        let (reply, mut applied) = oneshot::channel();
        driver.command(Cmd::Replace(id, reply), now);
        assert_eq!(
            applied.try_recv().expect("replacement acknowledged"),
            Some(2)
        );
        let stop = driver
            .sched
            .poll(now)
            .expect("old tracker stops immediately");
        assert_eq!(stop.url.as_str(), old);
        assert_eq!(stop.event, Some(Event::Stopped));
        let started = driver
            .sched
            .poll(now)
            .expect("new tracker starts immediately");
        assert_eq!(started.url.as_str(), new);
        assert_eq!(started.event, Some(Event::Started));
        let status = driver.details(id, now);
        let retained = status
            .iter()
            .find(|row| row.url == kept)
            .expect("retained tracker");
        assert_eq!(retained.state, TrackerState::Working);
        assert_eq!(retained.tier, 0);
        assert_eq!(retained.next_announce_in, initial.next_announce_in);
        assert!(status.iter().all(|row| row.url != old));
    }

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

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn retired_scrape_and_announce_cannot_publish_results() {
        use nt_net::binding::{Binding, NetworkInterface};
        use nt_tracker::ScrapeEntry;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        use tokio::net::TcpListener;

        tokio::time::timeout(Duration::from_secs(5), async {
            let address = std::net::Ipv4Addr::LOCALHOST;
            let listener = TcpListener::bind((address, 0)).await.unwrap();
            let url = format!("http://{}/announce", listener.local_addr().unwrap());
            let binding = Binding::resolve(&NetworkInterface::Address(address.into())).unwrap();
            let swarm = InfoHash::V1(Id20([1; 20]));
            let id = swarm.wire_id();
            let (_control, ctl) = watch::channel(Control {
                private: Some(false),
                preferred_tracker: None,
                swarm_hash: swarm,
                left: 1,
                downloaded: 0,
                uploaded: 0,
            });
            let (events, mut mailbox) = mpsc::channel(1);
            let (issues, _) = watch::channel(Issues::default());
            let (selection, _) = watch::channel(None);
            let (_tiers, tiers) = watch::channel((0, vec![vec![url]]));
            let mut driver = offline_driver();
            let transport = Arc::get_mut(&mut driver.transport).unwrap();
            let cancel = transport.cancel.clone();
            transport.client = TrackerClient::new_with_binding_generation(
                ClientConfig::default(),
                TrackerPolicy {
                    allow_local_trackers: true,
                },
                binding,
                cancel.clone(),
            )
            .unwrap();
            driver.http_tasks = Some(Arc::new(GenerationTasks::default()));
            driver.sched = AnnounceScheduler::new(SchedulerConfig {
                scrape_interval: Duration::from_secs(10),
                ..SchedulerConfig::default()
            });
            let now = Instant::now();
            driver.add(
                Registration {
                    info_hash: swarm,
                    tiers,
                    peer_id: Id20([2; 20]),
                    ctl,
                    events: events.clone(),
                    active_tracker: selection,
                    issues: issues.clone(),
                    swarm: watch::channel(Default::default()).0,
                    complete: false,
                },
                now,
            );
            let initial = driver.sched.poll(now).unwrap();
            let mut response = resp(300, &[]);
            response.complete = Some(3);
            driver.on_done(
                Flight {
                    job: initial,
                    generation: None,
                    issues: issues.clone(),
                    cancel: cancel.child_token(),
                },
                Some(Done {
                    result: Ok((response, true)),
                    swarm: None,
                    extra_failures: [None, None],
                    delivery: None,
                }),
                now,
            );
            let due = now + Duration::from_secs(7200);
            let late_announce = driver.sched.poll(due).unwrap();
            let mut scrapes = JoinSet::new();
            let mut active = HashMap::new();
            driver.dispatch_scrapes(due, &mut scrapes, &mut active);
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            assert!(request.starts_with(b"GET /scrape?"));
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 32\r\n\r\nd")
                .await
                .unwrap();
            cancel.cancel();
            let (task, result) = scrapes.join_next_with_id().await.unwrap().unwrap();
            assert_eq!(result.unwrap_err(), TrackerError::NetworkClosed);
            match socket.read(&mut [0]).await {
                Ok(bytes) => assert_eq!(bytes, 0),
                Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset),
            }

            let (job, sent_at) = active.remove(&task).unwrap();
            driver.on_scrape_done(
                job,
                sent_at,
                Ok(ScrapeResponse {
                    entries: vec![(
                        id,
                        ScrapeEntry {
                            downloaded: 99,
                            ..ScrapeEntry::default()
                        },
                    )],
                    min_request_interval: None,
                }),
                due,
            );
            let mut response = resp(300, &["93.184.216.34:6881"]);
            response.complete = Some(99);
            driver.on_done(
                Flight {
                    job: late_announce,
                    generation: None,
                    issues,
                    cancel: cancel.child_token(),
                },
                Some(Done {
                    result: Ok((response, true)),
                    swarm: None,
                    extra_failures: [None, None],
                    delivery: Some(events.try_reserve_owned().unwrap()),
                }),
                due,
            );
            assert!(mailbox.try_recv().is_err());
            let detail = &driver.details(id, due)[0];
            assert_eq!(detail.seeders, Some(3));
            assert_eq!(detail.downloaded, None);
        })
        .await
        .unwrap();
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
    async fn shared_udp_announce_sends_url_data_and_keeps_receipt() {
        let tracker = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!(
            "udp://{}/announce?key=fixture",
            tracker.local_addr().unwrap()
        ))
        .unwrap();
        let (mux, receivers) =
            UdpMux::bind("127.0.0.1:0".parse().unwrap(), Config::default()).unwrap();
        let mux_addr = mux.local_addr();
        let handle =
            UdpTrackerClient::spawn(mux.sender(), receivers.tracker, UdpTrackerConfig::default())
                .unwrap();
        let mux_task = tokio::spawn(mux.run());
        let transport = Transport {
            client: TrackerClient::new_with_policy(
                ClientConfig::default(),
                TrackerPolicy {
                    allow_local_trackers: true,
                },
            )
            .unwrap(),
            udp: vec![Udp { handle, v6: false }],
            block_udp: false,
            shared_udp_only: true,
            cancel: CancellationToken::new(),
            http_dual: false,
        };
        let hash = Id20([1; 20]);
        let request = AnnounceRequest::new(hash, Id20([2; 20]), 6881);
        let mut families = <[FamilyAnnounce; 2]>::default();
        let server = async {
            let mut packet = [0; 1500];
            let (len, source) = tracker.recv_from(&mut packet).await.unwrap();
            assert_eq!(source, mux_addr);
            let UdpRequest::Connect { transaction_id } = decode_request(&packet[..len]).unwrap()
            else {
                panic!("expected CONNECT");
            };
            let connection_id = 42;
            tracker
                .send_to(
                    &encode_connect_response(transaction_id, connection_id),
                    source,
                )
                .await
                .unwrap();

            let (len, source) = tracker.recv_from(&mut packet).await.unwrap();
            assert_eq!(source, mux_addr);
            let UdpRequest::Announce {
                transaction_id,
                connection_id: received_id,
                info_hash,
                ..
            } = decode_request(&packet[..len]).unwrap()
            else {
                panic!("expected ANNOUNCE");
            };
            assert_eq!(received_id, connection_id);
            assert_eq!(info_hash, hash);
            assert_eq!(&packet[98..len], b"\x02\x15/announce?key=fixture");
            tracker
                .send_to(
                    &encode_announce_response_v4(transaction_id, 300, 2, 3, &[]),
                    source,
                )
                .await
                .unwrap();
        };
        let result = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(transport.announce(&url, &request, &mut families), server);
        })
        .await;
        mux_task.abort();
        result.expect("shared UDP announce completed");
        let (response, is_local) = families[0].result.take().unwrap().unwrap();
        assert_eq!(response.interval, 300);
        assert!(is_local);
        assert!(families[0].udp_receipt.is_some());
        assert!(families[1].result.is_none());
    }

    #[tokio::test]
    async fn restricted_udp_trackers_require_a_shared_bound_socket() {
        let transport = Transport {
            client: TrackerClient::new_with_policy(
                ClientConfig::default(),
                TrackerPolicy {
                    allow_local_trackers: true,
                },
            )
            .expect("tracker client"),
            udp: Vec::new(),
            block_udp: false,
            shared_udp_only: true,
            cancel: tokio_util::sync::CancellationToken::new(),
            http_dual: false,
        };
        let url = Arc::new(Url::parse("udp://127.0.0.1:1/announce").expect("tracker URL"));
        let hash = Id20([1; 20]);
        let job = ScrapeJob {
            url: Arc::clone(&url),
            info_hashes: vec![hash],
        };
        assert!(matches!(
            transport.scrape(&job).await,
            Err(TrackerError::NoAddressForFamily)
        ));
        let request = AnnounceRequest::new(hash, Id20([2; 20]), 6881);
        let mut families = <[FamilyAnnounce; 2]>::default();
        transport.announce(&url, &request, &mut families).await;
        assert!(matches!(
            families[0].result,
            Some(Err(TrackerError::NoAddressForFamily))
        ));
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
            shared_udp_only: false,
            cancel: tokio_util::sync::CancellationToken::new(),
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
