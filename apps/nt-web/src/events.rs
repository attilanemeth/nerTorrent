use std::collections::HashSet;
use std::convert::Infallible;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use http_body_util::BodyExt;
use hyper::body::{Body, Bytes, Frame};
use hyper::header::{CONTENT_TYPE, HeaderValue};
use hyper::http::Extensions;
use hyper::{HeaderMap, Response, StatusCode};
use nt_api::diff::{self, Changes};
use nt_api::snapshot::Snapshot;
use nt_engine::{Engine, EngineStatus};
use ntops::speed::SpeedStatus;
use ntops::{RemovalToasts, SnapshotReply};
use serde::Serialize;
use tokio::sync::{Semaphore, SemaphorePermit, broadcast, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, Interval, MissedTickBehavior, interval_at};

use crate::sessions::Sessions;
use crate::{Authentication, AvailableUpdate, Reply, Web, error};

const MAX_CLIENTS: usize = 16;
const CAPACITY: usize = 8;
const TICK: Duration = Duration::from_secs(1);
const KEEPALIVE: Duration = Duration::from_secs(15);
/// Toasts sent per tick. With the summary and the changes frame this stays under `CAPACITY`,
/// so a burst of notices cannot push every client into a resync that would drop them anyway.
const MAX_TOASTS_PER_TICK: usize = 4;
const PING: Bytes = Bytes::from_static(b": ping\n\n");
static STREAM_SLOTS: Semaphore = Semaphore::const_new(MAX_CLIENTS);

impl Web {
    pub(super) async fn events(
        &self,
        peer: IpAddr,
        headers: &HeaderMap,
        extensions: &Extensions,
    ) -> Reply {
        let Some(auth) = self.authenticate_request(peer, headers, extensions).await else {
            return error(StatusCode::UNAUTHORIZED, "Authentication required.");
        };
        let Some(hub) = &self.hub else {
            return error(StatusCode::SERVICE_UNAVAILABLE, "Event stream unavailable.");
        };
        let session = match auth {
            Authentication::Cookie(id) => Some(CookieSession {
                id: id.to_owned(),
                sessions: Arc::clone(&self.sessions),
            }),
            Authentication::BasicOrDisabled => None,
        };
        hub.serve(
            session,
            self.release_updates.clone(),
            self.speed_status.clone(),
        )
    }
}

pub(super) struct Hub {
    engine: Arc<Engine>,
    pub(super) removal_toasts: Option<broadcast::Sender<String>>,
    active: Mutex<Option<Active>>,
}

struct Active {
    clients: usize,
    feed: Arc<Feed>,
    ticker: JoinHandle<()>,
}

impl Hub {
    pub(super) fn new(engine: Arc<Engine>) -> Self {
        Self {
            engine,
            removal_toasts: None,
            active: Mutex::new(None),
        }
    }

    fn serve(
        self: &Arc<Self>,
        session: Option<CookieSession>,
        mut updates: Option<watch::Receiver<Option<AvailableUpdate>>>,
        mut speed: Option<watch::Receiver<SpeedStatus>>,
    ) -> Reply {
        let Ok(slot) = STREAM_SLOTS.try_acquire() else {
            return error(StatusCode::SERVICE_UNAVAILABLE, "Too many event streams.");
        };
        let (client, snapshot, subscription) = self.connect();
        let Some(initial) = sse("snapshot", &snapshot) else {
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not encode snapshot.",
            );
        };

        // Hold at most one queued frame per connection in addition to the shared broadcast.
        let (sender, receiver) = mpsc::channel(1);
        if let Some(updates) = &mut updates {
            // A new connection gets the current value even if it changed after /info.
            updates.mark_changed();
        }
        if let Some(speed) = &mut speed {
            speed.mark_changed();
        }
        tokio::spawn(stream(subscription, sender, updates, speed));
        let mut reply = Response::new(
            EventBody {
                initial: Some(initial),
                receiver,
                session,
                _client: client,
                _slot: slot,
            }
            .boxed_unsync(),
        );
        let headers = reply.headers_mut();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
        headers.insert("x-accel-buffering", HeaderValue::from_static("no"));
        reply
    }

    fn connect(self: &Arc<Self>) -> (Client, SnapshotReply, Subscription) {
        let mut active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
        let active = active.get_or_insert_with(|| {
            let initial = SnapshotReply::read(&self.engine);
            let feed = Arc::new(Feed::new(initial.clone()));
            let ticker = tokio::spawn(tick(
                Arc::clone(&self.engine),
                Arc::clone(&feed),
                initial,
                self.removal_toasts
                    .as_ref()
                    .map(broadcast::Sender::subscribe),
            ));
            Active {
                clients: 0,
                feed,
                ticker,
            }
        });
        active.clients += 1;
        let (snapshot, subscription) = active.feed.subscribe();
        (Client(Arc::clone(self)), snapshot, subscription)
    }
}

/// The HTTP body registers a client for its entire lifetime, even if it is never polled.
struct Client(Arc<Hub>);

impl Drop for Client {
    fn drop(&mut self) {
        let mut active = self.0.active.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(current) = active.as_mut() {
            current.clients -= 1;
            if current.clients == 0 {
                current.ticker.abort();
                *active = None;
            }
        }
    }
}

struct Feed {
    baseline: Mutex<SnapshotReply>,
    events: broadcast::Sender<Bytes>,
}

impl Feed {
    fn new(baseline: SnapshotReply) -> Self {
        Self {
            baseline: Mutex::new(baseline),
            events: broadcast::Sender::new(CAPACITY),
        }
    }

    fn subscribe(self: &Arc<Self>) -> (SnapshotReply, Subscription) {
        // Subscribe at the same boundary as the snapshot so every later diff has a valid base.
        let baseline = self.baseline.lock().unwrap_or_else(PoisonError::into_inner);
        let subscription = Subscription {
            feed: Arc::clone(self),
            receiver: self.events.subscribe(),
        };
        (baseline.clone(), subscription)
    }

    fn publish(&self, baseline: SnapshotReply, frame: Bytes) {
        let mut current = self.baseline.lock().unwrap_or_else(PoisonError::into_inner);
        *current = baseline;
        let _ = self.events.send(frame);
    }

    fn toast(&self, message: &str) {
        if let Some(frame) = sse(
            "toast",
            &Toast {
                message,
                error: true,
            },
        ) {
            let _ = self.events.send(frame);
        }
    }
}

/// Limits how many toasts one tick may publish.
#[derive(Default)]
struct ToastBudget {
    sent: usize,
    skipped: usize,
}

impl ToastBudget {
    fn send(&mut self, feed: &Feed, message: &str) {
        if self.sent < MAX_TOASTS_PER_TICK {
            self.sent += 1;
            feed.toast(message);
        } else {
            self.skipped += 1;
        }
    }

    fn finish(self, feed: &Feed) {
        if self.skipped > 0 {
            feed.toast(&format!("{} more notices not shown.", self.skipped));
        }
    }
}

#[derive(Serialize)]
struct Update<'a> {
    changes: &'a Changes,
    status: &'a EngineStatus,
}

#[derive(Serialize)]
struct Toast<'a> {
    message: &'a str,
    error: bool,
}

async fn tick(
    engine: Arc<Engine>,
    feed: Arc<Feed>,
    mut previous: SnapshotReply,
    mut external_toasts: Option<broadcast::Receiver<String>>,
) {
    let mut interval = periodic(TICK);
    let mut removals = RemovalToasts::default();
    removals.messages(&[], &previous.snapshot);
    let mut first = true;
    loop {
        interval.tick().await;
        let alerts = if external_toasts.is_none() {
            engine.drain_alerts(256).await
        } else {
            Vec::new()
        };
        let next = SnapshotReply::read(&engine);
        let mut budget = ToastBudget::default();
        if let Some(toasts) = &mut external_toasts {
            for _ in 0..CAPACITY {
                match toasts.try_recv() {
                    Ok(message) => budget.send(&feed, &message),
                    Err(broadcast::error::TryRecvError::Lagged(count)) => {
                        budget.skipped = budget.skipped.saturating_add(count as usize);
                    }
                    Err(_) => break,
                }
            }
        } else {
            for message in removals.messages(&alerts, &next.snapshot) {
                budget.send(&feed, &message);
            }
        }

        publish_sample(&feed, &mut previous, next, first, budget);
        first = false;
    }
}

fn publish_sample(
    feed: &Feed,
    previous: &mut SnapshotReply,
    next: SnapshotReply,
    first: bool,
    mut budget: ToastBudget,
) {
    let changed = next.snapshot.version != previous.snapshot.version;
    if first || changed {
        let prior = (!first).then_some(previous.snapshot.as_ref());
        tracker_toasts(prior, &next.snapshot, |message| budget.send(feed, &message));
    }
    budget.finish(feed);
    if !changed {
        return;
    }

    let frame = match diff::diff(&previous.snapshot, &next.snapshot) {
        Ok(changes) => sse(
            "changes",
            &Update {
                changes: &changes,
                status: &next.status,
            },
        ),
        Err(err) => {
            tracing::warn!(%err, "could not diff engine snapshots");
            sse("snapshot", &next)
        }
    };
    if let Some(frame) = frame {
        feed.publish(next.clone(), frame);
        *previous = next;
    }
}

fn tracker_toasts(previous: Option<&Snapshot>, next: &Snapshot, mut emit: impl FnMut(String)) {
    for (id, torrent) in &next.torrents {
        let row = &torrent.row;
        if row.tracker_issues.is_empty() {
            continue;
        }
        let previous = previous.and_then(|snapshot| snapshot.torrents.get(id));
        if previous.is_some_and(|old| old.row.tracker_issues == row.tracker_issues) {
            continue;
        }
        let shown: HashSet<_> = previous
            .into_iter()
            .flat_map(|old| old.row.tracker_issues.iter().map(|issue| issue.key))
            .collect();
        for issue in &row.tracker_issues {
            if !shown.contains(&issue.key) {
                emit(format!("{} — {}: {}", row.name, issue.origin, issue.reason));
            }
        }
    }
}

fn periodic(period: Duration) -> Interval {
    let mut interval = interval_at(Instant::now() + period, period);
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    interval
}

fn sse(event: &str, payload: &impl Serialize) -> Option<Bytes> {
    let mut frame = Vec::new();
    frame.extend_from_slice(b"event: ");
    frame.extend_from_slice(event.as_bytes());
    frame.extend_from_slice(b"\ndata: ");
    if serde_json::to_writer(&mut frame, payload).is_err() {
        tracing::error!(event, "could not encode web event");
        return None;
    }
    frame.extend_from_slice(b"\n\n");
    Some(Bytes::from(frame))
}

struct Subscription {
    feed: Arc<Feed>,
    receiver: broadcast::Receiver<Bytes>,
}

impl Subscription {
    async fn next(&mut self) -> Option<Bytes> {
        match self.receiver.recv().await {
            Ok(frame) => Some(frame),
            Err(broadcast::error::RecvError::Lagged(_)) => {
                let (baseline, subscription) = self.feed.subscribe();
                *self = subscription;
                sse("snapshot", &baseline)
            }
            Err(broadcast::error::RecvError::Closed) => None,
        }
    }
}

async fn next_status<T: Serialize>(
    event: &str,
    updates: &mut Option<watch::Receiver<T>>,
) -> Option<Bytes> {
    if let Some(updates) = updates
        && updates.changed().await.is_ok()
    {
        return sse(event, &*updates.borrow_and_update());
    }
    std::future::pending().await
}

async fn stream(
    mut subscription: Subscription,
    sender: mpsc::Sender<Bytes>,
    mut updates: Option<watch::Receiver<Option<AvailableUpdate>>>,
    mut speed: Option<watch::Receiver<SpeedStatus>>,
) {
    let mut ping = periodic(KEEPALIVE);
    while let Ok(permit) = sender.reserve().await {
        let frame = tokio::select! {
            biased;
            () = sender.closed() => break,
            _ = ping.tick() => Some(PING),
            frame = next_status("release-update", &mut updates) => frame,
            frame = next_status("speed-mode", &mut speed) => frame,
            frame = subscription.next() => frame,
        };
        let Some(frame) = frame else { break };
        permit.send(frame);
    }
}

struct CookieSession {
    id: String,
    sessions: Arc<Mutex<Sessions>>,
}

impl CookieSession {
    fn is_active(&self) -> bool {
        self.sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_active(&self.id, Instant::now())
    }
}

struct EventBody {
    initial: Option<Bytes>,
    receiver: mpsc::Receiver<Bytes>,
    session: Option<CookieSession>,
    _client: Client,
    _slot: SemaphorePermit<'static>,
}

impl Body for EventBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        // The pump wakes this body for updates and keepalives. Check before yielding
        // even a queued frame, and leave the session's idle deadline untouched.
        if self
            .session
            .as_ref()
            .is_some_and(|session| !session.is_active())
        {
            self.receiver.close();
            return Poll::Ready(None);
        }
        if let Some(frame) = self.initial.take() {
            return Poll::Ready(Some(Ok(Frame::data(frame))));
        }
        self.receiver
            .poll_recv(cx)
            .map(|frame| frame.map(|data| Ok(Frame::data(data))))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
