//! Single owner for the daemon's torrent cache, hash visibility and row activity.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use nt_api::TorrentId;
use nt_api::command::{
    Command, CommandError, CommandErrorCode, CommandOutcome, DetailParts, FetchedMetainfo, Limits,
};
use nt_api::snapshot::{SeedingGoalsSource, Snapshot, TorrentRow, TorrentState};
use nt_engine::{Engine, SaveScopes};
use nt_metainfo::Metainfo;
use serde_json::{Map, Value, json};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::{JoinError, JoinSet};
use tokio::time::Interval;

use super::super::{Context, fields, files, ids};
use super::{
    AddOptions, Identity, Reply, Set, add_paths, add_url, identity_reply, inline_metainfo, seeding,
    trackers,
};
use crate::cache::Cache;
use crate::state::LiveSettings;

type Args = Map<String, Value>;
const STOPPED: &str = "torrent RPC service has stopped";
const MAX_IN_FLIGHT_REMOVALS: usize = 16;
/// Concurrent small (magnet or few-file) imports the RPC admits. A separate
/// single large-import slot means a stalled large import cannot block a small one.
const MAX_SMALL_ADDS: usize = 3;
/// Concurrent large (many-file) imports. One nonblocking slot: a further large
/// import is rejected with Busy rather than queued behind the current one.
const MAX_LARGE_ADDS: usize = 1;
/// Files (excluding pads) at or above this count classify a torrent as "large",
/// matching the engine's preparation lane threshold.
const LARGE_FILE_THRESHOLD: usize = 1024;

/// Whether a metainfo classifies as "large" (many files). Its ownership probe
/// walks two paths per file and can hold a worker for minutes on a slow share,
/// so large imports must not occupy the reserved small-import capacity.
fn is_large_metainfo(bytes: &[u8]) -> bool {
    Metainfo::from_bytes(bytes).is_ok_and(|meta| {
        meta.files.iter().filter(|file| !file.pad).count() >= LARGE_FILE_THRESHOLD
    })
}

async fn file_count(engine: &Engine, id: TorrentId) -> Result<Option<usize>, CommandError> {
    engine
        .file_table(id, Default::default())
        .await
        .map(|table| table.count)
}

enum Work {
    Ready(oneshot::Sender<()>),
    Add(
        Box<(Command, SaveScopes)>,
        oneshot::Sender<Reply>,
        OwnedSemaphorePermit,
    ),
    Set(Args, oneshot::Sender<Reply>, OwnedSemaphorePermit),
    Removed(TorrentId, Instant, oneshot::Sender<()>),
}

enum Turn {
    Work(Work),
    Get(Get),
    Added(Result<CompletedAdd, JoinError>),
    Sample,
}

struct PreparedAdd {
    reply: Value,
    added: Option<(TorrentId, Identity, Option<usize>)>,
}

struct CompletedAdd {
    result: Result<PreparedAdd, String>,
    reply: oneshot::Sender<Reply>,
    _permit: OwnedSemaphorePermit,
}

struct Get {
    selector: ids::Ids,
    projection: fields::Projection,
    reply: oneshot::Sender<Reply>,
}

enum Read {
    Get(Get),
    Resolve(ids::Ids, oneshot::Sender<Vec<TorrentId>>),
}

struct ReadInbox<'a, S> {
    requests: &'a mut mpsc::Receiver<Read>,
    snapshot: S,
}

impl<S: Fn() -> Arc<Snapshot>> ReadInbox<'_, S> {
    async fn during<T>(&mut self, state: &mut ReadState, wait: impl Future<Output = T>) -> T {
        tokio::pin!(wait);
        loop {
            tokio::select! {
                // A stream of reads must not delay the next edit once this work completes.
                biased;
                result = &mut wait => return result,
                Some(read) = self.requests.recv() => state.handle((self.snapshot)(), read),
            }
        }
    }
}

struct EditInbox<'a, 'b, S> {
    reads: &'a mut ReadInbox<'b, S>,
    details: &'a mut mpsc::Receiver<Get>,
    tick: &'a mut Interval,
    refresh_due: bool,
}

struct PendingLimits {
    id: TorrentId,
    previous: Arc<OnceLock<Limits>>,
}

struct SetJob {
    ctx: Arc<Context>,
    args: Args,
    update: Set,
    ids: std::vec::IntoIter<TorrentId>,
    live: LiveSettings,
    reply: oneshot::Sender<Reply>,
    _permit: OwnedSemaphorePermit,
}

#[derive(Clone, Debug)]
pub(in crate::rpc) struct Service {
    ctx: Weak<Context>,
    tx: mpsc::Sender<Work>,
    read_tx: mpsc::Sender<Read>,
    detail_tx: mpsc::Sender<Get>,
    small_slots: Arc<Semaphore>,
    large_slots: Arc<Semaphore>,
    set_slot: Arc<Semaphore>,
    removal_slots: Arc<Semaphore>,
}

impl Service {
    pub fn start(ctx: Weak<Context>) -> Self {
        // One waiting request per inbox, with payloads bounded by the HTTP and metainfo limits.
        // Further requests wait on their existing HTTP connection.
        let (tx, rx) = mpsc::channel(1);
        let (read_tx, reads) = mpsc::channel(1);
        let (detail_tx, details) = mpsc::channel(1);
        tokio::spawn(State::default().run(ctx.clone(), rx, reads, details));
        Self {
            ctx,
            tx,
            read_tx,
            detail_tx,
            small_slots: Arc::new(Semaphore::new(MAX_SMALL_ADDS)),
            large_slots: Arc::new(Semaphore::new(MAX_LARGE_ADDS)),
            set_slot: Arc::new(Semaphore::new(1)),
            removal_slots: Arc::new(Semaphore::new(MAX_IN_FLIGHT_REMOVALS)),
        }
    }

    async fn call<T, W>(
        tx: &mpsc::Sender<W>,
        make: impl FnOnce(oneshot::Sender<T>) -> W,
    ) -> Result<T, String> {
        let (reply, result) = oneshot::channel();
        tx.send(make(reply)).await.map_err(|_| STOPPED.to_owned())?;
        result.await.map_err(|_| STOPPED.to_owned())
    }

    pub async fn ready(&self) {
        let _ = Self::call(&self.tx, Work::Ready).await;
    }

    pub async fn add(&self, args: Args) -> Reply {
        let ctx = self.ctx.upgrade().ok_or(STOPPED)?;
        let options = AddOptions::parse(&args)?;
        // Resolve the metainfo source first (the URL fetch is engine-bounded),
        // then classify by file count before admitting the add. The decode and
        // parse are synchronous and bounded by the metainfo size.
        let metainfo = match add_url(&args)? {
            Some(url) => ctx.engine.fetch_metainfo(url).await.map_err(|error| {
                if error.code == CommandErrorCode::Network {
                    format!("Could not download the torrent: {}", error.message)
                } else {
                    error.message
                }
            })?,
            None => inline_metainfo(&args)?,
        };
        let large = match &metainfo {
            FetchedMetainfo::Magnet(_) => false,
            FetchedMetainfo::Torrent(bytes) => is_large_metainfo(bytes),
        };
        // Both slots are nonblocking, so a request never waits while holding its
        // decoded metainfo. The filesystem scope check then runs under the
        // acquired permit, so large requests cannot fill unbounded
        // pre-classification capacity.
        let permit = if large {
            Arc::clone(&self.large_slots)
                .try_acquire_owned()
                .map_err(|_| {
                    "the daemon is busy with another large import; retry shortly".to_owned()
                })?
        } else {
            Arc::clone(&self.small_slots)
                .try_acquire_owned()
                .map_err(|_| "the daemon is busy with other imports; retry shortly".to_owned())?
        };
        let paths = add_paths(&args, &ctx, options.labels.clone()).await?;
        drop(args);
        let command = options.command(metainfo, paths.save_path, paths.incomplete_path)?;
        let scopes = paths.scopes;
        Self::call(&self.tx, |reply| {
            Work::Add(Box::new((command, scopes)), reply, permit)
        })
        .await?
    }

    pub async fn get(&self, args: Args) -> Reply {
        let selector = ids::parse_args(&args)?;
        let projection = fields::Projection::parse(&args)?;
        let snapshot_only = projection.is_snapshot_only();
        let make = |reply| Get {
            selector,
            projection,
            reply,
        };
        if snapshot_only {
            Self::call(&self.read_tx, |reply| Read::Get(make(reply))).await?
        } else {
            Self::call(&self.detail_tx, make).await?
        }
    }

    pub async fn set(&self, args: Args) -> Reply {
        // The accepted job owns the permit through its last edit, even if the caller goes away.
        let permit = Arc::clone(&self.set_slot)
            .acquire_owned()
            .await
            .map_err(|_| STOPPED.to_owned())?;
        Self::call(&self.tx, |reply| Work::Set(args, reply, permit)).await?
    }

    pub async fn resolve(&self, ids: ids::Ids) -> Result<Vec<TorrentId>, String> {
        Self::call(&self.read_tx, |reply| Read::Resolve(ids, reply)).await
    }

    pub async fn remove(
        &self,
        engine: &Arc<Engine>,
        id: TorrentId,
        delete_files: bool,
    ) -> Result<(), String> {
        // The engine can defer removal until a move finishes. Keep polling responsive
        // and ensure a disconnected client cannot lose a confirmed removal.
        let slot = Arc::clone(&self.removal_slots)
            .acquire_owned()
            .await
            .map_err(|_| STOPPED.to_owned())?;
        let service = self.clone();
        let engine = Arc::clone(engine);
        tokio::spawn(async move {
            let _slot = slot;
            engine
                .command(Command::Remove { id, delete_files })
                .await
                .map_err(|error| error.message)?;
            let removed_at = Instant::now();
            Self::call(&service.tx, |reply| Work::Removed(id, removed_at, reply)).await
        })
        .await
        .map_err(|_| STOPPED.to_owned())?
    }
}

#[derive(Default)]
struct ReadState {
    pending: HashMap<TorrentId, Identity>,
    activity: ids::Activity,
}

impl ReadState {
    fn handle(&mut self, snapshot: Arc<Snapshot>, work: Read) {
        let now = Instant::now();
        self.activity.observe(&snapshot, now);
        let index = ids::HashIndex::rebuild(&snapshot, &mut self.pending);
        let resolve = |selector| {
            ids::resolve(
                selector,
                &snapshot,
                &index,
                &self.pending,
                &self.activity,
                now,
            )
        };
        match work {
            Read::Resolve(selector, reply) => {
                let _ = reply.send(resolve(&selector));
            }
            Read::Get(Get {
                selector,
                projection,
                reply,
            }) => {
                let selected = resolve(&selector);
                let rows = selected.into_iter().filter_map(|id| {
                    let torrent = snapshot.torrents.get(&id)?;
                    Some((
                        &torrent.row,
                        fields::Values::new(None, Default::default(), Default::default()),
                    ))
                });
                let _ = reply.send(Ok(self.render_get(&projection, &selector, rows)));
            }
        }
    }

    fn render_get<'a>(
        &self,
        projection: &fields::Projection,
        selector: &ids::Ids,
        rows: impl Iterator<Item = (&'a TorrentRow, fields::Values)>,
    ) -> Value {
        let mut reply = projection.render(rows.map(|(row, mut values)| {
            values.start_date = self.activity.start_date(row.id);
            (row, values)
        }));
        if let (ids::Ids::RecentlyActive, Value::Object(arguments)) = (selector, &mut reply) {
            let removed = self.activity.removed_ids().map(Value::from).collect();
            arguments.insert("removed".into(), Value::Array(removed));
        }
        reply
    }
}

#[derive(Default)]
struct State {
    cache: Cache,
    tracker_ids: trackers::TrackerIds,
    read: ReadState,
    pending_limits: Option<PendingLimits>,
    additions: JoinSet<CompletedAdd>,
}

impl State {
    async fn run(
        mut self,
        ctx: Weak<Context>,
        mut rx: mpsc::Receiver<Work>,
        mut reads: mpsc::Receiver<Read>,
        mut details: mpsc::Receiver<Get>,
    ) {
        let period = Duration::from_secs(1);
        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut active: Option<SetJob> = None;
        loop {
            let turn = if let Some(done) = self.additions.try_join_next() {
                Turn::Added(done)
            } else if active.is_some() {
                // Serve at most one queued ordinary request before the next edit.
                rx.try_recv().map_or(Turn::Sample, Turn::Work)
            } else {
                tokio::select! {
                    work = rx.recv() => match work {
                        Some(work) => Turn::Work(work),
                        None => break,
                    },
                    Some(get) = details.recv() => Turn::Get(get),
                    Some(done) = self.additions.join_next(), if !self.additions.is_empty() => {
                        Turn::Added(done)
                    }
                    Some(read) = reads.recv() => {
                        let Some(ctx) = ctx.upgrade() else { break };
                        self.read.handle(ctx.engine.snapshot(), read);
                        continue;
                    }
                    _ = tick.tick() => Turn::Sample,
                }
            };
            let Some(ctx) = active
                .as_ref()
                .map(|job| Arc::clone(&job.ctx))
                .or_else(|| ctx.upgrade())
            else {
                break;
            };
            let mut reads = ReadInbox {
                requests: &mut reads,
                snapshot: || ctx.engine.snapshot(),
            };
            let mut inbox = EditInbox {
                reads: &mut reads,
                details: &mut details,
                tick: &mut tick,
                refresh_due: false,
            };
            match turn {
                Turn::Work(work) => {
                    self.handle_work(&ctx, work, &mut active, &mut inbox).await;
                }
                Turn::Get(get) => self.handle_get(&ctx, inbox.reads, get).await,
                Turn::Added(done) => self.finish_add(&ctx.engine.snapshot(), done),
                Turn::Sample if active.is_none() => {
                    let snapshot = ctx.engine.snapshot();
                    self.sample(&snapshot, Instant::now(), false, inbox.reads, |id| {
                        file_count(&ctx.engine, id)
                    })
                    .await;
                }
                Turn::Sample => {}
            }

            let Some(mut job) = active.take() else {
                continue;
            };
            // Even a step that completes without yielding leaves a turn for a queued read.
            if let Ok(read) = inbox.reads.requests.try_recv() {
                self.read.handle(ctx.engine.snapshot(), read);
            }
            if let Ok(get) = inbox.details.try_recv() {
                self.handle_get(&ctx, inbox.reads, get).await;
            }
            let result = if let Some(id) = job.ids.next() {
                let result = self.apply_set(&job, id, &mut inbox).await;
                self.refresh_if_due(&ctx.engine, &mut inbox).await;
                result
            } else {
                Ok(())
            };
            if result.is_err() || job.ids.len() == 0 {
                let _ = job.reply.send(result.map(|()| json!({})));
            } else {
                active = Some(job);
                // Empty edits can complete without touching the engine mailbox.
                tokio::task::consume_budget().await;
            }
        }
    }

    async fn handle_work(
        &mut self,
        ctx: &Arc<Context>,
        work: Work,
        active: &mut Option<SetJob>,
        inbox: &mut EditInbox<'_, '_, impl Fn() -> Arc<Snapshot>>,
    ) {
        let snapshot = ctx.engine.snapshot();
        let now = Instant::now();
        if !matches!(work, Work::Removed(..)) {
            self.sample(&snapshot, now, true, inbox.reads, |id| {
                file_count(&ctx.engine, id)
            })
            .await;
        }
        match work {
            Work::Ready(reply) => {
                let _ = reply.send(());
            }
            Work::Add(prepared, reply, permit) => {
                self.read
                    .pending
                    .retain(|id, _| !snapshot.torrents.contains_key(id));
                let ctx = Arc::clone(ctx);
                self.additions.spawn(async move {
                    CompletedAdd {
                        result: Self::prepare_add(&ctx, *prepared).await,
                        reply,
                        _permit: permit,
                    }
                });
            }
            Work::Set(args, reply, permit) => {
                match self.prepare_set(ctx, &args, &snapshot, now).await {
                    Ok((update, ids)) => {
                        *active = Some(SetJob {
                            ctx: Arc::clone(ctx),
                            args,
                            update,
                            ids: ids.into_iter(),
                            live: ctx.live(),
                            reply,
                            _permit: permit,
                        });
                    }
                    Err(error) => {
                        let _ = reply.send(Err(error));
                    }
                }
            }
            Work::Removed(id, removed_at, reply) => {
                self.read.activity.record_removal(id, removed_at);
                self.cache.remove(id);
                self.read.pending.remove(&id);
                let _ = reply.send(());
            }
        }
    }

    async fn handle_get(
        &mut self,
        ctx: &Context,
        inbox: &mut ReadInbox<'_, impl Fn() -> Arc<Snapshot>>,
        Get {
            selector,
            projection,
            reply,
        }: Get,
    ) {
        if reply.is_closed() {
            return;
        }
        let snapshot = ctx.engine.snapshot();
        let now = Instant::now();
        self.sample(&snapshot, now, true, inbox, |id| {
            file_count(&ctx.engine, id)
        })
        .await;
        let index = ids::HashIndex::rebuild(&snapshot, &mut self.read.pending);
        let ids = ids::resolve(
            &selector,
            &snapshot,
            &index,
            &self.read.pending,
            &self.read.activity,
            now,
        );
        let rows = inbox
            .during(
                &mut self.read,
                Self::get_rows(
                    ctx,
                    &projection,
                    &snapshot,
                    ids,
                    &self.cache,
                    &mut self.tracker_ids,
                    self.pending_limits.as_ref(),
                ),
            )
            .await;
        let _ = reply.send(rows.map(|rows| {
            self.read
                .render_get(&projection, &selector, rows.into_iter())
        }));
    }

    async fn apply_set(
        &mut self,
        job: &SetJob,
        id: TorrentId,
        inbox: &mut EditInbox<'_, '_, impl Fn() -> Arc<Snapshot>>,
    ) -> Result<(), String> {
        let ctx = &job.ctx;
        let engine = &ctx.engine;
        let cached = self.cache.get(id).copied();
        self.pending_limits = job.update.changes_limits().then(|| PendingLimits {
            id,
            previous: Arc::new(OnceLock::new()),
        });
        let previous = self
            .pending_limits
            .as_ref()
            .map(|pending| Arc::clone(&pending.previous));
        let update = job.update.apply(engine, id, cached, &job.live, previous);
        let updated = self.during_edit(ctx, inbox, update).await;
        self.pending_limits = None;
        if let Some(updated) = updated?
            && let Some(entry) = self.cache.get_mut(id)
        {
            entry.download = updated.download;
            entry.upload = updated.upload;
        }
        let mut editor = trackers::TrackerEditor::default();
        for edit in trackers::edits(&job.args) {
            let current = self
                .during_edit(ctx, inbox, engine.detail_summary(id))
                .await
                .ok_or("torrent not found")?;
            let command = editor.prepare(&current, edit, &mut self.tracker_ids)?;
            let result = self.during_edit(ctx, inbox, engine.command(command)).await;
            self.tracker_ids.finish_edit(edit, result)?;
        }
        Ok(())
    }

    async fn refresh_if_due(
        &mut self,
        engine: &Engine,
        inbox: &mut EditInbox<'_, '_, impl Fn() -> Arc<Snapshot>>,
    ) {
        if std::mem::take(&mut inbox.refresh_due) {
            let snapshot = engine.snapshot();
            self.refresh_cache(&snapshot, false, inbox.reads, |id| file_count(engine, id))
                .await;
        }
    }

    async fn during_edit<T>(
        &mut self,
        ctx: &Context,
        inbox: &mut EditInbox<'_, '_, impl Fn() -> Arc<Snapshot>>,
        wait: impl Future<Output = T>,
    ) -> T {
        tokio::pin!(wait);
        loop {
            tokio::select! {
                biased;
                _ = inbox.tick.tick() => {
                    self.read.activity.observe(&ctx.engine.snapshot(), Instant::now());
                    inbox.refresh_due = true;
                }
                result = &mut wait => return result,
                Some(done) = self.additions.join_next(), if !self.additions.is_empty() => {
                    self.finish_add(&ctx.engine.snapshot(), done);
                }
                Some(get) = inbox.details.recv() => {
                    if let Ok(read) = inbox.reads.requests.try_recv() {
                        self.read.handle(ctx.engine.snapshot(), read);
                    }
                    self.handle_get(ctx, inbox.reads, get).await;
                }
                Some(read) = inbox.reads.requests.recv() => self.read.handle(ctx.engine.snapshot(), read),
            }
        }
    }

    async fn sample<F: Future<Output = Result<Option<usize>, CommandError>>>(
        &mut self,
        snapshot: &Arc<Snapshot>,
        now: Instant,
        request: bool,
        inbox: &mut ReadInbox<'_, impl Fn() -> Arc<Snapshot>>,
        file_count: impl FnMut(TorrentId) -> F,
    ) {
        self.read.activity.observe(snapshot, now);
        self.refresh_cache(snapshot, request, inbox, file_count)
            .await;
    }

    async fn refresh_cache<F: Future<Output = Result<Option<usize>, CommandError>>>(
        &mut self,
        snapshot: &Snapshot,
        request: bool,
        inbox: &mut ReadInbox<'_, impl Fn() -> Arc<Snapshot>>,
        file_count: impl FnMut(TorrentId) -> F,
    ) {
        if request || !self.cache.is_warm_for(snapshot.version) {
            self.tracker_ids.retain(snapshot);
            // End the pending-identity borrow before handling reads during file counts.
            let unresolved = self
                .cache
                .retain(snapshot, |id| self.read.pending.contains_key(&id));
            inbox
                .during(
                    &mut self.read,
                    self.cache.refresh(snapshot, unresolved, file_count),
                )
                .await;
        }
    }

    async fn prepare_add(
        ctx: &Context,
        (command, scopes): (Command, SaveScopes),
    ) -> Result<PreparedAdd, String> {
        let id = match ctx.engine.command_with_save_scopes(command, scopes).await {
            Ok(CommandOutcome::Added { id }) => id,
            Ok(_) => return Err("engine did not return an added torrent".into()),
            Err(e) if e.code == CommandErrorCode::Duplicate => {
                let snapshot = ctx.engine.snapshot();
                let Some(torrent) = e.existing_id.and_then(|id| snapshot.torrents.get(&id)) else {
                    // A concurrent add of the same info hash is still in flight and
                    // has not published its row, so no duplicate identity exists yet.
                    // Ask the client to retry: once the first add commits, this
                    // becomes a proper torrent-duplicate reply.
                    return Err("the daemon is busy adding this torrent; retry shortly".into());
                };
                let identity = Identity::from_row(&torrent.row);
                return Ok(PreparedAdd {
                    reply: json!({"torrent-duplicate": identity_reply(&identity)}),
                    added: None,
                });
            }
            Err(e) => return Err(e.message),
        };
        let detail = ctx
            .engine
            .detail_summary(id)
            .await
            .ok_or("added torrent detail is unavailable")?;
        let identity = Identity::from_detail(&detail).ok_or("added torrent has no info hash")?;
        let reply = json!({"torrent-added": identity_reply(&identity)});
        let count = if detail.has_metadata {
            file_count(&ctx.engine, id).await.ok().flatten()
        } else {
            None
        };
        Ok(PreparedAdd {
            reply,
            added: Some((id, identity, count)),
        })
    }

    fn finish_add(&mut self, snapshot: &Snapshot, completed: Result<CompletedAdd, JoinError>) {
        let Ok(completed) = completed else {
            // A failed task drops its reply and releases its admission permit.
            return;
        };
        let result = completed.result.map(|prepared| {
            if let Some((id, identity, count)) = prepared.added {
                // Add publication precedes its engine reply. An absent row was
                // removed while the worker obtained its detail or file count.
                if snapshot.torrents.contains_key(&id) {
                    self.read.pending.insert(id, identity);
                    if self.cache.get(id).is_none() {
                        self.cache.insert(id, count);
                    }
                }
            }
            prepared.reply
        });
        let _ = completed.reply.send(result);
    }

    async fn prepare_set(
        &mut self,
        ctx: &Context,
        args: &Args,
        snapshot: &Snapshot,
        now: Instant,
    ) -> Result<(Set, Vec<TorrentId>), String> {
        let selector = ids::parse_args(args)?;
        let index = ids::HashIndex::rebuild(snapshot, &mut self.read.pending);
        let selected = ids::resolve_set(
            &selector,
            snapshot,
            &index,
            &self.read.pending,
            &self.read.activity,
            now,
            ids::MAX_IDS,
        )?;
        let update = Set::parse(args)?;
        let peer_limit = if update.peer_limit.is_some() {
            Some(
                ctx.engine
                    .torrent_settings(&[])
                    .await
                    .map_err(|error| error.message)?
                    .peer_limit_per_torrent,
            )
        } else {
            None
        };
        update.validate_read_only(peer_limit)?;
        Ok((update, selected))
    }

    async fn get_rows<'a>(
        ctx: &Context,
        projection: &fields::Projection,
        snapshot: &'a Snapshot,
        ids: Vec<TorrentId>,
        cache: &Cache,
        tracker_ids: &mut trackers::TrackerIds,
        pending_limits: Option<&PendingLimits>,
    ) -> Result<Vec<(&'a TorrentRow, fields::Values)>, String> {
        let session_goals = seeding::view(
            ctx.live_guard().settings.seeding_goals(),
            SeedingGoalsSource::Inherited,
        );
        let needs_tracker_list = projection.includes(&["trackerList"]);
        let needs_tracker_stats = projection.includes(&["trackerStats"]);
        let needs_trackers = projection.includes(&["trackers"]);
        let needs_tracker_ids = needs_tracker_stats || needs_trackers;
        let needs_summary = needs_tracker_list
            || needs_tracker_ids
            || projection.includes(&[
                "comment",
                "creator",
                "dateCreated",
                "isPrivate",
                "pieceSize",
                "metadataPercentComplete",
                "webseeds",
            ]);
        let needs_magnet = projection.includes(&["magnetLink"]);
        let include = DetailParts {
            peers: projection.includes(&["peers", "peersFrom"]),
            trackers: needs_tracker_stats,
            pieces: projection.includes(&["pieces"]),
            ..Default::default()
        };
        let needs_goals = projection.includes(&[
            "seedRatioLimit",
            "seedRatioMode",
            "seedIdleLimit",
            "seedIdleMode",
        ]);
        let needs_limits = projection.includes(&[
            "downloadLimit",
            "downloadLimited",
            "uploadLimit",
            "uploadLimited",
        ]);
        let needs_peer_limit = projection.includes(&["peer-limit", "maxConnectedPeers"]);
        let settings = if needs_goals || needs_limits || needs_peer_limit {
            let selected = if needs_goals || needs_limits {
                &ids[..]
            } else {
                &[]
            };
            Some(
                ctx.engine
                    .torrent_settings(selected)
                    .await
                    .map_err(|error| error.message)?,
            )
        } else {
            None
        };
        let peer_limit = settings
            .as_ref()
            .map(|settings| settings.peer_limit_per_torrent);
        let needs_availability = projection.includes(&["desiredAvailable"]);
        let needs_transfer_seconds = projection.includes(&["secondsDownloading", "secondsSeeding"]);
        let needs_files = projection.includes(&["files", "fileStats", "wanted", "priorities"]);
        let needs_names = projection.includes(&["files"]);
        let needs_completed = needs_names || projection.includes(&["fileStats"]);
        let mut file_budget = files::ResponseBudget::default();
        let transfer_seconds = if needs_transfer_seconds {
            ctx.engine.transfer_seconds(ids.iter().copied()).await
        } else {
            Default::default()
        };
        let mut rows = Vec::with_capacity(ids.len());
        for id in ids {
            let Some(torrent) = snapshot.torrents.get(&id) else {
                continue;
            };
            let (limits, goals) = match settings
                .as_ref()
                .and_then(|settings| settings.torrents.get(&id))
            {
                Some(settings) => (settings.limits, settings.seeding_goals),
                None if needs_limits => continue,
                None => (Default::default(), session_goals),
            };
            // The engine query may see the applied edit while this read still
            // holds up the daemon's update to the remembered speeds.
            let limits = pending_limits
                .filter(|pending| pending.id == id)
                .and_then(|pending| pending.previous.get().copied())
                .unwrap_or(limits);
            let row = &torrent.row;
            let mut values = fields::Values::new(cache.get(id), goals, limits);
            values.peer_limit = peer_limit;
            if needs_summary {
                let Some(detail) = ctx.engine.detail_summary(id).await else {
                    continue;
                };
                if needs_tracker_list {
                    values.tracker_list = trackers::format_list(&detail.trackers);
                }
                if needs_tracker_ids {
                    values.trackers =
                        tracker_ids.rows(id, detail.tracker_revision, &detail.trackers);
                }
                values.summary = Some(detail);
            }
            if needs_magnet {
                let Some(magnet) = ctx.engine.magnet_uri(id).await else {
                    continue;
                };
                values.magnet_link = magnet;
            }
            if include.peers || include.trackers || include.pieces {
                let (tables, _) = match ctx.engine.detail_tables(id, include, 0).await {
                    Ok(tables) => tables,
                    Err(error)
                        if matches!(
                            error.code,
                            CommandErrorCode::NotFound | CommandErrorCode::Busy
                        ) =>
                    {
                        continue;
                    }
                    Err(error) => return Err(error.message),
                };
                if include.peers {
                    values.peers = tables.peers.iter().map(fields::detail::peer).collect();
                    values.peers_from = Some(fields::detail::peers_from(&tables.peers));
                }
                if include.trackers {
                    let now = ids::unix_seconds();
                    let samples: HashMap<_, _> = tables
                        .trackers
                        .iter()
                        .map(|sample| ((u64::from(sample.tier), sample.url.as_str()), sample))
                        .collect();
                    // Statistics add fields to these rows. Keep a second copy only
                    // when the response also includes the plain tracker list.
                    let trackers = if needs_trackers {
                        values.trackers.clone()
                    } else {
                        std::mem::take(&mut values.trackers)
                    };
                    values.tracker_stats = trackers
                        .into_iter()
                        .map(|tracker| {
                            let sample = tracker["tier"]
                                .as_u64()
                                .zip(tracker["announce"].as_str())
                                .and_then(|key| samples.get(&key).copied());
                            fields::detail::tracker_stats(tracker, sample, now)
                        })
                        .collect();
                }
                if let Some(map) = &tables.pieces {
                    values.pieces = fields::detail::pieces(map);
                }
            }
            if needs_files {
                let table = match ctx
                    .engine
                    .file_table(id, file_budget.projection(needs_names, needs_completed))
                    .await
                {
                    Ok(table) => table,
                    Err(error)
                        if matches!(
                            error.code,
                            CommandErrorCode::NotFound | CommandErrorCode::Busy
                        ) =>
                    {
                        continue;
                    }
                    Err(error) => return Err(error.message),
                };
                file_budget.charge(&table)?;
                values.file_count = table.count.unwrap_or_default();
                values.files = table.rows;
            }
            values.transfer_seconds = transfer_seconds.get(&id).copied();
            if needs_availability
                && row.state == TorrentState::Downloading
                && row.peers != 0
                && fields::left_until_done(row) != 0
            {
                values.desired_available = ctx.engine.desired_available(id).await;
            }
            rows.push((row, values));
        }
        Ok(rows)
    }
}

#[cfg(test)]
mod add_url_tests;
#[cfg(test)]
mod admission_tests;
#[cfg(test)]
mod seed_only_tests;

#[cfg(test)]
mod renamed_root_tests;

#[cfg(test)]
mod partial_file_tests;
#[cfg(test)]
mod transgui_refresh_tests;

#[cfg(test)]
mod tests {
    use std::future::{Ready, ready};
    use std::path::PathBuf;

    use super::*;
    use crate::testutil::TestDaemon;
    use base64::Engine as _;
    use nt_api::snapshot::{TorrentSnapshot, TorrentState};
    use nt_engine::create::{CancelToken, CreateFormat, CreateOptions, create_torrent};
    use nt_engine::{EngineConfig, RemovalSavePhase};
    use tokio::time::timeout;

    const ID: TorrentId = TorrentId(1);
    const WATCHDOG: Duration = Duration::from_secs(5);

    fn args(value: Value) -> Args {
        value.as_object().unwrap().clone()
    }

    async fn three_paused_torrents(service: &Service) -> [TorrentId; 3] {
        let mut ids = [TorrentId(0); 3];
        for (index, id) in ids.iter_mut().enumerate() {
            let reply = service
                .add(args(json!({
                    "filename": format!("magnet:?xt=urn:btih:{:040x}", index + 1),
                    "paused": true
                })))
                .await
                .unwrap();
            *id = TorrentId(reply["torrent-added"]["id"].as_u64().unwrap());
        }
        ids
    }

    async fn add_payload(daemon: &TestDaemon, name: &str, paused: bool) -> TorrentId {
        let ctx = daemon.context();
        let service = ctx.torrent_service();
        let payload = daemon.download_dir().join(name);
        std::fs::write(&payload, b"payload").unwrap();
        let torrent = create_torrent(
            &CreateOptions {
                source: payload,
                output: daemon.state_dir().join(format!("{name}.torrent")),
                format: CreateFormat::V1,
                piece_size: None,
                trackers: vec![],
                web_seeds: vec![],
                comment: None,
                private: false,
                overwrite: false,
            },
            &CancelToken::default(),
            |_| {},
        )
        .unwrap();
        let metainfo = base64::engine::general_purpose::STANDARD
            .encode(std::fs::read(torrent.output).unwrap());
        let added = service
            .add(args(json!({"metainfo": metainfo, "paused": paused})))
            .await
            .unwrap();
        TorrentId(added["torrent-added"]["id"].as_u64().unwrap())
    }

    #[tokio::test]
    async fn rpc_paused_verification_finishes_paused_without_starting_transfers() {
        let daemon = TestDaemon::start_without_sockets();
        let id = add_payload(&daemon, "verify.bin", true).await;
        let rpc = daemon.rpc();
        let poll = || async {
            let reply = rpc.handle(json!({"method": "torrent-get", "arguments": {
                "ids": [id.0], "fields": [
                    "status", "isFinished", "eta", "haveValid", "downloadedEver", "rateDownload", "rateUpload"
                ]
            }})).await;
            assert_eq!(reply["result"], "success", "{reply}");
            reply["arguments"]["torrents"][0].clone()
        };
        assert_eq!(poll().await["status"], 0);
        let verified = rpc
            .handle(json!({"method": "torrent-verify", "arguments": {"ids": [id.0]}}))
            .await;
        assert_eq!(verified["result"], "success", "{verified}");
        timeout(WATCHDOG, async {
            loop {
                let row = poll().await;
                let status = row["status"].as_u64().unwrap();
                assert!(
                    matches!(status, 0..=2),
                    "a paused check must not enter a transfer state: {row}"
                );
                assert_eq!(row["isFinished"], false);
                assert_eq!(row["eta"], -1);
                assert_eq!(row["downloadedEver"], 0);
                assert_eq!(row["rateDownload"], 0);
                assert_eq!(row["rateUpload"], 0);
                if status == 0 && row["haveValid"] == 7 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("verification completes and restores paused presentation");
        let snapshot = daemon.context().engine.snapshot();
        let row = &snapshot.torrents[&id].row;
        assert_eq!(row.state, TorrentState::Paused);
        assert_eq!(row.verification, nt_api::snapshot::VerificationState::Idle);
        assert_eq!(
            std::fs::read(daemon.download_dir().join("verify.bin")).unwrap(),
            b"payload"
        );
        daemon.stop().await;
    }

    async fn assert_reads_during_removal(delete_files: bool) {
        let daemon = TestDaemon::start_without_sockets();
        let ctx = daemon.context();
        let service = ctx.torrent_service();
        let rpc = daemon.rpc();
        let payload = daemon.download_dir().join("payload.bin");
        let removed = add_payload(&daemon, "payload.bin", true).await;
        let [other, ..] = three_paused_torrents(service).await;

        let (entered, release) = ctx
            .engine
            .gate_removal_save(removed, RemovalSavePhase::Publish);
        let remove = rpc.handle(json!({"method": "torrent-remove", "arguments": {
            "ids": [removed.0], "delete-local-data": delete_files
        }}));
        tokio::pin!(remove);
        tokio::select! {
            result = &mut remove => panic!("remove replied before publication: {result}"),
            result = timeout(WATCHDOG, entered) => result.unwrap().unwrap(),
        }
        assert!(ctx.engine.snapshot().torrents.contains_key(&removed));
        assert_eq!(std::fs::read(&payload).unwrap(), b"payload");

        assert_eq!(ctx.engine.queued_commands(), 0);
        let edit = rpc.handle(json!({"method": "torrent-set", "arguments": {
            "ids": [other.0], "labels": ["retained edit"]
        }}));
        tokio::pin!(edit);
        tokio::select! {
            result = &mut edit => panic!("label edit replied before the held save: {result:?}"),
            result = timeout(WATCHDOG, async {
                while ctx.engine.queued_commands() == 0 {
                    tokio::task::yield_now().await;
                }
            }) => result.expect("daemon must submit the label edit to the engine"),
        }

        let get = rpc.handle(json!({"method": "torrent-get", "arguments": {
            "ids": [other.0], "fields": ["id", "peer-limit"]
        }}));
        tokio::select! {
            result = &mut remove => panic!("remove replied while publication was held: {result}"),
            result = timeout(WATCHDOG, get) => assert_eq!(
                result.expect("actor-backed get during removal save"),
                json!({"result": "success", "arguments": {"torrents": [
                    {"id": other.0, "peer-limit": ctx.engine_settings.max_peers_per_torrent}
                ]}}),
            ),
        }
        release.send(Ok(())).unwrap();
        let (removed_reply, edited_reply) = timeout(WATCHDOG, async { tokio::join!(remove, edit) })
            .await
            .unwrap();
        assert_eq!(removed_reply, json!({"result": "success", "arguments": {}}));
        assert_eq!(edited_reply, json!({"result": "success", "arguments": {}}));

        timeout(WATCHDOG, ctx.engine.shutdown()).await.unwrap();
        let restored = Engine::start(EngineConfig {
            state_dir: daemon.state_dir(),
            settings: ctx.engine_settings.clone(),
        })
        .unwrap();
        let saved = restored.snapshot();
        assert!(!saved.torrents.contains_key(&removed));
        assert_eq!(saved.torrents[&other].row.labels, ["retained edit"]);
        assert_eq!(payload.exists(), !delete_files);
        timeout(WATCHDOG, restored.shutdown()).await.unwrap();
    }

    #[tokio::test]
    async fn keep_files_save_allows_actor_backed_rpc_reads() {
        assert_reads_during_removal(false).await;
    }

    #[tokio::test]
    async fn delete_files_save_allows_actor_backed_rpc_reads() {
        assert_reads_during_removal(true).await;
    }

    #[tokio::test]
    async fn add_queued_during_removal_save_allows_actor_backed_rpc_reads() {
        let daemon = TestDaemon::start_without_sockets();
        let ctx = daemon.context();
        let rpc = daemon.rpc();
        let [removed, other, ..] = three_paused_torrents(ctx.torrent_service()).await;
        let (entered, release) = ctx
            .engine
            .gate_removal_save(removed, RemovalSavePhase::Publish);
        let remove = rpc.handle(json!({"method": "torrent-remove", "arguments": {
            "ids": [removed.0]
        }}));
        tokio::pin!(remove);
        tokio::select! {
            result = &mut remove => panic!("remove replied before publication: {result}"),
            result = timeout(WATCHDOG, entered) => result.unwrap().unwrap(),
        }

        assert_eq!(ctx.engine.queued_commands(), 0);
        let add = rpc.handle(json!({"method": "torrent-add", "arguments": {
            "filename": format!("magnet:?xt=urn:btih:{:040x}", 4),
            "paused": true
        }}));
        tokio::pin!(add);
        tokio::select! {
            result = &mut add => panic!("add replied while the removal save was held: {result}"),
            result = timeout(WATCHDOG, async {
                while ctx.engine.queued_commands() == 0 {
                    tokio::task::yield_now().await;
                }
            }) => result.expect("daemon must submit the add to the engine"),
        }

        let get = rpc.handle(json!({"method": "torrent-get", "arguments": {
            "ids": [other.0], "fields": ["id", "peer-limit"]
        }}));
        assert_eq!(
            timeout(WATCHDOG, get)
                .await
                .expect("actor-backed get while the add waits for removal"),
            json!({"result": "success", "arguments": {"torrents": [
                {"id": other.0, "peer-limit": ctx.engine_settings.max_peers_per_torrent}
            ]}}),
        );

        release.send(Ok(())).unwrap();
        let (removed_reply, added_reply) = timeout(WATCHDOG, async { tokio::join!(remove, add) })
            .await
            .unwrap();
        assert_eq!(removed_reply["result"], "success", "{removed_reply}");
        assert_eq!(added_reply["result"], "success", "{added_reply}");
        daemon.stop().await;
    }

    #[tokio::test]
    async fn get_during_limit_save_keeps_the_previous_rate_and_flag_together() {
        let daemon = TestDaemon::start_without_sockets();
        let ctx = daemon.context();
        let service = ctx.torrent_service();
        let rpc = daemon.rpc();
        let [id, ..] = three_paused_torrents(service).await;
        let set = |rate, enabled| {
            rpc.handle(json!({"method": "torrent-set", "arguments": {
                "ids": [id.0], "downloadLimit": rate, "downloadLimited": enabled
            }}))
        };
        let get = || {
            rpc.handle(json!({"method": "torrent-get", "arguments": {
                "ids": [id.0], "fields": ["id", "downloadLimit", "downloadLimited"]
            }}))
        };
        let expected = |rate, enabled| {
            json!({"result": "success", "arguments": {"torrents": [
                {"id": id.0, "downloadLimit": rate, "downloadLimited": enabled}
            ]}})
        };
        assert_eq!(set(250, true).await["result"], "success");
        assert_eq!(get().await, expected(250, true));

        // The proposed settings save retains this paused torrent's empty labels.
        let (entered, release) = ctx.engine.gate_label_save(id, vec![]);
        let set = set(500, false);
        tokio::pin!(set);
        tokio::select! {
            result = &mut set => panic!("set replied before its settings save: {result}"),
            result = timeout(WATCHDOG, entered) => result.unwrap().unwrap(),
        }

        let during_save = get();
        tokio::pin!(during_save);
        tokio::select! {
            biased;
            result = &mut during_save => panic!("get replied before reaching the detail inbox: {result}"),
            () = ready(()) => {}
        }
        assert_eq!(service.detail_tx.capacity(), 0);
        timeout(WATCHDOG, async {
            while service.detail_tx.capacity() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("daemon must take the detail request before the save completes");

        // The ordered settings save delays the engine query until it has applied the
        // new cap. The daemon is already serving the get when the set reply arrives.
        release.send(Ok(())).unwrap();
        assert_eq!(
            timeout(WATCHDOG, during_save).await.unwrap(),
            expected(250, true)
        );
        let reply = timeout(WATCHDOG, set).await.unwrap();
        assert_eq!(reply["result"], "success", "{reply}");
        assert_eq!(
            timeout(WATCHDOG, get()).await.unwrap(),
            expected(500, false)
        );
        daemon.stop().await;
    }

    async fn assert_file_rows_during_removal(delete_files: bool, include_details: bool) {
        let daemon = TestDaemon::start_without_sockets();
        let ctx = daemon.context();
        let rpc = daemon.rpc();
        // Keep-files exercises the offline table. Delete-files holds a running actor.
        let removed = add_payload(&daemon, "removed.bin", !delete_files).await;
        let other = add_payload(&daemon, "other.bin", true).await;
        let fields = if include_details {
            vec!["id", "files", "fileStats", "peers", "pieces"]
        } else {
            vec!["id", "files", "fileStats"]
        };
        let get = || {
            rpc.handle(json!({"method": "torrent-get", "arguments": {
                "ids": [removed.0, other.0], "fields": fields
            }}))
        };
        let expected = get().await;
        assert_eq!(expected["result"], "success", "{expected}");
        let mut rows = expected["arguments"]["torrents"]
            .as_array()
            .unwrap()
            .clone();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1]["id"], other.0);
        assert_eq!(rows[1]["files"][0]["name"], "other.bin");
        assert_eq!(rows[1]["fileStats"][0]["wanted"], true);
        if include_details {
            assert_eq!(rows[1]["peers"], json!([]));
            assert_eq!(rows[1]["pieces"], "");
        }
        if delete_files || include_details {
            rows.remove(0);
        }

        let (entered, release) = ctx
            .engine
            .gate_removal_save(removed, RemovalSavePhase::Publish);
        let remove = rpc.handle(json!({"method": "torrent-remove", "arguments": {
            "ids": [removed.0], "delete-local-data": delete_files
        }}));
        tokio::pin!(remove);
        tokio::select! {
            result = &mut remove => panic!("remove replied before publication: {result}"),
            result = timeout(WATCHDOG, entered) => result.unwrap().unwrap(),
        }
        assert!(ctx.engine.snapshot().torrents.contains_key(&removed));
        let actual = timeout(WATCHDOG, get())
            .await
            .expect("file query during removal save");
        assert_eq!(
            actual,
            json!({"result": "success", "arguments": {"torrents": rows}})
        );
        release.send(Ok(())).unwrap();
        assert_eq!(
            timeout(WATCHDOG, remove).await.unwrap()["result"],
            "success"
        );
        daemon.stop().await;
    }

    #[tokio::test]
    async fn keep_files_save_keeps_both_file_rows_readable() {
        assert_file_rows_during_removal(false, false).await;
    }

    #[tokio::test]
    async fn delete_files_save_omits_only_the_busy_file_row() {
        assert_file_rows_during_removal(true, false).await;
    }

    #[tokio::test]
    async fn removal_save_keeps_other_peer_and_piece_rows_readable() {
        assert_file_rows_during_removal(false, true).await;
        assert_file_rows_during_removal(true, true).await;
    }

    #[tokio::test]
    async fn queued_detail_get_runs_between_set_steps() {
        let daemon = TestDaemon::start_without_sockets();
        let ctx = Arc::clone(daemon.context());
        let service = ctx.torrent_service();
        let [first, second, third] = three_paused_torrents(service).await;
        let label = "three steps";
        let (second_entered, release_second) =
            ctx.engine.gate_label_save(second, vec![label.into()]);
        let set = service.set(args(
            json!({"ids": [first.0, second.0, third.0], "labels": [label]}),
        ));
        tokio::pin!(set);
        tokio::select! {
            result = &mut set => panic!("set replied before its second save: {result:?}"),
            result = timeout(WATCHDOG, second_entered) => result.unwrap().unwrap(),
        }

        let (third_entered, release_third) = ctx.engine.gate_label_save(third, vec![label.into()]);
        let (reply, mut get) = oneshot::channel();
        service
            .detail_tx
            .try_send(Get {
                selector: ids::Ids::List(vec![ids::IdRef::Id(third)]),
                projection: fields::Projection::parse(&args(json!({
                    "fields": ["id", "labels", "peer-limit"]
                })))
                .unwrap(),
                reply,
            })
            .unwrap();
        release_second.send(Ok(())).unwrap();
        timeout(WATCHDOG, third_entered).await.unwrap().unwrap();
        assert_eq!(
            get.try_recv()
                .expect("queued detail get should finish before the third save")
                .unwrap(),
            json!({"torrents": [{"id": third.0, "labels": [], "peer-limit": ctx.engine_settings.max_peers_per_torrent}]}),
        );
        // Dropping the release handle also unblocks the actual save.
        drop(release_third);
        assert_eq!(timeout(WATCHDOG, set).await.unwrap().unwrap(), json!({}));
        daemon.stop().await;
    }

    #[tokio::test]
    async fn queued_add_keeps_snapshot_get_and_resolution_responsive_between_set_steps() {
        let daemon = TestDaemon::start_without_sockets();
        let rpc = daemon.rpc();
        let ctx = Arc::clone(daemon.context());
        let service = ctx.torrent_service();
        let [first, second, third] = three_paused_torrents(service).await;
        let label = "bulk edit";
        let (first_entered, release_first) = ctx.engine.gate_label_save(first, vec![label.into()]);
        let set = service.set(args(json!({"ids": [first.0, second.0], "labels": [label]})));
        tokio::pin!(set);
        tokio::select! {
            result = &mut set => panic!("set replied before its first save: {result:?}"),
            result = timeout(WATCHDOG, first_entered) => result.unwrap().unwrap(),
        }

        // Preparation may overlap later edits; hold it independently of the
        // ordered commit gates so the bulk edit must be able to finish.
        let added = TorrentId(third.0 + 1);
        let (add_entered, release_add) = ctx.engine.gate_add_preparation();
        let add = rpc.handle(json!({"method": "torrent-add", "arguments": {
            "filename": format!("magnet:?xt=urn:btih:{:040x}", 4),
            "paused": true
        }}));
        tokio::pin!(add);
        // The add resolves its destination paths before its edit is queued
        // behind the active bulk edit.
        tokio::select! {
            result = &mut add => panic!("add replied while the first save was held: {result}"),
            result = timeout(WATCHDOG, async {
                while service.tx.capacity() != 0 {
                    tokio::task::yield_now().await;
                }
            }) => result.expect("add must be queued before release"),
        }
        release_first.send(Ok(())).unwrap();
        timeout(WATCHDOG, add_entered)
            .await
            .expect("queued add must reach preparation")
            .unwrap();
        assert_eq!(
            timeout(WATCHDOG, set)
                .await
                .expect("bulk edit must finish while add preparation is held")
                .unwrap(),
            json!({})
        );

        let hash = format!("{:040x}", 1);
        let get = rpc.handle(json!({"method": "torrent-get", "arguments": {
            "ids": [hash, second.0], "fields": ["id", "labels"]
        }}));
        assert_eq!(
            timeout(WATCHDOG, get)
                .await
                .expect("snapshot get during add preparation"),
            json!({"result": "success", "arguments": {"torrents": [
                {"id": first.0, "labels": [label]}, {"id": second.0, "labels": [label]}
            ]}}),
        );
        let selector = ids::parse(&json!({"ids": hash})).unwrap();
        assert_eq!(
            timeout(WATCHDOG, service.resolve(selector))
                .await
                .expect("ID resolution during add preparation")
                .unwrap(),
            vec![first],
        );

        tokio::select! {
            biased;
            result = &mut add => panic!("add replied while preparation was held: {result}"),
            () = ready(()) => {}
        }
        assert!(!ctx.engine.snapshot().torrents.contains_key(&added));
        release_add.send(Ok(())).unwrap();
        let reply = timeout(WATCHDOG, add).await.unwrap();
        assert_eq!(reply["result"], "success", "{reply}");
        assert_eq!(reply["arguments"]["torrent-added"]["id"], added.0);
        daemon.stop().await;
    }

    #[tokio::test]
    async fn failed_set_keeps_its_prefix_and_releases_admission() {
        let daemon = TestDaemon::start_without_sockets();
        let ctx = Arc::clone(daemon.context());
        let service = ctx.torrent_service();
        let [first, second, third] = three_paused_torrents(service).await;
        let label = "partial success";
        let (entered, release) = ctx.engine.gate_label_save(second, vec![label.into()]);
        let set = service.set(args(
            json!({"ids": [first.0, second.0, third.0], "labels": [label]}),
        ));
        tokio::pin!(set);
        tokio::select! {
            result = &mut set => panic!("set replied before its second save: {result:?}"),
            result = timeout(WATCHDOG, entered) => result.unwrap().unwrap(),
        }
        // A second set is still waiting for admission, leaving the ordinary mailbox free.
        let next = service.set(args(json!({"ids": [third.0], "labels": ["next set"]})));
        tokio::pin!(next);
        tokio::select! {
            biased;
            result = &mut next => panic!("second set replied early: {result:?}"),
            () = ready(()) => {}
        }
        assert_eq!(service.tx.capacity(), 1);
        release
            .send(Err(std::io::Error::other("injected library save error")))
            .unwrap();
        assert_eq!(
            timeout(WATCHDOG, set).await.unwrap().unwrap_err(),
            "cannot save the torrent list: injected library save error"
        );
        let snapshot = ctx.engine.snapshot();
        assert_eq!(snapshot.torrents[&first].row.labels, [label]);
        assert!(snapshot.torrents[&second].row.labels.is_empty());
        assert!(snapshot.torrents[&third].row.labels.is_empty());
        assert_eq!(timeout(WATCHDOG, next).await.unwrap().unwrap(), json!({}));
        assert_eq!(
            ctx.engine.snapshot().torrents[&third].row.labels,
            ["next set"]
        );
        daemon.stop().await;
    }

    #[tokio::test]
    async fn dropped_set_caller_leaves_the_job_and_its_permit_active() {
        let daemon = TestDaemon::start_without_sockets();
        let ctx = Arc::clone(daemon.context());
        let service = ctx.torrent_service();
        let [first, second, third] = three_paused_torrents(service).await;
        let label = "detached set";
        let (entered, release) = ctx.engine.gate_label_save(second, vec![label.into()]);
        {
            let set = service.set(args(
                json!({"ids": [first.0, second.0, third.0], "labels": [label]}),
            ));
            tokio::pin!(set);
            tokio::select! {
                result = &mut set => panic!("set replied before its second save: {result:?}"),
                result = timeout(WATCHDOG, entered) => result.unwrap().unwrap(),
            }
        }
        let next = service.set(args(json!({"ids": [], "labels": ["next set"]})));
        tokio::pin!(next);
        tokio::select! {
            biased;
            result = &mut next => panic!("next set replied while the save was held: {result:?}"),
            () = ready(()) => {}
        }
        assert_eq!(service.tx.capacity(), 1);
        release.send(Ok(())).unwrap();
        timeout(WATCHDOG, next).await.unwrap().unwrap();
        assert_eq!(ctx.engine.snapshot().torrents[&third].row.labels, [label]);
        daemon.stop().await;
    }

    fn snapshot() -> Snapshot {
        let mut row = TorrentRow::new(
            ID,
            "seed".into(),
            PathBuf::from("/data"),
            TorrentState::Seeding,
        );
        row.pieces_total = 1;
        let mut snapshot = Snapshot::default();
        snapshot.torrents.insert(ID, TorrentSnapshot::new(row));
        snapshot
    }

    fn unexpected_count(id: TorrentId) -> Ready<Result<Option<usize>, CommandError>> {
        panic!("unexpected file count lookup for {id:?}");
    }

    fn no_reads(requests: &mut mpsc::Receiver<Read>) -> ReadInbox<'_, impl Fn() -> Arc<Snapshot>> {
        ReadInbox {
            requests,
            snapshot: || panic!("unexpected snapshot request"),
        }
    }

    #[tokio::test]
    async fn cold_cache_refresh_keeps_snapshot_get_and_resolution_responsive() {
        let mut state = State::default();
        let snapshot = Arc::new(snapshot());
        let (read_tx, mut requests) = mpsc::channel(1);
        let mut inbox = ReadInbox {
            requests: &mut requests,
            snapshot: || Arc::clone(&snapshot),
        };
        let (entered, waiting) = oneshot::channel();
        let (release, proceed) = oneshot::channel();
        let mut file_count_gate = Some((entered, proceed));
        let refresh = state.refresh_cache(&snapshot, false, &mut inbox, |id| {
            assert_eq!(id, ID);
            let (entered, proceed) = file_count_gate.take().expect("one cold file count lookup");
            async move {
                entered.send(()).unwrap();
                proceed.await.unwrap();
                Ok(Some(1))
            }
        });
        let read = async {
            timeout(WATCHDOG, waiting)
                .await
                .expect("cache refresh must reach the file count lookup")
                .unwrap();
            let selector = ids::Ids::List(vec![ids::IdRef::Id(ID)]);
            let get = Service::call(&read_tx, |reply| {
                Read::Get(Get {
                    selector: selector.clone(),
                    projection: fields::Projection::parse(&args(json!({"fields": ["id", "name"]})))
                        .unwrap(),
                    reply,
                })
            });
            assert_eq!(
                timeout(WATCHDOG, get)
                    .await
                    .expect("snapshot get during a file count lookup")
                    .unwrap()
                    .unwrap(),
                json!({"torrents": [{"id": ID.0, "name": "seed"}]}),
            );
            let resolve = Service::call(&read_tx, |reply| Read::Resolve(selector, reply));
            assert_eq!(
                timeout(WATCHDOG, resolve)
                    .await
                    .expect("ID resolution during a file count lookup")
                    .unwrap(),
                [ID],
            );
            release.send(()).unwrap();
        };
        tokio::join!(refresh, read);
        assert_eq!(state.cache.get(ID).unwrap().file_count(), 1);
        assert!(state.cache.is_warm_for(snapshot.version));
    }

    #[tokio::test]
    async fn cold_row_lookup_keeps_partial_bulk_snapshot_and_hash_resolution_readable() {
        let second = TorrentId(2);
        let cold = TorrentId(3);
        let label = "bulk-edit";
        // The RPC integration test holds the second real commit. Here, hold the
        // unrelated cold row's lookup directly: no add/commit scheduling assumption
        // can accidentally warm the cache before this regression is exercised.
        let mut snapshot = snapshot();
        snapshot.torrents.get_mut(&ID).unwrap().row.labels = vec![label.into()];
        for id in [second, cold] {
            let mut row = TorrentRow::new(
                id,
                format!("torrent-{}", id.0),
                PathBuf::from("/data"),
                TorrentState::Paused,
            );
            row.pieces_total = 1;
            snapshot.torrents.insert(id, TorrentSnapshot::new(row));
        }
        for (&id, torrent) in &mut snapshot.torrents {
            torrent.row.info_hash = format!("{:040x}", id.0);
        }
        let snapshot = Arc::new(snapshot);
        let mut state = State::default();
        for id in [ID, second] {
            state.cache.insert(id, Some(1));
        }
        assert!(state.cache.get(cold).is_none());
        let (read_tx, mut requests) = mpsc::channel(1);
        let mut inbox = ReadInbox {
            requests: &mut requests,
            snapshot: || Arc::clone(&snapshot),
        };
        let (entered, waiting) = oneshot::channel();
        let (release, proceed) = oneshot::channel();
        let mut gate = Some((entered, proceed));
        let refresh = state.sample(&snapshot, Instant::now(), false, &mut inbox, |id| {
            assert_eq!(id, cold, "only the uncached row may request a file count");
            let (entered, proceed) = gate.take().expect("one cold lookup");
            async move {
                entered.send(()).unwrap();
                proceed.await.unwrap();
                Ok(Some(1))
            }
        });
        let read = async {
            timeout(WATCHDOG, waiting).await.unwrap().unwrap();
            for (id, labels, format) in [
                (ID, json!([label]), "objects"),
                (second, json!([]), "table"),
                (cold, json!([]), "objects"),
            ] {
                let selector = ids::Ids::List(vec![ids::IdRef::Hash(format!("{:040x}", id.0))]);
                let get = Service::call(&read_tx, |reply| {
                    Read::Get(Get {
                        selector: selector.clone(),
                        projection: fields::Projection::parse(&args(json!({
                            "fields": ["id", "labels"], "format": format
                        })))
                        .unwrap(),
                        reply,
                    })
                });
                let expected = if format == "table" {
                    json!({"torrents": [["id", "labels"], [id.0, labels]]})
                } else {
                    json!({"torrents": [{"id": id.0, "labels": labels}]})
                };
                assert_eq!(
                    timeout(WATCHDOG, get).await.unwrap().unwrap().unwrap(),
                    expected
                );
                let resolved = Service::call(&read_tx, |reply| Read::Resolve(selector, reply));
                assert_eq!(timeout(WATCHDOG, resolved).await.unwrap().unwrap(), [id]);
            }
            release.send(()).unwrap();
        };
        tokio::join!(refresh, read);
        assert_eq!(state.cache.get(cold).unwrap().file_count(), 1);
        assert!(state.cache.is_warm_for(snapshot.version));
    }

    #[tokio::test]
    async fn recently_active_get_reports_removed_ids_until_the_window_expires() {
        let mut state = State::default();
        let (_, mut requests) = mpsc::channel(1);
        let mut inbox = no_reads(&mut requests);
        let now = Instant::now();
        let snapshot = Arc::new(snapshot());
        state
            .sample(&snapshot, now, false, &mut inbox, |_| ready(Ok(Some(1))))
            .await;

        let empty = Arc::new(Snapshot {
            version: snapshot.version + 1,
            ..Snapshot::default()
        });
        let removed_at = now + Duration::from_secs(3);
        state.read.activity.record_removal(ID, removed_at);
        for (elapsed, removed) in [(0, json!([ID.0])), (59, json!([ID.0])), (60, json!([]))] {
            state
                .sample(
                    &empty,
                    removed_at + Duration::from_secs(elapsed),
                    true,
                    &mut inbox,
                    unexpected_count,
                )
                .await;
            for (args, expected) in [
                (
                    json!({"ids": "recently-active", "fields": ["id"]}),
                    json!({"torrents": [], "removed": removed}),
                ),
                (
                    json!({"ids": "recently-active", "fields": ["id"], "format": "table"}),
                    json!({"torrents": [["id"]], "removed": removed}),
                ),
                (json!({"fields": ["id"]}), json!({"torrents": []})),
            ] {
                let args = args.as_object().expect("arguments");
                let selector = ids::parse_args(args).expect("selector");
                let projection = fields::Projection::parse(args).expect("fields");
                assert_eq!(
                    state
                        .read
                        .render_get(&projection, &selector, std::iter::empty()),
                    expected
                );
            }
        }
    }

    #[tokio::test]
    async fn idle_ticks_skip_a_warmed_cache_until_the_version_changes() {
        let mut state = State::default();
        let (_, mut requests) = mpsc::channel(1);
        let mut inbox = no_reads(&mut requests);
        let mut snapshot = Arc::new(snapshot());
        let now = Instant::now();
        let at = |secs| now + Duration::from_secs(secs);
        state
            .sample(&snapshot, now, false, &mut inbox, |_| ready(Ok(Some(1))))
            .await;
        assert_eq!(state.cache.refresh_count, 1);
        assert_eq!(state.cache.get(ID).expect("cached detail").file_count(), 1);

        for secs in 1..=3 {
            state
                .sample(&snapshot, at(secs), false, &mut inbox, unexpected_count)
                .await;
        }
        assert_eq!(state.cache.refresh_count, 1);

        Arc::make_mut(&mut snapshot).version += 1;
        state
            .sample(&snapshot, at(4), false, &mut inbox, unexpected_count)
            .await;
        assert_eq!(state.cache.refresh_count, 2);
        state
            .sample(&snapshot, at(5), false, &mut inbox, unexpected_count)
            .await;
        assert_eq!(state.cache.refresh_count, 2);
    }

    #[tokio::test]
    async fn requests_always_refresh_a_warmed_cache() {
        let mut state = State::default();
        let (_, mut requests) = mpsc::channel(1);
        let mut inbox = no_reads(&mut requests);
        let snapshot = Arc::new(snapshot());
        let now = Instant::now();
        state
            .sample(&snapshot, now, true, &mut inbox, |_| ready(Ok(Some(1))))
            .await;

        for expected in 2..=3 {
            state
                .sample(&snapshot, now, true, &mut inbox, unexpected_count)
                .await;
            assert_eq!(state.cache.refresh_count, expected);
        }
        state
            .sample(&snapshot, now, false, &mut inbox, unexpected_count)
            .await;
        assert_eq!(state.cache.refresh_count, 3);
    }

    #[tokio::test]
    async fn idle_ticks_retry_missing_file_count_at_the_same_version() {
        let mut state = State::default();
        let (_, mut requests) = mpsc::channel(1);
        let mut inbox = no_reads(&mut requests);
        let snapshot = Arc::new(snapshot());
        let now = Instant::now();
        let at = |secs| now + Duration::from_secs(secs);
        state
            .sample(&snapshot, now, false, &mut inbox, |_| {
                ready(Err(CommandError {
                    code: CommandErrorCode::InvalidState,
                    message: "file count is unavailable".into(),
                    existing_id: None,
                }))
            })
            .await;
        assert!(state.cache.get(ID).is_none());

        state
            .sample(&snapshot, at(1), false, &mut inbox, |id| {
                assert_eq!(id, ID);
                ready(Ok(Some(1)))
            })
            .await;
        assert_eq!(state.cache.get(ID).expect("retried detail").file_count(), 1);

        state
            .sample(&snapshot, at(2), false, &mut inbox, unexpected_count)
            .await;
        assert_eq!(state.cache.refresh_count, 2);
    }

    #[tokio::test]
    async fn idle_ticks_retry_missing_magnet_file_count_at_the_same_version() {
        let mut state = State::default();
        let (_, mut requests) = mpsc::channel(1);
        let mut inbox = no_reads(&mut requests);
        let mut snapshot = snapshot();
        let row = &mut snapshot.torrents.get_mut(&ID).expect("row").row;
        row.state = TorrentState::FetchingMetadata;
        row.pieces_total = 0;
        let mut snapshot = Arc::new(snapshot);
        let now = Instant::now();
        let at = |secs| now + Duration::from_secs(secs);
        state
            .sample(&snapshot, now, false, &mut inbox, |_| ready(Ok(None)))
            .await;
        state
            .sample(&snapshot, at(1), false, &mut inbox, unexpected_count)
            .await;
        assert_eq!(state.cache.refresh_count, 2);
        assert_eq!(state.cache.get(ID).expect("magnet detail").file_count(), 0);

        let changed = Arc::make_mut(&mut snapshot);
        changed.version += 1;
        changed.torrents.get_mut(&ID).expect("row").row.pieces_total = 1;
        state
            .sample(&snapshot, at(2), false, &mut inbox, |_| ready(Ok(None)))
            .await;
        state
            .sample(&snapshot, at(3), false, &mut inbox, |id| {
                assert_eq!(id, ID);
                ready(Ok(Some(1)))
            })
            .await;
        assert_eq!(state.cache.get(ID).expect("magnet detail").file_count(), 1);

        state
            .sample(&snapshot, at(4), false, &mut inbox, unexpected_count)
            .await;
        assert_eq!(state.cache.refresh_count, 4);
    }

    #[tokio::test]
    async fn recently_active_ages_from_timer_observations_and_counts_minute_rollover() {
        let mut state = State::default();
        let (_, mut requests) = mpsc::channel(1);
        let mut inbox = no_reads(&mut requests);
        let mut snapshot = Arc::new(snapshot());
        let start = Instant::now();
        let at = |secs| start + Duration::from_secs(secs);
        state
            .sample(&snapshot, start, false, &mut inbox, |_| ready(Ok(Some(1))))
            .await;

        for (rollover, observed_at) in [(false, 0), (true, 61)] {
            if rollover {
                let changed = Arc::make_mut(&mut snapshot);
                changed.version += 1;
                changed.torrents.get_mut(&ID).expect("row").row.seeding_secs = 60;
                state
                    .sample(
                        &snapshot,
                        at(observed_at),
                        false,
                        &mut inbox,
                        unexpected_count,
                    )
                    .await;
            }

            // A status-only version immediately before expiry leaves the timestamp alone.
            Arc::make_mut(&mut snapshot).version += 1;
            state
                .sample(
                    &snapshot,
                    at(observed_at + 58),
                    false,
                    &mut inbox,
                    unexpected_count,
                )
                .await;
            for (secs, expected) in [(59, vec![ID]), (60, vec![])] {
                let now = at(observed_at + secs);
                state
                    .sample(&snapshot, now, true, &mut inbox, unexpected_count)
                    .await;
                let index = ids::HashIndex::rebuild(&snapshot, &mut state.read.pending);
                assert_eq!(
                    ids::resolve(
                        &ids::Ids::RecentlyActive,
                        &snapshot,
                        &index,
                        &state.read.pending,
                        &state.read.activity,
                        now
                    ),
                    expected,
                );
            }
        }
    }
}
