//! Single owner for the daemon's torrent cache, hash visibility and row activity.

use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use nt_api::TorrentId;
use nt_api::command::{Command, CommandError, CommandErrorCode, CommandOutcome};
use nt_api::snapshot::{SeedingGoalsSource, Snapshot, TorrentRow, TorrentState};
use nt_engine::Engine;
use serde_json::{Map, Value, json};
use tokio::sync::{Semaphore, mpsc, oneshot};

use super::super::{Context, fields, files, ids};
use super::{
    Identity, Reply, Set, add_command, add_download_dir, identity_reply, seeding, trackers,
};
use crate::cache::Cache;

type Args = Map<String, Value>;
const STOPPED: &str = "torrent RPC service has stopped";
const MAX_IN_FLIGHT_REMOVALS: usize = 16;

async fn file_count(engine: &Engine, id: TorrentId) -> Result<Option<usize>, CommandError> {
    engine
        .file_table(id, Default::default())
        .await
        .map(|table| table.count)
}

enum Work {
    Ready(oneshot::Sender<()>),
    Add(Args, oneshot::Sender<Reply>),
    Get(Args, oneshot::Sender<Reply>),
    Set(Args, oneshot::Sender<Reply>),
    Resolve(ids::Ids, oneshot::Sender<Vec<TorrentId>>),
    Removed(TorrentId, Instant, oneshot::Sender<()>),
}

#[derive(Clone, Debug)]
pub(in crate::rpc) struct Service {
    tx: mpsc::Sender<Work>,
    removal_slots: Arc<Semaphore>,
}

impl Service {
    pub fn start(ctx: Weak<Context>) -> Self {
        // One waiting request, bounded by the HTTP body limit. Further requests wait
        // on their existing HTTP connection and cannot build up an internal backlog.
        let (tx, rx) = mpsc::channel(1);
        tokio::spawn(State::default().run(ctx, rx));
        Self {
            tx,
            removal_slots: Arc::new(Semaphore::new(MAX_IN_FLIGHT_REMOVALS)),
        }
    }

    async fn call<T>(&self, make: impl FnOnce(oneshot::Sender<T>) -> Work) -> Result<T, String> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(make(tx))
            .await
            .map_err(|_| STOPPED.to_owned())?;
        rx.await.map_err(|_| STOPPED.to_owned())
    }

    pub async fn ready(&self) {
        let _ = self.call(Work::Ready).await;
    }

    pub async fn add(&self, args: Args) -> Reply {
        self.call(|reply| Work::Add(args, reply)).await?
    }

    pub async fn get(&self, args: Args) -> Reply {
        self.call(|reply| Work::Get(args, reply)).await?
    }

    pub async fn set(&self, args: Args) -> Reply {
        self.call(|reply| Work::Set(args, reply)).await?
    }

    pub async fn resolve(&self, ids: ids::Ids) -> Result<Vec<TorrentId>, String> {
        self.call(|reply| Work::Resolve(ids, reply)).await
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
            service
                .call(|reply| Work::Removed(id, removed_at, reply))
                .await
        })
        .await
        .map_err(|_| STOPPED.to_owned())?
    }
}

#[derive(Default)]
struct State {
    cache: Cache,
    tracker_ids: trackers::TrackerIds,
    pending: HashMap<TorrentId, Identity>,
    activity: ids::Activity,
}

impl State {
    async fn run(mut self, ctx: Weak<Context>, mut rx: mpsc::Receiver<Work>) {
        let period = Duration::from_secs(1);
        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            let work = tokio::select! {
                work = rx.recv() => match work {
                    Some(work) => Some(work),
                    None => break,
                },
                _ = tick.tick() => None,
            };
            let Some(ctx) = ctx.upgrade() else { break };
            let snapshot = ctx.engine.snapshot();
            let now = Instant::now();
            if !matches!(work, Some(Work::Removed(..))) {
                self.sample(&snapshot, now, work.is_some(), |id| {
                    file_count(&ctx.engine, id)
                })
                .await;
            }
            let Some(work) = work else { continue };
            let index = ids::HashIndex::rebuild(&snapshot, &mut self.pending);
            let resolve = |ids: &ids::Ids| {
                ids::resolve(ids, &snapshot, &index, &self.pending, &self.activity, now)
            };
            match work {
                Work::Ready(reply) => {
                    let _ = reply.send(());
                }
                Work::Add(args, reply) => {
                    let _ = reply.send(self.add(&ctx, &args).await);
                }
                Work::Get(args, reply) => {
                    let result = match ids::parse_args(&args) {
                        Ok(ids) => self.get(&ctx, &args, &snapshot, &ids, resolve(&ids)).await,
                        Err(err) => Err(err),
                    };
                    let _ = reply.send(result);
                }
                Work::Set(args, reply) => {
                    let result = match ids::parse_args(&args) {
                        Ok(ids) => self.set(&ctx, &args, resolve(&ids)).await,
                        Err(err) => Err(err),
                    };
                    let _ = reply.send(result);
                }
                Work::Resolve(ids, reply) => {
                    let _ = reply.send(resolve(&ids));
                }
                Work::Removed(id, removed_at, reply) => {
                    self.activity.record_removal(id, removed_at);
                    self.cache.remove(id);
                    self.pending.remove(&id);
                    let _ = reply.send(());
                }
            }
        }
    }

    async fn sample<F: Future<Output = Result<Option<usize>, CommandError>>>(
        &mut self,
        snapshot: &Arc<Snapshot>,
        now: Instant,
        request: bool,
        file_count: impl FnMut(TorrentId) -> F,
    ) {
        self.activity.observe(snapshot, now);
        if request || !self.cache.is_warm_for(snapshot.version) {
            self.tracker_ids.retain(snapshot);
            self.cache
                .refresh(snapshot, |id| self.pending.contains_key(&id), file_count)
                .await;
        }
    }

    async fn add(&mut self, ctx: &Context, args: &Args) -> Reply {
        let dir = add_download_dir(args, ctx.download_dir())?;
        let save_path = ctx.checked_save_path(dir, "download-dir").await?;
        let command = add_command(args, save_path.path)?;
        let id = match ctx
            .engine
            .command_with_save_scope(command, save_path.scope)
            .await
        {
            Ok(CommandOutcome::Added { id }) => id,
            Ok(_) => return Err("engine did not return an added torrent".into()),
            Err(e) if e.code == CommandErrorCode::Duplicate => {
                let snapshot = ctx.engine.snapshot();
                let identity = e
                    .existing_id
                    .and_then(|id| snapshot.torrents.get(&id))
                    .map(|torrent| Identity::from_row(&torrent.row))
                    .ok_or(e.message)?;
                return Ok(json!({"torrent-duplicate": identity_reply(&identity)}));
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
        self.pending.insert(id, identity);
        let count = if detail.has_metadata {
            file_count(&ctx.engine, id).await.ok().flatten()
        } else {
            None
        };
        self.cache.insert(id, count);
        Ok(reply)
    }

    async fn set(&mut self, ctx: &Context, args: &Args, ids: Vec<TorrentId>) -> Reply {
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
        let live = ctx.live();
        for id in ids {
            update
                .apply(&ctx.engine, id, self.cache.get_mut(id), &live)
                .await?;
            trackers::apply(&ctx.engine, id, args, &mut self.tracker_ids).await?;
        }
        Ok(json!({}))
    }

    async fn get(
        &mut self,
        ctx: &Context,
        args: &Args,
        snapshot: &Snapshot,
        selector: &ids::Ids,
        ids: Vec<TorrentId>,
    ) -> Reply {
        let projection = fields::Projection::parse(args)?;
        let session_goals =
            seeding::view(ctx.live().seeding_goals(), SeedingGoalsSource::Inherited);
        let needs_tracker_list = projection.includes(&["trackerList"]);
        let needs_tracker_ids = projection.includes(&["trackers"]);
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
            let row = &torrent.row;
            let mut values = fields::Values::new(self.cache.get(id), goals, limits);
            values.peer_limit = peer_limit;
            if (needs_tracker_list || needs_tracker_ids)
                && let Some(detail) = ctx.engine.detail_summary(id).await
            {
                if needs_tracker_list {
                    values.tracker_list = trackers::format_list(&detail.trackers);
                }
                if needs_tracker_ids {
                    values.trackers =
                        self.tracker_ids
                            .rows(id, detail.tracker_revision, &detail.trackers);
                }
            }
            if needs_files {
                let table = match ctx
                    .engine
                    .file_table(id, file_budget.projection(needs_names, needs_completed))
                    .await
                {
                    Ok(table) => table,
                    Err(error) if error.code == CommandErrorCode::NotFound => continue,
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
        Ok(self.render_get(&projection, selector, rows.into_iter()))
    }

    fn render_get<'a>(
        &self,
        projection: &fields::Projection<'_>,
        selector: &ids::Ids,
        rows: impl Iterator<Item = (&'a TorrentRow, fields::Values)>,
    ) -> Value {
        let mut reply = projection.render(rows);
        if let (ids::Ids::RecentlyActive, Value::Object(arguments)) = (selector, &mut reply) {
            let removed = self.activity.removed_ids().map(Value::from).collect();
            arguments.insert("removed".into(), Value::Array(removed));
        }
        reply
    }
}

#[cfg(test)]
mod tests {
    use std::future::{Ready, ready};
    use std::path::PathBuf;

    use super::*;
    use nt_api::snapshot::{TorrentSnapshot, TorrentState};

    const ID: TorrentId = TorrentId(1);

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

    #[tokio::test]
    async fn recently_active_get_reports_removed_ids_until_the_window_expires() {
        let mut state = State::default();
        let now = Instant::now();
        let snapshot = Arc::new(snapshot());
        state
            .sample(&snapshot, now, false, |_| ready(Ok(Some(1))))
            .await;

        let empty = Arc::new(Snapshot {
            version: snapshot.version + 1,
            ..Snapshot::default()
        });
        let removed_at = now + Duration::from_secs(3);
        state.activity.record_removal(ID, removed_at);
        for (elapsed, removed) in [(0, json!([ID.0])), (59, json!([ID.0])), (60, json!([]))] {
            state
                .sample(
                    &empty,
                    removed_at + Duration::from_secs(elapsed),
                    true,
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
                    state.render_get(&projection, &selector, std::iter::empty()),
                    expected
                );
            }
        }
    }

    #[tokio::test]
    async fn idle_ticks_skip_a_warmed_cache_until_the_version_changes() {
        let mut state = State::default();
        let mut snapshot = Arc::new(snapshot());
        let now = Instant::now();
        let at = |secs| now + Duration::from_secs(secs);
        state
            .sample(&snapshot, now, false, |_| ready(Ok(Some(1))))
            .await;
        assert_eq!(state.cache.refresh_count, 1);
        assert_eq!(state.cache.get(ID).expect("cached detail").file_count(), 1);

        for secs in 1..=3 {
            state
                .sample(&snapshot, at(secs), false, unexpected_count)
                .await;
        }
        assert_eq!(state.cache.refresh_count, 1);

        Arc::make_mut(&mut snapshot).version += 1;
        state
            .sample(&snapshot, at(4), false, unexpected_count)
            .await;
        assert_eq!(state.cache.refresh_count, 2);
        state
            .sample(&snapshot, at(5), false, unexpected_count)
            .await;
        assert_eq!(state.cache.refresh_count, 2);
    }

    #[tokio::test]
    async fn requests_always_refresh_a_warmed_cache() {
        let mut state = State::default();
        let snapshot = Arc::new(snapshot());
        let now = Instant::now();
        state
            .sample(&snapshot, now, true, |_| ready(Ok(Some(1))))
            .await;

        for expected in 2..=3 {
            state.sample(&snapshot, now, true, unexpected_count).await;
            assert_eq!(state.cache.refresh_count, expected);
        }
        state.sample(&snapshot, now, false, unexpected_count).await;
        assert_eq!(state.cache.refresh_count, 3);
    }

    #[tokio::test]
    async fn idle_ticks_retry_missing_file_count_at_the_same_version() {
        let mut state = State::default();
        let snapshot = Arc::new(snapshot());
        let now = Instant::now();
        let at = |secs| now + Duration::from_secs(secs);
        state
            .sample(&snapshot, now, false, |_| {
                ready(Err(CommandError {
                    code: CommandErrorCode::InvalidState,
                    message: "file count is unavailable".into(),
                    existing_id: None,
                }))
            })
            .await;
        assert!(state.cache.get(ID).is_none());

        state
            .sample(&snapshot, at(1), false, |id| {
                assert_eq!(id, ID);
                ready(Ok(Some(1)))
            })
            .await;
        assert_eq!(state.cache.get(ID).expect("retried detail").file_count(), 1);

        state
            .sample(&snapshot, at(2), false, unexpected_count)
            .await;
        assert_eq!(state.cache.refresh_count, 2);
    }

    #[tokio::test]
    async fn idle_ticks_retry_missing_magnet_file_count_at_the_same_version() {
        let mut state = State::default();
        let mut snapshot = snapshot();
        let row = &mut snapshot.torrents.get_mut(&ID).expect("row").row;
        row.state = TorrentState::FetchingMetadata;
        row.pieces_total = 0;
        let mut snapshot = Arc::new(snapshot);
        let now = Instant::now();
        let at = |secs| now + Duration::from_secs(secs);
        state
            .sample(&snapshot, now, false, |_| ready(Ok(None)))
            .await;
        state
            .sample(&snapshot, at(1), false, unexpected_count)
            .await;
        assert_eq!(state.cache.refresh_count, 2);
        assert_eq!(state.cache.get(ID).expect("magnet detail").file_count(), 0);

        let changed = Arc::make_mut(&mut snapshot);
        changed.version += 1;
        changed.torrents.get_mut(&ID).expect("row").row.pieces_total = 1;
        state
            .sample(&snapshot, at(2), false, |_| ready(Ok(None)))
            .await;
        state
            .sample(&snapshot, at(3), false, |id| {
                assert_eq!(id, ID);
                ready(Ok(Some(1)))
            })
            .await;
        assert_eq!(state.cache.get(ID).expect("magnet detail").file_count(), 1);

        state
            .sample(&snapshot, at(4), false, unexpected_count)
            .await;
        assert_eq!(state.cache.refresh_count, 4);
    }

    #[tokio::test]
    async fn recently_active_ages_from_timer_observations_and_counts_minute_rollover() {
        let mut state = State::default();
        let mut snapshot = Arc::new(snapshot());
        let start = Instant::now();
        let at = |secs| start + Duration::from_secs(secs);
        state
            .sample(&snapshot, start, false, |_| ready(Ok(Some(1))))
            .await;

        for (rollover, observed_at) in [(false, 0), (true, 61)] {
            if rollover {
                let changed = Arc::make_mut(&mut snapshot);
                changed.version += 1;
                changed.torrents.get_mut(&ID).expect("row").row.seeding_secs = 60;
                state
                    .sample(&snapshot, at(observed_at), false, unexpected_count)
                    .await;
            }

            // A status-only version immediately before expiry leaves the timestamp alone.
            Arc::make_mut(&mut snapshot).version += 1;
            state
                .sample(&snapshot, at(observed_at + 58), false, unexpected_count)
                .await;
            for (secs, expected) in [(59, vec![ID]), (60, vec![])] {
                let now = at(observed_at + secs);
                state.sample(&snapshot, now, true, unexpected_count).await;
                let index = ids::HashIndex::rebuild(&snapshot, &mut state.pending);
                assert_eq!(
                    ids::resolve(
                        &ids::Ids::RecentlyActive,
                        &snapshot,
                        &index,
                        &state.pending,
                        &state.activity,
                        now
                    ),
                    expected,
                );
            }
        }
    }
}
