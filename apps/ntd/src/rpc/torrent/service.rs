//! Single owner for the daemon's torrent cache, hash visibility and row activity.

use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use nt_api::TorrentId;
use nt_api::command::{CommandErrorCode, CommandOutcome};
use nt_api::snapshot::{SeedingGoalsSource, Snapshot};
use nt_engine::TorrentDetail;
use serde_json::{Map, Value, json};
use tokio::sync::{mpsc, oneshot};

use super::super::{Context, fields, ids};
use super::{Identity, Reply, Set, add_command, add_download_dir, identity_reply, seeding};
use crate::cache::Cache;

type Args = Map<String, Value>;
const STOPPED: &str = "torrent RPC service has stopped";

enum Work {
    Ready(oneshot::Sender<()>),
    Add(Args, oneshot::Sender<Reply>),
    Get(Args, oneshot::Sender<Reply>),
    Set(Args, oneshot::Sender<Reply>),
    Resolve(ids::Ids, oneshot::Sender<Vec<TorrentId>>),
    Forget(TorrentId, oneshot::Sender<()>),
}

#[derive(Debug)]
pub(in crate::rpc) struct Service {
    tx: mpsc::Sender<Work>,
}

impl Service {
    pub fn start(ctx: Weak<Context>) -> Self {
        // One waiting request, bounded by the HTTP body limit. Further requests wait
        // on their existing HTTP connection and cannot build up an internal backlog.
        let (tx, rx) = mpsc::channel(1);
        tokio::spawn(State::default().run(ctx, rx));
        Self { tx }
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

    pub async fn forget(&self, id: TorrentId) {
        let _ = self.call(|reply| Work::Forget(id, reply)).await;
    }
}

#[derive(Default)]
struct State {
    cache: Cache,
    pending: HashMap<TorrentId, Identity>,
    activity: ids::Activity,
}

impl State {
    async fn run(mut self, ctx: Weak<Context>, mut rx: mpsc::Receiver<Work>) {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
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
            self.sample(&snapshot, now, work.is_some(), |id| ctx.engine.detail(id))
                .await;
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
                    let result = match ids::parse_arg(args.get("ids")) {
                        Ok(ids) => self.get(&ctx, &args, &snapshot, resolve(&ids)).await,
                        Err(err) => Err(err),
                    };
                    let _ = reply.send(result);
                }
                Work::Set(args, reply) => {
                    let result = match ids::parse_arg(args.get("ids")) {
                        Ok(ids) => self.set(&ctx, &args, resolve(&ids)).await,
                        Err(err) => Err(err),
                    };
                    let _ = reply.send(result);
                }
                Work::Resolve(ids, reply) => {
                    let _ = reply.send(resolve(&ids));
                }
                Work::Forget(id, reply) => {
                    self.cache.remove(id);
                    self.pending.remove(&id);
                    let _ = reply.send(());
                }
            }
        }
    }

    async fn sample<F: Future<Output = Option<TorrentDetail>>>(
        &mut self,
        snapshot: &Arc<Snapshot>,
        now: Instant,
        request: bool,
        detail: impl FnMut(TorrentId) -> F,
    ) {
        self.activity.observe(snapshot, now);
        if request || !self.cache.is_warm_for(snapshot.version) {
            self.cache
                .refresh(snapshot, |id| self.pending.contains_key(&id), detail)
                .await;
        }
    }

    async fn add(&mut self, ctx: &Context, args: &Args) -> Reply {
        let dir = add_download_dir(args, ctx.download_dir())?;
        let save_path = ctx.checked_save_path(dir, "download-dir").await?;
        let (command, magnet) = add_command(args, save_path.path)?;
        let id = match ctx
            .engine
            .command_with_save_scope(command, save_path.scope)
            .await
        {
            Ok(CommandOutcome::Added { id }) => id,
            Ok(_) => return Err("engine did not return an added torrent".into()),
            Err(e) if e.code == CommandErrorCode::Duplicate => {
                return Ok(self.duplicate(ctx, magnet));
            }
            Err(e) => return Err(e.message),
        };
        let detail = ctx
            .engine
            .detail(id)
            .await
            .ok_or("added torrent detail is unavailable")?;
        let identity = Identity::from_detail(&detail).ok_or("added torrent has no info hash")?;
        let reply = json!({"torrent-added": identity_reply(&identity)});
        self.pending.insert(id, identity);
        self.cache.insert(&detail);
        Ok(reply)
    }

    fn duplicate(&mut self, ctx: &Context, magnet: Option<&str>) -> Value {
        let snapshot = ctx.engine.snapshot();
        let index = ids::HashIndex::rebuild(&snapshot, &mut self.pending);
        let existing = magnet
            .and_then(ids::magnet_hash)
            .and_then(|hash| index.get(&hash));
        let identity = existing.map(|id| {
            snapshot
                .torrents
                .get(&id)
                .map(|torrent| identity_reply(&Identity::from_row(&torrent.row)))
                .or_else(|| self.pending.get(&id).map(identity_reply))
                .unwrap_or_else(|| json!({}))
        });
        json!({"torrent-duplicate": identity.unwrap_or_else(|| json!({}))})
    }

    async fn set(&mut self, ctx: &Context, args: &Args, ids: Vec<TorrentId>) -> Reply {
        let update = Set::parse(args)?;
        let live = ctx.live();
        for id in ids {
            update
                .apply(&ctx.engine, id, self.cache.get_mut(id), &live)
                .await?;
        }
        Ok(json!({}))
    }

    async fn get(
        &self,
        ctx: &Context,
        args: &Args,
        snapshot: &Snapshot,
        ids: Vec<TorrentId>,
    ) -> Reply {
        let session_goals =
            seeding::view(ctx.live().seeding_goals(), SeedingGoalsSource::Inherited);
        let needs_goals = args
            .get("fields")
            .and_then(Value::as_array)
            .is_some_and(|fields| {
                fields.iter().any(|field| {
                    matches!(
                        field.as_str(),
                        Some("seedRatioLimit" | "seedRatioMode" | "seedIdleLimit" | "seedIdleMode")
                    )
                })
            });
        let mut rows = Vec::with_capacity(ids.len());
        for id in ids {
            let Some(torrent) = snapshot.torrents.get(&id) else {
                continue;
            };
            let mut goals = session_goals;
            if needs_goals
                && let Ok((detail, _)) = ctx.engine.detail_tables(id, Default::default(), 0).await
                && detail.seeding_goals.source == SeedingGoalsSource::Custom
            {
                goals = detail.seeding_goals;
            }
            rows.push((&torrent.row, fields::Values::new(self.cache.get(id), goals)));
        }
        fields::render(args, rows.into_iter())
    }
}

#[cfg(test)]
mod tests {
    use std::future::{Ready, ready};
    use std::path::PathBuf;

    use nt_api::snapshot::{TorrentRow, TorrentSnapshot, TorrentState};
    use nt_engine::FileDetail;

    use super::*;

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

    fn detail(has_metadata: bool) -> TorrentDetail {
        let files = if has_metadata {
            vec![FileDetail {
                path: "seed".into(),
                size: 1,
            }]
        } else {
            Vec::new()
        };
        TorrentDetail {
            id: ID,
            name: "seed".into(),
            save_path: "/data".into(),
            has_metadata,
            info_hash_v1: None,
            info_hash_v2: None,
            format: None,
            content_size: None,
            piece_length: None,
            piece_count: None,
            private: false,
            comment: None,
            created_by: None,
            creation_date: None,
            files,
            trackers: Vec::new(),
            web_seeds: Vec::new(),
            stats: None,
            can_save_torrent: has_metadata,
        }
    }

    fn unexpected_detail(id: TorrentId) -> Ready<Option<TorrentDetail>> {
        panic!("unexpected detail lookup for {id:?}");
    }

    #[tokio::test]
    async fn idle_ticks_skip_a_warmed_cache_until_the_version_changes() {
        let mut state = State::default();
        let mut snapshot = Arc::new(snapshot());
        let now = Instant::now();
        let at = |secs| now + Duration::from_secs(secs);
        state
            .sample(&snapshot, now, false, |_| ready(Some(detail(true))))
            .await;
        assert_eq!(state.cache.refresh_count, 1);
        assert_eq!(state.cache.get(ID).expect("cached detail").file_count(), 1);

        for secs in 1..=3 {
            state
                .sample(&snapshot, at(secs), false, unexpected_detail)
                .await;
        }
        assert_eq!(state.cache.refresh_count, 1);

        Arc::make_mut(&mut snapshot).version += 1;
        state
            .sample(&snapshot, at(4), false, unexpected_detail)
            .await;
        assert_eq!(state.cache.refresh_count, 2);
        state
            .sample(&snapshot, at(5), false, unexpected_detail)
            .await;
        assert_eq!(state.cache.refresh_count, 2);
    }

    #[tokio::test]
    async fn requests_always_refresh_a_warmed_cache() {
        let mut state = State::default();
        let snapshot = Arc::new(snapshot());
        let now = Instant::now();
        state
            .sample(&snapshot, now, true, |_| ready(Some(detail(true))))
            .await;

        for expected in 2..=3 {
            state.sample(&snapshot, now, true, unexpected_detail).await;
            assert_eq!(state.cache.refresh_count, expected);
        }
        state.sample(&snapshot, now, false, unexpected_detail).await;
        assert_eq!(state.cache.refresh_count, 3);
    }

    #[tokio::test]
    async fn idle_ticks_retry_missing_detail_at_the_same_version() {
        let mut state = State::default();
        let snapshot = Arc::new(snapshot());
        let now = Instant::now();
        let at = |secs| now + Duration::from_secs(secs);
        state.sample(&snapshot, now, false, |_| ready(None)).await;
        assert!(state.cache.get(ID).is_none());

        state
            .sample(&snapshot, at(1), false, |id| {
                assert_eq!(id, ID);
                ready(Some(detail(true)))
            })
            .await;
        assert_eq!(state.cache.get(ID).expect("retried detail").file_count(), 1);

        state
            .sample(&snapshot, at(2), false, unexpected_detail)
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
            .sample(&snapshot, now, false, |_| ready(Some(detail(false))))
            .await;
        state
            .sample(&snapshot, at(1), false, unexpected_detail)
            .await;
        assert_eq!(state.cache.refresh_count, 2);
        assert_eq!(state.cache.get(ID).expect("magnet detail").file_count(), 0);

        let changed = Arc::make_mut(&mut snapshot);
        changed.version += 1;
        changed.torrents.get_mut(&ID).expect("row").row.pieces_total = 1;
        state
            .sample(&snapshot, at(2), false, |_| ready(Some(detail(false))))
            .await;
        state
            .sample(&snapshot, at(3), false, |id| {
                assert_eq!(id, ID);
                ready(Some(detail(true)))
            })
            .await;
        assert_eq!(state.cache.get(ID).expect("magnet detail").file_count(), 1);

        state
            .sample(&snapshot, at(4), false, unexpected_detail)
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
            .sample(&snapshot, start, false, |_| ready(Some(detail(true))))
            .await;

        for (rollover, observed_at) in [(false, 0), (true, 61)] {
            if rollover {
                let changed = Arc::make_mut(&mut snapshot);
                changed.version += 1;
                changed.torrents.get_mut(&ID).expect("row").row.seeding_secs = 60;
                state
                    .sample(&snapshot, at(observed_at), false, unexpected_detail)
                    .await;
            }

            // A status-only version immediately before expiry leaves the timestamp alone.
            Arc::make_mut(&mut snapshot).version += 1;
            state
                .sample(&snapshot, at(observed_at + 58), false, unexpected_detail)
                .await;
            for (secs, expected) in [(59, vec![ID]), (60, vec![])] {
                let now = at(observed_at + secs);
                state.sample(&snapshot, now, true, unexpected_detail).await;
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
