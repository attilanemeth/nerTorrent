//! Reserve queue order, then activate restored storage as preparations finish.

use std::collections::HashMap;
use std::future::Future;
use std::time::Instant;

use super::*;

// These are binding slots, not transfer or verification slots. Keep small
// layouts moving even when several network-filesystem walks are slow.
const PREPARATIONS: usize = 8;
const LARGE_PREPARATIONS: usize = 2;
const LARGE_FILES: usize = 1024;

struct Prepared {
    handle: TorrentHandle,
    // Dropping an unopened gate cancels its reservation and releases storage.
    start: oneshot::Sender<oneshot::Sender<()>>,
}

#[derive(Default)]
struct Costs {
    preparation_wall: Duration,
    first_small_activated: Option<Duration>,
    binding: Duration,
    registration: Duration,
    settings: Duration,
    resume: Duration,
    fallback: Duration,
}

struct Preparation<T> {
    result: Result<T, JoinError>,
    elapsed: Duration,
    finished: Instant,
    large: bool,
}

/// Only running preparations consume slots. Ready results are activated at
/// once; a slow early binding cannot hold unrelated actors behind a barrier.
struct Preparations<T, F> {
    small: VecDeque<(usize, F)>,
    large: VecDeque<(usize, F)>,
    jobs: JoinSet<(T, Duration, Instant)>,
    active: HashMap<TaskId, (usize, bool, Instant)>,
    large_active: usize,
    slots: usize,
    large_slots: usize,
}

impl<T: Send + 'static, F: Future<Output = T> + Send + 'static> Preparations<T, F> {
    fn new(
        work: impl IntoIterator<Item = (usize, bool, F)>,
        slots: usize,
        large_slots: usize,
    ) -> Self {
        assert!(slots > 0 && large_slots > 0 && large_slots <= slots);
        let mut preparations = Self {
            small: VecDeque::new(),
            large: VecDeque::new(),
            jobs: JoinSet::new(),
            active: HashMap::new(),
            large_active: 0,
            slots,
            large_slots,
        };
        for (index, large, work) in work {
            if large {
                preparations.large.push_back((index, work));
            } else {
                preparations.small.push_back((index, work));
            }
        }
        preparations.fill();
        preparations
    }

    fn fill(&mut self) {
        while self.jobs.len() < self.slots {
            let large_ready = self.large_active < self.large_slots;
            let large = match (
                self.small.front(),
                self.large.front().filter(|_| large_ready),
            ) {
                (Some((small, _)), Some((large, _))) => large < small,
                (Some(_), None) => false,
                (None, Some(_)) => true,
                (None, None) => break,
            };
            let lane = if large {
                &mut self.large
            } else {
                &mut self.small
            };
            let (index, work) = lane.pop_front().expect("ready preparation");
            let started = Instant::now();
            let task = self.jobs.spawn(async move {
                let started = Instant::now();
                let result = work.await;
                (result, started.elapsed(), Instant::now())
            });
            self.active.insert(task.id(), (index, large, started));
            self.large_active += usize::from(large);
        }
    }

    async fn next(&mut self) -> Option<(usize, Preparation<T>)> {
        let done = self.jobs.join_next_with_id().await?;
        let id = match &done {
            Ok((id, _)) => *id,
            Err(error) => error.id(),
        };
        let (index, large, started) = self.active.remove(&id).expect("active preparation");
        self.large_active -= usize::from(large);
        let (result, elapsed, finished) = match done {
            Ok((_, (result, elapsed, finished))) => (Ok(result), elapsed, finished),
            Err(error) => (Err(error), started.elapsed(), Instant::now()),
        };
        self.fill();
        Some((
            index,
            Preparation {
                result,
                elapsed,
                finished,
                large,
            },
        ))
    }
}

impl Actor {
    fn prepare_restored(
        &self,
        i: usize,
    ) -> impl Future<Output = Result<Prepared, AddTorrentError>> + Send + use<> {
        let (start, gate) = oneshot::channel();
        let binding = self.entries[i].prepare_start(
            Arc::clone(&self.session),
            Arc::clone(&self.outputs),
            Some(gate),
            false,
        );
        async move {
            let handle = binding.await?;
            Ok(Prepared { handle, start })
        }
    }

    async fn activate_restored(&mut self, i: usize, prepared: Prepared, costs: &mut Costs) {
        let Prepared { handle, start } = prepared;
        let started = Instant::now();
        let (ready, registered) = oneshot::channel();
        let sent = start.send(ready).is_ok();
        let registered = registered.await.is_ok();
        costs.registration += started.elapsed();
        if !sent || !registered {
            handle.shutdown().await;
            self.restored_start_error(
                i,
                AddTorrentError::Output(io::Error::other(
                    "restored torrent stopped before queue registration",
                )),
            );
            return;
        }
        let e = &mut self.entries[i];
        e.apply_limits(&handle);
        let started = Instant::now();
        e.restore_settings(&self.session, &handle).await;
        costs.settings += started.elapsed();
        let started = Instant::now();
        if !e.awaiting_file_selection()
            && let Err(error) = handle.resume().await
        {
            tracing::warn!(id = e.id.0, %error, "cannot resume restored torrent");
        }
        costs.resume += started.elapsed();
        e.attach(handle);
    }

    fn restored_start_error(&mut self, i: usize, error: AddTorrentError) {
        let error = add_err(&error);
        push_alert(
            &mut self.alerts,
            Alert::TorrentError {
                id: self.entries[i].id,
                code: error.code,
            },
        );
        self.entries[i].error = Some(error.message);
    }

    pub(super) async fn start_restored_library(&mut self) {
        self.start_restored_with_slots(PREPARATIONS, LARGE_PREPARATIONS)
            .await;
    }

    async fn start_restored_with_slots(&mut self, slots: usize, large_slots: usize) -> Costs {
        // Malformed legacy lists can repeat an info hash. Keep their original
        // first-successful-add semantics instead of racing session reservations.
        let mut keys = HashMap::new();
        for entry in &self.entries {
            *keys.entry(&entry.key).or_insert(0usize) += 1;
        }
        let mut fallback = Vec::new();
        let work: Vec<_> = self
            .entries
            .iter()
            .enumerate()
            .filter_map(|(i, entry)| {
                if self.outputs.is_frozen(entry.id)
                    || entry.completion_started()
                    || entry.interrupted_move.is_some()
                    || entry.require_settled_storage().is_err()
                    || (entry.paused && !entry.awaiting_file_selection())
                    || keys[&entry.key] > 1
                {
                    fallback.push(i);
                    return None;
                }
                let large = entry.meta.as_ref().is_some_and(|meta| {
                    meta.files.iter().filter(|file| !file.pad).count() >= LARGE_FILES
                });
                Some((i, large, self.prepare_restored(i)))
            })
            .collect();
        self.activate_restored_preparations(work, fallback, slots, large_slots)
            .await
    }

    async fn activate_restored_preparations(
        &mut self,
        work: Vec<(
            usize,
            bool,
            impl Future<Output = Result<Prepared, AddTorrentError>> + Send + 'static,
        )>,
        fallback: Vec<usize>,
        slots: usize,
        large_slots: usize,
    ) -> Costs {
        let started = Instant::now();
        let hashes: Vec<_> = self
            .entries
            .iter()
            .filter_map(|entry| {
                entry
                    .meta
                    .as_ref()
                    .map(|meta| meta.info_hash.wire_id())
                    .or_else(|| {
                        entry
                            .magnet
                            .as_ref()
                            .map(|magnet| magnet.info_hash.wire_id())
                    })
            })
            .collect();
        // This lifecycle message precedes every gate registration. It reserves
        // rank only: unbound/frozen/paused entries consume no admission capacity.
        let _order = self.session.reserve_restored_torrent_order(&hashes);
        let prepared_count = work.len();
        let mut preparations = Preparations::new(work, slots, large_slots);
        let mut costs = Costs::default();
        while let Some((i, prepared)) = preparations.next().await {
            costs.binding += prepared.elapsed;
            costs.preparation_wall = costs
                .preparation_wall
                .max(prepared.finished.duration_since(started));
            let large = prepared.large;
            match prepared.result {
                Ok(Ok(prepared)) => {
                    self.activate_restored(i, prepared, &mut costs).await;
                    if !large && self.entries[i].handle.is_some() {
                        costs
                            .first_small_activated
                            .get_or_insert_with(|| started.elapsed());
                    }
                }
                Ok(Err(error)) => self.restored_start_error(i, error),
                Err(error) => {
                    self.restored_start_error(i, AddTorrentError::Output(io::Error::other(error)))
                }
            }
        }
        // Recovery retains its durable move protocol; paused/frozen entries
        // retain fail-closed handling. Their reserved ranks also survive this
        // later activation without blocking the ordinary ready entries.
        let fallback_count = fallback.len();
        let fallback_started = Instant::now();
        for i in fallback {
            self.start_restored(i).await;
        }
        costs.fallback = fallback_started.elapsed();
        tracing::info!(
            torrents = self.entries.len(),
            prepared = prepared_count,
            preparation_slots = slots,
            large_preparation_slots = large_slots,
            preparation_wall_ms = costs.preparation_wall.as_millis() as u64,
            binding_work_ms = costs.binding.as_millis() as u64,
            registration_ms = costs.registration.as_millis() as u64,
            settings_ms = costs.settings.as_millis() as u64,
            resume_ms = costs.resume.as_millis() as u64,
            fallbacks = fallback_count,
            fallback_ms = costs.fallback.as_millis() as u64,
            first_small_activated_ms = costs
                .first_small_activated
                .map(|elapsed| elapsed.as_millis() as u64),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "started restored torrent library"
        );
        costs
    }
}

#[cfg(test)]
mod tests;
