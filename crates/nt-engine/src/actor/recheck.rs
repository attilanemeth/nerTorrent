//! Verification startup owns one torrent, never the engine command loop.

use super::outputs::CheckOutcome;
use super::*;

// Bound startup work, not the number of torrents allowed to verify.
const MAX_PREPARATIONS: usize = 16;

#[derive(Default)]
pub(super) struct Rechecks {
    pending: BTreeMap<TorrentId, Pending>,
    stopping: bool,
    pub(super) jobs: JoinSet<(TorrentId, Prepared)>,
    #[cfg(test)]
    gates: BTreeMap<TorrentId, (oneshot::Sender<()>, oneshot::Receiver<()>)>,
    #[cfg(test)]
    started_gates: BTreeMap<TorrentId, (oneshot::Sender<TorrentStats>, oneshot::Receiver<()>)>,
}

struct Pending {
    task: TaskId,
    reply: oneshot::Sender<CommandResult>,
    cancel_probe: Option<oneshot::Sender<()>>,
    key: String,
    path: PathBuf,
    paused: bool,
    handle: Option<TorrentHandle>,
}

pub(super) struct Prepared {
    new_handle: Option<TorrentHandle>,
    result: Result<(), CommandError>,
}

impl Rechecks {
    #[cfg(test)]
    pub(super) fn gate_started(
        &mut self,
        id: TorrentId,
    ) -> (oneshot::Receiver<TorrentStats>, oneshot::Sender<()>) {
        let (entered, waiting) = oneshot::channel();
        let (release, proceed) = oneshot::channel();
        self.started_gates.insert(id, (entered, proceed));
        (waiting, release)
    }

    #[cfg(test)]
    pub(super) fn gate(&mut self, id: TorrentId) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered, waiting) = oneshot::channel();
        let (release, proceed) = oneshot::channel();
        self.gates.insert(id, (entered, proceed));
        (waiting, release)
    }

    pub(super) fn contains(&self, id: TorrentId) -> bool {
        self.pending.contains_key(&id)
    }

    pub(super) fn require_settled(&self, id: TorrentId) -> Result<(), CommandError> {
        if self.contains(id) {
            return Err(cmd_err(
                CommandErrorCode::Busy,
                "verification startup is pending for this torrent",
            ));
        }
        Ok(())
    }
}

impl Actor {
    pub(super) fn begin_recheck(&mut self, id: TorrentId, reply: oneshot::Sender<CommandResult>) {
        let checked = (|| {
            let i = self.require(id)?;
            self.require_ownership_settled(id)?;
            self.entries[i].require_confirmed_selection()?;
            self.entries[i].require_settled_storage()?;
            if self.entries[i].moving {
                return Err(cmd_err(CommandErrorCode::Busy, "storage is moving"));
            }
            if self.rechecks.pending.len() >= MAX_PREPARATIONS {
                return Err(cmd_err(
                    CommandErrorCode::Busy,
                    "verification startup queue is full",
                ));
            }
            Ok(i)
        })();
        let i = match checked {
            Ok(i) => i,
            Err(error) => {
                let _ = reply.send(Err(error));
                return;
            }
        };
        if self.outputs.is_frozen(id) && self.entries[i].handle.is_some() {
            self.on_ownership_checked(Ok((
                id,
                CheckOutcome::Frozen(cmd_err(
                    CommandErrorCode::InvalidState,
                    "output ownership changed; stopping storage before reconciliation",
                )),
            )));
            let _ = reply.send(
                self.require_ownership_settled(id)
                    .map(|()| CommandOutcome::Accepted),
            );
            return;
        }
        let entry = &self.entries[i];
        let outputs = Arc::clone(&self.outputs);
        let session = Arc::clone(&self.session);
        let existing = entry.handle.clone();
        let expected_handle = existing.clone();
        let key = entry.key.clone();
        let path = entry.storage_path().to_path_buf();
        let start = entry.prepare_start(
            Arc::clone(&session),
            Arc::clone(&outputs),
            None,
            entry.paused,
        );
        let paused = entry.paused;
        let limits = entry.limits;
        let goals = entry.seeding_override.map(SeedingOverride::thresholds);
        let (_, saved_ratio, saved_time) = entry.queue_settings(&session);
        let sequential = entry.sequential_override;
        #[cfg(test)]
        let gate = self.rechecks.gates.remove(&id);
        #[cfg(test)]
        let started_gate = self.rechecks.started_gates.remove(&id);
        let (cancel_probe, cancelled) = oneshot::channel();
        let task = self
            .rechecks
            .jobs
            .spawn(async move {
                let mut prepared = Prepared {
                    new_handle: None,
                    result: Ok(()),
                };
                prepared.result = async {
                    // Recovery can unfreeze storage. Once started, drain its commit
                    // just like session binding; only ordinary checks are detachable.
                    if outputs.is_frozen(id) {
                        let outputs = Arc::clone(&outputs);
                        if let CheckOutcome::Frozen(error) =
                            ownership::run_structure_check(move || {
                                match outputs.recover(id, u32::MAX) {
                                    Ok(()) => CheckOutcome::ReachedEnd,
                                    Err(error) => CheckOutcome::Frozen(io_err(&error)),
                                }
                            })
                            .await
                        {
                            return Err(error);
                        }
                    }
                    let activation = async {
                        #[cfg(test)]
                        if let Some((entered, release)) = gate {
                            let _ = entered.send(());
                            let _ = release.await;
                        }
                        validate(Arc::clone(&outputs), id).await
                    };
                    tokio::select! {
                        biased;
                        _ = cancelled => return Err(cmd_err(CommandErrorCode::Busy,
                            "verification startup cancelled during engine shutdown")),
                        result = activation => result?,
                    }
                    let handle = if let Some(handle) = existing {
                        handle
                    } else {
                        let handle = start.await.map_err(|error| add_err(&error))?;
                        prepared.new_handle = Some(handle.clone());
                        #[cfg(test)]
                        if let Some((entered, release)) = started_gate {
                            let _ = entered.send(handle.stats());
                            let _ = release.await;
                        }
                        if paused {
                            handle.pause().await.map_err(stopped_err)?;
                        }
                        if limits != Limits::default() {
                            handle.set_limits(limits.upload, limits.download);
                        }
                        if let Some((ratio, time)) = goals
                            && (ratio != saved_ratio || time != saved_time)
                        {
                            handle
                                .set_seeding_goals(ratio, time)
                                .await
                                .map_err(stopped_err)?;
                        }
                        if let Some(sequential) = sequential {
                            handle
                                .set_sequential(sequential)
                                .await
                                .map_err(stopped_err)?;
                        }
                        handle
                    };
                    handle.recheck().await.map_err(stopped_err)
                }
                .await;
                if prepared.result.is_err()
                    && let Some(mut handle) = prepared.new_handle.take()
                {
                    handle.shutdown().await;
                    while handle.changed().await {}
                }
                (id, prepared)
            })
            .id();
        self.rechecks.pending.insert(
            id,
            Pending {
                task,
                reply,
                cancel_probe: Some(cancel_probe),
                key,
                path,
                paused,
                handle: expected_handle,
            },
        );
        self.entries[i].cached_row = None;
        self.publish();
    }

    pub(super) async fn on_recheck_done(
        &mut self,
        done: Result<(TaskId, (TorrentId, Prepared)), JoinError>,
    ) {
        let (id, mut prepared) = match done {
            Ok((_, result)) => result,
            Err(error) => {
                let Some(id) = self
                    .rechecks
                    .pending
                    .iter()
                    .find_map(|(&id, pending)| (pending.task == error.id()).then_some(id))
                else {
                    return;
                };
                (
                    id,
                    Prepared {
                        new_handle: None,
                        result: Err(cmd_err(
                            CommandErrorCode::Internal,
                            format!("verification startup failed: {error}"),
                        )),
                    },
                )
            }
        };
        let Some(pending) = self.rechecks.pending.remove(&id) else {
            return;
        };
        if let Some(i) = self.find(id) {
            self.entries[i].cached_row = None;
        }
        let current = self.find(id).is_some_and(|i| {
            let entry = &self.entries[i];
            entry.key == pending.key
                && entry.storage_path() == pending.path
                && entry.paused == pending.paused
                && !entry.moving
                && entry.pending_remove.is_none()
                && match (&entry.handle, &pending.handle) {
                    (None, None) => true,
                    (Some(now), Some(before)) => now.same_actor(before),
                    _ => false,
                }
        });
        if !current {
            prepared.result = Err(cmd_err(
                CommandErrorCode::Busy,
                "torrent changed during verification startup; inspect its current state",
            ));
        }
        if let Some(handle) = prepared.new_handle.take() {
            if let Some(i) = self.find(id).filter(|_| current && prepared.result.is_ok()) {
                self.entries[i].attach(handle);
            } else {
                handle.shutdown().await;
            }
        }
        let frozen = self.outputs.is_frozen(id);
        if frozen {
            let error = prepared.result.clone().err().unwrap_or_else(|| {
                cmd_err(
                    CommandErrorCode::InvalidState,
                    "output ownership changed during verification startup",
                )
            });
            self.on_ownership_checked(Ok((id, CheckOutcome::Frozen(error.clone()))));
            prepared.result = Err(error);
        } else if prepared.result.is_ok() {
            self.ownership.completed(id);
        }
        // Queued intent is observable before startup finishes. A failed startup
        // must therefore publish an error, not a clean idle row that observers
        // could mistake for a completed verification.
        if let Some(i) = self.find(id) {
            self.entries[i].error = prepared
                .result
                .as_ref()
                .err()
                .map(|error| error.message.clone());
            self.entries[i].cached_row = None;
            if let Err(error) = &prepared.result
                && !frozen
            {
                push_alert(
                    &mut self.alerts,
                    Alert::TorrentError {
                        id,
                        code: error.code,
                    },
                );
            }
        }
        if self.rechecks.stopping {
            self.sample_entries();
            self.publish();
        } else {
            self.publish_command_effects();
        }
        let _ = pending
            .reply
            .send(prepared.result.map(|()| CommandOutcome::Accepted));
    }

    pub(super) async fn shutdown_rechecks(&mut self) {
        self.rechecks.stopping = true;
        for pending in self.rechecks.pending.values_mut() {
            if let Some(cancel) = pending.cancel_probe.take() {
                let _ = cancel.send(());
            }
        }
        // A start may have registered session storage. Drain it before session shutdown
        // rather than abandoning a filesystem operation with an unknown outcome.
        while let Some(done) = self.rechecks.jobs.join_next_with_id().await {
            self.on_recheck_done(done).await;
        }
        self.rechecks.pending.clear();
    }
}

async fn validate(outputs: Arc<Outputs>, id: TorrentId) -> Result<(), CommandError> {
    let mut retries = 0;
    loop {
        let outputs = Arc::clone(&outputs);
        match ownership::run_structure_check(move || {
            outputs.check_active(id, ownership::CHECK_PATH_BUDGET)
        })
        .await
        {
            CheckOutcome::ReachedEnd => return Ok(()),
            CheckOutcome::InProgress => {}
            CheckOutcome::Stale if retries < 4 => retries += 1,
            CheckOutcome::Stale => {
                return Err(cmd_err(
                    CommandErrorCode::Busy,
                    "output structure is changing; retry verification after storage work settles",
                ));
            }
            CheckOutcome::Frozen(error) => return Err(error),
        }
    }
}
