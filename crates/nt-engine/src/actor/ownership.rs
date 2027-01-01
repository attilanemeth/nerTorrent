//! Staggered ownership-structure checks, independent of payload verification.

use std::collections::{BTreeMap, HashSet};

use super::outputs::CheckOutcome;
use super::*;

// Bound each job by path variants, not torrent count. A large multi-file torrent
// yields between chunks instead of monopolizing a worker for a complete scan.
pub(super) const CHECK_PATH_BUDGET: u32 = 64;

/// Periodic checks only read the filesystem and update this engine's in-memory
/// index. Keep them outside Tokio's blocking pool: its runtime drop must drain
/// state writes, but need not wait for a stalled read-only filesystem probe.
pub(super) async fn run_structure_check(
    work: impl FnOnce() -> CheckOutcome + Send + 'static,
) -> CheckOutcome {
    let (reply, result) = oneshot::channel();
    let spawned = std::thread::Builder::new()
        .name("nt-ownership".into())
        .spawn(move || {
            let _ = reply.send(work());
        });
    if let Err(error) = spawned {
        return CheckOutcome::Frozen(cmd_err(
            CommandErrorCode::Internal,
            format!("cannot start ownership structure check: {error}"),
        ));
    }
    result.await.unwrap_or_else(|error| {
        CheckOutcome::Frozen(cmd_err(
            CommandErrorCode::Internal,
            format!("ownership structure check failed: {error}"),
        ))
    })
}

pub(super) struct OwnershipChecks {
    interval: Duration,
    checked: BTreeMap<TorrentId, tokio::time::Instant>,
    scheduled: BTreeMap<TorrentId, tokio::time::Instant>,
    after: Option<TorrentId>,
    pub(super) checks: JoinSet<(TorrentId, CheckOutcome)>,
    pub(super) stops: JoinSet<(TorrentId, TorrentHandle)>,
    stopping: HashSet<TorrentId>,
}

impl Default for OwnershipChecks {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(60),
            checked: BTreeMap::new(),
            scheduled: BTreeMap::new(),
            after: None,
            checks: JoinSet::new(),
            stops: JoinSet::new(),
            stopping: HashSet::new(),
        }
    }
}

impl OwnershipChecks {
    pub(super) fn set_interval(&mut self, seconds: u64) {
        self.interval = Duration::from_secs(seconds);
    }

    fn next(
        &mut self,
        active: impl IntoIterator<Item = TorrentId>,
        now: tokio::time::Instant,
    ) -> Option<TorrentId> {
        let active: HashSet<_> = active.into_iter().collect();
        self.checked.retain(|id, _| active.contains(id));
        self.scheduled.retain(|id, _| active.contains(id));
        if self.interval.is_zero() {
            return None;
        }
        for id in active {
            self.scheduled.entry(id).or_insert(now);
        }
        let eligible = |id: &TorrentId, since: &tokio::time::Instant| {
            !self.stopping.contains(id) && now.saturating_duration_since(*since) >= self.interval
        };
        let next = self
            .scheduled
            .iter()
            .find(|(id, checked)| {
                self.after.is_none_or(|after| **id > after) && eligible(id, checked)
            })
            .or_else(|| {
                self.scheduled
                    .iter()
                    .find(|(id, checked)| eligible(id, checked))
            })
            .map(|(id, _)| *id);
        if let Some(id) = next {
            self.after = Some(id);
        }
        next
    }

    pub(super) fn completed(&mut self, id: TorrentId) {
        let now = tokio::time::Instant::now();
        self.checked.insert(id, now);
        self.scheduled.insert(id, now);
    }
}

impl Actor {
    pub(super) async fn finish_output_move(
        &mut self,
        id: TorrentId,
        moved: bool,
        uncertain: bool,
    ) -> Result<(), CommandError> {
        let outputs = Arc::clone(&self.outputs);
        let result = self
            .wait_with_queries(blocking(move || {
                Ok(outputs.finish_move(id, moved, uncertain))
            }))
            .await
            .map_err(|error| io_err(&error))
            .and_then(|result| result);
        if let Err(error) = &result {
            self.on_ownership_checked(Ok((id, CheckOutcome::Frozen(error.clone()))));
        }
        result?;
        if !uncertain && self.outputs.is_frozen(id) {
            let error = cmd_err(
                CommandErrorCode::InvalidState,
                "cannot reconcile output ownership after the storage move",
            );
            self.on_ownership_checked(Ok((id, CheckOutcome::Frozen(error.clone()))));
            return Err(error);
        }
        Ok(())
    }

    pub(super) fn start_ownership_check(&mut self) {
        if !self.ownership.checks.is_empty() {
            return;
        }
        let active = self.entries.iter().filter_map(|entry| {
            let stats = entry.last.as_ref()?;
            if entry.handle.is_none()
                || entry.moving
                || entry.pending_remove.is_some()
                || self.rechecks.contains(entry.id)
            {
                return None;
            }
            let checking = stats.verification == nt_session::VerificationState::Checking;
            let transferring = !entry.paused
                && !stats.queued
                && matches!(
                    stats.state,
                    nt_session::TorrentState::Downloading
                        | nt_session::TorrentState::Seeding
                        | nt_session::TorrentState::Finished
                );
            (checking || transferring).then_some(entry.id)
        });
        let Some(id) = self.ownership.next(active, tokio::time::Instant::now()) else {
            return;
        };
        let outputs = Arc::clone(&self.outputs);
        self.ownership.checks.spawn(async move {
            let result =
                run_structure_check(move || outputs.check_active(id, CHECK_PATH_BUDGET)).await;
            (id, result)
        });
    }

    pub(super) fn on_ownership_checked(
        &mut self,
        result: Result<(TorrentId, CheckOutcome), JoinError>,
    ) {
        let Ok((id, outcome)) = result else {
            tracing::error!("ownership check task failed");
            return;
        };
        match outcome {
            CheckOutcome::ReachedEnd => {
                self.ownership.completed(id);
            }
            CheckOutcome::InProgress => {}
            CheckOutcome::Stale => {
                self.ownership
                    .scheduled
                    .insert(id, tokio::time::Instant::now());
            }
            CheckOutcome::Frozen(error) => {
                let Some(i) = self.find(id) else { return };
                let entry = &mut self.entries[i];
                entry.paused = true;
                entry.error = Some(error.message.clone());
                entry.cached_row = None;
                entry.observer = None;
                self.list_dirty = true;
                push_alert(
                    &mut self.alerts,
                    Alert::TorrentError {
                        id,
                        code: error.code,
                    },
                );
                tracing::warn!(id = id.0, error = %error.message, "ownership structure changed");
                if let Some(mut handle) = entry.handle.take() {
                    self.ownership.stopping.insert(id);
                    self.ownership.stops.spawn(async move {
                        handle.shutdown().await;
                        while handle.changed().await {}
                        (id, handle)
                    });
                }
                self.publish();
            }
        }
    }

    pub(super) fn on_ownership_stopped(
        &mut self,
        result: Result<(TorrentId, TorrentHandle), JoinError>,
    ) {
        let Ok((id, handle)) = result else {
            // Keep the stopping marker on failure. Releasing it could admit a
            // new storage handle while the old one is still draining writes.
            tracing::error!("cannot settle a torrent after an ownership mismatch");
            return;
        };
        self.ownership.stopping.remove(&id);
        if let Some(i) = self.find(id) {
            self.entries[i].finish(&handle);
        }
    }

    pub(super) fn require_ownership_settled(&self, id: TorrentId) -> Result<(), CommandError> {
        self.rechecks.require_settled(id)?;
        if self.ownership.stopping.contains(&id) {
            return Err(cmd_err(
                CommandErrorCode::Busy,
                "torrent is stopping after an ownership mismatch; retry after it settles",
            ));
        }
        Ok(())
    }

    pub(super) async fn recover_ownership(&mut self, id: TorrentId) -> Result<(), CommandError> {
        self.require_ownership_settled(id)?;
        if self.outputs.is_frozen(id) {
            if self.find(id).is_some_and(|i| self.entries[i].moving) {
                return Err(cmd_err(
                    CommandErrorCode::Busy,
                    "storage is moving; retry ownership recovery after the move settles",
                ));
            }
            if self
                .find(id)
                .is_some_and(|i| self.entries[i].handle.is_some())
            {
                self.on_ownership_checked(Ok((
                    id,
                    CheckOutcome::Frozen(cmd_err(
                        CommandErrorCode::InvalidState,
                        "output ownership changed; stopping storage before reconciliation",
                    )),
                )));
                return self.require_ownership_settled(id);
            }
            let outputs = Arc::clone(&self.outputs);
            self.wait_with_queries(blocking(move || outputs.recover(id, u32::MAX)))
                .await
                .map_err(|error| {
                    cmd_err(
                        CommandErrorCode::Io,
                        format!("cannot reconcile output ownership: {error}"),
                    )
                })?;
            self.ownership.completed(id);
        }
        Ok(())
    }

    /// Validate an inactive owner's structure before allowing storage work again.
    /// Only a completed check counts as fresh; starting a scheduled check does not.
    pub(super) async fn validate_ownership_activation(
        &mut self,
        id: TorrentId,
    ) -> Result<(), CommandError> {
        self.require_ownership_settled(id)?;
        if self.outputs.is_frozen(id) {
            let error = cmd_err(
                CommandErrorCode::InvalidState,
                "output ownership changed; explicitly resume or recheck to reconcile the torrent",
            );
            self.on_ownership_checked(Ok((id, CheckOutcome::Frozen(error.clone()))));
            return Err(error);
        }
        let freshness = if self.ownership.interval.is_zero() {
            Duration::from_secs(60)
        } else {
            self.ownership.interval
        };
        if self
            .ownership
            .checked
            .get(&id)
            .is_some_and(|checked| checked.elapsed() < freshness)
        {
            return Ok(());
        }
        let mut retries = 0;
        loop {
            let outputs = Arc::clone(&self.outputs);
            let outcome = self
                .wait_with_queries(blocking(move || {
                    Ok(outputs.check_active(id, CHECK_PATH_BUDGET))
                }))
                .await
                .map_err(|error| io_err(&error))?;
            match outcome {
                CheckOutcome::ReachedEnd => {
                    self.ownership.completed(id);
                    return Ok(());
                }
                CheckOutcome::InProgress => {}
                CheckOutcome::Stale if retries < 4 => retries += 1,
                CheckOutcome::Stale => {
                    return Err(cmd_err(
                        CommandErrorCode::Busy,
                        "output structure is changing; retry activation after storage work settles",
                    ));
                }
                CheckOutcome::Frozen(error) => {
                    self.on_ownership_checked(Ok((id, CheckOutcome::Frozen(error.clone()))));
                    return Err(error);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunks_rotate_among_due_active_torrents_and_forget_inactive_ones() {
        let mut checks = OwnershipChecks::default();
        checks.set_interval(10);
        let now = tokio::time::Instant::now();
        let active = [TorrentId(1), TorrentId(2), TorrentId(3)];
        assert_eq!(checks.next(active, now), None);
        assert!(
            checks.checked.is_empty(),
            "scheduling is not a successful check"
        );
        let due = now + Duration::from_secs(10);
        assert_eq!(checks.next(active, due), Some(TorrentId(1)));
        assert_eq!(checks.next(active, due), Some(TorrentId(2)));
        assert_eq!(checks.next(active, due), Some(TorrentId(3)));
        assert_eq!(checks.next(active, due), Some(TorrentId(1)));
        checks.scheduled.insert(TorrentId(2), due);
        checks.stopping.insert(TorrentId(3));
        assert_eq!(checks.next(active, due), Some(TorrentId(1)));
        assert_eq!(checks.next([TorrentId(2)], due), None);
        assert!(!checks.scheduled.contains_key(&TorrentId(1)));
    }

    #[test]
    fn disabling_checks_does_not_schedule_background_work() {
        let mut checks = OwnershipChecks::default();
        checks.set_interval(0);
        assert_eq!(
            checks.next([TorrentId(1)], tokio::time::Instant::now()),
            None
        );
    }

    #[tokio::test]
    async fn stalled_periodic_probe_does_not_hold_runtime_shutdown() {
        let (entered, waiting) = oneshot::channel();
        let (release, proceed) = oneshot::channel();
        let (finished, exited) = oneshot::channel();
        let runtime_owner = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let mut checks = OwnershipChecks::default();
                checks.checks.spawn(async move {
                    let outcome = run_structure_check(move || {
                        let _ = entered.send(());
                        let _ = proceed.blocking_recv();
                        CheckOutcome::ReachedEnd
                    })
                    .await;
                    (TorrentId(1), outcome)
                });
                waiting.await.unwrap();
                checks.checks.shutdown().await;
            });
            drop(runtime);
            let _ = finished.send(());
        });
        let stopped = tokio::time::timeout(Duration::from_secs(5), exited).await;
        // Release even on failure so a regression cannot leave the test blocked.
        let _ = release.send(());
        runtime_owner.join().unwrap();
        stopped
            .expect("a periodic metadata probe held runtime shutdown")
            .unwrap();
    }
}
