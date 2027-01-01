//! Detect payload writes and flushes that stop making progress.

use std::collections::BTreeMap;
use std::thread;
use std::time::{Duration, Instant};

use tracing::{info, warn};

use super::{Actor, DiskErr, IoEvent, maintenance};

pub(super) const DISK_STALL_PROBE_AFTER: Duration = Duration::from_secs(20);

/// A root probe that has not replied yet.
pub(super) struct Probe {
    id: u64,
    started: Instant,
    operation: &'static str,
    /// The probe outlived [`DISK_STALL_PROBE_AFTER`] and its warning was logged. A slow
    /// check is not evidence of a lost root (a busy healthy disk can queue it behind
    /// writeback), so only the reply decides; the slot stays taken until then.
    expired: bool,
}

struct ReportedStall {
    generation: u64,
    reported_at: Instant,
}

#[derive(Default)]
pub(super) struct DiskStall {
    // Completion order can differ from submission order. The store budget bounds the map.
    // Values: submit time, operation, storage generation the job was issued for.
    pub(super) writes: BTreeMap<u64, (Instant, &'static str, u64)>,
    next_write: u64,
    pub(super) checkpoint: Option<Instant>,
    pub(super) completion: Option<Instant>,
    pub(super) probe: Option<Probe>,
    next_probe_id: u64,
    next_probe: Option<Instant>,
    reported: Option<ReportedStall>,
}

impl DiskStall {
    pub(super) fn submit_write(&mut self, operation: &'static str, generation: u64) -> u64 {
        self.next_write += 1;
        self.writes
            .insert(self.next_write, (maintenance::now(), operation, generation));
        self.next_write
    }

    /// The oldest pending job of the current storage generation. Writes issued for an
    /// older binding cannot say anything about the current one (they only delay rebind).
    fn oldest(&self, generation: u64) -> Option<(Instant, &'static str)> {
        // Write IDs follow submission order, so the first match is the oldest write.
        self.writes
            .values()
            .find(|&&(_, _, g)| g == generation)
            .map(|&(at, operation, _)| (at, operation))
            .into_iter()
            .chain(self.checkpoint.map(|at| (at, "sync checkpoint")))
            .chain(self.completion.map(|at| (at, "sync completion")))
            .min_by_key(|&(at, _)| at)
    }
}

impl Actor {
    pub(super) fn probe_stalled_disk(&mut self, now: Instant) {
        if self.storage_lost.is_some() || self.removal.is_some() {
            return;
        }
        let generation = self.storage_generation;
        let stalled = self
            .disk_stall
            .oldest(generation)
            .map(|(submitted, operation)| (now.saturating_duration_since(submitted), operation))
            .filter(|&(age, _)| age >= DISK_STALL_PROBE_AFTER);

        // An episode spans consecutive ticks with an overdue job on the same binding.
        // Sample it even while a root probe is in flight or waiting for its retry interval.
        if let Some((age, operation)) = stalled {
            if self
                .disk_stall
                .reported
                .as_ref()
                .is_none_or(|episode| episode.generation != generation)
            {
                let age_secs = age.as_secs();
                let checkpoint_phase = self.ckpt.startup_progress.as_ref().map(|p| p.phase_name());
                warn!(
                    name = %self.name(), operation, age_secs, checkpoint_phase,
                    "disk job slow (no progress for {age_secs}s). The drive may be slow or a large file is being prepared"
                );
                self.disk_stall.reported = Some(ReportedStall {
                    generation,
                    reported_at: now,
                });
            }
        } else if let Some(episode) = self.disk_stall.reported.take()
            && episode.generation == generation
        {
            let elapsed_secs = now.saturating_duration_since(episode.reported_at).as_secs();
            info!(name = %self.name(), elapsed_secs, "disk stall cleared after {elapsed_secs}s");
        }

        if let Some(probe) = &mut self.disk_stall.probe {
            // The root check itself can hang on a device that went away, or queue behind
            // writeback on a slow healthy disk. Say so once, keep the slot (no second
            // thread), and let only the reply decide.
            if !probe.expired
                && now.saturating_duration_since(probe.started) >= DISK_STALL_PROBE_AFTER
            {
                probe.expired = true;
                let operation = probe.operation;
                warn!(name = %self.name(), operation, "storage check did not finish");
            }
            return;
        }
        if self.disk_stall.next_probe.is_some_and(|at| now < at) {
            return;
        }
        let Some((_, operation)) = stalled else {
            return;
        };
        self.disk_stall.next_probe = Some(now + DISK_STALL_PROBE_AFTER);
        let Some(check) = self.ctx.storage_check.clone() else {
            return;
        };
        self.disk_stall.next_probe_id += 1;
        let probe = self.disk_stall.next_probe_id;
        let storage_generation = self.storage_generation;
        let io = self.ctx.io.clone();
        // The disk pool may be blocked, so the probe runs on its own thread.
        match thread::Builder::new()
            .name("nt-disk-stall".into())
            .spawn(move || {
                let error = check
                    .verify()
                    .err()
                    .map(|error| DiskErr::root_error(operation, error));
                drop(check);
                let _ = io.send(IoEvent::DiskStallProbed {
                    probe,
                    storage_generation,
                    error,
                });
            }) {
            Ok(_) => {
                self.disk_stall.probe = Some(Probe {
                    id: probe,
                    started: now,
                    operation,
                    expired: false,
                });
            }
            Err(error) => warn!(%error, "could not start the stalled disk probe"),
        }
    }

    pub(super) fn on_disk_stall_probed(
        &mut self,
        probe: u64,
        storage_generation: u64,
        error: Option<DiskErr>,
    ) {
        if self.disk_stall.probe.take_if(|p| p.id == probe).is_none() {
            return;
        }
        if storage_generation != self.storage_generation {
            return;
        }
        self.disk_stall.next_probe = Some(maintenance::now() + DISK_STALL_PROBE_AFTER);
        if self.removal.is_none()
            && let Some(error) = error
        {
            self.apply_storage_decision(&error);
        }
    }
}
