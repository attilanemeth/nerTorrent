//! Timings for startup and final durability jobs, including admission and queue waits.

use super::*;

#[cfg(test)]
mod tests;

#[derive(Clone, Copy)]
pub(super) enum Phase {
    Capacity,
    Queued,
    Flush,
    Inspect,
    Record,
    Done,
}

impl Phase {
    fn name(self) -> &'static str {
        match self {
            Self::Capacity => "queue_capacity",
            Self::Queued => "queued",
            Self::Flush => "payload_flush",
            Self::Inspect => "payload_inspection",
            Self::Record => "record_write",
            Self::Done => "done",
        }
    }
}

struct Timings {
    phase: Phase,
    since: Instant,
    elapsed: [Duration; 6],
}

pub(super) struct Progress {
    started: Instant,
    timings: Mutex<Timings>,
}

impl Progress {
    pub(super) fn new() -> Arc<Self> {
        let started = Instant::now();
        Arc::new(Self {
            started,
            timings: Mutex::new(Timings {
                phase: Phase::Capacity,
                since: started,
                elapsed: [Duration::ZERO; 6],
            }),
        })
    }

    pub(super) fn enter(&self, phase: Phase) {
        let mut timings = self.timings.lock().unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now();
        let previous = timings.phase as usize;
        let elapsed = now.duration_since(timings.since);
        timings.elapsed[previous] += elapsed;
        timings.phase = phase;
        timings.since = now;
    }

    pub(super) fn report(&self, info_hash: Id20, queued_jobs: usize, outcome: &'static str) {
        self.report_slow(
            info_hash,
            Some(queued_jobs),
            outcome,
            Duration::from_secs(1),
        );
    }

    pub(super) fn report_startup(&self, info_hash: Id20, outcome: &'static str) {
        self.report_slow(info_hash, None, outcome, disk_stall::DISK_STALL_PROBE_AFTER);
    }

    pub(super) fn phase_name(&self) -> &'static str {
        self.timings
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .phase
            .name()
    }

    fn report_slow(
        &self,
        info_hash: Id20,
        queued_jobs: Option<usize>,
        outcome: &'static str,
        threshold: Duration,
    ) {
        let timings = self.timings.lock().unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now();
        let elapsed = now.saturating_duration_since(self.started);
        if outcome == "finished" && elapsed < threshold {
            return;
        }
        let mut durations = timings.elapsed;
        durations[timings.phase as usize] += now.saturating_duration_since(timings.since);
        warn!(
            %info_hash,
            outcome,
            phase = timings.phase.name(),
            elapsed_ms = elapsed.as_millis() as u64,
            capacity_ms = durations[Phase::Capacity as usize].as_millis() as u64,
            queue_ms = durations[Phase::Queued as usize].as_millis() as u64,
            flush_ms = durations[Phase::Flush as usize].as_millis() as u64,
            inspect_ms = durations[Phase::Inspect as usize].as_millis() as u64,
            record_ms = durations[Phase::Record as usize].as_millis() as u64,
            done_ms = durations[Phase::Done as usize].as_millis() as u64,
            queued_jobs,
            "{}",
            if queued_jobs.is_some() {
                "slow or incomplete shutdown checkpoint"
            } else {
                "slow or incomplete startup checkpoint"
            }
        );
    }
}
