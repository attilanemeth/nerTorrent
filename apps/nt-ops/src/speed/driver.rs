//! Coalescing timer. The settings owner reads the clock after acquiring its write slot.

use std::time::Duration;

use jiff::{Timestamp, ZonedDateTime, tz::TimeZone};
use tokio::{sync::watch, task::JoinHandle};

/// Reads the host's local time zone and the current time. Blocking: call it before the async
/// runtime starts or from a blocking thread. `None` if the zone cannot be read.
#[must_use]
pub fn system_now() -> Option<ZonedDateTime> {
    match TimeZone::try_system() {
        Ok(zone) => Some(Timestamp::now().to_zoned_datetime(zone)),
        Err(error) => {
            tracing::warn!(%error, "cannot read the local time zone for the speed schedule");
            None
        }
    }
}

/// Reads the host's local time zone off the async worker. The caller retains the
/// last scheduled state if discovery fails, and may retry on the next tick.
pub async fn system_time(schedule_enabled: bool) -> Option<ZonedDateTime> {
    if !schedule_enabled {
        return None;
    }
    match tokio::task::spawn_blocking(system_now).await {
        Ok(now) => now,
        Err(error) => {
            tracing::warn!(%error, "local time zone lookup task failed");
            None
        }
    }
}

/// A fixed instant in a named IANA time zone, for hosts that need deterministic tests.
#[must_use]
pub fn zoned_at(unix_seconds: i64, time_zone: &str) -> Option<ZonedDateTime> {
    let zone = TimeZone::get(time_zone).ok()?;
    Some(
        Timestamp::from_second(unix_seconds)
            .ok()?
            .to_zoned_datetime(zone),
    )
}

/// Watches only whether to wake. Ticks coalesce to at most one pending request.
#[derive(Debug)]
pub struct SpeedDriver {
    enabled: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl SpeedDriver {
    /// Starts a timer that sleeps until the next minute while scheduling is enabled.
    pub fn start(enabled: bool) -> (Self, watch::Receiver<()>) {
        let (enabled, mut mode) = watch::channel(enabled);
        let (tick, requests) = watch::channel(());
        let task = tokio::spawn(async move {
            loop {
                if *mode.borrow_and_update() {
                    const MINUTE_NANOS: u64 = 60_000_000_000;
                    let elapsed = Timestamp::now()
                        .as_nanosecond()
                        .rem_euclid(i128::from(MINUTE_NANOS))
                        as u64;
                    let delay = Duration::from_nanos(MINUTE_NANOS - elapsed);
                    tokio::select! {
                        biased;
                        result = mode.changed() => if result.is_err() { break },
                        () = tokio::time::sleep(delay) => { tick.send_replace(()); }
                    }
                } else if mode.changed().await.is_err() {
                    break;
                }
            }
        });
        (Self { enabled, task }, requests)
    }

    /// Updates timer admission after a policy edit.
    pub fn set_enabled(&self, enabled: bool) {
        self.enabled.send_if_modified(|current| {
            let changed = *current != enabled;
            *current = enabled;
            changed
        });
    }

    /// Stops the timer and closes the request channel.
    pub async fn stop(mut self) {
        self.task.abort();
        let _ = (&mut self.task).await;
    }
}

impl Drop for SpeedDriver {
    fn drop(&mut self) {
        self.task.abort();
    }
}
