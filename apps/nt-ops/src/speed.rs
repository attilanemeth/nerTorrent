//! Alternative bandwidth policy and weekly scheduling for application hosts.

mod driver;

pub use driver::{SpeedDriver, system_now, system_time, zoned_at};
pub use jiff::ZonedDateTime;

use jiff::{SignedDuration, Timestamp};
use nt_api::command::{Command, LimitScope, Limits};
use nt_engine::Engine;
use serde::{Deserialize, Serialize};

const MINUTES_PER_DAY: u16 = 1440;
const EVERY_DAY: u8 = 127;

/// Default alternative speed in decimal kB/s.
pub const DEFAULT_ALT_KB: u64 = 50;
/// Largest decimal kB/s input representable by the engine in B/s.
pub const MAX_SPEED_KB: u64 = u64::MAX / 1000;

/// Weekly window in local minutes. Days identify window starts, Sunday in bit 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SpeedSchedule {
    /// Whether the weekly window is used.
    pub enabled: bool,
    /// Inclusive start, in minutes since local midnight.
    pub begin_minute: u16,
    /// Exclusive end, in minutes since local midnight.
    pub end_minute: u16,
    /// Transmission day mask with Sunday in bit 0.
    pub days: u8,
}

impl Default for SpeedSchedule {
    fn default() -> Self {
        Self {
            enabled: false,
            begin_minute: 540,
            end_minute: 1020,
            days: EVERY_DAY,
        }
    }
}

impl SpeedSchedule {
    /// Rejects invalid minute values, day bits and enabled schedules without days.
    pub fn validate(self) -> Result<(), String> {
        if self.begin_minute >= MINUTES_PER_DAY || self.end_minute >= MINUTES_PER_DAY {
            return Err("alternative speed schedule minutes must be between 0 and 1439".into());
        }
        if self.days > EVERY_DAY || (self.enabled && self.days == 0) {
            return Err(
                "alternative speed schedule requires a day mask of 0–127, nonzero when enabled"
                    .into(),
            );
        }
        Ok(())
    }

    /// Whether the enabled schedule covers this minute (Sunday = 0).
    #[must_use]
    pub fn contains(self, weekday: u8, minute: u16) -> bool {
        if !self.enabled || weekday > 6 || minute >= MINUTES_PER_DAY {
            return false;
        }
        let today = self.days & (1 << weekday) != 0;
        if self.begin_minute < self.end_minute {
            today && (self.begin_minute..self.end_minute).contains(&minute)
        } else {
            let yesterday = self.days & (1 << ((weekday + 6) % 7)) != 0;
            (today && minute >= self.begin_minute) || (yesterday && minute < self.end_minute)
        }
    }

    fn at(self, time: &ZonedDateTime) -> bool {
        let (day, minute) = local_minute(time);
        self.contains(day, minute)
    }

    /// Finds the first actual switch strictly after now. Between offset changes, local
    /// minutes advance at a fixed rate. At an offset change, evaluate the new local minute
    /// before looking for the next window edge, so gaps and repeated hours are handled alike.
    fn next_transition(self, now: &ZonedDateTime) -> Option<Timestamp> {
        if !self.enabled
            || self.days == 0
            || (self.days == EVERY_DAY && self.begin_minute == self.end_minute)
        {
            return None;
        }
        let zone = now.time_zone();
        let initial = self.at(now);
        let mut current = now.clone();
        let mut offsets = zone.following(now.timestamp());
        loop {
            let local_edge = self.next_local_edge(&current)?;
            let Some(offset_edge) = offsets.next().map(|edge| edge.timestamp()) else {
                return Some(local_edge);
            };
            if local_edge < offset_edge {
                return Some(local_edge);
            }
            current = offset_edge.to_zoned_datetime(zone.clone());
            if self.at(&current) != initial {
                return Some(offset_edge);
            }
        }
    }

    fn next_local_edge(self, time: &ZonedDateTime) -> Option<Timestamp> {
        let (day, minute) = local_minute(time);
        let mut endpoints = [self.begin_minute, self.end_minute];
        endpoints.sort_unstable();
        let active = self.contains(day, minute);
        for offset in 0..=7 {
            let candidate_day = (day + offset) % 7;
            for candidate_minute in endpoints {
                let minutes = i64::from(offset) * i64::from(MINUTES_PER_DAY)
                    + i64::from(candidate_minute)
                    - i64::from(minute);
                if minutes > 0 && self.contains(candidate_day, candidate_minute) != active {
                    let delay = SignedDuration::new(
                        minutes * 60 - i64::from(time.second()),
                        -time.subsec_nanosecond(),
                    );
                    return time.timestamp().checked_add(delay).ok();
                }
            }
        }
        None
    }
}

fn local_minute(time: &ZonedDateTime) -> (u8, u16) {
    (
        time.weekday().to_sunday_zero_offset() as u8,
        time.hour() as u16 * 60 + time.minute() as u16,
    )
}

/// Persisted policy projected into the engine's B/s units.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpeedPolicy {
    /// The normal profile.
    pub normal: Limits,
    /// The alternative profile.
    pub alternative: Limits,
    /// Persistent mode used with scheduling disabled.
    pub manual_enabled: bool,
    /// The weekly schedule.
    pub schedule: SpeedSchedule,
}

/// Live mode, independent of engine snapshot versions.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpeedStatus {
    /// Whether the alternative profile is in effect.
    pub enabled: bool,
    /// Whether the schedule is enabled.
    pub scheduled: bool,
    /// Whether a temporary manual override is in effect.
    pub overridden: bool,
}

/// Runtime state owned by the host settings writer.
/// Copy before applying to an engine, then commit the candidate on success.
#[derive(Debug, Default, Clone, Copy)]
pub struct SpeedState {
    scheduled_active: bool,
    manual_override: Option<ManualOverride>,
    applied: Option<Limits>,
}

#[derive(Debug, Clone, Copy)]
struct ManualOverride {
    enabled: bool,
    expires_at: Option<Timestamp>,
}

impl SpeedState {
    /// The state and engine startup limits for a host that starts an engine now. An enabled
    /// schedule decides the mode; without a schedule, or if the local time is unknown, the
    /// saved manual mode does. The state records the limits as already applied, so the
    /// first reconcile sends nothing unless the effective pair has changed since.
    #[must_use]
    pub fn at_startup(policy: SpeedPolicy, now: Option<&ZonedDateTime>) -> (Self, Limits) {
        let mut state = Self {
            scheduled_active: policy.manual_enabled,
            ..Self::default()
        };
        state.reconcile(policy, false, now);
        let limits = state.effective_limits(policy);
        state.applied = Some(limits);
        (state, limits)
    }

    /// Re-evaluates the window at the supplied time. Without a local time, retain the
    /// last mode. A schedule edit clears any override immediately.
    pub fn reconcile(
        &mut self,
        policy: SpeedPolicy,
        schedule_changed: bool,
        now: Option<&ZonedDateTime>,
    ) {
        if (schedule_changed || !policy.schedule.enabled)
            && let Some(previous) = self.manual_override.take()
        {
            self.scheduled_active = previous.enabled;
        }
        if policy.schedule.enabled
            && let Some(now) = now
        {
            self.scheduled_active = policy.schedule.at(now);
            if self.manual_override.is_some_and(|manual| {
                manual
                    .expires_at
                    .is_some_and(|expiry| now.timestamp() >= expiry)
            }) {
                self.manual_override = None;
            }
        }
    }

    /// Reconciles a policy edit, then applies the explicit manual choice, if any.
    /// Hosts filter out unchanged mode echoes against their last published status.
    pub fn edit_policy(
        &mut self,
        previous: SpeedPolicy,
        next: &mut SpeedPolicy,
        explicit: Option<bool>,
        now: Option<&ZonedDateTime>,
    ) -> Result<(), String> {
        let schedule_changed = previous.schedule != next.schedule;
        if schedule_changed {
            let was_enabled = self.status(previous).enabled;
            if !next.schedule.enabled {
                next.manual_enabled = was_enabled;
            } else if now.is_none() {
                self.scheduled_active = was_enabled;
            }
        }
        self.reconcile(*next, schedule_changed, now);
        if let Some(enabled) = explicit {
            self.set_enabled(next, enabled, now)?;
        }
        Ok(())
    }

    /// Sets the persistent mode or installs a runtime override until the next switch.
    /// A scheduled manual change requires a local time to compute its expiry.
    pub fn set_enabled(
        &mut self,
        policy: &mut SpeedPolicy,
        enabled: bool,
        now: Option<&ZonedDateTime>,
    ) -> Result<(), String> {
        if enabled == self.status(*policy).enabled {
            return Ok(());
        }
        if policy.schedule.enabled {
            let now =
                now.ok_or("cannot change the scheduled speed mode without the local time zone")?;
            self.manual_override = Some(ManualOverride {
                enabled,
                expires_at: policy.schedule.next_transition(now),
            });
        } else {
            policy.manual_enabled = enabled;
        }
        Ok(())
    }

    /// Projects the effective mode and why it is active.
    #[must_use]
    pub fn status(self, policy: SpeedPolicy) -> SpeedStatus {
        SpeedStatus {
            enabled: if policy.schedule.enabled {
                self.manual_override
                    .map_or(self.scheduled_active, |manual| manual.enabled)
            } else {
                policy.manual_enabled
            },
            scheduled: policy.schedule.enabled,
            overridden: policy.schedule.enabled && self.manual_override.is_some(),
        }
    }

    /// Selects the engine's current pair of caps.
    #[must_use]
    pub fn effective_limits(self, policy: SpeedPolicy) -> Limits {
        if self.status(policy).enabled {
            policy.alternative
        } else {
            policy.normal
        }
    }

    /// Applies a different pair and remembers it only after the engine confirms it.
    pub async fn apply_limits_if_changed(
        &mut self,
        engine: &Engine,
        policy: SpeedPolicy,
    ) -> Result<(), String> {
        self.apply_with(policy, |limits| async move {
            engine
                .command(Command::SetLimits {
                    scope: LimitScope::Global,
                    limits,
                })
                .await
                .map(|_| ())
                .map_err(|error| error.message)
        })
        .await
    }

    async fn apply_with<E>(
        &mut self,
        policy: SpeedPolicy,
        apply: impl AsyncFnOnce(Limits) -> Result<(), E>,
    ) -> Result<(), E> {
        let limits = self.effective_limits(policy);
        if self.applied != Some(limits) {
            apply(limits).await?;
            self.applied = Some(limits);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
