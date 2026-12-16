use std::cell::Cell;

use jiff::tz::TimeZone;

use super::*;

fn schedule(begin_minute: u16, end_minute: u16, days: u8) -> SpeedSchedule {
    SpeedSchedule {
        enabled: true,
        begin_minute,
        end_minute,
        days,
    }
}

fn policy(schedule: SpeedSchedule) -> SpeedPolicy {
    SpeedPolicy {
        schedule,
        manual_enabled: false,
        normal: Limits::default(),
        alternative: Limits {
            download: Some(50_000),
            upload: Some(50_000),
        },
    }
}

fn utc(timestamp: &str) -> ZonedDateTime {
    timestamp
        .parse::<Timestamp>()
        .unwrap()
        .to_zoned_datetime(TimeZone::UTC)
}

#[test]
fn same_day_window_is_half_open() {
    let sunday = schedule(540, 1020, 1);
    assert!(!sunday.contains(0, 539));
    assert!(sunday.contains(0, 540));
    assert!(sunday.contains(0, 1019));
    assert!(!sunday.contains(0, 1020));
    assert!(!sunday.contains(1, 540));
}

#[test]
fn overnight_window_belongs_to_start_day() {
    let fri_sat = schedule(1320, 360, (1 << 5) | (1 << 6));
    assert!(!fri_sat.contains(5, 1319));
    assert!(fri_sat.contains(5, 1320));
    assert!(fri_sat.contains(6, 359));
    assert!(!fri_sat.contains(6, 360));
    assert!(fri_sat.contains(0, 359));
    assert!(!fri_sat.contains(0, 360));
}

#[test]
fn equal_endpoints_cover_one_day() {
    let monday = schedule(540, 540, 2);
    assert!(!monday.contains(1, 539));
    assert!(monday.contains(1, 540));
    assert!(monday.contains(2, 539));
    assert!(!monday.contains(2, 540));
    assert!(
        schedule(540, 540, 127)
            .next_transition(&utc("2026-03-29T00:00:00Z"))
            .is_none()
    );
}

#[test]
fn all_day_masks_match_weekly_reference() {
    const DAY: usize = 1440;
    for days in 0..=127 {
        for (start, end, duration) in [(540, 1020, 480), (1320, 360, 480), (540, 540, DAY)] {
            let schedule = schedule(start, end, days);
            let mut reference = [false; 7 * DAY];
            for day in 0..7 {
                if days & (1 << day) != 0 {
                    let start = day * DAY + usize::from(start);
                    for minute in start..start + duration {
                        reference[minute % (7 * DAY)] = true;
                    }
                }
            }
            for (minute, expected) in reference.into_iter().enumerate() {
                assert_eq!(
                    schedule.contains((minute / DAY) as u8, (minute % DAY) as u16),
                    expected,
                    "{schedule:?}, weekly minute {minute}",
                );
            }
        }
    }
}

#[test]
fn manual_override_expires_at_next_transition() {
    let mut policy = policy(schedule(540, 1020, 127));
    let mut state = SpeedState::default();
    let now = utc("2026-03-29T12:00:00Z");
    state.reconcile(policy, false, Some(&now));
    state.set_enabled(&mut policy, false, Some(&now)).unwrap();
    let before = utc("2026-03-29T16:59:59Z");
    state.reconcile(policy, false, Some(&before));
    assert_eq!(
        state.status(policy),
        SpeedStatus {
            enabled: false,
            scheduled: true,
            overridden: true
        }
    );
    let edge = utc("2026-03-29T17:00:00Z");
    state.reconcile(policy, false, Some(&edge));
    assert!(!state.status(policy).enabled);
    assert!(!state.status(policy).overridden);
}

#[test]
fn resume_across_two_edges_clears_override() {
    let mut policy = policy(schedule(540, 1020, 127));
    let mut state = SpeedState::default();
    let now = utc("2026-03-29T08:00:00Z");
    state.reconcile(policy, false, Some(&now));
    state.set_enabled(&mut policy, true, Some(&now)).unwrap();
    assert!(state.status(policy).enabled);
    state.reconcile(policy, false, Some(&utc("2026-03-29T21:00:00Z")));
    assert!(!state.status(policy).enabled);
    assert!(!state.status(policy).overridden);
}

#[test]
fn dst_gap_and_fold_follow_local_minutes() {
    let zone = TimeZone::get("Europe/Budapest").unwrap();
    let local = |timestamp: &str| {
        timestamp
            .parse::<Timestamp>()
            .unwrap()
            .to_zoned_datetime(zone.clone())
    };
    let skipped = schedule(130, 170, 127);
    let spring_before = local("2026-03-29T00:59:59Z");
    assert!(!skipped.at(&spring_before));
    assert!(!skipped.at(&local("2026-03-29T01:00:00Z")));
    assert_eq!(
        skipped.next_transition(&spring_before),
        Some(local("2026-03-30T00:10:00Z").timestamp())
    );
    let crossing = schedule(130, 190, 127);
    assert_eq!(
        crossing.next_transition(&spring_before),
        Some(local("2026-03-29T01:00:00Z").timestamp())
    );

    let first = local("2026-10-25T00:15:00Z");
    let second = local("2026-10-25T01:15:00Z");
    assert!(skipped.at(&first));
    assert!(skipped.at(&second));
    assert_eq!(
        skipped.next_transition(&first),
        Some(local("2026-10-25T00:50:00Z").timestamp())
    );
    let before_fold = local("2026-10-25T00:59:59Z");
    assert!(!skipped.at(&before_fold));
    assert_eq!(
        skipped.next_transition(&before_fold),
        Some(local("2026-10-25T01:10:00Z").timestamp())
    );
    assert_eq!(
        crossing.next_transition(&before_fold),
        Some(local("2026-10-25T01:00:00Z").timestamp())
    );
}

#[test]
fn speed_edit_keeps_override_and_schedule_edit_clears_it() {
    let mut policy = policy(schedule(540, 1020, 127));
    let mut state = SpeedState::default();
    let now = utc("2026-03-29T12:00:00Z");
    state.reconcile(policy, false, Some(&now));
    state.set_enabled(&mut policy, false, Some(&now)).unwrap();

    let mut edited = policy;
    edited.alternative.download = Some(0);
    state
        .edit_policy(policy, &mut edited, None, Some(&now))
        .unwrap();
    assert!(state.status(edited).overridden);

    let mut new_window = edited;
    new_window.schedule.end_minute = 900;
    state
        .edit_policy(edited, &mut new_window, None, Some(&now))
        .unwrap();
    assert!(!state.status(new_window).overridden);
    assert!(state.status(new_window).enabled);

    let mut off = new_window;
    off.schedule.enabled = false;
    state
        .edit_policy(new_window, &mut off, None, Some(&now))
        .unwrap();
    assert!(off.manual_enabled);
    assert!(state.status(off).enabled);
}

#[test]
fn unavailable_local_time_keeps_the_previous_mode() {
    let mut previous = policy(SpeedSchedule::default());
    previous.manual_enabled = true;
    let mut state = SpeedState::default();
    let mut scheduled = previous;
    scheduled.schedule.enabled = true;
    state
        .edit_policy(previous, &mut scheduled, None, None)
        .unwrap();
    assert!(state.status(scheduled).enabled);
    assert!(state.status(scheduled).scheduled);
    let evening = utc("2026-03-29T21:00:00Z");
    state.reconcile(scheduled, false, Some(&evening));
    assert!(!state.status(scheduled).enabled);
}

#[tokio::test]
async fn unchanged_policy_sends_no_command() {
    let mut state = SpeedState::default();
    let mut policy = policy(SpeedSchedule::default());
    policy.alternative = policy.normal;
    let calls = Cell::new(0);
    let apply = async |_| {
        calls.set(calls.get() + 1);
        Ok::<(), ()>(())
    };
    state.apply_with(policy, apply).await.unwrap();
    state.apply_with(policy, apply).await.unwrap();
    state.set_enabled(&mut policy, true, None).unwrap();
    state.apply_with(policy, apply).await.unwrap();
    assert!(state.status(policy).enabled);
    assert_eq!(calls.get(), 1);
}

#[tokio::test]
async fn failed_apply_does_not_commit_applied_limits() {
    let mut policy = policy(SpeedSchedule::default());
    let mut state = SpeedState::default();
    state
        .apply_with(policy, async |_| Ok::<(), &str>(()))
        .await
        .unwrap();
    state.set_enabled(&mut policy, true, None).unwrap();
    let result = state
        .apply_with(policy, async |_| Err("engine refused"))
        .await;
    assert_eq!(result, Err("engine refused"));
    assert_eq!(state.applied, Some(policy.normal));
    state
        .apply_with(policy, async |limits| {
            assert_eq!(limits, policy.alternative);
            Ok::<(), ()>(())
        })
        .await
        .unwrap();
    assert_eq!(state.applied, Some(policy.alternative));
}

#[tokio::test]
async fn startup_pair_follows_schedule_or_saved_mode_and_is_not_resent() {
    let mut manual = policy(SpeedSchedule::default());
    manual.manual_enabled = true;
    let (state, limits) = SpeedState::at_startup(manual, None);
    assert_eq!(limits, manual.alternative);
    assert_eq!(state.applied, Some(limits));

    // An enabled schedule decides, whatever the saved manual mode says.
    let mut scheduled = policy(schedule(540, 1020, EVERY_DAY));
    scheduled.manual_enabled = true;
    let inside = utc("2026-03-30T10:00:00Z");
    let outside = utc("2026-03-30T20:00:00Z");
    assert_eq!(
        SpeedState::at_startup(scheduled, Some(&inside)).1,
        scheduled.alternative
    );
    scheduled.manual_enabled = false;
    assert_eq!(
        SpeedState::at_startup(scheduled, Some(&outside)).1,
        scheduled.normal
    );

    // An unreadable zone falls back to the saved manual mode.
    scheduled.manual_enabled = true;
    let (mut state, limits) = SpeedState::at_startup(scheduled, None);
    assert_eq!(limits, scheduled.alternative);
    assert!(state.status(scheduled).enabled);

    // The first reconcile at the same time sends nothing.
    state.reconcile(scheduled, false, None);
    let calls = Cell::new(0);
    state
        .apply_with(scheduled, async |_| {
            calls.set(calls.get() + 1);
            Ok::<(), ()>(())
        })
        .await
        .unwrap();
    assert_eq!(calls.get(), 0);
}

#[test]
fn zoned_at_reads_named_zones() {
    let time = zoned_at(0, "UTC").unwrap();
    assert_eq!(time.timestamp().as_second(), 0);
    assert!(zoned_at(0, "No/Such_Zone").is_none());
}
