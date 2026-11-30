use std::collections::{HashMap, HashSet};
use std::time::Duration;

use proptest::prelude::*;

use super::*;
use crate::udp::MAX_SCRAPE_HASHES;

mod hybrid;
mod scrape;

const TIMEOUT: TrackerError = TrackerError::Timeout;

fn seconds(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

fn hash(number: u8) -> Id20 {
    Id20([number; 20])
}

fn url(raw: &str) -> Url {
    raw.parse().expect("valid test URL")
}

fn single(raw: &str) -> Vec<Vec<Url>> {
    vec![vec![url(raw)]]
}

fn config() -> SchedulerConfig {
    SchedulerConfig {
        scrape_interval: Duration::ZERO,
        ..Default::default()
    }
}

fn response(interval: u32, min_interval: Option<u32>) -> AnnounceResponse {
    AnnounceResponse {
        interval,
        min_interval,
        ..Default::default()
    }
}

fn due(scheduler: &mut AnnounceScheduler, now: Instant) -> AnnounceJob {
    scheduler.poll(now).expect("announce due")
}

#[test]
fn seeded_shuffle_and_successful_fallback_is_promoted() {
    let now = Instant::now();
    let id = hash(0);
    let tiers = vec![vec![
        url("https://a.example/announce"),
        url("https://b.example/announce"),
        url("https://c.example/announce"),
    ]];
    let initial = |seed| {
        let mut scheduler = AnnounceScheduler::new(config());
        assert!(scheduler.add_torrent(id, tiers.clone(), seed, now));
        due(&mut scheduler, now).url
    };
    let seed = 11;
    let initial_url = initial(seed);
    assert_eq!(initial_url, initial(seed));
    assert!((0..64).any(|seed| initial(seed) != initial_url));

    let mut scheduler = AnnounceScheduler::new(config());
    assert!(scheduler.add_torrent(id, tiers, seed, now));
    let first = due(&mut scheduler, now);
    assert_eq!(first.url, initial_url);
    assert!(scheduler.poll(now).is_none());
    scheduler.on_response(first, Err(&TIMEOUT), now);
    let fallback = due(&mut scheduler, now);
    let fallback_url = fallback.url.clone();
    assert_ne!(fallback_url, initial_url);
    scheduler.on_response(fallback, Ok(&response(600, None)), now);

    assert!(scheduler.poll(now + seconds(300)).is_none());
    let next = due(&mut scheduler, now + seconds(600));
    assert_eq!(next.url, fallback_url);
    assert_eq!(next.event, None);
}

#[test]
fn tier_fallback_and_completion_respect_whichever_minimum_is_larger() {
    let now = Instant::now();
    let primary = url("https://primary.example/announce");
    let fallback = url("udp://fallback.example:6969/announce");
    for (local_minimum, tracker_minimum) in [(300, 7200), (7200, 300)] {
        let id = hash(0);
        let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
            announce_to_all_tiers: false,
            min_interval: seconds(local_minimum),
            max_failures: 1,
            ..config()
        });
        assert!(scheduler.add_torrent(
            id,
            vec![vec![primary.clone()], vec![fallback.clone()]],
            0,
            now
        ));
        let first = due(&mut scheduler, now);
        assert_eq!(*first.url, primary);
        assert!(scheduler.poll(now).is_none());
        // Permanently disable the primary tier in this run to keep the assertion
        // focused on the fallback tracker's own announce floor.
        scheduler.on_response(first, Err(&TIMEOUT), now);
        let second = due(&mut scheduler, now);
        assert_eq!(*second.url, fallback);
        assert!(scheduler.poll(now).is_none());
        scheduler.on_response(second, Ok(&response(60, Some(tracker_minimum))), now);
        assert_eq!(scheduler.next_deadline(), Some(now + seconds(7200)));
        scheduler.set_state(id, TorrentState::Completed, now + seconds(1));
        assert!(scheduler.poll(now + seconds(7199)).is_none());
        let completed = due(&mut scheduler, now + seconds(7200));
        assert_eq!(*completed.url, fallback);
        assert_eq!(completed.event, Some(Event::Completed));
    }
}

#[test]
fn multiple_successes_keep_move_to_front_order_when_a_tier_is_rescheduled() {
    let now = Instant::now();
    let id = hash(0);
    let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
        announce_to_all_trackers: true,
        ..config()
    });
    assert!(scheduler.add_torrent(
        id,
        vec![vec![
            url("https://a.example/announce"),
            url("https://b.example/announce"),
            url("https://c.example/announce"),
        ]],
        0,
        now,
    ));
    let first = due(&mut scheduler, now);
    let second = due(&mut scheduler, now);
    let third = due(&mut scheduler, now);
    let expected = [first.url.clone(), third.url.clone(), second.url.clone()];
    for job in [second, third, first] {
        scheduler.on_response(job, Ok(&response(600, None)), now);
    }

    scheduler.force_reannounce(id, now);
    for url in expected {
        assert_eq!(due(&mut scheduler, now + seconds(300)).url, url);
    }
    assert!(scheduler.poll(now + seconds(300)).is_none());
}

#[test]
fn tiers_and_trackers_can_be_selected_independently() {
    let now = Instant::now();
    let id = hash(0);
    let tiers = vec![
        vec![
            url("https://a.example/announce"),
            url("udp://a.example:8000/announce"),
        ],
        vec![
            url("https://b.example/announce"),
            url("https://c.example/announce"),
        ],
    ];

    for (all_tiers, all_trackers, expected) in [
        (false, false, 1),
        (true, false, 2),
        (false, true, 2),
        (true, true, 4),
    ] {
        let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
            announce_to_all_tiers: all_tiers,
            announce_to_all_trackers: all_trackers,
            ..config()
        });
        assert!(scheduler.add_torrent(id, tiers.clone(), 0, now));
        let first = due(&mut scheduler, now);
        assert_eq!(first.url.scheme(), "udp");
        let mut jobs = vec![first];
        while let Some(job) = scheduler.poll(now) {
            jobs.push(job);
        }
        assert_eq!(jobs.len(), expected);
        if !all_tiers {
            assert!(
                jobs.iter()
                    .all(|job| job.url.host_str() == Some("a.example"))
            );
            for job in jobs {
                scheduler.on_response(job, Err(&TIMEOUT), now);
            }
            let next = due(&mut scheduler, now);
            assert_eq!(next.url.host_str() == Some("a.example"), !all_trackers);
        }
    }
}

#[test]
fn tracker_limit_keeps_the_first_distinct_supported_endpoints() {
    let now = Instant::now();
    let tiers = vec![
        vec![
            url("ftp://ignored.example/announce"),
            url("udp://a.example:6969/announce"),
        ],
        vec![
            url("udp://a.example:6969/duplicate"),
            url("https://b.example/announce"),
            url("https://c.example/announce"),
        ],
        vec![url("https://d.example/announce")],
    ];
    for limit in [0, 2] {
        let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
            announce_to_all_trackers: true,
            max_trackers_per_torrent: limit,
            http_limit: 1,
            ..config()
        });
        assert!(scheduler.add_torrent(hash(0), tiers.clone(), 0, now));
        let mut endpoints = Vec::new();
        while let Some(job) = scheduler.poll(now) {
            endpoints.push(job.url.clone());
            scheduler.on_response(job, Ok(&response(600, None)), now);
        }
        let expected = [&tiers[0][1], &tiers[1][1]];
        assert!(
            endpoints
                .iter()
                .map(Arc::as_ref)
                .eq(expected[..limit].iter().copied())
        );
    }
}

#[test]
fn lower_tier_is_used_only_until_a_higher_tier_recovers() {
    let now = Instant::now();
    let id = hash(0);
    for force in [false, true] {
        let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
            announce_to_all_tiers: false,
            ..config()
        });
        assert!(scheduler.add_torrent(
            id,
            vec![
                vec![url("https://a.example/announce")],
                vec![url("https://b.example/announce")]
            ],
            0,
            now
        ));
        let primary = due(&mut scheduler, now);
        scheduler.on_response(primary, Err(&TIMEOUT), now);
        let backup = due(&mut scheduler, now);
        assert_eq!(backup.url.host_str(), Some("b.example"));
        if force {
            scheduler.force_reannounce(id, now);
        }
        let later = now + seconds(301);
        assert!(scheduler.poll(later).is_none());
        scheduler.on_response(backup, Ok(&response(1200, None)), later);
        let primary = due(&mut scheduler, later);
        assert_eq!(primary.url.host_str(), Some("a.example"));
        scheduler.on_response(primary, Ok(&response(1800, None)), later);
        assert!(scheduler.poll(now + seconds(1800)).is_none());
    }
}

#[test]
fn lifecycle_events_and_regular_announces() {
    let now = Instant::now();
    let id = hash(0);
    let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
        num_want: Some(80),
        ..config()
    });
    assert!(scheduler.add_torrent(id, single("https://a.example/announce"), 0, now));
    let started = due(&mut scheduler, now);
    assert_eq!(started.event, Some(Event::Started));
    assert_eq!(started.num_want, Some(80));
    scheduler.on_response(started, Ok(&response(1200, Some(450))), now);

    scheduler.set_state(id, TorrentState::Completed, now + seconds(10));
    scheduler.set_state(id, TorrentState::Completed, now + seconds(12));
    assert_eq!(scheduler.next_deadline(), Some(now + seconds(450)));
    assert!(scheduler.poll(now + seconds(449)).is_none());
    let completed = due(&mut scheduler, now + seconds(450));
    assert_eq!(completed.event, Some(Event::Completed));
    scheduler.on_response(completed, Ok(&response(100, None)), now + seconds(450));

    assert_eq!(scheduler.next_deadline(), Some(now + seconds(750)));
    let regular = due(&mut scheduler, now + seconds(750));
    assert_eq!(regular.event, None);
    scheduler.on_response(regular, Ok(&response(1200, None)), now + seconds(750));

    scheduler.set_state(id, TorrentState::Paused, now + seconds(751));
    scheduler.set_state(id, TorrentState::Paused, now + seconds(751));
    let stopped = due(&mut scheduler, now + seconds(751));
    assert_eq!(stopped.event, Some(Event::Stopped));
    assert_eq!(stopped.num_want, Some(0));
    assert_eq!(stopped.deadline, Some(now + seconds(754)));
    assert!(scheduler.poll(now + seconds(751)).is_none());
    scheduler.on_response(stopped, Err(&TIMEOUT), now + seconds(752));

    scheduler.set_state(id, TorrentState::Seeding, now + seconds(752));
    assert_eq!(scheduler.next_deadline(), Some(now + seconds(1050)));
    let resumed = due(&mut scheduler, now + seconds(1050));
    assert_eq!(resumed.event, Some(Event::Started));
    scheduler.on_response(resumed, Ok(&response(1200, None)), now + seconds(1050));
    scheduler.force_reannounce(id, now + seconds(1051));
    let regular = due(&mut scheduler, now + seconds(1350));
    assert_eq!(regular.event, None);
    scheduler.on_response(regular, Ok(&response(1200, None)), now + seconds(1350));
    scheduler.remove_torrent(id, now + seconds(1351));
    scheduler.remove_torrent(id, now + seconds(1351));
    let stopped = due(&mut scheduler, now + seconds(1351));
    assert_eq!(stopped.event, Some(Event::Stopped));
    scheduler.on_response(stopped, Ok(&response(0, None)), now + seconds(1351));
    assert!(scheduler.next_deadline().is_none());
}

#[test]
fn completion_before_first_announce_still_sends_started_first() {
    let now = Instant::now();
    let id = hash(0);
    let mut scheduler = AnnounceScheduler::new(config());
    assert!(scheduler.add_torrent(id, single("https://a.example/announce"), 0, now));
    scheduler.set_state(id, TorrentState::Completed, now);
    let started = due(&mut scheduler, now);
    assert_eq!(started.event, Some(Event::Started));
    scheduler.on_response(started, Ok(&response(1800, None)), now);
    let completed = due(&mut scheduler, now + seconds(300));
    assert_eq!(completed.event, Some(Event::Completed));
    scheduler.on_response(completed, Err(&TIMEOUT), now + seconds(300));
    assert_eq!(due(&mut scheduler, now + seconds(600)).event, None);
}

#[test]
fn failed_started_is_retried_with_started() {
    let now = Instant::now();
    let mut scheduler = AnnounceScheduler::new(config());
    assert!(scheduler.add_torrent(hash(0), single("https://a.example/announce"), 0, now));
    let started = due(&mut scheduler, now);
    assert_eq!(started.event, Some(Event::Started));
    scheduler.on_response(started, Err(&TrackerError::Failure("rejected".into())), now);

    let retry = scheduler.next_deadline().expect("scheduled retry");
    assert_eq!(due(&mut scheduler, retry).event, Some(Event::Started));
}

#[test]
fn successful_started_is_followed_by_a_regular_announce() {
    let now = Instant::now();
    let mut scheduler = AnnounceScheduler::new(config());
    assert!(scheduler.add_torrent(hash(0), single("https://a.example/announce"), 0, now));
    let started = due(&mut scheduler, now);
    assert_eq!(started.event, Some(Event::Started));
    scheduler.on_response(started, Ok(&response(600, None)), now);

    assert_eq!(scheduler.next_deadline(), Some(now + seconds(600)));
    assert_eq!(due(&mut scheduler, now + seconds(600)).event, None);
}

#[test]
fn cancelled_started_skips_stopped_and_is_retried_after_resume() {
    let now = Instant::now();
    let id = hash(0);
    let mut scheduler = AnnounceScheduler::new(config());
    assert!(scheduler.add_torrent(id, single("https://a.example/announce"), 0, now));
    let started = due(&mut scheduler, now);
    assert_eq!(started.event, Some(Event::Started));

    let paused = now + seconds(1);
    scheduler.set_state(id, TorrentState::Paused, paused);
    assert!(scheduler.poll(paused).is_none());
    let cancelled = TrackerError::Network("announce cancelled".into());
    scheduler.on_response(started, Err(&cancelled), paused);
    assert!(scheduler.poll(paused).is_none());
    assert!(scheduler.next_deadline().is_none());

    scheduler.set_state(id, TorrentState::Downloading, paused);
    assert_eq!(scheduler.next_deadline(), Some(now + seconds(300)));
    assert_eq!(
        due(&mut scheduler, now + seconds(300)).event,
        Some(Event::Started)
    );
}

#[test]
fn resuming_during_a_stop_window_preserves_the_registration_order() {
    let now = Instant::now();
    let id = hash(0);
    let mut scheduler = AnnounceScheduler::new(config());
    assert!(scheduler.add_torrent(
        id,
        vec![vec![
            url("https://a.example/announce"),
            url("https://b.example/announce")
        ]],
        0,
        now
    ));
    let started = due(&mut scheduler, now);
    let endpoint = started.url.clone();
    scheduler.set_state(id, TorrentState::Paused, now);
    scheduler.set_state(id, TorrentState::Seeding, now);
    assert!(scheduler.poll(now).is_none());
    scheduler.on_response(started, Ok(&response(1200, None)), now);
    let stopped = due(&mut scheduler, now);
    assert_eq!(stopped.event, Some(Event::Stopped));
    assert_eq!(stopped.url, endpoint);
    assert!(scheduler.poll(now).is_none());
    scheduler.on_response(stopped, Err(&TIMEOUT), now);
    let resumed = due(&mut scheduler, now + seconds(300));
    assert_eq!(resumed.event, Some(Event::Started));
    assert_eq!(resumed.url, endpoint);
    scheduler.on_response(resumed, Ok(&response(1200, None)), now + seconds(300));
    assert_eq!(due(&mut scheduler, now + seconds(1500)).event, None);
}

#[test]
fn late_announce_after_stop_expiration_waits_only_for_the_minimum_to_restart() {
    let now = Instant::now();
    let id = hash(0);
    let mut scheduler = AnnounceScheduler::new(config());
    assert!(scheduler.add_torrent(id, single("https://a.example/announce"), 0, now));
    let started = due(&mut scheduler, now);
    assert_eq!(started.event, Some(Event::Started));
    scheduler.set_state(id, TorrentState::Paused, now + seconds(1));
    scheduler.set_state(id, TorrentState::Downloading, now + seconds(2));
    assert!(scheduler.poll(now + seconds(4)).is_none());

    let received = now + seconds(5);
    scheduler.on_response(started, Ok(&response(7200, Some(300))), received);
    assert_eq!(scheduler.next_deadline(), Some(received + seconds(300)));
    assert!(scheduler.poll(received + seconds(299)).is_none());
    assert_eq!(
        due(&mut scheduler, received + seconds(300)).event,
        Some(Event::Started)
    );
}

#[test]
fn stopped_response_raises_the_minimum_before_or_after_resume() {
    let now = Instant::now();
    let id = hash(0);
    for resume_before_response in [false, true] {
        let mut scheduler = AnnounceScheduler::new(config());
        assert!(scheduler.add_torrent(id, single("https://a.example/announce"), 0, now));
        let started = due(&mut scheduler, now);
        scheduler.on_response(started, Ok(&response(7200, Some(300))), now);

        let paused = now + seconds(301);
        scheduler.set_state(id, TorrentState::Paused, paused);
        let stopped = due(&mut scheduler, paused);
        assert_eq!(stopped.event, Some(Event::Stopped));
        if resume_before_response {
            scheduler.set_state(id, TorrentState::Downloading, paused);
            assert!(scheduler.poll(paused).is_none());
        }
        let received = paused + seconds(1);
        scheduler.on_response(stopped, Ok(&response(7200, Some(900))), received);
        if !resume_before_response {
            scheduler.set_state(id, TorrentState::Downloading, received);
        }

        assert_eq!(scheduler.next_deadline(), Some(received + seconds(900)));
        assert!(scheduler.poll(received + seconds(899)).is_none());
        assert_eq!(
            due(&mut scheduler, received + seconds(900)).event,
            Some(Event::Started)
        );
    }
}

#[test]
fn removal_expires_blocked_stops_and_late_results_release_the_slot() {
    let now = Instant::now();
    let id = hash(0);
    let tiers = single("https://a.example/announce");
    let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
        per_host_limit: 1,
        ..config()
    });
    assert!(scheduler.add_torrent(id, tiers.clone(), 0, now));
    let first = due(&mut scheduler, now);
    scheduler.remove_torrent(id, now);
    assert_eq!(scheduler.next_deadline(), Some(now + seconds(3)));
    assert!(scheduler.poll(now + seconds(3)).is_none());
    assert!(scheduler.next_deadline().is_none());
    assert!(!scheduler.add_torrent(id, tiers.clone(), 0, now + seconds(3)));

    scheduler.on_response(first.clone(), Ok(&response(60, None)), now + seconds(3));
    assert!(scheduler.add_torrent(id, tiers, 0, now + seconds(3)));
    let next = due(&mut scheduler, now + seconds(3));
    scheduler.on_response(first, Err(&TIMEOUT), now + seconds(3));
    assert!(scheduler.next_deadline().is_none());
    scheduler.on_response(next, Ok(&response(60, None)), now + seconds(3));
    assert_eq!(scheduler.next_deadline(), Some(now + seconds(303)));
}

#[test]
fn stops_pending_until_the_host_limit_lets_the_stop_out() {
    let now = Instant::now();
    let tiers = single("https://a.example/announce");
    let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
        per_host_limit: 1,
        ..config()
    });
    for i in 0..2 {
        assert!(scheduler.add_torrent(hash(i), tiers.clone(), 0, now));
        let started = due(&mut scheduler, now);
        scheduler.on_response(started, Ok(&response(600, None)), now);
    }
    assert!(!scheduler.stops_pending(hash(0)));
    scheduler.remove_torrent(hash(0), now);
    scheduler.remove_torrent(hash(1), now);
    assert!(scheduler.stops_pending(hash(0)) && scheduler.stops_pending(hash(1)));
    let first = due(&mut scheduler, now);
    assert_eq!(first.event, Some(Event::Stopped));
    let (sent, held) = if first.torrent == hash(0) {
        (hash(0), hash(1))
    } else {
        (hash(1), hash(0))
    };
    // The dispatched stop is the caller's to track; the other waits for the host slot.
    assert!(!scheduler.stops_pending(sent));
    assert!(scheduler.stops_pending(held));
    assert!(scheduler.poll(now).is_none());
    scheduler.on_response(first, Ok(&response(600, None)), now);
    let second = due(&mut scheduler, now);
    assert_eq!((second.torrent, second.event), (held, Some(Event::Stopped)));
    assert!(!scheduler.stops_pending(held));
}

#[test]
fn stopped_has_priority_over_overdue_regular_jobs() {
    let now = Instant::now();
    let mut scheduler = AnnounceScheduler::new(config());
    assert!(scheduler.add_torrent(hash(0), single("https://a.example/announce"), 0, now));
    let first = due(&mut scheduler, now);
    scheduler.on_response(first, Ok(&response(600, None)), now);
    assert!(scheduler.add_torrent(hash(1), single("https://a.example/announce"), 0, now));
    scheduler.set_state(hash(0), TorrentState::Paused, now + seconds(1));
    let stopped = due(&mut scheduler, now + seconds(1));
    assert_eq!(stopped.event, Some(Event::Stopped));
    assert_eq!(stopped.torrent, hash(0));
    assert_eq!(due(&mut scheduler, now + seconds(1)).torrent, hash(1));
}

#[test]
fn forced_announces_honor_both_minimums_even_when_requested_in_flight() {
    let start = Instant::now();
    let id = hash(1);
    let mut scheduler = AnnounceScheduler::new(config());
    assert!(scheduler.add_torrent(id, single("https://a.example/announce"), 0, start));
    let job = due(&mut scheduler, start);
    scheduler.force_reannounce(id, start + seconds(1));
    scheduler.on_response(job, Ok(&response(1800, Some(480))), start + seconds(2));
    assert_eq!(scheduler.next_deadline(), Some(start + seconds(482)));
    assert!(scheduler.poll(start + seconds(481)).is_none());
    let job = due(&mut scheduler, start + seconds(482));
    scheduler.on_response(job, Ok(&response(1800, Some(5))), start + seconds(482));
    assert_eq!(scheduler.next_deadline(), Some(start + seconds(2282)));
    scheduler.force_reannounce(id, start + seconds(483));
    assert_eq!(scheduler.next_deadline(), Some(start + seconds(782)));
}

#[test]
fn seeded_backoff_has_bounded_jitter_and_reported_errors_wait_longer() {
    let start = Instant::now();
    let run = |seed, error: &TrackerError, bases: &[u64]| {
        let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
            min_interval: Duration::ZERO,
            max_failures: 20,
            ..config()
        });
        assert!(scheduler.add_torrent(hash(0), single("udp://a.example:8000"), seed, start));
        let mut now = start;
        let mut delays = Vec::new();
        for &base in bases {
            let next = due(&mut scheduler, now);
            scheduler.on_response(next, Err(error), now);
            let deadline = scheduler.next_deadline().expect("scheduled retry");
            let delay = deadline.duration_since(now);
            assert!(delay >= seconds(base));
            assert!(delay <= seconds((base + base / 4).min(3600)));
            delays.push(delay);
            now = deadline;
        }
        delays
    };
    let transport = [60, 120, 240, 480, 960, 1920, 3600, 3600];
    assert_eq!(run(77, &TIMEOUT, &transport), run(77, &TIMEOUT, &transport));
    assert_ne!(run(77, &TIMEOUT, &transport), run(78, &TIMEOUT, &transport));
    run(
        0,
        &TrackerError::Failure("unregistered".into()),
        &[600, 1200, 2400, 3600, 3600],
    );
}

#[test]
fn disable_after_consecutive_failures_and_revive_with_force() {
    let start = Instant::now();
    let id = hash(0);
    let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
        max_failures: 2,
        ..config()
    });
    assert!(scheduler.add_torrent(id, single("https://a.example/announce"), 0, start));
    let first = due(&mut scheduler, start);
    assert_eq!(first.event, Some(Event::Started));
    scheduler.on_response(first, Err(&TIMEOUT), start);
    let next = due(&mut scheduler, start + seconds(300));
    assert_eq!(next.event, Some(Event::Started));
    scheduler.on_response(next, Ok(&response(300, Some(400))), start + seconds(300));
    for time in [700, 1100] {
        let next = due(&mut scheduler, start + seconds(time));
        scheduler.on_response(next, Err(&TIMEOUT), start + seconds(time));
    }
    assert!(scheduler.next_deadline().is_none());
    scheduler.force_reannounce(id, start + seconds(1101));
    assert_eq!(scheduler.next_deadline(), Some(start + seconds(1500)));
    assert!(scheduler.poll(start + seconds(1499)).is_none());
    assert!(scheduler.poll(start + seconds(1500)).is_some());
}

#[test]
fn global_http_cap_is_50_and_saturated_hosts_do_not_block_other_transports() {
    let now = Instant::now();
    let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
        http_limit: 100,
        udp_limit: 2,
        per_host_limit: 1,
        ..config()
    });
    assert!(scheduler.add_torrent(hash(0), single("https://same.example/announce"), 0, now));
    let head = due(&mut scheduler, now);
    assert!(scheduler.add_torrent(hash(1), single("udp://SAME.example.:8000"), 0, now));
    for id in 2..70 {
        assert!(scheduler.add_torrent(
            hash(id),
            single(&format!("https://{id}.example/announce")),
            0,
            now
        ));
    }
    for id in 70..73 {
        assert!(scheduler.add_torrent(
            hash(id),
            single(&format!("udp://{id}.example:8000")),
            0,
            now
        ));
    }
    for _ in 1..50 {
        assert_eq!(due(&mut scheduler, now).url.scheme(), "https");
    }
    for id in 70..72 {
        assert_eq!(due(&mut scheduler, now).torrent, hash(id));
    }
    assert!(scheduler.next_deadline().is_none());
    scheduler.on_response(head, Ok(&response(600, None)), now);
    assert_eq!(due(&mut scheduler, now).torrent, hash(51));
    assert!(scheduler.poll(now).is_none());
}

#[test]
fn scrape_batches_align_staggered_enrollment_and_keep_credentials_separate() {
    let now = Instant::now();
    let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
        scrape_interval: seconds(1800),
        ..Default::default()
    });
    for id in 0..153 {
        let instant = now + seconds(u64::from(id));
        let raw = if id < 150 {
            "https://a.example/announce?token=a"
        } else {
            "https://a.example/announce?token=b"
        };
        scheduler.add_torrent(hash(id), single(raw), u64::from(id), instant);
        let job = due(&mut scheduler, instant);
        scheduler.on_response(job, Ok(&response(3600, None)), instant);
    }
    scheduler.set_state(hash(0), TorrentState::Paused, now + seconds(152));
    assert!(scheduler.poll_scrape(now + seconds(1799)).is_none());
    let mut all = HashSet::new();
    for expected in [
        MAX_SCRAPE_HASHES,
        MAX_SCRAPE_HASHES,
        149 - 2 * MAX_SCRAPE_HASHES,
    ] {
        let batch = scheduler
            .poll_scrape(now + seconds(1800))
            .expect("first endpoint scrape");
        assert_eq!(batch.url.query(), Some("token=a"));
        assert_eq!(batch.info_hashes.len(), expected);
        assert!(batch.info_hashes.into_iter().all(|hash| all.insert(hash)));
    }
    assert_eq!(all, (1..150).map(hash).collect());
    assert!(scheduler.poll_scrape(now + seconds(1949)).is_none());
    let batch = scheduler
        .poll_scrape(now + seconds(1950))
        .expect("second endpoint scrape");
    assert_eq!(batch.url.query(), Some("token=b"));
    assert_eq!(batch.info_hashes, [hash(150), hash(151), hash(152)]);
    assert!(scheduler.poll_scrape(now + seconds(3599)).is_none());
    assert_eq!(
        scheduler
            .poll_scrape(now + seconds(3600))
            .expect("recurring scrape")
            .info_hashes
            .len(),
        MAX_SCRAPE_HASHES
    );
}

#[test]
fn duplicate_udp_endpoints_are_deduplicated_and_scraped_together() {
    let now = Instant::now();
    let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
        announce_to_all_trackers: true,
        ..Default::default()
    });
    let first = url("udp://A.example.:6969/announce?foo");
    let second = url("udp://a.example:6969/other");
    assert!(scheduler.add_torrent(
        hash(0),
        vec![vec![first.clone()], vec![second.clone()]],
        0,
        now
    ));
    assert!(scheduler.add_torrent(hash(1), vec![vec![second]], 0, now));
    for _ in 0..2 {
        let job = due(&mut scheduler, now);
        scheduler.on_response(job, Ok(&response(3600, None)), now);
    }
    assert!(scheduler.poll(now).is_none());
    let batch = scheduler
        .poll_scrape(now + seconds(3600))
        .expect("shared UDP scrape");
    assert_eq!(batch.url.as_str(), "udp://a.example:6969/");
    assert_eq!(batch.info_hashes, [hash(0), hash(1)]);
    let first = crate::ScrapeEntry {
        complete: 3,
        incomplete: 7,
        downloaded: 11,
    };
    let second = crate::ScrapeEntry {
        complete: 13,
        incomplete: 17,
        downloaded: 19,
    };
    let sent_at = now + seconds(3600);
    let observed_at = sent_at + seconds(1);
    scheduler.on_scrape_response(
        batch,
        sent_at,
        Ok(&crate::ScrapeResponse {
            entries: vec![(hash(1), second), (hash(0), first)],
            min_request_interval: None,
        }),
        observed_at,
    );
    for (id, entry) in [(hash(0), first), (hash(1), second)] {
        assert_eq!(
            scheduler.scrape_state(id).next().expect("tracker").sample,
            Some(ScrapeSample {
                counts: ScrapeCounts::Scrape(entry),
                observed_at,
            })
        );
    }
}

proptest! {
    #[test]
    fn announce_limits_and_minimum_hold_across_interleaved_events(
        actions in prop::collection::vec((0u8..8, 0u8..20, 0u32..160, 0u64..100), 30..140),
        http_limit in 1usize..6,
        udp_limit in 1usize..5,
        per_host_limit in 1usize..4,
        all_tiers in any::<bool>(),
        all_trackers in any::<bool>(),
    ) {
        let mut now = Instant::now();
        let min_interval = seconds(20);
        let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
            announce_to_all_tiers: all_tiers,
            announce_to_all_trackers: all_trackers,
            http_limit,
            udp_limit,
            per_host_limit,
            min_interval,
            max_failures: 2,
            ..config()
        });
        let mut pending: Vec<AnnounceJob> = Vec::new();
        let mut earliest = HashMap::new();
        let mut known_minimum = HashMap::new();
        let mut registrations = HashSet::new();
        for (action, id, tracker_min, advance) in actions {
            now += seconds(advance);
            let id = hash(id);
            match action {
                0 => {
                    let tier = |prefix| vec![
                        url(&format!("http://{prefix}.example/announce")),
                        url(&format!("udp://{prefix}.example:8000")),
                    ];
                    if scheduler.add_torrent(id, vec![tier("a"), tier("b")], advance, now) {
                        earliest.retain(|(torrent, _), _| *torrent != id);
                        known_minimum.retain(|(torrent, _), _| *torrent != id);
                        registrations.retain(|(torrent, _)| *torrent != id);
                    }
                }
                1 => scheduler.remove_torrent(id, now),
                2 => scheduler.force_reannounce(id, now),
                3 => scheduler.set_state(id, TorrentState::Paused, now),
                4 => scheduler.set_state(id, TorrentState::Completed, now),
                5 => scheduler.set_state(id, TorrentState::Downloading, now),
                _ if !pending.is_empty() => {
                    let index = usize::try_from(tracker_min).expect("small test input") % pending.len();
                    let job = pending.swap_remove(index);
                    if action == 6 {
                        let key = (job.torrent, job.url.clone());
                        if job.event == Some(Event::Started) {
                            registrations.insert(key.clone());
                        }
                        let min = min_interval.max(seconds(u64::from(tracker_min)));
                        known_minimum.insert(key.clone(), min);
                        let deadline = if job.event == Some(Event::Stopped) {
                            earliest.get(&key).copied().unwrap_or(now).max(now + min)
                        } else {
                            now + min
                        };
                        earliest.insert(key, deadline);
                        scheduler.on_response(job, Ok(&response(tracker_min / 2, Some(tracker_min))), now);
                    } else {
                        scheduler.on_response(job, Err(&TIMEOUT), now);
                    }
                }
                _ => {}
            }
            while let Some(job) = scheduler.poll(now) {
                let key = (job.torrent, job.url.clone());
                prop_assert!(pending.iter().all(|other| other.torrent != job.torrent || other.url != job.url));
                match job.event {
                    Some(Event::Started) => { registrations.remove(&key); }
                    Some(Event::Stopped) => prop_assert!(registrations.remove(&key)),
                    _ => prop_assert!(registrations.contains(&key)),
                }
                if job.event == Some(Event::Stopped) {
                    prop_assert!(job.deadline.is_some_and(|deadline| now < deadline));
                } else {
                    prop_assert!(earliest.get(&key).is_none_or(|deadline| now >= *deadline));
                    let min = known_minimum.get(&key).copied().unwrap_or(min_interval);
                    earliest.insert(key, now + min);
                }
                pending.push(job);
                prop_assert!(pending.iter().filter(|job| job.url.scheme() == "http").count() <= http_limit);
                prop_assert!(pending.iter().filter(|job| job.url.scheme() == "udp").count() <= udp_limit);
                for host in ["a.example", "b.example"] {
                    prop_assert!(pending.iter().filter(|job| job.url.host_str() == Some(host)).count() <= per_host_limit);
                }
            }
        }
    }
}

#[test]
fn metadata_limits_bound_scan_before_deduplication() {
    let now = Instant::now();
    let endpoint = url("https://example.com/announce");
    let limits = MetadataLimits {
        tiers: 2,
        urls: 2,
        url_bytes: endpoint.as_str().len(),
    };
    let test = |tiers, expected| {
        let mut scheduler = AnnounceScheduler::new_with_metadata_limits(config(), limits);
        assert!(scheduler.add_torrent(hash(0), tiers, 0, now));
        assert_eq!(scheduler.poll(now).is_some(), expected);
    };
    test(vec![vec![], vec![endpoint.clone()]], true);
    test(vec![vec![], vec![], vec![endpoint.clone()]], false);
    let too_long = url("https://example.com/announceX");
    test(vec![vec![too_long.clone(), endpoint.clone()]], true);
    test(
        vec![vec![too_long.clone(), too_long, endpoint.clone()]],
        false,
    );
    test(vec![vec![url("https://example.com/announc")]], true);
    test(vec![vec![url("https://example.com/announceX")]], false);
}

#[test]
fn default_tracker_admission_caps_distinct_endpoints_at_128() {
    let now = Instant::now();
    for count in [127, 128, 129] {
        let mut scheduler = AnnounceScheduler::new(SchedulerConfig::default());
        let tiers = vec![
            (0..count)
                .map(|i| url(&format!("https://t{i}.example/announce")))
                .collect(),
        ];
        assert!(scheduler.add_torrent(hash(0), tiers, 0, now));
        assert_eq!(scheduler.tracker_views(hash(0)).len(), count.min(128));
    }
}

#[test]
fn tracker_views_follow_tiers_and_schedule_only_the_selected_tracker() {
    let now = Instant::now();
    let id = hash(9);
    // The session's mode: BEP 12 fallback, one working tracker per tier.
    let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
        announce_to_all_tiers: false,
        announce_to_all_trackers: false,
        ..config()
    });
    assert!(scheduler.tracker_views(id).is_empty());
    let tiers = vec![
        vec![url("https://a.example/announce")],
        vec![url("https://b.example/announce")],
    ];
    assert!(scheduler.add_torrent(id, tiers, 1, now));

    // Before the first announce: tier 0 is due now, tier 1 is on standby.
    let views = scheduler.tracker_views(id);
    assert_eq!(views.len(), 2);
    assert_eq!((views[0].tier, views[1].tier), (0, 1));
    assert_eq!(views[0].next, Some(now));
    assert_eq!(views[1].next, None);
    assert!(!views[0].registered && !views[0].in_flight);

    let job = due(&mut scheduler, now);
    assert!(scheduler.tracker_views(id)[0].in_flight);
    scheduler.on_response(job, Ok(&response(1800, None)), now);
    let views = scheduler.tracker_views(id);
    assert!(views[0].registered && !views[0].in_flight && views[0].failures == 0);
    assert_eq!(views[0].next, Some(now + seconds(1800)));
    assert_eq!(views[1].next, None);
}
