use nt_core::Id32;

use super::*;
use crate::{ScrapeEntry, ScrapeResponse};

const V1: Id20 = Id20([1; 20]);
const V2: Id20 = Id20([2; 20]);
const HYBRID: InfoHash = InfoHash::Hybrid {
    v1: V1,
    v2: Id32([
        2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3,
        3, 3,
    ]),
};
const PRIMARY: &str = "https://primary.example/announce";
const OTHER: &str = "https://other.example/announce";

#[test]
fn joining_v1_keeps_the_v2_handle_and_inflight_registration() {
    let now = Instant::now();
    let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
        min_interval: Duration::ZERO,
        ..config()
    });
    let tiers = vec![vec![url(PRIMARY)]];
    assert!(scheduler.add_torrent_with_info_hash(
        InfoHash::V2(HYBRID.v2().unwrap()),
        tiers,
        0,
        now
    ));
    let original = due(&mut scheduler, now);
    assert_eq!(original.swarm_id(), V2);
    let key = original.request(hash(0), 6881).key;
    assert!(scheduler.join_hybrid_swarm(V2, HYBRID, 1, now));
    assert!(!scheduler.join_hybrid_swarm(V2, HYBRID, 2, now));
    let reply = AnnounceResponse {
        tracker_id: Some("v2-session".to_owned()),
        ..response(600, None)
    };
    assert_eq!(
        scheduler
            .on_response_with_peers(original, Ok(&reply), now)
            .unwrap()
            .swarm_id,
        V2
    );
    let added = due(&mut scheduler, now);
    assert_eq!(added.torrent, V2);
    assert_eq!(added.swarm_id(), V1);
    assert_eq!(added.event, Some(Event::Started));
    scheduler.on_response(added, Ok(&response(600, None)), now);
    assert!(scheduler.poll(now).is_none());

    scheduler.remove_torrent(V2, now);
    let mut stopped = HashSet::new();
    for _ in 0..2 {
        let job = due(&mut scheduler, now);
        assert_eq!(job.torrent, V2);
        let req = job.request(hash(0), 6881);
        assert_eq!(req.event, Some(Event::Stopped));
        if req.info_hash == V2 {
            assert_eq!(req.key, key);
            assert_eq!(req.tracker_id.as_deref(), Some("v2-session"));
        }
        assert!(stopped.insert(req.info_hash));
        scheduler.on_response(job, Ok(&response(600, None)), now);
    }
    assert_eq!(stopped, HashSet::from([V1, V2]));
}

#[test]
fn events_keys_and_peers_belong_to_each_tracker_and_swarm() {
    let now = Instant::now();
    let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
        announce_to_all_trackers: true,
        min_interval: seconds(10),
        num_want: Some(23),
        ..config()
    });
    let tiers = vec![vec![url(PRIMARY), url(OTHER)]];
    assert!(scheduler.add_torrent_with_info_hash(HYBRID, tiers.clone(), 0, now));
    let mut identities = HashMap::new();
    let mut keys = HashSet::new();
    for port in 1..=4 {
        let job = due(&mut scheduler, now);
        let request = job.request(hash(0), 6881);
        let kind = job.swarm_kind().unwrap();
        assert_eq!(job.torrent, V1);
        assert_eq!(job.swarm_id(), if kind == SwarmKind::V1 { V1 } else { V2 });
        assert_eq!(request.info_hash, job.swarm_id());
        assert_eq!(request.event, Some(Event::Started));
        assert_eq!(request.numwant, Some(23));
        assert!(request.tracker_id.is_none());
        assert!(keys.insert(request.key));

        let tracker_id = format!("tracker ID {port}");
        let peer = SocketAddr::from(([192, 0, 2, 1], port));
        let reply = AnnounceResponse {
            peers: vec![peer],
            tracker_id: Some(tracker_id.clone()),
            ..response(600, None)
        };
        let swarm_id = job.swarm_id();
        assert!(
            identities
                .insert((job.url.clone(), kind), (request.key, tracker_id))
                .is_none()
        );
        assert_eq!(
            scheduler.on_response_with_peers(job.clone(), Ok(&reply), now),
            Some(SwarmPeers {
                torrent: V1,
                swarm_id,
                swarm_kind: Some(kind),
                peers: &[peer]
            })
        );
        assert!(
            scheduler
                .on_response_with_peers(job, Ok(&reply), now)
                .is_none()
        );
    }
    assert_eq!(identities.len(), 4);
    assert!(scheduler.poll(now).is_none());

    scheduler.set_state(V1, TorrentState::Completed, now + seconds(1));
    assert!(scheduler.poll(now + seconds(9)).is_none());
    for (event, elapsed, num_want) in [(Event::Completed, 10, 23), (Event::Stopped, 11, 0)] {
        let at = now + seconds(elapsed);
        if event == Event::Stopped {
            scheduler.remove_torrent(V1, at);
        }
        let mut seen = HashSet::new();
        for _ in 0..4 {
            let job = due(&mut scheduler, at);
            let pair = (job.url.clone(), job.swarm_kind().unwrap());
            assert!(seen.insert(pair.clone()));
            let request = job.request(hash(0), 6881);
            assert_eq!(request.event, Some(event));
            assert_eq!(request.numwant, Some(num_want));
            assert_eq!(
                (request.key, request.tracker_id.unwrap()),
                identities[&pair]
            );
            let reply = response(600, None);
            assert_eq!(
                scheduler
                    .on_response_with_peers(job, Ok(&reply), at)
                    .is_some(),
                event == Event::Completed
            );
        }
        assert!(scheduler.poll(at).is_none());
    }
    assert!(scheduler.add_torrent_with_info_hash(HYBRID, tiers, 1, now + seconds(11)));
}

#[test]
fn intervals_minimums_and_backoff_are_independent() {
    let now = Instant::now();
    let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
        min_interval: Duration::ZERO,
        ..config()
    });
    assert!(scheduler.add_torrent_with_info_hash(HYBRID, single(PRIMARY), 7, now));
    let first = due(&mut scheduler, now);
    let second = due(&mut scheduler, now);
    let (v1, v2) = if first.swarm_id() == V1 {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(v2.swarm_id(), V2);
    scheduler.on_response(v1, Ok(&response(20, Some(30))), now);
    scheduler.on_response(v2, Err(&TIMEOUT), now);
    let retry = scheduler.tracker_views_for_swarm(V1, SwarmKind::V2)[0]
        .next
        .unwrap();
    assert!((now + seconds(60)..=now + seconds(75)).contains(&retry));
    assert_eq!(
        scheduler.tracker_views_for_swarm(V1, SwarmKind::V2)[0].failures,
        1
    );
    assert_eq!(
        scheduler.tracker_views_for_swarm(V1, SwarmKind::V1)[0].failures,
        0
    );

    assert!(scheduler.poll(now + seconds(29)).is_none());
    let regular = due(&mut scheduler, now + seconds(30));
    assert_eq!(regular.swarm_id(), V1);
    assert_eq!(regular.event, None);
    scheduler.on_response(regular, Ok(&response(200, None)), now + seconds(30));

    let started = due(&mut scheduler, retry);
    assert_eq!(started.swarm_id(), V2);
    assert_eq!(started.event, Some(Event::Started));
    scheduler.on_response(started, Ok(&response(120, Some(90))), retry);
    assert_eq!(scheduler.next_deadline(), Some(retry + seconds(120)));
    let regular = due(&mut scheduler, retry + seconds(120));
    assert_eq!(regular.swarm_id(), V2);
    assert_eq!(regular.event, None);
    assert_eq!(scheduler.next_deadline(), Some(now + seconds(230)));
}

#[test]
fn shared_host_limit_and_swarm_local_tier_fallback() {
    let now = Instant::now();
    let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
        announce_to_all_tiers: false,
        per_host_limit: 1,
        max_failures: 1,
        ..config()
    });
    assert!(scheduler.add_torrent_with_info_hash(
        HYBRID,
        vec![vec![url(PRIMARY)], vec![url(OTHER)]],
        0,
        now
    ));
    let first = due(&mut scheduler, now);
    assert_eq!(first.url.as_str(), PRIMARY);
    assert!(scheduler.poll(now).is_none());
    let failed_swarm = first.swarm_id();
    scheduler.on_response(first, Err(&TIMEOUT), now);

    let jobs = [due(&mut scheduler, now), due(&mut scheduler, now)];
    for job in jobs {
        assert_eq!(
            job.url.as_str(),
            if job.swarm_id() == failed_swarm {
                OTHER
            } else {
                PRIMARY
            }
        );
        scheduler.on_response(job, Ok(&response(600, None)), now);
    }
    assert!(scheduler.poll(now).is_none());
}

#[test]
fn removal_waits_for_a_late_started_response_and_for_both_stops() {
    let now = Instant::now();
    let mut scheduler = AnnounceScheduler::new(config());
    assert!(scheduler.add_torrent_with_info_hash(HYBRID, single(PRIMARY), 0, now));
    let early = due(&mut scheduler, now);
    let late = due(&mut scheduler, now);
    let early_swarm = early.swarm_id();
    let late_swarm = late.swarm_id();
    let reply = response(600, None);
    scheduler.on_response(early, Ok(&reply), now);

    let stopping = now + seconds(1);
    scheduler.remove_torrent(V1, stopping);
    let first_stop = due(&mut scheduler, stopping);
    assert_eq!(first_stop.swarm_id(), early_swarm);
    assert_eq!(first_stop.event, Some(Event::Stopped));
    assert!(scheduler.poll(stopping).is_none());
    assert!(
        scheduler
            .on_response_with_peers(late, Ok(&reply), stopping)
            .is_none()
    );
    let second_stop = due(&mut scheduler, stopping);
    assert_eq!(second_stop.swarm_id(), late_swarm);
    assert_eq!(second_stop.event, Some(Event::Stopped));

    scheduler.on_response(second_stop, Ok(&reply), stopping);
    assert!(!scheduler.add_torrent_with_info_hash(HYBRID, single(PRIMARY), 1, stopping));
    scheduler.on_response(first_stop, Ok(&reply), stopping);
    assert!(scheduler.add_torrent_with_info_hash(HYBRID, single(PRIMARY), 1, stopping));
}

#[test]
fn scrape_batches_include_both_hashes_until_one_swarm_is_disabled() {
    let now = Instant::now();
    let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
        scrape_interval: seconds(10),
        min_interval: Duration::ZERO,
        max_failures: 1,
        ..config()
    });
    assert!(scheduler.add_torrent_with_info_hash(HYBRID, single(PRIMARY), 0, now));
    for _ in 0..2 {
        let job = due(&mut scheduler, now);
        scheduler.on_response(job, Ok(&response(15, None)), now);
    }
    let scrape = scheduler.poll_scrape(now + seconds(10)).unwrap();
    assert_eq!(scrape.info_hashes, [V1, V2]);
    let at = now + seconds(15);
    for _ in 0..2 {
        let job = due(&mut scheduler, at);
        let reply = response(60, None);
        let result = if job.swarm_id() == V2 {
            Err(&TIMEOUT)
        } else {
            Ok(&reply)
        };
        scheduler.on_response(job, result, at);
    }
    let scrape = scheduler.poll_scrape(now + seconds(20)).unwrap();
    assert_eq!(scrape.info_hashes, [V1]);
    scheduler.remove_torrent(V1, now + seconds(21));
    assert!(scheduler.poll_scrape(now + seconds(30)).is_none());
}

#[test]
fn colliding_wire_ids_share_scrape_enrollment_without_merging_announces() {
    let now = Instant::now();
    let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
        scrape_interval: seconds(10),
        ..config()
    });
    assert!(scheduler.add_torrent_with_info_hash(HYBRID, single(PRIMARY), 0, now));
    assert!(scheduler.add_torrent(V2, single(PRIMARY), 1, now));
    for _ in 0..3 {
        let job = due(&mut scheduler, now);
        scheduler.on_response(job, Ok(&response(600, None)), now);
    }
    assert!(scheduler.poll(now).is_none());
    let scrape = scheduler.poll_scrape(now + seconds(10)).unwrap();
    assert_eq!(scrape.info_hashes, [V1, V2]);
    scheduler.remove_torrent(V1, now + seconds(11));
    let scrape = scheduler.poll_scrape(now + seconds(20)).unwrap();
    assert_eq!(scrape.info_hashes, [V2]);
    scheduler.remove_torrent(V2, now + seconds(21));
    assert!(scheduler.poll_scrape(now + seconds(30)).is_none());
}

#[test]
fn scrape_state_keeps_counts_and_missing_replies_separate_for_hybrid_swarms() {
    let now = Instant::now();
    let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
        scrape_interval: seconds(10),
        ..config()
    });
    assert!(scheduler.add_torrent_with_info_hash(HYBRID, single(PRIMARY), 0, now));
    for _ in 0..2 {
        let job = due(&mut scheduler, now);
        let complete = if job.swarm_id() == V1 { 1 } else { 2 };
        let reply = AnnounceResponse {
            complete: Some(complete),
            ..response(600, None)
        };
        scheduler.on_response(job, Ok(&reply), now);
    }
    let sent_at = now + seconds(10);
    let job = scheduler.poll_scrape(sent_at).unwrap();
    let entry = ScrapeEntry {
        downloaded: 3,
        ..Default::default()
    };
    let reply = ScrapeResponse {
        entries: vec![(V1, entry)],
        ..Default::default()
    };
    scheduler.on_scrape_response(job, sent_at, Ok(&reply), sent_at);

    let primary = scheduler.scrape_state(V1).next().unwrap();
    assert_eq!(primary.sample.unwrap().counts, ScrapeCounts::Scrape(entry));
    assert_eq!(primary.last_error, None);
    assert_eq!(primary.next_scrape, Some(sent_at + seconds(10)));
    let secondary = scheduler
        .scrape_state_for_swarm(V1, SwarmKind::V2)
        .next()
        .unwrap();
    assert_eq!(
        secondary.sample.unwrap().counts,
        ScrapeCounts::Announce {
            complete: Some(2),
            incomplete: None,
        }
    );
    assert_eq!(secondary.last_error, Some(ScrapeError::MissingEntry));
    assert_eq!(secondary.next_scrape, Some(sent_at + seconds(20)));
}

#[test]
fn shared_scrape_updates_each_subscriber_and_ignores_replies_from_before_resume() {
    let now = Instant::now();
    let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
        min_interval: seconds(1),
        scrape_interval: seconds(10),
        ..config()
    });
    assert!(scheduler.add_torrent_with_info_hash(HYBRID, single(PRIMARY), 0, now));
    assert!(scheduler.add_torrent(V2, single(PRIMARY), 1, now));
    for _ in 0..3 {
        let job = due(&mut scheduler, now);
        scheduler.on_response(job, Ok(&response(600, None)), now);
    }
    let sent_at = now + seconds(10);
    let job = scheduler.poll_scrape(sent_at).unwrap();
    let entry = ScrapeEntry {
        complete: Some(9),
        ..Default::default()
    };
    let reply = ScrapeResponse {
        entries: vec![(V1, ScrapeEntry::default()), (V2, entry)],
        ..Default::default()
    };
    scheduler.on_scrape_response(job, sent_at, Ok(&reply), sent_at);
    let sample = Some(ScrapeSample {
        counts: ScrapeCounts::Scrape(entry),
        observed_at: sent_at,
    });
    assert_eq!(scheduler.scrape_state(V2).next().unwrap().sample, sample);
    assert_eq!(
        scheduler
            .scrape_state_for_swarm(V1, SwarmKind::V2)
            .next()
            .unwrap()
            .sample,
        sample
    );

    let sent_at = now + seconds(20);
    let job = scheduler.poll_scrape(sent_at).unwrap();
    let paused = sent_at + seconds(1);
    scheduler.set_state(V2, TorrentState::Paused, paused);
    let stopped = due(&mut scheduler, paused);
    assert_eq!(stopped.event, Some(Event::Stopped));
    scheduler.on_response(stopped, Ok(&response(600, None)), paused);
    assert_eq!(scheduler.scrape_state(V2).next().unwrap().next_scrape, None);

    let resumed = paused + seconds(1);
    scheduler.set_state(V2, TorrentState::Downloading, resumed);
    let started = due(&mut scheduler, resumed);
    assert_eq!(started.event, Some(Event::Started));
    scheduler.on_response(started, Ok(&response(600, None)), resumed);
    scheduler.on_scrape_response(job, sent_at, Err(ScrapeError::Timeout), resumed);
    let resumed_state = scheduler.scrape_state(V2).next().unwrap();
    assert_eq!(resumed_state.sample, sample);
    assert_eq!(resumed_state.last_error, None);
    let hybrid_state = scheduler
        .scrape_state_for_swarm(V1, SwarmKind::V2)
        .next()
        .unwrap();
    assert_eq!(hybrid_state.sample, sample);
    assert_eq!(hybrid_state.last_error, Some(ScrapeError::Timeout));
    assert_eq!(resumed_state.next_scrape, hybrid_state.next_scrape);
}

#[test]
fn a_typed_single_swarm_still_announces_once_under_its_wire_id() {
    let now = Instant::now();
    for (info_hash, swarm_id, kind) in [
        (InfoHash::V1(V1), V1, SwarmKind::V1),
        (InfoHash::V2(HYBRID.v2().unwrap()), V2, SwarmKind::V2),
    ] {
        let mut scheduler = AnnounceScheduler::new(config());
        assert!(scheduler.add_torrent_with_info_hash(info_hash, single(PRIMARY), 0, now));
        let job = due(&mut scheduler, now);
        assert_eq!(job.torrent, swarm_id);
        assert_eq!(job.swarm_id(), swarm_id);
        assert_eq!(job.swarm_kind(), Some(kind));
        assert_eq!(job.event, Some(Event::Started));
        scheduler.on_response(job, Ok(&response(600, None)), now);
        assert!(scheduler.poll(now).is_none());
        assert_eq!(scheduler.next_deadline(), Some(now + seconds(600)));
    }
}

#[test]
fn unknown_hybrid_shares_fallback_until_public_metadata() {
    let now = Instant::now();
    let mut scheduler = AnnounceScheduler::new(config());
    assert!(scheduler.add_torrent_with_privacy(
        HYBRID,
        vec![vec![url(PRIMARY)], vec![url(OTHER)]],
        None,
        0,
        now,
    ));

    let first = due(&mut scheduler, now);
    assert_eq!(first.url.as_str(), PRIMARY);
    assert_eq!(first.swarm_id(), V1);
    assert!(scheduler.poll(now).is_none());
    scheduler.on_response(first, Err(&TIMEOUT), now);

    for id in [V1, V2] {
        let fallback = due(&mut scheduler, now);
        assert_eq!(fallback.url.as_str(), OTHER);
        assert_eq!(fallback.swarm_id(), id);
        assert!(scheduler.poll(now).is_none());
        scheduler.on_response(fallback, Ok(&response(600, None)), now);
    }

    scheduler.set_privacy(V1, false, None);
    // Public mode can use v2 on the primary immediately, even while v1 is in backoff.
    let public = due(&mut scheduler, now);
    assert_eq!(public.url.as_str(), PRIMARY);
    assert_eq!(public.swarm_id(), V2);
    assert!(
        scheduler
            .tracker_views_for_swarm(V1, SwarmKind::V1)
            .iter()
            .find(|tracker| tracker.url.as_str() == OTHER)
            .is_some_and(|tracker| tracker.registered)
    );
}

#[test]
fn private_hybrid_fails_over_as_a_unit_and_sticks_to_the_working_tracker() {
    let now = Instant::now();
    let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
        min_interval: Duration::ZERO,
        announce_to_all_trackers: true,
        ..config()
    });
    let tiers = vec![vec![url(PRIMARY)], vec![url(OTHER)]];
    assert!(scheduler.add_torrent_with_info_hash(HYBRID, tiers, 0, now));
    scheduler.set_privacy(V1, true, None);

    let first = due(&mut scheduler, now);
    assert_eq!(first.url.as_str(), PRIMARY);
    assert!(scheduler.poll(now).is_none());
    scheduler.on_response(first, Ok(&response(10, None)), now);
    let sibling = due(&mut scheduler, now);
    assert_eq!(sibling.url.as_str(), PRIMARY);
    assert_eq!(sibling.swarm_id(), V2);
    scheduler.on_response(sibling, Ok(&response(10, None)), now);

    let later = now + seconds(10);
    let failed = due(&mut scheduler, later);
    scheduler.on_response(failed, Err(&TIMEOUT), later);
    for id in [V1, V2] {
        let backup = due(&mut scheduler, later);
        assert_eq!(backup.url.as_str(), OTHER);
        assert_eq!(backup.swarm_id(), id);
        assert!(scheduler.poll(later).is_none());
        scheduler.on_response(backup, Ok(&response(600, None)), later);
    }
    assert!(scheduler.poll(now + seconds(100)).is_none());
    let regular = due(&mut scheduler, later + seconds(600));
    assert_eq!(regular.url.as_str(), OTHER);
}

#[test]
fn private_hybrid_keeps_announcing_a_swarm_when_the_only_tracker_rejects_the_other() {
    let now = Instant::now();
    let rejection = TrackerError::Failure("unknown v1 info hash".to_owned());
    for max_failures in [1, u32::MAX] {
        let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
            min_interval: Duration::ZERO,
            max_failures,
            ..config()
        });
        assert!(scheduler.add_torrent_with_info_hash(HYBRID, single(PRIMARY), 0, now));
        scheduler.set_privacy(V1, true, None);

        let first = due(&mut scheduler, now);
        assert_eq!(first.swarm_id(), V1);
        assert!(scheduler.poll(now).is_none());
        scheduler.on_response(first, Err(&rejection), now);

        let sibling = due(&mut scheduler, now);
        assert_eq!(sibling.swarm_id(), V2);
        scheduler.on_response(sibling, Ok(&response(1000, None)), now);
        assert!(scheduler.poll(now).is_none());
        if max_failures > 1 {
            let retry_at = scheduler.next_deadline().expect("v1 retry deadline");
            assert!(retry_at >= now + seconds(600) && retry_at < now + seconds(1000));
            let retry = due(&mut scheduler, retry_at);
            assert_eq!(retry.swarm_id(), V1);
            scheduler.on_response(retry, Err(&rejection), retry_at);
        }

        let renewed = due(&mut scheduler, now + seconds(1000));
        assert_eq!(renewed.swarm_id(), V2);
        assert_eq!(renewed.event, None);
    }
}

#[test]
fn enabling_private_policy_drains_public_announces_and_suppresses_foreign_peers() {
    let now = Instant::now();
    let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
        min_interval: Duration::ZERO,
        announce_to_all_trackers: true,
        ..config()
    });
    let tiers = vec![vec![url(PRIMARY)], vec![url(OTHER)]];
    assert!(scheduler.add_torrent_with_info_hash(HYBRID, tiers, 0, now));
    let preferred = due(&mut scheduler, now);
    let foreign = std::iter::from_fn(|| scheduler.poll(now))
        .find(|job| job.url != preferred.url)
        .expect("public mode announces to another endpoint");

    scheduler.set_privacy(V1, true, Some(preferred.tracker_index()));
    let response = response(600, None);
    assert!(
        scheduler
            .on_response_with_peers(foreign, Ok(&response), now)
            .is_none()
    );
    assert!(scheduler.poll(now).is_none());
    scheduler.on_response(preferred, Ok(&response), now);

    scheduler.remove_torrent(V1, now);
    let stopped = due(&mut scheduler, now);
    assert_eq!(stopped.event, Some(Event::Stopped));
    assert_eq!(stopped.url.as_str(), PRIMARY);
    scheduler.on_response(stopped, Ok(&response), now);
    assert!(scheduler.poll(now).is_none());
}

#[test]
fn removing_private_registration_clears_queued_announces() {
    let now = Instant::now();
    let mut scheduler = AnnounceScheduler::new(config());
    assert!(scheduler.add_torrent(V1, single(PRIMARY), 0, now));
    scheduler.set_privacy(V1, true, None);
    scheduler.remove_torrent(V1, now);
    assert!(scheduler.poll(now).is_none());
    assert!(scheduler.next_deadline().is_none());
    assert!(scheduler.add_torrent(V1, single(OTHER), 0, now));
    assert_eq!(due(&mut scheduler, now).url.as_str(), OTHER);
}

#[test]
fn canceling_a_public_job_at_the_privacy_transition_does_not_count_as_failure() {
    let now = Instant::now();
    let mut scheduler = AnnounceScheduler::new(config());
    let tiers = vec![vec![url(PRIMARY)], vec![url(OTHER)]];
    assert!(scheduler.add_torrent(V1, tiers, 0, now));
    let unsent = due(&mut scheduler, now);

    scheduler.set_privacy(V1, true, Some(unsent.tracker_index()));
    scheduler.cancel_unstarted_announce(unsent.clone(), now);
    assert!(
        scheduler
            .on_response_with_peers(unsent, Ok(&response(600, None)), now)
            .is_none()
    );
    let retry = due(&mut scheduler, now);
    assert_eq!(retry.url.as_str(), PRIMARY);
    assert_eq!(retry.event, Some(Event::Started));
}
