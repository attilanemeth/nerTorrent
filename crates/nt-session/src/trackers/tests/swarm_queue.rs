use super::*;
use nt_tracker::ScrapeEntry;

const ANNOUNCE_URL: &str = "https://tracker.example/announce";

fn pair(seeders: u32, leechers: u32) -> SwarmCounts {
    SwarmCounts { seeders, leechers }
}

#[test]
fn address_families_merge_only_valid_count_pairs() {
    let response = |complete, incomplete| {
        Some(Ok((
            AnnounceResponse {
                complete,
                incomplete,
                ..AnnounceResponse::default()
            },
            false,
        )))
    };
    assert_eq!(
        announce_swarm_counts(&[response(Some(9), None), response(None, Some(99))]),
        None
    );
    assert_eq!(
        announce_swarm_counts(&[response(Some(9), None), response(Some(0), Some(2))]),
        Some(pair(0, 2))
    );
    assert_eq!(
        announce_swarm_counts(&[response(Some(2), Some(9)), response(Some(5), Some(1))]),
        Some(pair(5, 9))
    );
}

fn add_public(
    driver: &mut Driver,
    hash: u8,
    tiers: watch::Receiver<(u64, Vec<Vec<String>>)>,
    now: Instant,
) -> (Id20, swarm::Source) {
    let id = Id20([hash; 20]);
    let mut reg = registration(InfoHash::V1(id), tiers);
    let mut control = *reg.ctl.borrow();
    control.private = Some(false);
    reg.ctl = watch::channel(control).1;
    let source = swarm::Source::new(reg.swarm.subscribe(), driver.transport.cancel.clone());
    driver.add(reg, now);
    (id, source)
}

fn tiers(url: &str) -> watch::Receiver<(u64, Vec<Vec<String>>)> {
    watch::channel((0, vec![vec![url.to_owned()]])).1
}

fn reply(driver: &mut Driver, job: AnnounceJob, counts: Option<SwarmCounts>, now: Instant) {
    let live = &driver.live[&job.torrent];
    let mut response = resp(300, &[]);
    response.complete = counts.map(|value| value.seeders);
    response.incomplete = counts.map(|value| value.leechers);
    driver.on_done(
        Flight {
            job,
            generation: None,
            issues: live.issues.clone(),
            cancel: driver.transport.cancel.child_token(),
        },
        Some(Done {
            result: Ok((response, false)),
            swarm: counts,
            extra_failures: [None, None],
            delivery: None,
        }),
        now,
    );
}

#[test]
fn empty_announces_and_batched_scrapes_publish_only_current_complete_pairs() {
    let start = Instant::now();
    let at = |seconds| start + Duration::from_secs(seconds);
    let mut driver = offline_driver();
    driver.sched = AnnounceScheduler::new(SchedulerConfig {
        scrape_interval: Duration::from_secs(10),
        ..SchedulerConfig::default()
    });
    let (a, first) = add_public(&mut driver, 1, tiers(ANNOUNCE_URL), start);
    let (b, second) = add_public(&mut driver, 2, tiers(ANNOUNCE_URL), start);
    for _ in 0..2 {
        let job = driver.sched.poll(start).unwrap();
        let counts = if job.torrent == a {
            pair(50, 20)
        } else {
            pair(4, 8)
        };
        reply(&mut driver, job, Some(counts), start);
    }
    assert_eq!(first.counts_at(start), Some(pair(50, 20)));
    assert_eq!(second.counts_at(start), Some(pair(4, 8)));

    let sent_at = at(10);
    let job = driver.sched.poll_scrape(sent_at).unwrap();
    assert_eq!(job.info_hashes.len(), 2);
    let response = ScrapeResponse {
        entries: vec![
            (
                b,
                ScrapeEntry {
                    complete: Some(0),
                    incomplete: Some(2),
                    downloaded: 0,
                },
            ),
            (
                a,
                ScrapeEntry {
                    complete: Some(1),
                    ..ScrapeEntry::default()
                },
            ),
            (
                Id20([3; 20]),
                ScrapeEntry {
                    complete: Some(100),
                    incomplete: Some(100),
                    downloaded: 0,
                },
            ),
        ],
        ..ScrapeResponse::default()
    };
    driver.on_scrape_done(job.clone(), sent_at, Ok(response), at(11));
    driver.on_scrape_done(
        job,
        sent_at,
        Ok(ScrapeResponse {
            entries: vec![(
                a,
                ScrapeEntry {
                    complete: Some(99),
                    incomplete: Some(99),
                    downloaded: 0,
                },
            )],
            ..ScrapeResponse::default()
        }),
        at(12),
    );
    assert_eq!(first.counts_at(at(12)), Some(pair(50, 20)));
    assert_eq!(second.counts_at(at(12)), Some(pair(0, 2)));
    assert_eq!(first.counts_at(at(4500)), None);
    assert_eq!(second.counts_at(at(4500)), Some(pair(0, 2)));

    let sent_at = at(21);
    let job = driver.sched.poll_scrape(sent_at).unwrap();
    driver.on_scrape_done(job, sent_at, Err(TrackerError::Timeout), at(22));
    assert_eq!(second.counts_at(at(4511)), None);
    for _ in 0..2 {
        let now = at(600);
        let job = driver.sched.poll(now).unwrap();
        reply(&mut driver, job, Some(pair(1, 0)), now);
    }
    assert_eq!(second.counts_at(at(600)), Some(pair(1, 0)));
}

#[test]
fn hold_keeps_observations_but_suspends_batched_scrape_subscriptions() {
    let start = Instant::now();
    let at = |seconds| start + Duration::from_secs(seconds);
    let mut driver = offline_driver();
    driver.sched = AnnounceScheduler::new(SchedulerConfig {
        scrape_interval: Duration::from_secs(10),
        ..SchedulerConfig::default()
    });
    let (held, source) = add_public(&mut driver, 1, tiers(ANNOUNCE_URL), start);
    let (active, _) = add_public(&mut driver, 2, tiers(ANNOUNCE_URL), start);
    for _ in 0..2 {
        let job = driver.sched.poll(start).unwrap();
        reply(&mut driver, job, Some(pair(1, 5)), start);
    }
    let sent_at = at(10);
    let job = driver.sched.poll_scrape(sent_at).unwrap();
    driver.command(Cmd::Pause(held), at(11));
    driver.on_scrape_done(
        job,
        sent_at,
        Ok(ScrapeResponse {
            entries: vec![(
                held,
                ScrapeEntry {
                    complete: Some(99),
                    incomplete: Some(99),
                    downloaded: 0,
                },
            )],
            ..ScrapeResponse::default()
        }),
        at(12),
    );
    assert_eq!(source.counts_at(at(12)), Some(pair(1, 5)));
    let next = driver.sched.poll_scrape(at(50)).unwrap();
    assert_eq!(next.info_hashes, [active]);
    assert_eq!(source.counts_at(at(4500)), None);
}

#[test]
fn removed_endpoint_and_retired_registration_drop_observations() {
    let now = Instant::now();
    let mut driver = offline_driver();
    let (list, config) = watch::channel((0, vec![vec![ANNOUNCE_URL.to_owned()]]));
    let (id, source) = add_public(&mut driver, 1, config, now);
    let job = driver.sched.poll(now).unwrap();
    reply(&mut driver, job, Some(pair(30, 20)), now);
    assert_eq!(source.counts_at(now), Some(pair(30, 20)));
    list.send_replace((1, vec![vec!["https://other.example/announce".to_owned()]]));
    driver.replace_tiers(id, now);
    assert_eq!(source.counts_at(now), None);
    // Drain the stopped job for the removed URL before the replacement announces.
    let stopped = driver.sched.poll(now).unwrap();
    assert_eq!(stopped.event, Some(Event::Stopped));
    reply(&mut driver, stopped, None, now);
    let job = driver.sched.poll(now).unwrap();
    reply(&mut driver, job, Some(pair(3, 5)), now);
    assert_eq!(source.counts_at(now), Some(pair(3, 5)));
    driver.command(Cmd::Remove(id, oneshot::channel().0), now);
    assert_eq!(source.counts_at(now), None);
}

#[test]
fn cancelled_network_cannot_supply_counts_to_its_replacement() {
    let now = Instant::now();
    let mut old = offline_driver();
    let (_, old_source) = add_public(&mut old, 1, tiers(ANNOUNCE_URL), now);
    let first = old.sched.poll(now).unwrap();
    reply(&mut old, first, Some(pair(20, 3)), now);
    assert_eq!(old_source.counts_at(now), Some(pair(20, 3)));
    let late = old.sched.poll(now + Duration::from_secs(600)).unwrap();
    old.transport.cancel.cancel();
    reply(
        &mut old,
        late,
        Some(pair(1, 3)),
        now + Duration::from_secs(600),
    );
    assert_eq!(old_source.counts_at(now), None);

    let mut new = offline_driver();
    let (_, new_source) = add_public(&mut new, 1, tiers(ANNOUNCE_URL), now);
    assert_eq!(new_source.counts_at(now), None);
    let first = new.sched.poll(now).unwrap();
    reply(&mut new, first, Some(pair(5, 6)), now);
    assert_eq!(new_source.counts_at(now), Some(pair(5, 6)));
}
