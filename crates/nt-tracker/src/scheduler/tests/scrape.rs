use super::*;
use crate::{ScrapeEntry, ScrapeResponse};

fn with_interval(interval: u64) -> AnnounceScheduler {
    AnnounceScheduler::new(SchedulerConfig {
        min_interval: seconds(1),
        scrape_interval: seconds(interval),
        ..Default::default()
    })
}

fn contact(
    scheduler: &mut AnnounceScheduler,
    id: Id20,
    tracker: &str,
    reply: &AnnounceResponse,
    now: Instant,
) {
    assert!(scheduler.add_torrent(id, single(tracker), 0, now));
    let job = due(scheduler, now);
    assert_eq!(job.torrent, id);
    scheduler.on_response(job, Ok(reply), now);
}

fn state(scheduler: &AnnounceScheduler, id: Id20) -> ScrapeView<'_> {
    scheduler.scrape_state(id).next().expect("tracker")
}

#[test]
fn ip_literal_scrapes_share_a_batch_and_keep_numeric_dns_names_distinct() {
    let now = Instant::now();
    let mut scheduler = with_interval(60);
    let reply = response(3600, None);
    for (number, url) in [
        (1, "udp://93.184.216.34:6969/announce?x=1"),
        (2, "udp://93.184.216.34:6969"),
        (3, "udp://93.184.216.34.:6969/announce"),
    ] {
        contact(&mut scheduler, hash(number), url, &reply, now);
    }

    let due = now + seconds(60);
    let name = scheduler
        .poll_scrape_where(due, |url| url.host_str() == Some("93.184.216.34."))
        .expect("numeric DNS name has a separate scrape endpoint");
    assert_eq!(name.info_hashes, [hash(3)]);
    let literal = scheduler.poll_scrape(due).expect("literal endpoint batch");
    assert_eq!(literal.url.as_str(), "udp://93.184.216.34:6969/");
    assert_eq!(literal.info_hashes, [hash(1), hash(2)]);
    assert!(scheduler.poll_scrape(due).is_none());
}

#[test]
fn numeric_udp_scrapes_keep_short_ipv4_and_dns_names_distinct() {
    assert_distinct_numeric_udp_scrapes("8.8");
}

#[test]
fn numeric_udp_scrapes_keep_hexadecimal_ipv4_and_dns_names_distinct() {
    assert_distinct_numeric_udp_scrapes("8.0x8");
}

fn assert_distinct_numeric_udp_scrapes(host: &str) {
    let now = Instant::now();
    let mut scheduler = with_interval(60);
    let reply = response(3600, None);
    let dns = format!("udp://{host}.:6969/");
    let numeric = format!("udp://{host}:6969/");
    contact(&mut scheduler, hash(1), &dns, &reply, now);
    contact(&mut scheduler, hash(2), &numeric, &reply, now);

    let due = now + seconds(60);
    let mut batches = [
        scheduler.poll_scrape(due).expect("first scrape batch"),
        scheduler.poll_scrape(due).expect("second scrape batch"),
    ];
    batches.sort_unstable_by(|a, b| a.url.as_str().cmp(b.url.as_str()));
    assert_eq!(batches[0].url.as_str(), dns);
    assert_eq!(batches[0].info_hashes, [hash(1)]);
    assert_eq!(batches[1].url.as_str(), numeric);
    assert_eq!(batches[1].info_hashes, [hash(2)]);
    assert!(scheduler.poll_scrape(due).is_none());
}

#[test]
fn http_minimum_gates_all_batches_at_the_endpoint() {
    let now = Instant::now();
    let mut scheduler = with_interval(60);
    let last = u8::try_from(MAX_SCRAPE_HASHES).expect("batch length fits a byte");
    for number in 0..=last {
        contact(
            &mut scheduler,
            hash(number),
            "https://example.test/announce",
            &response(3600, None),
            now,
        );
    }
    let sent_at = now + seconds(60);
    assert_eq!(scheduler.next_deadline(), Some(sent_at));
    let job = scheduler.poll_scrape(sent_at).expect("first batch");
    assert_eq!(job.info_hashes.len(), MAX_SCRAPE_HASHES);
    let reply = ScrapeResponse {
        entries: job
            .info_hashes
            .iter()
            .map(|&id| (id, ScrapeEntry::default()))
            .collect(),
        min_request_interval: Some(120),
    };
    scheduler.on_scrape_response(job, sent_at, Ok(&reply), now + seconds(61));
    let allowed = now + seconds(180);
    assert_eq!(scheduler.next_deadline(), Some(allowed));
    assert_eq!(state(&scheduler, hash(last)).next_scrape, Some(allowed));
    assert!(scheduler.poll_scrape(now + seconds(179)).is_none());
    let next = scheduler.poll_scrape(allowed).expect("next batch");
    assert!(next.info_hashes.contains(&hash(last)));
    assert!(scheduler.poll_scrape(allowed).is_none());
    assert_eq!(scheduler.next_deadline(), Some(now + seconds(300)));
    let reply = ScrapeResponse {
        entries: next
            .info_hashes
            .iter()
            .map(|&id| (id, ScrapeEntry::default()))
            .collect(),
        min_request_interval: Some(90),
    };
    scheduler.on_scrape_response(next, allowed, Ok(&reply), now + seconds(181));
    assert_eq!(scheduler.next_deadline(), Some(now + seconds(270)));
}

#[test]
fn an_in_flight_endpoint_waits_for_its_minimum_and_an_excessive_minimum_is_capped() {
    let now = Instant::now();
    let mut scheduler = with_interval(60);
    let last = u8::try_from(MAX_SCRAPE_HASHES).expect("batch length fits a byte");
    for number in 0..=last {
        contact(
            &mut scheduler,
            hash(number),
            "https://a.example.test/announce",
            &response(3600, None),
            now,
        );
    }
    let other = hash(last + 1);
    contact(
        &mut scheduler,
        other,
        "https://b.example.test/announce",
        &response(3600, None),
        now,
    );
    let sent_at = now + seconds(60);
    let job = scheduler.poll_scrape(sent_at).expect("first batch");
    assert_eq!(job.info_hashes.len(), MAX_SCRAPE_HASHES);
    let idle = |url: &Url| url != job.url.as_ref();
    assert_eq!(
        scheduler.next_deadline_with_scrapes(Some(idle)),
        Some(sent_at)
    );
    let next = scheduler
        .poll_scrape_where(sent_at, idle)
        .expect("the other endpoint is available");
    assert_eq!(next.info_hashes, [other]);
    assert!(
        scheduler
            .poll_scrape_where(sent_at, |url| idle(url) && url != next.url.as_ref())
            .is_none()
    );
    assert_eq!(
        scheduler.next_deadline_with_scrapes(None::<fn(&Url) -> bool>),
        Some(now + seconds(3600))
    );

    let reply = ScrapeResponse {
        entries: job
            .info_hashes
            .iter()
            .map(|&id| (id, ScrapeEntry::default()))
            .collect(),
        min_request_interval: Some(u32::MAX),
    };
    scheduler.on_scrape_response(job, sent_at, Ok(&reply), sent_at + seconds(1));
    let allowed = sent_at + seconds(24 * 3600);
    assert_eq!(state(&scheduler, hash(last)).next_scrape, Some(allowed));
    let first_endpoint = |url: &Url| url != next.url.as_ref();
    assert!(
        scheduler
            .poll_scrape_where(allowed - seconds(1), first_endpoint)
            .is_none()
    );
    let batch = scheduler
        .poll_scrape_where(allowed, first_endpoint)
        .expect("the cap allows the next batch after 24 hours");
    assert!(batch.info_hashes.contains(&hash(last)));
}

#[test]
fn request_failures_back_off_the_endpoint_and_success_resets_the_retry() {
    let now = Instant::now();
    let id = hash(0);
    let mut scheduler = with_interval(10);
    contact(
        &mut scheduler,
        id,
        "udp://example.test:6969/announce",
        &response(3600, None),
        now,
    );
    let mut sent_at = now + seconds(10);
    let stale = scheduler.poll_scrape(sent_at).expect("first scrape");
    contact(
        &mut scheduler,
        hash(1),
        "udp://example.test:6969/announce",
        &response(3600, None),
        sent_at,
    );
    assert_eq!(
        state(&scheduler, hash(1)).next_scrape,
        Some(now + seconds(20))
    );
    let mut job = stale.clone();
    for delay in [20, 40, 80, 80] {
        scheduler.on_scrape_response(job, sent_at, Err(ScrapeError::Timeout), sent_at);
        let next = sent_at + seconds(delay);
        assert_eq!(state(&scheduler, id).next_scrape, Some(next));
        assert_eq!(state(&scheduler, hash(1)).next_scrape, Some(next));
        assert_eq!(state(&scheduler, id).last_error, Some(ScrapeError::Timeout));
        assert!(scheduler.poll_scrape(next - seconds(1)).is_none());
        sent_at = next;
        job = scheduler.poll_scrape(sent_at).expect("retry");
    }
    let reply = ScrapeResponse {
        entries: vec![
            (id, ScrapeEntry::default()),
            (hash(1), ScrapeEntry::default()),
        ],
        ..Default::default()
    };
    scheduler.on_scrape_response(stale, now + seconds(10), Ok(&reply), sent_at);
    assert_eq!(state(&scheduler, id).sample, None);
    scheduler.on_scrape_response(job, sent_at, Ok(&reply), sent_at);
    assert_eq!(state(&scheduler, id).last_error, None);
    let next = sent_at + seconds(10);
    assert_eq!(state(&scheduler, id).next_scrape, Some(next));

    let job = scheduler.poll_scrape(next).expect("regular scrape");
    scheduler.on_scrape_response(job, next, Err(ScrapeError::Timeout), next);
    assert_eq!(state(&scheduler, id).next_scrape, Some(next + seconds(20)));
    assert_eq!(
        state(&scheduler, id).sample,
        Some(ScrapeSample {
            counts: ScrapeCounts::Scrape(ScrapeEntry::default()),
            observed_at: sent_at,
        })
    );
}

#[test]
fn missing_http_entries_keep_announce_counts_and_only_retry_the_missing_hash() {
    let now = Instant::now();
    let mut scheduler = with_interval(30);
    let reply = AnnounceResponse {
        complete: Some(0),
        interval: 60,
        ..Default::default()
    };
    for id in [hash(0), hash(1)] {
        contact(
            &mut scheduler,
            id,
            "https://example.test/announce",
            &reply,
            now,
        );
    }
    let expected_announce = Some(ScrapeSample {
        counts: ScrapeCounts::Announce {
            complete: Some(0),
            incomplete: None,
        },
        observed_at: now,
    });
    assert_eq!(state(&scheduler, hash(0)).sample, expected_announce);
    let sent_at = now + seconds(30);
    let job = scheduler.poll_scrape(sent_at).expect("scrape both hashes");
    assert_eq!(job.info_hashes, [hash(0), hash(1)]);
    let entry = ScrapeEntry {
        complete: Some(1),
        incomplete: Some(2),
        downloaded: 10,
    };
    let reply = ScrapeResponse {
        entries: vec![(hash(1), entry), (hash(9), entry)],
        ..Default::default()
    };
    scheduler.on_scrape_response(job, sent_at, Ok(&reply), sent_at);
    let missing = state(&scheduler, hash(0));
    assert_eq!(missing.sample, expected_announce);
    assert_eq!(missing.last_error, Some(ScrapeError::MissingEntry));
    assert_eq!(missing.next_scrape, Some(now + seconds(90)));
    let expected_scrape = Some(ScrapeSample {
        counts: ScrapeCounts::Scrape(entry),
        observed_at: sent_at,
    });
    let found = state(&scheduler, hash(1));
    assert_eq!(found.sample, expected_scrape);
    assert_eq!(found.last_error, None);
    assert_eq!(found.next_scrape, Some(now + seconds(60)));
    assert!(scheduler.scrape_state(hash(9)).next().is_none());

    let now = now + seconds(60);
    let updated = AnnounceResponse {
        interval: 60,
        complete: Some(30),
        incomplete: Some(40),
        ..Default::default()
    };
    for _ in 0..2 {
        let job = due(&mut scheduler, now);
        scheduler.on_response(job, Ok(&updated), now);
    }
    assert_eq!(
        state(&scheduler, hash(0)).sample,
        Some(ScrapeSample {
            counts: ScrapeCounts::Announce {
                complete: Some(30),
                incomplete: Some(40),
            },
            observed_at: now,
        })
    );
    assert_eq!(state(&scheduler, hash(1)).sample, expected_scrape);
}

#[test]
fn missing_scrape_url_or_disabled_scraping_leaves_announce_counts_available() {
    let now = Instant::now();
    let id = hash(0);
    for (interval, tracker) in [
        (30, "https://example.test/register?token=private"),
        (0, "https://example.test/announce?token=private"),
    ] {
        let mut scheduler = with_interval(interval);
        contact(
            &mut scheduler,
            id,
            tracker,
            &AnnounceResponse {
                interval: 60,
                incomplete: Some(5),
                ..Default::default()
            },
            now,
        );
        let view = state(&scheduler, id);
        assert_eq!(view.url.as_str(), tracker);
        assert!(!format!("{view:?}").contains("private"));
        assert_eq!(view.next_scrape, None);
        assert_eq!(view.last_error, None);
        assert_eq!(
            view.sample,
            Some(ScrapeSample {
                counts: ScrapeCounts::Announce {
                    complete: None,
                    incomplete: Some(5),
                },
                observed_at: now,
            })
        );
        assert!(scheduler.poll_scrape(now + seconds(3600)).is_none());
    }
}

#[test]
fn pause_keeps_counts_and_http_minimum_but_discards_late_results() {
    let now = Instant::now();
    let id = hash(0);
    let mut scheduler = with_interval(10);
    contact(
        &mut scheduler,
        id,
        "https://example.test/announce",
        &response(3600, None),
        now,
    );
    let sent_at = now + seconds(10);
    let job = scheduler.poll_scrape(sent_at).expect("first scrape");
    let successful = ScrapeResponse {
        entries: vec![(id, ScrapeEntry::default())],
        min_request_interval: Some(100),
    };
    scheduler.on_scrape_response(job, sent_at, Ok(&successful), sent_at);
    let sent_at = now + seconds(110);
    let job = scheduler.poll_scrape(sent_at).expect("second scrape");
    let paused_at = sent_at + seconds(1);
    scheduler.set_state(id, TorrentState::Paused, paused_at);
    let stopped = due(&mut scheduler, paused_at);
    assert_eq!(stopped.event, Some(Event::Stopped));
    scheduler.on_response(stopped, Ok(&response(3600, None)), paused_at);
    scheduler.on_scrape_response(job, sent_at, Err(ScrapeError::Timeout), paused_at);
    assert_eq!(state(&scheduler, id).next_scrape, None);
    assert_eq!(state(&scheduler, id).last_error, None);
    assert!(state(&scheduler, id).sample.is_some());

    let resumed_at = paused_at + seconds(1);
    scheduler.set_state(id, TorrentState::Downloading, resumed_at);
    let started = due(&mut scheduler, resumed_at);
    scheduler.on_response(started, Ok(&response(3600, None)), resumed_at);
    assert_eq!(state(&scheduler, id).next_scrape, Some(now + seconds(210)));
    scheduler.remove_torrent(id, resumed_at);
    let stopped = due(&mut scheduler, resumed_at);
    scheduler.on_response(stopped, Ok(&response(3600, None)), resumed_at);
    assert!(scheduler.scrape_state(id).next().is_none());
    assert!(scheduler.poll_scrape(now + seconds(210)).is_none());
}
