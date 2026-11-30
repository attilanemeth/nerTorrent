//! Poll and return successful announce responses for both a large session and a large tier.
//! Run with cargo bench -p nt-bench --bench tracker_scheduler.

use std::hint::black_box;
use std::time::{Duration, Instant};

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use nt_core::Id20;
use nt_tracker::AnnounceResponse;
use nt_tracker::scheduler::{AnnounceScheduler, SchedulerConfig};

const TORRENTS: u64 = 5_000;
const TIERS: u64 = 3;
const INTERVAL: u32 = 600;

fn sweep(scheduler: &mut AnnounceScheduler, response: &AnnounceResponse, now: Instant) -> u64 {
    let mut jobs = 0;
    while let Some(job) = scheduler.poll(now) {
        scheduler.on_response(job, Ok(black_box(response)), now);
        jobs += 1;
    }
    jobs
}

fn tracker_scheduler(c: &mut Criterion) {
    let mut scheduler = AnnounceScheduler::new(SchedulerConfig::default());
    let mut now = Instant::now();
    for torrent in 0..TORRENTS {
        let mut hash = [0; 20];
        hash[..8].copy_from_slice(&torrent.to_be_bytes());
        let tiers = (0..TIERS)
            .map(|tier| {
                vec![
                    format!("https://tracker-{tier}.example/announce")
                        .parse()
                        .expect("benchmark tracker URL"),
                ]
            })
            .collect();
        assert!(scheduler.add_torrent(Id20(hash), tiers, torrent, now));
    }
    let response = AnnounceResponse {
        interval: INTERVAL,
        min_interval: Some(300),
        ..Default::default()
    };
    assert_eq!(sweep(&mut scheduler, &response, now), TORRENTS * TIERS);

    let mut group = c.benchmark_group("tracker_scheduler");
    group.throughput(Throughput::Elements(TORRENTS * TIERS));
    group.bench_function("poll_and_response/5000_torrents_3_tiers", |b| {
        b.iter(|| {
            now += Duration::from_secs(u64::from(INTERVAL));
            assert_eq!(
                sweep(&mut scheduler, &response, black_box(now)),
                TORRENTS * TIERS
            );
        });
    });

    for count in [25, 100] {
        let mut scheduler = AnnounceScheduler::new(SchedulerConfig {
            announce_to_all_trackers: true,
            ..Default::default()
        });
        let mut now = Instant::now();
        let trackers = (0..count)
            .map(|index| {
                format!("https://tracker-{index}.example/announce")
                    .parse()
                    .expect("benchmark tracker URL")
            })
            .collect();
        assert!(scheduler.add_torrent(Id20([0; 20]), vec![trackers], 0, now));
        assert_eq!(sweep(&mut scheduler, &response, now), count);

        group.throughput(Throughput::Elements(count));
        group.bench_function(
            format!("poll_and_response/1_torrent_{count}_trackers"),
            |b| {
                b.iter(|| {
                    now += Duration::from_secs(u64::from(INTERVAL));
                    assert_eq!(sweep(&mut scheduler, &response, black_box(now)), count);
                });
            },
        );
    }
    group.finish();
}

criterion_group!(benches, tracker_scheduler);
criterion_main!(benches);
