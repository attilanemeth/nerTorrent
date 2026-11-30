//! Periodic queue evaluation with 2,000 torrents and steps between evaluations with 1,000.
//!
//! Run with `cargo bench -p nt-bench --bench queue`.

use std::hint::black_box;
use std::time::{Duration, Instant};

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use nt_session::queue::{
    EVALUATION_INTERVAL, QueueConfig, QueueManager, QueueStepBench, TorrentId, TorrentInfo,
    TorrentState, TorrentStats,
};

const TORRENTS: u32 = 2_000;

fn evaluate_queue(c: &mut Criterion) {
    let config = QueueConfig::default();
    let mut queue = QueueManager::new(config);
    for id in 0..TORRENTS {
        let state = match id % 10 {
            0 => TorrentState::Checking,
            1 => TorrentState::Paused,
            2..=5 => TorrentState::Downloading,
            _ => TorrentState::Seeding,
        };
        let rate = if id % 3 == 0 { 512 } else { 16 * 1024 };
        queue.add(
            TorrentId(id),
            TorrentInfo {
                state,
                auto_managed: id % 19 != 0,
            },
        );
        queue.update_stats(
            TorrentId(id),
            TorrentStats {
                up_rate: rate,
                down_rate: rate,
                seeds_in_swarm: (id * 13) % 37,
                peers_in_swarm: (id * 29) % 61,
                total_uploaded: u64::from(id * 1024 * 1024),
                total_size: 512 * 1024 * 1024,
                seeding_time: Duration::from_secs(u64::from(id * 60)),
            },
        );
    }

    let mut now = Instant::now();
    assert!(queue.evaluate(now).count() > 0);
    // Age the initial transfers so the measurement also includes slow exemptions.
    for _ in 0..4 {
        now += config.slow_grace_period;
        queue.evaluate(now).for_each(drop);
    }
    let mut group = c.benchmark_group("queue");
    group.throughput(Throughput::Elements(u64::from(TORRENTS)));
    group.bench_function("evaluate_2000", |b| {
        b.iter(|| {
            now += EVALUATION_INTERVAL;
            for change in queue.evaluate(black_box(now)) {
                black_box(change);
            }
        });
    });
    group.finish();
}

fn step_queue(c: &mut Criterion) {
    let mut group = c.benchmark_group("queue_step_1000");
    for changed in [0, 1, 100] {
        group.bench_with_input(
            BenchmarkId::from_parameter(changed),
            &changed,
            |b, &changed| {
                let mut fixture = QueueStepBench::new(1_000);
                b.iter_custom(|iterations| {
                    let mut elapsed = Duration::ZERO;
                    for _ in 0..iterations {
                        fixture.publish(changed);
                        let start = Instant::now();
                        black_box(&mut fixture).step();
                        elapsed += start.elapsed();
                    }
                    elapsed
                });
            },
        );
    }
    group.finish();
}

criterion_group!(benches, evaluate_queue, step_queue);
criterion_main!(benches);
