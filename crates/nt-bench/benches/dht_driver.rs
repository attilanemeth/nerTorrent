//! Poll and deadline latency with a saturated DHT reply backlog.
//!
//! Run with `cargo bench -p nt-bench --bench dht_driver`.

use std::{hint::black_box, net::SocketAddr, time::Instant};

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use nt_dht::{
    Config, Dht, NodeId,
    driver::{DhtDriver, DriverConfig, Out},
    krpc::{self, Body, Message, Query},
};

fn saturated_poll(c: &mut Criterion) {
    let mut group = c.benchmark_group("dht_driver/saturated_poll");
    let local: SocketAddr = ([10, 0, 0, 1], 6881).into();
    let remote = ([10, 0, 0, 2], 6881).into();
    let request = krpc::encode(&Message::new(
        b"bench",
        Body::Query {
            id: NodeId([2; 20]),
            method: Query::Ping,
        },
    ));
    for replies in [16, 128, 512] {
        let now = Instant::now();
        let mut driver = DhtDriver::new(
            Dht::new(local.ip(), [1; 32], now, Config::default()),
            DriverConfig {
                upload_bytes_per_second: 512,
                max_queued_bytes: 64 * 1024,
                ..DriverConfig::default()
            },
        );
        for _ in 0..replies {
            assert!(driver.handle(&request, remote, now).is_ok());
        }

        let sent = driver
            .poll(now)
            .into_iter()
            .filter(|out| matches!(out, Out::Send { .. }))
            .count();
        assert!((1..replies).contains(&sent));
        assert!(driver.poll(now).is_empty());
        assert!(
            driver
                .next_deadline()
                .is_some_and(|deadline| deadline > now)
        );

        // Keep time fixed so replenishment and setup stay outside the measurement.
        group.bench_function(BenchmarkId::from_parameter(replies), |b| {
            b.iter(|| {
                black_box(driver.poll(black_box(now)));
                black_box(driver.next_deadline());
            });
        });
    }
    group.finish();
}

criterion_group!(benches, saturated_poll);
criterion_main!(benches);
