//! Dial scheduling across 500 torrents with 1,000 candidates each.
//!
//! Run with `cargo bench -p nt-bench --bench connect`.

use std::hint::black_box;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::{Duration, Instant};

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use nt_net::connect::{
    Config, ConnectScheduler, DEFAULT_TORRENT_TARGET, ExternalAddresses, PeerFlags, Source,
    TorrentPriority, bep40_priority,
};

const TORRENTS: u64 = 500;
const CANDIDATES: u32 = 1_000;
const BATCH: usize = 100;
const LOCAL: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::new(203, 0, 113, 1), 6881);

fn endpoint(candidate: u32) -> SocketAddr {
    SocketAddr::from((Ipv4Addr::from(0x0a00_0000 + candidate), 6881))
}

fn swarm(now: Instant, shared_endpoints: bool) -> ConnectScheduler {
    let mut config = Config {
        attempts_per_second: BATCH as u32,
        attempt_burst: BATCH as u32,
        candidate_limit: CANDIDATES as usize,
        external_addresses: ExternalAddresses {
            ipv4: Some(LOCAL),
            ..ExternalAddresses::default()
        },
        ..Config::default()
    };
    if shared_endpoints {
        // Leave a dial slot even when all shared endpoints are reserved.
        config.global_limit = CANDIDATES as usize + 1;
    }
    let mut scheduler = ConnectScheduler::new(config);

    for torrent in 0..TORRENTS {
        assert!(scheduler.add_torrent(
            torrent,
            DEFAULT_TORRENT_TARGET,
            TorrentPriority::Downloading
        ));
        let offset = if shared_endpoints {
            0
        } else {
            torrent as u32 * CANDIDATES
        };
        let candidates = (0..CANDIDATES).map(|candidate| {
            (
                endpoint(offset + candidate),
                Source::Dht,
                PeerFlags::default(),
            )
        });
        assert_eq!(
            scheduler.add_candidates(torrent, candidates, now),
            CANDIDATES as usize
        );
    }
    scheduler
}

fn connect(c: &mut Criterion) {
    let mut now = Instant::now();
    let mut scheduler = swarm(now, false);
    let mut group = c.benchmark_group("connect_500_torrents_1000_candidates");
    group.throughput(Throughput::Elements(1));
    group.bench_function("poll_connect", |b| {
        b.iter_custom(|mut remaining| {
            let mut measured = Duration::ZERO;
            while remaining > 0 {
                let batch = remaining.min(BATCH as u64) as usize;
                let mut requests = [None; BATCH];
                now += Duration::from_secs(1);

                let start = Instant::now();
                for request in &mut requests[..batch] {
                    *request = black_box(scheduler.poll_connect(black_box(now)));
                }
                measured += start.elapsed();

                for request in &requests[..batch] {
                    let request = request.expect("each poll finds a peer");
                    assert!(scheduler.on_closed(request.connection));
                }
                remaining -= batch as u64;
            }
            measured
        });
    });
    group.finish();
}

fn overlapping(c: &mut Criterion) {
    let mut now = Instant::now();
    let mut scheduler = swarm(now, true);
    let owner = TORRENTS;
    assert!(scheduler.add_torrent(owner, 1, TorrentPriority::Seeding));
    // Leave the lowest-ranked endpoint free for the turnover case.
    let last = (0..CANDIDATES)
        .map(endpoint)
        .min_by_key(|&addr| (bep40_priority(LOCAL.into(), addr), std::cmp::Reverse(addr)))
        .expect("at least one shared endpoint");
    for addr in (0..CANDIDATES).map(endpoint).filter(|&addr| addr != last) {
        scheduler.admit_incoming(owner, addr).expect("reservation");
    }
    let reservation = scheduler.admit_incoming(owner, last).expect("reservation");

    let mut group = c.benchmark_group("connect_500_torrents_1000_shared_endpoints");
    assert!(scheduler.poll_connect(now).is_none());
    assert_eq!(scheduler.next_deadline(), None);
    group.bench_function("poll_all_reserved", |b| {
        b.iter(|| black_box(scheduler.poll_connect(black_box(now))));
    });
    group.bench_function("deadline_all_reserved", |b| {
        b.iter(|| black_box(scheduler.next_deadline()));
    });

    assert!(scheduler.on_closed(reservation));
    assert_eq!(scheduler.next_deadline(), Some(now));
    group.bench_function("poll_and_close_one_free", |b| {
        b.iter(|| {
            now += Duration::from_millis(10);
            let request = scheduler.poll_connect(now).expect("one free endpoint");
            assert_eq!(request.addr, last);
            assert!(scheduler.on_closed(black_box(request.connection)));
        });
    });
    group.finish();
}

criterion_group!(benches, connect, overlapping);
criterion_main!(benches);
