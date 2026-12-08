//! Bandwidth grant scheduling with 2,000 peers across 50 torrents.
//!
//! Run with `cargo bench -p nt-bench --bench bandwidth`.

use std::hint::black_box;
use std::time::Instant;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use nt_net::bandwidth::{
    BLOCK_GRANT, Bandwidth, Config, Direction, Grant, LimitTarget, Limits, PeerId, REFILL_INTERVAL,
};

const TORRENTS: usize = 50;
const PEERS_PER_TORRENT: usize = 40;
const PEERS: usize = TORRENTS * PEERS_PER_TORRENT;
const UP: Direction = Direction::Upload;

fn upload_per_tick(bytes: u64) -> Limits {
    Limits::new(Some(bytes * 10), None)
}

fn swarm(limited: bool) -> (Bandwidth, Vec<PeerId>) {
    let chunk = u64::from(BLOCK_GRANT);
    let limits = |n| {
        if limited {
            upload_per_tick(n as u64 * chunk)
        } else {
            Limits::UNLIMITED
        }
    };
    let mut bw = Bandwidth::new(Config {
        global: limits(PEERS),
        ..Config::default()
    });
    let mut peers = Vec::with_capacity(PEERS);
    for _ in 0..TORRENTS {
        let torrent = bw.add_torrent(limits(PEERS_PER_TORRENT));
        for weight in (1..=4).cycle().take(PEERS_PER_TORRENT) {
            let peer = bw.add_peer(torrent, weight).expect("registered torrent");
            if limited {
                bw.set_limits(LimitTarget::Peer(peer), limits(1));
            }
            peers.push(peer);
        }
    }
    (bw, peers)
}

fn queued_round(bw: &mut Bandwidth, peers: &[PeerId], now: &mut Instant, dir: Direction) -> u64 {
    for &peer in peers {
        let _ = black_box(bw.request(peer, dir, BLOCK_GRANT, *now));
    }
    *now += REFILL_INTERVAL;
    bw.refill(*now);

    let mut bytes = 0;
    while let Some(grant) = bw.poll_grant() {
        bytes += u64::from(black_box(grant).2);
    }
    bytes
}

fn download_round(bw: &mut Bandwidth, peers: &[PeerId], now: &mut Instant) -> u64 {
    let mut bytes = queued_round(bw, peers, now, Direction::Download);
    for &peer in peers {
        if let Grant::Granted(grant) =
            black_box(bw.request(peer, Direction::Download, BLOCK_GRANT, *now))
        {
            bytes += u64::from(grant);
        }
    }
    bytes
}

fn bandwidth(c: &mut Criterion) {
    let mut group = c.benchmark_group("bandwidth_2000_peers_50_torrents");
    group.throughput(Throughput::Elements(PEERS as u64));

    let (mut limited, peers) = swarm(true);
    let mut now = Instant::now();
    limited.refill(now);
    now += REFILL_INTERVAL;
    for &peer in &peers {
        assert_eq!(
            limited.request(peer, UP, BLOCK_GRANT, now),
            Grant::Granted(BLOCK_GRANT)
        );
    }
    assert_eq!(
        queued_round(&mut limited, &peers, &mut now, UP),
        PEERS as u64 * u64::from(BLOCK_GRANT)
    );
    group.bench_function("queued_request_refill_poll", |b| {
        b.iter(|| black_box(queued_round(&mut limited, &peers, &mut now, UP)));
    });

    let (mut downloads, peers) = swarm(false);
    let download_bytes = 2 * PEERS as u64 * u64::from(BLOCK_GRANT);
    downloads.set_limits(
        LimitTarget::Global,
        Limits::new(None, Some(download_bytes * 10)),
    );
    downloads.refill(now);
    assert_eq!(
        download_round(&mut downloads, &peers, &mut now),
        download_bytes
    );
    group.throughput(Throughput::Elements(2 * PEERS as u64));
    group.bench_function("contended_download_handoff", |b| {
        b.iter(|| black_box(download_round(&mut downloads, &peers, &mut now)));
    });

    group.throughput(Throughput::Elements(PEERS as u64));
    let (mut unlimited, peers) = swarm(false);
    group.bench_function("unlimited_request_poll", |b| {
        b.iter(|| {
            for &peer in &peers {
                let _ = black_box(unlimited.request(peer, UP, BLOCK_GRANT, now));
                black_box(unlimited.poll_grant());
            }
        });
    });
    group.finish();
}

criterion_group!(benches, bandwidth);
criterion_main!(benches);
