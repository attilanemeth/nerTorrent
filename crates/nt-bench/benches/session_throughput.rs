//! Run `cargo bench -p nt-bench --bench session_throughput`
//! on a host that permits loopback TCP.
//!
//! One loopback transfer of 512 MiB between two real sessions (seed to leecher), measured from
//! `add_peers` until the leecher is durably complete. It exercises the whole peer read path,
//! including the rate-limit checks of the peer loop: `unlimited` is the path every session
//! takes without limits (one relaxed atomic load per read and flush), `limited_huge` sets a
//! limit far above the link speed, so every read goes through the limiter (lock, request,
//! grant) without ever waiting. The time includes a fixed durability wait that is the same in
//! all cases.

#![forbid(unsafe_code)]

use std::net::{Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant};

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{Session, SessionConfig, TorrentState};
use tokio::runtime::Builder;

const SIZE: usize = 512 * 1024 * 1024;
const PIECE: usize = 1024 * 1024;

fn config(listen: bool) -> SessionConfig {
    SessionConfig {
        listen_addr: listen.then(|| SocketAddr::from((Ipv4Addr::LOCALHOST, 0))),
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

fn bench(c: &mut Criterion) {
    let rt = Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("runtime");
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    let content: Vec<u8> = (0..SIZE)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect();
    let pieces: Vec<u8> = content
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", SIZE as i64)
        .with("name", "throughput.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    let torrent = OwnedValue::dict().with("info", info).to_bytes();
    let seed_dir = tempfile::tempdir().expect("seed dir");
    std::fs::write(seed_dir.path().join("throughput.bin"), &content).expect("write payload");
    drop(content);

    let (_seed, addr) = rt.block_on(async {
        let seed = Session::new(config(true)).await.expect("seed session");
        let addr = seed.local_addr().expect("seed address");
        let mut h = seed
            .add_torrent(
                Metainfo::from_bytes(&torrent).expect("metainfo"),
                seed_dir.path(),
            )
            .expect("add seed");
        let st = h.wait_complete().await;
        assert_eq!(st.state, TorrentState::Seeding);
        (seed, addr)
    });

    let mut group = c.benchmark_group("session_throughput");
    group.sample_size(10);
    group.measurement_time(Duration::from_secs(120));
    group.throughput(Throughput::Bytes(SIZE as u64));
    let cases: [(&str, Option<u64>); 2] = [("unlimited", None), ("limited_huge", Some(1 << 40))];
    for (name, limit) in cases {
        group.bench_function(name, |b| {
            b.iter_custom(|iters| {
                let mut total = Duration::ZERO;
                for _ in 0..iters {
                    total += rt.block_on(async {
                        let dir = tempfile::tempdir().expect("leech dir");
                        let mut cfg = config(false);
                        apply_limit(&mut cfg, limit);
                        let leech = Session::new(cfg).await.expect("leech session");
                        let mut h = leech
                            .add_torrent(
                                Metainfo::from_bytes(&torrent).expect("metainfo"),
                                dir.path(),
                            )
                            .expect("add leech");
                        let start = Instant::now();
                        h.add_peers(vec![addr]).await;
                        let st = h.wait_complete().await;
                        assert_eq!(st.state, TorrentState::Seeding, "leech stats: {st:?}");
                        let took = start.elapsed();
                        leech.shutdown().await;
                        took
                    });
                }
                total
            });
        });
    }
    group.finish();
}

fn apply_limit(cfg: &mut SessionConfig, limit: Option<u64>) {
    cfg.download_limit = limit;
}

criterion_group!(benches, bench);
criterion_main!(benches);
