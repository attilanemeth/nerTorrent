//! Wall time to execute one virtual minute of settled, peerless torrents, including
//! the session queue task. Fixtures and startup checks are outside the measurement.

#![forbid(unsafe_code)]

use std::time::Duration;

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::queue::QueueConfig;
use nt_session::{Session, SessionConfig, UtpPolicy};
use tokio::runtime::Builder;

const MINUTE: Duration = Duration::from_secs(60);

fn idle_torrents(c: &mut Criterion) {
    let mut group = c.benchmark_group("peerless_seeds_per_virtual_minute");
    for count in [100, 1000] {
        let runtime = Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let dir = tempfile::tempdir().expect("seed directory");
        let (session, mut seeds) = runtime.block_on(async {
            let session = Session::new(SessionConfig {
                listen_addr: None,
                enable_trackers: false,
                enable_dht: false,
                enable_lsd: false,
                enable_portmap: false,
                enable_webseeds: false,
                raise_fd_limit: false,
                utp: UtpPolicy::Disabled,
                queue: QueueConfig::unlimited(),
                ..SessionConfig::default()
            })
            .await
            .expect("socketless session");
            let mut seeds = Vec::with_capacity(count);
            for index in 0..count {
                let name = format!("seed-{index}");
                std::fs::write(dir.path().join(&name), b"x").expect("seed file");
                let info = OwnedValue::dict()
                    .with("name", name.as_str())
                    .with("length", 1)
                    .with("piece length", 16384)
                    .with("pieces", nt_hash::sha1(b"x").0.to_vec());
                let bytes = OwnedValue::dict().with("info", info).to_bytes();
                let meta = Metainfo::from_bytes(&bytes).expect("fixture metainfo");
                seeds.push(session.add_torrent(meta, dir.path()).expect("add seed"));
            }
            for seed in &mut seeds {
                assert!(
                    tokio::time::timeout(MINUTE, seed.wait_active_seeding())
                        .await
                        .expect("seed ready")
                        .is_active_seeding()
                );
            }
            tokio::time::pause();
            // Allow already armed active ticks to settle before timing.
            tokio::time::sleep(MINUTE).await;
            (session, seeds)
        });

        group.bench_function(BenchmarkId::from_parameter(count), |b| {
            b.iter(|| runtime.block_on(async { tokio::time::sleep(MINUTE).await }));
        });

        runtime.block_on(async {
            tokio::time::resume();
            for seed in seeds.drain(..) {
                seed.shutdown().await;
            }
            session.shutdown().await;
        });
    }
    group.finish();
}

criterion_group!(benches, idle_torrents);
criterion_main!(benches);
