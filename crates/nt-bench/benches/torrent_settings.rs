//! Run with `cargo bench -p nt-bench --bench torrent_settings`.

use std::hint::black_box;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use nt_api::command::{Command, CommandOutcome};
use nt_engine::{Engine, EngineConfig, EngineSettings};

fn torrent_settings(c: &mut Criterion) {
    const TORRENTS: u64 = 512;
    let dir = tempfile::tempdir().expect("temporary engine directory");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("benchmark runtime");
    let engine = Engine::start(EngineConfig {
        state_dir: dir.path().join("state"),
        settings: EngineSettings {
            listen_port: 0,
            enable_dht: false,
            enable_lsd: false,
            enable_portmap: false,
            enable_trackers: false,
            worker_threads: Some(2),
            ..EngineSettings::default()
        },
    })
    .expect("benchmark engine");
    let save_path = dir.path().join("downloads");
    std::fs::create_dir(&save_path).expect("benchmark save directory");
    let ids = runtime.block_on(async {
        let mut ids = Vec::new();
        for index in 1..=TORRENTS {
            let added = engine
                .command(Command::AddMagnet {
                    uri: format!("magnet:?xt=urn:btih:{index:040x}"),
                    incomplete_path: None,
                    save_path: save_path.clone(),
                    paused: true,
                    preallocation: None,
                    select_files_before_download: false,
                    file_priorities: Vec::new(),
                    labels: Vec::new(),
                })
                .await
                .expect("add benchmark magnet");
            let CommandOutcome::Added { id } = added else {
                panic!("expected a torrent ID");
            };
            ids.push(id);
        }
        ids
    });
    let mut group = c.benchmark_group("torrent_settings_512");
    group.throughput(Throughput::Elements(TORRENTS));
    group.bench_function("sequential", |b| {
        b.iter(|| {
            runtime.block_on(async {
                for &id in &ids {
                    let (detail, _) = engine
                        .detail_tables(id, Default::default(), 0)
                        .await
                        .expect("single torrent settings");
                    black_box((detail.limits, detail.seeding_goals));
                }
            })
        });
    });
    group.bench_function("batch", |b| {
        b.iter(|| {
            black_box(
                runtime
                    .block_on(engine.torrent_settings(&ids))
                    .expect("batched settings"),
            )
        });
    });
    group.finish();
    runtime.block_on(engine.shutdown());
}

criterion_group!(benches, torrent_settings);
criterion_main!(benches);
