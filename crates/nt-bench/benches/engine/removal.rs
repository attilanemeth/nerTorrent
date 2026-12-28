//! Run with `cargo bench -p nt-bench --bench engine -- 'engine/(remove|removal)'`.

use std::time::{Duration, Instant};

use criterion::Criterion;
use nt_api::command::{Command, CommandErrorCode, CommandOutcome, MetainfoSource};
use nt_bench::data::{self, Layout};
use nt_engine::{Engine, EngineConfig, EngineSettings, ProxyKind, ProxySettings, RemovalSavePhase};

pub(super) fn bench(c: &mut Criterion) {
    const FILES: usize = 3;
    const TIMEOUT: Duration = Duration::from_secs(5);
    const RETRY_INTERVAL: Duration = Duration::from_millis(1);

    let dir = tempfile::tempdir().expect("benchmark directory");
    let save_path = dir.path().join("downloads");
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
            proxy: ProxySettings {
                kind: ProxyKind::Socks5,
                host: "127.0.0.1".into(),
                port: 1,
                force_proxy: true,
                ..ProxySettings::default()
            },
            ..EngineSettings::default()
        },
    })
    .expect("benchmark engine");
    let layout = Layout::uniform(FILES, 16 * 1024);
    let payload_files: [_; FILES] = std::array::from_fn(|i| {
        let [directory, file] = Layout::path(i);
        save_path.join("payload").join(directory).join(file)
    });
    let write_payload = || {
        data::build(&save_path, "payload", &layout, 16 * 1024, 1)
            .expect("benchmark payload")
            .torrent
    };
    let torrent = write_payload();
    let add = || Command::AddTorrent {
        root_name: None,
        path_mappings: Vec::new(),
        source: MetainfoSource::Bytes(torrent.clone()),
        incomplete_path: None,
        save_path: save_path.clone(),
        paused: true,
        preallocation: None,
        file_priorities: Vec::new(),
        labels: Vec::new(),
    };
    let CommandOutcome::Added { mut id } = runtime
        .block_on(engine.command(add()))
        .expect("add benchmark torrent")
    else {
        panic!("expected a torrent ID");
    };
    let readd = || async {
        loop {
            match engine.command(add()).await {
                Ok(CommandOutcome::Added { id }) => break id,
                Err(error) if error.code == CommandErrorCode::Busy => {
                    tokio::time::sleep(RETRY_INTERVAL).await;
                }
                result => panic!("expected a torrent ID or Busy, got {result:?}"),
            }
        }
    };

    c.bench_function("engine/remove_and_readd", |b| {
        b.iter_custom(|iterations| {
            let mut elapsed = Duration::ZERO;
            for _ in 0..iterations {
                write_payload();
                let start = Instant::now();
                id = runtime.block_on(async {
                    tokio::time::timeout(TIMEOUT, async {
                        assert_eq!(
                            engine
                                .command(Command::Remove {
                                    id,
                                    delete_files: true,
                                })
                                .await
                                .expect("remove benchmark torrent"),
                            CommandOutcome::Accepted,
                        );
                        readd().await
                    })
                    .await
                    .expect("benchmark removal and re-add timed out")
                });
                elapsed += start.elapsed();
                assert!(payload_files.iter().all(|path| !path.exists()));
            }
            elapsed
        });
    });

    let CommandOutcome::Added { id: other } = runtime
        .block_on(engine.command(Command::AddMagnet {
            uri: format!("magnet:?xt=urn:btih:{:040x}", 1),
            incomplete_path: None,
            save_path: save_path.clone(),
            paused: true,
            preallocation: None,
            select_files_before_download: false,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        }))
        .expect("add query target")
    else {
        panic!("expected a torrent ID");
    };
    // Hold the writer for a controlled interval. Report the two latencies independently.
    const SAVE_DELAY: Duration = Duration::from_millis(5);
    let mut group = c.benchmark_group("engine/removal");
    for (name, sample_read) in [("concurrent_settings_read", true), ("reply", false)] {
        group.bench_function(name, |b| {
            b.iter_custom(|iterations| {
                runtime.block_on(async {
                    let mut elapsed = Duration::ZERO;
                    for _ in 0..iterations {
                        let (entered, release) =
                            engine.gate_removal_save(id, RemovalSavePhase::Publish);
                        let remove = async {
                            let start = Instant::now();
                            assert_eq!(
                                engine
                                    .command(Command::Remove {
                                        id,
                                        delete_files: false
                                    })
                                    .await
                                    .expect("remove benchmark torrent"),
                                CommandOutcome::Accepted,
                            );
                            start.elapsed()
                        };
                        let during_save = async {
                            entered.await.expect("writer entered");
                            let read = async {
                                let start = Instant::now();
                                let result = engine
                                    .torrent_settings(&[other])
                                    .await
                                    .expect("read settings");
                                assert!(result.torrents.contains_key(&other));
                                start.elapsed()
                            };
                            let unblock = async {
                                tokio::time::sleep(SAVE_DELAY).await;
                                release.send(Ok(())).expect("release writer");
                            };
                            tokio::join!(read, unblock).0
                        };
                        let (reply, read) = tokio::time::timeout(TIMEOUT, async {
                            tokio::join!(remove, during_save)
                        })
                        .await
                        .expect("concurrent removal and read");
                        elapsed += if sample_read { read } else { reply };
                        id = tokio::time::timeout(TIMEOUT, readd())
                            .await
                            .expect("re-add torrent");
                    }
                    elapsed
                })
            });
        });
    }
    group.finish();
    runtime.block_on(engine.shutdown());
}
