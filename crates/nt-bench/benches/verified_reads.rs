//! Run with cargo bench -p nt-bench --bench verified_reads.
//! Criterion measures elapsed time and payload throughput. The chunks consumed count disk
//! jobs on the verified-reader path. Use the same groups with the system allocation and CPU
//! profiler for allocations and CPU per MiB, and the 16-reader group for peak RSS.

use std::future::poll_fn;
use std::hint::black_box;
use std::num::NonZeroU64;
use std::path::Path;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use nt_api::FileIndex;
use nt_api::TorrentId;
use nt_api::command::{Command, CommandOutcome, MetainfoSource, StreamingRange};
use nt_api::read::ReadMode;
use nt_bench::data::{self, Built, Layout};
use nt_engine::{Engine, EngineConfig, EngineSettings, MAX_READ_CHUNK, ProxyKind, ProxySettings};
use nt_metainfo::Metainfo;
use nt_session::{Session, SessionConfig, SessionReader, TorrentHandle, TorrentState, UtpPolicy};
use tokio::runtime::Runtime;
use tokio::sync::Semaphore;

const MIB: u64 = 1024 * 1024;
const SIZE: u64 = 8 * MIB;
const WATCHDOG: Duration = Duration::from_secs(60);

fn local_session(listen: bool) -> SessionConfig {
    SessionConfig {
        listen_addr: listen.then(|| "127.0.0.1:0".parse().expect("loopback")),
        enable_dht: false,
        enable_lsd: false,
        enable_portmap: false,
        enable_trackers: false,
        utp: UtpPolicy::Disabled,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("runtime")
}

fn engine(root: &Path) -> Engine {
    Engine::start(EngineConfig {
        state_dir: root.join("state"),
        settings: EngineSettings {
            enable_trackers: false,
            proxy: ProxySettings {
                kind: ProxyKind::Socks5,
                host: "127.0.0.1".into(),
                port: 1,
                force_proxy: true,
                ..ProxySettings::default()
            },
            worker_threads: Some(2),
            ..EngineSettings::default()
        },
    })
    .expect("engine")
}

fn build(root: &Path, name: &str, piece: u32) -> Built {
    data::build(root, name, &Layout::uniform(1, SIZE), piece, 75).expect("fixture")
}

async fn add(engine: &Engine, root: &Path, built: &Built) -> TorrentId {
    let CommandOutcome::Added { id } = engine
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(built.torrent.clone()),
            save_path: root.to_owned(),
            incomplete_path: None,
            paused: false,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .expect("add")
    else {
        panic!("no torrent ID");
    };
    id
}

fn session_add(session: &Session, root: &Path, built: &Built) -> TorrentHandle {
    session
        .add_torrent(Metainfo::from_bytes(&built.torrent).expect("meta"), root)
        .expect("add")
}

async fn complete(mut handle: TorrentHandle) {
    let stats = tokio::time::timeout(WATCHDOG, handle.wait_active_seeding())
        .await
        .expect("complete torrent");
    assert_eq!(stats.state, TorrentState::Seeding);
}

fn verified_local(c: &mut Criterion) {
    let rt = runtime();
    // Synchronous session calls spawn actor tasks on this runtime.
    let _rt = rt.enter();
    let dir = tempfile::tempdir().expect("directory");
    let engine = engine(dir.path());
    let session = rt
        .block_on(Session::new(local_session(false)))
        .expect("session");
    let mut group = c.benchmark_group("verified_local");
    for piece in [16_u32 * 1024, 256 * 1024, 4 * 1024 * 1024] {
        let built = build(dir.path(), &format!("piece-{piece}"), piece);
        let id = rt.block_on(add(&engine, dir.path(), &built));
        let baseline = session_add(&session, dir.path(), &built);
        rt.block_on(complete(baseline.clone()));
        let mut reader = rt
            .block_on(engine.open_reader(id, FileIndex(0), ReadMode::Passive))
            .expect("reader");
        for (alignment, offset) in [("aligned", 0), ("unaligned", 735)] {
            let len = SIZE - offset;
            group.throughput(Throughput::Bytes(len));
            group.bench_function(BenchmarkId::new(format!("{alignment}/pull"), piece), |b| {
                b.iter(|| {
                    rt.block_on(async {
                        reader
                            .seek_range(StreamingRange { offset, len })
                            .expect("range");
                        let mut jobs = 0;
                        while let Some(bytes) = reader.next_chunk().await.expect("chunk") {
                            black_box(bytes);
                            jobs += 1;
                        }
                        black_box(jobs);
                    })
                });
            });
            group.bench_function(
                BenchmarkId::new(format!("{alignment}/read_range"), piece),
                |b| {
                    b.iter(|| {
                        rt.block_on(async {
                            black_box(baseline.read_range(0, offset, len).await.expect("range"));
                        })
                    });
                },
            );
        }
    }
    group.finish();
    rt.block_on(async { tokio::join!(engine.shutdown(), session.shutdown()) });
}

fn slow_consumers(c: &mut Criterion) {
    let rt = runtime();
    // Synchronous session calls spawn actor tasks on this runtime.
    let _rt = rt.enter();
    let dir = tempfile::tempdir().expect("directory");
    let engine = engine(dir.path());
    let ids: Vec<_> = (0..4)
        .map(|i| {
            let built = build(dir.path(), &format!("concurrent-{i}"), 4 * 1024 * 1024);
            rt.block_on(add(&engine, dir.path(), &built))
        })
        .collect();
    let mut group = c.benchmark_group("verified_concurrency");
    group.throughput(Throughput::Bytes((32 * MAX_READ_CHUNK) as u64));
    group.bench_function("16_readers_hold_two_chunks", |b| {
        b.iter(|| {
            rt.block_on(async {
                let mut tasks = tokio::task::JoinSet::new();
                for id in ids.iter().copied().cycle().take(16) {
                    let mut reader = engine
                        .open_reader(id, FileIndex(0), ReadMode::Passive)
                        .await
                        .expect("reader");
                    tasks.spawn(async move {
                        let one = reader
                            .next_chunk()
                            .await
                            .expect("first read")
                            .expect("first chunk");
                        let two = reader
                            .next_chunk()
                            .await
                            .expect("second read")
                            .expect("second chunk");
                        (one, two)
                    });
                }
                let data = tasks.join_all().await;
                assert_eq!(
                    data.iter()
                        .map(|(one, two)| one.len() + two.len())
                        .sum::<usize>(),
                    32 * MAX_READ_CHUNK
                );
                // Readers have dropped, but all four slots for each torrent are still charged.
                let admission = engine
                    .open_reader(ids[0], FileIndex(0), ReadMode::Passive)
                    .await;
                assert_eq!(
                    admission.expect_err("retained payload"),
                    nt_api::read::ReadError::Busy
                );
                black_box(data);
            })
        });
    });
    group.finish();
    rt.block_on(engine.shutdown());
}

async fn open_playback(torrent: &TorrentHandle) -> SessionReader {
    torrent
        .open_verified_read(
            0,
            Some((NonZeroU64::new(MIB).expect("rate"), 1)),
            std::array::from_fn(|_| {
                Arc::new(Semaphore::new(1))
                    .try_acquire_owned()
                    .expect("lease")
            }),
            Arc::new(Semaphore::new(2 * MAX_READ_CHUNK)),
            2,
            None,
        )
        .await
        .expect("reader")
}

fn mixed_downloads(c: &mut Criterion) {
    let rt = runtime();
    // Synchronous session calls spawn actor tasks on this runtime.
    let _rt = rt.enter();
    let source = tempfile::tempdir().expect("source");
    let movies = [
        build(source.path(), "playback", 256 * 1024),
        build(source.path(), "ordinary", 256 * 1024),
    ];
    let (seed, addr) = rt.block_on(async {
        let seed = Session::new(local_session(true)).await.expect("seed");
        for built in &movies {
            complete(session_add(&seed, source.path(), built)).await;
        }
        let addr = seed.local_addr().expect("TCP listener");
        (seed, addr)
    });
    let mut group = c.benchmark_group("verified_download");
    group.sample_size(10);
    for scenario in ["seek_first_byte", "mixed_throughput", "no_reader"] {
        group.throughput(if scenario == "seek_first_byte" {
            Throughput::Elements(1)
        } else {
            Throughput::Bytes(2 * SIZE)
        });
        group.bench_function(scenario, |b| {
            b.iter_custom(|samples| {
                (0..samples)
                    .map(|_| {
                        rt.block_on(async {
                            let dir = tempfile::tempdir().expect("destination");
                            let leech = Session::new(local_session(false)).await.expect("leech");
                            let movie = session_add(&leech, dir.path(), &movies[0]);
                            let ordinary = session_add(&leech, dir.path(), &movies[1]);
                            let reader = if scenario == "no_reader" {
                                None
                            } else {
                                Some(open_playback(&movie).await)
                            };
                            let start = Instant::now();
                            let transfers = async {
                                movie.add_peers(vec![addr]).await;
                                ordinary.add_peers(vec![addr]).await;
                                tokio::join!(complete(movie.clone()), complete(ordinary.clone()));
                            };
                            let playback = async {
                                let reader = reader?;
                                // Poll and cancel pulls at successive positions while the peer connects
                                // and the disk pipeline verifies data. No timing threshold is asserted.
                                for order in 2..18 {
                                    reader.seek(order);
                                    let offset = (order * 735_093) % (SIZE - MAX_READ_CHUNK as u64);
                                    let mut pull = std::pin::pin!(reader.pull(offset, SIZE));
                                    poll_fn(|cx| {
                                        let _ = black_box(pull.as_mut().poll(cx));
                                        Poll::Ready(())
                                    })
                                    .await;
                                    tokio::task::yield_now().await;
                                }
                                reader.seek(18);
                                let offset = SIZE - MAX_READ_CHUNK as u64;
                                let chunk =
                                    tokio::time::timeout(WATCHDOG, reader.pull(offset, SIZE))
                                        .await
                                        .expect("first byte deadline")
                                        .expect("chunk");
                                black_box(chunk);
                                // Sample an unrelated torrent while playback is active.
                                let _ = ordinary
                                    .file_table(Default::default())
                                    .await
                                    .expect("query");
                                Some(start.elapsed())
                            };
                            let ((), first_byte) = tokio::join!(transfers, playback);
                            let total = start.elapsed();
                            leech.shutdown().await;
                            if scenario == "seek_first_byte" {
                                first_byte.expect("playback")
                            } else {
                                total
                            }
                        })
                    })
                    .sum()
            });
        });
    }
    group.finish();
    rt.block_on(seed.shutdown());
}

criterion_group!(benches, verified_local, slow_consumers, mixed_downloads);
criterion_main!(benches);
