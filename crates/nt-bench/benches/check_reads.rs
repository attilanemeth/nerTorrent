//! Run with `cargo bench -p nt-bench --bench check_reads -- --quick`.
//!
//! `check_v1_1gib` measures Session::add_torrent through a successful full check,
//! including the actor, DiskPool ReadPiece jobs, FileStorage and SHA-1 on HasherPool.
//! Each iteration starts with no resume record, so reopening the torrent really rechecks
//! every piece. Criterion reports decimal MB/s. The printed pieces_rechecked counter is
//! the number of logical whole-piece read jobs. A job can span multiple filesystem reads.
//!
//! `spill_readback_v1_64mib` measures the storage stage in isolation. Write-through
//! jobs populate the ordinary payload file during setup. The timed pass submits one
//! DiskPool ReadPiece job per piece, transfers its buffer to HasherPool and verifies
//! SHA-1, with at most 16 pieces in flight. Use peer_delivery for the live spill path
//! with the session's own admission and backpressure. Both cases reuse the OS page
//! cache across passes. Upload read_blocks batching and its piece cache are separate paths.

#![forbid(unsafe_code)]

use std::cell::OnceCell;
use std::path::Path;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use bytes::Bytes;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use nt_bench::data::{Layout, build};
use nt_core::{BLOCK_SIZE, Id20, PieceIndex};
use nt_hash::{HashAlgo, HashJob, HashOutput, HasherPool, sha1};
use nt_metainfo::Metainfo;
use nt_session::{Session, SessionConfig, TorrentState};
use nt_storage::{DiskJob, DiskPool, FilePool, FileStorage, LayoutFile, Storage, StorageLayout};
use tokio::runtime::Builder;
use tokio::time::timeout;

const GIB: u64 = 1024 * 1024 * 1024;
const MIB: u32 = 1024 * 1024;
const SMALL_PIECE: u32 = MIB / 4;
const LARGE_PIECE: u32 = 4 * MIB;
const DISK_THREADS: usize = 4;
const HASHER_THREADS: usize = 2;
const TIMEOUT: Duration = Duration::from_secs(10);

fn check_reads(c: &mut Criterion) {
    let runtime = Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("create check runtime");
    let mut group = c.benchmark_group("check_v1_1gib");
    group.sample_size(10);
    group.measurement_time(Duration::from_secs(2));
    group.throughput(Throughput::BytesDecimal(GIB));
    for files in [1u64, 500] {
        let layout = Layout {
            sizes: (0..files)
                .map(|i| GIB / files + u64::from(i < GIB % files))
                .collect(),
        };
        for (label, piece_len) in [("256KiB", SMALL_PIECE), ("4MiB", LARGE_PIECE)] {
            let fixture = OnceCell::new();
            let id = BenchmarkId::new(format!("{files}_files"), label);
            group.bench_function(id, |b| {
                let (meta, session, root) = fixture.get_or_init(|| {
                    let root = tempfile::tempdir().expect("create check fixture directory");
                    let built = build(root.path(), "check", &layout, piece_len, 42)
                        .expect("write check fixture");
                    let meta = Metainfo::from_bytes(&built.torrent).expect("parse check fixture");
                    let session = runtime
                        .block_on(Session::new(SessionConfig {
                            listen_addr: None,
                            enable_trackers: false,
                            enable_dht: false,
                            enable_pex: false,
                            enable_portmap: false,
                            state_dir: None,
                            store_buffer_bytes: 32 * MIB as usize,
                            disk_threads: DISK_THREADS,
                            hasher_threads: HASHER_THREADS,
                            max_open_files: 512,
                            queue: nt_session::queue::QueueConfig::unlimited(),
                            ..SessionConfig::default()
                        }))
                        .expect("start check session");
                    eprintln!(
                        "check_v1_1gib/{files}_files/{label}: {} read jobs per pass",
                        meta.num_pieces()
                    );
                    (meta, session, root)
                });
                b.iter_custom(|iterations| {
                    runtime.block_on(async {
                        let mut total = Duration::ZERO;
                        for _ in 0..iterations {
                            let meta = meta.clone();
                            let start = Instant::now();
                            let mut torrent = session
                                .add_torrent(meta, root.path())
                                .expect("add check torrent");
                            let stats = timeout(TIMEOUT, torrent.wait_complete())
                                .await
                                .expect("full check timed out");
                            total += start.elapsed();
                            assert_eq!(stats.state, TorrentState::Seeding, "{stats:?}");
                            assert_eq!(stats.verified_bytes, GIB);
                            assert_eq!(stats.pieces_rechecked, stats.pieces_total);
                            torrent.shutdown().await;
                        }
                        total
                    })
                });
            });
        }
    }
    group.finish();
}

const SPILL_BYTES: u32 = 64 * MIB;
const SPILL_PIECES: u32 = SPILL_BYTES / SMALL_PIECE;
const IN_FLIGHT: usize = 16;

fn stage_spill(root: &Path, disk: &DiskPool) -> (Arc<dyn Storage>, Vec<Id20>) {
    let layout = StorageLayout::new(
        vec![LayoutFile {
            path: "spill.bin".into(),
            length: u64::from(SPILL_BYTES),
            pad: false,
        }],
        SMALL_PIECE,
    )
    .expect("create spill layout");
    let storage: Arc<dyn Storage> = Arc::new(
        FileStorage::new(root, layout, Arc::new(FilePool::default())).with_sync_threshold(0),
    );
    let (done, writes) = mpsc::sync_channel(1);
    let hashes = (0..SPILL_PIECES)
        .map(|piece| {
            let payload = Bytes::from(vec![piece as u8; SMALL_PIECE as usize]);
            let expected = sha1(&payload);
            let blocks = (0..payload.len())
                .step_by(BLOCK_SIZE as usize)
                .map(|offset| payload.slice(offset..offset + BLOCK_SIZE as usize))
                .collect();
            let done = done.clone();
            disk.try_submit(DiskJob::Write {
                storage: Arc::clone(&storage),
                piece: PieceIndex(piece),
                offset: 0,
                blocks,
                permit: None,
                on_done: Box::new(move |result| {
                    let _ = done.send(result);
                }),
            })
            .expect("submit write-through job");
            writes
                .recv_timeout(TIMEOUT)
                .expect("write-through job timed out")
                .expect("write spill fixture");
            expected
        })
        .collect();
    (storage, hashes)
}

fn verify_spill(
    storage: &Arc<dyn Storage>,
    disk: &DiskPool,
    hasher: &HasherPool,
    hashes: &[Id20],
) -> usize {
    let (read_done, reads) = mpsc::sync_channel(IN_FLIGHT);
    let (hash_done, verdicts) = mpsc::sync_channel(IN_FLIGHT);
    let mut read_jobs = 0;
    for batch in hashes.chunks(IN_FLIGHT) {
        for &expected in batch {
            let done = read_done.clone();
            disk.try_submit(DiskJob::ReadPiece {
                storage: Arc::clone(storage),
                piece: PieceIndex(read_jobs),
                on_done: Box::new(move |result| {
                    let _ = done.send((expected, result));
                }),
            })
            .expect("submit spill read");
            read_jobs += 1;
        }
        for _ in batch {
            let (expected, result) = reads.recv_timeout(TIMEOUT).expect("spill read timed out");
            let done = hash_done.clone();
            hasher
                .submit(HashJob {
                    algo: HashAlgo::Sha1,
                    data: vec![result.expect("read spilled piece")],
                    on_done: Box::new(move |actual| {
                        let _ = done.send(actual == HashOutput::Sha1(expected));
                    }),
                })
                .expect("submit spill verification");
        }
        for _ in batch {
            assert!(
                verdicts
                    .recv_timeout(TIMEOUT)
                    .expect("spill hash timed out"),
                "spilled piece failed verification"
            );
        }
    }
    read_jobs as usize
}

fn spill_reads(c: &mut Criterion) {
    let mut group = c.benchmark_group("spill_readback_v1_64mib");
    group.measurement_time(Duration::from_secs(1));
    group.throughput(Throughput::BytesDecimal(u64::from(SPILL_BYTES)));
    let fixture = OnceCell::new();
    group.bench_function("256KiB", |b| {
        let (storage, disk, hasher, hashes, _root) = fixture.get_or_init(|| {
            let root = tempfile::tempdir().expect("create spill fixture directory");
            let disk = DiskPool::new(DISK_THREADS, IN_FLIGHT);
            let hasher = HasherPool::new(HASHER_THREADS, IN_FLIGHT);
            let (storage, hashes) = stage_spill(root.path(), &disk);
            eprintln!(
                "spill_readback_v1_64mib/256KiB: {} read jobs per pass",
                hashes.len()
            );
            (storage, disk, hasher, hashes, root)
        });
        b.iter(|| {
            assert_eq!(verify_spill(storage, disk, hasher, hashes), hashes.len());
        });
    });
    group.finish();
}

criterion_group!(benches, check_reads, spill_reads);
criterion_main!(benches);
