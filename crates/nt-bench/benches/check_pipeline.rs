//! v1 check pipeline with the real disk and hash pools and no torrent actor.
//! Run with `cargo bench -p nt-bench --bench check_pipeline -- --quick`.
//!
//! The window holds one slot per 4 MiB read until its digest is verified.
//! The disk-queue experiment holds that window at eight and varies the bytes
//! waiting for a disk worker. Workers release the queue charge on dequeue.
//! Run `cargo bench -p nt-bench --bench check_pipeline -- check_bound_warm`
//! for the single-file scan with warm OS page cache and fresh bound handles.

#![forbid(unsafe_code)]

#[path = "check_path/fixture.rs"]
mod fixture;

use std::cell::OnceCell;
use std::io;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use bytes::Bytes;
use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use nt_core::{Id20, PieceIndex};
use nt_hash::{HashAlgo, HashJob, HashOutput, HasherPool, sha1};
use nt_storage::bound::{BoundFilePool, BoundFileStorage, SaveDirectory};
use nt_storage::{DEFAULT_QUEUED_READ_BYTES, DiskJob, DiskPool, FilePool, FileStorage, Storage};

use fixture::{GIB, HANDLE_CAP, MIB, payload};

const PIECE_LEN: u32 = 4 * MIB;
const PIECES: u32 = (GIB / PIECE_LEN as u64) as u32;
const HASH_PIECES: u32 = 64;
const DISK_THREADS: usize = 4;
const HASH_THREADS: usize = 2;
const QUEUE_JOBS: usize = 16;
const TIMEOUT: Duration = Duration::from_secs(10);

enum Event {
    Read(PieceIndex, io::Result<Bytes>),
    Hashed(PieceIndex, HashOutput),
}

fn submit_hash(pool: &HasherPool, tx: &mpsc::SyncSender<Event>, piece: PieceIndex, data: Bytes) {
    let tx = tx.clone();
    pool.submit(HashJob {
        algo: HashAlgo::Sha1,
        data: vec![data],
        on_done: Box::new(move |hash| {
            let _ = tx.send(Event::Hashed(piece, hash));
        }),
    })
    .expect("submit hash job within window");
}

fn hash_only(c: &mut Criterion) {
    let data = OnceCell::new();
    let mut group = c.benchmark_group("check_hash_sha1_4mib");
    group.sample_size(10);
    group.throughput(Throughput::BytesDecimal(u64::from(HASH_PIECES * PIECE_LEN)));
    let pool = HasherPool::new(HASH_THREADS, QUEUE_JOBS);
    for window in [1, 2, 4, 8] {
        group.bench_function(BenchmarkId::from_parameter(window), |b| {
            let (data, hashes): &(Vec<Bytes>, Vec<Id20>) = data.get_or_init(|| {
                let data: Vec<_> = (0..HASH_PIECES)
                    .map(|i| Bytes::from(vec![i as u8; PIECE_LEN as usize]))
                    .collect();
                let hashes = data.iter().map(|piece| sha1(piece)).collect();
                (data, hashes)
            });
            b.iter(|| {
                let (tx, rx) = mpsc::sync_channel(window as usize);
                let submit = |i| submit_hash(&pool, &tx, PieceIndex(i), data[i as usize].clone());
                for i in 0..window {
                    submit(i);
                }
                for done in 0..HASH_PIECES {
                    let Event::Hashed(piece, hash) =
                        rx.recv_timeout(TIMEOUT).expect("hash timeout")
                    else {
                        panic!("unexpected read event");
                    };
                    assert_eq!(hash, HashOutput::Sha1(hashes[piece.0 as usize]));
                    if done + window < HASH_PIECES {
                        submit(done + window);
                    }
                }
            });
        });
    }
    group.finish();
}

fn run_reads(
    storage: &Arc<dyn Storage>,
    disk: &DiskPool,
    hash_pool: Option<&HasherPool>,
    hashes: &[Id20],
    window: u32,
) {
    let (tx, rx) = mpsc::sync_channel(window as usize);
    let submit = |i| {
        let piece = PieceIndex(i);
        let tx = tx.clone();
        disk.submit_blocking(DiskJob::VerifyRead {
            storage: Arc::clone(storage),
            piece,
            offset: 0,
            len: PIECE_LEN,
            on_done: Box::new(move |result| {
                let _ = tx.send(Event::Read(piece, result));
            }),
        })
        .expect("submit read within queue byte limit");
    };
    for i in 0..window {
        submit(i);
    }
    for done in 0..PIECES {
        loop {
            match rx.recv_timeout(TIMEOUT).expect("check pipeline timeout") {
                Event::Read(piece, result) => {
                    let data = result.expect("read piece");
                    assert_eq!(data.len(), PIECE_LEN as usize);
                    if let Some(pool) = hash_pool {
                        submit_hash(pool, &tx, piece, data);
                        continue;
                    }
                }
                Event::Hashed(piece, hash) => {
                    assert_eq!(hash, HashOutput::Sha1(hashes[piece.0 as usize]));
                }
            }
            break;
        }
        if done + window < PIECES {
            submit(done + window);
        }
    }
}

fn check_pipeline(c: &mut Criterion) {
    let mut group = c.benchmark_group("check_pipeline_1gib_4mib");
    group.sample_size(10);
    group.throughput(Throughput::BytesDecimal(GIB));
    for files in [1, 500] {
        let fixture = OnceCell::new();
        let disk = DiskPool::new(DISK_THREADS, QUEUE_JOBS);
        let hash = HasherPool::new(HASH_THREADS, QUEUE_JOBS);
        for (stage, hash) in [("read", None), ("read_hash", Some(&hash))] {
            for window in [1, 2, 4, 8] {
                let id = BenchmarkId::new(format!("{files}_files/{stage}"), window);
                group.bench_function(id, |b| {
                    let (root, layout, hashes) = fixture.get_or_init(|| {
                        let (root, layout, meta) = payload(files, PIECE_LEN);
                        let hashes = (0..PIECES)
                            .map(|i| {
                                Id20(*meta.piece_hash_v1(PieceIndex(i)).expect("v1 piece hash"))
                            })
                            .collect::<Vec<_>>();
                        (root, layout, hashes)
                    });
                    b.iter_batched_ref(
                        || {
                            Arc::new(FileStorage::new(
                                root.path(),
                                layout.clone(),
                                Arc::new(FilePool::new(HANDLE_CAP)),
                            )) as Arc<dyn Storage>
                        },
                        |storage| run_reads(storage, &disk, hash, hashes, window),
                        BatchSize::PerIteration,
                    );
                });
            }
        }
    }
    group.finish();
}

fn disk_queue(c: &mut Criterion) {
    let mut group = c.benchmark_group("check_disk_queue_500x4mib");
    group.sample_size(10);
    group.throughput(Throughput::BytesDecimal(GIB));
    let fixture = OnceCell::new();
    for queue_mib in [4, 8, 16, DEFAULT_QUEUED_READ_BYTES / MIB as usize] {
        group.bench_function(BenchmarkId::new("queue_mib", queue_mib), |b| {
            let (root, layout, _) = fixture.get_or_init(|| payload(500, PIECE_LEN));
            let disk =
                DiskPool::with_read_queue_bytes(DISK_THREADS, QUEUE_JOBS, queue_mib * MIB as usize);
            b.iter_batched_ref(
                || {
                    Arc::new(FileStorage::new(
                        root.path(),
                        layout.clone(),
                        Arc::new(FilePool::new(HANDLE_CAP)),
                    )) as Arc<dyn Storage>
                },
                |storage| run_reads(storage, &disk, None, &[], 8),
                BatchSize::PerIteration,
            );
        });
    }
    group.finish();
}

fn check_bound_warm(c: &mut Criterion) {
    let mut group = c.benchmark_group("check_bound_warm_1gib_4mib");
    group.sample_size(20);
    group.throughput(Throughput::Bytes(GIB));
    let fixture = OnceCell::new();
    let disk = DiskPool::new(DISK_THREADS, QUEUE_JOBS);
    let hash = HasherPool::new(HASH_THREADS, QUEUE_JOBS);
    for (stage, hash) in [("read", None), ("read_hash", Some(&hash))] {
        group.bench_function(stage, |b| {
            let (_root, directory, layout, hashes) = fixture.get_or_init(|| {
                // Writing the payload and Criterion's warmup populate the OS page cache.
                let (root, layout, meta) = payload(1, PIECE_LEN);
                let directory = SaveDirectory::open(root.path()).expect("bind save root");
                let hashes = (0..PIECES)
                    .map(|i| Id20(*meta.piece_hash_v1(PieceIndex(i)).expect("v1 piece hash")))
                    .collect::<Vec<_>>();
                (root, directory, layout, hashes)
            });
            b.iter_batched_ref(
                || {
                    let prepared = layout
                        .clone()
                        .output_path_keys_in(directory)
                        .expect("prepare layout");
                    Arc::new(BoundFileStorage::new(
                        prepared,
                        Arc::new(BoundFilePool::default()),
                    )) as Arc<dyn Storage>
                },
                |storage| run_reads(storage, &disk, hash, hashes, 4),
                BatchSize::PerIteration,
            );
        });
    }
    group.finish();
}

criterion_group!(
    benches,
    hash_only,
    check_pipeline,
    disk_queue,
    check_bound_warm
);
criterion_main!(benches);
