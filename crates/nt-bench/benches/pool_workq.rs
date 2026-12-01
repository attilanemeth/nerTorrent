#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used)]

use std::hint::black_box;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::sync_channel;
use std::time::{Duration, Instant};

use bytes::Bytes;
use criterion::measurement::WallTime;
use criterion::{
    BenchmarkGroup, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main,
};
use nt_core::{BLOCK_SIZE, PieceIndex};
use nt_hash::{HashAlgo, HashJob, HasherPool};
use nt_storage::{DiskJob, DiskPool, Storage, StorageLayout};

const QUEUE_CAP: usize = 64;
const BATCH: usize = 256;
const TIMEOUT: Duration = Duration::from_secs(5);
static BLOCK: [u8; BLOCK_SIZE as usize] = [0x5a; BLOCK_SIZE as usize];

struct NoopStorage(StorageLayout);

impl Storage for NoopStorage {
    fn layout(&self) -> &StorageLayout {
        &self.0
    }

    fn write(&self, _: PieceIndex, _: u32, _: &[Bytes]) -> io::Result<()> {
        unreachable!("benchmark submits only flush jobs")
    }

    fn read(&self, _: PieceIndex, _: u32, _: u32) -> io::Result<Bytes> {
        unreachable!("benchmark submits only flush jobs")
    }

    fn flush(&self) -> io::Result<()> {
        Ok(())
    }
}

fn measure<J>(
    group: &mut BenchmarkGroup<'_, WallTime>,
    workers: usize,
    job: impl Fn(Box<dyn FnOnce() + Send>) -> J,
    submit: impl Fn(J) -> Instant,
    submit_blocking: impl Fn(J),
) {
    group.throughput(Throughput::Elements(1));
    group.bench_function(BenchmarkId::new("latency", workers), |b| {
        let (tx, rx) = sync_channel(1);
        b.iter_custom(|iterations| {
            let mut elapsed = Duration::ZERO;
            for _ in 0..iterations {
                let tx = tx.clone();
                let started = submit(job(Box::new(move || tx.send(Instant::now()).unwrap())));
                elapsed += rx.recv_timeout(TIMEOUT).unwrap().duration_since(started);
            }
            elapsed
        });
    });

    group.throughput(Throughput::Elements(BATCH as u64));
    group.bench_function(BenchmarkId::new("throughput", workers), |b| {
        let (tx, rx) = sync_channel(1);
        let remaining = Arc::new(AtomicUsize::new(0));
        b.iter(|| {
            remaining.store(BATCH, Ordering::Relaxed);
            for _ in 0..BATCH {
                let (remaining, tx) = (Arc::clone(&remaining), tx.clone());
                submit_blocking(job(Box::new(move || {
                    if remaining.fetch_sub(1, Ordering::Relaxed) == 1 {
                        tx.send(()).unwrap();
                    }
                })));
            }
            rx.recv_timeout(TIMEOUT).unwrap();
        });
    });
}

fn pool_workq(c: &mut Criterion) {
    let mut hash = c.benchmark_group("pool_sha1_16kib");
    for workers in [1, 2, 4] {
        let pool = HasherPool::new(workers, QUEUE_CAP);
        assert_eq!(pool.threads(), workers);
        measure(
            &mut hash,
            workers,
            |done| HashJob {
                algo: HashAlgo::Sha1,
                data: vec![Bytes::from_static(&BLOCK)],
                on_done: Box::new(move |digest| {
                    black_box(digest);
                    done();
                }),
            },
            |job| {
                let started = Instant::now();
                pool.submit(job).unwrap();
                started
            },
            |job| pool.submit_blocking(job).unwrap(),
        );
    }
    hash.finish();

    let storage: Arc<dyn Storage> = Arc::new(NoopStorage(StorageLayout::new(vec![], 16).unwrap()));
    let mut disk = c.benchmark_group("pool_disk_noop");
    for workers in [1, 2, 4] {
        let pool = DiskPool::new(workers, QUEUE_CAP);
        assert_eq!(pool.threads(), workers);
        measure(
            &mut disk,
            workers,
            |done| DiskJob::Flush {
                storage: Arc::clone(&storage),
                on_done: Box::new(move |result| {
                    result.unwrap();
                    done();
                }),
            },
            |job| {
                let started = Instant::now();
                pool.try_submit(job).unwrap();
                started
            },
            |job| pool.submit_blocking(job).unwrap(),
        );
    }
    disk.finish();
}

criterion_group!(benches, pool_workq);
criterion_main!(benches);
