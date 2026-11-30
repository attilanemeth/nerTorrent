//! Run with `cargo bench -p nt-bench --bench storage_read`.
//!
//! The sequential cases serve a 64 MiB pass over a temporary file with a warm OS
//! page cache. This benchmarks the synchronous backend used by disk workers.
//! The cached case uses the default 8 MiB LRU, with one miss and 15 hits per piece.
//! The concurrent case measures four workers requesting distinct blocks of the same
//! cold piece per round, cycling through the 64 MiB file to keep the piece cache cold.

#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used)]

use std::fs::File;
use std::hint::black_box;
use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use nt_core::{BLOCK_SIZE, BlockRef, PieceIndex};
use nt_storage::read_batch::{ReadBatch, ReadCacheConfig};
use nt_storage::{
    DEFAULT_MAX_OPEN_FILES, FilePool, FileStorage, LayoutFile, Storage, StorageLayout,
};

const FILE_BYTES: u64 = 64 * 1024 * 1024;
const PIECE_BYTES: u32 = 256 * 1024;
const WORKERS: usize = 4;

fn storage_read(c: &mut Criterion) {
    let root = tempfile::tempdir().unwrap();
    let mut file = File::create(root.path().join("payload")).unwrap();
    let piece_count = (FILE_BYTES / u64::from(PIECE_BYTES)) as u32;
    for piece in 0..piece_count {
        file.write_all(&vec![piece as u8; PIECE_BYTES as usize])
            .unwrap();
    }
    drop(file);

    let layout = StorageLayout::new(
        vec![LayoutFile {
            path: "payload".into(),
            length: FILE_BYTES,
            pad: false,
        }],
        PIECE_BYTES,
    )
    .unwrap();
    let uncached = FileStorage::new(
        root.path(),
        layout.clone(),
        Arc::new(FilePool::with_read_cache(
            DEFAULT_MAX_OPEN_FILES,
            ReadCacheConfig {
                max_bytes: 0,
                read_ahead: false,
            },
        )),
    );
    let cached = FileStorage::new(root.path(), layout, Arc::new(FilePool::default()));
    let batches: Vec<_> = (0..piece_count)
        .map(|index| {
            let piece = PieceIndex(index);
            let blocks: Vec<_> = (0..PIECE_BYTES)
                .step_by(BLOCK_SIZE as usize)
                .map(|offset| BlockRef {
                    piece,
                    offset,
                    len: BLOCK_SIZE,
                })
                .collect();
            let singles: Vec<_> = blocks
                .iter()
                .map(|block| ReadBatch::new(piece, std::slice::from_ref(block)).unwrap())
                .collect();
            (ReadBatch::new(piece, &blocks).unwrap(), singles)
        })
        .collect();

    let mut group = c.benchmark_group("storage_read/64MiB-256KiB");
    group.throughput(Throughput::Bytes(FILE_BYTES));
    group.bench_function("pread_16KiB", |b| {
        b.iter(|| {
            for (batch, _) in &batches {
                for block in batch.blocks() {
                    black_box(uncached.read(block.piece, block.offset, block.len).unwrap());
                }
            }
        });
    });
    group.bench_function("coalesced_256KiB", |b| {
        b.iter(|| {
            for (batch, _) in &batches {
                black_box(uncached.read_blocks(batch).unwrap());
            }
        });
    });
    group.bench_function("cached_16KiB", |b| {
        b.iter(|| {
            for (_, singles) in &batches {
                for batch in singles {
                    black_box(cached.read_blocks(batch).unwrap());
                }
            }
        });
    });
    group.finish();

    let mut group = c.benchmark_group("storage_read/256KiB-cold-piece");
    group.throughput(Throughput::Bytes(u64::from(BLOCK_SIZE) * WORKERS as u64));
    group.bench_function("4_workers", |b| {
        let round = Barrier::new(WORKERS + 1);
        let stop = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for worker in 0..WORKERS {
                let (round, stop, cached, batches) = (&round, &stop, &cached, &batches);
                scope.spawn(move || {
                    for (_, singles) in batches.iter().cycle() {
                        round.wait();
                        if stop.load(Ordering::Relaxed) {
                            break;
                        }
                        black_box(cached.read_blocks(&singles[worker]).unwrap());
                        round.wait();
                    }
                });
            }
            b.iter(|| {
                round.wait();
                round.wait();
            });
            stop.store(true, Ordering::Relaxed);
            round.wait();
        });
    });
    group.finish();
}

criterion_group!(benches, storage_read);
criterion_main!(benches);
