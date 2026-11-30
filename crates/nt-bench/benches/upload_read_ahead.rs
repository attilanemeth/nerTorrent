//! Upload reads from large pieces through the bound storage and its default 8 MiB
//! read cache. Run with `cargo bench -p nt-bench --bench upload_read_ahead`.
//!
//! The payload is 64 MiB of 4 MiB pieces in a temporary file with a warm OS page
//! cache, so the numbers measure read amplification as copy and syscall cost.
//! Throughput is the payload bytes served to the simulated peers.
//!
//! - `sequential`: one peer streams every piece in order, one 16 KiB block per batch.
//! - `sequential_x4`: the same with four adjacent blocks per batch.
//! - `four_pieces`: four peers each stream a different piece, interleaved block by block.
//! - `hot_piece`: eight peers request the same piece from eight different offsets.
//! - `random`: 1024 single blocks at pseudo-random positions across all pieces.

#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used)]

use std::fs::File;
use std::hint::black_box;
use std::io::Write;
use std::sync::Arc;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use nt_core::{BLOCK_SIZE, BlockRef, PieceIndex};
use nt_storage::bound::{BoundFilePool, BoundFileStorage, SaveDirectory};
use nt_storage::read_batch::ReadBatch;
use nt_storage::{LayoutFile, Storage, StorageLayout};

const FILE_BYTES: u64 = 64 * 1024 * 1024;
const PIECE_BYTES: u32 = 4 * 1024 * 1024;
const PIECES: u32 = (FILE_BYTES / PIECE_BYTES as u64) as u32;
const BLOCKS: u32 = PIECE_BYTES / BLOCK_SIZE;
const RANDOM_REQUESTS: u32 = 1024;

fn batch(piece: u32, first_block: u32, count: u32) -> ReadBatch {
    let piece = PieceIndex(piece);
    let blocks: Vec<_> = (first_block..first_block + count)
        .map(|block| BlockRef {
            piece,
            offset: block * BLOCK_SIZE,
            len: BLOCK_SIZE,
        })
        .collect();
    ReadBatch::new(piece, &blocks).unwrap()
}

fn serve(storage: &BoundFileStorage, batches: &[ReadBatch]) {
    for batch in batches {
        black_box(storage.read_blocks(batch).unwrap());
    }
}

fn upload_read_ahead(c: &mut Criterion) {
    let root = tempfile::tempdir().unwrap();
    let mut file = File::create(root.path().join("payload")).unwrap();
    for piece in 0..PIECES {
        file.write_all(&vec![piece as u8; PIECE_BYTES as usize])
            .unwrap();
    }
    drop(file);
    let prepared = StorageLayout::new(
        vec![LayoutFile {
            path: "payload".into(),
            length: FILE_BYTES,
            pad: false,
        }],
        PIECE_BYTES,
    )
    .unwrap()
    .output_path_keys_in(&SaveDirectory::open(root.path()).unwrap())
    .unwrap();
    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));

    let sequential: Vec<_> = (0..PIECES)
        .flat_map(|piece| (0..BLOCKS).map(move |block| batch(piece, block, 1)))
        .collect();
    let sequential_x4: Vec<_> = (0..PIECES)
        .flat_map(|piece| {
            (0..BLOCKS)
                .step_by(4)
                .map(move |block| batch(piece, block, 4))
        })
        .collect();
    let four_pieces: Vec<_> = (0..PIECES)
        .step_by(4)
        .flat_map(|first| {
            (0..BLOCKS).flat_map(move |block| (first..first + 4).map(move |p| batch(p, block, 1)))
        })
        .collect();
    let peers = 8;
    let hot_piece: Vec<_> = (0..PIECES)
        .flat_map(|piece| {
            (0..BLOCKS / peers).flat_map(move |step| {
                (0..peers).map(move |peer| batch(piece, peer * (BLOCKS / peers) + step, 1))
            })
        })
        .collect();
    let mut state = 0x2545_f491_u32;
    let random: Vec<_> = (0..RANDOM_REQUESTS)
        .map(|_| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            let piece = (state >> 8) % PIECES;
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            batch(piece, (state >> 8) % BLOCKS, 1)
        })
        .collect();

    let mut group = c.benchmark_group("upload_read_ahead/64MiB-4MiB");
    group.sample_size(20);
    for (name, batches) in [
        ("sequential", &sequential),
        ("sequential_x4", &sequential_x4),
        ("four_pieces", &four_pieces),
        ("hot_piece", &hot_piece),
        ("random", &random),
    ] {
        let served: u64 = batches.iter().map(|b| b.requested_bytes() as u64).sum();
        group.throughput(Throughput::Bytes(served));
        group.bench_function(name, |b| b.iter(|| serve(&storage, batches)));
    }
    group.finish();
}

criterion_group!(benches, upload_read_ahead);
criterion_main!(benches);
