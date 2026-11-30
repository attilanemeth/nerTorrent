//! Run with `cargo bench -p nt-bench --bench webseed_planner`.
//!
//! The v1 fixture contains 10,000 files from 4 to 52 KiB. Measure a short
//! batched lookup near the end, and a full pass over the torrent. Fixture
//! creation and piece hashing are outside the timed loops.

#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used)]

use std::hint::black_box;
use std::num::NonZeroU32;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use nt_bencode::OwnedValue as B;
use nt_core::{BLOCK_SIZE, BlockRef, PieceIndex};
use nt_metainfo::Metainfo;
use nt_webseed::planner::Planner;

fn webseed_planner(c: &mut Criterion) {
    const FILES: u32 = 10_000;
    const PIECE_LEN: u32 = 256 * 1024;
    let mut total = 0;
    let files: Vec<_> = (0..FILES)
        .map(|index| {
            let len = (index % 13 + 1) * 4096;
            total += len;
            B::dict()
                .with("length", i64::from(len))
                .with("path", vec![B::from(format!("f{index:05}").into_bytes())])
        })
        .collect();
    let meta = Metainfo::from_info_bytes(
        &B::dict()
            .with("name", "fixture")
            .with("files", files)
            .with("piece length", i64::from(PIECE_LEN))
            .with("pieces", vec![0; total.div_ceil(PIECE_LEN) as usize * 20])
            .to_bytes(),
    )
    .unwrap();
    let planner = Planner::new(&meta, NonZeroU32::new(64 * 1024).unwrap());
    let blocks: Vec<_> = (0..meta.num_pieces())
        .flat_map(|index| {
            let piece = PieceIndex(index);
            let len = meta.piece_len(piece);
            (0..len)
                .step_by(BLOCK_SIZE as usize)
                .map(move |offset| BlockRef {
                    piece,
                    offset,
                    len: (len - offset).min(BLOCK_SIZE),
                })
        })
        .collect();

    let mut group = c.benchmark_group("webseed_planner/10000_files");
    let batch = &blocks[blocks.len() - 16..];
    group.throughput(Throughput::Elements(batch.len() as u64));
    group.bench_function("last_16_blocks", |b| {
        b.iter(|| black_box(planner.plan_blocks(black_box(batch)).unwrap()));
    });
    group.throughput(Throughput::Elements(blocks.len() as u64));
    group.bench_function("all_blocks", |b| {
        b.iter(|| black_box(planner.plan_blocks(black_box(&blocks)).unwrap()));
    });
    group.finish();
}

criterion_group!(benches, webseed_planner);
criterion_main!(benches);
