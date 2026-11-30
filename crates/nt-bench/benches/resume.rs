//! Run with `cargo bench -p nt-bench --bench resume`.

#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used)]

use std::hint::black_box;
use std::num::NonZeroUsize;
use std::time::Instant;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use nt_core::{Bitfield, Id20, Id32, InfoHash, PieceIndex};
use nt_metainfo::merkle::{file_root_from_layer, sha256};
use nt_resume::{Checkpointer, FileState, ResumeData, Timestamp};

fn resume(c: &mut Criterion) {
    const FILES: u32 = 500;
    const PIECES_PER_FILE: u32 = 20;
    const PIECE_LENGTH: u32 = 256 * 1024;
    const PIECES: u32 = FILES * PIECES_PER_FILE;

    let mut have = Bitfield::full(PIECES);
    for piece in (0..PIECES).step_by(10) {
        have.clear(piece);
    }
    let files = (0..FILES)
        .map(|file| FileState {
            size: u64::from(PIECES_PER_FILE) * u64::from(PIECE_LENGTH),
            mtime: Some(Timestamp {
                seconds: 1_700_000_000,
                nanos: file,
            }),
        })
        .collect();
    let mut data = ResumeData::new(
        InfoHash::Hybrid {
            v1: Id20([1; 20]),
            v2: Id32([2; 32]),
        },
        "/downloads",
        have,
        files,
    );
    data.file_priorities = vec![4; FILES as usize];
    data.piece_priorities = vec![4; PIECES as usize];
    for piece in (0..PIECES).step_by(100) {
        let mut blocks = Bitfield::new(16);
        blocks.set(0);
        data.partial_pieces.insert(PieceIndex(piece), blocks);
    }
    for file in 0..FILES {
        let layer: Vec<_> = (0..PIECES_PER_FILE)
            .map(|piece| sha256(&(file * PIECES_PER_FILE + piece).to_be_bytes()))
            .collect();
        let root = file_root_from_layer(&layer, PIECE_LENGTH).unwrap();
        data.piece_layers.insert(root, layer);
    }

    let encoded = data.encode();
    assert_eq!(ResumeData::decode(&encoded), Ok(data.clone()));

    let mut group = c.benchmark_group("resume/10000pieces-500files");
    group.throughput(Throughput::Bytes(encoded.len() as u64));
    group.bench_function("encode", |b| b.iter(|| black_box(&data).encode()));
    group.bench_function("decode", |b| {
        b.iter(|| ResumeData::decode(black_box(&encoded)))
    });
    group.finish();
}

fn checkpoint_poll(c: &mut Criterion) {
    let mut group = c.benchmark_group("resume/checkpoint-idle-poll");
    for torrents in [50_u32, 500, 5_000] {
        let now = Instant::now();
        let mut scheduler = Checkpointer::new(now, NonZeroUsize::new(8).unwrap());
        for index in 0..torrents {
            let mut hash = [0; Id20::LEN];
            hash[..4].copy_from_slice(&index.to_be_bytes());
            scheduler.mark_dirty(InfoHash::V1(Id20(hash)));
        }
        group.bench_function(BenchmarkId::from_parameter(torrents), |b| {
            b.iter(|| scheduler.take_due(black_box(now)))
        });
    }
    group.finish();
}

criterion_group!(benches, resume, checkpoint_poll);
criterion_main!(benches);
