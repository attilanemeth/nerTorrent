//! Run with `cargo bench -p nt-bench --bench engine -- partial_resume`.

use std::hint::black_box;

use criterion::{BatchSize, Criterion, Throughput};
use nt_core::{BLOCK_SIZE, Bitfield, BlockRef, PieceIndex};
use nt_picker::{BlockOutcome, Picker};

pub(super) fn bench(c: &mut Criterion) {
    const PIECES: u32 = 10_000;
    const BLOCKS: u32 = 16;
    const PIECE_LEN: u32 = BLOCKS * BLOCK_SIZE;
    let mut bits = Bitfield::new(BLOCKS);
    for index in (0..BLOCKS).step_by(2) {
        bits.set(index);
    }
    let new_picker = || Picker::new(PIECES, PIECE_LEN, u64::from(PIECES) * u64::from(PIECE_LEN));
    let mut group = c.benchmark_group("picker/partial_resume");
    group.throughput(Throughput::Elements(u64::from(PIECES)));

    group.bench_function("replay_received", |b| {
        b.iter_batched_ref(
            new_picker,
            |picker| {
                for index in 0..PIECES {
                    for block in black_box(&bits).iter_ones() {
                        assert_eq!(
                            picker.on_block_received(BlockRef {
                                piece: PieceIndex(index),
                                offset: block * BLOCK_SIZE,
                                len: BLOCK_SIZE,
                            }),
                            BlockOutcome::Accepted
                        );
                    }
                }
            },
            BatchSize::LargeInput,
        );
    });
    group.bench_function("restore_partial", |b| {
        b.iter_batched_ref(
            new_picker,
            |picker| {
                for index in 0..PIECES {
                    picker
                        .restore_partial(PieceIndex(index), black_box(&bits))
                        .expect("valid checkpoint");
                }
            },
            BatchSize::LargeInput,
        );
    });
    group.finish();
}
