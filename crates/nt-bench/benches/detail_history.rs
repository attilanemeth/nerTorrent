//! Run with `cargo bench -p nt-bench --bench detail_history`.

// Measure the engine's private ring implementation without widening its public API.
#[path = "../../nt-engine/src/rate_history.rs"]
mod rate_history;

use std::hint::black_box;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use nt_core::{BLOCK_SIZE, BlockRef, PieceIndex};
use nt_picker::{Picker, Priority};
use rate_history::RateHistoryBuffer;

fn piece_map(c: &mut Criterion) {
    const PIECES: u32 = 2_000_000;
    let length = 2 * BLOCK_SIZE;
    let mut picker = Picker::new(PIECES, length, u64::from(PIECES) * u64::from(length));
    for piece in 0..PIECES / 4 {
        picker.set_have(PieceIndex(piece));
    }
    picker.set_priorities(
        PieceIndex(PIECES / 2),
        &vec![Priority::Skip; PIECES as usize / 4],
    );
    for piece in (PIECES / 4..PIECES / 2).step_by(256) {
        picker.on_block_received(BlockRef {
            piece: PieceIndex(piece),
            offset: 0,
            len: BLOCK_SIZE,
        });
    }
    let mut group = c.benchmark_group("detail");
    group.throughput(Throughput::Elements(u64::from(PIECES)));
    group.bench_function("pieces_2000000", |b| {
        b.iter(|| black_box(black_box(&picker).packed_piece_states(None)));
    });
    group.finish();
}

fn rates(c: &mut Criterion) {
    const TORRENTS: usize = 1_000;
    let mut group = c.benchmark_group("rate_history");
    group.throughput(Throughput::Elements(TORRENTS as u64));
    for (name, download, upload) in [("active_1000", 8_000_000, 32_000), ("idle_1000", 0, 0)] {
        let mut histories: Vec<_> = (0..TORRENTS)
            .map(|_| RateHistoryBuffer::default())
            .collect();
        for second in 1..=1_800 {
            for history in &mut histories {
                history.record(second, download, upload);
            }
        }
        let mut second = 1_801;
        group.bench_function(name, |b| {
            b.iter(|| {
                for history in black_box(&mut histories) {
                    history.record(second, black_box(download), black_box(upload));
                }
                second += 1;
            });
        });
        black_box(histories[0].snapshot());
    }
    group.finish();
}

criterion_group!(benches, piece_map, rates);
criterion_main!(benches);
