//! Run with `cargo bench -p nt-bench --bench slow_tail`.

use std::hint::black_box;
use std::time::{Duration, Instant};

use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use nt_core::{BLOCK_SIZE, Bitfield};
use nt_picker::{BlockOutcome, PeerKey, Picker};

fn slow_tail(c: &mut Criterion) {
    const BLOCKS: usize = 16;
    const PIECE_LEN: u32 = BLOCK_SIZE * BLOCKS as u32;
    const SLOW: PeerKey = PeerKey(1);
    const FAST: PeerKey = PeerKey(2);

    let mut picker = Picker::new(2, PIECE_LEN, u64::from(PIECE_LEN) * 2);
    let mut tail = Bitfield::new(2);
    tail.set(0);
    picker.peer_has_all(); // An unrelated piece still has ordinary work.
    picker.add_peer_bitfield(&tail);
    picker.add_peer_bitfield(&tail);
    let issued = Instant::now();
    let now = issued + Duration::from_millis(500);
    let rtt = Duration::from_millis(40);
    let mut original = Vec::new();
    picker.pick_with_speculation(SLOW, &tail, BLOCKS, issued, rtt, &mut original);
    assert_eq!(original.len(), BLOCKS);
    for &block in &original[..BLOCKS - 1] {
        assert_eq!(
            picker.on_block_received_from(SLOW, block).outcome,
            BlockOutcome::Accepted
        );
    }
    assert!(!picker.is_endgame());

    let mut out = Vec::new();
    picker.clone().pick(FAST, &tail, 1, &mut out);
    assert!(out.is_empty());
    let mut enabled = picker.clone();
    enabled.pick_with_speculation(FAST, &tail, 1, now, rtt, &mut out);
    assert_eq!(out, original[BLOCKS - 1..]);
    let arrival = enabled.on_block_received_from(FAST, out[0]);
    assert_eq!(arrival.outcome, BlockOutcome::PieceComplete(out[0].piece));
    assert_eq!(arrival.cancellations().collect::<Vec<_>>(), [SLOW]);

    let mut group = c.benchmark_group("slow_tail/pick");
    group.bench_function("ordinary_empty", |b| {
        let mut picker = picker.clone();
        let mut out = Vec::with_capacity(1);
        b.iter(|| {
            picker.pick(FAST, black_box(&tail), 1, &mut out);
            black_box(&out);
        });
    });
    group.bench_function("speculative_one_block", |b| {
        b.iter_batched_ref(
            || (picker.clone(), Vec::with_capacity(1)),
            |(picker, out)| {
                picker.pick_with_speculation(FAST, black_box(&tail), 1, now, rtt, out);
                black_box(out);
            },
            BatchSize::SmallInput,
        );
    });
}

criterion_group!(benches, slow_tail);
criterion_main!(benches);
