//! Interest update after a verified piece, 200 peers x 10,000 pieces, sequential download
//! (we hold the first half, every peer is a seed).
//! Run with `cargo bench -p nt-bench --bench interest`.

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use nt_core::Bitfield;
use nt_session::interest::Need;

const PEERS: usize = 200;
const PIECES: u32 = 10_000;

fn interest(c: &mut Criterion) {
    let mut have = Bitfield::new(PIECES);
    for i in 0..PIECES / 2 {
        have.set(i);
    }
    let full = Bitfield::full(PIECES);
    let peers: Vec<Bitfield> = vec![full; PEERS];

    let mut group = c.benchmark_group("interest_after_verified_piece_200_peers_10k_pieces");
    // Before: rescan every peer's bitfield.
    group.bench_function("lacks_any_of_scan", |b| {
        b.iter(|| {
            let mut interested = 0;
            for p in &peers {
                interested += usize::from(black_box(&have).lacks_any_of(black_box(p)));
            }
            interested
        });
    });
    // After: one bit per peer against the incremental counter.
    let mut needs: Vec<Need> = peers.iter().map(|p| Need::scan(&have, p)).collect();
    group.bench_function("incremental_counter", |b| {
        b.iter(|| {
            let mut interested = 0;
            for (n, p) in needs.iter_mut().zip(&peers) {
                // The piece is verified and then un-counted again, keeping the state steady.
                n.we_got(black_box(p), black_box(PIECES / 2));
                n.peer_got(black_box(&have), PIECES - 1);
                interested += usize::from(n.any());
            }
            interested
        });
    });
    group.finish();
}

criterion_group!(benches, interest);
criterion_main!(benches);
