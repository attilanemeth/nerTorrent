//! Poll missing wanted bytes and measure peer withdrawal in a large swarm.
//! Run with `cargo bench -p nt-bench --bench desired_available`.

use std::hint::black_box;
use std::time::{Duration, Instant};

use criterion::{Criterion, criterion_group, criterion_main};
use nt_core::{Bitfield, PieceIndex};
use nt_picker::{Picker, Priority};

const PIECES: u32 = 2_000_000;
const PEERS: usize = 100;
const PIECE_LEN: u32 = 16_384;

// The previous query: union peer bitfields, mask out held and skipped pieces, sum
// the length of each qualifying piece. This fixture uses uniform piece lengths.
fn scan(peers: &[Bitfield], have: &Bitfield, skipped: &Bitfield) -> u64 {
    let mut available = peers[0].as_bytes().to_vec();
    for peer in &peers[1..] {
        for (offered, &bits) in available.iter_mut().zip(peer.as_bytes()) {
            *offered |= bits;
        }
    }
    let mut bytes = 0;
    for ((offered, &have), &skip) in available
        .into_iter()
        .zip(have.as_bytes())
        .zip(skipped.as_bytes())
    {
        let mut missing = offered & !(have | skip);
        while missing != 0 {
            let bit = missing.leading_zeros();
            bytes += u64::from(PIECE_LEN);
            missing &= !(0x80 >> bit);
        }
    }
    bytes
}

fn desired_available(c: &mut Criterion) {
    let peers: Vec<_> = (0..PEERS)
        .map(|index| {
            let pattern = [0x55, 0x33, 0x0f][index % 3];
            Bitfield::from_bytes(&vec![pattern; PIECES as usize / 8], PIECES)
                .expect("valid partial bitfield")
        })
        .collect();
    let mut picker = Picker::new(PIECES, PIECE_LEN, u64::from(PIECES) * u64::from(PIECE_LEN));
    for peer in &peers {
        picker.add_peer_bitfield(peer);
    }
    for piece in (PIECES / 2..PIECES).step_by(3) {
        picker.set_have(PieceIndex(piece));
    }
    let mut skipped = Bitfield::new(PIECES);
    let mut priorities = vec![Priority::Normal; PIECES as usize];
    for piece in (PIECES / 2..PIECES).step_by(5) {
        skipped.set(piece);
        priorities[piece as usize] = Priority::Skip;
    }
    picker.set_priorities(PieceIndex(0), &priorities);
    assert_eq!(
        picker.available_missing_bytes(),
        scan(&peers, picker.we_have(), &skipped),
    );

    let mut group = c.benchmark_group("desired_available_100_peers_2m_pieces");
    group.bench_function("bitfield_union", |b| {
        b.iter(|| {
            scan(
                black_box(&peers),
                black_box(picker.we_have()),
                black_box(&skipped),
            )
        });
    });
    group.bench_function("incremental_count", |b| {
        b.iter(|| black_box(&picker).available_missing_bytes());
    });
    group.finish();

    // Measure the picker work pause used to wait for, and how much of that work
    // one disconnect event does now. The pause itself does neither withdrawal.
    let mut group = c.benchmark_group("withdraw_availability_100_peers_2m_pieces");
    group.sample_size(10);
    for (name, closing) in [("bulk", peers.as_slice()), ("one_disconnect", &peers[..1])] {
        group.bench_function(name, |b| {
            b.iter_custom(|iterations| {
                let mut elapsed = Duration::ZERO;
                for _ in 0..iterations {
                    let start = Instant::now();
                    for peer in closing {
                        picker.remove_peer_bitfield(black_box(peer));
                    }
                    elapsed += start.elapsed();
                    for peer in closing {
                        picker.add_peer_bitfield(peer);
                    }
                }
                elapsed
            });
        });
    }
    group.finish();
}

criterion_group!(benches, desired_available);
criterion_main!(benches);
