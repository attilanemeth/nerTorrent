use std::hint::black_box;

use criterion::{BatchSize, Criterion, Throughput};
use nt_core::{Bitfield, BlockRef};
use nt_picker::{PeerKey, PeerSpeed, Picker};

const PIECES: u32 = 10_000;

fn speed_and_pipeline(peer: usize) -> (PeerSpeed, usize) {
    match peer % 5 {
        0 => (PeerSpeed::Fast, 24),
        1 | 2 => (PeerSpeed::Slow, 4),
        _ => (PeerSpeed::Medium, 12),
    }
}

fn pick_round(picker: &mut Picker, peers: &[Bitfield], out: &mut Vec<BlockRef>) {
    for (id, bitfield) in peers.iter().enumerate() {
        let (_, pipeline) = speed_and_pipeline(id);
        picker.pick(PeerKey(id as u32), bitfield, pipeline, out);
    }
}

pub(super) fn mixed_speeds(c: &mut Criterion) {
    let (mut base, peers) = super::swarm(PIECES);
    let mut requests = Vec::new();
    // Start each peer with a separate partial. Their normal bitfields overlap in the round.
    for (id, bitfield) in peers.iter().enumerate() {
        let start = 100 * (id as u32 + 1);
        let piece = (start..start + 100)
            .find(|&piece| bitfield.get(piece))
            .expect("at least one available piece in this range");
        let mut one_piece = Bitfield::new(PIECES);
        one_piece.set(piece);
        base.pick(PeerKey(id as u32), &one_piece, 2, &mut requests);
    }
    assert_eq!(base.partial_count(), peers.len());

    let mut hinted = base.clone();
    for id in 0..peers.len() {
        hinted.set_peer_speed(PeerKey(id as u32), speed_and_pipeline(id).0);
    }
    let budget: usize = (0..peers.len()).map(|id| speed_and_pipeline(id).1).sum();
    let mut group = c.benchmark_group("picker/affinity/mixed_speeds");
    group.throughput(Throughput::Elements(budget as u64));
    for (name, picker) in [("default", base), ("hints", hinted)] {
        requests.clear();
        pick_round(&mut picker.clone(), &peers, &mut requests);
        assert_eq!(requests.len(), budget);
        group.bench_function(name, |b| {
            b.iter_batched_ref(
                || (picker.clone(), Vec::with_capacity(budget)),
                |(picker, out)| {
                    pick_round(picker, &peers, out);
                    black_box(out);
                },
                BatchSize::LargeInput,
            );
        });
    }
    group.finish();
}
