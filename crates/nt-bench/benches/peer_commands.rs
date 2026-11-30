//! Fan-out of HAVE commands from the torrent actor to its peer tasks: the unbounded
//! channel the actor used before (`unbounded`) against the byte-bounded, HAVE-coalescing
//! mailbox (`mailbox`). Run with `cargo bench -p nt-bench --bench peer_commands`.

use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use tokio::sync::mpsc;

const PEERS: usize = 200;

fn unbounded_fanout(peers: usize, pieces: u32) -> usize {
    let chans: Vec<_> = (0..peers)
        .map(|_| mpsc::unbounded_channel::<u32>())
        .collect();
    for p in 0..pieces {
        for (tx, _) in &chans {
            let _ = tx.send(p);
        }
    }
    let mut n = 0;
    for (_, mut rx) in chans {
        while rx.try_recv().is_ok() {
            n += 1;
        }
    }
    n
}

fn fanout(c: &mut Criterion) {
    let mut group = c.benchmark_group("have_fanout_200_peers");
    for pieces in [100u32, 5_000] {
        group.throughput(Throughput::Elements(u64::from(pieces) * PEERS as u64));
        group.bench_with_input(BenchmarkId::new("unbounded", pieces), &pieces, |b, &n| {
            b.iter(|| black_box(unbounded_fanout(PEERS, n)));
        });
        group.bench_with_input(BenchmarkId::new("mailbox", pieces), &pieces, |b, &n| {
            b.iter(|| black_box(nt_session::bench_have_fanout(PEERS, n)));
        });
    }
    group.finish();
}

criterion_group!(benches, fanout);
criterion_main!(benches);
