//! Run with `cargo bench -p nt-bench --bench short_pieces`.

use std::hint::black_box;
use std::sync::Arc;
use std::time::{Duration, Instant};

use criterion::{Criterion, criterion_group, criterion_main};
use nt_core::{BLOCK_SIZE, Bitfield};
use nt_picker::deadline::{DeadlineScheduler, PeerEstimate};
use nt_picker::{PeerKey, Picker};

const PIECES: u32 = 20_000;
const PIECE_LEN: u32 = 4 * BLOCK_SIZE;
const CAPACITY: u64 = PIECES as u64 * PIECE_LEN as u64;
const BATCH: usize = 16;
const PEER: PeerKey = PeerKey(1);

fn short_pieces(c: &mut Criterion) {
    // Keep the block counts identical so both layouts do the same amount of scheduling work.
    let shorts: Arc<[_]> = (0..PIECES)
        .step_by(2)
        .map(|piece| (piece, PIECE_LEN - 1))
        .collect();
    let available = Bitfield::full(PIECES);
    let now = Instant::now();
    for (label, short) in [("none", Arc::from([])), ("10000", shorts)] {
        let mut picker = Picker::new(PIECES, PIECE_LEN, CAPACITY).with_short_pieces(short.clone());
        picker.add_peer_bitfield(&available);
        let mut requests = Vec::with_capacity(BATCH);
        c.bench_function(&format!("pick/short_pieces/{label}"), |b| {
            picker.pick(PEER, &available, BATCH, &mut requests);
            assert_eq!(requests.len(), BATCH);
            for request in requests.drain(..) {
                picker.abort_request(PEER, request);
            }
            b.iter_custom(|iterations| {
                let mut elapsed = Duration::ZERO;
                for _ in 0..iterations {
                    let start = Instant::now();
                    picker.pick(black_box(PEER), black_box(&available), BATCH, &mut requests);
                    black_box(&requests);
                    elapsed += start.elapsed();
                    for request in requests.drain(..) {
                        picker.abort_request(PEER, request);
                    }
                }
                elapsed
            });
        });

        let mut scheduler =
            DeadlineScheduler::new(PIECES, PIECE_LEN, CAPACITY).with_short_pieces(short);
        scheduler.set_piece_deadlines(0..PIECES, now + Duration::from_secs(1), 512 * 1024);
        assert!(scheduler.add_peer(
            PEER,
            available.clone(),
            PeerEstimate {
                bytes_per_sec: 16 * 1024 * 1024,
                rtt: Duration::from_millis(5),
                other_queued_bytes: 0,
                request_limit: BATCH,
            },
        ));
        c.bench_function(&format!("pick_time_critical/short_pieces/{label}"), |b| {
            let requests = scheduler.pick_time_critical(&picker, PEER, now, BATCH);
            assert_eq!(requests.len(), BATCH);
            for request in requests {
                scheduler.on_request_timeout(PEER, request);
            }
            b.iter_custom(|iterations| {
                let mut elapsed = Duration::ZERO;
                for _ in 0..iterations {
                    let start = Instant::now();
                    let requests =
                        black_box(scheduler.pick_time_critical(&picker, PEER, now, BATCH));
                    elapsed += start.elapsed();
                    for request in requests {
                        scheduler.on_request_timeout(PEER, request);
                    }
                }
                elapsed
            });
        });
    }
}

criterion_group!(benches, short_pieces);
criterion_main!(benches);
