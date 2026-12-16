//! Streaming picker latency with 500 scheduled pieces and 200 eligible peers.
//!
//! Run with `cargo bench -p nt-bench --bench deadline`.

use std::hint::black_box;
use std::time::{Duration, Instant};

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use nt_core::{BLOCK_SIZE, Bitfield, BlockRef, PieceIndex};
use nt_picker::deadline::{DeadlineScheduler, PeerEstimate};
use nt_picker::{PeerKey, Picker};

fn deadline(c: &mut Criterion) {
    const PIECES: u32 = 500;
    const PEERS: u32 = 200;
    const PIECE_LEN: u32 = 4 * BLOCK_SIZE;
    let now = Instant::now();
    let picker = Picker::new(PIECES, PIECE_LEN, u64::from(PIECES) * u64::from(PIECE_LEN));
    let mut scheduler =
        DeadlineScheduler::new(PIECES, PIECE_LEN, u64::from(PIECES) * u64::from(PIECE_LEN));
    scheduler.set_piece_deadlines(0..PIECES, now + Duration::from_secs(1), 512 * 1024);
    for peer in 0..PEERS {
        let mut pieces = Bitfield::full(PIECES);
        for piece in 1..PIECES {
            if (piece + peer).is_multiple_of(7) {
                pieces.clear(piece);
            }
        }
        assert!(scheduler.add_peer(
            PeerKey(peer),
            pieces,
            PeerEstimate {
                bytes_per_sec: u64::from(PEERS - peer) * 1024 * 64,
                rtt: Duration::from_millis(if peer == 0 { 5 } else { 50 + u64::from(peer) }),
                other_queued_bytes: 0,
                request_limit: 32,
            },
        ));
    }

    let mut group = c.benchmark_group("pick_time_critical/500_pieces_200_peers");
    let blocking = PieceIndex(PIECES - 1);
    for (case, peer, blocking_piece, expected, first) in [
        ("8_blocks", PeerKey(0), None, 8, Some(PieceIndex(0))),
        (
            "8_blocks_blocking_piece",
            PeerKey(0),
            Some(blocking),
            8,
            Some(blocking),
        ),
        ("no_assignment", PeerKey(199), None, 0, None),
    ] {
        scheduler.set_blocking_piece(blocking_piece);
        group.bench_function(BenchmarkId::from_parameter(case), |b| {
            // Restore reservations outside the measured interval without rebuilding peer
            // availability or deadlines. Preflight each workload to catch empty fast paths.
            let actions = scheduler.pick_time_critical_with_actions(&picker, peer, now, 8);
            assert_eq!(actions.requests.len(), expected);
            assert_eq!(actions.requests.first().map(|block| block.piece), first);
            assert!(actions.cancel.is_none());
            for block in actions.requests {
                scheduler.on_request_timeout(peer, block);
            }
            b.iter_custom(|iterations| {
                let mut elapsed = Duration::ZERO;
                for _ in 0..iterations {
                    let start = Instant::now();
                    let actions = black_box(scheduler.pick_time_critical_with_actions(
                        &picker,
                        black_box(peer),
                        black_box(now),
                        8,
                    ));
                    elapsed += start.elapsed();
                    for block in actions.requests {
                        scheduler.on_request_timeout(peer, block);
                    }
                }
                elapsed
            });
        });
    }
    group.finish();
}

fn preemption(c: &mut Criterion) {
    const PEERS: u32 = 200;
    const PIECES: u32 = 500;
    const PIPELINE: u32 = 32;
    let fast = PeerKey(0);
    let length = u64::from(PIECES) * u64::from(BLOCK_SIZE);
    let picker = Picker::new(PIECES, BLOCK_SIZE, length);
    let mut scheduler = DeadlineScheduler::new(PIECES, BLOCK_SIZE, length);
    let mut now = Instant::now();
    // Each iteration advances logical time by the cooldown. Keep the background deadlines
    // far enough ahead that the workload does not accumulate expired pieces.
    let background = now + Duration::from_secs(50 * 365 * 24 * 60 * 60);
    scheduler.set_piece_deadlines(1..PIECES, background, u64::from(BLOCK_SIZE));
    for peer in 0..PEERS {
        assert!(scheduler.add_peer(
            PeerKey(peer),
            Bitfield::full(PIECES),
            PeerEstimate {
                bytes_per_sec: if peer == fast.0 {
                    16 * 1024 * 1024
                } else {
                    128 * 1024
                },
                rtt: Duration::from_millis(5),
                other_queued_bytes: 0,
                request_limit: PIPELINE as usize,
            },
        ));
    }
    let block = |piece| BlockRef {
        piece: PieceIndex(piece),
        offset: 0,
        len: BLOCK_SIZE,
    };
    for piece in 1..=PIPELINE {
        assert!(scheduler.adopt_request(fast, block(piece), now));
    }
    let urgent = block(0);
    let victim = block(PIPELINE);
    scheduler.set_deadline(urgent.piece, now + Duration::from_millis(60));
    let actions = scheduler.pick_time_critical_with_actions(&picker, fast, now, 8);
    assert_eq!(actions.cancel, Some((fast, victim)));
    assert_eq!(actions.requests, [urgent]);

    c.bench_function("pick_time_critical/500_pieces_200_peers/preemption", |b| {
        b.iter_custom(|iterations| {
            let mut elapsed = Duration::ZERO;
            for _ in 0..iterations {
                scheduler.on_request_timeout(fast, urgent);
                now += Duration::from_secs(1);
                scheduler.set_deadline(urgent.piece, now + Duration::from_millis(60));
                assert!(scheduler.adopt_request(fast, victim, now));
                let start = Instant::now();
                let actions = black_box(scheduler.pick_time_critical_with_actions(
                    &picker,
                    black_box(fast),
                    black_box(now),
                    8,
                ));
                elapsed += start.elapsed();
                assert_eq!(actions.cancel, Some((fast, victim)));
                assert_eq!(actions.requests, [urgent]);
            }
            elapsed
        });
    });
}

fn late_duplicates(c: &mut Criterion) {
    const PEERS: u32 = 200;
    const PIECES: u32 = 500;
    const BATCH: usize = 4;
    let fast = PeerKey(0);
    let slow = PeerKey(1);
    let length = u64::from(PIECES) * u64::from(BLOCK_SIZE);
    let picker = Picker::new(PIECES, BLOCK_SIZE, length);
    let mut scheduler = DeadlineScheduler::new(PIECES, BLOCK_SIZE, length);
    for peer in 0..PEERS {
        assert!(scheduler.add_peer(
            PeerKey(peer),
            Bitfield::full(PIECES),
            PeerEstimate {
                bytes_per_sec: u64::from(BLOCK_SIZE) * if peer == fast.0 { 1000 } else { 8 },
                rtt: Duration::from_millis(if peer == slow.0 { 2500 } else { 5 }),
                other_queued_bytes: 0,
                request_limit: 32,
            },
        ));
    }
    let start = Instant::now();
    let later = start + Duration::from_secs(50 * 365 * 24 * 60 * 60);
    scheduler.set_piece_deadlines(BATCH as u32..PIECES, later, 512 * 1024);
    let blocks = std::array::from_fn::<_, BATCH, _>(|piece| BlockRef {
        piece: PieceIndex(piece as u32),
        offset: 0,
        len: BLOCK_SIZE,
    });

    let mut now = start;
    c.bench_function(
        "pick_time_critical/500_pieces_200_peers/late_duplicates",
        |b| {
            b.iter_custom(|iterations| {
                let mut elapsed = Duration::ZERO;
                for _ in 0..iterations {
                    now += Duration::from_secs(1);
                    for block in blocks {
                        scheduler.set_deadline(block.piece, now + Duration::from_secs(1));
                        assert!(scheduler.adopt_request(slow, block, now));
                    }
                    let start = Instant::now();
                    let actions = black_box(scheduler.pick_time_critical_with_actions(
                        &picker,
                        black_box(fast),
                        black_box(now),
                        BATCH,
                    ));
                    elapsed += start.elapsed();
                    assert_eq!(actions.requests, blocks);
                    assert!(actions.cancel.is_none());
                    for block in blocks {
                        scheduler.on_request_timeout(fast, block);
                        scheduler.on_request_timeout(slow, block);
                    }
                }
                elapsed
            });
        },
    );
}

criterion_group!(benches, deadline, preemption, late_duplicates);
criterion_main!(benches);
