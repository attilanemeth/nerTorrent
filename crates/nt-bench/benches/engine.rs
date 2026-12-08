//! Micro-benchmarks for the hot paths of the engine: hashing, piece picking and wire decoding.
//!
//! Run with `cargo bench -p nt-bench --bench engine`.

#[path = "engine/affinity.rs"]
mod affinity;
#[path = "engine/detail_files.rs"]
mod detail_files;
#[path = "engine/file_priorities.rs"]
mod file_priorities;
#[path = "engine/partial_resume.rs"]
mod partial_resume;
#[path = "engine/removal.rs"]
mod removal;

use std::hint::black_box;

use bytes::{Bytes, BytesMut};
use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use nt_core::{BLOCK_SIZE, Bitfield, BlockRef, PieceIndex};
use nt_picker::{BlockOutcome, PeerKey, Picker, Priority};
use nt_wire::{Decoder, Message, encode};

fn blocks(piece_len: usize) -> Vec<Bytes> {
    (0..piece_len / BLOCK_SIZE as usize)
        .map(|i| Bytes::from(vec![i as u8; BLOCK_SIZE as usize]))
        .collect()
}

fn hashing(c: &mut Criterion) {
    let mut g = c.benchmark_group("hash");
    for piece_len in [256 * 1024, 4 * 1024 * 1024] {
        let data = blocks(piece_len);
        g.throughput(Throughput::Bytes(piece_len as u64));
        g.bench_with_input(BenchmarkId::new("sha1_chunks", piece_len), &data, |b, d| {
            b.iter(|| nt_hash::sha1_chunks(black_box(d)));
        });
        g.bench_with_input(
            BenchmarkId::new("sha256_chunks", piece_len),
            &data,
            |b, d| {
                b.iter(|| nt_hash::sha256_chunks(black_box(d)));
            },
        );
    }
    g.finish();
}

/// xorshift for reproducible bitfields.
fn rng(seed: u64) -> impl FnMut() -> u64 {
    let mut x = seed | 1;
    move || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    }
}

/// A picker with `n` pieces, 50 peers at ~50 % density, and 4 pieces already held
/// (past random-first, so this measures rarest-first).
fn swarm(n: u32) -> (Picker, Vec<Bitfield>) {
    let mut r = rng(42);
    let mut p = Picker::with_seed(n, 256 * 1024, u64::from(n) * 256 * 1024, 7);
    let mut peers = Vec::new();
    for _ in 0..50 {
        let mut bf = Bitfield::new(n);
        for i in 0..n {
            if r() & 1 == 0 {
                bf.set(i);
            }
        }
        p.add_peer_bitfield(&bf);
        peers.push(bf);
    }
    for i in 0..4 {
        p.set_have(PieceIndex(i));
    }
    (p, peers)
}

fn picker(c: &mut Criterion) {
    let mut g = c.benchmark_group("picker");
    for n in [1_000u32, 10_000, 100_000, 1_000_000] {
        let (base, peers) = swarm(n);
        // One request round: pick 32 blocks (2 pieces) and receive them.
        g.bench_function(BenchmarkId::new("pick32_receive", n), |b| {
            b.iter_batched_ref(
                || (base.clone(), Vec::with_capacity(64)),
                |(p, out)| {
                    out.clear();
                    p.pick(PeerKey(1), &peers[1], 32, out);
                    for blk in out.iter() {
                        if let BlockOutcome::PieceComplete(pc) = p.on_block_received(*blk) {
                            p.on_hash_result(pc, true);
                        }
                    }
                },
                BatchSize::LargeInput,
            );
        });
        let mut p = base.clone();
        let mut i = 0u32;
        g.bench_function(BenchmarkId::new("peer_have", n), |b| {
            b.iter(|| {
                i = (i + 7919) % n;
                p.peer_has(PieceIndex(black_box(i)));
            });
        });
        if n <= 100_000 {
            g.bench_function(BenchmarkId::new("add_remove_bitfield", n), |b| {
                let mut p = base.clone();
                b.iter(|| {
                    p.add_peer_bitfield(black_box(&peers[3]));
                    p.remove_peer_bitfield(black_box(&peers[3]));
                });
            });
        }
    }
    g.finish();
}

fn pick_requests(c: &mut Criterion) {
    const PIECES: u32 = 1_000;
    const PIECE_LENGTH: u32 = 256 * 1024;
    const REQUESTS: usize = (PIECE_LENGTH / BLOCK_SIZE) as usize;
    const PEER: PeerKey = PeerKey(1);
    const ORIGINAL: PeerKey = PeerKey(2);

    let (normal, peers) = swarm(PIECES);
    assert!(!normal.is_endgame());

    let mut endgame = Picker::with_seed(
        PIECES,
        PIECE_LENGTH,
        u64::from(PIECES) * u64::from(PIECE_LENGTH),
        7,
    );
    for piece in 0..PIECES - 1 {
        endgame.set_have(PieceIndex(piece));
    }
    let mut tail = Bitfield::new(PIECES);
    tail.set(PIECES - 1);
    endgame.add_peer_bitfield(&tail);
    endgame.add_peer_bitfield(&tail);

    // Leave every block of the final piece outstanding with the original peer.
    let mut originals = Vec::with_capacity(REQUESTS);
    endgame.pick(ORIGINAL, &tail, REQUESTS, &mut originals);
    assert_eq!(originals.len(), REQUESTS);
    assert!(endgame.is_endgame());

    let mut duplicates = Vec::with_capacity(REQUESTS);
    endgame.clone().pick(PEER, &tail, REQUESTS, &mut duplicates);
    assert_eq!(duplicates, originals);

    let mut mixed = normal.clone();
    let priorities: Vec<_> = (0..PIECES)
        .map(|piece| match piece % 8 {
            0 => Priority::High,
            1 | 2 => Priority::Low,
            3 | 4 => Priority::Skip,
            _ => Priority::Normal,
        })
        .collect();
    assert!(mixed.set_priorities(PieceIndex(0), &priorities));
    let mut mixed_requests = Vec::with_capacity(REQUESTS);
    mixed
        .clone()
        .pick(PEER, &peers[1], REQUESTS, &mut mixed_requests);
    assert_eq!(mixed_requests.len(), REQUESTS);
    assert!(
        mixed_requests
            .iter()
            .all(|block| priorities[block.piece.get()] == Priority::High)
    );

    let mut g = c.benchmark_group("picker/pick");
    for (name, base, bitfield) in [
        ("rarest_first_16", &normal, &peers[1]),
        ("endgame_16", &endgame, &tail),
        ("mixed_priorities_16", &mixed, &peers[1]),
    ] {
        g.bench_function(name, |b| {
            b.iter_batched_ref(
                || (base.clone(), Vec::with_capacity(REQUESTS)),
                |(p, out)| {
                    p.pick(PEER, bitfield, REQUESTS, out);
                    black_box(out);
                },
                BatchSize::NumIterations(64),
            );
        });
    }
    g.finish();

    let mut sequential = normal.clone();
    sequential.set_sequential(true);
    let first = peers[1]
        .iter_ones()
        .find(|&piece| !sequential.have(PieceIndex(piece)))
        .expect("a wanted piece");
    let mut sequential_requests = Vec::with_capacity(REQUESTS);
    sequential
        .clone()
        .pick(PEER, &peers[1], REQUESTS, &mut sequential_requests);
    assert_eq!(sequential_requests.len(), REQUESTS);
    assert!(
        sequential_requests
            .iter()
            .all(|block| block.piece.0 == first)
    );
    c.bench_function("picker/pick/sequential_16", |b| {
        b.iter_batched_ref(
            || (sequential.clone(), Vec::with_capacity(REQUESTS)),
            |(p, out)| {
                p.pick(PEER, &peers[1], REQUESTS, out);
                black_box(out);
            },
            BatchSize::NumIterations(64),
        );
    });
}

fn wire(c: &mut Criterion) {
    let mut g = c.benchmark_group("wire");
    // A 1 MiB stream of 16 KiB piece messages, decoded from one buffer (zero copy).
    let mut stream = BytesMut::new();
    let payload = Bytes::from(vec![0xab; BLOCK_SIZE as usize]);
    for i in 0..64u32 {
        encode(
            &Message::Piece {
                piece: PieceIndex(i / 16),
                offset: (i % 16) * BLOCK_SIZE,
                data: payload.clone(),
            },
            &mut stream,
        );
    }
    let stream = stream.freeze();
    let dec = Decoder::new();
    // Decoding is zero-copy, so report messages/s rather than a meaningless GiB/s.
    g.throughput(Throughput::Elements(64));
    g.bench_function("decode_piece_stream_1MiB", |b| {
        b.iter_batched(
            || BytesMut::from(&stream[..]),
            |mut buf| {
                let mut n = 0;
                while let Ok(Some(m)) = dec.decode(&mut buf) {
                    n += usize::from(matches!(m, Message::Piece { .. }));
                }
                n
            },
            BatchSize::SmallInput,
        );
    });
    // 500 requests encoded then decoded.
    let reqs: Vec<Message> = (0..500u32)
        .map(|i| {
            Message::Request(BlockRef {
                piece: PieceIndex(i / 16),
                offset: (i % 16) * BLOCK_SIZE,
                len: BLOCK_SIZE,
            })
        })
        .collect();
    g.throughput(Throughput::Elements(500));
    g.bench_function("encode_500_requests", |b| {
        let mut out = BytesMut::with_capacity(500 * 17);
        b.iter(|| {
            out.clear();
            for r in &reqs {
                encode(black_box(r), &mut out);
            }
            out.len()
        });
    });
    g.finish();
}

criterion_group!(
    benches,
    hashing,
    picker,
    pick_requests,
    affinity::mixed_speeds,
    partial_resume::bench,
    detail_files::bench,
    file_priorities::bench,
    removal::bench,
    wire
);
criterion_main!(benches);
