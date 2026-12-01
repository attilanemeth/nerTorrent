//! Parsing and reading the v1 piece hashes of a representative seedbox torrent.

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use nt_bencode::OwnedValue;
use nt_core::{Id20, PieceIndex};
use nt_metainfo::Metainfo;

const PIECES: u32 = 1280;
const PIECE_LENGTH: i64 = 256 * 1024;

fn v1_metainfo(c: &mut Criterion) {
    let pieces: Vec<_> = (0..PIECES).flat_map(|i| [i as u8; Id20::LEN]).collect();
    let info = OwnedValue::dict()
        .with("name", "payload.bin")
        .with("length", i64::from(PIECES) * PIECE_LENGTH)
        .with("piece length", PIECE_LENGTH)
        .with("pieces", pieces);
    let torrent = OwnedValue::dict().with("info", info).to_bytes();
    let mut group = c.benchmark_group("v1_metainfo_1280_pieces");
    group.bench_function("parse", |b| {
        b.iter(|| Metainfo::from_bytes(black_box(&torrent)).expect("valid torrent fixture"));
    });
    let meta = Metainfo::from_bytes(&torrent).expect("valid torrent fixture");
    group.bench_function("hash_lookup", |b| {
        b.iter(|| {
            for i in 0..PIECES {
                black_box(
                    black_box(&meta)
                        .piece_hash_v1(PieceIndex(i))
                        .expect("fixture piece hash"),
                );
            }
        });
    });
    group.finish();
}

criterion_group!(benches, v1_metainfo);
criterion_main!(benches);
