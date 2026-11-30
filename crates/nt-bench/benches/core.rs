//! Micro-benchmarks for `nt-core`, `nt-bencode` and `nt-metainfo`.
//!
//! Run with `cargo bench -p nt-bench --bench core`.

use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use nt_bencode::OwnedValue;
use nt_core::Bitfield;
use nt_metainfo::{Metainfo, MetainfoError, MetainfoLimits};

/// A metainfo-shaped document: `num_files` file entries plus a `pieces` string.
fn sample_torrent(num_files: usize, num_pieces: usize) -> Vec<u8> {
    let files: Vec<OwnedValue> = (0..num_files)
        .map(|i| {
            OwnedValue::dict()
                .with("length", 1_048_576 + i as i64)
                .with(
                    "path",
                    vec![
                        OwnedValue::from("some directory"),
                        OwnedValue::from(format!("file-{i:06}.bin").as_str()),
                    ],
                )
        })
        .collect();
    let info = OwnedValue::dict()
        .with("files", files)
        .with("name", "benchmark torrent")
        .with("piece length", 262_144)
        .with("pieces", vec![0xabu8; num_pieces * 20]);
    OwnedValue::dict()
        .with("announce", "http://tracker.example/announce")
        .with("info", info)
        .to_bytes()
}

fn bencode(c: &mut Criterion) {
    let mut g = c.benchmark_group("bencode/decode");
    for (files, pieces) in [(1, 4_000), (1_000, 40_000), (20_000, 400_000)] {
        let doc = sample_torrent(files, pieces);
        g.throughput(Throughput::Bytes(doc.len() as u64));
        g.bench_with_input(
            BenchmarkId::from_parameter(format!("{files}files")),
            &doc,
            |b, doc| {
                b.iter(|| nt_bencode::decode(black_box(doc)).map(|v| v.as_dict().map(|d| d.len())))
            },
        );
    }
    g.finish();

    let doc = sample_torrent(1_000, 40_000);
    let owned = nt_bencode::decode(&doc).map(|v| v.to_owned_value());
    if let Ok(owned) = owned {
        let mut g = c.benchmark_group("bencode/encode");
        g.throughput(Throughput::Bytes(doc.len() as u64));
        g.bench_function("1000files", |b| b.iter(|| black_box(&owned).to_bytes()));
        g.finish();
    }
}

fn bitfield(c: &mut Criterion) {
    let mut g = c.benchmark_group("bitfield");
    for n in [1_000u32, 100_000, 1_000_000] {
        let mut ours = Bitfield::new(n);
        for i in (0..n).step_by(3) {
            ours.set(i);
        }
        let theirs = Bitfield::full(n);
        // Worst case: only the last bit differs, so the whole field is scanned.
        let mut almost = Bitfield::full(n);
        almost.clear(n - 1);
        g.bench_with_input(BenchmarkId::new("lacks_any_of", n), &n, |b, _| {
            b.iter(|| black_box(&almost).lacks_any_of(black_box(&theirs)));
        });
        g.bench_with_input(BenchmarkId::new("iter_ones", n), &n, |b, _| {
            b.iter(|| black_box(&ours).iter_ones().count());
        });
        let bytes = theirs.as_bytes().to_vec();
        g.bench_with_input(BenchmarkId::new("from_bytes", n), &n, |b, &n| {
            b.iter(|| Bitfield::from_bytes(black_box(&bytes), n));
        });
    }
    g.finish();
}

fn metainfo(c: &mut Criterion) {
    let doc = sample_torrent(20_000, 0);
    let limits = MetainfoLimits {
        max_files: 1,
        ..MetainfoLimits::default()
    };
    assert!(matches!(
        Metainfo::from_bytes_with_limits(&doc, limits),
        Err(MetainfoError::Limit("file count"))
    ));
    c.bench_function("metainfo/reject_file_count", |b| {
        b.iter(|| Metainfo::from_bytes_with_limits(black_box(&doc), limits))
    });
}

criterion_group!(benches, bencode, bitfield, metainfo);
criterion_main!(benches);
