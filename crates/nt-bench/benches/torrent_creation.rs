#![allow(clippy::unwrap_used)]

use std::hint::black_box;
use std::num::NonZeroUsize;
use std::time::Duration;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use nt_metainfo::builder::{BuildOptions as MetainfoOptions, PieceSize, TorrentFormat};
use nt_storage::create::{BuildInput, BuildOptions, CancellationToken, build_torrent};

fn torrent_creation(criterion: &mut Criterion) {
    const FILE_BYTES: u64 = 1024 * 1024 * 1024;
    const PIECE_BYTES: u32 = 1024 * 1024;
    let input = tempfile::NamedTempFile::with_prefix("nt-bench-source").unwrap();
    input.as_file().set_len(FILE_BYTES).unwrap();
    let path = input.path().to_owned();
    let cancellation = CancellationToken::default();
    let mut group = criterion.benchmark_group("torrent_creation_1gib_1mib_pieces");
    group.sample_size(10);
    group.warm_up_time(Duration::from_secs(1));
    group.throughput(Throughput::BytesDecimal(FILE_BYTES));
    for (name, format) in [("v1", TorrentFormat::V1), ("hybrid", TorrentFormat::Hybrid)] {
        for workers in [1, 4] {
            group.bench_function(BenchmarkId::new(name, format!("{workers}_workers")), |b| {
                b.iter(|| {
                    let result = build_torrent(
                        BuildInput::Path(path.clone()),
                        BuildOptions {
                            metainfo: MetainfoOptions {
                                format,
                                piece_size: PieceSize::Bytes(PIECE_BYTES),
                                ..MetainfoOptions::default()
                            },
                            hash_workers: NonZeroUsize::new(workers),
                            ..BuildOptions::default()
                        },
                        &cancellation,
                        |_| {},
                    )
                    .unwrap();
                    assert_eq!(result.hash_workers, workers);
                    black_box(result);
                });
            });
        }
    }
    group.finish();
}

criterion_group!(benches, torrent_creation);
criterion_main!(benches);
