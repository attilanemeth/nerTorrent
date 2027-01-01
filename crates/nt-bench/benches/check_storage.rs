//! Serial storage passes over real 1 GiB fixtures with warm OS page cache.
//! Cold handles means a new storage per pass, with layout preparation timed separately.
//! Block passes request a full piece over multiple jobs. Only the `ahead` case
//! enables the shared upload data cache and reads ahead to the full piece.
//! Run with `cargo bench -p nt-bench --bench check_storage -- --quick`.
//! Count operations with `cargo bench -p nt-bench --bench check_storage
//! --features storage-bench-counters -- --test`. Use the default build for timings.

#![forbid(unsafe_code)]

#[path = "check_path/fixture.rs"]
mod fixture;

use std::cell::OnceCell;
use std::hint::black_box;
use std::io::ErrorKind;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use nt_core::{BLOCK_SIZE, BlockRef, PieceIndex};
use nt_storage::bound::{BoundFilePool, BoundFileStorage, SaveDirectory};
use nt_storage::read_batch::{MAX_BATCH_BLOCKS, ReadBatch, ReadCacheConfig};
use nt_storage::{FilePool, FileStorage, LayoutFile, Storage, StorageLayout};

use fixture::{GIB, HANDLE_CAP, MIB, payload};

const PIECE_LEN: u32 = 4 * MIB;
const PIECES: u32 = (GIB / PIECE_LEN as u64) as u32;

#[derive(Clone, Copy)]
enum Backend {
    File,
    Bound,
}

impl Backend {
    fn name(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Bound => "bound",
        }
    }

    fn storage(
        self,
        root: &Path,
        layout: &StorageLayout,
        cap: usize,
        read_ahead: bool,
    ) -> Box<dyn Storage> {
        let config = if read_ahead {
            ReadCacheConfig::default()
        } else {
            ReadCacheConfig {
                max_bytes: 0,
                read_ahead: false,
            }
        };
        let pool = Arc::new(FilePool::with_read_cache(cap, config));
        match self {
            Self::File => Box::new(FileStorage::new(root, layout.clone(), pool)),
            Self::Bound => {
                let root = SaveDirectory::open(root).expect("bind save root");
                let prepared = layout
                    .clone()
                    .output_path_keys_in(&root)
                    .expect("prepare layout");
                Box::new(BoundFileStorage::new(
                    prepared,
                    Arc::new(BoundFilePool::new(cap, pool)),
                ))
            }
        }
    }
}

fn block_batches() -> Vec<ReadBatch> {
    let blocks: Vec<_> = (0..PIECE_LEN / BLOCK_SIZE).collect();
    (0..PIECES)
        .map(PieceIndex)
        .flat_map(|piece| {
            blocks.chunks(MAX_BATCH_BLOCKS).map(move |chunk| {
                let requests: Vec<_> = chunk
                    .iter()
                    .map(|&i| BlockRef {
                        piece,
                        offset: i * BLOCK_SIZE,
                        len: BLOCK_SIZE,
                    })
                    .collect();
                ReadBatch::new(piece, &requests).expect("create block batch")
            })
        })
        .collect()
}

fn scan(storage: &dyn Storage, batches: Option<&[ReadBatch]>) {
    if let Some(batches) = batches {
        for batch in batches {
            black_box(storage.read_blocks(batch).expect("read block batch"));
        }
    } else {
        for piece in (0..PIECES).map(PieceIndex) {
            black_box(storage.read_piece(piece).expect("read whole piece"));
        }
    }
}

#[cfg(feature = "storage-bench-counters")]
fn report(name: &str, operation: impl FnOnce()) {
    use nt_storage::bench_counters::{Counts, take};

    take();
    operation();
    let counts = take();
    let Counts {
        hits,
        misses,
        root_opens,
        dir_opens,
        file_opens,
        metadata,
        identity_checks,
        pending_identity_reads,
    } = counts;
    let hit_rate = if hits + misses == 0 {
        "n/a".to_owned()
    } else {
        format!("{:.1}%", 100.0 * hits as f64 / (hits + misses) as f64)
    };
    eprintln!(
        "{name}: {counts:?}, hit rate {hit_rate}, per piece: root/dir/file opens {:.3}/{:.3}/{:.3}, metadata {:.3}, identity {:.3}, pending identity {:.3}",
        root_opens as f64 / f64::from(PIECES),
        dir_opens as f64 / f64::from(PIECES),
        file_opens as f64 / f64::from(PIECES),
        metadata as f64 / f64::from(PIECES),
        identity_checks as f64 / f64::from(PIECES),
        pending_identity_reads as f64 / f64::from(PIECES),
    );
}

fn check_storage(c: &mut Criterion) {
    let fixture = OnceCell::new();
    let mut group = c.benchmark_group("check_storage_500x4mib");
    group.sample_size(10);
    group.throughput(Throughput::BytesDecimal(GIB));
    for backend in [Backend::File, Backend::Bound] {
        for (name, cap, cold, blocks, read_ahead) in [
            ("piece_cold", HANDLE_CAP, true, false, false),
            ("piece_warm", HANDLE_CAP, false, false, false),
            ("piece_warm_cap64", 64, false, false, false),
            ("blocks_cold", HANDLE_CAP, true, true, false),
            ("blocks_cold_ahead", HANDLE_CAP, true, true, true),
        ] {
            let id = BenchmarkId::new(backend.name(), name);
            let warm = OnceCell::new();
            let batches = blocks.then(block_batches);
            #[cfg(feature = "storage-bench-counters")]
            let counted = OnceCell::new();
            group.bench_function(id, |b| {
                let (root, layout, _) = fixture.get_or_init(|| payload(500, PIECE_LEN));
                let make_storage = || backend.storage(root.path(), layout, cap, read_ahead);
                let run = |storage: &dyn Storage| scan(storage, batches.as_deref());
                let warm = (!cold).then(|| {
                    warm.get_or_init(|| {
                        let storage = make_storage();
                        run(storage.as_ref());
                        storage
                    })
                });
                #[cfg(feature = "storage-bench-counters")]
                counted.get_or_init(|| {
                    let name = format!("{}/{name}", backend.name());
                    if let Some(storage) = warm {
                        report(&name, || run(storage.as_ref()));
                    } else {
                        let storage = make_storage();
                        report(&name, || run(storage.as_ref()));
                    }
                });
                if let Some(storage) = warm {
                    b.iter(|| run(storage.as_ref()));
                } else {
                    b.iter_custom(|iterations| {
                        let mut total = Duration::ZERO;
                        for _ in 0..iterations {
                            let storage = make_storage();
                            let start = Instant::now();
                            run(storage.as_ref());
                            total += start.elapsed();
                        }
                        total
                    });
                }
            });
        }
    }
    group.finish();

    let mut group = c.benchmark_group("check_storage_metadata_500");
    group.throughput(Throughput::Elements(500));
    for backend in [Backend::File, Backend::Bound] {
        #[cfg(feature = "storage-bench-counters")]
        let prepared = OnceCell::new();
        let storage = OnceCell::new();
        group.bench_function(BenchmarkId::new(backend.name(), "prepare"), |b| {
            let (root, layout, _) = fixture.get_or_init(|| payload(500, PIECE_LEN));
            let prepare = || match backend {
                Backend::File => {
                    black_box(layout.output_path_keys(root.path()).expect("reserve paths"));
                }
                Backend::Bound => {
                    let root = SaveDirectory::open(root.path()).expect("bind root");
                    black_box(
                        layout
                            .clone()
                            .output_path_keys_in(&root)
                            .expect("prepare layout"),
                    );
                }
            };
            #[cfg(feature = "storage-bench-counters")]
            prepared.get_or_init(|| report(&format!("{}/prepare", backend.name()), prepare));
            b.iter(prepare);
        });
        group.bench_function(BenchmarkId::new(backend.name(), "verify_lengths"), |b| {
            let (root, layout, _) = fixture.get_or_init(|| payload(500, PIECE_LEN));
            let storage = storage.get_or_init(|| {
                let storage = backend.storage(root.path(), layout, HANDLE_CAP, false);
                #[cfg(feature = "storage-bench-counters")]
                report(&format!("{}/verify_lengths", backend.name()), || {
                    storage.verify_file_lengths().expect("verify file lengths");
                });
                storage
            });
            b.iter(|| storage.verify_file_lengths().expect("verify file lengths"));
        });
    }
    group.finish();
}

fn missing_piece(c: &mut Criterion) {
    const PIECE_LEN: u32 = 16 * MIB;
    let root = tempfile::tempdir().expect("create empty save root");
    let layout = StorageLayout::new(
        vec![LayoutFile {
            path: "missing.bin".into(),
            length: u64::from(PIECE_LEN),
            pad: false,
        }],
        PIECE_LEN,
    )
    .expect("create missing payload layout");
    let storage = Backend::Bound.storage(root.path(), &layout, HANDLE_CAP, false);
    let read = || {
        storage
            .read_piece(PieceIndex(0))
            .expect_err("payload is missing")
    };
    assert_eq!(read().kind(), ErrorKind::NotFound);
    c.bench_function("check_storage_missing_16mib", |b| b.iter(read));
}

criterion_group!(benches, check_storage, missing_piece);
criterion_main!(benches);
