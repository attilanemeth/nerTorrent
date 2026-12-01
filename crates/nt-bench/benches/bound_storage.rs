//! Warm-page-cache reads and writes, including a verified 256 KiB piece in 16 KiB blocks.
//! Run with `cargo bench -p nt-bench --bench bound_storage`.

#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used)]

use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::sync::Arc;
use std::sync::mpsc::sync_channel;

use bytes::Bytes;
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use nt_core::{BLOCK_SIZE, PieceIndex};
use nt_hash::{HashAlgo, HashJob, HasherPool, sha1_chunks};
use nt_storage::bound::{BoundFilePool, BoundFileStorage, SaveDirectory};
use nt_storage::{
    DiskJob, DiskPool, FilePool, FileStorage, LayoutFile, Storage, StorageLayout, VerifyWriteResult,
};

const CAPACITY: usize = 8;
const PIECES: [PieceIndex; 2] = [PieceIndex(0), PieceIndex(1)];

fn fixture(root: &Path, data: &[u8]) -> StorageLayout {
    let files = ["first", "second"].map(|path| {
        fs::write(root.join(path), data).unwrap();
        LayoutFile {
            path: path.into(),
            length: u64::from(BLOCK_SIZE),
            pad: false,
        }
    });
    StorageLayout::new(files.into(), BLOCK_SIZE).unwrap()
}

fn measure(c: &mut Criterion, name: &str, storage: &impl Storage, block: &Bytes) {
    let mut group = c.benchmark_group("bound_storage");
    group.throughput(Throughput::Bytes(u64::from(BLOCK_SIZE) * 2));
    group.bench_function(format!("{name}/read"), |b| {
        b.iter(|| {
            for piece in PIECES {
                black_box(storage.read_piece(piece).unwrap());
            }
        });
    });
    group.bench_function(format!("{name}/write"), |b| {
        b.iter(|| {
            for piece in PIECES {
                storage
                    .write(piece, 0, std::slice::from_ref(black_box(block)))
                    .unwrap();
            }
        });
    });
    storage.flush().unwrap();
    group.finish();
}

fn bound_storage(c: &mut Criterion) {
    let block = Bytes::from(vec![0x5a; BLOCK_SIZE as usize]);
    let legacy_root = tempfile::tempdir().unwrap();
    let bound_root = tempfile::tempdir().unwrap();
    let legacy = FileStorage::new(
        legacy_root.path(),
        fixture(legacy_root.path(), &block),
        Arc::new(FilePool::new(CAPACITY)),
    )
    .with_sync_threshold(0);
    let prepared = fixture(bound_root.path(), &block)
        .output_path_keys_in(&SaveDirectory::open(bound_root.path()).unwrap())
        .unwrap();
    let bound = BoundFileStorage::new(
        prepared,
        Arc::new(BoundFilePool::new(
            CAPACITY,
            Arc::new(FilePool::new(CAPACITY)),
        )),
    )
    .with_sync_threshold(0);

    measure(c, "file_storage", &legacy, &block);
    measure(c, "bound_file_storage", &bound, &block);
}

fn piece_storage(root: &Path, piece_len: u32) -> BoundFileStorage {
    let layout = StorageLayout::new(
        vec![LayoutFile {
            path: "payload".into(),
            length: u64::from(piece_len),
            pad: false,
        }],
        piece_len,
    )
    .unwrap();
    let prepared = layout
        .output_path_keys_in(&SaveDirectory::open(root).unwrap())
        .unwrap();
    BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default())).with_sync_threshold(0)
}

fn verified_piece_write(c: &mut Criterion) {
    const PIECE_LEN: u32 = 16 * BLOCK_SIZE;
    let root = tempfile::tempdir().unwrap();
    let storage = piece_storage(root.path(), PIECE_LEN);
    let blocks: Vec<_> = (0..16)
        .map(|i| Bytes::from(vec![i; BLOCK_SIZE as usize]))
        .collect();
    storage.write(PieceIndex(0), 0, &blocks).unwrap();

    let mut group = c.benchmark_group("bound_storage");
    group.throughput(Throughput::Bytes(u64::from(PIECE_LEN)));
    group.bench_function("verified_piece_256k", |b| {
        b.iter(|| storage.write(PieceIndex(0), 0, black_box(&blocks)).unwrap());
    });
    group.finish();
    storage.flush().unwrap();
}

fn verify_and_write(c: &mut Criterion) {
    let hash = HasherPool::new(1, 1);
    let disk = DiskPool::new(1, 1);
    let piece = PieceIndex(0);
    let mut group = c.benchmark_group("verify_and_write");
    for count in [1, 16] {
        let piece_len = count * BLOCK_SIZE;
        let root = tempfile::tempdir().unwrap();
        let storage: Arc<dyn Storage> = Arc::new(piece_storage(root.path(), piece_len));
        let blocks: Vec<_> = (0..count)
            .map(|i| Bytes::from(vec![i as u8; BLOCK_SIZE as usize]))
            .collect();
        let expected = sha1_chunks(&blocks);
        storage.write(piece, 0, &blocks).unwrap();

        group.throughput(Throughput::Bytes(u64::from(piece_len)));
        group.bench_function(format!("{piece_len}/separate"), |b| {
            let (hashed, hash_result) = sync_channel(1);
            let (written, write_result) = sync_channel(1);
            b.iter(|| {
                let hashed = hashed.clone();
                let written = written.clone();
                let data = blocks.clone();
                hash.submit(HashJob {
                    data: data.clone(),
                    algo: HashAlgo::Sha1,
                    on_done: Box::new(move |out| hashed.send(out).unwrap()),
                })
                .unwrap();
                assert_eq!(hash_result.recv().unwrap().sha1(), Some(expected));
                disk.try_submit(DiskJob::Write {
                    storage: Arc::clone(&storage),
                    piece,
                    offset: 0,
                    blocks: data,
                    permit: None,
                    on_done: Box::new(move |result| written.send(result).unwrap()),
                })
                .unwrap();
                write_result.recv().unwrap().unwrap();
            });
        });
        group.bench_function(format!("{piece_len}/combined"), |b| {
            let (done, result) = sync_channel(1);
            b.iter(|| {
                let done = done.clone();
                disk.try_submit(DiskJob::VerifyWrite {
                    storage: Arc::clone(&storage),
                    piece,
                    blocks: blocks.clone(),
                    permit: None,
                    verify: Box::new(move |data| sha1_chunks(data) == expected),
                    on_done: Box::new(move |result, _| done.send(result).unwrap()),
                })
                .unwrap();
                assert!(matches!(
                    result.recv().unwrap(),
                    VerifyWriteResult::Written(Ok(()))
                ));
            });
        });
        storage.flush().unwrap();
    }
    group.finish();
}

criterion_group!(
    benches,
    bound_storage,
    verified_piece_write,
    verify_and_write
);
criterion_main!(benches);
