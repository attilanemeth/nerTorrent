use std::fs;
use std::ptr;

use nt_core::BlockRef;

use super::*;
use crate::LayoutFile;
use crate::bound::SaveDirectory;

fn fixture(capacity: usize) -> (tempfile::TempDir, BoundFileStorage) {
    fixture_with_pool(Arc::new(BoundFilePool::new(capacity, Arc::default())))
}

fn fixture_with_pool(pool: Arc<BoundFilePool>) -> (tempfile::TempDir, BoundFileStorage) {
    let temp = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    let files = ["first", "second"].map(|path| {
        fs::write(temp.path().join(path), [0; 4]).unwrap();
        LayoutFile {
            path: path.into(),
            length: 4,
            pad: false,
        }
    });
    let layout = StorageLayout::new(files.into(), 4).unwrap();
    let prepared = layout.output_path_keys_in(&root).unwrap();
    let storage = BoundFileStorage::new(prepared, pool).with_sync_threshold(0);
    (temp, storage)
}

#[test]
fn skipped_short_files_flush_without_weakening_written_extent_checks() {
    for mode in [Preallocation::Sparse, Preallocation::Full] {
        let temp = tempfile::tempdir().unwrap();
        fs::write(temp.path().join("wanted"), b"abcd").unwrap();
        fs::write(temp.path().join("skipped"), b"efghi").unwrap();
        let layout = StorageLayout::new(
            vec![
                LayoutFile {
                    path: "wanted".into(),
                    length: 4,
                    pad: false,
                },
                LayoutFile {
                    path: "skipped".into(),
                    length: 22,
                    pad: false,
                },
            ],
            8,
        )
        .unwrap();
        let root = SaveDirectory::open(temp.path()).unwrap();
        let storage = BoundFileStorage::new(
            layout.output_path_keys_in(&root).unwrap(),
            Arc::new(BoundFilePool::new(2, Arc::default())),
        )
        .with_preallocation(mode)
        .with_sync_threshold(1);
        storage
            .write_with_skipped(
                PieceIndex(0),
                0,
                &[Bytes::from_static(b"abcdefgh")],
                &[false, true],
            )
            .unwrap();
        storage.flush().unwrap();
        assert_eq!(fs::read(temp.path().join("skipped")).unwrap(), b"efghi");

        storage
            .write_with_skipped(
                PieceIndex(0),
                4,
                &[Bytes::from_static(b"e")],
                &[false, true],
            )
            .unwrap();
        fs::OpenOptions::new()
            .write(true)
            .open(temp.path().join("skipped"))
            .unwrap()
            .set_len(1)
            .unwrap();
        assert_eq!(
            storage.flush().unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }
}

#[test]
fn wanted_write_restores_exact_length_after_skipped_writes() {
    let temp = tempfile::tempdir().unwrap();
    fs::write(temp.path().join("payload"), b"ab").unwrap();
    let layout = StorageLayout::new(
        vec![LayoutFile {
            path: "payload".into(),
            length: 8,
            pad: false,
        }],
        8,
    )
    .unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    let storage = BoundFileStorage::new(
        layout.output_path_keys_in(&root).unwrap(),
        Arc::new(BoundFilePool::new(1, Arc::default())),
    )
    .with_preallocation(Preallocation::Sparse);
    storage
        .write_with_skipped(PieceIndex(0), 0, &[Bytes::from_static(b"a")], &[true])
        .unwrap();
    storage.flush().unwrap();
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"a")])
        .unwrap();
    fs::OpenOptions::new()
        .write(true)
        .open(temp.path().join("payload"))
        .unwrap()
        .set_len(2)
        .unwrap();
    assert_eq!(
        storage.flush().unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
}

#[test]
fn failed_wanted_length_check_revokes_the_skipped_flush_exception() {
    let temp = tempfile::tempdir().unwrap();
    fs::write(temp.path().join("payload"), b"ab").unwrap();
    let layout = StorageLayout::new(
        vec![LayoutFile {
            path: "payload".into(),
            length: 16,
            pad: false,
        }],
        8,
    )
    .unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    let storage = BoundFileStorage::new(
        layout.output_path_keys_in(&root).unwrap(),
        Arc::new(BoundFilePool::new(1, Arc::default())),
    )
    .with_preallocation(Preallocation::Sparse);
    storage
        .write_with_skipped(PieceIndex(1), 2, &[Bytes::from_static(b"x")], &[true])
        .unwrap();
    assert_eq!(fs::metadata(temp.path().join("payload")).unwrap().len(), 11);
    assert_eq!(
        storage.verify_file_lengths_except(&[]).unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
    assert_eq!(
        storage.flush().unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
}

#[cfg(target_os = "linux")]
#[test]
fn sequential_advice_is_scoped_to_verification_reads() {
    use std::sync::mpsc;
    use std::time::Duration;

    use crate::read_batch::ReadBlocksJob;
    use crate::{DiskJob, DiskPool};

    let (_temp, storage) = fixture(2);
    let storage = Arc::new(storage);
    let checked = storage.handle(0, Access::Read).unwrap();
    let uploaded = storage.handle(1, Access::Read).unwrap();
    let disk = DiskPool::new(1, 2);
    let (tx, rx) = mpsc::sync_channel(1);
    disk.submit_blocking(DiskJob::VerifyRead {
        storage: storage.clone(),
        piece: PieceIndex(0),
        offset: 0,
        len: 4,
        on_done: Box::new(move |result| tx.send(result).unwrap()),
    })
    .unwrap();
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(2)).unwrap().unwrap(),
        [0; 4][..]
    );
    assert!(checked.read_advice.attempted());

    let piece = PieceIndex(1);
    let batch = ReadBatch::new(
        piece,
        &[BlockRef {
            piece,
            offset: 0,
            len: 4,
        }],
    )
    .unwrap();
    let (tx, rx) = mpsc::sync_channel(1);
    disk.try_submit_read_blocks(ReadBlocksJob {
        storage: storage.clone(),
        batch,
        on_done: Box::new(move |result| tx.send(result).unwrap()),
    })
    .unwrap();
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(2)).unwrap().unwrap(),
        [Bytes::from_static(&[0; 4])]
    );
    assert!(!uploaded.read_advice.attempted());
}

#[test]
fn flush_syncs_the_writing_descriptor_even_after_a_file_switch() {
    let (_temp, storage) = fixture(1);
    let writer = storage.handle(0, Access::Write).unwrap();
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
        .unwrap();
    let expected = ptr::from_ref(&writer.file);
    drop(writer);
    drop(storage.read_piece(PieceIndex(1)).unwrap());
    let mut synced = storage.sync.lock().unwrap();
    storage
        .sync_dirty(&mut synced, |file| {
            assert!(ptr::eq(file, expected));
            Err(io::Error::other("injected writeback failure"))
        })
        .unwrap_err();
    assert!(synced.is_empty());

    storage
        .sync_dirty(&mut synced, |file| {
            assert!(ptr::eq(file, expected));
            file.sync_data()
        })
        .unwrap();
    assert!(synced.contains(&0));
    drop(synced);
    assert_eq!(
        storage.flush().unwrap_err().to_string(),
        "injected writeback failure"
    );
}

#[test]
fn flush_reports_current_sync_error_before_sticky_writeback_error() {
    #[cfg(unix)]
    let (disk_full, device_lost) = (
        rustix::io::Errno::NOSPC.raw_os_error(),
        rustix::io::Errno::NODEV.raw_os_error(),
    );
    #[cfg(windows)]
    let (disk_full, device_lost) = (112, 55); // ERROR_DISK_FULL, ERROR_DEV_NOT_EXIST

    let (_temp, storage) = fixture(1);
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
        .unwrap();
    storage.fail_next_sync_data(io::Error::from_raw_os_error(disk_full));
    assert_eq!(storage.flush().unwrap_err().raw_os_error(), Some(disk_full));

    storage.fail_next_sync_data(io::Error::from_raw_os_error(device_lost));
    assert_eq!(
        storage.flush().unwrap_err().raw_os_error(),
        Some(device_lost)
    );
    assert_eq!(dirty_files(&storage), 1);

    assert_eq!(storage.flush().unwrap_err().raw_os_error(), Some(disk_full));
    assert_eq!(dirty_files(&storage), 0);
}

#[test]
fn failed_payload_write_skips_temporary_sync() {
    let (temp, storage) = fixture(0);
    let mut storage = storage.with_preallocation(Preallocation::Full);
    storage.allocate_full = |_, _| Err(io::Error::other("payload extension failed"));
    fs::write(temp.path().join("first"), []).unwrap();
    storage.fail_next_sync_data(io::Error::other("temporary sync failed"));

    let blocks = [Bytes::from_static(b"data")];
    let error = storage.write(PieceIndex(0), 0, &blocks).unwrap_err();
    assert_eq!(error.to_string(), "payload extension failed");
    assert!(!storage.has_writeback_error());

    let error = storage.write(PieceIndex(1), 0, &blocks).unwrap_err();
    assert_eq!(error.to_string(), "temporary sync failed");
}

#[test]
fn recheck_propagates_a_second_sync_failure_on_the_writing_descriptor() {
    let (_temp, storage) = fixture(1);
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
        .unwrap();
    storage.fail_next_sync_data(io::Error::other("initial writeback failure"));
    assert_eq!(
        storage.flush().unwrap_err().to_string(),
        "initial writeback failure"
    );

    storage.fail_next_sync_data(io::Error::other("recheck writeback failure"));
    assert_eq!(
        storage.reopen_for_recheck().unwrap_err().to_string(),
        "recheck writeback failure"
    );
    assert_eq!(dirty_files(&storage), 1);
    assert!(storage.has_writeback_error());

    let reopened = storage.reopen_for_recheck().unwrap();
    assert!(!reopened.has_writeback_error());
    assert_eq!(reopened.read_piece(PieceIndex(0)).unwrap(), b"data"[..]);
}

#[test]
fn repeated_switches_reuse_both_descriptors_when_capacity_is_available() {
    let (_temp, storage) = fixture(2);
    let first = storage.handle(0, Access::Read).unwrap();
    let second = storage.handle(1, Access::Read).unwrap();
    for _ in 0..3 {
        assert!(ptr::eq(&*first, &*storage.handle(0, Access::Read).unwrap()));
        assert!(ptr::eq(
            &*second,
            &*storage.handle(1, Access::Read).unwrap()
        ));
    }
    assert_eq!(storage.pool.open_files(), 2);
}

#[test]
fn a_write_completed_during_sync_remains_dirty() {
    let (_temp, storage) = fixture(1);
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
        .unwrap();
    let mut synced = storage.sync.lock().unwrap();
    storage
        .sync_dirty(&mut synced, |file| {
            file.sync_data()?;
            storage.write(PieceIndex(0), 0, &[Bytes::from_static(b"next")])
        })
        .unwrap();
    assert_eq!(storage.pool.dirty(storage.id).len(), 1);
    drop(synced);
    storage.flush().unwrap();
    assert!(storage.pool.dirty(storage.id).is_empty());
}

#[test]
fn repeated_writes_reclaim_another_storages_idle_slot() {
    let (_first_dir, first) = fixture(1);
    let (_second_dir, second) = fixture_with_pool(Arc::clone(&first.pool));
    first.read_piece(PieceIndex(0)).unwrap();

    for _ in 0..64 {
        second
            .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
            .unwrap();
    }
    assert_eq!(second.payload_opens.load(Ordering::Relaxed), 1);
    assert_eq!(second.pool.open_files(), 1);
    second.flush().unwrap();
    assert_eq!(second.read_piece(PieceIndex(0)).unwrap(), b"data"[..]);
}

#[test]
fn eviction_uses_recency_across_storages() {
    let (_first_dir, first) = fixture(2);
    let (_second_dir, second) = fixture_with_pool(Arc::clone(&first.pool));
    let (_third_dir, third) = fixture_with_pool(Arc::clone(&first.pool));
    let piece = PieceIndex(0);
    first.read_piece(piece).unwrap();
    second.read_piece(piece).unwrap();
    first.read_piece(piece).unwrap();
    third.read_piece(piece).unwrap();

    assert!(first.pool.get((first.id, 0), false).is_some());
    assert!(second.pool.get((second.id, 0), false).is_none());
    assert!(third.pool.get((third.id, 0), false).is_some());
}

#[test]
fn another_storage_cannot_evict_a_borrowed_descriptor() {
    let (_first_dir, first) = fixture(1);
    let (_second_dir, second) = fixture_with_pool(Arc::clone(&first.pool));
    let reader = first.handle(0, Access::Read).unwrap();

    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                assert!(!second.handle(0, Access::Read).unwrap().is_cached());
                assert!(ptr::eq(&*reader, &*first.handle(0, Access::Read).unwrap()));
            })
            .join()
            .unwrap();
    });
    let writer = first.handle(0, Access::Write).unwrap();
    assert!(!writer.is_cached());
    drop(writer);
    let other_reader = first.handle(0, Access::Read).unwrap();
    drop(reader);
    assert!(!second.handle(0, Access::Read).unwrap().is_cached());
    drop(other_reader);
    assert!(second.handle(0, Access::Read).unwrap().is_cached());
    assert!(first.pool.get((first.id, 0), false).is_none());
}

#[test]
fn another_storage_skips_dirty_descriptors_until_sync_completes() {
    let (_first_dir, first) = fixture(1);
    let (_second_dir, second) = fixture_with_pool(Arc::clone(&first.pool));
    first
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
        .unwrap();

    assert!(!second.handle(0, Access::Read).unwrap().is_cached());
    let mut synced = first.sync.lock().unwrap();
    first
        .sync_dirty(&mut synced, |_| {
            Err(io::Error::other("injected sync failure"))
        })
        .unwrap_err();
    assert!(!second.handle(0, Access::Read).unwrap().is_cached());
    first
        .sync_dirty(&mut synced, |file| {
            assert!(!second.handle(0, Access::Read).unwrap().is_cached());
            file.sync_data()
        })
        .unwrap();
    assert!(synced.contains(&0));
    assert!(second.handle(0, Access::Read).unwrap().is_cached());
    assert!(first.pool.get((first.id, 0), false).is_none());
}

#[test]
fn cross_storage_eviction_invalidates_cached_uploads() {
    let (first_dir, first) = fixture(1);
    let (_second_dir, second) = fixture_with_pool(Arc::clone(&first.pool));
    let piece = PieceIndex(0);
    let batch = ReadBatch::new(
        piece,
        &[BlockRef {
            piece,
            offset: 0,
            len: 4,
        }],
    )
    .unwrap();
    let before = first.read_blocks(&batch).unwrap();
    let cached = first.read_blocks(&batch).unwrap();
    assert_eq!(before[0].as_ptr(), cached[0].as_ptr());
    second.read_piece(piece).unwrap();

    fs::rename(first_dir.path().join("first"), first_dir.path().join("old")).unwrap();
    fs::write(first_dir.path().join("first"), b"next").unwrap();
    assert_eq!(
        first.read_blocks(&batch).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
}

#[test]
fn a_failed_flush_keeps_all_paths_for_the_next_verification() {
    let (temp, storage) = fixture(2);
    let data = [Bytes::from_static(b"data")];
    storage.write(PieceIndex(0), 0, &data).unwrap();
    storage.write(PieceIndex(1), 0, &data).unwrap();

    let second = temp.path().join("second");
    let moved = temp.path().join("moved");
    fs::rename(&second, &moved).unwrap();
    assert_eq!(storage.flush().unwrap_err().kind(), io::ErrorKind::NotFound);

    fs::rename(&moved, &second).unwrap();
    let first = temp.path().join("first");
    fs::rename(&first, &moved).unwrap();
    assert_eq!(storage.flush().unwrap_err().kind(), io::ErrorKind::NotFound);

    fs::rename(moved, first).unwrap();
    storage.flush().unwrap();
}

fn threshold_storage(sparse: bool, mode: Preallocation) -> (tempfile::TempDir, BoundFileStorage) {
    let temp = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    let files = vec![LayoutFile {
        path: "payload".into(),
        length: 64,
        pad: false,
    }];
    let prepared = StorageLayout::new(files, 8)
        .unwrap()
        .output_path_keys_in(&root)
        .unwrap();
    let storage = BoundFileStorage::new(prepared, Arc::default())
        .with_sync_threshold(8)
        .with_sparse_support(sparse)
        .with_preallocation(mode);
    (temp, storage)
}

fn dirty_files(storage: &BoundFileStorage) -> usize {
    storage.pool.dirty(storage.id).len()
}

#[test]
fn non_sparse_storage_syncs_only_on_flush() {
    let (_temp, storage) = threshold_storage(false, Preallocation::Sparse);
    for piece in 0..4 {
        storage
            .write(PieceIndex(piece), 0, &[Bytes::from_static(b"12345678")])
            .unwrap();
    }
    // 32 bytes written, past the 8 byte threshold, and the file is still dirty.
    assert_eq!(dirty_files(&storage), 1);
    storage.flush().unwrap();
    assert_eq!(dirty_files(&storage), 0);
}

#[test]
fn sparse_storage_syncs_at_the_threshold() {
    let (_temp, storage) = threshold_storage(true, Preallocation::Sparse);
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"12345678")])
        .unwrap();
    assert_eq!(dirty_files(&storage), 0);
}

#[test]
fn full_preallocation_keeps_the_threshold_on_non_sparse_storage() {
    let (_temp, storage) = threshold_storage(false, Preallocation::Full);
    assert_eq!(storage.effective_sync_threshold(), 8);
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"12345678")])
        .unwrap();
    assert_eq!(dirty_files(&storage), 0);
    let (_temp, storage) = threshold_storage(false, Preallocation::None);
    assert_eq!(storage.effective_sync_threshold(), 0);
}
