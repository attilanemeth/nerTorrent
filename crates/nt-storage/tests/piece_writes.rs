//! Verify the disk image independently of the storage read path.
#![cfg(unix)]
#![allow(clippy::unwrap_used)]

use std::{fs, path::Path, sync::Arc};
use std::{sync::mpsc, thread, time::Duration};

use bytes::Bytes;
use nt_core::{BLOCK_SIZE, PieceIndex};
use nt_storage::bound::{BoundFilePool, BoundFileStorage, SaveDirectory};
use nt_storage::{
    DiskJob, DiskPool, LayoutFile, Storage, StorageLayout, StoreBuffer, VerifyWriteResult,
};
use proptest::prelude::*;

fn bind(root: &Path, files: Vec<LayoutFile>, piece_len: u32) -> BoundFileStorage {
    let prepared = StorageLayout::new(files, piece_len)
        .unwrap()
        .output_path_keys_in(&SaveDirectory::open(root).unwrap())
        .unwrap();
    BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()))
}

fn file(name: &str, len: usize, pad: bool) -> LayoutFile {
    LayoutFile {
        path: name.into(),
        length: len as u64,
        pad,
    }
}

#[test]
fn verify_write_uses_one_disk_worker_and_returns_original_rejected_blocks() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("payload");
    let storage = Arc::new(bind(root.path(), vec![file("payload", 4, false)], 4));
    let disk = DiskPool::new(1, 1);
    let store = StoreBuffer::new(4);
    let caller = thread::current().id();
    let blocks = vec![Bytes::from_static(b"ab"), Bytes::from_static(b"cd")];
    let piece = PieceIndex(0);

    for valid in [false, true] {
        let (tx, rx) = mpsc::sync_channel(1);
        let store_during_verify = store.clone();
        let expected = blocks.clone();
        disk.try_submit(DiskJob::VerifyWrite {
            storage: storage.clone(),
            piece,
            blocks: blocks.clone(),
            permit: Some(store.try_reserve(4).unwrap()),
            verify: Box::new(move |blocks| {
                assert_eq!(thread::current().name().unwrap(), "nt-disk-0");
                assert_ne!(thread::current().id(), caller);
                assert_eq!(store_during_verify.reserved_bytes(), 4);
                assert_eq!(blocks, expected);
                valid
            }),
            on_done: Box::new(move |result, permit| {
                assert_eq!(thread::current().name().unwrap(), "nt-disk-0");
                tx.send((result, permit)).unwrap();
            }),
        })
        .unwrap();
        let (result, permit) = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        if valid {
            assert!(matches!(result, VerifyWriteResult::Written(Ok(()))));
            assert!(permit.is_none());
            let (calls, bytes) = storage.write_counts();
            assert!(calls > 0);
            assert_eq!(bytes, 4);
            assert_eq!(fs::read(&path).unwrap(), b"abcd");
            assert_eq!(store.reserved_bytes(), 0);
        } else {
            let VerifyWriteResult::HashFailed(returned) = result else {
                panic!("unexpected result: {result:?}");
            };
            for (left, right) in returned.iter().zip(&blocks) {
                assert_eq!(left.as_ptr(), right.as_ptr());
            }
            assert_eq!(returned, blocks);
            assert_eq!(storage.write_counts(), (0, 0));
            assert!(!path.exists());
            assert_eq!(store.reserved_bytes(), 4);
            drop(returned);
            drop(permit);
            assert_eq!(store.reserved_bytes(), 0);
        }
    }
}

#[test]
fn writes_large_file_slices_in_one_call_and_skips_padding() {
    let block = BLOCK_SIZE as usize;
    let blocks: Vec<Bytes> = (0..32).map(|i| Bytes::from(vec![i; block])).collect();
    let data = blocks.concat();
    // The first slice is larger than the old coalescing buffer. Both file
    // boundaries fall inside blocks, and the job begins at a nonzero offset.
    let first_len = 20 * block + 5;
    let root = tempfile::tempdir().unwrap();
    let storage = bind(
        root.path(),
        vec![
            file("first", first_len + 7, false),
            file("padding", 13, true),
            file("last", data.len() - first_len - 13, false),
        ],
        data.len() as u32 + 7,
    );
    storage.write(PieceIndex(0), 7, &blocks).unwrap();
    storage.flush().unwrap();
    let first = fs::read(root.path().join("first")).unwrap();
    assert_eq!(first[..7], [0; 7]);
    assert_eq!(first[7..], data[..first_len]);
    assert_eq!(
        fs::read(root.path().join("last")).unwrap(),
        data[first_len + 13..]
    );
    assert!(!root.path().join("padding").exists());
    let (calls, bytes) = storage.write_counts();
    assert_eq!(bytes, (data.len() - 13) as u64);
    if cfg!(any(
        target_os = "linux",
        all(target_os = "macos", target_arch = "aarch64")
    )) {
        assert_eq!(calls, 2);
    } else {
        assert!(calls >= 2);
    }
}

#[test]
fn writes_more_fragments_than_a_single_syscall_accepts() {
    let blocks: Vec<Bytes> = (0..2051).map(|i| Bytes::from(vec![i as u8])).collect();
    let root = tempfile::tempdir().unwrap();
    let storage = bind(
        root.path(),
        vec![file("payload", blocks.len(), false)],
        blocks.len() as u32,
    );
    storage.write(PieceIndex(0), 0, &blocks).unwrap();
    assert_eq!(
        fs::read(root.path().join("payload")).unwrap(),
        blocks.concat()
    );
    let (calls, bytes) = storage.write_counts();
    assert!(calls >= 3);
    assert_eq!(bytes, blocks.len() as u64);
}

proptest! {
    #[test]
    fn disk_matches_random_block_and_file_splits(
        data in any::<[u8; 128]>(),
        block_ends in prop::collection::vec(0usize..=128, 0..32),
        file_ends in prop::collection::vec((1usize..128, any::<bool>()), 0..8),
    ) {
        let root = tempfile::tempdir().unwrap();
        let mut block_ends = block_ends;
        block_ends.sort_unstable();
        block_ends.push(data.len());
        let mut start = 0;
        let blocks: Vec<_> = block_ends.into_iter().map(|end| {
            let block = Bytes::copy_from_slice(&data[start..end]);
            start = end;
            block
        }).collect();

        let mut file_ends = file_ends;
        file_ends.sort_unstable();
        file_ends.dedup_by_key(|entry| entry.0);
        file_ends.push((data.len(), false));
        start = 0;
        let files = file_ends.iter().enumerate().map(|(i, &(end, pad))| {
            let entry = file(&i.to_string(), end - start, pad);
            start = end;
            entry
        }).collect();
        let storage = bind(root.path(), files, data.len() as u32);
        storage.write(PieceIndex(0), 0, &blocks).unwrap();
        start = 0;
        for (i, (end, pad)) in file_ends.into_iter().enumerate() {
            let path = root.path().join(i.to_string());
            if pad {
                prop_assert!(!path.exists());
            } else {
                prop_assert_eq!(fs::read(path).unwrap(), &data[start..end]);
            }
            start = end;
        }
    }
}
