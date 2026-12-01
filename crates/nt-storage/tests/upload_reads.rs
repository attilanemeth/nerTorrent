#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used)]

use std::io;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use bytes::Bytes;
use nt_core::{BlockRef, MAX_REQUEST_LEN, PieceIndex};
use nt_storage::read_batch::{MAX_BATCH_BLOCKS, ReadBatch, ReadBlocksJob, ReadCacheConfig};
use nt_storage::{DiskJob, DiskPool, FilePool, FileStorage, LayoutFile, Storage, StorageLayout};

fn file(path: &str, length: u64, pad: bool) -> LayoutFile {
    LayoutFile {
        path: path.into(),
        length,
        pad,
    }
}

fn block(piece: u32, offset: u32, len: u32) -> BlockRef {
    BlockRef {
        piece: PieceIndex(piece),
        offset,
        len,
    }
}

fn batch(piece: u32, ranges: &[(u32, u32)]) -> ReadBatch {
    let blocks: Vec<_> = ranges
        .iter()
        .map(|&(offset, len)| block(piece, offset, len))
        .collect();
    ReadBatch::new(PieceIndex(piece), &blocks).unwrap()
}

fn storage(root: &std::path::Path, pool: &Arc<FilePool>) -> FileStorage {
    FileStorage::new(
        root,
        StorageLayout::new(vec![file("data", 14, false)], 5).unwrap(),
        Arc::clone(pool),
    )
}

#[test]
fn coalesces_unaligned_blocks_across_files_and_padding() {
    let root = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(
        vec![
            file("a", 4, false),
            file("pad", 2, true),
            file("b", 7, false),
        ],
        8,
    )
    .unwrap();
    let st = FileStorage::new(
        root.path(),
        layout,
        Arc::new(FilePool::with_read_cache(
            1,
            ReadCacheConfig {
                max_bytes: 0,
                read_ahead: true,
            },
        )),
    );
    st.write(PieceIndex(0), 0, &[Bytes::from_static(b"abcdxxgh")])
        .unwrap();
    st.write(PieceIndex(1), 0, &[Bytes::from_static(b"ijklm")])
        .unwrap();

    let data = st
        .read_blocks(&batch(0, &[(4, 3), (1, 3), (3, 2), (1, 3)]))
        .unwrap();
    assert_eq!(data, [b"\0\0g".as_slice(), b"bcd", b"d\0", b"bcd"]);
    assert_eq!(data[0].as_ptr(), data[1].as_ptr().wrapping_add(3));
    assert_eq!(data[2].as_ptr(), data[1].as_ptr().wrapping_add(2));
    assert_eq!(data[3].as_ptr(), data[1].as_ptr());
    assert!(!root.path().join("pad").exists());

    let last = st.read_blocks(&batch(1, &[(3, 2), (1, 2)])).unwrap();
    assert_eq!(last, [b"lm".as_slice(), b"jk"]);
    assert_eq!(last[0].as_ptr(), last[1].as_ptr().wrapping_add(2));
    for invalid in [batch(1, &[(3, 3)]), batch(2, &[(0, 1)])] {
        assert_eq!(
            st.read_blocks(&invalid).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }
}

struct RecordingStorage {
    layout: StorageLayout,
    reads: Mutex<Vec<(u32, u32)>>,
}

impl Storage for RecordingStorage {
    fn layout(&self) -> &StorageLayout {
        &self.layout
    }

    fn write(&self, _: PieceIndex, _: u32, _: &[Bytes]) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }

    fn read(&self, _: PieceIndex, offset: u32, len: u32) -> io::Result<Bytes> {
        self.reads.lock().unwrap().push((offset, len));
        Ok(Bytes::from(
            (offset..offset + len).map(|i| i as u8).collect::<Vec<_>>(),
        ))
    }

    fn flush(&self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn reads_each_contiguous_run_once_and_skips_gaps() {
    let st = RecordingStorage {
        layout: StorageLayout::new(vec![file("data", 20, false)], 20).unwrap(),
        reads: Mutex::default(),
    };
    let data = st
        .read_blocks(&batch(0, &[(14, 2), (3, 3), (12, 3), (1, 2)]))
        .unwrap();
    assert_eq!(*st.reads.lock().unwrap(), [(1, 5), (12, 4)]);
    assert_eq!(data, [&[14, 15][..], &[3, 4, 5], &[12, 13, 14], &[1, 2]]);
    for blocks in [
        vec![],
        vec![block(0, 0, 1); MAX_BATCH_BLOCKS + 1],
        vec![block(0, 0, 1), block(1, 0, 1)],
        vec![block(0, 0, 0)],
        vec![block(0, 0, MAX_REQUEST_LEN + 1)],
        vec![block(0, u32::MAX, 1)],
    ] {
        assert_eq!(
            ReadBatch::new(PieceIndex(0), &blocks).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }
}

#[test]
fn cache_hits_read_ahead_and_evicts_the_least_recently_used_piece() {
    let root = tempfile::tempdir().unwrap();
    let pool = Arc::new(FilePool::with_read_cache(
        4,
        ReadCacheConfig {
            max_bytes: 10,
            read_ahead: true,
        },
    ));
    let st = storage(root.path(), &pool);
    std::fs::write(root.path().join("data"), b"abcdefghijklm!").unwrap();
    let read = |piece, offset, len| {
        st.read_blocks(&batch(piece, &[(offset, len)]))
            .unwrap()
            .remove(0)
    };

    assert_eq!(pool.upload_read_cache_bytes(), 0);
    let first = read(0, 1, 2);
    assert_eq!(pool.upload_read_cache_bytes(), 5);
    let second = read(1, 0, 1);
    assert_eq!(pool.upload_read_cache_bytes(), 10);
    assert_eq!(first, b"bc"[..]);
    assert_eq!(read(0, 3, 2).as_ptr(), first.as_ptr().wrapping_add(2));
    assert_eq!(read(2, 2, 2), b"m!"[..]);
    assert_eq!(read(0, 1, 2).as_ptr(), first.as_ptr());
    assert_ne!(read(1, 0, 1).as_ptr(), second.as_ptr());
    drop(st);
    assert_eq!(pool.upload_read_cache_bytes(), 0);
}

#[test]
fn can_cache_a_requested_extent_without_read_ahead_or_disable_the_cache() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("data"), b"abcdefghijklm!").unwrap();
    for limit in [0, 3, 5] {
        let pool = Arc::new(FilePool::with_read_cache(
            4,
            ReadCacheConfig {
                max_bytes: limit,
                read_ahead: false,
            },
        ));
        let st = storage(root.path(), &pool);
        let first = st.read_blocks(&batch(0, &[(0, 2), (2, 1)])).unwrap();
        let hit = st.read_blocks(&batch(0, &[(2, 1)])).unwrap();
        assert_eq!(hit[0].as_ptr() == first[1].as_ptr(), limit != 0);
        let miss = st.read_blocks(&batch(0, &[(2, 2)])).unwrap();
        assert_ne!(miss[0].as_ptr(), first[1].as_ptr());
        assert_eq!(miss[0], b"cd"[..]);
    }
}

#[test]
fn speculative_failure_falls_back_to_the_requested_range() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("data"), b"abc").unwrap();
    let st = storage(root.path(), &Arc::new(FilePool::default()));
    let valid = batch(0, &[(0, 3)]);
    let data = st.read_blocks(&valid).unwrap();
    assert_eq!(data[0], b"abc"[..]);
    assert_eq!(
        st.read_blocks(&valid).unwrap()[0].as_ptr(),
        data[0].as_ptr()
    );
    assert_eq!(
        st.read_blocks(&batch(0, &[(2, 2)])).unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
}

#[test]
fn writes_hash_failures_and_storage_close_invalidate_only_the_target_data() {
    let root = tempfile::tempdir().unwrap();
    let other_root = tempfile::tempdir().unwrap();
    let pool = Arc::new(FilePool::default());
    let mut st = storage(root.path(), &pool);
    let other = storage(other_root.path(), &pool);
    st.write(PieceIndex(0), 0, &[Bytes::from_static(b"abcde")])
        .unwrap();
    st.write(PieceIndex(1), 0, &[Bytes::from_static(b"12345")])
        .unwrap();
    other
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"other")])
        .unwrap();
    let first = batch(0, &[(1, 2)]);
    let second = batch(1, &[(1, 2)]);
    let initial = st.read_blocks(&first).unwrap();
    let unaffected_piece = st.read_blocks(&second).unwrap();
    let unaffected_storage = other.read_blocks(&first).unwrap();
    st.write(PieceIndex(0), 2, &[Bytes::from_static(b"z")])
        .unwrap();
    let after_write = st.read_blocks(&first).unwrap();
    assert_eq!(initial[0], b"bc"[..]);
    assert_eq!(after_write[0], b"bz"[..]);
    st.invalidate_piece(PieceIndex(0));
    let after_failure = st.read_blocks(&first).unwrap();
    assert_ne!(after_failure[0].as_ptr(), after_write[0].as_ptr());
    assert_eq!(
        st.read_blocks(&second).unwrap()[0].as_ptr(),
        unaffected_piece[0].as_ptr()
    );
    st.close_files().unwrap();
    assert_eq!(pool.open_files(), 1);
    assert_ne!(
        st.read_blocks(&first).unwrap()[0].as_ptr(),
        after_failure[0].as_ptr()
    );
    assert_ne!(
        st.read_blocks(&second).unwrap()[0].as_ptr(),
        unaffected_piece[0].as_ptr()
    );
    assert_eq!(
        other.read_blocks(&first).unwrap()[0].as_ptr(),
        unaffected_storage[0].as_ptr()
    );
}

#[test]
fn reopening_an_evicted_file_reads_its_replacement() {
    let root = tempfile::tempdir().unwrap();
    let pool = Arc::new(FilePool::new(1));
    let layout = StorageLayout::new(vec![file("a", 4, false), file("b", 4, false)], 4).unwrap();
    let st = FileStorage::new(root.path(), layout, Arc::clone(&pool));
    let a = root.path().join("a");
    std::fs::write(&a, b"abcd").unwrap();
    std::fs::write(root.path().join("b"), b"efgh").unwrap();

    let request = batch(0, &[(0, 2)]);
    let old = st.read_blocks(&request).unwrap();
    assert_eq!(
        st.read_blocks(&request).unwrap()[0].as_ptr(),
        old[0].as_ptr()
    );
    assert_eq!(st.read(PieceIndex(1), 0, 4).unwrap(), b"efgh"[..]);
    assert_eq!(pool.open_files(), 1);
    std::fs::rename(&a, root.path().join("old-a")).unwrap();
    std::fs::write(a, b"1234").unwrap();

    assert_eq!(st.read_blocks(&request).unwrap()[0], b"12"[..]);
    assert_eq!(st.read(PieceIndex(0), 0, 2).unwrap(), b"12"[..]);
    assert_eq!(old[0], b"ab"[..]);
}

#[test]
fn failed_close_preserves_evicted_dirty_files_for_flush_retry() {
    let root = tempfile::tempdir().unwrap();
    let pool = Arc::new(FilePool::new(1));
    let layout = StorageLayout::new(vec![file("a", 4, false), file("b", 4, false)], 4).unwrap();
    let mut st = FileStorage::new(root.path(), layout, Arc::clone(&pool));
    let a = root.path().join("a");
    let moved = root.path().join("moved");
    st.write(PieceIndex(0), 0, &[Bytes::from_static(b"abcd")])
        .unwrap();
    std::fs::write(root.path().join("b"), b"efgh").unwrap();
    st.read_piece(PieceIndex(1)).unwrap();
    std::fs::rename(&a, &moved).unwrap();

    assert_eq!(
        st.close_files().unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    assert_eq!(pool.open_files(), 1);
    assert_eq!(st.flush().unwrap_err().kind(), io::ErrorKind::NotFound);
    std::fs::rename(&moved, &a).unwrap();
    st.flush().unwrap();
    st.close_files().unwrap();
    assert_eq!(pool.open_files(), 0);
    assert_eq!(std::fs::read(a).unwrap(), b"abcd");
}

#[test]
fn read_jobs_share_disk_queue_backpressure_and_complete_on_the_worker() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("data"), b"abcdefghijklm!").unwrap();
    let st: Arc<dyn Storage> = Arc::new(storage(root.path(), &Arc::new(FilePool::default())));
    let pool = DiskPool::with_read_queue_bytes(1, 1, 4);
    let (started, wait_started) = mpsc::channel();
    let (release, wait_release) = mpsc::channel();
    let timeout = Duration::from_secs(5);
    pool.try_submit(DiskJob::Flush {
        storage: Arc::clone(&st),
        on_done: Box::new(move |_| {
            started.send(()).unwrap();
            wait_release.recv_timeout(timeout).unwrap();
        }),
    })
    .unwrap();
    wait_started.recv_timeout(timeout).unwrap();

    let (done, wait_done) = mpsc::channel();
    let make_job = |piece, ranges| {
        let done = done.clone();
        ReadBlocksJob {
            storage: Arc::clone(&st),
            batch: batch(piece, ranges),
            on_done: Box::new(move |data| {
                let name = std::thread::current().name().unwrap().to_owned();
                done.send((name, data.unwrap())).unwrap();
            }),
        }
    };
    pool.try_submit_read_blocks(make_job(0, &[(1, 1)])).unwrap();
    let rejected = pool
        .try_submit_read_blocks(make_job(1, &[(1, 2), (3, 1)]))
        .unwrap_err();
    release.send(()).unwrap();
    let (thread, first) = wait_done.recv_timeout(timeout).unwrap();
    pool.try_submit_read_blocks(rejected.0).unwrap();
    let (_, second) = wait_done.recv_timeout(timeout).unwrap();
    assert_eq!(thread, "nt-disk-0");
    assert_eq!(first, [b"b".as_slice()]);
    assert_eq!(second, [b"gh".as_slice(), b"i"]);
}

#[test]
fn read_byte_budget_is_shared_and_released_on_dequeue() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("data"), b"abcdefghijklm!").unwrap();
    let st: Arc<dyn Storage> = Arc::new(storage(root.path(), &Arc::new(FilePool::default())));
    let pool = DiskPool::with_read_queue_bytes(1, 8, 5);
    let timeout = Duration::from_secs(5);
    let (release, gate) = mpsc::channel();
    let (working, wait_working) = mpsc::channel();
    let (finish, wait_finish) = mpsc::channel();
    pool.try_submit(DiskJob::Flush {
        storage: Arc::clone(&st),
        on_done: Box::new(move |result| {
            result.unwrap();
            gate.recv_timeout(timeout).unwrap();
        }),
    })
    .unwrap();
    pool.try_submit_read_blocks(ReadBlocksJob {
        storage: Arc::clone(&st),
        batch: batch(0, &[(0, 2), (0, 2)]),
        on_done: Box::new(move |result| {
            working.send(result.unwrap()).unwrap();
            wait_finish.recv_timeout(timeout).unwrap();
        }),
    })
    .unwrap();

    let (done, wait_done) = mpsc::channel();
    let rejected = pool
        .try_submit_read_blocks(ReadBlocksJob {
            storage: Arc::clone(&st),
            batch: batch(1, &[(0, 2)]),
            on_done: Box::new(move |result| done.send(result.unwrap()).unwrap()),
        })
        .unwrap_err();
    let (read_done, wait_read) = mpsc::channel();
    pool.try_submit(DiskJob::Read {
        storage: Arc::clone(&st),
        piece: PieceIndex(0),
        offset: 0,
        len: 1,
        on_done: Box::new(move |result| read_done.send(result.unwrap()).unwrap()),
    })
    .unwrap();
    assert!(
        pool.try_submit(DiskJob::VerifyRead {
            storage: Arc::clone(&st),
            piece: PieceIndex(0),
            offset: 0,
            len: st.layout().piece_len(PieceIndex(0)).unwrap(),
            on_done: Box::new(|_| {}),
        })
        .is_err()
    );
    assert!(
        pool.submit_blocking(DiskJob::Read {
            storage: st,
            piece: PieceIndex(0),
            offset: 0,
            len: 6,
            on_done: Box::new(|_| {}),
        })
        .is_err()
    );

    release.send(()).unwrap();
    assert_eq!(
        wait_working.recv_timeout(timeout).unwrap(),
        [b"ab".as_slice(); 2]
    );
    pool.try_submit_read_blocks(rejected.0).unwrap();
    finish.send(()).unwrap();
    assert_eq!(wait_read.recv_timeout(timeout).unwrap(), b"a"[..]);
    assert_eq!(wait_done.recv_timeout(timeout).unwrap(), [b"fg".as_slice()]);
}
