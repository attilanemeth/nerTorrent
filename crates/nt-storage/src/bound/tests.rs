use std::fs;
use std::io;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use nt_core::{BlockRef, PieceIndex};
use nt_metainfo::builder::{BuildOptions, BuildPlan, InputFile, TorrentFormat};

use super::{BoundFilePool, BoundFileStorage, SaveDirectory};
use crate::create::{BuildInput, CancellationToken, build_torrent};
use crate::read_batch::{ReadBatch, ReadCacheConfig};
use crate::{FilePool, FileStat, LayoutFile, Storage, StorageLayout};

fn file(path: &str, length: u64) -> LayoutFile {
    LayoutFile {
        path: path.into(),
        length,
        pad: false,
    }
}

fn layout(files: Vec<LayoutFile>) -> StorageLayout {
    StorageLayout::new(files, 16).unwrap()
}

/// A sparse single-file payload of `pieces` pieces behind the default upload cache.
fn upload_storage(piece_len: u32, pieces: u32) -> (tempfile::TempDir, BoundFileStorage) {
    let temp = tempfile::tempdir().unwrap();
    // A sparse file keeps the test small while exercising real positioned reads.
    let len = u64::from(piece_len) * u64::from(pieces);
    fs::File::create(temp.path().join("payload"))
        .unwrap()
        .set_len(len)
        .unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    let prepared = StorageLayout::new(vec![file("payload", len)], piece_len)
        .unwrap()
        .output_path_keys_in(&root)
        .unwrap();
    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));
    (temp, storage)
}

fn upload_block(storage: &BoundFileStorage, piece: u32, offset: u32, len: u32) -> Bytes {
    let piece = PieceIndex(piece);
    let batch = ReadBatch::new(piece, &[BlockRef { piece, offset, len }]).unwrap();
    storage.read_blocks(&batch).unwrap().remove(0)
}

#[test]
fn seed_only_storage_never_creates_allocates_writes_or_relocates() {
    let temp = tempfile::tempdir().unwrap();
    fs::write(temp.path().join("payload"), b"data").unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    let files = layout(vec![file("payload", 4), file("empty", 0)]);
    let prepared = files.clone().output_path_keys_in(&root).unwrap();
    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()))
        .with_preallocation(super::Preallocation::Full)
        .with_read_only(true);
    assert_eq!(storage.read(PieceIndex(0), 0, 4).unwrap(), b"data"[..]);
    assert!(storage.prepare_files().is_err());
    assert!(!temp.path().join("empty").exists());
    assert!(
        storage
            .write(PieceIndex(0), 0, &[Bytes::from_static(b"oops")])
            .is_err()
    );
    let fresh = storage.reopen_for_recheck().unwrap();
    assert!(fresh.is_read_only());
    assert!(
        fresh
            .write(PieceIndex(0), 0, &[Bytes::from_static(b"oops")])
            .is_err()
    );
    let destination = tempfile::tempdir().unwrap();
    let new_root = SaveDirectory::open(destination.path()).unwrap();
    let target = files.output_path_keys_in(&new_root).unwrap();
    assert!(storage.relocate(&new_root, &target).is_err());
    assert_eq!(fs::read(temp.path().join("payload")).unwrap(), b"data");
    assert_eq!(fs::read_dir(destination.path()).unwrap().count(), 0);
}

#[test]
fn random_upload_blocks_bound_disk_read_amplification() {
    use std::sync::atomic::Ordering;

    const PIECE_LEN: u32 = 8 * 1024 * 1024;
    const BLOCK_LEN: u32 = nt_core::BLOCK_SIZE;
    const PIECES: u32 = 12;
    let (_temp, storage) = upload_storage(PIECE_LEN, PIECES);
    let read = |piece, offset, len| upload_block(&storage, piece, offset, len);

    let mut served = 0;
    for n in 0..PIECES {
        let piece = (n * 5 + 3) % PIECES;
        let offset = ((n * 251 + 73) % (PIECE_LEN / BLOCK_LEN)) * BLOCK_LEN;
        let block = read(piece, offset, BLOCK_LEN);
        assert_eq!(block.len(), BLOCK_LEN as usize);
        served += block.len() as u64;
    }
    let disk_read = storage.read_bytes.load(Ordering::Relaxed);
    assert!(
        disk_read <= served * 16,
        "read {disk_read} bytes to serve {served}"
    );

    // A request at a nonzero window offset is cached and served as a zero-copy slice.
    let offset = PIECE_LEN - 256 * 1024;
    let first = read(0, offset, BLOCK_LEN);
    let before_hit = storage.read_bytes.load(Ordering::Relaxed);
    let next = read(0, offset + BLOCK_LEN, BLOCK_LEN);
    assert_eq!(storage.read_bytes.load(Ordering::Relaxed), before_hit);
    assert_eq!(
        next.as_ptr(),
        first.as_ptr().wrapping_add(BLOCK_LEN as usize)
    );

    let before_tiny = storage.read_bytes.load(Ordering::Relaxed);
    assert_eq!(read(1, PIECE_LEN - 1, 1).len(), 1);
    assert!(storage.read_bytes.load(Ordering::Relaxed) - before_tiny <= 16);
}

#[test]
fn streamed_and_shared_pieces_grow_to_large_reads() {
    use std::sync::atomic::Ordering;

    const PIECE_LEN: u32 = 4 * 1024 * 1024;
    const BLOCK_LEN: u32 = nt_core::BLOCK_SIZE;
    const BLOCKS: u32 = PIECE_LEN / BLOCK_LEN;
    let (_temp, storage) = upload_storage(PIECE_LEN, 2);
    let counters = || {
        (
            storage.read_calls.swap(0, Ordering::Relaxed),
            storage.read_bytes.swap(0, Ordering::Relaxed),
        )
    };

    // One peer streams a piece block by block: each byte is read once, in a few
    // large reads (256 KiB, 768 KiB, then up to a quarter of the 8 MiB cache).
    for block in 0..BLOCKS {
        upload_block(&storage, 0, block * BLOCK_LEN, BLOCK_LEN);
    }
    assert_eq!(counters(), (4, u64::from(PIECE_LEN)));

    // Eight peers request the same piece from eight offsets, interleaved: one cold
    // window per peer, then large shared windows once they have used those.
    let peers = 8;
    for step in 0..BLOCKS / peers {
        for peer in 0..peers {
            let block = peer * (BLOCKS / peers) + step;
            upload_block(&storage, 1, block * BLOCK_LEN, BLOCK_LEN);
        }
    }
    let (calls, bytes) = counters();
    assert!(calls <= u64::from(peers) + 2, "{calls} reads");
    assert!(bytes <= u64::from(PIECE_LEN) / 2 * 3, "read {bytes} bytes");
}

#[test]
fn adversarial_upload_patterns_keep_read_amplification_bounded() {
    use std::sync::atomic::Ordering;

    const PIECE_LEN: u32 = 4 * 1024 * 1024;
    const BLOCK_LEN: u32 = nt_core::BLOCK_SIZE;
    const BLOCKS: u32 = PIECE_LEN / BLOCK_LEN;
    const PIECES: u32 = 4;
    let (_temp, storage) = upload_storage(PIECE_LEN, PIECES);
    let mut state = 0x9e37_79b9_u32;
    let mut next = |bound: u32| {
        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        (state >> 8) % bound
    };
    let mut served = 0u64;
    for _ in 0..2000 {
        // Short sequential runs to earn credit, then jumps to spend it elsewhere.
        let piece = next(PIECES);
        let mut block = next(BLOCKS);
        for _ in 0..=next(12) {
            served += upload_block(&storage, piece, block * BLOCK_LEN, BLOCK_LEN).len() as u64;
            block = (block + 1) % BLOCKS;
        }
    }
    let read = storage.read_bytes.load(Ordering::Relaxed);
    assert!(read <= served * 20, "read {read} bytes to serve {served}");
}

#[test]
fn empty_file_creation_and_length_verification_respect_the_skip_mask() {
    let temp = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    let prepared = layout(vec![file("nested/skipped", 0), file("wanted", 0)])
        .output_path_keys_in(&root)
        .unwrap();
    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));
    let skipped = [true, false];

    storage.create_empty_files_except(&skipped).unwrap();
    assert!(!temp.path().join("nested").exists());
    assert_eq!(fs::metadata(temp.path().join("wanted")).unwrap().len(), 0);
    storage.verify_file_lengths_except(&skipped).unwrap();
    assert_eq!(
        storage.verify_file_lengths().unwrap_err().kind(),
        io::ErrorKind::NotFound
    );

    storage.create_empty_file(0).unwrap();
    assert_eq!(
        fs::metadata(temp.path().join("nested/skipped"))
            .unwrap()
            .len(),
        0
    );
    storage.verify_file_lengths().unwrap();
}

#[test]
fn empty_file_creation_never_truncates_or_accepts_other_files() {
    let temp = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    let prepared = layout(vec![file("empty", 0), file("data", 4)])
        .output_path_keys_in(&root)
        .unwrap();
    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));
    fs::write(temp.path().join("empty"), b"xy").unwrap();

    assert!(storage.create_empty_file(0).is_err());
    assert_eq!(fs::read(temp.path().join("empty")).unwrap(), b"xy");
    assert_eq!(
        storage.create_empty_file(1).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(
        storage.create_empty_file(9).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert!(!temp.path().join("data").exists());
}

#[test]
fn torrent_symlinks_have_no_storage_output() {
    let payload = InputFile::new(vec!["a-payload".into()], 3);
    let link = InputFile {
        symlink_target: Some(payload.path.clone()),
        ..InputFile::new(vec!["b-link".into()], 0)
    };
    let other = InputFile::new(vec!["c-payload".into()], 1);
    let empty = InputFile::new(vec!["empty".into()], 0);
    let options = BuildOptions {
        format: TorrentFormat::V1,
        ..BuildOptions::default()
    };
    let plan = BuildPlan::multi(
        "root".into(),
        vec![payload, link, other, empty],
        options.clone(),
    )
    .unwrap();
    let mut assembler = plan.assembler();
    let piece = PieceIndex(0);
    assembler
        .set_v1_piece(piece, nt_hash::sha1(b"data"))
        .unwrap();
    let metainfo = assembler.finish().unwrap().metainfo;
    let layout = StorageLayout::new(
        metainfo
            .files
            .iter()
            .map(|entry| {
                let mut path = Path::new(&metainfo.name).to_path_buf();
                path.extend(&entry.path);
                LayoutFile::from_metainfo(path, entry, entry.pad)
            })
            .collect(),
        metainfo.piece_length,
    )
    .unwrap();

    let temp = tempfile::tempdir().unwrap();
    assert_eq!(layout.output_path_keys(temp.path()).unwrap().len(), 3);
    assert_eq!(
        layout
            .slices(piece, 0, 4)
            .unwrap()
            .map(|slice| slice.file)
            .collect::<Vec<_>>(),
        [0, 2]
    );
    let root = SaveDirectory::open(temp.path()).unwrap();
    let prepared = layout.clone().output_path_keys_in(&root).unwrap();
    assert_eq!(prepared.keys().count(), 3);
    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));
    storage.create_empty_files().unwrap();
    storage
        .write(piece, 0, &[Bytes::from_static(b"data")])
        .unwrap();
    storage.flush().unwrap();
    storage.verify_file_lengths().unwrap();
    assert_eq!(storage.read_piece(piece).unwrap().as_ref(), b"data");
    let output = temp.path().join("root");
    let link_path = output.join("b-link");
    assert_eq!(fs::read(output.join("a-payload")).unwrap(), b"dat");
    assert_eq!(fs::read(output.join("c-payload")).unwrap(), b"a");
    assert_eq!(fs::metadata(output.join("empty")).unwrap().len(), 0);
    assert_eq!(
        fs::symlink_metadata(&link_path).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );

    let rebuilt = build_torrent(
        BuildInput::Path(output),
        crate::create::BuildOptions {
            metainfo: options,
            ..Default::default()
        },
        &CancellationToken::default(),
        |_| {},
    )
    .unwrap();
    assert_eq!(
        rebuilt
            .torrent
            .metainfo
            .files
            .iter()
            .map(|entry| entry.path[0].as_str())
            .collect::<Vec<_>>(),
        ["a-payload", "c-payload", "empty"]
    );

    fs::create_dir(&link_path).unwrap();
    assert_eq!(layout.output_path_keys_in(&root).unwrap().keys().count(), 3);
    assert_eq!(storage.file_stat(1).unwrap(), None);
    storage.create_empty_files().unwrap();
    storage.verify_file_lengths().unwrap();
}

#[test]
fn file_stats_report_metadata_without_creating_or_caching_files() {
    let temp = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    let payload = temp.path().join("payload");
    fs::write(&payload, b"data").unwrap();
    let metadata = fs::metadata(&payload).unwrap();
    let stat = Some(FileStat {
        len: metadata.len(),
        modified: metadata.modified().ok(),
    });
    let prepared = layout(vec![
        file("payload", 8),
        file("absent", 4),
        file("missing/child/payload", 4),
        LayoutFile {
            pad: true,
            ..file("payload", 4)
        },
    ])
    .output_path_keys_in(&root)
    .unwrap();
    let pool = Arc::new(BoundFilePool::default());
    let storage = BoundFileStorage::new(prepared, Arc::clone(&pool));

    assert_eq!(storage.file_stat(0).unwrap(), stat);
    assert_eq!(root.stat(Path::new("./payload")).unwrap(), stat);
    for (index, path) in [(1, "absent"), (2, "missing/child/payload")] {
        assert_eq!(storage.file_stat(index).unwrap(), None);
        assert_eq!(root.stat(Path::new(path)).unwrap(), None);
    }
    assert_eq!(storage.file_stat(3).unwrap(), None);
    assert_eq!(
        storage.file_stat(4).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(pool.open_files(), 0);
    assert!(!temp.path().join("absent").exists());
    assert!(!temp.path().join("missing").exists());
}

#[test]
fn save_directory_stat_rejects_invalid_paths() {
    let temp = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    for path in [
        temp.path(),
        Path::new(""),
        Path::new("."),
        Path::new("../payload"),
        Path::new("missing/../payload"),
    ] {
        assert_eq!(
            root.stat(path).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }
    #[cfg(windows)]
    for path in [Path::new(r"\payload"), Path::new("C:payload")] {
        assert_eq!(
            root.stat(path).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }
}

#[cfg(unix)]
#[test]
fn file_stats_refuse_symlinks_at_the_file_and_parent() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let path = temp.path();
    fs::create_dir(path.join("nested")).unwrap();
    fs::write(path.join("payload"), b"data").unwrap();
    fs::write(path.join("nested/payload"), b"data").unwrap();
    let root = SaveDirectory::open(path).unwrap();
    let prepared = layout(vec![file("payload", 4), file("nested/payload", 4)])
        .output_path_keys_in(&root)
        .unwrap();
    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));

    // These links point to the reserved objects, so an identity check alone
    // would accept them if an open followed a link.
    fs::rename(path.join("payload"), path.join("moved-file")).unwrap();
    symlink("moved-file", path.join("payload")).unwrap();
    fs::rename(path.join("nested"), path.join("moved-dir")).unwrap();
    symlink("moved-dir", path.join("nested")).unwrap();

    for (index, rel_path) in [(0, "payload"), (1, "nested/payload")] {
        assert!(storage.file_stat(index).is_err());
        assert!(root.stat(Path::new(rel_path)).is_err());
    }
}

#[test]
fn file_stats_follow_the_bound_root_after_a_swap() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("save");
    let root = SaveDirectory::open(&path).unwrap();
    let rel_path = Path::new("nested/payload");
    fs::create_dir(path.join("nested")).unwrap();
    fs::write(path.join(rel_path), b"data").unwrap();
    let metadata = fs::metadata(path.join(rel_path)).unwrap();
    let stat = Some(FileStat {
        len: metadata.len(),
        modified: metadata.modified().ok(),
    });
    let prepared = layout(vec![file("nested/payload", 4)])
        .output_path_keys_in(&root)
        .unwrap();
    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));

    fs::rename(&path, temp.path().join("moved")).unwrap();
    fs::create_dir_all(path.join("nested")).unwrap();
    fs::write(path.join(rel_path), b"replacement").unwrap();

    assert_eq!(storage.file_stat(0).unwrap(), stat);
    assert_eq!(root.stat(rel_path).unwrap(), stat);
}

#[test]
fn reservation_and_storage_follow_the_bound_directory() {
    let temp = tempfile::tempdir().unwrap();
    let parent = temp.path().join("parent");
    let moved = temp.path().join("moved");
    let path = parent.join("save");
    let root = SaveDirectory::open(&path).unwrap();
    let prepared = layout(vec![file("payload", 4)])
        .output_path_keys_in(&root)
        .unwrap();
    let key = prepared.keys().next().unwrap().clone();

    // NTFS refuses to rename a directory while a descendant is open; move the bound
    // directory itself there (opened with delete sharing), which keeps the test's point.
    #[cfg(unix)]
    fs::rename(&parent, &moved).unwrap();
    #[cfg(windows)]
    {
        fs::create_dir(&moved).unwrap();
        fs::rename(&path, moved.join("save")).unwrap();
    }
    let other = SaveDirectory::open(&path).unwrap();
    let other = layout(vec![file("payload", 4)])
        .output_path_keys_in(&other)
        .unwrap();
    assert!(!key.conflicts_with(other.keys().next().unwrap()));

    let original = SaveDirectory::open(moved.join("save")).unwrap();
    let original = layout(vec![file("payload", 4)])
        .output_path_keys_in(&original)
        .unwrap();
    assert!(key.conflicts_with(original.keys().next().unwrap()));

    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
        .unwrap();
    storage.flush().unwrap();
    assert_eq!(fs::read(moved.join("save/payload")).unwrap(), b"data");
    assert!(!path.join("payload").exists());
}

#[test]
fn existing_hard_link_is_readable_but_cannot_be_extended_or_written() {
    let temp = tempfile::tempdir().unwrap();
    let saved = temp.path().join("save");
    let root = SaveDirectory::open(&saved).unwrap();
    let original = temp.path().join("original");
    fs::write(&original, b"keep").unwrap();
    fs::hard_link(&original, saved.join("payload")).unwrap();

    for length in [4, 8] {
        let prepared = layout(vec![file("payload", length)])
            .output_path_keys_in(&root)
            .unwrap();
        let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));
        assert_eq!(storage.read(PieceIndex(0), 0, 4).unwrap().as_ref(), b"keep");
        let error = storage
            .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(fs::read(&original).unwrap(), b"keep");
    }
}

#[test]
fn cached_writer_checks_link_count_again_on_each_write() {
    let temp = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(temp.path().join("save")).unwrap();
    let prepared = layout(vec![file("payload", 4)])
        .output_path_keys_in(&root)
        .unwrap();
    let pool = Arc::new(BoundFilePool::default());
    let storage = BoundFileStorage::new(prepared, Arc::clone(&pool));
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"keep")])
        .unwrap();
    assert_eq!(pool.open_files(), 1);
    let alias = temp.path().join("other");
    fs::hard_link(temp.path().join("save/payload"), &alias).unwrap();
    let error = storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(fs::read(alias).unwrap(), b"keep");
    storage.flush().unwrap();
}

#[test]
fn bound_handle_budget_is_shared_and_released_on_drop() {
    let temp = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    let pool = Arc::new(BoundFilePool::new(1, Arc::new(FilePool::default())));
    let make = |path| {
        let prepared = layout(vec![file(path, 4)])
            .output_path_keys_in(&root)
            .unwrap();
        BoundFileStorage::new(prepared, Arc::clone(&pool))
    };
    let first = make("first");
    let second = make("second");
    for storage in [&first, &second] {
        storage
            .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
            .unwrap();
        storage.flush().unwrap();
        assert_eq!(pool.open_files(), 1);
    }
    drop(first);
    // Second reclaimed the clean slot after first flushed it.
    assert_eq!(pool.open_files(), 1);
    second.read_piece(PieceIndex(0)).unwrap();
    drop(second);
    assert_eq!(pool.open_files(), 0);
}

fn assert_aliases_conflict(path: &Path, first: &str, second: &str) {
    let root = SaveDirectory::open(path).unwrap();
    let first_layout = layout(vec![file(first, 4)])
        .output_path_keys_in(&root)
        .unwrap();
    let second_layout = layout(vec![file(second, 4)])
        .output_path_keys_in(&root)
        .unwrap();
    let first_key = first_layout.keys().next().unwrap();
    let second_key = second_layout.keys().next().unwrap();
    assert_ne!(first_key, second_key);
    assert_eq!(first_key.file_identity(), second_key.file_identity());
    assert!(first_key.conflicts_with(second_key));
    let error = layout(vec![file(first, 4), file(second, 4)])
        .output_path_keys_in(&root)
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
}

#[cfg(windows)]
#[test]
fn ntfs_short_name_matches_the_reserved_file_identity() {
    use std::os::windows::process::CommandExt as _;
    use std::process::Command;

    let temp = tempfile::tempdir().unwrap();
    let long = "Payload Long Name.bin";
    let root = SaveDirectory::open(temp.path()).unwrap();
    let prepared = layout(vec![file(long, 4)])
        .output_path_keys_in(&root)
        .unwrap();
    let reserved = prepared.keys().next().unwrap().clone();
    assert_eq!(reserved.file_identity(), None);
    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
        .unwrap();

    // FOR's %~s modifier asks Windows for the assigned short name. The command
    // contains only the fixed ASCII fixture name, and uses its directory as cwd.
    let output = Command::new("cmd.exe")
        .current_dir(temp.path())
        .args(["/D", "/E:ON", "/C"])
        .raw_arg(r#"for %I in ("Payload Long Name.bin") do @echo %~snxI"#)
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output);
    let short = std::str::from_utf8(&output.stdout).unwrap().trim();
    assert!(!short.is_empty());
    if short.eq_ignore_ascii_case(long) {
        eprintln!("Skipping NTFS 8.3 alias assertions: test volume assigned no short name");
        return;
    }

    assert_aliases_conflict(temp.path(), long, short);
    let alias = layout(vec![file(short, 4)])
        .output_path_keys_in(&root)
        .unwrap();
    assert!(reserved.conflicts_with(alias.keys().next().unwrap()));
    storage.flush().unwrap();
}

#[test]
fn distinct_spellings_of_one_file_conflict_within_and_across_layouts() {
    let temp = tempfile::tempdir().unwrap();
    fs::write(temp.path().join("first"), b"data").unwrap();
    fs::hard_link(temp.path().join("first"), temp.path().join("second")).unwrap();
    assert_aliases_conflict(temp.path(), "first", "second");
}

#[test]
fn payload_identity_is_checked_again_after_preparation() {
    let temp = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    fs::write(temp.path().join("payload"), b"data").unwrap();
    let prepared = layout(vec![file("payload", 4)])
        .output_path_keys_in(&root)
        .unwrap();
    let path = temp.path().join("payload");
    fs::rename(&path, temp.path().join("moved")).unwrap();
    fs::write(&path, b"keep").unwrap();

    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));
    assert_eq!(
        storage.file_stat(0).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(
        storage.verify_file_lengths().unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(
        storage
            .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(fs::read(&path).unwrap(), b"keep");
}

#[test]
fn flush_retries_the_reserved_file_after_a_path_replacement() {
    // Check deferred, incremental, and inline sync when no cache slot is available.
    for (capacity, threshold) in [(1, 0), (1, 1), (0, 0)] {
        let temp = tempfile::tempdir().unwrap();
        let root = SaveDirectory::open(temp.path()).unwrap();
        let prepared = layout(vec![file("payload", 4)])
            .output_path_keys_in(&root)
            .unwrap();
        let pool = Arc::new(BoundFilePool::new(capacity, Arc::new(FilePool::default())));
        let storage = BoundFileStorage::new(prepared, pool).with_sync_threshold(threshold);
        storage
            .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
            .unwrap();
        let path = temp.path().join("payload");
        let moved = temp.path().join("moved");
        fs::rename(&path, &moved).unwrap();
        fs::write(&path, b"keep").unwrap();
        assert_eq!(
            storage.flush().unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );

        fs::remove_file(&path).unwrap();
        fs::rename(&moved, &path).unwrap();
        storage.flush().unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"data");
    }
}

#[test]
fn reading_a_missing_payload_after_padding_returns_not_found() {
    const PIECE_LEN: u32 = 16 * 1024 * 1024;
    const PAD_LEN: u32 = 16;
    let temp = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    let prepared = StorageLayout::new(
        vec![
            LayoutFile {
                pad: true,
                ..file("pad/virtual", u64::from(PAD_LEN))
            },
            file("missing", u64::from(PIECE_LEN - PAD_LEN)),
        ],
        PIECE_LEN,
    )
    .unwrap()
    .output_path_keys_in(&root)
    .unwrap();
    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));
    let piece = PieceIndex(0);

    assert_eq!(storage.read(piece, 0, PAD_LEN).unwrap().as_ref(), &[0; 16]);
    assert_eq!(
        storage.read_piece(piece).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
}

#[test]
fn writes_across_payload_boundaries_and_virtual_padding() {
    let temp = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    let prepared = layout(vec![
        file("sub/first", 3),
        LayoutFile {
            pad: true,
            ..file("pad/virtual", 2)
        },
        file("second", 5),
        file("empty", 0),
    ])
    .output_path_keys_in(&root)
    .unwrap();
    assert_eq!(prepared.keys().count(), 3);
    let storage =
        BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default())).with_sync_threshold(4);
    assert_eq!(storage.write_counts(), (0, 0));
    storage.create_empty_files().unwrap();
    storage
        .write(
            PieceIndex(0),
            0,
            &[
                Bytes::from_static(b"ab"),
                Bytes::new(),
                Bytes::from_static(b"c..d"),
                Bytes::from_static(b"efgh"),
            ],
        )
        .unwrap();
    storage.flush().unwrap();
    storage.verify_file_lengths().unwrap();
    let (calls, bytes) = storage.write_counts();
    assert_eq!(bytes, 8);
    // Unix targets without pwritev can need a separate write per fragment.
    if cfg!(any(
        windows,
        target_os = "linux",
        all(target_os = "macos", target_arch = "aarch64")
    )) {
        assert_eq!(calls, 2);
    } else {
        assert!(calls >= 2);
    }
    assert_eq!(
        storage.read_piece(PieceIndex(0)).unwrap().as_ref(),
        b"abc\0\0defgh"
    );
    assert!(!temp.path().join("pad").exists());
}

#[test]
fn writes_invalidate_bound_upload_cache() {
    let temp = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    let prepared = layout(vec![file("payload", 4)])
        .output_path_keys_in(&root)
        .unwrap();
    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));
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
    storage
        .write(piece, 0, &[Bytes::from_static(b"keep")])
        .unwrap();
    let before = storage.read_blocks(&batch).unwrap();
    storage
        .write(piece, 0, &[Bytes::from_static(b"data")])
        .unwrap();
    let after = storage.read_blocks(&batch).unwrap();
    assert_eq!(before[0].as_ref(), b"keep");
    assert_eq!(after[0].as_ref(), b"data");
    storage.flush().unwrap();
}

#[test]
fn preparation_is_read_only_on_success_and_late_rejection() {
    let temp = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    let prepared = layout(vec![file("nested/first", 4), file("empty", 0)])
        .output_path_keys_in(&root)
        .unwrap();
    assert!(prepared.keys().all(|key| key.file_identity().is_none()));
    assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 0);

    fs::write(temp.path().join("original"), b"keep").unwrap();
    fs::hard_link(temp.path().join("original"), temp.path().join("alias")).unwrap();
    let error = layout(vec![
        file("rejected/subdir/missing", 4),
        file("original", 4),
        file("alias", 4),
    ])
    .output_path_keys_in(&root)
    .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert!(!temp.path().join("rejected").exists());

    let reservation = prepared.keys().next().unwrap().clone();
    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));
    assert_eq!(
        storage.read_piece(PieceIndex(0)).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
        .unwrap();
    assert!(reservation.file_identity().is_some());
    assert_eq!(fs::read(temp.path().join("nested/first")).unwrap(), b"data");
    let alias_path = temp.path().join("later-alias");
    fs::hard_link(temp.path().join("nested/first"), &alias_path).unwrap();
    let alias = layout(vec![file("later-alias", 4)])
        .output_path_keys_in(&root)
        .unwrap();
    assert!(reservation.conflicts_with(alias.keys().next().unwrap()));
    fs::remove_file(alias_path).unwrap();
    assert!(!temp.path().join("empty").exists());
    storage.create_empty_files().unwrap();
    assert!(fs::read(temp.path().join("empty")).unwrap().is_empty());
    storage.flush().unwrap();
}

#[test]
fn first_open_of_an_absent_reservation_refuses_an_appearing_file() {
    let temp = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    let prepared = layout(vec![file("payload", 4)])
        .output_path_keys_in(&root)
        .unwrap();
    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));
    let path = temp.path().join("payload");
    fs::write(&path, b"keep").unwrap();

    assert_eq!(
        storage.read_piece(PieceIndex(0)).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    let data = [Bytes::from_static(b"data")];
    assert_eq!(
        storage.write(PieceIndex(0), 0, &data).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(fs::read(&path).unwrap(), b"keep");

    fs::remove_file(&path).unwrap();
    storage.write(PieceIndex(0), 0, &data).unwrap();
    storage.flush().unwrap();
}

#[test]
fn upload_cache_rechecks_identity_after_handle_eviction() {
    for (capacity, read_ahead) in [(0, true), (1, true), (1, false)] {
        let temp = tempfile::tempdir().unwrap();
        let root = SaveDirectory::open(temp.path()).unwrap();
        let first = temp.path().join("first");
        fs::write(&first, [1; 16]).unwrap();
        fs::write(temp.path().join("second"), [2; 16]).unwrap();
        let prepared = layout(vec![file("first", 16), file("second", 16)])
            .output_path_keys_in(&root)
            .unwrap();
        let uploads = FilePool::with_read_cache(
            capacity,
            ReadCacheConfig {
                read_ahead,
                ..ReadCacheConfig::default()
            },
        );
        let pool = Arc::new(BoundFilePool::new(capacity, Arc::new(uploads)));
        let storage = BoundFileStorage::new(prepared, pool);
        let batch = ReadBatch::new(
            PieceIndex(0),
            &[BlockRef {
                piece: PieceIndex(0),
                offset: 0,
                len: 4,
            }],
        )
        .unwrap();
        let before = storage.read_blocks(&batch).unwrap();
        let again = storage.read_blocks(&batch).unwrap();
        assert_eq!(before[0].as_ptr() == again[0].as_ptr(), capacity == 1);
        assert_eq!(
            storage.read_piece(PieceIndex(1)).unwrap().as_ref(),
            &[2; 16]
        );

        fs::rename(&first, temp.path().join("old-first")).unwrap();
        fs::write(&first, [3; 16]).unwrap();
        assert_eq!(
            storage.read_blocks(&batch).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }
}

#[cfg(unix)]
#[test]
fn confined_storage_refuses_new_payload_after_the_bound_root_is_moved_outside() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let allowed = base.join("allowed");
    let path = allowed.join("missing").join("save");
    let root = SaveDirectory::open_within(&path, Some(&allowed), true).unwrap();
    let prepared = layout(vec![file("nested/payload", 4)])
        .output_path_keys_in(&root)
        .unwrap();
    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));

    let outside = base.join("outside");
    fs::rename(&path, &outside).unwrap();
    symlink(&outside, &path).unwrap();
    let error = storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    assert!(!outside.join("nested").exists());
}

/// Real users keep download folders behind links (`/tmp`, `/var`, a `~/Downloads` on another
/// drive). Links at or above the save root keep working; only links below it are refused.
#[cfg(unix)]
#[test]
fn a_save_root_behind_a_symlink_keeps_working_locally_and_when_confined() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let real = base.join("real");
    fs::create_dir_all(real.join("downloads")).unwrap();
    let via_link = base.join("link");
    symlink(&real, &via_link).unwrap();

    // Local (no recorded root): ancestors that are links, with and without a missing suffix.
    for save in [
        via_link.join("downloads"),
        via_link.join("new").join("deep"),
    ] {
        let root = SaveDirectory::open(&save).unwrap();
        let prepared = layout(vec![file("t/payload", 4)])
            .output_path_keys_in(&root)
            .unwrap();
        let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));
        storage
            .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
            .unwrap();
        assert_eq!(
            fs::read(
                real.join(save.strip_prefix(&via_link).unwrap())
                    .join("t/payload")
            )
            .unwrap(),
            b"data"
        );
    }

    // Confined: the host records canonical paths, so links at or above the allowed root are
    // already resolved in them.
    let allowed = via_link.join("downloads").canonicalize().unwrap();
    assert_eq!(allowed, real.join("downloads"));
    let save = allowed.join("sub").join("save");
    let root = SaveDirectory::open_within(&save, Some(&allowed), true).unwrap();
    let prepared = layout(vec![file("t/payload", 4)])
        .output_path_keys_in(&root)
        .unwrap();
    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
        .unwrap();
    assert_eq!(fs::read(save.join("t/payload")).unwrap(), b"data");
}

/// A save root that is itself a link: the final component was refused before this change too
/// (`open` does not follow it), and a link below the allowed root is refused when confined.
#[cfg(unix)]
#[test]
fn a_symlink_as_the_final_save_component_is_refused() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    fs::create_dir_all(base.join("real")).unwrap();
    symlink(base.join("real"), base.join("link")).unwrap();
    assert!(SaveDirectory::open(base.join("link")).is_err());
    assert!(SaveDirectory::open_within(&base.join("link"), Some(&base), true).is_err());
}

/// Torrents saved to one directory share its descriptor (10 000 torrents used to hold
/// 10 000 descriptors for one download folder). Sharing needs the same directory reached
/// through the same path, and every bind still opens and checks the path itself.
#[cfg(unix)]
#[test]
fn binds_of_one_directory_share_a_descriptor_only_through_the_same_path() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let save = base.join("downloads");
    let first = SaveDirectory::open(&save).unwrap();
    let second = SaveDirectory::open(&save).unwrap();
    assert!(Arc::ptr_eq(&first.handle, &second.handle));
    let confined = SaveDirectory::open_within(&save, Some(&base), true).unwrap();
    let confined_again = SaveDirectory::open_within(&save, Some(&base), false).unwrap();
    assert!(Arc::ptr_eq(&confined.handle, &confined_again.handle));
    assert!(confined.same_directory(&first));

    // Another spelling of the same directory gets its own descriptor.
    symlink(&base, base.join("alias")).unwrap();
    let alias = SaveDirectory::open(base.join("alias").join("downloads")).unwrap();
    assert!(alias.same_directory(&first));
    assert!(!Arc::ptr_eq(&alias.handle, &first.handle));

    // A directory replaced under the same path is a new directory: the old binds keep the
    // old one, a new bind gets the new one.
    fs::rename(&save, base.join("old")).unwrap();
    fs::create_dir(&save).unwrap();
    let fresh = SaveDirectory::open(&save).unwrap();
    assert!(!fresh.same_directory(&first));
    assert!(!Arc::ptr_eq(&fresh.handle, &first.handle));
    for (root, expected) in [(&first, base.join("old")), (&fresh, save.clone())] {
        let prepared = layout(vec![file("payload", 4)])
            .output_path_keys_in(root)
            .unwrap();
        let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));
        storage
            .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
            .unwrap();
        storage.flush().unwrap();
        assert_eq!(fs::read(expected.join("payload")).unwrap(), b"data");
    }
}

/// Two torrents confined under one moved-and-linked root: the shared descriptor does not
/// weaken the per-open check, both refuse to write outside.
#[cfg(unix)]
#[test]
fn a_shared_confined_root_moved_outside_refuses_every_torrent() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let allowed = base.join("allowed");
    let path = allowed.join("save");
    let storages: Vec<BoundFileStorage> = ["a/payload", "b/payload"]
        .into_iter()
        .map(|name| {
            let root = SaveDirectory::open_within(&path, Some(&allowed), true).unwrap();
            let prepared = layout(vec![file(name, 4)])
                .output_path_keys_in(&root)
                .unwrap();
            BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()))
        })
        .collect();
    let outside = base.join("outside");
    fs::rename(&path, &outside).unwrap();
    symlink(&outside, &path).unwrap();
    for storage in &storages {
        let error = storage
            .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    }
    assert!(!outside.join("a").exists() && !outside.join("b").exists());
}

/// A read-only bind mount placed over a path that already has a live shared handle: a new
/// bind through the path must use the read-only mount, not borrow the writable handle.
/// Needs root (mount); run in a privileged Linux container with `--ignored`.
#[cfg(target_os = "linux")]
#[test]
#[ignore = "needs root to bind mount"]
fn a_read_only_bind_mount_over_the_path_does_not_borrow_the_writable_handle() {
    use std::process::Command;

    let run = |args: &[&str]| {
        let status = Command::new(args[0]).args(&args[1..]).status().unwrap();
        assert!(status.success(), "{args:?}");
    };
    let temp = tempfile::tempdir().unwrap();
    let save = temp.path().canonicalize().unwrap().join("data");
    fs::create_dir(&save).unwrap();
    let path = save.to_str().unwrap();
    let write = |root: &SaveDirectory, name: &str| {
        let prepared = layout(vec![file(name, 4)])
            .output_path_keys_in(root)
            .unwrap();
        BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default())).write(
            PieceIndex(0),
            0,
            &[Bytes::from_static(b"data")],
        )
    };
    let writable = SaveDirectory::open(&save).unwrap();
    run(&["mount", "--bind", path, path]);
    run(&["mount", "-o", "remount,bind,ro", path]);
    let verified = writable.verify_root(&save, None);
    let read_only = SaveDirectory::open(&save);
    let result = match &read_only {
        Ok(root) => Ok((
            root.same_directory(&writable),
            Arc::ptr_eq(&root.handle, &writable.handle),
            write(root, "b"),
        )),
        Err(error) => Err(error.to_string()),
    };
    // The read-only bind holds a descriptor on the mount: close it so it can go.
    drop(read_only);
    run(&["umount", path]);
    assert!(
        verified.is_err(),
        "the path now identifies a different mount"
    );
    let (same, shared, written) = result.unwrap();
    assert!(same, "the bind mount shows the same directory");
    assert!(
        !shared,
        "a read-only mount must not borrow the writable handle"
    );
    let error = written.unwrap_err();
    assert_eq!(error.raw_os_error(), Some(30), "EROFS expected: {error}");
    write(&writable, "a").unwrap();
}

#[test]
fn io_errors_of_a_live_directory_are_returned_unchanged() {
    let temp = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    #[cfg(unix)]
    {
        let eio = root.explain_io_error(std::io::Error::from_raw_os_error(5));
        assert_eq!(eio.raw_os_error(), Some(5), "{eio}");
    }
    let other = root.explain_io_error(std::io::Error::from_raw_os_error(28));
    assert_eq!(other.raw_os_error(), Some(28));
}

#[test]
fn verifies_the_fresh_save_root_identity_without_creating_a_missing_root() {
    let dir = tempfile::tempdir().unwrap();
    let allowed = dir.path().canonicalize().unwrap();
    let save = allowed.join("save");
    let other = allowed.join("other");
    let missing = allowed.join("missing");
    let root = SaveDirectory::open_within(&save, Some(&allowed), true).unwrap();
    let _other = SaveDirectory::open_within(&other, Some(&allowed), true).unwrap();

    root.verify_root(&save, Some(&allowed)).unwrap();
    let mismatch = root.verify_root(&other, Some(&allowed)).unwrap_err();
    assert!(
        mismatch.to_string().contains("identity changed"),
        "{mismatch}"
    );
    assert_eq!(
        root.verify_root(&missing, Some(&allowed))
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::NotFound
    );
    assert!(!missing.exists());
}
