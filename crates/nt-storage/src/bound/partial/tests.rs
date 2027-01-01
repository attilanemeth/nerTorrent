use std::fs;
use std::io;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use nt_core::PieceIndex;

use crate::bound::{BoundFilePool, BoundFileStorage, Preallocation, SaveDirectory};
use crate::{LayoutFile, Storage, StorageLayout, partial_file_path};

fn layout(files: &[(&str, u64)]) -> StorageLayout {
    StorageLayout::new(
        files
            .iter()
            .map(|(path, length)| LayoutFile {
                path: (*path).into(),
                length: *length,
                pad: false,
            })
            .collect(),
        4,
    )
    .unwrap()
}

fn storage(root: &Path, files: &[(&str, u64)]) -> BoundFileStorage {
    BoundFileStorage::new(
        layout(files)
            .output_path_keys_in_partial(&SaveDirectory::open(root).unwrap())
            .unwrap(),
        Arc::new(BoundFilePool::default()),
    )
}

#[test]
fn new_files_stay_partial_until_explicit_publication_and_reopen_after_rename() {
    let temp = tempfile::tempdir().unwrap();
    let storage = storage(temp.path(), &[("video.mkv", 4)]);
    assert!(storage.partial_file_indices().is_empty());
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
        .unwrap();
    storage.flush().unwrap();
    storage.verify_file_lengths().unwrap();
    assert!(!temp.path().join("video.mkv").exists());
    assert_eq!(storage.layout().files()[0].path, Path::new("video.mkv"));
    assert_eq!(storage.partial_file_indices(), vec![0]);
    assert_eq!(
        storage.physical_file_path(0).unwrap(),
        Path::new("video.mkv.part")
    );
    let reservations: Vec<_> = storage.prepared.keys().cloned().collect();
    assert_eq!(reservations.len(), 2);
    assert_eq!(
        reservations[0].file_identity(),
        reservations[1].file_identity()
    );
    storage.publish_verified_files(&[0]).unwrap();
    storage.close_handles();
    assert_eq!(storage.read_piece(PieceIndex(0)).unwrap(), b"data"[..]);
    assert!(storage.partial_file_indices().is_empty());
    assert!(!temp.path().join("video.mkv.part").exists());
    assert_eq!(fs::read(temp.path().join("video.mkv")).unwrap(), b"data");
    storage.publish_verified_files(&[0]).unwrap();
}

#[test]
fn existing_partial_is_read_and_preserved_across_recheck_and_restart() {
    let temp = tempfile::tempdir().unwrap();
    fs::write(temp.path().join("movie.part"), b"da").unwrap();
    let first = storage(temp.path(), &[("movie", 4)]);
    assert_eq!(first.read(PieceIndex(0), 0, 2).unwrap(), b"da"[..]);
    let prepared = first.prepare_for_recheck().unwrap();
    let reopened = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));
    assert_eq!(reopened.partial_file_indices(), vec![0]);
    reopened
        .write(PieceIndex(0), 2, &[Bytes::from_static(b"ta")])
        .unwrap();
    reopened.flush().unwrap();
    drop(reopened);
    drop(first);
    let restarted = storage(temp.path(), &[("movie", 4)]);
    assert_eq!(restarted.read_piece(PieceIndex(0)).unwrap(), b"data"[..]);
    assert!(!temp.path().join("movie").exists());
    restarted.publish_verified_files(&[0]).unwrap();
    assert_eq!(fs::read(temp.path().join("movie")).unwrap(), b"data");
}

#[test]
fn existing_canonical_payloads_keep_their_names_and_contents() {
    let temp = tempfile::tempdir().unwrap();
    fs::write(temp.path().join("movie"), b"data").unwrap();
    let storage = storage(temp.path(), &[("movie", 4)]);
    assert!(storage.partial_file_indices().is_empty());
    assert_eq!(storage.read_piece(PieceIndex(0)).unwrap(), b"data"[..]);
    assert!(!temp.path().join("movie.part").exists());
}

#[test]
fn both_present_and_generated_name_collisions_fail_without_modification() {
    let temp = tempfile::tempdir().unwrap();
    fs::write(temp.path().join("movie"), b"done").unwrap();
    fs::write(temp.path().join("movie.part"), b"keep").unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    assert!(
        layout(&[("movie", 4)])
            .output_path_keys_in_partial(&root)
            .is_err()
    );
    assert_eq!(fs::read(temp.path().join("movie")).unwrap(), b"done");
    assert_eq!(fs::read(temp.path().join("movie.part")).unwrap(), b"keep");
    let empty = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(empty.path()).unwrap();
    for files in [
        vec![("a", 1), ("a.part", 1)],
        vec![("a", 1), ("a.part/child", 1)],
    ] {
        assert!(layout(&files).output_path_keys_in_partial(&root).is_err());
    }
    assert_eq!(fs::read_dir(empty.path()).unwrap().count(), 0);
}

#[test]
fn logical_part_extension_gets_an_additional_suffix() {
    assert_eq!(
        partial_file_path(Path::new("dir/video.part")),
        Path::new("dir/video.part.part")
    );
    let temp = tempfile::tempdir().unwrap();
    let storage = storage(temp.path(), &[("video.part", 4)]);
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
        .unwrap();
    assert!(temp.path().join("video.part.part").exists());
    storage.publish_verified_files(&[0]).unwrap();
    assert_eq!(fs::read(temp.path().join("video.part")).unwrap(), b"data");
}

#[test]
fn late_destination_conflict_and_sync_failure_never_publish() {
    let temp = tempfile::tempdir().unwrap();
    let storage = storage(temp.path(), &[("video", 4)]);
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
        .unwrap();
    storage.fail_next_sync_data(io::Error::other("sync failed"));
    assert!(storage.publish_verified_files(&[0]).is_err());
    assert!(!temp.path().join("video").exists());
    assert_eq!(fs::read(temp.path().join("video.part")).unwrap(), b"data");
    // A sticky writeback failure must not be hidden by a successful retry.
    assert!(storage.publish_verified_files(&[0]).is_err());
    drop(storage);
    let storage = self::storage(temp.path(), &[("video", 4)]);
    fs::write(temp.path().join("video"), b"keep").unwrap();
    assert!(storage.publish_verified_files(&[0]).is_err());
    assert_eq!(fs::read(temp.path().join("video")).unwrap(), b"keep");
    assert_eq!(fs::read(temp.path().join("video.part")).unwrap(), b"data");
}

#[test]
fn read_only_binding_reads_partial_but_never_creates_or_publishes() {
    let temp = tempfile::tempdir().unwrap();
    fs::write(temp.path().join("video.part"), b"data").unwrap();
    let storage = storage(temp.path(), &[("video", 4), ("empty", 0)]).with_read_only(true);
    assert_eq!(storage.read_piece(PieceIndex(0)).unwrap(), b"data"[..]);
    storage.publish_verified_files(&[0, 1]).unwrap();
    assert!(storage.create_empty_files().is_err());
    assert!(
        storage
            .write(PieceIndex(0), 0, &[Bytes::from_static(b"oops")])
            .is_err()
    );
    assert!(!temp.path().join("video").exists());
    assert!(!temp.path().join("empty.part").exists());
    assert_eq!(fs::read(temp.path().join("video.part")).unwrap(), b"data");
}

#[test]
fn empty_files_and_selected_cross_file_payloads_publish_independently() {
    let temp = tempfile::tempdir().unwrap();
    let storage = storage(
        temp.path(),
        &[("first", 2), ("second", 6), ("empty", 0), ("skipped", 0)],
    );
    storage
        .create_empty_files_except(&[false, false, false, true])
        .unwrap();
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"abcd")])
        .unwrap();
    storage.publish_verified_files(&[0, 2]).unwrap();
    assert_eq!(fs::read(temp.path().join("first")).unwrap(), b"ab");
    assert!(temp.path().join("empty").exists());
    assert!(!temp.path().join("empty.part").exists());
    assert!(!temp.path().join("second").exists());
    assert!(!temp.path().join("skipped.part").exists());
    assert_eq!(storage.read_piece(PieceIndex(0)).unwrap(), b"abcd"[..]);
    storage
        .write(PieceIndex(1), 0, &[Bytes::from_static(b"efgh")])
        .unwrap();
    storage.publish_verified_files(&[1]).unwrap();
    assert_eq!(fs::read(temp.path().join("second")).unwrap(), b"cdefgh");
}

#[test]
fn short_payload_cannot_publish_and_removal_names_actual_variant() {
    let temp = tempfile::tempdir().unwrap();
    let storage = storage(temp.path(), &[("video", 4)]).with_preallocation(Preallocation::None);
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"da")])
        .unwrap();
    assert!(storage.publish_verified_files(&[0]).is_err());
    let reservations = storage.removal_reservations();
    assert!(reservations.contains_key(Path::new("video.part")));
    assert!(!reservations.contains_key(Path::new("video")));
    assert_eq!(fs::read(temp.path().join("video.part")).unwrap(), b"da");
}

#[test]
fn relocation_and_rollback_preserve_partial_suffix() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let storage = storage(source.path(), &[("dir/video", 4)]);
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
        .unwrap();
    let root = SaveDirectory::open(target.path()).unwrap();
    let destination = storage
        .layout()
        .clone()
        .output_path_keys_in_partial(&root)
        .unwrap();
    let (fresh, mut journal) = storage.relocate_reversibly(&root, &destination).unwrap();
    assert_eq!(fresh.physical_path(0), Path::new("dir/video.part"));
    assert!(!target.path().join("dir/video").exists());
    assert_eq!(
        fs::read(target.path().join("dir/video.part")).unwrap(),
        b"data"
    );
    let restored = journal.undo().unwrap();
    assert_eq!(restored.physical_path(0), Path::new("dir/video.part"));
    assert_eq!(
        fs::read(source.path().join("dir/video.part")).unwrap(),
        b"data"
    );
    assert!(!target.path().join("dir/video.part").exists());
}

#[test]
fn restarted_relocation_recovers_an_already_moved_canonical_file() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    fs::write(target.path().join("video"), b"data").unwrap();
    let storage = storage(source.path(), &[("video", 4)]);
    let root = SaveDirectory::open(target.path()).unwrap();
    let destination = storage
        .layout()
        .clone()
        .output_path_keys_in_partial(&root)
        .unwrap();
    let identity = destination.keys[0]
        .as_ref()
        .unwrap()
        .file_identity()
        .unwrap();
    let mut recovery = crate::bound::RelocateRecovery::new(
        [(0, (identity, 4))].into_iter().collect(),
        |_, _, _| Ok(()),
    )
    .with_rename_evidence();
    let (fresh, _) = storage
        .relocate_reversibly_with_recovery(&root, &destination, Some(&mut recovery))
        .unwrap();
    assert_eq!(fresh.physical_path(0), Path::new("video"));
    assert_eq!(fs::read(target.path().join("video")).unwrap(), b"data");
    assert!(!target.path().join("video.part").exists());
}

#[test]
fn late_canonical_entry_prevents_new_partial_creation() {
    let temp = tempfile::tempdir().unwrap();
    let storage = storage(temp.path(), &[("video", 4)]);
    fs::write(temp.path().join("video"), b"keep").unwrap();
    assert!(
        storage
            .write(PieceIndex(0), 0, &[Bytes::from_static(b"oops")])
            .is_err()
    );
    assert!(!temp.path().join("video.part").exists());
    assert_eq!(fs::read(temp.path().join("video")).unwrap(), b"keep");
}

#[test]
fn partial_reservations_conflict_with_other_logical_outputs() {
    let temp = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    let first = layout(&[("video", 4)])
        .output_path_keys_in_partial(&root)
        .unwrap();
    let second = layout(&[("video.part", 4)])
        .output_path_keys_in(&root)
        .unwrap();
    assert!(
        first
            .keys()
            .any(|a| second.keys().any(|b| a.conflicts_with(b)))
    );
}

#[cfg(unix)]
#[test]
fn hardlinked_partial_can_be_checked_but_never_published_or_written() {
    let temp = tempfile::tempdir().unwrap();
    fs::write(temp.path().join("original"), b"data").unwrap();
    fs::hard_link(temp.path().join("original"), temp.path().join("video.part")).unwrap();
    let storage = storage(temp.path(), &[("video", 4)]);
    assert_eq!(storage.read_piece(PieceIndex(0)).unwrap(), b"data"[..]);
    assert!(storage.publish_verified_files(&[0]).is_err());
    assert!(
        storage
            .write(PieceIndex(0), 0, &[Bytes::from_static(b"oops")])
            .is_err()
    );
    assert!(!temp.path().join("video").exists());
    assert_eq!(fs::read(temp.path().join("original")).unwrap(), b"data");
}

#[test]
fn concurrent_uncached_readers_never_observe_a_missing_path_during_publication() {
    let temp = tempfile::tempdir().unwrap();
    fs::write(temp.path().join("video.part"), b"data").unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    let storage = BoundFileStorage::new(
        layout(&[("video", 4)])
            .output_path_keys_in_partial(&root)
            .unwrap(),
        Arc::new(BoundFilePool::new(0, Arc::new(crate::FilePool::default()))),
    );
    let barrier = std::sync::Barrier::new(5);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                barrier.wait();
                for _ in 0..100 {
                    assert_eq!(storage.read_piece(PieceIndex(0)).unwrap(), b"data"[..]);
                }
            });
        }
        barrier.wait();
        storage.publish_verified_files(&[0]).unwrap();
    });
    assert_eq!(storage.physical_file_path(0).unwrap(), Path::new("video"));
}

#[test]
fn flush_repairs_a_failed_post_rename_directory_barrier_without_republishing() {
    let temp = tempfile::tempdir().unwrap();
    let storage = storage(temp.path(), &[("video", 4)]);
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
        .unwrap();
    let partial = storage.prepared.partial.as_ref().unwrap();
    partial
        .fail_directory_sync
        .store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(storage.publish_verified_files(&[0]).is_err());
    assert!(storage.partial_file_indices().is_empty());
    assert_eq!(fs::read(temp.path().join("video")).unwrap(), b"data");
    assert_eq!(*partial.gate.read().unwrap(), [0].into_iter().collect());
    // A flush must report a repeated barrier failure, even though no piece or
    // currently selected .part file needs another data sync or publication.
    partial
        .fail_directory_sync
        .store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(storage.flush().is_err());
    assert_eq!(*partial.gate.read().unwrap(), [0].into_iter().collect());
    storage.flush().unwrap();
    assert!(partial.gate.read().unwrap().is_empty());
    assert!(!temp.path().join("video.part").exists());
}

#[test]
fn recheck_repairs_pending_directory_barriers_before_replacing_the_binding() {
    let temp = tempfile::tempdir().unwrap();
    let storage = storage(temp.path(), &[("video", 4)]);
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
        .unwrap();
    let partial = storage.prepared.partial.as_ref().unwrap();
    partial
        .fail_directory_sync
        .store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(storage.publish_verified_files(&[0]).is_err());
    partial
        .fail_directory_sync
        .store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(storage.prepare_for_recheck().is_err());
    let prepared = storage.prepare_for_recheck().unwrap();
    assert!(partial.gate.read().unwrap().is_empty());
    assert_eq!(prepared.physical_path(0), Path::new("video"));
    assert_eq!(fs::read(temp.path().join("video")).unwrap(), b"data");
}
