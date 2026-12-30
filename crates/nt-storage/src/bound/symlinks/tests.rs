use std::path::Path;

use nt_core::PieceIndex;
use nt_metainfo::Metainfo;
use nt_metainfo::builder::{BuildOptions, BuildPlan, InputFile, TorrentFormat};

use super::SymlinkPolicy;
use crate::{LayoutFile, StorageLayout};

fn fixture(neutralized: bool) -> Metainfo {
    let input =
        |path: &str, length| InputFile::new(path.split('/').map(str::to_owned).collect(), length);
    let files = vec![
        input("data/payload", 4),
        InputFile {
            symlink_target: Some(vec!["data".into(), "payload".into()]),
            ..input("a-links/deep/link", 0)
        },
        InputFile {
            symlink_target: Some(vec!["data".into()]),
            ..input("data/alias", 0)
        },
    ];
    let plan = BuildPlan::multi(
        "root".into(),
        files,
        BuildOptions {
            format: TorrentFormat::V1,
            ..BuildOptions::default()
        },
    )
    .unwrap();
    let mut assembler = plan.assembler();
    assembler
        .set_v1_piece(PieceIndex(0), nt_hash::sha1(b"data"))
        .unwrap();
    let built = assembler.finish().unwrap();
    if !neutralized {
        return built.metainfo;
    }
    let mut bytes = built.into_bytes();
    let field = b"12:symlink pathl4:datae";
    let offset = bytes.windows(field.len()).position(|w| w == field).unwrap();
    bytes[offset + field.len() - 5..offset + field.len() - 1].copy_from_slice(b"gone");
    let metainfo = Metainfo::from_bytes(&bytes).unwrap();
    assert_eq!(metainfo.warnings().len(), 1);
    metainfo
}

fn layout(meta: &Metainfo, policy: SymlinkPolicy) -> StorageLayout {
    let root = Path::new(&meta.name);
    StorageLayout::new(
        meta.files
            .iter()
            .map(|entry| {
                let mut path = root.to_owned();
                path.extend(&entry.path);
                LayoutFile::from_metainfo(path, entry, entry.pad)
            })
            .collect(),
        meta.piece_length,
    )
    .unwrap()
    .with_symlinks(policy, meta, root)
    .unwrap()
}

#[test]
fn hostile_targets_are_rejected_by_the_layout() {
    for target in [
        &["/etc/passwd"][..],
        &["\\\\server", "share"],
        &["C:", "x"],
        &["a\\b"],
        &[".."],
        &["..", "x"],
        &["data", "..", "..", "x"],
        &["a", "..", "..", "x"],
        &["."],
        &[""],
        &[],
    ] {
        let mut meta = fixture(false);
        let entry = meta
            .files
            .iter_mut()
            .find(|entry| entry.symlink_target.is_some())
            .unwrap();
        entry.symlink_target = Some(target.iter().map(|part| (*part).to_owned()).collect());
        let root = Path::new(&meta.name);
        let files = meta
            .files
            .iter()
            .map(|entry| {
                let mut path = root.to_owned();
                path.extend(&entry.path);
                LayoutFile::from_metainfo(path, entry, entry.pad)
            })
            .collect();
        let error = StorageLayout::new(files, meta.piece_length)
            .unwrap()
            .with_symlinks(SymlinkPolicy::Create, &meta, root)
            .unwrap_err();
        assert!(
            matches!(error, crate::LayoutError::InvalidSymlink(_)),
            "{target:?}: {error:?}"
        );
    }
}

#[test]
fn link_type_and_relative_spelling_come_from_the_layout() {
    let layout = layout(&fixture(false), SymlinkPolicy::Create);
    for (&index, target) in &layout.symlinks.targets {
        let target = target.as_ref().unwrap();
        let path = &layout.files()[index].path;
        let parent = path.parent().unwrap();
        let expected = if path.ends_with("alias") {
            assert!(target.is_directory);
            ".".to_owned()
        } else {
            assert!(!target.is_directory);
            ["..", "..", "data", "payload"].join(std::path::MAIN_SEPARATOR_STR)
        };
        assert_eq!(
            super::relative_target(parent, &target.path).as_os_str(),
            expected.as_str()
        );
    }
}

#[cfg(unix)]
mod unix {
    use std::fs;
    use std::io;
    use std::os::unix::fs::symlink;
    use std::sync::{Arc, Mutex};

    use bytes::Bytes;

    use super::*;
    use crate::Storage;
    use crate::bound::{
        BoundFilePool, BoundFileStorage, OutputMutationOutcome, OutputMutationPhase,
        OutputMutationTracker, PreparedLayout, RemovalAttempt, RemovalEvidence, SaveDirectory,
    };

    const LINK: &str = "root/a-links/deep/link";
    const ALIAS: &str = "root/data/alias";
    const PAYLOAD: &str = "root/data/payload";
    const TARGET: &str = "../../data/payload";

    fn prepare(layout: &StorageLayout, path: &Path) -> (SaveDirectory, PreparedLayout) {
        let root = SaveDirectory::open(path).unwrap();
        let prepared = layout.clone().output_path_keys_in(&root).unwrap();
        (root, prepared)
    }

    fn storage(prepared: PreparedLayout) -> BoundFileStorage {
        BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()))
    }

    fn write_payload(storage: &BoundFileStorage) {
        storage
            .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
            .unwrap();
    }

    fn missing(root: &Path, path: &str) {
        assert_eq!(
            fs::symlink_metadata(root.join(path)).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
    }

    #[test]
    fn creates_nested_relative_links_and_accepts_identical_retries() {
        let temp = tempfile::tempdir().unwrap();
        let layout = layout(&fixture(false), SymlinkPolicy::Create);
        let (_, prepared) = prepare(&layout, temp.path());
        assert_eq!(prepared.keys().count(), 3);
        let storage = storage(prepared);
        assert_eq!(
            storage.create_symlinks().unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        missing(temp.path(), "root/a-links");
        write_payload(&storage);
        missing(temp.path(), LINK);
        assert_eq!(storage.create_symlinks().unwrap().created, 2);
        assert_eq!(
            fs::read_link(temp.path().join(LINK)).unwrap(),
            Path::new(TARGET)
        );
        assert_eq!(
            fs::read_link(temp.path().join(ALIAS)).unwrap(),
            Path::new(".")
        );
        assert_eq!(fs::read(temp.path().join(LINK)).unwrap(), b"data");
        assert_eq!(storage.create_symlinks().unwrap().already_present, 2);
        assert_eq!(storage.remove_symlinks().unwrap(), 2);
        missing(temp.path(), LINK);
        missing(temp.path(), ALIAS);
        assert_eq!(fs::read(temp.path().join(PAYLOAD)).unwrap(), b"data");
    }

    #[test]
    fn never_owns_a_preexisting_identical_link() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join(LINK);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        symlink(TARGET, &path).unwrap();
        let layout = layout(&fixture(false), SymlinkPolicy::Create);
        let (_, prepared) = prepare(&layout, temp.path());
        let storage = storage(prepared);
        write_payload(&storage);
        let result = storage.create_symlinks().unwrap();
        assert_eq!((result.created, result.already_present), (1, 1));
        assert_eq!(storage.remove_symlinks().unwrap(), 1);
        missing(temp.path(), ALIAS);
        assert_eq!(fs::read_link(&path).unwrap(), Path::new(TARGET));
    }

    #[test]
    fn conflicting_file_or_link_is_untouched() {
        let temp = tempfile::tempdir().unwrap();
        let layout = layout(&fixture(false), SymlinkPolicy::Create);
        let (_, prepared) = prepare(&layout, temp.path());
        let storage = storage(prepared);
        write_payload(&storage);
        let path = temp.path().join(LINK);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, b"unrelated").unwrap();
        assert_eq!(
            storage.create_symlinks().unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(fs::read(&path).unwrap(), b"unrelated");
        fs::remove_file(&path).unwrap();
        symlink("elsewhere", &path).unwrap();
        assert_eq!(
            storage.create_symlinks().unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(fs::read_link(path).unwrap(), Path::new("elsewhere"));
    }

    #[test]
    fn neutralized_links_and_skip_policy_stay_virtual() {
        let temp = tempfile::tempdir().unwrap();
        for (policy, created, skipped, reserved) in [
            (SymlinkPolicy::default(), 0, 1, 1),
            (SymlinkPolicy::Create, 1, 0, 2),
        ] {
            let layout = layout(&fixture(true), policy);
            let (_, prepared) = prepare(&layout, temp.path());
            assert_eq!(prepared.keys().count(), reserved);
            let storage = storage(prepared);
            write_payload(&storage);
            let result = storage.create_symlinks().unwrap();
            assert_eq!(result.skipped_neutralized, 1);
            assert_eq!(result.skipped_policy, skipped);
            assert_eq!(result.created, created);
            missing(temp.path(), ALIAS);
            if created == 0 {
                missing(temp.path(), LINK);
            }
        }
    }

    #[test]
    fn rejects_symlink_parents_and_unsafe_on_disk_targets() {
        let temp = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let layout = layout(&fixture(false), SymlinkPolicy::Create);
        let (_, prepared) = prepare(&layout, temp.path());
        let storage = storage(prepared);
        write_payload(&storage);
        let parent = temp.path().join("root/a-links");
        symlink(outside.path(), &parent).unwrap();
        assert!(storage.create_symlinks().is_err());
        missing(outside.path(), "deep");
        fs::remove_file(parent).unwrap();

        let payload = temp.path().join(PAYLOAD);
        fs::remove_file(&payload).unwrap();
        symlink(outside.path(), &payload).unwrap();
        assert_eq!(
            storage.create_symlinks().unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        missing(temp.path(), LINK);
    }

    #[test]
    fn target_through_a_symlinked_directory_is_refused() {
        let temp = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let layout = layout(&fixture(false), SymlinkPolicy::Create);
        let (_, prepared) = prepare(&layout, temp.path());
        let storage = storage(prepared);
        write_payload(&storage);
        fs::remove_dir_all(temp.path().join("root/data")).unwrap();
        fs::write(outside.path().join("payload"), b"data").unwrap();
        symlink(outside.path(), temp.path().join("root/data")).unwrap();
        assert!(storage.create_symlinks().is_err());
        missing(temp.path(), LINK);
        missing(outside.path(), "alias");
        assert_eq!(fs::read_dir(outside.path()).unwrap().count(), 1);
    }

    #[test]
    fn existing_directory_at_a_link_path_is_never_replaced() {
        let temp = tempfile::tempdir().unwrap();
        let layout = layout(&fixture(false), SymlinkPolicy::Create);
        let (_, prepared) = prepare(&layout, temp.path());
        let storage = storage(prepared);
        write_payload(&storage);
        let path = temp.path().join(LINK);
        fs::create_dir_all(&path).unwrap();
        fs::write(path.join("keep"), b"keep").unwrap();
        assert_eq!(
            storage.create_symlinks().unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(fs::read(path.join("keep")).unwrap(), b"keep");
    }

    #[test]
    fn owned_links_round_trip_across_open_and_can_be_removed() {
        let temp = tempfile::tempdir().unwrap();
        let layout = layout(&fixture(false), SymlinkPolicy::Create);
        let (_, first) = prepare(&layout, temp.path());
        let first = storage(first);
        write_payload(&first);
        assert_eq!(first.create_symlinks().unwrap().created, 2);
        let record = first.export_owned_links().unwrap();
        assert_eq!(
            record.entries().collect::<Vec<_>>(),
            [(LINK, TARGET), (ALIAS, ".")]
        );
        let record = super::super::OwnedLinks::decode(&record.encode()).unwrap();
        drop(first);

        let (_, second) = prepare(&layout, temp.path());
        let second = storage(second);
        assert_eq!(second.import_owned_links(&record), 2);
        assert_eq!(second.export_owned_links().unwrap(), record);
        assert_eq!(second.remove_symlinks().unwrap(), 2);
        missing(temp.path(), LINK);
        missing(temp.path(), ALIAS);
    }

    #[test]
    fn creation_continues_past_a_failing_link() {
        let temp = tempfile::tempdir().unwrap();
        // A regular file at the first link's path: that entry fails, the second is created.
        let first = temp.path().join(LINK);
        fs::create_dir_all(first.parent().unwrap()).unwrap();
        fs::write(&first, b"mine").unwrap();
        let layout = layout(&fixture(false), SymlinkPolicy::Create);
        let (_, prepared) = prepare(&layout, temp.path());
        let storage = storage(prepared);
        write_payload(&storage);
        let (result, error) = storage.create_symlinks_counted();
        assert_eq!((result.created, result.failed), (1, 1));
        assert_eq!(error.unwrap().kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(fs::read(&first).unwrap(), b"mine");
        assert_eq!(
            fs::read_link(temp.path().join(ALIAS)).unwrap(),
            Path::new(".")
        );
        assert_eq!(storage.export_owned_links().unwrap().entries().len(), 1);
        // The plain call reports the same first error.
        assert_eq!(
            storage.create_symlinks().unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
    }

    #[test]
    fn removal_continues_past_a_replaced_link_and_keeps_it_owned() {
        let temp = tempfile::tempdir().unwrap();
        let layout = layout(&fixture(false), SymlinkPolicy::Create);
        let (_, prepared) = prepare(&layout, temp.path());
        let storage = storage(prepared);
        write_payload(&storage);
        assert_eq!(storage.create_symlinks().unwrap().created, 2);
        // The user replaced the first owned link (the lowest key) with a link of their own.
        let first = temp.path().join(LINK);
        fs::remove_file(&first).unwrap();
        symlink("elsewhere", &first).unwrap();

        let (result, error) = storage.remove_symlinks_counted();
        assert_eq!((result.removed, result.failed), (1, 1));
        assert!(error.is_some());
        missing(temp.path(), ALIAS);
        assert_eq!(fs::read_link(&first).unwrap(), Path::new("elsewhere"));
        // Only the failed link is still owned and recorded.
        let record = storage.export_owned_links().unwrap();
        assert_eq!(record.entries().collect::<Vec<_>>(), [(LINK, TARGET)]);
        // A retry still reports it and touches nothing.
        let (result, error) = storage.remove_symlinks_counted();
        assert_eq!((result.removed, result.failed), (0, 1));
        assert!(error.is_some());
        assert_eq!(fs::read_link(&first).unwrap(), Path::new("elsewhere"));
    }

    #[test]
    fn import_drops_replaced_links_and_keeps_verified_entries() {
        for replacement in [None, Some("../../data/./payload"), Some("elsewhere")] {
            let temp = tempfile::tempdir().unwrap();
            let layout = layout(&fixture(false), SymlinkPolicy::Create);
            let (_, first) = prepare(&layout, temp.path());
            let first = storage(first);
            write_payload(&first);
            first.create_symlinks().unwrap();
            let record = first.export_owned_links().unwrap();
            drop(first);

            let path = temp.path().join(LINK);
            fs::remove_file(&path).unwrap();
            if let Some(target) = replacement {
                symlink(target, &path).unwrap();
            } else {
                fs::write(&path, b"replacement").unwrap();
            }
            let (_, second) = prepare(&layout, temp.path());
            let second = storage(second);
            assert_eq!(second.import_owned_links(&record), 1);
            assert_eq!(second.remove_symlinks().unwrap(), 1);
            if let Some(target) = replacement {
                assert_eq!(fs::read_link(path).unwrap().as_os_str(), target);
            } else {
                assert_eq!(fs::read(path).unwrap(), b"replacement");
            }
        }
    }

    #[test]
    fn import_uses_the_layout_target_and_never_adopts_without_a_record() {
        use super::super::OwnedLinks;

        let temp = tempfile::tempdir().unwrap();
        let layout = layout(&fixture(false), SymlinkPolicy::Create);
        let (_, first) = prepare(&layout, temp.path());
        let first = storage(first);
        write_payload(&first);
        first.create_symlinks().unwrap();
        drop(first);

        let (_, second) = prepare(&layout, temp.path());
        let second = storage(second);
        let mut record = OwnedLinks::default();
        record.insert(LINK, "../../data/other").unwrap();
        record.insert("unknown/link", "payload").unwrap();
        assert_eq!(second.import_owned_links(&record), 0);
        assert_eq!(second.create_symlinks().unwrap().already_present, 2);
        assert_eq!(second.remove_symlinks().unwrap(), 0);
        // An empty record owns nothing: identical links survive removal.
        assert_eq!(second.import_owned_links(&OwnedLinks::default()), 0);
        assert_eq!(second.remove_symlinks().unwrap(), 0);
        for path in [LINK, ALIAS] {
            assert!(
                fs::symlink_metadata(temp.path().join(path))
                    .unwrap()
                    .is_symlink()
            );
        }
        let garbage = OwnedLinks::decode_or_empty(b"garbage");
        assert_eq!(second.import_owned_links(&garbage), 0);
        assert_eq!(second.remove_symlinks().unwrap(), 0);
        for path in [LINK, ALIAS] {
            assert!(
                fs::symlink_metadata(temp.path().join(path))
                    .unwrap()
                    .is_symlink()
            );
        }
    }

    #[test]
    fn a_tampered_record_cannot_delete_files_or_foreign_links() {
        use super::super::OwnedLinks;

        let temp = tempfile::tempdir().unwrap();
        let layout = layout(&fixture(false), SymlinkPolicy::Create);
        let (_, first) = prepare(&layout, temp.path());
        let first = storage(first);
        write_payload(&first);
        first.create_symlinks().unwrap();
        let valid = first.export_owned_links().unwrap();
        drop(first);

        // A regular file and a foreign link now sit where the record says
        // we own links, and the record also names a payload and unknown paths.
        fs::remove_file(temp.path().join(LINK)).unwrap();
        fs::write(temp.path().join(LINK), b"user file").unwrap();
        fs::remove_file(temp.path().join(ALIAS)).unwrap();
        symlink("elsewhere", temp.path().join(ALIAS)).unwrap();
        let mut record = OwnedLinks::default();
        for (path, target) in valid.entries() {
            record.insert(path, target).unwrap();
        }
        record.insert(PAYLOAD, TARGET).unwrap();
        record.insert("root/data", "payload").unwrap();
        record.insert("outside/link", "payload").unwrap();

        let (_, second) = prepare(&layout, temp.path());
        let second = storage(second);
        assert_eq!(second.import_owned_links(&record), 0);
        assert_eq!(second.remove_symlinks().unwrap(), 0);
        assert_eq!(fs::read(temp.path().join(LINK)).unwrap(), b"user file");
        assert_eq!(
            fs::read_link(temp.path().join(ALIAS)).unwrap(),
            Path::new("elsewhere")
        );
        assert_eq!(fs::read(temp.path().join(PAYLOAD)).unwrap(), b"data");
    }

    #[test]
    fn an_unreadable_record_means_no_ownership() {
        use super::super::OwnedLinks;

        let temp = tempfile::tempdir().unwrap();
        let layout = layout(&fixture(false), SymlinkPolicy::Create);
        let (_, first) = prepare(&layout, temp.path());
        let first = storage(first);
        write_payload(&first);
        first.create_symlinks().unwrap();
        let mut bytes = first.export_owned_links().unwrap().encode();
        drop(first);
        let (_, second) = prepare(&layout, temp.path());
        let second = storage(second);
        for bad in [&bytes[..bytes.len() - 1], &[][..], b"garbage"] {
            let record = OwnedLinks::decode_or_empty(bad);
            assert_eq!(record.entries().len(), 0);
            assert_eq!(second.import_owned_links(&record), 0);
        }
        bytes[4] = 9; // unknown version
        assert_eq!(OwnedLinks::decode_or_empty(&bytes).entries().len(), 0);
        assert_eq!(second.remove_symlinks().unwrap(), 0);
        assert!(fs::symlink_metadata(temp.path().join(LINK)).is_ok());
    }

    #[test]
    fn import_does_not_follow_a_replaced_parent_directory() {
        let temp = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let layout = layout(&fixture(false), SymlinkPolicy::Create);
        let (_, prepared) = prepare(&layout, temp.path());
        let storage = storage(prepared);
        write_payload(&storage);
        storage.create_symlinks().unwrap();
        let record = storage.export_owned_links().unwrap();
        let parent = temp.path().join("root/a-links");
        let moved_parent = outside.path().join("moved");
        fs::rename(&parent, &moved_parent).unwrap();
        symlink(&moved_parent, &parent).unwrap();

        assert_eq!(storage.import_owned_links(&record), 1);
        assert_eq!(storage.remove_symlinks().unwrap(), 1);
        assert_eq!(
            fs::read_link(moved_parent.join("deep/link")).unwrap(),
            Path::new(TARGET)
        );
    }

    #[test]
    fn removal_never_follows_a_replaced_link() {
        let temp = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        fs::write(outside.path().join("keep"), b"keep").unwrap();
        let layout = layout(&fixture(false), SymlinkPolicy::Create);
        let (_, prepared) = prepare(&layout, temp.path());
        let storage = storage(prepared);
        write_payload(&storage);
        storage.create_symlinks().unwrap();
        for path in [LINK, ALIAS] {
            let path = temp.path().join(path);
            fs::remove_file(&path).unwrap();
            symlink(outside.path(), &path).unwrap();
        }
        assert!(storage.remove_symlinks().is_err());
        assert_eq!(fs::read(outside.path().join("keep")).unwrap(), b"keep");
        assert!(
            fs::symlink_metadata(temp.path().join(LINK))
                .unwrap()
                .is_symlink()
        );
    }

    #[test]
    fn relocation_transfers_owned_links_and_deletion_unlinks_them() {
        let old = tempfile::tempdir().unwrap();
        let new = tempfile::tempdir().unwrap();
        let layout = layout(&fixture(false), SymlinkPolicy::Create);
        let (_, source) = prepare(&layout, old.path());
        let source = storage(source);
        write_payload(&source);
        source.create_symlinks().unwrap();
        let (root, dest) = prepare(&layout, new.path());
        let moved = storage(source.relocate(&root, &dest).unwrap());
        let record = moved.export_owned_links().unwrap();
        assert_eq!(record.entries().len(), 2);
        drop(moved);
        let (_, prepared) = prepare(&layout, new.path());
        let moved = storage(prepared);
        assert_eq!(moved.import_owned_links(&record), 2);
        missing(old.path(), LINK);
        missing(old.path(), ALIAS);
        let swapped = new.path().join(LINK);
        fs::remove_file(&swapped).unwrap();
        fs::write(&swapped, b"replacement").unwrap();
        assert_eq!(
            moved.remove_symlinks().unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(fs::read(&swapped).unwrap(), b"replacement");
        // The pass went on: the other link is gone, the replaced one is still owned.
        missing(new.path(), ALIAS);
        fs::remove_file(swapped).unwrap();
        assert_eq!(moved.remove_symlinks().unwrap(), 0);
        assert_eq!(fs::read(new.path().join(PAYLOAD)).unwrap(), b"data");
    }

    #[test]
    fn relocation_does_not_own_a_preexisting_destination_link() {
        let old = tempfile::tempdir().unwrap();
        let new = tempfile::tempdir().unwrap();
        let layout = layout(&fixture(false), SymlinkPolicy::Create);
        let (_, source) = prepare(&layout, old.path());
        let source = storage(source);
        write_payload(&source);
        source.create_symlinks().unwrap();
        let record = source.export_owned_links().unwrap();
        drop(source);
        let (_, prepared) = prepare(&layout, old.path());
        let source = storage(prepared);
        assert_eq!(source.import_owned_links(&record), 2);

        let existing = new.path().join(LINK);
        fs::create_dir_all(existing.parent().unwrap()).unwrap();
        symlink(TARGET, &existing).unwrap();
        let (root, dest) = prepare(&layout, new.path());
        let moved = storage(source.relocate(&root, &dest).unwrap());
        // The pre-existing destination link is not ours and is not recorded.
        let record = moved.export_owned_links().unwrap();
        assert_eq!(record.entries().collect::<Vec<_>>(), [(ALIAS, ".")]);
        drop(moved);
        let (_, prepared) = prepare(&layout, new.path());
        let moved = storage(prepared);
        assert_eq!(moved.import_owned_links(&record), 1);
        missing(old.path(), LINK);
        missing(old.path(), ALIAS);
        assert_eq!(
            fs::read_link(new.path().join(LINK)).unwrap(),
            Path::new(TARGET)
        );
        assert_eq!(fs::read(new.path().join(LINK)).unwrap(), b"data");
        assert_eq!(moved.remove_symlinks().unwrap(), 1);
        missing(new.path(), ALIAS);
        assert_eq!(
            fs::read_link(new.path().join(LINK)).unwrap(),
            Path::new(TARGET)
        );
        assert_eq!(fs::read(new.path().join(PAYLOAD)).unwrap(), b"data");
    }

    #[test]
    fn journaled_link_refusal_does_not_freeze_a_matching_sibling() {
        // Tracked observations use canonical roots, including on macOS.
        let temp = tempfile::tempdir_in(std::env::temp_dir().canonicalize().unwrap()).unwrap();
        fs::create_dir_all(temp.path().join("root/a-links/deep")).unwrap();
        fs::create_dir_all(temp.path().join("root/data")).unwrap();
        fs::write(temp.path().join(PAYLOAD), b"data").unwrap();
        symlink(TARGET, temp.path().join(LINK)).unwrap();
        symlink(".", temp.path().join(ALIAS)).unwrap();
        let layout = layout(&fixture(false), SymlinkPolicy::Create);
        let outcomes = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&outcomes);
        let tracker = OutputMutationTracker::new(move |event| {
            if let OutputMutationPhase::Finish(outcome) = event.phase {
                captured.lock().unwrap().push(outcome);
            }
        });
        let root =
            SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
                .unwrap();
        let ambiguous = root
            .removal_entry_evidence(Path::new(LINK))
            .unwrap()
            .unwrap();
        let verified = root
            .removal_entry_evidence(Path::new(ALIAS))
            .unwrap()
            .unwrap();
        if verified.verify(verified, RemovalAttempt::Replay).is_err() {
            // This filesystem cannot provide evidence for any safe replay deletion.
            return;
        }
        let ambiguous = RemovalEvidence::new(
            ambiguous.identity,
            ambiguous.kind,
            ambiguous.len,
            None,
            None,
        )
        .unwrap();

        let result = layout.remove_journaled_links(
            &root,
            |path| {
                if path == Path::new(LINK) {
                    Some(ambiguous)
                } else if path == Path::new(ALIAS) {
                    Some(verified)
                } else {
                    None
                }
            },
            RemovalAttempt::Replay,
        );

        assert!(result.is_err());
        assert!(!tracker.is_frozen());
        assert_eq!(
            fs::read_link(temp.path().join(LINK)).unwrap(),
            Path::new(TARGET)
        );
        missing(temp.path(), ALIAS);
        assert_eq!(
            *outcomes.lock().unwrap(),
            [
                OutputMutationOutcome::Applied,
                OutputMutationOutcome::Applied
            ]
        );
    }

    #[test]
    fn rollback_removes_published_links_and_preserves_preexisting_links() {
        for existing in [false, true] {
            let old = tempfile::tempdir().unwrap();
            let new = tempfile::tempdir().unwrap();
            let layout = layout(&fixture(false), SymlinkPolicy::Create);
            let (_, source) = prepare(&layout, old.path());
            let source = storage(source);
            write_payload(&source);
            source.create_symlinks().unwrap();
            let blocked = new.path().join(ALIAS);
            fs::create_dir_all(blocked.parent().unwrap()).unwrap();
            fs::write(&blocked, b"conflict").unwrap();
            let destination_link = new.path().join(LINK);
            if existing {
                fs::create_dir_all(destination_link.parent().unwrap()).unwrap();
                symlink(TARGET, &destination_link).unwrap();
            }
            let (root, dest) = prepare(&layout, new.path());
            let error = source.relocate_with_journal(&root, &dest).unwrap_err();
            assert_eq!(error.source.kind(), io::ErrorKind::AlreadyExists);
            missing(old.path(), LINK);
            assert_eq!(fs::read_link(&destination_link).unwrap(), Path::new(TARGET));
            let mut journal = error.journal;
            journal.undo().unwrap();
            let restored = storage(journal.undo().unwrap());
            assert_eq!(fs::read(old.path().join(LINK)).unwrap(), b"data");
            assert_eq!(fs::read(&blocked).unwrap(), b"conflict");
            if existing {
                assert_eq!(fs::read_link(destination_link).unwrap(), Path::new(TARGET));
            } else {
                missing(new.path(), LINK);
                missing(new.path(), "root/a-links");
            }
            assert_eq!(restored.remove_symlinks().unwrap(), 2);
            assert_eq!(fs::read(old.path().join(PAYLOAD)).unwrap(), b"data");
        }
    }
}
