mod rollback;

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, UNIX_EPOCH};

use bytes::Bytes;
use nt_core::PieceIndex;

use super::{HOOK, Hook, RelocateVerification, Step, TEMP_PREFIX};
use crate::bound::{
    BoundFilePool, BoundFileStorage, OffLengthCopies, PreparedLayout, RelocateRecovery,
    SaveDirectory,
};
use crate::{LayoutFile, Storage, StorageLayout};

struct Fixture {
    _temp: tempfile::TempDir,
    old: PathBuf,
    new: PathBuf,
    layout: StorageLayout,
    pool: Arc<BoundFilePool>,
}

impl Fixture {
    fn new(files: Vec<LayoutFile>) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let old = temp.path().join("old");
        let new = temp.path().join("new");
        fs::create_dir(&old).unwrap();
        fs::create_dir(&new).unwrap();
        Self {
            _temp: temp,
            old,
            new,
            layout: StorageLayout::new(files, 16).unwrap(),
            pool: Arc::new(BoundFilePool::default()),
        }
    }

    fn prepare(&self, path: &Path) -> PreparedLayout {
        self.layout
            .clone()
            .output_path_keys_in(&SaveDirectory::open(path).unwrap())
            .unwrap()
    }

    fn source(&self) -> BoundFileStorage {
        BoundFileStorage::new(self.prepare(&self.old), Arc::clone(&self.pool))
    }

    fn destination(&self) -> PreparedLayout {
        self.prepare(&self.new)
    }
}

fn payload(path: &str) -> LayoutFile {
    LayoutFile {
        path: path.into(),
        length: 4,
        pad: false,
    }
}

struct TestHook;

impl TestHook {
    fn install(hook: impl FnMut(Step) -> std::io::Result<()> + 'static) -> Self {
        HOOK.with_borrow_mut(|slot| {
            assert!(slot.is_none());
            *slot = Some(Box::new(hook) as Hook);
        });
        Self
    }
}

impl Drop for TestHook {
    fn drop(&mut self) {
        HOOK.with_borrow_mut(|slot| *slot = None);
    }
}

#[test]
fn rename_nested_files_closes_handles_and_prunes_only_created_empty_directories() {
    let fixture = Fixture::new(vec![
        payload("created/deeper/a"),
        payload("existing/b"),
        payload("kept/c"),
        payload("absent/d"),
        LayoutFile {
            pad: true,
            ..payload("padding")
        },
    ]);
    fs::create_dir(fixture.old.join("existing")).unwrap();
    fs::write(fixture.old.join("padding"), b"skip").unwrap();
    let storage = fixture.source();
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"aaaabbbbcccc")])
        .unwrap();
    fs::write(fixture.old.join("kept/unrelated"), b"keep").unwrap();
    assert!(fixture.pool.open_files() > 0);

    let source_id = fixture
        .prepare(&fixture.old)
        .keys()
        .next()
        .unwrap()
        .file_identity();
    let destination = fixture.destination();
    let (moved, journal) = storage
        .relocate_reversibly(&destination.root, &destination)
        .unwrap();

    assert_eq!(fixture.pool.open_files(), 0);
    use RelocateVerification::{Missing, Renamed};
    assert_eq!(
        journal.verification(&moved),
        [
            Some(Renamed(4)),
            Some(Renamed(4)),
            Some(Renamed(4)),
            Some(Missing),
            None
        ],
    );
    assert_eq!(moved.keys().count(), 4);
    assert_eq!(moved.keys().next().unwrap().file_identity(), source_id);
    assert_eq!(
        destination.keys().next().unwrap().file_identity(),
        source_id
    );
    assert!(!fixture.old.join("created").exists());
    assert!(fixture.old.join("existing").is_dir());
    assert!(fixture.old.is_dir());
    assert_eq!(
        fs::read(fixture.old.join("kept/unrelated")).unwrap(),
        b"keep"
    );
    assert_eq!(fs::read(fixture.old.join("padding")).unwrap(), b"skip");
    for name in ["created/deeper/a", "existing/b", "kept/c"] {
        assert!(!fixture.old.join(name).exists());
    }
    for name in ["absent", "padding"] {
        assert!(!fixture.new.join(name).exists());
    }

    let moved = BoundFileStorage::new(moved, Arc::clone(&fixture.pool));
    assert_eq!(
        moved.read(PieceIndex(0), 0, 12).unwrap(),
        b"aaaabbbbcccc"[..]
    );

    let third = fixture.new.with_file_name("third");
    let third_layout = fixture.prepare(&third);
    moved.relocate(&third_layout.root, &third_layout).unwrap();
    assert!(fixture.new.is_dir());
    assert_eq!(fs::read_dir(&fixture.new).unwrap().count(), 0);
    assert_eq!(fs::read(third.join("created/deeper/a")).unwrap(), b"aaaa");
}

#[test]
fn copy_syncs_file_and_directory_before_publish_and_source_removal() {
    let fixture = Fixture::new(vec![payload("nested/a")]);
    let storage = fixture.source();
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
        .unwrap();
    let original = fixture.old.join("nested/a");
    let final_path = fixture.new.join("nested/a");
    let steps = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&steps);
    let _hook = TestHook::install(move |step| {
        recorded.lock().unwrap().push(step);
        match step {
            Step::RenamePayload => return Err(std::io::ErrorKind::CrossesDevices.into()),
            Step::FileSynced | Step::StagingSynced => {
                assert_eq!(fs::read(&original).unwrap(), b"data");
                assert!(!final_path.exists());
                let stage = fs::read_dir(final_path.parent().unwrap())
                    .unwrap()
                    .map(|entry| entry.unwrap())
                    .find(|entry| entry.file_name().to_string_lossy().starts_with(TEMP_PREFIX))
                    .unwrap();
                assert_eq!(fs::read(stage.path()).unwrap(), b"data");
            }
            Step::Published | Step::PublicationSynced => {
                assert_eq!(fs::read(&original).unwrap(), b"data");
                assert_eq!(fs::read(&final_path).unwrap(), b"data");
            }
            Step::SourceRemoved => {
                assert!(!original.exists());
                assert_eq!(fs::read(&final_path).unwrap(), b"data");
            }
        }
        Ok(())
    });

    let old_identity = fixture
        .prepare(&fixture.old)
        .keys()
        .next()
        .unwrap()
        .file_identity();
    let destination = fixture.destination();
    let (moved, journal) = storage
        .relocate_reversibly(&destination.root, &destination)
        .unwrap();
    assert_ne!(moved.keys().next().unwrap().file_identity(), old_identity);
    assert_eq!(
        journal.verification(&moved),
        [Some(RelocateVerification::Recheck)]
    );
    assert_eq!(
        *steps.lock().unwrap(),
        [
            Step::RenamePayload,
            Step::FileSynced,
            Step::StagingSynced,
            Step::Published,
            Step::PublicationSynced,
            Step::SourceRemoved,
        ]
    );
    assert_eq!(fs::read_dir(fixture.new.join("nested")).unwrap().count(), 1);
}

#[test]
fn retry_resumes_after_a_partial_move() {
    let fixture = Fixture::new(vec![
        payload("nested/a"),
        payload("nested/b"),
        payload("nested/c"),
    ]);
    let storage = fixture.source();
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"aaaabbbbcccc")])
        .unwrap();
    let destination = fixture.destination();
    {
        let mut attempts = 0;
        let _hook = TestHook::install(move |step| {
            assert_eq!(step, Step::RenamePayload);
            attempts += 1;
            if attempts == 2 {
                return Err(std::io::Error::other("injected"));
            }
            Ok(())
        });
        let error = storage
            .relocate(&destination.root, &destination)
            .unwrap_err();
        assert!(error.to_string().contains("1 file(s) moved"));
        assert!(error.to_string().contains("injected"));
    }
    assert!(!fixture.old.join("nested/a").exists());
    assert_eq!(fs::read(fixture.new.join("nested/a")).unwrap(), b"aaaa");
    assert_eq!(fs::read(fixture.old.join("nested/b")).unwrap(), b"bbbb");
    assert_eq!(fs::read(fixture.old.join("nested/c")).unwrap(), b"cccc");

    storage.relocate(&destination.root, &destination).unwrap();
    storage.relocate(&destination.root, &destination).unwrap();
    assert_eq!(fs::read(fixture.new.join("nested/b")).unwrap(), b"bbbb");
    assert_eq!(fs::read(fixture.new.join("nested/c")).unwrap(), b"cccc");
    assert_eq!(fs::read_dir(&fixture.old).unwrap().count(), 0);
}

#[test]
fn retry_finishes_a_copy_interrupted_after_publication() {
    let fixture = Fixture::new(vec![payload("a")]);
    fs::write(fixture.old.join("a"), b"data").unwrap();
    let storage = fixture.source();
    let destination = fixture.destination();
    {
        let _hook = TestHook::install(|step| match step {
            Step::RenamePayload => Err(std::io::ErrorKind::CrossesDevices.into()),
            Step::Published => Err(std::io::Error::other("interrupted")),
            _ => Ok(()),
        });
        let error = storage
            .relocate(&destination.root, &destination)
            .unwrap_err();
        assert!(error.to_string().contains("0 file(s) moved"));
    }
    assert_eq!(fs::read(fixture.old.join("a")).unwrap(), b"data");
    assert_eq!(fs::read(fixture.new.join("a")).unwrap(), b"data");

    storage.relocate(&destination.root, &destination).unwrap();
    assert!(!fixture.old.join("a").exists());
    assert_eq!(fs::read(fixture.new.join("a")).unwrap(), b"data");
}

#[test]
fn fresh_reversible_move_recovers_a_copy_interrupted_after_publication() {
    recover_interrupted_copy(Step::Published, b"data");
}

#[test]
fn fresh_reversible_move_recovers_a_copy_interrupted_after_source_removal() {
    recover_interrupted_copy(Step::SourceRemoved, b"data");
}

#[test]
fn fresh_reversible_move_recovers_a_short_copy_interrupted_after_source_removal() {
    // A skipped file may still contain bytes written before it was skipped.
    recover_interrupted_copy(Step::SourceRemoved, b"da");
}

#[test]
fn fresh_reversible_move_recovers_a_short_rename_with_journaled_identity() {
    let fixture = Fixture::new(vec![payload("a"), payload("b")]);
    fs::write(fixture.old.join("a"), b"da").unwrap();
    fs::write(fixture.old.join("b"), b"next").unwrap();
    let copies = Arc::new(Mutex::new(OffLengthCopies::new()));
    let evidence = Arc::clone(&copies);
    let source = fixture.old.clone();
    let mut recovery =
        RelocateRecovery::new(OffLengthCopies::new(), move |index, identity, len| {
            assert!(
                source.join(["a", "b"][index]).exists(),
                "save rename evidence while the source still exists"
            );
            evidence.lock().unwrap().insert(index, (identity, len));
            Ok(())
        })
        .with_rename_evidence();
    let mut renames = 0;
    let hook = TestHook::install(move |step| {
        if step == Step::RenamePayload {
            renames += 1;
            if renames == 2 {
                return Err(std::io::Error::other("interrupted rename"));
            }
        }
        Ok(())
    });
    let target = fixture.destination();
    let error = fixture
        .source()
        .relocate_reversibly_with_recovery(&target.root, &target, Some(&mut recovery))
        .unwrap_err();
    assert!(error.source.to_string().contains("interrupted rename"));
    drop(hook);
    assert!(!fixture.old.join("a").exists());
    assert_eq!(fs::read(fixture.new.join("a")).unwrap(), b"da");

    let copies = std::mem::take(&mut *copies.lock().unwrap());
    let mut recovery = RelocateRecovery::new(copies, |_, _, _| panic!("unexpected evidence save"));
    let target = fixture.destination();
    fixture
        .source()
        .relocate_reversibly_with_recovery(&target.root, &target, Some(&mut recovery))
        .unwrap();
    assert_eq!(fs::read(fixture.new.join("a")).unwrap(), b"da");
    assert_eq!(fs::read(fixture.new.join("b")).unwrap(), b"next");
}

#[test]
fn full_length_rename_records_proof_and_recovers_the_destination() {
    let fixture = Fixture::new(vec![payload("a"), payload("b")]);
    fs::write(fixture.old.join("a"), b"data").unwrap();
    fs::write(fixture.old.join("b"), b"next").unwrap();
    let copies = Arc::new(Mutex::new(OffLengthCopies::new()));
    let evidence = Arc::clone(&copies);
    let source = fixture.old.clone();
    let mut recovery =
        RelocateRecovery::new(OffLengthCopies::new(), move |index, identity, len| {
            assert!(
                source.join(["a", "b"][index]).exists(),
                "rename proof must precede mutation"
            );
            evidence.lock().unwrap().insert(index, (identity, len));
            Ok(())
        })
        .with_rename_evidence();
    let mut renames = 0;
    let hook = TestHook::install(move |step| {
        if step == Step::RenamePayload {
            renames += 1;
            if renames == 2 {
                return Err(std::io::Error::other("interrupted full-length rename"));
            }
        }
        Ok(())
    });
    let target = fixture.destination();
    let error = fixture
        .source()
        .relocate_reversibly_with_recovery(&target.root, &target, Some(&mut recovery))
        .unwrap_err();
    assert!(
        error
            .source
            .to_string()
            .contains("interrupted full-length rename")
    );
    drop(hook);
    assert!(!fixture.old.join("a").exists());
    assert_eq!(fs::read(fixture.new.join("a")).unwrap(), b"data");
    assert_eq!(fs::read(fixture.old.join("b")).unwrap(), b"next");

    let proof = copies.lock().unwrap();
    let (identity, len) = proof[&0];
    let destination_id = fixture
        .prepare(&fixture.new)
        .keys()
        .next()
        .unwrap()
        .file_identity()
        .unwrap();
    assert_eq!((identity, len), (destination_id, 4));
    drop(proof);

    let copies = std::mem::take(&mut *copies.lock().unwrap());
    let mut recovery = RelocateRecovery::new(copies, |_, _, _| Ok(())).with_rename_evidence();
    let target = fixture.destination();
    fixture
        .source()
        .relocate_reversibly_with_recovery(&target.root, &target, Some(&mut recovery))
        .unwrap();
    assert_eq!(fs::read(fixture.new.join("a")).unwrap(), b"data");
    assert_eq!(fs::read(fixture.new.join("b")).unwrap(), b"next");
    assert_eq!(fs::read_dir(&fixture.old).unwrap().count(), 0);
}

#[test]
fn full_length_copy_records_proof_before_source_removal() {
    let fixture = Fixture::new(vec![payload("a")]);
    fs::write(fixture.old.join("a"), b"data").unwrap();
    let copies = Arc::new(Mutex::new(OffLengthCopies::new()));
    let evidence = Arc::clone(&copies);
    let events = Arc::new(Mutex::new(Vec::new()));
    let event_log = Arc::clone(&events);
    let source = fixture.old.join("a");
    let destination_file = fixture.new.join("a");
    let mut recovery =
        RelocateRecovery::new(OffLengthCopies::new(), move |index, identity, len| {
            assert!(source.exists(), "copy proof must precede source removal");
            let destination_present = destination_file.exists();
            if destination_present {
                assert_eq!(fs::read(&destination_file).unwrap(), b"data");
            }
            event_log
                .lock()
                .unwrap()
                .push((identity, len, destination_present));
            evidence.lock().unwrap().insert(index, (identity, len));
            Ok(())
        })
        .with_rename_evidence();
    let _hook = TestHook::install(|step| {
        if step == Step::RenamePayload {
            return Err(std::io::ErrorKind::CrossesDevices.into());
        }
        Ok(())
    });
    let target = fixture.destination();
    fixture
        .source()
        .relocate_reversibly_with_recovery(&target.root, &target, Some(&mut recovery))
        .unwrap();

    let events = events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert!(!events[0].2, "source-rename intent precedes EXDEV");
    assert!(events[1].2, "destination proof follows copy publication");
    drop(events);

    let proof = copies.lock().unwrap();
    assert_eq!(proof.len(), 1);
    let destination_id = fixture
        .prepare(&fixture.new)
        .keys()
        .next()
        .unwrap()
        .file_identity()
        .unwrap();
    assert_eq!(proof[&0], (destination_id, 4));
    assert!(!fixture.old.join("a").exists());
    assert_eq!(fs::read(fixture.new.join("a")).unwrap(), b"data");
}

fn recover_interrupted_copy(interrupt_at: Step, contents: &[u8]) {
    let fixture = Fixture::new(vec![payload("a"), payload("b")]);
    fs::write(fixture.old.join("a"), contents).unwrap();
    fs::write(fixture.old.join("b"), b"next").unwrap();
    let copies = interrupt_copy(&fixture, interrupt_at);
    assert_eq!(
        fixture.old.join("a").exists(),
        interrupt_at == Step::Published
    );
    assert_eq!(fs::read(fixture.new.join("a")).unwrap(), contents);
    assert_eq!(fs::read(fixture.old.join("b")).unwrap(), b"next");

    if interrupt_at == Step::SourceRemoved {
        assert!(!copies.is_empty(), "source removal requires durable proof");
    }
    let storage = fixture.source();
    let destination = fixture.destination();
    let mut recovery = RelocateRecovery::new(copies, |_, _, _| Ok(()));
    if contents.len() == 4 {
        // A crash before the proof callback needs journaled mode to record it before deletion.
        recovery = recovery.with_rename_evidence();
    }
    let (fresh, journal) = storage
        .relocate_reversibly_with_recovery(&destination.root, &destination, Some(&mut recovery))
        .unwrap();
    assert_eq!(
        journal.verification(&fresh),
        [
            Some(RelocateVerification::Recheck),
            Some(RelocateVerification::Renamed(4)),
        ]
    );
    assert_eq!(fs::read_dir(&fixture.old).unwrap().count(), 0);
    assert_eq!(fs::read(fixture.new.join("a")).unwrap(), contents);
    assert_eq!(fs::read(fixture.new.join("b")).unwrap(), b"next");
}

fn interrupt_copy(fixture: &Fixture, interrupt_at: Step) -> OffLengthCopies {
    let storage = fixture.source();
    let destination = fixture.destination();
    let copies = Arc::new(Mutex::new(OffLengthCopies::new()));
    let saved = Arc::clone(&copies);
    let source_path = fixture.old.join("a");
    let destination_path = fixture.new.join("a");
    let mut recovery =
        RelocateRecovery::new(OffLengthCopies::new(), move |index, identity, len| {
            assert!(source_path.exists());
            // Before simulated EXDEV this is only source-rename intent and the destination is
            // absent. Final destination proof is recorded later, after copy publication.
            if destination_path.exists() {
                assert_eq!(fs::metadata(&destination_path).unwrap().len(), len);
            }
            saved.lock().unwrap().insert(index, (identity, len));
            Ok(())
        })
        .with_rename_evidence();
    let _hook = TestHook::install(move |step| {
        if step == interrupt_at {
            Err(std::io::Error::other("interrupted copy"))
        } else if step == Step::RenamePayload {
            Err(std::io::ErrorKind::CrossesDevices.into())
        } else {
            Ok(())
        }
    });
    // A crash discards the journal and the reservations. Only saved evidence survives.
    let error = storage
        .relocate_reversibly_with_recovery(&destination.root, &destination, Some(&mut recovery))
        .unwrap_err();
    assert!(error.source.to_string().contains("interrupted copy"));
    std::mem::take(&mut *copies.lock().unwrap())
}

#[test]
fn fresh_reversible_move_rejects_replaced_off_length_copy() {
    let fixture = Fixture::new(vec![payload("a")]);
    fs::write(fixture.old.join("a"), b"da").unwrap();
    let copies = interrupt_copy(&fixture, Step::SourceRemoved);
    fs::rename(fixture.new.join("a"), fixture.new.join("original")).unwrap();
    fs::write(fixture.new.join("a"), b"xx").unwrap();
    assert_recovery_collision(&fixture, copies, b"xx");
}

#[test]
fn failed_copy_evidence_save_preserves_the_source() {
    let fixture = Fixture::new(vec![payload("a")]);
    fs::write(fixture.old.join("a"), b"da").unwrap();
    let hook = TestHook::install(|step| match step {
        Step::RenamePayload => Err(std::io::ErrorKind::CrossesDevices.into()),
        Step::SourceRemoved => panic!("the source was removed without durable evidence"),
        _ => Ok(()),
    });
    let destination = fixture.destination();
    let mut recovery = RelocateRecovery::new(OffLengthCopies::new(), |_, _, _| {
        Err(std::io::Error::other("injected evidence write failure"))
    });
    let mut error = fixture
        .source()
        .relocate_reversibly_with_recovery(&destination.root, &destination, Some(&mut recovery))
        .unwrap_err();
    assert!(
        error
            .source
            .to_string()
            .contains("injected evidence write failure")
    );
    drop(hook);
    error.journal.undo().unwrap();
    assert_eq!(fs::read(fixture.old.join("a")).unwrap(), b"da");
    assert!(!fixture.new.join("a").exists());
}

#[test]
fn fresh_reversible_move_rejects_off_length_copy_whose_length_changed() {
    let fixture = Fixture::new(vec![payload("a")]);
    fs::write(fixture.old.join("a"), b"da").unwrap();
    let copies = interrupt_copy(&fixture, Step::SourceRemoved);
    // The destination still has the recorded identity and now has the metainfo length.
    fs::write(fixture.new.join("a"), b"data").unwrap();
    assert_recovery_collision(&fixture, copies, b"data");
}

fn assert_recovery_collision(fixture: &Fixture, copies: OffLengthCopies, contents: &[u8]) {
    assert_eq!(copies.len(), 1);
    let destination = fixture.destination();
    let mut recovery = RelocateRecovery::new(copies, |_, _, _| panic!("unexpected evidence save"));
    let error = fixture
        .source()
        .relocate_reversibly_with_recovery(&destination.root, &destination, Some(&mut recovery))
        .unwrap_err();
    assert_eq!(error.source.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(fs::read(fixture.new.join("a")).unwrap(), contents);
    assert!(!fixture.old.join("a").exists());
}

#[test]
fn destination_only_full_length_leaf_requires_proof() {
    for journaled in [false, true] {
        let fixture = Fixture::new(vec![payload("a")]);
        fs::write(fixture.new.join("a"), b"else").unwrap();
        let mut recovery = RelocateRecovery::new(OffLengthCopies::new(), |_, _, _| {
            panic!("unexpected proof save")
        });
        if journaled {
            recovery = recovery.with_rename_evidence();
        }
        let target = fixture.destination();
        let error = fixture
            .source()
            .relocate_reversibly_with_recovery(&target.root, &target, Some(&mut recovery))
            .unwrap_err();
        assert_eq!(error.source.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(fs::read(fixture.new.join("a")).unwrap(), b"else");
        assert!(!fixture.old.join("a").exists());
    }
}

#[test]
fn full_length_copy_without_proof_cannot_delete_the_source() {
    let fixture = Fixture::new(vec![payload("a"), payload("b")]);
    fs::write(fixture.old.join("a"), b"data").unwrap();
    fs::write(fixture.old.join("b"), b"next").unwrap();
    let copies = interrupt_copy(&fixture, Step::Published);
    let source_id = fixture
        .prepare(&fixture.old)
        .keys()
        .next()
        .unwrap()
        .file_identity()
        .unwrap();
    let destination_id = fixture
        .prepare(&fixture.new)
        .keys()
        .next()
        .unwrap()
        .file_identity()
        .unwrap();
    // Simulated EXDEV leaves source-rename intent, not proof for the copied destination.
    assert_eq!(copies[&0], (source_id, 4));
    assert_ne!(copies[&0].0, destination_id);
    assert_eq!(fs::read(fixture.old.join("a")).unwrap(), b"data");
    assert_eq!(fs::read(fixture.new.join("a")).unwrap(), b"data");

    // Content equality explains the copy, but legacy recovery cannot delete the last source
    // without proof. Both copies must remain byte-for-byte intact.
    let mut recovery = RelocateRecovery::new(copies, |_, _, _| panic!("proofless source removal"));
    let target = fixture.destination();
    let error = fixture
        .source()
        .relocate_reversibly_with_recovery(&target.root, &target, Some(&mut recovery))
        .unwrap_err();
    assert_eq!(error.source.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(fs::read(fixture.old.join("a")).unwrap(), b"data");
    assert_eq!(fs::read(fixture.new.join("a")).unwrap(), b"data");
    assert_eq!(fs::read(fixture.old.join("b")).unwrap(), b"next");
}

#[test]
fn retry_recognizes_a_short_source_that_was_already_copied() {
    let fixture = Fixture::new(vec![payload("a"), payload("b")]);
    fs::write(fixture.old.join("a"), b"ab").unwrap();
    fs::write(fixture.old.join("b"), b"data").unwrap();
    let storage = fixture.source();
    let destination = fixture.destination();
    {
        let mut attempts = 0;
        let _hook = TestHook::install(move |step| {
            if step == Step::RenamePayload {
                attempts += 1;
                if attempts == 2 {
                    return Err(std::io::Error::other("injected"));
                }
                return Err(std::io::ErrorKind::CrossesDevices.into());
            }
            Ok(())
        });
        assert!(storage.relocate(&destination.root, &destination).is_err());
    }
    assert!(!fixture.old.join("a").exists());
    assert_eq!(fs::read(fixture.new.join("a")).unwrap(), b"ab");
    let (fresh, journal) = storage
        .relocate_reversibly(&destination.root, &destination)
        .unwrap();
    assert_eq!(
        journal.verification(&fresh),
        [
            Some(RelocateVerification::Recheck),
            Some(RelocateVerification::Renamed(4)),
        ]
    );
    assert_eq!(fs::read(fixture.new.join("b")).unwrap(), b"data");
}

#[test]
fn copy_refuses_to_remove_a_source_that_changed_length() {
    let fixture = Fixture::new(vec![payload("a")]);
    let original = fixture.old.join("a");
    fs::write(&original, b"data").unwrap();
    let storage = fixture.source();
    let source_to_change = original.clone();
    let _hook = TestHook::install(move |step| match step {
        Step::RenamePayload => Err(std::io::ErrorKind::CrossesDevices.into()),
        Step::FileSynced => fs::OpenOptions::new()
            .write(true)
            .open(&source_to_change)?
            .set_len(3),
        _ => panic!("must stop before {step:?}"),
    });
    let destination = fixture.destination();
    assert_eq!(
        storage
            .relocate(&destination.root, &destination)
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::InvalidData
    );
    assert_eq!(fs::read(original).unwrap(), b"dat");
    assert_eq!(fs::read_dir(&fixture.new).unwrap().count(), 0);
}

#[test]
fn existing_different_file_is_never_overwritten() {
    let fixture = Fixture::new(vec![payload("a")]);
    fs::write(fixture.old.join("a"), b"data").unwrap();
    fs::write(fixture.new.join("a"), b"else").unwrap();
    let storage = fixture.source();
    let destination = fixture.destination();
    let failure = storage
        .relocate_with_journal(&destination.root, &destination)
        .unwrap_err();
    assert_eq!(failure.source.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(
        failure.journal.verification(&destination),
        [Some(RelocateVerification::Recheck)]
    );
    assert_eq!(fs::read(fixture.old.join("a")).unwrap(), b"data");
    assert_eq!(fs::read(fixture.new.join("a")).unwrap(), b"else");
}

#[test]
fn adoption_and_duplicates_behind_padding_require_verification() {
    let fixture = Fixture::new(vec![
        LayoutFile {
            pad: true,
            ..payload("padding")
        },
        payload("duplicate"),
        payload("adopted"),
        payload("missing"),
        payload("short"),
    ]);
    fs::write(fixture.old.join("duplicate"), b"same").unwrap();
    fs::write(fixture.new.join("duplicate"), b"same").unwrap();
    fs::write(fixture.new.join("adopted"), b"away").unwrap();
    fs::write(fixture.old.join("short"), b"ok").unwrap();
    let storage = fixture.source();
    let destination = fixture.destination();
    let (moved, mut journal) = storage
        .relocate_reversibly(&destination.root, &destination)
        .unwrap();
    use RelocateVerification::{Missing, Recheck, Renamed};
    assert_eq!(
        journal.verification(&moved),
        [
            None,
            Some(Recheck),
            Some(Recheck),
            Some(Missing),
            Some(Renamed(2))
        ]
    );
    let restored = journal.undo().unwrap();
    assert_eq!(
        restored.relocation_verification(),
        [
            None,
            Some(Recheck),
            Some(Missing),
            Some(Missing),
            Some(Recheck)
        ]
    );
    assert_eq!(fs::read(fixture.new.join("duplicate")).unwrap(), b"same");
    assert_eq!(fs::read(fixture.new.join("adopted")).unwrap(), b"away");
}

#[test]
fn a_replacement_before_fresh_binding_has_no_rename_evidence() {
    let fixture = Fixture::new(vec![payload("a"), payload("b")]);
    fs::write(fixture.old.join("a"), b"data").unwrap();
    fs::write(fixture.old.join("b"), b"next").unwrap();
    let storage = fixture.source();
    let destination = fixture.destination();
    let new = fixture.new.clone();
    let mut renames = 0;
    let _hook = TestHook::install(move |step| {
        assert_eq!(step, Step::RenamePayload);
        renames += 1;
        if renames == 2 {
            fs::rename(new.join("a"), new.join("original"))?;
            fs::write(new.join("a"), b"else")?;
        }
        Ok(())
    });
    let (moved, journal) = storage
        .relocate_reversibly(&destination.root, &destination)
        .unwrap();
    use RelocateVerification::{Recheck, Renamed};
    assert_eq!(
        journal.verification(&moved),
        [Some(Recheck), Some(Renamed(4))]
    );
    assert_eq!(fs::read(fixture.new.join("a")).unwrap(), b"else");
}

#[test]
fn same_length_overwrite_after_rename_requires_verification() {
    let fixture = Fixture::new(vec![payload("a"), payload("b")]);
    fs::write(fixture.old.join("a"), b"data").unwrap();
    fs::write(fixture.old.join("b"), b"next").unwrap();
    let storage = fixture.source();
    let destination = fixture.destination();
    let (fresh, journal) = storage
        .relocate_reversibly(&destination.root, &destination)
        .unwrap();
    use RelocateVerification::{Recheck, Renamed};
    assert_eq!(
        journal.verification(&fresh),
        [Some(Renamed(4)), Some(Renamed(4))]
    );

    let path = fixture.new.join("a");
    fs::write(&path, b"else").unwrap();
    fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(UNIX_EPOCH + Duration::from_secs(1_700_000_000))
        .unwrap();
    assert_eq!(
        journal.verification(&fresh),
        [Some(Recheck), Some(Renamed(4))]
    );
}

#[test]
fn no_replace_rename_refuses_a_file_created_after_the_initial_check() {
    let fixture = Fixture::new(vec![payload("a")]);
    fs::write(fixture.old.join("a"), b"data").unwrap();
    let storage = fixture.source();
    let destination = fixture.destination();
    let new_file = fixture.new.join("a");
    let _hook = TestHook::install(move |step| {
        assert_eq!(step, Step::RenamePayload);
        fs::write(&new_file, b"else")
    });
    assert_eq!(
        storage
            .relocate(&destination.root, &destination)
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::AlreadyExists
    );
    assert_eq!(fs::read(fixture.old.join("a")).unwrap(), b"data");
    assert_eq!(fs::read(fixture.new.join("a")).unwrap(), b"else");
}

#[cfg(unix)]
#[test]
fn destination_symlink_is_refused_even_after_reservation() {
    use std::os::unix::fs::symlink;

    let fixture = Fixture::new(vec![payload("nested/a")]);
    fs::create_dir(fixture.old.join("nested")).unwrap();
    fs::write(fixture.old.join("nested/a"), b"data").unwrap();
    let storage = fixture.source();
    let destination = fixture.destination();
    let unrelated = fixture.new.with_file_name("unrelated");
    fs::create_dir(&unrelated).unwrap();
    symlink(&unrelated, fixture.new.join("nested")).unwrap();

    assert!(storage.relocate(&destination.root, &destination).is_err());
    assert_eq!(fs::read(fixture.old.join("nested/a")).unwrap(), b"data");
    assert_eq!(fs::read_dir(unrelated).unwrap().count(), 0);
}
