use super::super::{PayloadMove, RelocateAction, RelocateVerification};
use super::{Fixture, Step, TestHook, payload};
use std::fs;
use std::path::Path;

#[test]
fn rollback_keeps_adopted_payload_and_replays_the_journal_in_reverse() {
    let fixture = Fixture::new(vec![
        payload("created/deeper/a"),
        payload("existing/own"),
        payload("existing/b"),
        payload("later/stop"),
    ]);
    for (path, name, data) in [
        (&fixture.old, "created/deeper/a", b"aaaa"),
        (&fixture.new, "existing/own", b"user"),
        (&fixture.old, "existing/b", b"bbbb"),
        (&fixture.old, "later/stop", b"stop"),
    ] {
        let file = path.join(name);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, data).unwrap();
    }
    let storage = fixture.source();
    let destination = fixture.destination();
    let adopted_id = destination.keys().nth(1).unwrap().file_identity().unwrap();
    let renamed_id = fixture
        .prepare(&fixture.old)
        .keys()
        .next()
        .unwrap()
        .file_identity()
        .unwrap();
    let mut failure = {
        let mut attempts = 0;
        let _hook = TestHook::install(move |step| {
            if step == Step::RenamePayload {
                attempts += 1;
                match attempts {
                    2 => return Err(std::io::ErrorKind::CrossesDevices.into()),
                    3 => return Err(std::io::Error::other("injected forward failure")),
                    _ => {}
                }
            }
            Ok(())
        });
        storage
            .relocate_with_journal(&destination.root, &destination)
            .unwrap_err()
    };

    assert!(failure.source.to_string().contains("3 file(s) moved"));
    assert!(matches!(
        failure.journal.actions.as_slice(),
        [
            RelocateAction::CreatedDir { path: parent, .. },
            RelocateAction::CreatedDir { path: child, .. },
            RelocateAction::Renamed { file: PayloadMove { index: 0, .. }, .. },
            RelocateAction::AdoptedExisting { index: 1 },
            RelocateAction::Copied { file: PayloadMove { index: 2, .. }, destination_owned: true },
        ] if parent == Path::new("created") && child == Path::new("created/deeper")
    ));
    assert_eq!(
        failure.journal.verification(&fixture.destination()),
        [
            Some(RelocateVerification::Recheck),
            Some(RelocateVerification::Recheck),
            Some(RelocateVerification::Recheck),
            Some(RelocateVerification::Missing),
        ]
    );
    let restored = failure.journal.undo().unwrap();
    assert_eq!(
        restored.relocation_verification(),
        [
            Some(RelocateVerification::Recheck),
            Some(RelocateVerification::Missing),
            Some(RelocateVerification::Recheck),
            Some(RelocateVerification::Recheck),
        ]
    );
    assert_eq!(
        restored.keys().next().unwrap().file_identity(),
        Some(renamed_id)
    );
    assert_eq!(
        fs::read(fixture.old.join("created/deeper/a")).unwrap(),
        b"aaaa"
    );
    assert_eq!(fs::read(fixture.old.join("existing/b")).unwrap(), b"bbbb");
    assert_eq!(fs::read(fixture.old.join("later/stop")).unwrap(), b"stop");
    assert!(!fixture.old.join("existing/own").exists());
    assert_eq!(fs::read(fixture.new.join("existing/own")).unwrap(), b"user");
    assert_eq!(
        fixture.destination().keys().nth(1).unwrap().file_identity(),
        Some(adopted_id)
    );
    assert!(!fixture.new.join("created").exists());
    assert!(!fixture.new.join("later").exists());
    assert_eq!(
        fs::read_dir(fixture.new.join("existing")).unwrap().count(),
        1
    );
}

#[test]
fn rollback_retries_a_copy_after_publication_and_removal() {
    let fixture = Fixture::new(vec![
        payload("copied/a"),
        payload("renamed/b"),
        payload("stop"),
    ]);
    for (path, data) in [
        ("copied/a", b"aaaa"),
        ("renamed/b", b"bbbb"),
        ("stop", b"stop"),
    ] {
        let file = fixture.old.join(path);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, data).unwrap();
    }
    let storage = fixture.source();
    let destination = fixture.destination();
    let mut journal = {
        let mut attempts = 0;
        let _hook = TestHook::install(move |step| {
            if step == Step::RenamePayload {
                attempts += 1;
                match attempts {
                    1 => return Err(std::io::ErrorKind::CrossesDevices.into()),
                    3 => return Err(std::io::Error::other("injected forward failure")),
                    _ => {}
                }
            }
            Ok(())
        });
        storage
            .relocate_with_journal(&destination.root, &destination)
            .unwrap_err()
            .journal
    };
    fs::write(fixture.new.join("renamed/unrelated"), b"keep").unwrap();

    {
        let home = fixture.old.join("copied/a");
        let away = fixture.new.join("copied/a");
        let _hook = TestHook::install(move |step| match step {
            Step::FileSynced | Step::StagingSynced => {
                assert!(!home.exists());
                assert_eq!(fs::read(&away).unwrap(), b"aaaa");
                Ok(())
            }
            Step::Published => {
                assert_eq!(fs::read(&home).unwrap(), b"aaaa");
                assert_eq!(fs::read(&away).unwrap(), b"aaaa");
                Err(std::io::Error::other("interrupted rollback publication"))
            }
            Step::RenamePayload => Ok(()),
            _ => panic!("must stop before {step:?}"),
        });
        assert!(
            journal
                .undo()
                .unwrap_err()
                .to_string()
                .contains("interrupted rollback publication")
        );
    }
    assert_eq!(fs::read(fixture.old.join("renamed/b")).unwrap(), b"bbbb");
    assert!(!fixture.new.join("renamed/b").exists());
    assert_eq!(
        fs::read(fixture.new.join("renamed/unrelated")).unwrap(),
        b"keep"
    );
    let restored_id = fixture
        .prepare(&fixture.old)
        .keys()
        .next()
        .unwrap()
        .file_identity();

    {
        let _hook = TestHook::install(|step| {
            assert_eq!(step, Step::SourceRemoved);
            Err(std::io::Error::other("interrupted rollback removal"))
        });
        assert!(
            journal
                .undo()
                .unwrap_err()
                .to_string()
                .contains("interrupted rollback removal")
        );
    }
    assert!(!fixture.new.join("copied/a").exists());
    for _ in 0..2 {
        let restored = journal.undo().unwrap();
        assert_eq!(restored.keys().next().unwrap().file_identity(), restored_id);
        assert_eq!(fs::read(fixture.old.join("copied/a")).unwrap(), b"aaaa");
        assert!(!fixture.new.join("copied").exists());
    }
}

#[test]
fn rollback_unpublishes_a_copy_interrupted_before_source_removal() {
    let fixture = Fixture::new(vec![payload("nested/a")]);
    fs::create_dir(fixture.old.join("nested")).unwrap();
    fs::write(fixture.old.join("nested/a"), b"data").unwrap();
    let storage = fixture.source();
    let destination = fixture.destination();
    let original_id = fixture
        .prepare(&fixture.old)
        .keys()
        .next()
        .unwrap()
        .file_identity();
    let mut journal = {
        let _hook = TestHook::install(|step| match step {
            Step::RenamePayload => Err(std::io::ErrorKind::CrossesDevices.into()),
            Step::Published => Err(std::io::Error::other("interrupted forward publication")),
            _ => Ok(()),
        });
        storage
            .relocate_with_journal(&destination.root, &destination)
            .unwrap_err()
            .journal
    };
    assert_eq!(fs::read(fixture.new.join("nested/a")).unwrap(), b"data");
    let restored = journal.undo().unwrap();
    assert_eq!(restored.keys().next().unwrap().file_identity(), original_id);
    assert_eq!(fs::read(fixture.old.join("nested/a")).unwrap(), b"data");
    assert!(!fixture.new.join("nested").exists());
}

#[test]
fn rollback_restores_a_removed_duplicate_without_moving_the_existing_destination() {
    let fixture = Fixture::new(vec![payload("duplicate"), payload("stop")]);
    fs::write(fixture.old.join("duplicate"), b"data").unwrap();
    fs::write(fixture.new.join("duplicate"), b"data").unwrap();
    fs::write(fixture.old.join("stop"), b"stop").unwrap();
    let storage = fixture.source();
    let destination = fixture.destination();
    let existing_id = destination.keys().next().unwrap().file_identity();
    let mut journal = {
        let _hook = TestHook::install(|step| {
            assert_eq!(step, Step::RenamePayload);
            Err(std::io::Error::other("injected forward failure"))
        });
        storage
            .relocate_with_journal(&destination.root, &destination)
            .unwrap_err()
            .journal
    };
    assert!(!fixture.old.join("duplicate").exists());
    let restored = journal.undo().unwrap();
    assert_ne!(restored.keys().next().unwrap().file_identity(), existing_id);
    assert_eq!(fs::read(fixture.old.join("duplicate")).unwrap(), b"data");
    assert_eq!(fs::read(fixture.new.join("duplicate")).unwrap(), b"data");
    assert_eq!(
        fixture.destination().keys().next().unwrap().file_identity(),
        existing_id
    );
}
