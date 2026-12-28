#![allow(clippy::unwrap_used)]

use std::collections::HashMap;
use std::ffi::OsStr;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};

use super::*;
use crate::bound::link::Link;
use crate::bound::{
    Access, BoundFilePool, BoundFileStorage, PayloadRemoval, RemovalAttempt, RemovalEvidence,
};
use crate::layout::SymlinkTarget;
use crate::{LayoutFile, Storage, StorageLayout};

fn recorder() -> (OutputMutationTracker, Arc<Mutex<Vec<OutputMutationEvent>>>) {
    let events = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&events);
    let tracker = OutputMutationTracker::new(move |event| {
        captured.lock().unwrap().push(event);
    });
    (tracker, events)
}

fn scopes(root: &SaveDirectory, paths: &[&str]) -> Vec<OutputMutationScope> {
    paths
        .iter()
        .map(|path| root.mutation_scope(Some(Path::new(path))))
        .collect()
}

#[test]
fn finish_carries_fresh_old_and_new_observations() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(temp.path().join("old"), b"payload").unwrap();
    let (tracker, events) = recorder();
    let root = SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
        .unwrap();
    let guard = tracker.guard(scopes(&root, &["old", "new"])).unwrap();
    std::fs::rename(temp.path().join("old"), temp.path().join("new")).unwrap();
    guard.finish(OutputMutationOutcome::Applied).unwrap();

    let events = events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].phase, OutputMutationPhase::Begin);
    assert_eq!(
        events[1].phase,
        OutputMutationPhase::Finish(OutputMutationOutcome::Applied)
    );
    assert_eq!(events[0].mutation_id, events[1].mutation_id);
    assert_eq!(events[0].generation, 1);
    assert_eq!(events[1].generation, 2);
    assert!(events.iter().all(|event| event.observations_current));
    assert!(events.iter().all(|event| event.active_mutations == 1));
    assert!(
        events[0].scopes[0]
            .observation
            .as_ref()
            .unwrap()
            .entry()
            .is_some()
    );
    assert!(
        events[1].scopes[0]
            .observation
            .as_ref()
            .unwrap()
            .entry()
            .is_none()
    );
    assert!(
        events[1].scopes[1]
            .observation
            .as_ref()
            .unwrap()
            .entry()
            .is_some()
    );
}

#[test]
fn drop_finishes_uncertain_without_a_post_observation() {
    let temp = tempfile::tempdir().unwrap();
    let (tracker, events) = recorder();
    let root = SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
        .unwrap();
    let guard = tracker.guard(scopes(&root, &["missing"])).unwrap();
    let mutation_id = events.lock().unwrap()[0].mutation_id;
    drop(guard);

    let events = events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].mutation_id, mutation_id);
    assert_eq!(
        events[1].phase,
        OutputMutationPhase::Finish(OutputMutationOutcome::Uncertain)
    );
    assert!(!events[1].observations_current);
    assert!(
        events[1]
            .scopes
            .iter()
            .all(|scope| scope.observation.is_none())
    );
}

#[test]
fn uncertain_finish_blocks_mutation_until_recovery() {
    let temp = tempfile::tempdir().unwrap();
    let (tracker, events) = recorder();
    let root = SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
        .unwrap();
    let guard = tracker.guard(scopes(&root, &["payload"])).unwrap();
    drop(guard);
    assert!(tracker.is_frozen());
    assert_eq!(tracker.generation(), 2);
    assert!(tracker.guard(scopes(&root, &["payload"])).is_err());
    assert_eq!(events.lock().unwrap().len(), 2);

    let token = tracker.recovery_token();
    assert!(tracker.mark_recovered(token));
    assert!(!tracker.is_frozen());
    assert_eq!(tracker.generation(), 2);
    let guard = tracker.guard(scopes(&root, &["payload"])).unwrap();
    guard.finish(OutputMutationOutcome::Applied).unwrap();
    assert_eq!(tracker.generation(), 4);
    assert_paired(&events.lock().unwrap());
}

#[test]
fn atomic_freeze_stops_first_guard_and_invalidates_old_tokens() {
    let temp = tempfile::tempdir().unwrap();
    let (tracker, events) = recorder();
    let root = SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
        .unwrap();
    let stale = tracker.recovery_token();
    assert_eq!(stale.generation(), 0);

    tracker.freeze();
    assert!(tracker.is_frozen());
    assert_eq!(tracker.generation(), 1);
    assert!(tracker.guard(scopes(&root, &["payload"])).is_err());
    assert!(events.lock().unwrap().is_empty());
    assert!(!tracker.mark_recovered(stale));
    assert!(tracker.is_frozen());

    let current: crate::OutputRecoveryToken = tracker.recovery_token();
    assert!(tracker.mark_recovered(current));
    assert!(!tracker.is_frozen());
    assert_eq!(tracker.generation(), 1);
    let guard = tracker.guard(scopes(&root, &["payload"])).unwrap();
    guard.finish(OutputMutationOutcome::Applied).unwrap();
    assert_eq!(events.lock().unwrap().len(), 2);
}

#[test]
fn active_mutation_rejects_recovery_even_with_current_token() {
    let temp = tempfile::tempdir().unwrap();
    let (tracker, _) = recorder();
    let root = SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
        .unwrap();
    let guard = tracker.guard(scopes(&root, &["payload"])).unwrap();
    let token = tracker.recovery_token();
    assert!(!tracker.mark_recovered(token));

    drop(guard);
    assert!(tracker.is_frozen());
    let token = tracker.recovery_token();
    assert!(tracker.mark_recovered(token));
    assert!(!tracker.is_frozen());
}

#[test]
fn newer_uncertain_finish_invalidates_recovery_token() {
    let temp = tempfile::tempdir().unwrap();
    let (tracker, _) = recorder();
    let root = SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
        .unwrap();
    let stale = tracker.recovery_token();
    let guard = tracker.guard(scopes(&root, &["payload"])).unwrap();
    drop(guard);

    assert!(!tracker.mark_recovered(stale));
    assert!(tracker.is_frozen());
    assert_eq!(tracker.generation(), 2);
}

#[test]
fn freeze_racing_recovery_restores_the_new_freeze() {
    let temp = tempfile::tempdir().unwrap();
    let (tracker, events) = recorder();
    let root = SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
        .unwrap();
    let guard = tracker.guard(scopes(&root, &["payload"])).unwrap();
    drop(guard);
    let token = tracker.recovery_token();
    assert_eq!(token.generation(), 2);

    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let worker_tracker = tracker.clone();
    let worker = std::thread::spawn(move || {
        RECOVERY_HOOK.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                started_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            }));
        });
        let result = worker_tracker.mark_recovered(token);
        RECOVERY_HOOK.with(|hook| *hook.borrow_mut() = None);
        result
    });

    started_rx.recv().unwrap();
    // This does not acquire the emission mutex held by mark_recovered.
    tracker.freeze();
    assert!(tracker.is_frozen());
    assert_eq!(tracker.generation(), 3);
    release_tx.send(()).unwrap();

    assert!(!worker.join().unwrap());
    assert!(tracker.is_frozen());
    assert_eq!(tracker.generation(), 3);
    assert!(tracker.guard(scopes(&root, &["payload"])).is_err());
    assert_eq!(events.lock().unwrap().len(), 2);
}

#[test]
fn freeze_is_rechecked_after_the_pre_walk() {
    let temp = tempfile::tempdir().unwrap();
    let (tracker, events) = recorder();
    let root = SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
        .unwrap();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let worker_tracker = tracker.clone();
    let worker_scopes = scopes(&root, &["payload"]);
    let worker = std::thread::spawn(move || {
        OBSERVATION_HOOK.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                started_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            }));
        });
        let result = worker_tracker.guard(worker_scopes);
        OBSERVATION_HOOK.with(|hook| *hook.borrow_mut() = None);
        result
    });
    started_rx.recv().unwrap();
    let guard = tracker.guard(scopes(&root, &["other"])).unwrap();
    drop(guard);
    assert!(tracker.is_frozen());
    release_tx.send(()).unwrap();
    assert!(worker.join().unwrap().is_err());
    assert_eq!(events.lock().unwrap().len(), 2);
}

#[test]
fn in_memory_invalidation_does_not_freeze_local_tracker() {
    let temp = tempfile::tempdir().unwrap();
    let (tracker, events) = recorder();
    let guard = tracker.guard_uncertain(vec![OutputMutationScope::whole_root(
        temp.path(),
        temp.path(),
    )]);
    guard.finish_uncertain();
    assert!(!tracker.is_frozen());

    let events = events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(
        events[1].phase,
        OutputMutationPhase::Finish(OutputMutationOutcome::Invalidated)
    );
    assert!(!events[1].observations_current);
    assert!(events[1].scopes[0].observation.is_none());
    assert!(events[0].scopes[0].observation.is_none());
    drop(events);

    let guard = tracker
        .guard(vec![OutputMutationScope::whole_root(
            temp.path(),
            temp.path(),
        )])
        .unwrap();
    guard.finish(OutputMutationOutcome::Applied).unwrap();
    assert!(!tracker.is_frozen());
}

#[test]
fn empty_guard_outcome_comes_from_permit_not_observations() {
    for (in_memory, expected, frozen, observations_current) in [
        (true, OutputMutationOutcome::Invalidated, false, false),
        (false, OutputMutationOutcome::Uncertain, true, true),
    ] {
        let (tracker, events) = recorder();
        if in_memory {
            drop(tracker.guard_uncertain(Vec::new()));
        } else {
            drop(tracker.guard(Vec::new()).unwrap());
        }

        assert_eq!(tracker.is_frozen(), frozen);
        let events = events.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert!(events.iter().all(|event| event.scopes.is_empty()));
        assert_eq!(events[1].phase, OutputMutationPhase::Finish(expected));
        assert_eq!(events[1].observations_current, observations_current);
    }
}

#[test]
fn overlapping_post_walk_cannot_publish_stale_observations() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(temp.path().join("payload"), b"payload").unwrap();
    let (tracker, events) = recorder();
    let root = SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
        .unwrap();
    let first = tracker.guard(scopes(&root, &["payload"])).unwrap();

    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let thread_tracker = tracker.clone();
    let thread_scopes = scopes(&root, &["payload"]);
    let worker = std::thread::spawn(move || {
        let calls = AtomicUsize::new(0);
        OBSERVATION_HOOK.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                if calls.fetch_add(1, Ordering::SeqCst) == 1 {
                    started_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                }
            }));
        });
        let second = thread_tracker.guard(thread_scopes).unwrap();
        second.finish(OutputMutationOutcome::Applied).unwrap();
        OBSERVATION_HOOK.with(|hook| *hook.borrow_mut() = None);
    });

    started_rx.recv().unwrap();
    first.finish(OutputMutationOutcome::Applied).unwrap();
    release_tx.send(()).unwrap();
    worker.join().unwrap();

    let events = events.lock().unwrap();
    assert_eq!(events.len(), 4);
    assert_eq!(events[0].phase, OutputMutationPhase::Begin);
    assert_eq!(events[1].phase, OutputMutationPhase::Begin);
    assert_eq!(events[2].mutation_id, events[0].mutation_id);
    assert_eq!(events[3].mutation_id, events[1].mutation_id);
    assert_eq!(events[1].active_mutations, 2);
    assert!(!events[1].observations_current);
    assert_eq!(events[2].active_mutations, 2);
    assert!(!events[2].observations_current);
    assert_eq!(events[3].active_mutations, 1);
    assert!(
        !events[3].observations_current,
        "a post-walk overlapped by another Finish is only a hint"
    );
    drop(events);
    assert!(!tracker.is_frozen());
}

#[test]
fn independent_trackers_have_unique_mutation_ids_and_local_generations() {
    let temp = tempfile::tempdir().unwrap();
    let (first, first_events) = recorder();
    let (second, second_events) = recorder();
    let scope = || OutputMutationScope::whole_root(temp.path(), temp.path());
    let first_guard = first.guard(vec![scope()]).unwrap();
    let second_guard = second.guard(vec![scope()]).unwrap();

    let first_id = first_events.lock().unwrap()[0].mutation_id;
    let second_id = second_events.lock().unwrap()[0].mutation_id;
    assert_ne!(first_id, second_id);
    assert_eq!(first.generation(), 1);
    assert_eq!(second.generation(), 1);
    first_guard.finish(OutputMutationOutcome::Applied).unwrap();
    second_guard.finish(OutputMutationOutcome::Applied).unwrap();
}

#[test]
fn read_only_observation_does_not_advance_generation() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(temp.path().join("payload"), b"payload").unwrap();
    let (tracker, _) = recorder();
    let root = SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
        .unwrap();
    assert_eq!(root.stat(Path::new("payload")).unwrap().unwrap().len, 7);
    let mut probe = ClaimProbe::default();
    probe
        .observe(temp.path(), temp.path(), Some(Path::new("payload")))
        .unwrap();
    assert_eq!(tracker.generation(), 0);
}

fn assert_paired(events: &[OutputMutationEvent]) {
    let mut active = HashMap::new();
    for (index, event) in events.iter().enumerate() {
        assert_eq!(event.generation, index as u64 + 1);
        match event.phase {
            OutputMutationPhase::Begin => {
                assert!(active.insert(event.mutation_id, event.generation).is_none());
            }
            OutputMutationPhase::Finish(_) => {
                assert_eq!(
                    active.remove(&event.mutation_id),
                    Some(event.generation - 1)
                );
            }
        }
    }
    assert!(active.is_empty());
}

#[test]
fn tracked_root_creation_emits_whole_root_begin_and_finish() {
    let temp = tempfile::tempdir().unwrap();
    let (tracker, events) = recorder();
    let root = temp.path().join("missing").join("root");
    let bound =
        SaveDirectory::open_within_tracked(&root, Some(temp.path()), true, Some(tracker.clone()))
            .unwrap();
    assert!(root.is_dir());
    assert_eq!(bound.path(), root);

    let events = events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_paired(&events);
    assert!(events.iter().all(|event| event.scopes.len() == 1));
    assert!(
        events
            .iter()
            .all(|event| event.scopes[0].scope.relative.is_none())
    );
    assert!(
        events[0].scopes[0]
            .observation
            .as_ref()
            .unwrap()
            .entry()
            .is_none()
    );
    let observation = events[1].scopes[0].observation.as_ref().unwrap();
    let (identity, suffix) = observation.locations().last().unwrap();
    assert_eq!(identity, bound.identity());
    assert!(suffix.is_empty());
}

#[test]
fn create_and_part_publication_emit_real_scoped_events() {
    let temp = tempfile::tempdir().unwrap();
    let (tracker, events) = recorder();
    let root = SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
        .unwrap();
    let layout = StorageLayout::new(
        vec![LayoutFile {
            path: PathBuf::from("folder/payload"),
            length: 0,
            pad: false,
        }],
        1,
    )
    .unwrap();
    let prepared = layout.output_path_keys_in_partial(&root).unwrap();
    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));
    storage.create_empty_file(0).unwrap();
    storage.publish_verified_files(&[0]).unwrap();
    assert_eq!(storage.file_stat(0).unwrap().unwrap().len, 0);
    let generation = tracker.generation();
    storage.file_stat(0).unwrap();
    assert_eq!(tracker.generation(), generation);

    let events = events.lock().unwrap();
    assert_paired(&events);
    assert!(
        events.iter().any(|event| {
            event.phase == OutputMutationPhase::Begin
                && event
                    .scopes
                    .iter()
                    .any(|scope| scope.scope.relative.as_deref() == Some(Path::new("folder")))
        }),
        "parent creation was not reported: {events:?}"
    );
    assert!(
        events.iter().any(|event| {
            event.phase == OutputMutationPhase::Begin
                && event.scopes.iter().any(|scope| {
                    scope.scope.relative.as_deref() == Some(Path::new("folder/payload.part"))
                })
        }),
        "partial creation was not reported: {events:?}"
    );
    let publication = events
        .iter()
        .find(|event| event.phase == OutputMutationPhase::Begin && event.scopes.len() == 2)
        .expect("logical/.part publication scopes");
    assert_eq!(
        publication.scopes[0].scope.relative.as_deref(),
        Some(Path::new("folder/payload.part"))
    );
    assert_eq!(
        publication.scopes[1].scope.relative.as_deref(),
        Some(Path::new("folder/payload"))
    );
}

#[test]
fn failed_create_durability_clears_early_identity_before_cleanup() {
    let temp = tempfile::tempdir().unwrap();
    let (tracker, events) = recorder();
    let root = SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
        .unwrap();
    let layout = StorageLayout::new(
        vec![LayoutFile {
            path: PathBuf::from("payload"),
            length: 0,
            pad: false,
        }],
        1,
    )
    .unwrap();
    let prepared = layout.output_path_keys_in(&root).unwrap();
    let key = prepared.keys().next().unwrap().clone();
    let mut directories = Default::default();
    let result = root.create_file_synced_with_publication(
        Path::new("payload"),
        &mut directories,
        |_| Ok(()),
        |_| Err(io::Error::other("injected directory sync failure")),
        |info| {
            key.identity.publish_creating(info.identity);
        },
        || key.identity.clear(),
    );
    assert!(result.is_err());
    assert!(!temp.path().join("payload").exists());
    assert!(key.file_identity().is_none());

    let events = events.lock().unwrap();
    assert_eq!(events.len(), 4);
    assert_paired(&events);
    assert!(
        events[3].scopes[0]
            .observation
            .as_ref()
            .unwrap()
            .entry()
            .is_none()
    );
}

#[test]
fn early_identity_does_not_bypass_creation_serialization() {
    let temp = tempfile::tempdir().unwrap();
    let (tracker, _) = recorder();
    let root = SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker)).unwrap();
    let layout = StorageLayout::new(
        vec![LayoutFile {
            path: PathBuf::from("payload"),
            length: 0,
            pad: false,
        }],
        1,
    )
    .unwrap();
    let prepared = layout.output_path_keys_in(&root).unwrap();
    let key = prepared.keys().next().unwrap().clone();

    std::thread::scope(|scope| {
        let mut creation = prepared.creation.lock().unwrap();
        let (started_tx, started_rx) = mpsc::channel();
        let (result_tx, result_rx) = mpsc::channel();
        let mut spawned = false;
        let result = root.create_file_synced_with_publication(
            Path::new("payload"),
            &mut creation.directories,
            |_| Ok(()),
            |_| {
                if !spawned {
                    spawned = true;
                    let prepared = &prepared;
                    let started_tx = started_tx.clone();
                    let result_tx = result_tx.clone();
                    scope.spawn(move || {
                        started_tx.send(()).unwrap();
                        let result = prepared.open_file(0, Access::Write).map(|_| ());
                        result_tx.send(result).unwrap();
                    });
                    started_rx.recv().unwrap();
                    assert!(result_rx.try_recv().is_err());
                }
                Ok(())
            },
            |info| {
                key.identity.publish_creating(info.identity);
            },
            || key.identity.clear(),
        );
        assert!(result.is_ok());
        key.identity.mark_durable();
        drop(creation);
        assert!(result_rx.recv().unwrap().is_ok());
    });
    assert!(key.identity.is_durable());
}

#[test]
fn tracked_payload_removal_emits_fresh_absence() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(temp.path().join("payload"), b"payload").unwrap();
    let (tracker, events) = recorder();
    let root = SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
        .unwrap();
    let evidence = root
        .removal_entry_evidence(Path::new("payload"))
        .unwrap()
        .unwrap();
    let mut removal = PayloadRemoval::new(&root, &[], RemovalAttempt::Live);
    removal
        .remove(Path::new("payload"), Some(evidence), true)
        .unwrap();
    removal.sync().unwrap();

    let events = events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_paired(&events);
    assert_eq!(
        events[0].scopes[0].scope.relative.as_deref(),
        Some(Path::new("payload"))
    );
    assert!(
        events[0].scopes[0]
            .observation
            .as_ref()
            .unwrap()
            .entry()
            .is_some()
    );
    assert!(
        events[1].scopes[0]
            .observation
            .as_ref()
            .unwrap()
            .entry()
            .is_none()
    );
}

#[test]
fn changed_payload_evidence_is_applied_and_preserves_sibling_cleanup() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(temp.path().join("changed"), b"payload").unwrap();
    std::fs::write(temp.path().join("matching"), b"payload").unwrap();
    let (tracker, events) = recorder();
    let root = SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
        .unwrap();
    let changed = Path::new("changed");
    let expected = root.removal_entry_evidence(changed).unwrap().unwrap();
    std::fs::write(temp.path().join(changed), b"replacement").unwrap();

    let mut removal = PayloadRemoval::new(&root, &[], RemovalAttempt::Live);
    assert!(removal.remove(changed, Some(expected), true).is_err());
    assert!(!tracker.is_frozen());
    assert_eq!(
        std::fs::read(temp.path().join(changed)).unwrap(),
        b"replacement"
    );

    let matching = Path::new("matching");
    let expected = root.removal_entry_evidence(matching).unwrap().unwrap();
    removal.remove(matching, Some(expected), true).unwrap();
    removal.sync().unwrap();
    assert!(!temp.path().join(matching).exists());

    let events = events.lock().unwrap();
    assert_eq!(events.len(), 4);
    assert_paired(&events);
    assert!(events.iter().all(|event| {
        !matches!(
            event.phase,
            OutputMutationPhase::Finish(OutputMutationOutcome::Uncertain)
        )
    }));
}

#[test]
fn replay_without_incarnation_evidence_is_applied_and_preserves_sibling_cleanup() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(temp.path().join("ambiguous"), b"x").unwrap();
    std::fs::write(temp.path().join("verified"), b"x").unwrap();
    let (tracker, events) = recorder();
    let root = SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
        .unwrap();
    let ambiguous = root
        .removal_entry_evidence(Path::new("ambiguous"))
        .unwrap()
        .unwrap();
    let verified = root
        .removal_entry_evidence(Path::new("verified"))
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

    let mut removal = PayloadRemoval::new(&root, &[], RemovalAttempt::Replay);
    assert!(
        removal
            .remove(Path::new("ambiguous"), Some(ambiguous), true)
            .is_err()
    );
    assert!(!tracker.is_frozen());
    assert!(temp.path().join("ambiguous").exists());
    removal
        .remove(Path::new("verified"), Some(verified), true)
        .unwrap();
    removal.sync().unwrap();
    assert!(!temp.path().join("verified").exists());

    let events = events.lock().unwrap();
    assert_eq!(events.len(), 4);
    assert_paired(&events);
    assert!(events.iter().all(|event| {
        !matches!(
            event.phase,
            OutputMutationPhase::Finish(OutputMutationOutcome::Uncertain)
        )
    }));
}

#[test]
fn payload_evidence_inspection_failure_remains_uncertain() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(temp.path().join("payload"), b"payload").unwrap();
    let (tracker, events) = recorder();
    let root = SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
        .unwrap();
    let expected = root
        .removal_entry_evidence(Path::new("payload"))
        .unwrap()
        .unwrap();
    REMOVE_PAYLOAD_HOOK.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(|| Err(io::Error::other("injected stat failure"))));
    });
    let mut removal = PayloadRemoval::new(&root, &[], RemovalAttempt::Live);
    let result = removal.remove(Path::new("payload"), Some(expected), true);
    REMOVE_PAYLOAD_HOOK.with(|hook| *hook.borrow_mut() = None);

    assert!(result.is_err());
    assert!(tracker.is_frozen());
    assert!(temp.path().join("payload").exists());
    let events = events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(
        events[1].phase,
        OutputMutationPhase::Finish(OutputMutationOutcome::Uncertain)
    );
}

#[test]
fn reversible_move_and_undo_emit_both_root_scopes() {
    let temp = tempfile::tempdir().unwrap();
    let old = temp.path().join("old");
    let new = temp.path().join("new");
    std::fs::create_dir(&old).unwrap();
    std::fs::create_dir(&new).unwrap();
    std::fs::write(old.join("payload"), b"x").unwrap();
    let (tracker, events) = recorder();
    let old_root =
        SaveDirectory::open_within_tracked(&old, None, false, Some(tracker.clone())).unwrap();
    let new_root =
        SaveDirectory::open_within_tracked(&new, None, false, Some(tracker.clone())).unwrap();
    let layout = StorageLayout::new(
        vec![LayoutFile {
            path: PathBuf::from("payload"),
            length: 1,
            pad: false,
        }],
        1,
    )
    .unwrap();
    let prepared = layout
        .clone()
        .output_path_keys_in_partial(&old_root)
        .unwrap();
    let destination = layout.output_path_keys_in_partial(&new_root).unwrap();
    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));
    let (_fresh, mut journal) = storage
        .relocate_reversibly(&new_root, &destination)
        .unwrap();
    journal.undo().unwrap();
    assert_eq!(std::fs::read(old.join("payload")).unwrap(), b"x");

    let events = events.lock().unwrap();
    assert_paired(&events);
    let moves: Vec<_> = events
        .iter()
        .filter(|event| event.phase == OutputMutationPhase::Begin && event.scopes.len() == 2)
        .collect();
    assert!(
        moves.len() >= 2,
        "forward move and undo must both be reported: {events:?}"
    );
    assert!(moves.iter().all(|event| {
        event.scopes[0].scope.root.path != event.scopes[1].scope.root.path
            && event.scopes[0].scope.relative.as_deref() == Some(Path::new("payload"))
            && event.scopes[1].scope.relative.as_deref() == Some(Path::new("payload"))
    }));
}

#[test]
fn exdev_rename_fallback_preserves_tracker_gate() {
    let temp = tempfile::tempdir().unwrap();
    let old = temp.path().join("old");
    let new = temp.path().join("new");
    std::fs::create_dir(&old).unwrap();
    std::fs::create_dir(&new).unwrap();
    std::fs::write(old.join("payload"), b"x").unwrap();
    let (tracker, events) = recorder();
    let old_root =
        SaveDirectory::open_within_tracked(&old, None, false, Some(tracker.clone())).unwrap();
    let new_root =
        SaveDirectory::open_within_tracked(&new, None, false, Some(tracker.clone())).unwrap();
    let layout = StorageLayout::new(
        vec![LayoutFile {
            path: PathBuf::from("payload"),
            length: 1,
            pad: false,
        }],
        1,
    )
    .unwrap();
    let prepared = layout
        .clone()
        .output_path_keys_in_partial(&old_root)
        .unwrap();
    let destination = layout.output_path_keys_in_partial(&new_root).unwrap();
    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));
    let calls = AtomicUsize::new(0);
    RENAME_HOOK.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(io::ErrorKind::CrossesDevices.into())
            } else {
                Ok(())
            }
        }));
    });
    let result = storage.relocate(&new_root, &destination);
    RENAME_HOOK.with(|hook| *hook.borrow_mut() = None);
    result.unwrap();

    assert!(!tracker.is_frozen());
    assert_eq!(std::fs::read(new.join("payload")).unwrap(), b"x");
    assert!(!old.join("payload").exists());
    let events = events.lock().unwrap();
    assert_paired(&events);
    assert_eq!(
        events[1].phase,
        OutputMutationPhase::Finish(OutputMutationOutcome::Applied)
    );
    assert!(events[1].observations_current);
    drop(events);

    let guard = tracker.guard(scopes(&new_root, &["after"])).unwrap();
    guard.finish(OutputMutationOutcome::Applied).unwrap();
}

#[test]
fn unknown_rename_error_remains_uncertain() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(temp.path().join("source"), b"x").unwrap();
    let (tracker, events) = recorder();
    let root = SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
        .unwrap();
    let directory = crate::bound::directory::Directory::new(&root.handle, &root, Path::new(""));
    let source = directory.entry(OsStr::new("source"));
    let target = directory.entry(OsStr::new("target"));
    RENAME_HOOK.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(|| {
            Err(io::Error::other("injected rename failure"))
        }));
    });
    let result = source.rename_to(target, || {});
    RENAME_HOOK.with(|hook| *hook.borrow_mut() = None);

    assert!(result.is_err());
    assert!(tracker.is_frozen());
    let events = events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(
        events[1].phase,
        OutputMutationPhase::Finish(OutputMutationOutcome::Uncertain)
    );
}

#[test]
fn concurrent_parent_mkdir_collision_preserves_gate() {
    let temp = tempfile::tempdir().unwrap();
    let (tracker, events) = recorder();
    let root = SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
        .unwrap();
    let parent = temp.path().join("parent");
    MKDIR_HOOK.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            std::fs::create_dir(&parent)?;
            Ok(())
        }));
    });
    let mut directories = Default::default();
    let result =
        root.with_created_parent(Path::new("parent/file"), &mut directories, |_, _| Ok(()));
    MKDIR_HOOK.with(|hook| *hook.borrow_mut() = None);
    result.unwrap();

    assert!(!tracker.is_frozen());
    assert!(temp.path().join("parent").is_dir());
    let events = events.lock().unwrap();
    assert_paired(&events);
    assert_eq!(
        events[1].phase,
        OutputMutationPhase::Finish(OutputMutationOutcome::Applied)
    );
    drop(events);
    let guard = tracker.guard(scopes(&root, &["after"])).unwrap();
    guard.finish(OutputMutationOutcome::Applied).unwrap();
}

#[test]
fn staging_exists_retries_without_freezing_or_overwrite() {
    let temp = tempfile::tempdir().unwrap();
    let old = temp.path().join("old");
    let new = temp.path().join("new");
    std::fs::create_dir(&old).unwrap();
    std::fs::create_dir(&new).unwrap();
    std::fs::write(old.join("payload"), b"x").unwrap();
    let (tracker, events) = recorder();
    let old_root =
        SaveDirectory::open_within_tracked(&old, None, false, Some(tracker.clone())).unwrap();
    let new_root =
        SaveDirectory::open_within_tracked(&new, None, false, Some(tracker.clone())).unwrap();
    let layout = StorageLayout::new(
        vec![LayoutFile {
            path: PathBuf::from("payload"),
            length: 1,
            pad: false,
        }],
        1,
    )
    .unwrap();
    let prepared = layout
        .clone()
        .output_path_keys_in_partial(&old_root)
        .unwrap();
    let destination = layout.output_path_keys_in_partial(&new_root).unwrap();
    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));

    let renames = AtomicUsize::new(0);
    RENAME_HOOK.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            if renames.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(io::ErrorKind::CrossesDevices.into())
            } else {
                Ok(())
            }
        }));
    });
    let collisions = AtomicUsize::new(0);
    let collision = Arc::new(Mutex::new(None));
    let collision_path = Arc::clone(&collision);
    STAGING_HOOK.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move |root, name| {
            if collisions.fetch_add(1, Ordering::SeqCst) == 0 {
                let path = root.join(name);
                std::fs::write(&path, b"collision")?;
                *collision_path.lock().unwrap() = Some(path);
            }
            Ok(())
        }));
    });
    let result = storage.relocate(&new_root, &destination);
    RENAME_HOOK.with(|hook| *hook.borrow_mut() = None);
    STAGING_HOOK.with(|hook| *hook.borrow_mut() = None);
    result.unwrap();

    assert!(!tracker.is_frozen());
    assert_eq!(std::fs::read(new.join("payload")).unwrap(), b"x");
    let collision = collision.lock().unwrap().clone().unwrap();
    assert_eq!(std::fs::read(collision).unwrap(), b"collision");
    let events = events.lock().unwrap();
    assert_paired(&events);
    assert!(events.iter().all(|event| {
        !matches!(
            event.phase,
            OutputMutationPhase::Finish(OutputMutationOutcome::Uncertain)
        )
    }));
}

#[test]
fn remove_not_found_is_applied_and_preserves_original_error() {
    let temp = tempfile::tempdir().unwrap();
    let (tracker, events) = recorder();
    let root = SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
        .unwrap();
    let path = Path::new("missing-link");
    let target = SymlinkTarget {
        path: PathBuf::from("target"),
        is_directory: false,
    };
    let parent = root.open_parent(path).unwrap();
    let link = Link::new(
        &root,
        parent.as_ref().unwrap_or(&root.handle),
        path,
        &target,
    )
    .unwrap();
    let result = link.remove();
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::NotFound);
    assert!(!tracker.is_frozen());

    let events = events.lock().unwrap();
    assert_paired(&events);
    assert_eq!(
        events[1].phase,
        OutputMutationPhase::Finish(OutputMutationOutcome::Applied)
    );
    drop(events);
    let guard = tracker.guard(scopes(&root, &["after"])).unwrap();
    guard.finish(OutputMutationOutcome::Applied).unwrap();
}

#[test]
fn whole_root_observation_retains_surviving_ancestor_after_remove() {
    let temp = tempfile::tempdir().unwrap();
    let root_path = temp.path().join("root");
    std::fs::create_dir(&root_path).unwrap();
    let (tracker, events) = recorder();
    let root = SaveDirectory::open_within_tracked(
        &root_path,
        Some(temp.path()),
        false,
        Some(tracker.clone()),
    )
    .unwrap();
    let guard = tracker.guard(vec![root.mutation_scope(None)]).unwrap();
    std::fs::remove_dir(&root_path).unwrap();
    let result = guard.finish(OutputMutationOutcome::Applied);

    assert!(result.is_ok(), "post-remove observation failed: {result:?}");
    assert!(!tracker.is_frozen());
    let events = events.lock().unwrap();
    assert_paired(&events);
    assert!(events[1].observations_current);
    let observation = events[1].scopes[0]
        .observation
        .as_ref()
        .expect("expected absence must have a structural observation");
    assert!(observation.entry().is_none());
    let (_, suffix) = observation
        .locations()
        .last()
        .expect("surviving ancestor location");
    assert_eq!(suffix, ["root"]);
}

#[cfg(unix)]
#[test]
fn symlink_create_and_remove_emit_fresh_entry_observations() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(temp.path().join("target"), b"target").unwrap();
    let (tracker, events) = recorder();
    let root = SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
        .unwrap();
    let path = Path::new("link");
    let target = SymlinkTarget {
        path: PathBuf::from("target"),
        is_directory: false,
    };
    let parent = root.open_parent(path).unwrap();
    let link = Link::new(
        &root,
        parent.as_ref().unwrap_or(&root.handle),
        path,
        &target,
    )
    .unwrap();
    link.create(Path::new("target")).unwrap();
    link.remove().unwrap();

    let events = events.lock().unwrap();
    assert_eq!(events.len(), 4);
    assert_paired(&events);
    assert!(
        events
            .iter()
            .all(|event| event.scopes[0].scope.relative.as_deref() == Some(path))
    );
    assert!(
        events[1].scopes[0]
            .observation
            .as_ref()
            .unwrap()
            .entry()
            .is_some()
    );
    assert!(
        events[3].scopes[0]
            .observation
            .as_ref()
            .unwrap()
            .entry()
            .is_none()
    );
}
