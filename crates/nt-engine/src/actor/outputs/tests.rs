use super::*;

mod startup;

thread_local! {
    pub(super) static STARTUP_OBSERVATION_LATENCY: std::cell::Cell<std::time::Duration> = const { std::cell::Cell::new(std::time::Duration::ZERO) };
    pub(super) static OBSERVATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(super) static ACTIVE_OBSERVATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(super) static ENTRY_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn restored_claim(outputs: &Outputs, id: u64, base: &Path, name: &str, seed: bool) {
    outputs.restore(
        TorrentId(id),
        Some(root(base)),
        Ok(RestoredOutput::Known(paths(base, name))),
        None,
    );
    if seed {
        outputs.set_read_only(TorrentId(id));
    }
}

#[test]
fn restored_seeds_observe_each_writer_once_and_refresh_on_the_next_validation() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let outputs = Outputs::default();
    for id in 1..=32 {
        let name = format!("seed-{id}");
        std::fs::write(base.join(&name), b"s").unwrap();
        restored_claim(&outputs, id, &base, &name, true);
    }
    for id in 33..=48 {
        let name = format!("writer-{id}");
        std::fs::write(base.join(&name), b"w").unwrap();
        restored_claim(&outputs, id, &base, &name, false);
    }
    OBSERVATIONS.with(|count| count.set(0));
    outputs.validate_read_only().unwrap();
    // 32 seed candidates and 16 writer competitors, each observed as two path
    // variants (the logical file and its `.part` form).
    assert_eq!(OBSERVATIONS.with(|count| count.get()), 96);

    // The next validation must observe changed leaf identities, not reuse an index.
    std::fs::remove_file(base.join("writer-48")).unwrap();
    std::fs::hard_link(base.join("seed-32"), base.join("writer-48")).unwrap();
    assert!(outputs.validate_read_only().is_err());
}

#[test]
fn restored_seed_union_allows_sharing_but_rejects_writers_and_unknown_roots() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let outputs = Outputs::default();
    std::fs::write(base.join("shared"), b"s").unwrap();
    restored_claim(&outputs, 1, &base, "shared", true);
    restored_claim(&outputs, 2, &base, "shared", true);
    outputs.validate_read_only().unwrap();

    outputs.register_unresolved(TorrentId(3), Some(root(&base)));
    assert!(outputs.validate_read_only().is_err());
    restored_claim(&outputs, 3, &base, "other", false);
    outputs.validate_read_only().unwrap();
    restored_claim(&outputs, 3, &base, "shared", false);
    assert!(outputs.validate_read_only().is_err());
}

#[test]
fn restored_seed_validation_keeps_removal_reservations_and_id_exclusions() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let outputs = Outputs::default();
    restored_claim(&outputs, 1, &base, "shared", true);
    outputs.update(|table| {
        table
            .claims
            .get_mut(&TorrentId(1))
            .unwrap()
            .pending_roots
            .push(paths(&base, "shared"));
    });
    // Its own reservation is excluded, even in an exceptional restored graph.
    outputs.validate_read_only().unwrap();
    restored_claim(&outputs, 2, &base, "shared", true);
    assert_eq!(
        outputs.validate_read_only().unwrap_err().code,
        CommandErrorCode::InvalidState
    );

    outputs.update(|table| {
        let first = table.claims.get_mut(&TorrentId(1)).unwrap();
        first.pending_roots.clear();
        first.removal = RemovalState::Published;
    });
    assert_eq!(
        outputs.validate_read_only().unwrap_err().code,
        CommandErrorCode::Busy
    );
}

fn root(path: &Path) -> OutputRoot {
    OutputRoot {
        path: path.to_path_buf(),
        allowed: path.to_path_buf(),
    }
}

fn paths(root: &Path, path: &str) -> ResolvedOutput {
    let layout = StorageLayout::new(
        vec![LayoutFile {
            path: path.into(),
            length: 1,
            pad: false,
        }],
        1,
    )
    .unwrap();
    OutputPaths::resolve(Arc::new(layout), self::root(root))
}

#[test]
fn claims_with_relative_keys_match_across_nested_save_roots() {
    let base = Path::new("download");
    let nested = base.join("folder");
    let file = paths(&nested, "payload");
    assert_eq!(file.files.first().unwrap().components(), ["payload"]);
    for path in ["folder", "folder/payload", "folder/payload/child"] {
        let other = paths(base, path);
        assert!(file.conflicts_with(&other));
        assert!(other.conflicts_with(&file));
    }
    for path in ["folder/sibling", "other/payload"] {
        let other = paths(base, path);
        assert!(!file.conflicts_with(&other));
        assert!(!other.conflicts_with(&file));
    }
    assert!(file.conflicts_with(&OutputPaths::whole_root(root(base))));
    assert!(paths(base, "folder/payload").conflicts_with(&OutputPaths::whole_root(root(&nested))));
    assert!(!paths(base, "other/payload").conflicts_with(&OutputPaths::whole_root(root(&nested))));
}

#[test]
fn claims_cover_both_variants_and_names_ending_in_part() {
    let base = Path::new("download");
    let payload = paths(base, "nested/payload");
    for (root, name) in [
        (base.to_path_buf(), "nested/payload.part"),
        (base.join("nested"), "payload.part"),
        (base.to_path_buf(), "nested/payload.part/child"),
    ] {
        let other = paths(&root, name);
        assert!(payload.conflicts_with(&other));
        assert!(other.conflicts_with(&payload));
    }
    let suffixed = paths(base, "archive.part");
    assert!(suffixed.conflicts_with(&paths(base, "archive.part.part")));
}

#[test]
fn partial_identity_conflicts_are_refreshed_after_publication() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let first = base.join("first");
    let second = base.join("second");
    std::fs::create_dir(&first).unwrap();
    std::fs::create_dir(&second).unwrap();
    std::fs::write(first.join("payload.part"), b"owned").unwrap();
    let outputs = Outputs::default();
    outputs
        .insert(TorrentId(1), paths(&first, "payload"))
        .unwrap();
    std::fs::hard_link(first.join("payload.part"), second.join("alias.part")).unwrap();
    assert!(
        outputs
            .insert(TorrentId(2), paths(&second, "alias"))
            .is_err()
    );
    std::fs::remove_file(second.join("alias.part")).unwrap();
    std::fs::rename(first.join("payload.part"), first.join("payload")).unwrap();
    std::fs::hard_link(first.join("payload"), second.join("alias")).unwrap();
    assert!(
        outputs
            .insert(TorrentId(2), paths(&second, "alias"))
            .is_err()
    );
    std::fs::remove_file(second.join("alias")).unwrap();
    outputs
        .insert(TorrentId(2), paths(&second, "alias"))
        .unwrap();
}

#[cfg(unix)]
#[test]
fn partial_claims_detect_aliased_save_roots() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let real = base.join("real");
    let alias = base.join("alias");
    std::fs::create_dir(&real).unwrap();
    std::os::unix::fs::symlink(&real, &alias).unwrap();
    std::fs::write(real.join("payload.part"), b"owned").unwrap();
    let outputs = Outputs::default();
    outputs
        .insert(TorrentId(1), paths(&real, "payload"))
        .unwrap();
    assert!(
        outputs
            .insert(TorrentId(2), paths(&alias, "payload.part"))
            .is_err()
    );
}

#[test]
fn possible_magnet_root_blocks_payload_deletion_until_removal_is_published() {
    let temp = tempfile::tempdir().unwrap();
    let root = root(&temp.path().canonicalize().unwrap());
    let outputs = Outputs::default();
    let owner = TorrentId(1);
    let magnet = TorrentId(2);
    outputs.insert(owner, paths(&root.path, "payload")).unwrap();
    outputs.restore(
        magnet,
        Some(root.clone()),
        Ok(RestoredOutput::UnverifiedMagnet(OutputPaths::whole_root(
            root.clone(),
        ))),
        None,
    );

    outputs.freeze_removal(magnet);
    outputs.freeze_removal(owner);
    assert!(
        !outputs
            .inspect_removal(owner, std::slice::from_ref(&root))
            .unwrap()
            .0
    );

    outputs.set_removing(magnet, true);
    assert!(outputs.inspect_removal(owner, &[root]).unwrap().0);
}

#[test]
fn removal_checks_a_magnet_claim_published_after_the_snapshot() {
    use std::{fs, sync::mpsc, thread};

    fn metainfo(name: &str) -> Arc<Metainfo> {
        let mut data = format!(
            "d4:infod6:lengthi1e4:name{}:{name}12:piece lengthi16384e6:pieces20:",
            name.len()
        )
        .into_bytes();
        data.extend([1; 20]);
        data.extend(b"ee");
        Arc::new(Metainfo::from_bytes(&data).unwrap())
    }

    let temp = tempfile::tempdir().unwrap();
    let root = root(&temp.path().canonicalize().unwrap());
    let outputs = Outputs::default();
    let owner = TorrentId(1);
    let magnet = TorrentId(2);
    let paths = OutputPaths::for_metainfo(&metainfo("payload"), root.clone()).unwrap();
    // Establish the payload before claiming it, so the owner observes its identity.
    fs::write(root.path.join("payload"), b"x").unwrap();
    outputs.insert(owner, paths).unwrap();
    outputs.register_unresolved(magnet, Some(root.clone()));
    outputs.freeze_removal(owner);

    let (snapshot, taken) = mpsc::sync_channel(0);
    let (resume, released) = mpsc::sync_channel(0);
    outputs.after_next_snapshot(move || {
        snapshot.send(()).unwrap();
        // Dropping resume on a panicking test also unblocks the worker.
        let _ = released.recv();
    });
    let outputs = Arc::new(outputs);
    let removal = thread::spawn({
        let outputs = Arc::clone(&outputs);
        let root = root.clone();
        move || outputs.inspect_removal(owner, &[root])
    });
    taken
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    outputs
        .claim_magnet(magnet, &metainfo("alias"), &root.path)
        .unwrap();
    // An external alias appears after the magnet's observation. Under the
    // external-mutation contract this is reconciled by an explicit re-check.
    fs::hard_link(root.path.join("payload"), root.path.join("alias")).unwrap();
    assert!(matches!(
        outputs.check_active(magnet, u32::MAX),
        CheckOutcome::ReachedEnd
    ));
    resume.send(()).unwrap();
    let (exclusive, _) = removal.join().unwrap().unwrap();
    assert!(!exclusive);
}

#[test]
fn small_removal_observes_only_its_payload_in_a_large_library() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    std::fs::write(base.join("payload"), b"x").unwrap();
    let outputs = Outputs::default();
    let owner = TorrentId(1);
    outputs.insert(owner, paths(&base, "payload")).unwrap();
    // Match the reported library's shape: 1,702 torrents and 30,528 files,
    // including the two particularly large 10,892- and 6,122-file layouts.
    for index in 0..1701 {
        let count = match index {
            0 => 10_892,
            1 => 6_122,
            _ => 7 + usize::from(index - 2 < 1620),
        };
        let layout = StorageLayout::new(
            (0..count)
                .map(|file| LayoutFile {
                    path: format!("unrelated-{index}/file-{file}").into(),
                    length: 1,
                    pad: false,
                })
                .collect(),
            1,
        )
        .unwrap();
        outputs.restore(
            TorrentId(index as u64 + 2),
            Some(root(&base)),
            Ok(RestoredOutput::Known(OutputPaths::resolve(
                Arc::new(layout),
                root(&base),
            ))),
            None,
        );
    }
    assert_eq!(outputs.initialize_index().unwrap().observed, 30_528 * 2);
    outputs.freeze_removal(owner);
    OBSERVATIONS.with(|count| count.set(0));
    assert!(outputs.inspect_removal(owner, &[root(&base)]).unwrap().0);
    assert_eq!(OBSERVATIONS.with(|count| count.get()), 2);
}

#[test]
fn removal_does_not_repeat_observation_for_unrelated_claim_changes() {
    use nt_storage::bound::{OutputMutationOutcome, OutputMutationRoot, OutputMutationScope};

    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let outputs = Arc::new(Outputs::default());
    outputs
        .insert(TorrentId(1), paths(&base, "payload"))
        .unwrap();
    outputs.insert(TorrentId(2), paths(&base, "other")).unwrap();
    outputs.freeze_removal(TorrentId(1));
    let concurrent = Arc::clone(&outputs);
    let changed = base.clone();
    *outputs.after_removal_observation.lock().unwrap() = Some(Box::new(move || {
        concurrent.set_read_only(TorrentId(2));
        concurrent.release(TorrentId(2));
        concurrent
            .insert(TorrentId(3), paths(&changed, "new"))
            .unwrap();
        let tracker = concurrent.host_mutation_tracker();
        let guard = tracker
            .guard(vec![OutputMutationScope::new(
                OutputMutationRoot::new(None, changed.clone(), changed),
                Some("unrelated-directory".into()),
            )])
            .unwrap();
        guard.finish(OutputMutationOutcome::Applied).unwrap();
    }));
    OBSERVATIONS.with(|count| count.set(0));
    assert!(
        outputs
            .inspect_removal(TorrentId(1), &[root(&base)])
            .unwrap()
            .0
    );
    // Two variants each for the removal and concurrently admitted torrent.
    assert_eq!(OBSERVATIONS.with(|count| count.get()), 4);
}

#[test]
fn removal_checks_extra_root_claims_published_after_observation() {
    for alias in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().canonicalize().unwrap();
        let extra = base.join("extra");
        std::fs::create_dir(&extra).unwrap();
        std::fs::write(extra.join("payload"), b"keep").unwrap();
        let competing = if alias {
            std::fs::hard_link(extra.join("payload"), base.join("alias")).unwrap();
            paths(&base, "alias")
        } else {
            paths(&extra, "payload")
        };
        let outputs = Arc::new(Outputs::default());
        outputs
            .insert(TorrentId(1), paths(&base, "payload"))
            .unwrap();
        outputs.freeze_removal(TorrentId(1));
        let concurrent = Arc::clone(&outputs);
        *outputs.after_removal_observation.lock().unwrap() = Some(Box::new(move || {
            // This root is not reserved by owner 1 until inspection commits.
            concurrent.insert(TorrentId(2), competing).unwrap();
        }));
        OBSERVATIONS.with(|count| count.set(0));
        assert!(
            !outputs
                .inspect_removal(TorrentId(1), &[root(&base), root(&extra)])
                .unwrap()
                .0
        );
        assert_eq!(OBSERVATIONS.with(|count| count.get()), 6);
        assert_eq!(std::fs::read(extra.join("payload")).unwrap(), b"keep");
    }
}

#[test]
fn removal_retries_only_when_its_own_mutation_generation_changes() {
    use nt_storage::bound::{OutputMutationOutcome, OutputMutationRoot, OutputMutationScope};

    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let outputs = Arc::new(Outputs::default());
    outputs
        .insert(TorrentId(1), paths(&base, "payload"))
        .unwrap();
    outputs.freeze_removal(TorrentId(1));
    let tracker = outputs.mutation_tracker(TorrentId(1));
    let changed = base.clone();
    *outputs.after_removal_observation.lock().unwrap() = Some(Box::new(move || {
        let guard = tracker
            .guard(vec![OutputMutationScope::new(
                OutputMutationRoot::new(None, changed.clone(), changed),
                Some("payload".into()),
            )])
            .unwrap();
        guard.finish(OutputMutationOutcome::Applied).unwrap();
    }));
    OBSERVATIONS.with(|count| count.set(0));
    assert!(
        outputs
            .inspect_removal(TorrentId(1), &[root(&base)])
            .unwrap()
            .0
    );
    assert_eq!(OBSERVATIONS.with(|count| count.get()), 4);
}

#[test]
fn removal_rejects_an_in_flight_alias_mutation() {
    use nt_storage::bound::{OutputMutationOutcome, OutputMutationRoot, OutputMutationScope};

    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    std::fs::write(base.join("payload"), b"x").unwrap();
    std::fs::hard_link(base.join("payload"), base.join("alias")).unwrap();
    let outputs = Arc::new(Outputs::default());
    outputs
        .insert(TorrentId(1), paths(&base, "payload"))
        .unwrap();
    outputs.freeze_removal(TorrentId(1));
    let tracker = outputs.host_mutation_tracker();
    let changed = base.clone();
    let (held, release) = std::sync::mpsc::channel();
    *outputs.after_removal_observation.lock().unwrap() = Some(Box::new(move || {
        let guard = tracker
            .guard(vec![OutputMutationScope::new(
                OutputMutationRoot::new(None, changed.clone(), changed),
                Some("alias".into()),
            )])
            .unwrap();
        held.send(guard).unwrap();
    }));
    assert_eq!(
        outputs
            .inspect_removal(TorrentId(1), &[root(&base)])
            .unwrap_err()
            .code,
        CommandErrorCode::Busy
    );
    release
        .recv()
        .unwrap()
        .finish(OutputMutationOutcome::Applied)
        .unwrap();
}

#[test]
fn removal_requires_competitor_baselines_even_when_their_paths_are_disjoint() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let outputs = Outputs::default();
    outputs
        .insert(TorrentId(1), paths(&base, "payload"))
        .unwrap();
    restored_claim(&outputs, 2, &base, "other", false);
    outputs.freeze_removal(TorrentId(1));
    assert_eq!(
        outputs
            .inspect_removal(TorrentId(1), &[root(&base)])
            .unwrap_err()
            .code,
        CommandErrorCode::Busy
    );
    outputs.initialize_index().unwrap();
    assert!(
        outputs
            .inspect_removal(TorrentId(1), &[root(&base)])
            .unwrap()
            .0
    );
    restored_claim(&outputs, 3, &base, "another", false);
    outputs.release(TorrentId(3));
    assert!(
        outputs
            .inspect_removal(TorrentId(1), &[root(&base)])
            .unwrap()
            .0
    );
}

#[cfg(unix)]
#[test]
fn failed_startup_observation_keeps_indexed_removal_closed() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    std::os::unix::fs::symlink(&base, base.join("linked-parent")).unwrap();
    let outputs = Outputs::default();
    outputs
        .insert(TorrentId(1), paths(&base, "payload"))
        .unwrap();
    restored_claim(&outputs, 2, &base, "linked-parent/other", false);
    let report = outputs.initialize_index().unwrap();
    assert_eq!(report.unresolved, vec![TorrentId(2)]);
    assert!(outputs.is_frozen(TorrentId(2)));
    outputs.freeze_removal(TorrentId(1));
    assert_eq!(
        outputs
            .inspect_removal(TorrentId(1), &[root(&base)])
            .unwrap_err()
            .code,
        CommandErrorCode::Busy
    );
}

#[test]
fn removal_cannot_publish_after_its_hold_is_cancelled() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let outputs = Arc::new(Outputs::default());
    outputs
        .insert(TorrentId(1), paths(&base, "payload"))
        .unwrap();
    outputs.freeze_removal(TorrentId(1));
    let concurrent = Arc::clone(&outputs);
    *outputs.after_removal_observation.lock().unwrap() = Some(Box::new(move || {
        concurrent.set_removing(TorrentId(1), false);
    }));
    assert_eq!(
        outputs
            .inspect_removal(TorrentId(1), &[root(&base)])
            .unwrap_err()
            .code,
        CommandErrorCode::Busy
    );
    assert!(
        outputs.lock().claims[&TorrentId(1)]
            .extra_removal_paths
            .is_empty()
    );
}

#[test]
fn removal_reserves_extra_root_variants_and_releases_them_on_rollback() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let extra = base.join("extra");
    std::fs::create_dir(&extra).unwrap();
    std::fs::write(extra.join("payload.part"), b"partial").unwrap();
    std::fs::hard_link(extra.join("payload.part"), base.join("alias")).unwrap();
    let outputs = Outputs::default();
    outputs
        .insert(TorrentId(1), paths(&base, "payload"))
        .unwrap();
    outputs.freeze_removal(TorrentId(1));
    assert!(
        outputs
            .inspect_removal(TorrentId(1), &[root(&base), root(&extra)])
            .unwrap()
            .0
    );
    for competing in [paths(&extra, "payload"), paths(&base, "alias")] {
        assert_eq!(
            outputs.insert(TorrentId(2), competing).unwrap_err().code,
            CommandErrorCode::Busy
        );
    }
    assert_eq!(
        outputs.lock().claims[&TorrentId(1)]
            .observation
            .as_ref()
            .unwrap()
            .paths()
            .len(),
        4
    );
    outputs.set_removing(TorrentId(1), false);
    assert_eq!(
        outputs.lock().claims[&TorrentId(1)]
            .observation
            .as_ref()
            .unwrap()
            .paths()
            .len(),
        2
    );
    outputs.insert(TorrentId(2), paths(&base, "alias")).unwrap();
    outputs.release(TorrentId(2));
    outputs
        .insert(TorrentId(2), paths(&extra, "payload"))
        .unwrap();
}

#[test]
fn indexed_removal_preserves_read_only_sharing_and_partial_aliases() {
    for partial in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().canonicalize().unwrap();
        let name = if partial { "payload.part" } else { "payload" };
        std::fs::write(base.join(name), b"shared").unwrap();
        std::fs::hard_link(base.join(name), base.join("alias")).unwrap();
        let outputs = Outputs::default();
        // A restored graph can include sharing even though a new writer would
        // be rejected. Deletion must protect the reader's physical ownership.
        restored_claim(&outputs, 1, &base, "payload", false);
        restored_claim(&outputs, 2, &base, "alias", true);
        outputs.initialize_index().unwrap();
        outputs.freeze_removal(TorrentId(1));
        assert!(
            !outputs
                .inspect_removal(TorrentId(1), &[root(&base)])
                .unwrap()
                .0
        );
        assert_eq!(std::fs::read(base.join(name)).unwrap(), b"shared");
    }
}

#[test]
fn replay_uses_fresh_bootstrap_then_candidate_only_indexed_checks() {
    for initialized in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().canonicalize().unwrap();
        let outputs = Outputs::default();
        restored_claim(&outputs, 1, &base, "other", false);
        outputs.update(|table| {
            table.insert_claim(
                TorrentId(2),
                Claim {
                    pending_roots: vec![OutputPaths::whole_root(root(&base))],
                    removal: RemovalState::Published,
                    ..Claim::default()
                },
            );
        });
        if initialized {
            outputs.initialize_index().unwrap();
        }
        OBSERVATIONS.with(|count| count.set(0));
        outputs
            .recover_removal(TorrentId(2), vec![paths(&base, "payload")])
            .unwrap();
        assert_eq!(
            OBSERVATIONS.with(|count| count.get()),
            if initialized { 2 } else { 4 }
        );
        if initialized {
            assert!(outputs.lock().claims[&TorrentId(2)].observation.is_some());
        }
    }
}

#[test]
fn indexed_replay_keeps_a_partial_file_shared_with_a_reader() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    std::fs::write(base.join("payload.part"), b"keep").unwrap();
    std::fs::hard_link(base.join("payload.part"), base.join("alias")).unwrap();
    let outputs = Outputs::default();
    restored_claim(&outputs, 1, &base, "alias", true);
    outputs.update(|table| {
        table.insert_claim(
            TorrentId(2),
            Claim {
                pending_roots: vec![OutputPaths::whole_root(root(&base))],
                removal: RemovalState::Published,
                ..Claim::default()
            },
        );
    });
    outputs.initialize_index().unwrap();
    OBSERVATIONS.with(|count| count.set(0));
    assert!(
        outputs
            .recover_removal(TorrentId(2), vec![paths(&base, "payload")])
            .is_err()
    );
    assert_eq!(OBSERVATIONS.with(|count| count.get()), 2);
    let table = outputs.lock();
    assert_eq!(table.claims[&TorrentId(2)].pending_roots.len(), 1);
    assert_eq!(std::fs::read(base.join("payload.part")).unwrap(), b"keep");
}

#[test]
fn initialize_index_builds_the_authoritative_index() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    std::fs::write(base.join("payload"), b"x").unwrap();
    let outputs = Outputs::default();
    outputs.restore(
        TorrentId(1),
        Some(root(&base)),
        Ok(RestoredOutput::Known(paths(&base, "payload"))),
        None,
    );
    let report = outputs.initialize_index().unwrap();
    // payload and its `.part` form.
    assert_eq!(report.observed, 2);
    // An out-of-tree alias is detected from the index, with only the candidate
    // observed (no library re-scan).
    std::fs::create_dir(base.join("other")).unwrap();
    std::fs::hard_link(base.join("payload"), base.join("other").join("alias")).unwrap();
    OBSERVATIONS.with(|count| count.set(0));
    assert!(
        outputs
            .insert(TorrentId(2), paths(&base.join("other"), "alias"))
            .is_err()
    );
    assert_eq!(OBSERVATIONS.with(|count| count.get()), 2);
}

#[test]
fn mutation_guard_publishes_a_created_file_identity() {
    use nt_storage::bound::{OutputMutationOutcome, OutputMutationRoot, OutputMutationScope};

    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let outputs = Arc::new(Outputs::default());
    let owner = TorrentId(1);
    outputs.insert(owner, paths(&base, "payload")).unwrap();

    // Publish the payload through the tracked mutation path.
    let tracker = outputs.mutation_tracker(owner);
    let scope = OutputMutationScope::new(
        OutputMutationRoot::new(None, base.clone(), base.clone()),
        Some(PathBuf::from("payload")),
    );
    let guard = tracker.guard(vec![scope]).unwrap();
    std::fs::write(base.join("payload"), b"x").unwrap();
    guard.finish(OutputMutationOutcome::Applied).unwrap();

    // An out-of-tree alias to the published file is now detected.
    std::fs::create_dir(base.join("other")).unwrap();
    std::fs::hard_link(base.join("payload"), base.join("other").join("alias")).unwrap();
    assert!(
        outputs
            .insert(TorrentId(2), paths(&base.join("other"), "alias"))
            .is_err()
    );
}

#[test]
fn mutation_finish_marks_dirty_on_overlap_and_recovers_on_recheck() {
    use nt_storage::bound::{OutputMutationOutcome, OutputMutationRoot, OutputMutationScope};

    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let outputs = Arc::new(Outputs::default());
    let owner = TorrentId(1);
    outputs.insert(owner, paths(&base, "payload")).unwrap();
    std::fs::write(base.join("payload"), b"x").unwrap();

    let tracker = outputs.mutation_tracker(owner);
    let scope = OutputMutationScope::new(
        OutputMutationRoot::new(None, base.clone(), base.clone()),
        Some(PathBuf::from("payload")),
    );
    let guard = tracker.guard(vec![scope]).unwrap();
    std::fs::write(base.join("payload"), b"y").unwrap();
    guard.finish(OutputMutationOutcome::Applied).unwrap();

    // A mismatching entry identity would be flagged by a full re-check, but the
    // scoped update keeps the owner reconciled.
    assert!(!outputs.is_frozen(owner));
    assert!(matches!(
        outputs.check_active(owner, u32::MAX),
        CheckOutcome::ReachedEnd
    ));
}

#[test]
fn invalidated_mutation_dirties_source_and_aliases_without_freezing() {
    use nt_storage::bound::{OutputMutationRoot, OutputMutationScope};

    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    std::fs::write(base.join("payload"), b"x").unwrap();
    let outputs = Arc::new(Outputs::default());
    let source = TorrentId(1);
    let alias = TorrentId(2);
    let output = paths(&base, "payload");
    outputs
        .insert_with_access(source, Arc::clone(&output), true)
        .unwrap();
    outputs.insert_with_access(alias, output, true).unwrap();

    let tracker = outputs.mutation_tracker(source);
    let scope = OutputMutationScope::new(
        OutputMutationRoot::new(None, base.clone(), base.clone()),
        Some(PathBuf::from("payload")),
    );
    tracker.guard_uncertain(vec![scope]).finish_uncertain();

    let table = outputs.lock();
    for id in [source, alias] {
        let claim = table.claims.get(&id).unwrap();
        assert!(claim.dirty, "{id:?} was not marked dirty");
        assert!(!claim.frozen, "{id:?} was frozen");
        assert_eq!(claim.in_flight, 0);
    }
    assert!(!tracker.is_frozen());
    drop(table);
    assert!(!outputs.is_frozen(source));
    assert!(!outputs.is_frozen(alias));
}

#[test]
fn empty_invalidated_guard_does_not_freeze_but_empty_real_guard_does() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let outputs = Arc::new(Outputs::default());
    let owner = TorrentId(1);
    outputs.insert(owner, paths(&base, "payload")).unwrap();
    let tracker = outputs.mutation_tracker(owner);

    // No observations exist on either Begin or Finish. The explicit outcome,
    // rather than an observation-count heuristic, distinguishes these guards.
    drop(tracker.guard_uncertain(vec![]));
    assert!(!outputs.is_frozen(owner));
    assert!(outputs.lock().claims.get(&owner).unwrap().dirty);

    drop(tracker.guard(vec![]).unwrap());
    assert!(outputs.is_frozen(owner));
}

#[test]
fn unmatched_finish_preserves_invalidated_and_uncertain_semantics() {
    use nt_storage::bound::OutputMutationEvent;

    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let outputs = Arc::new(Outputs::default());
    let invalidated = TorrentId(1);
    let uncertain = TorrentId(2);
    for (id, name) in [(invalidated, "invalidated"), (uncertain, "uncertain")] {
        outputs.insert(id, paths(&base, name)).unwrap();
        outputs.mutation_tracker(id);
    }
    let finish = |mutation_id, outcome| OutputMutationEvent {
        mutation_id,
        generation: 1,
        phase: OutputMutationPhase::Finish(outcome),
        active_mutations: 0,
        observations_current: false,
        scopes: Vec::new(),
    };

    outputs.on_mutation_event(
        Some(invalidated),
        finish(1, OutputMutationOutcome::Invalidated),
    );
    outputs.on_mutation_event(Some(uncertain), finish(2, OutputMutationOutcome::Uncertain));

    let table = outputs.lock();
    let invalidated_claim = table.claims.get(&invalidated).unwrap();
    assert!(invalidated_claim.dirty);
    assert!(!invalidated_claim.frozen);
    assert!(!table.trackers.get(&invalidated).unwrap().is_frozen());
    let uncertain_claim = table.claims.get(&uncertain).unwrap();
    assert!(uncertain_claim.dirty);
    assert!(uncertain_claim.frozen);
    assert!(table.trackers.get(&uncertain).unwrap().is_frozen());
}

#[test]
fn warm_add_observes_only_the_candidate_regardless_of_library_size() {
    for library_size in [1usize, 128, 1024] {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().canonicalize().unwrap();
        let outputs = Outputs::default();
        for id in 0..library_size {
            let name = format!("owned-{id}");
            std::fs::write(base.join(&name), b"x").unwrap();
            outputs.restore(
                TorrentId(id as u64 + 1),
                Some(root(&base)),
                Ok(RestoredOutput::Known(paths(&base, &name))),
                None,
            );
        }
        outputs.initialize_index().unwrap();
        std::fs::write(base.join("candidate"), b"y").unwrap();
        OBSERVATIONS.with(|count| count.set(0));
        outputs
            .insert(
                TorrentId(library_size as u64 + 1),
                paths(&base, "candidate"),
            )
            .unwrap();
        // Only the candidate's two variants are observed, independent of N.
        assert_eq!(OBSERVATIONS.with(|count| count.get()), 2);
    }
}

#[test]
fn an_in_flight_mutation_blocks_an_overlapping_add_until_finish() {
    use nt_storage::bound::{OutputMutationOutcome, OutputMutationRoot, OutputMutationScope};

    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let outputs = Arc::new(Outputs::default());

    // An ownerless host mutation is creating a directory that is not yet in any
    // claim; a candidate beneath it must be gated while the mutation is in flight.
    let host = outputs.host_mutation_tracker();
    let guard = host
        .guard(vec![OutputMutationScope::new(
            OutputMutationRoot::new(None, base.clone(), base.clone()),
            Some(PathBuf::from("newdir")),
        )])
        .unwrap();

    assert!(
        outputs
            .insert(TorrentId(1), paths(&base.join("newdir"), "file"))
            .is_err()
    );
    guard.finish(OutputMutationOutcome::Applied).unwrap();
    assert!(
        outputs
            .insert(TorrentId(1), paths(&base.join("newdir"), "file"))
            .is_ok()
    );
}

#[test]
fn check_active_is_bounded_and_advances_without_full_reobservation() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let outputs = Outputs::default();
    let files: Vec<LayoutFile> = (0..1000)
        .map(|i| LayoutFile {
            path: format!("f{i}").into(),
            length: 1,
            pad: false,
        })
        .collect();
    for i in 0..1000 {
        std::fs::write(base.join(format!("f{i}")), b"x").unwrap();
    }
    let output = OutputPaths::resolve(Arc::new(StorageLayout::new(files, 1).unwrap()), root(&base));
    outputs.restore(
        TorrentId(1),
        Some(root(&base)),
        Ok(RestoredOutput::Known(output)),
        None,
    );
    outputs.initialize_index().unwrap();

    ACTIVE_OBSERVATIONS.with(|count| count.set(0));
    ENTRY_VISITS.with(|count| count.set(0));
    let mut reached = false;
    for _ in 0..400 {
        let before_obs = ACTIVE_OBSERVATIONS.with(|count| count.get());
        let before_entries = ENTRY_VISITS.with(|count| count.get());
        match outputs.check_active(TorrentId(1), 64) {
            CheckOutcome::ReachedEnd => {
                reached = true;
                break;
            }
            CheckOutcome::InProgress => {}
            other => panic!("unexpected outcome: {other:?}"),
        }
        let after_obs = ACTIVE_OBSERVATIONS.with(|count| count.get());
        let after_entries = ENTRY_VISITS.with(|count| count.get());
        // FS observations and layout-entry clones are both bounded by the budget.
        assert!(
            after_obs - before_obs <= 64,
            "a chunk exceeded the observation budget"
        );
        assert!(
            after_entries - before_entries <= 32,
            "a chunk cloned more than budget/2 layout entries"
        );
    }
    assert!(reached, "the bounded check never completed a full pass");
    // 1000 files x 2 variants, observed exactly once across the whole pass.
    assert_eq!(ACTIVE_OBSERVATIONS.with(|count| count.get()), 2000);
    assert_eq!(ENTRY_VISITS.with(|count| count.get()), 1000);
}

#[cfg(unix)]
#[test]
fn failed_move_refresh_keeps_both_reservations() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let outputs = Outputs::default();
    std::fs::write(base.join("payload"), b"x").unwrap();
    outputs
        .insert(TorrentId(1), paths(&base, "payload"))
        .unwrap();
    let dest = base.join("dest");
    outputs.begin_move(TorrentId(1), root(&dest)).unwrap();

    // Turn the destination into a linked directory so the fresh target walk fails.
    let real = base.join("real");
    std::fs::create_dir(&real).unwrap();
    symlink(&real, &dest).unwrap();

    assert!(outputs.finish_move(TorrentId(1), true, false).is_err());
    let table = outputs.lock();
    let claim = table.claims.get(&TorrentId(1)).unwrap();
    assert!(
        claim.moving_to.is_some(),
        "target reservation must be retained"
    );
    assert_eq!(claim.paths.len(), 1, "source reservation must be retained");
}

#[test]
fn staging_scope_does_not_veto_the_final_identity() {
    use nt_storage::bound::{OutputMutationOutcome, OutputMutationRoot, OutputMutationScope};

    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let outputs = Arc::new(Outputs::default());
    let owner = TorrentId(1);
    outputs.insert(owner, paths(&base, "payload")).unwrap();

    let tracker = outputs.mutation_tracker(owner);
    let root = OutputMutationRoot::new(None, base.clone(), base.clone());
    let guard = tracker
        .guard(vec![
            // An unrepresentable staging scope (a relocate's `.tmp` file).
            OutputMutationScope::new(root.clone(), Some(PathBuf::from("payload.staging"))),
            // The known final scope.
            OutputMutationScope::new(root, Some(PathBuf::from("payload"))),
        ])
        .unwrap();
    std::fs::write(base.join("payload"), b"x").unwrap();
    guard.finish(OutputMutationOutcome::Applied).unwrap();

    // The final identity is installed despite the unrepresentable staging scope,
    // so an out-of-tree alias to it is detected.
    std::fs::create_dir(base.join("other")).unwrap();
    std::fs::hard_link(base.join("payload"), base.join("other").join("alias")).unwrap();
    assert!(
        outputs
            .insert(TorrentId(2), paths(&base.join("other"), "alias"))
            .is_err()
    );
}

#[test]
fn unrelated_mutation_between_probe_and_commit_does_not_retry() {
    use nt_storage::bound::{OutputMutationOutcome, OutputMutationRoot, OutputMutationScope};
    use std::sync::mpsc;
    use std::thread;

    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let outputs = Arc::new(Outputs::default());
    for id in 0..128 {
        let name = format!("owned-{id}");
        std::fs::write(base.join(&name), b"x").unwrap();
        outputs.restore(
            TorrentId(id as u64 + 1),
            Some(root(&base)),
            Ok(RestoredOutput::Known(paths(&base, &name))),
            None,
        );
    }
    outputs.initialize_index().unwrap();
    std::fs::write(base.join("candidate"), b"y").unwrap();

    // Pause the admission after its snapshot so an unrelated mutation completes
    // before the candidate probe and commit.
    let (snapshot, taken) = mpsc::sync_channel(0);
    let (resume, released) = mpsc::sync_channel(0);
    outputs.after_next_snapshot(move || {
        snapshot.send(()).unwrap();
        let _ = released.recv();
    });

    let outputs_clone = Arc::clone(&outputs);
    let mutator_base = base.clone();
    let mutator = thread::spawn(move || {
        taken.recv().unwrap();
        // A supported, unrelated mutation (Begin+Finish) of an ownerless host scope.
        let host = outputs_clone.host_mutation_tracker();
        let guard = host
            .guard(vec![OutputMutationScope::new(
                OutputMutationRoot::new(None, mutator_base.clone(), mutator_base.clone()),
                Some(PathBuf::from("unrelated-dir")),
            )])
            .unwrap();
        guard.finish(OutputMutationOutcome::Applied).unwrap();
        resume.send(()).unwrap();
    });

    OBSERVATIONS.with(|count| count.set(0));
    let result = outputs.insert(TorrentId(129), paths(&base, "candidate"));
    mutator.join().unwrap();
    assert!(result.is_ok());
    // Only the candidate's two variants were observed: no retry, no library walk.
    assert_eq!(OBSERVATIONS.with(|count| count.get()), 2);
}

#[test]
fn unrelated_access_change_does_not_repeat_candidate_observation() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let outputs = Arc::new(Outputs::default());
    std::fs::write(base.join("existing"), b"x").unwrap();
    std::fs::write(base.join("candidate"), b"y").unwrap();
    outputs
        .insert(TorrentId(1), paths(&base, "existing"))
        .unwrap();
    let concurrent = Arc::clone(&outputs);
    outputs.after_next_snapshot(move || concurrent.set_read_only(TorrentId(1)));

    OBSERVATIONS.with(|count| count.set(0));
    outputs
        .insert(TorrentId(2), paths(&base, "candidate"))
        .unwrap();
    assert_eq!(
        OBSERVATIONS.with(|count| count.get()),
        2,
        "an unrelated access change must not repeat network filesystem reads"
    );
}

#[test]
fn admission_checks_claims_published_after_its_observation() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    for alias in [false, true] {
        let outputs = Arc::new(Outputs::default());
        std::fs::write(base.join("candidate"), b"x").unwrap();
        let other = if alias {
            std::fs::hard_link(base.join("candidate"), base.join("alias")).unwrap();
            paths(&base, "alias")
        } else {
            paths(&base, "candidate")
        };
        let concurrent = Arc::clone(&outputs);
        *outputs.after_admission_observation.lock().unwrap() = Some(Box::new(move || {
            concurrent.insert(TorrentId(2), other).unwrap();
        }));

        assert_eq!(
            outputs
                .insert(TorrentId(1), paths(&base, "candidate"))
                .unwrap_err()
                .code,
            CommandErrorCode::InvalidState
        );
        let table = outputs.lock();
        assert!(!table.claims.contains_key(&TorrentId(1)));
        assert!(table.claims.contains_key(&TorrentId(2)));
    }
}

#[test]
fn concurrent_disjoint_admission_keeps_the_completed_observation() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let outputs = Arc::new(Outputs::default());
    std::fs::write(base.join("candidate"), b"x").unwrap();
    std::fs::write(base.join("other"), b"y").unwrap();
    let concurrent = Arc::clone(&outputs);
    let other = paths(&base, "other");
    *outputs.after_admission_observation.lock().unwrap() = Some(Box::new(move || {
        concurrent.insert(TorrentId(2), other).unwrap();
    }));

    OBSERVATIONS.with(|count| count.set(0));
    outputs
        .insert(TorrentId(1), paths(&base, "candidate"))
        .unwrap();
    assert_eq!(outputs.lock().claims.len(), 2);
    assert_eq!(
        OBSERVATIONS.with(|count| count.get()),
        4,
        "each candidate's two variants must be observed only once"
    );
}

#[test]
fn retired_claim_rebinding_an_observed_alias_requires_fresh_observation() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let outputs = Arc::new(Outputs::default());
    std::fs::write(base.join("old"), b"x").unwrap();
    std::fs::write(base.join("retained"), b"y").unwrap();
    std::fs::hard_link(base.join("old"), base.join("candidate")).unwrap();
    outputs.insert(TorrentId(1), paths(&base, "old")).unwrap();
    outputs
        .insert(TorrentId(2), paths(&base, "retained"))
        .unwrap();
    let concurrent = Arc::clone(&outputs);
    let rebound = base.clone();
    *outputs.after_admission_observation.lock().unwrap() = Some(Box::new(move || {
        concurrent.release(TorrentId(1));
        // Model retirement followed by rebinding a candidate alias to another
        // managed file. The old observation must not authorize the new alias.
        std::fs::remove_file(rebound.join("candidate")).unwrap();
        std::fs::hard_link(rebound.join("retained"), rebound.join("candidate")).unwrap();
    }));
    OBSERVATIONS.with(|count| count.set(0));
    assert_eq!(
        outputs
            .insert(TorrentId(3), paths(&base, "candidate"))
            .unwrap_err()
            .code,
        CommandErrorCode::InvalidState
    );
    assert_eq!(OBSERVATIONS.with(|count| count.get()), 4);
    assert!(!outputs.lock().claims.contains_key(&TorrentId(3)));
}

#[test]
fn move_away_rebinding_a_candidate_requires_fresh_observation() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let destination = base.join("destination");
    std::fs::create_dir(&destination).unwrap();
    std::fs::write(base.join("payload"), b"x").unwrap();
    std::fs::write(base.join("retained"), b"y").unwrap();
    let outputs = Arc::new(Outputs::default());
    outputs
        .insert(TorrentId(1), paths(&base, "payload"))
        .unwrap();
    outputs
        .insert(TorrentId(2), paths(&base, "retained"))
        .unwrap();
    let concurrent = Arc::clone(&outputs);
    let moved = base.clone();
    *outputs.after_admission_observation.lock().unwrap() = Some(Box::new(move || {
        concurrent
            .begin_move(TorrentId(1), root(&destination))
            .unwrap();
        std::fs::copy(moved.join("payload"), destination.join("payload")).unwrap();
        std::fs::remove_file(moved.join("payload")).unwrap();
        concurrent.finish_move(TorrentId(1), true, false).unwrap();
        std::fs::hard_link(moved.join("retained"), moved.join("payload")).unwrap();
    }));
    assert_eq!(
        outputs
            .insert(TorrentId(3), paths(&base, "payload"))
            .unwrap_err()
            .code,
        CommandErrorCode::InvalidState
    );
    assert!(!outputs.lock().claims.contains_key(&TorrentId(3)));
}

#[test]
fn check_active_without_observation_fails_closed_not_livelock() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let outputs = Outputs::default();
    // Restore a claim without running initialize_index, so it has no observation.
    std::fs::write(base.join("payload"), b"x").unwrap();
    outputs.restore(
        TorrentId(1),
        Some(root(&base)),
        Ok(RestoredOutput::Known(paths(&base, "payload"))),
        None,
    );
    // Fail closed instead of returning InProgress forever.
    for _ in 0..3 {
        let outcome = outputs.check_active(TorrentId(1), 64);
        assert!(
            matches!(outcome, CheckOutcome::Frozen(_)),
            "expected Frozen, got {outcome:?}"
        );
    }
    assert!(outputs.is_frozen(TorrentId(1)));
}
