use super::*;
use std::fs;

#[test]
fn parallel_startup_keeps_pending_aliases_and_read_only_sharing_rules() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    fs::write(base.join("seed"), b"keep").unwrap();
    fs::hard_link(base.join("seed"), base.join("alias.part")).unwrap();
    for workers in [1, startup_observation::WORKERS] {
        let outputs = Outputs::default();
        restored_claim(&outputs, 1, &base, "seed", true);
        restored_claim(&outputs, 2, &base, "alias", true);
        for id in 3..=70 {
            restored_claim(&outputs, id, &base, &format!("other-{id}"), false);
        }
        let report = outputs
            .initialize_index_with_workers(true, workers)
            .unwrap();
        assert_eq!(report.observed, 140);
        outputs.update(|table| {
            table
                .claims
                .get_mut(&TorrentId(70))
                .unwrap()
                .pending_roots
                .push(paths(&base, "alias"));
        });
        assert!(
            outputs
                .initialize_index_with_workers(true, workers)
                .is_err()
        );
        assert_eq!(fs::read(base.join("seed")).unwrap(), b"keep");
    }
}

#[cfg(unix)]
#[test]
fn parallel_startup_fresh_errors_freeze_without_replacing_prior_observations() {
    for workers in [1, startup_observation::WORKERS] {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().canonicalize().unwrap();
        fs::create_dir(base.join("subtree")).unwrap();
        let outputs = Outputs::default();
        for id in 1..=70 {
            restored_claim(&outputs, id, &base, &format!("other-{id}"), false);
        }
        restored_claim(&outputs, 71, &base, "subtree/leaf", false);
        outputs
            .initialize_index_with_workers(true, workers)
            .unwrap();
        let prior = outputs.lock().claims[&TorrentId(71)].observation.clone();
        fs::remove_dir(base.join("subtree")).unwrap();
        std::os::unix::fs::symlink(&base, base.join("subtree")).unwrap();
        let report = outputs
            .initialize_index_with_workers(true, workers)
            .unwrap();
        assert_eq!(report.unresolved, vec![TorrentId(71)]);
        assert_eq!(report.observed, 140);
        assert!(outputs.is_frozen(TorrentId(71)));
        assert_eq!(outputs.lock().claims[&TorrentId(71)].observation, prior);
        assert!(outputs.lock().claims[&TorrentId(71)].dirty);
    }
}

fn validate(outputs: &Outputs, combined: bool) -> Result<IndexReport, String> {
    if combined {
        outputs
            .initialize_and_validate_read_only()
            .map_err(|error| error.to_string())
    } else {
        let report = outputs
            .initialize_index()
            .map_err(|error| error.to_string())?;
        outputs
            .validate_read_only()
            .map_err(|error| error.message)?;
        Ok(report)
    }
}

#[test]
fn startup_combined_pass_halves_observations_and_keeps_the_authoritative_index() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    for combined in [false, true] {
        let outputs = Outputs::default();
        for id in 1..=48 {
            let name = format!("file-{id}");
            fs::write(base.join(&name), b"payload").unwrap();
            restored_claim(&outputs, id, &base, &name, id <= 32);
        }
        OBSERVATIONS.with(|count| count.set(0));
        let report = validate(&outputs, combined).unwrap();
        assert_eq!(report.observed, 96);
        assert!(report.unresolved.is_empty());
        assert_eq!(
            OBSERVATIONS.with(|count| count.get()),
            if combined { 96 } else { 192 }
        );

        fs::hard_link(base.join("file-1"), base.join("alias")).unwrap();
        OBSERVATIONS.with(|count| count.set(0));
        assert_eq!(
            outputs
                .insert(TorrentId(49), paths(&base, "alias"))
                .unwrap_err()
                .code,
            CommandErrorCode::InvalidState
        );
        assert_eq!(OBSERVATIONS.with(|count| count.get()), 2);
        fs::remove_file(base.join("alias")).unwrap();
    }
}

#[test]
fn startup_next_pass_detects_new_logical_and_partial_hardlinks() {
    for combined in [false, true] {
        for leaf in ["writer", "writer.part"] {
            let temp = tempfile::tempdir().unwrap();
            let base = temp.path().canonicalize().unwrap();
            fs::write(base.join("seed"), b"keep").unwrap();
            let outputs = Outputs::default();
            restored_claim(&outputs, 1, &base, "seed", true);
            restored_claim(&outputs, 2, &base, "writer", false);
            validate(&outputs, combined).unwrap();

            fs::hard_link(base.join("seed"), base.join(leaf)).unwrap();
            assert!(
                validate(&outputs, combined)
                    .err()
                    .unwrap()
                    .contains("conflicts with torrent 2")
            );
            fs::remove_file(base.join(leaf)).unwrap();
            validate(&outputs, combined).unwrap();
            assert_eq!(fs::read(base.join("seed")).unwrap(), b"keep");
        }
    }
}

#[test]
fn startup_read_only_sharing_accepts_distinct_arcs_and_physical_aliases() {
    for combined in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().canonicalize().unwrap();
        fs::write(base.join("seed"), b"keep").unwrap();
        fs::hard_link(base.join("seed"), base.join("alias")).unwrap();
        let outputs = Outputs::default();
        restored_claim(&outputs, 1, &base, "seed", true);
        restored_claim(&outputs, 2, &base, "seed", true);
        restored_claim(&outputs, 3, &base, "alias", true);
        restored_claim(&outputs, 4, &base, "unrelated", false);
        validate(&outputs, combined).unwrap();

        restored_claim(&outputs, 4, &base, "alias", false);
        assert!(validate(&outputs, combined).is_err());
    }
}

#[test]
fn startup_pending_deletion_excludes_only_its_own_id() {
    for combined in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().canonicalize().unwrap();
        fs::write(base.join("seed"), b"keep").unwrap();
        fs::hard_link(base.join("seed"), base.join("pending")).unwrap();
        let outputs = Outputs::default();
        outputs.update(|table| {
            table.insert_claim(
                TorrentId(1),
                Claim {
                    read_only: true,
                    root: Some(root(&base)),
                    paths: vec![paths(&base, "seed")],
                    pending_roots: vec![paths(&base, "pending")],
                    ..Claim::default()
                },
            );
        });
        // Even physical aliases in the candidate's own pending reservation are
        // excluded. A second reader must still respect that reservation.
        validate(&outputs, combined).unwrap();
        restored_claim(&outputs, 2, &base, "seed", true);
        assert!(
            validate(&outputs, combined)
                .err()
                .unwrap()
                .contains("conflicts with torrent 1")
        );
        outputs.update(|table| {
            let claim = table.claims.get_mut(&TorrentId(1)).unwrap();
            claim.pending_roots.clear();
            claim.removal = RemovalState::Published;
        });
        assert!(validate(&outputs, combined).is_err());
        assert_eq!(
            outputs.validate_read_only().unwrap_err().code,
            CommandErrorCode::Busy
        );
        assert_eq!(fs::read(base.join("seed")).unwrap(), b"keep");
    }
}

#[test]
fn startup_unknown_writer_roots_are_observed_conservatively() {
    for combined in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().canonicalize().unwrap();
        let sibling = base.join("sibling");
        fs::create_dir(&sibling).unwrap();
        let outputs = Outputs::default();
        restored_claim(&outputs, 1, &base, "seed", true);
        outputs.register_unresolved(TorrentId(2), Some(root(&sibling)));
        OBSERVATIONS.with(|count| count.set(0));
        validate(&outputs, combined).unwrap();
        // Empty writer claims have no indexed paths: their conservative root is
        // a fresh fallback observation even in the combined pass.
        assert_eq!(
            OBSERVATIONS.with(|count| count.get()),
            if combined { 3 } else { 5 }
        );
        outputs.release(TorrentId(2));
        outputs.register_unresolved(TorrentId(2), Some(root(&base)));
        assert!(validate(&outputs, combined).is_err());
        outputs.release(TorrentId(2));
        outputs.register_unresolved(TorrentId(2), None);
        assert_eq!(
            validate(&outputs, combined).err().unwrap(),
            "cannot resolve restored writer output claims"
        );
    }
}

#[test]
fn startup_observation_slices_cover_each_claim_role_in_order() {
    for role in ["main", "move", "extra", "magnet", "pending"] {
        for combined in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let base = temp.path().canonicalize().unwrap();
            fs::write(base.join("seed"), b"keep").unwrap();
            fs::hard_link(base.join("seed"), base.join("alias.part")).unwrap();
            let outputs = Outputs::default();
            restored_claim(&outputs, 1, &base, "seed", true);
            let alias = paths(&base, "alias");
            outputs.update(|table| {
                let mut claim = Claim {
                    root: Some(root(&base)),
                    paths: vec![paths(&base, "other")],
                    // This whole-root entry changes the offset before pending
                    // paths; it is not an admission competitor by itself.
                    possible_magnet_root: Some(OutputPaths::whole_root(root(&base))),
                    ..Claim::default()
                };
                match role {
                    "main" => claim.paths.push(alias),
                    "move" => {
                        claim.moving_to = Some(MoveClaim {
                            root: root(&base),
                            paths: Some(alias),
                        });
                    }
                    "extra" => claim.extra_removal_paths.push(alias),
                    "magnet" => claim.possible_magnet_root = Some(alias),
                    "pending" => claim.pending_roots.push(alias),
                    _ => unreachable!(),
                }
                table.insert_claim(TorrentId(2), claim);
            });
            let result = validate(&outputs, combined);
            assert_eq!(
                result.is_ok(),
                role == "magnet",
                "{role}: {:?}",
                result.err()
            );
        }
    }
}

#[test]
fn startup_mapped_names_reserve_exact_appended_partial_variants() {
    for combined in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().canonicalize().unwrap();
        fs::create_dir(base.join("mapped")).unwrap();
        fs::write(base.join("mapped/archive.part.part"), b"keep").unwrap();
        let mut bytes =
            b"d4:infod6:lengthi1e4:name8:original12:piece lengthi16384e6:pieces20:".to_vec();
        bytes.extend([1; 20]);
        bytes.extend(b"ee");
        let mut meta = Metainfo::from_bytes(&bytes).unwrap();
        meta.set_storage_path_mappings(vec![("original".into(), "mapped/archive.part".into())])
            .unwrap();
        let outputs = Outputs::default();
        outputs.restore(
            TorrentId(1),
            Some(root(&base)),
            Ok(RestoredOutput::Known(
                OutputPaths::for_metainfo(&meta, root(&base)).unwrap(),
            )),
            None,
        );
        outputs.set_read_only(TorrentId(1));
        restored_claim(&outputs, 2, &base, "original", false);
        validate(&outputs, combined).unwrap();

        fs::hard_link(
            base.join("mapped/archive.part.part"),
            base.join("original.part"),
        )
        .unwrap();
        assert!(validate(&outputs, combined).is_err());
        assert_eq!(
            fs::read(base.join("mapped/archive.part.part")).unwrap(),
            b"keep"
        );
    }
}

#[cfg(unix)]
#[test]
fn startup_failed_fresh_observation_never_reuses_a_stale_success() {
    for failed_seed in [false, true] {
        for combined in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let base = temp.path().canonicalize().unwrap();
            fs::create_dir(base.join("subtree")).unwrap();
            let outputs = Outputs::default();
            restored_claim(&outputs, 1, &base, "seed", !failed_seed);
            restored_claim(&outputs, 2, &base, "subtree/other", failed_seed);
            validate(&outputs, combined).unwrap();
            assert!(outputs.lock().claims[&TorrentId(2)].observation.is_some());

            fs::remove_dir(base.join("subtree")).unwrap();
            std::os::unix::fs::symlink(&base, base.join("subtree")).unwrap();
            assert!(validate(&outputs, combined).is_err());
            assert!(outputs.is_frozen(TorrentId(2)));
            let table = outputs.lock();
            let failed = &table.claims[&TorrentId(2)];
            assert!(failed.dirty);
            assert!(
                failed.observation.is_some(),
                "retain the conservative baseline"
            );
        }
    }
}

#[cfg(unix)]
#[test]
fn startup_permission_failure_is_strict_for_seed_validation() {
    use std::os::unix::fs::PermissionsExt;

    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let private = base.join("private");
    fs::create_dir(&private).unwrap();
    fs::write(private.join("writer"), b"private").unwrap();
    fs::set_permissions(&private, fs::Permissions::from_mode(0o0)).unwrap();
    // Restore permissions even if an assertion fails, so TempDir can clean up.
    struct RestorePermissions(PathBuf);
    impl Drop for RestorePermissions {
        fn drop(&mut self) {
            fs::set_permissions(&self.0, fs::Permissions::from_mode(0o700)).unwrap();
        }
    }
    let _restore = RestorePermissions(private.clone());
    if fs::metadata(private.join("writer")).is_ok() {
        // Root or a capability can bypass mode bits.
        return;
    }
    for combined in [false, true] {
        let outputs = Outputs::default();
        restored_claim(&outputs, 1, &base, "seed", true);
        restored_claim(&outputs, 2, &base, "private/writer", false);
        assert!(validate(&outputs, combined).is_err());
        assert!(outputs.is_frozen(TorrentId(2)));
    }
}

#[cfg(unix)]
#[test]
fn startup_without_seeds_keeps_failed_writers_frozen_and_removal_closed() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    std::os::unix::fs::symlink(&base, base.join("linked-parent")).unwrap();
    let outputs = Outputs::default();
    restored_claim(&outputs, 1, &base, "payload", false);
    restored_claim(&outputs, 2, &base, "linked-parent/other", false);
    let report = outputs.initialize_and_validate_read_only().unwrap();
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

#[cfg(unix)]
fn conflict_before_failed_path(base: &Path) -> ResolvedOutput {
    fs::write(base.join("seed"), b"keep").unwrap();
    fs::hard_link(base.join("seed"), base.join("alias")).unwrap();
    std::os::unix::fs::symlink(base, base.join("linked")).unwrap();
    let layout = StorageLayout::new(
        ["alias", "linked/later"]
            .into_iter()
            .map(|path| LayoutFile {
                path: path.into(),
                length: 1,
                pad: false,
            })
            .collect(),
        1,
    )
    .unwrap();
    OutputPaths::resolve(Arc::new(layout), root(base))
}

#[cfg(unix)]
#[test]
fn fresh_comparison_stops_at_physical_conflict_before_later_probe_errors() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let competitor = conflict_before_failed_path(&base);
    for check in [
        Check::LiveRemoval,
        Check::Replay,
        Check::Admission { pending: true },
    ] {
        let mut comparison = Comparison {
            read_only: true,
            candidates: vec![paths(&base, "seed")],
            competitors: vec![Competitor {
                id: TorrentId(2),
                read_only: false,
                paths: Arc::clone(&competitor),
                removing: false,
            }],
            pending: Vec::new(),
            unresolved: false,
            check,
        };
        OBSERVATIONS.with(|count| count.set(0));
        if check.deleting() {
            // A pending lexical error has lower precedence than the competitor's
            // physical sharing: deletion can still classify this as nonexclusive.
            comparison.pending.push(Competitor {
                id: TorrentId(3),
                read_only: false,
                paths: paths(&base, "seed"),
                removing: true,
            });
            assert!(!comparison.check().unwrap());
        } else {
            let error = comparison.check().unwrap_err();
            assert_eq!(error.code, CommandErrorCode::InvalidState);
            assert_eq!(error.message, "output path conflicts with torrent 2");
        }
        // Two candidate variants and only the competitor's first logical leaf.
        // Its partial variant and linked directory must never be inspected.
        assert_eq!(OBSERVATIONS.with(|count| count.get()), 3);
    }

    fs::remove_file(base.join("alias")).unwrap();
    let mut comparison = Comparison {
        read_only: false,
        candidates: vec![paths(&base, "seed")],
        competitors: vec![Competitor {
            id: TorrentId(2),
            read_only: false,
            paths: competitor,
            removing: false,
        }],
        pending: Vec::new(),
        unresolved: false,
        check: Check::Replay,
    };
    // Without an earlier conflict, the same later probe error must surface.
    assert!(comparison.check().is_err());
}

#[cfg(unix)]
#[test]
fn startup_failed_competitor_fallback_preserves_conflict_error_precedence() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let competitor = conflict_before_failed_path(&base);
    for combined in [false, true] {
        let outputs = Outputs::default();
        restored_claim(&outputs, 1, &base, "seed", true);
        outputs.restore(
            TorrentId(2),
            Some(root(&base)),
            Ok(RestoredOutput::Known(Arc::clone(&competitor))),
            None,
        );
        assert_eq!(
            validate(&outputs, combined).err().unwrap(),
            "output path conflicts with torrent 2"
        );
        assert!(outputs.is_frozen(TorrentId(2)));
    }
}

#[cfg(unix)]
#[test]
fn removal_bootstrap_reports_sharing_before_later_competitor_probe_failure() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let competitor = conflict_before_failed_path(&base);
    let outputs = Outputs::default();
    outputs.restore(
        TorrentId(2),
        Some(root(&base)),
        Ok(RestoredOutput::Known(competitor)),
        None,
    );
    outputs.update(|table| {
        table.insert_claim(
            TorrentId(1),
            Claim {
                pending_roots: vec![OutputPaths::whole_root(root(&base))],
                removal: RemovalState::Published,
                ..Claim::default()
            },
        );
    });
    OBSERVATIONS.with(|count| count.set(0));
    let error = outputs
        .recover_removal(TorrentId(1), vec![paths(&base, "seed")])
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "pending deletion overlaps another torrent"
    );
    assert_eq!(OBSERVATIONS.with(|count| count.get()), 3);
    assert_eq!(outputs.lock().claims[&TorrentId(1)].pending_roots.len(), 1);
    assert_eq!(fs::read(base.join("seed")).unwrap(), b"keep");
}
