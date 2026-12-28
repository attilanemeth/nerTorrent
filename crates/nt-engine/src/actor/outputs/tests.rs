use super::*;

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
fn removal_retries_when_a_magnet_claim_is_published_after_the_snapshot() {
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
    outputs.insert(owner, paths).unwrap();
    outputs.register_unresolved(magnet, Some(root.clone()));
    outputs.freeze_removal(owner);
    fs::write(root.path.join("payload"), b"x").unwrap();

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
    fs::hard_link(root.path.join("payload"), root.path.join("alias")).unwrap();
    resume.send(()).unwrap();
    let (exclusive, _) = removal.join().unwrap().unwrap();
    assert!(!exclusive);
}
