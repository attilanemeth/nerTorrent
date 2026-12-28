use super::*;

fn mappings() -> Vec<(String, String)> {
    vec![
        ("first.bin".into(), "renamed.bin".into()),
        ("nested".into(), "local/deep".into()),
    ]
}

fn fixture(parent: &Path) -> Vec<u8> {
    let root = parent.join("payload");
    fs::create_dir_all(root.join("nested")).unwrap();
    fs::write(root.join("first.bin"), vec![7; 20_000]).unwrap();
    fs::write(root.join("nested/second.bin"), vec![9; 30_000]).unwrap();
    let built = build_torrent(
        BuildInput::Path(root.clone()),
        BuildOptions::default(),
        &CancellationToken::default(),
        |_| {},
    )
    .unwrap();
    fs::rename(root.join("first.bin"), root.join("renamed.bin")).unwrap();
    fs::create_dir(root.join("local")).unwrap();
    fs::rename(root.join("nested"), root.join("local/deep")).unwrap();
    built.torrent.bytes().to_vec()
}

fn add(bytes: Vec<u8>, parent: &Path, path_mappings: Vec<(String, String)>) -> Command {
    Command::AddTorrent {
        source: MetainfoSource::Bytes(bytes),
        root_name: None,
        path_mappings,
        save_path: parent.to_owned(),
        incomplete_path: None,
        paused: true,
        preallocation: Some(Preallocation::Full),
        file_priorities: Vec::new(),
        labels: Vec::new(),
    }
}

#[tokio::test]
async fn single_file_name_resolves_to_the_nested_local_payload_after_restart() {
    let work = tempfile::tempdir().unwrap();
    let parent = work.path().join("downloads");
    let state = work.path().join("state");
    fs::create_dir_all(parent.join("nested")).unwrap();
    let original = parent.join("wire.bin");
    fs::write(&original, b"existing").unwrap();
    let bytes = build_torrent(
        BuildInput::Path(original.clone()),
        BuildOptions::default(),
        &CancellationToken::default(),
        |_| {},
    )
    .unwrap()
    .torrent
    .bytes()
    .to_vec();
    fs::rename(original, parent.join("nested/local.bin")).unwrap();
    let mut actor = offline_actor(state.clone()).await;
    actor
        .command(add(
            bytes,
            &parent,
            vec![("wire.bin".into(), "nested/local.bin".into())],
        ))
        .await
        .unwrap();
    assert_eq!(actor.entries[0].name(), "nested/local.bin");
    assert_eq!(
        actor.entries[0].detail(true).files[0].path,
        "nested/local.bin"
    );
    actor.stop().await;
    drop(actor);
    let mut actor = start_goals_actor(&state, None).await;
    assert_eq!(actor.entries[0].name(), "nested/local.bin");
    assert_eq!(
        actor.entries[0].detail(true).files[0].path,
        "nested/local.bin"
    );
    assert_eq!(
        fs::read(parent.join(actor.entries[0].name())).unwrap(),
        b"existing"
    );
    assert!(!parent.join("wire.bin").exists());
    actor.stop().await;
}

#[tokio::test]
async fn paused_mapped_claims_conflict_with_actual_local_paths() {
    let work = tempfile::tempdir().unwrap();
    let parent = work.path().join("downloads");
    let bytes = fixture(&parent);
    let mut actor = offline_actor(work.path().join("state")).await;
    actor
        .command(add(bytes, &parent, mappings()))
        .await
        .unwrap();
    let other = build_torrent(
        BuildInput::Path(parent.join("payload")),
        BuildOptions::default(),
        &CancellationToken::default(),
        |_| {},
    )
    .unwrap()
    .torrent
    .bytes()
    .to_vec();
    let error = actor
        .command(add(other.clone(), &parent, Vec::new()))
        .await
        .unwrap_err();
    assert_eq!(error.code, CommandErrorCode::InvalidState);
    // The local claim does not reserve the old first.bin/nested paths.
    actor
        .command(add(
            other,
            &parent,
            vec![
                ("renamed.bin".into(), "first.bin".into()),
                ("local/deep".into(), "nested".into()),
            ],
        ))
        .await
        .unwrap();
    assert!(!parent.join("payload/first.bin").exists());
    actor.stop().await;
}

#[test]
fn pending_deletion_restores_mappings_and_invalid_mapping_keeps_payload() {
    for invalid in [false, true] {
        let work = tempfile::tempdir().unwrap();
        let parent = work.path().join("downloads");
        let state = work.path().join("state");
        let bytes = fixture(&parent);
        fs::write(parent.join("payload/first.bin"), b"unrelated original").unwrap();
        let runtime = || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
        };
        runtime().block_on(async {
            let mut actor = offline_actor(state.clone()).await;
            let CommandOutcome::Added { id } = actor
                .command(add(bytes, &parent, mappings()))
                .await
                .unwrap()
            else {
                panic!("expected Added");
            };
            let _gate = gate_removals(&mut actor);
            actor
                .command(Command::Remove {
                    id,
                    delete_files: true,
                })
                .await
                .unwrap();
            let mut saved = load_state(&state).unwrap();
            assert!(saved.torrents.is_empty());
            assert_eq!(saved.pending_deletes[0].path_mappings, mappings());
            if invalid {
                saved.pending_deletes[0].path_mappings =
                    vec![("first.bin".into(), "../outside".into())];
                save_state(&state, &saved).unwrap();
            }
        });
        runtime().block_on(async {
            let mut actor = start_goals_actor(&state, None).await;
            settle_removals(&mut actor).await;
            actor.on_tick().await;
            assert_eq!(
                load_state(&state).unwrap().pending_deletes.is_empty(),
                !invalid
            );
            assert_eq!(parent.join("payload/renamed.bin").exists(), invalid);
            assert_eq!(
                parent.join("payload/local/deep/second.bin").exists(),
                invalid
            );
            assert_eq!(
                fs::read(parent.join("payload/first.bin")).unwrap(),
                b"unrelated original"
            );
            actor.stop().await;
        });
    }
}
