#![allow(clippy::unwrap_used)]

use std::fs;

use super::*;

fn with_name(name: &str) -> BuildOptions {
    BuildOptions {
        metainfo: MetainfoOptions {
            name: Some(name.into()),
            ..MetainfoOptions::default()
        },
        ..BuildOptions::default()
    }
}

#[test]
fn name_override_uses_the_original_source_paths() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("original");
    fs::create_dir(&root).unwrap();
    let path = root.join("source.bin");
    fs::write(&path, b"payload").unwrap();
    let cancellation = CancellationToken::default();
    let single = build_torrent(
        BuildInput::Path(path.clone()),
        with_name("published.bin"),
        &cancellation,
        |_| {},
    )
    .unwrap();
    assert_eq!(single.torrent.metainfo.name, "published.bin");
    assert_eq!(single.torrent.metainfo.files[0].path, ["published.bin"]);
    assert_eq!(single.torrent.metainfo.content_length(), 7);

    for input in [
        BuildInput::Path(root),
        BuildInput::Files {
            name: "..".into(),
            files: vec![TorrentFile {
                path: vec!["source.bin".into()],
                source: path,
            }],
        },
    ] {
        let multi = build_torrent(input, with_name("published"), &cancellation, |_| {}).unwrap();
        assert_eq!(multi.torrent.metainfo.name, "published");
        assert_eq!(multi.torrent.metainfo.files[0].path, ["source.bin"]);
        assert_eq!(multi.torrent.metainfo.content_length(), 7);
        assert!(!multi.torrent.metainfo.is_single_file());
    }
}

#[test]
fn invalid_override_fails_before_hashing() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("source.bin");
    fs::write(&path, b"payload").unwrap();
    let error = build_torrent(
        BuildInput::Path(path),
        with_name("../unsafe"),
        &CancellationToken::default(),
        |_| panic!("invalid override must fail before reporting progress"),
    )
    .unwrap_err();
    assert!(
        matches!(error, BuildError::Metainfo(PlanError::InvalidPath(name)) if name == "../unsafe")
    );
}
