#![allow(clippy::unwrap_used)]

use std::fs;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::thread;

use nt_core::PieceIndex;
use nt_metainfo::Metainfo;
use nt_metainfo::builder::{
    BuildError as PlanError, BuildOptions as MetainfoOptions, PieceSize, TorrentFormat,
};
use nt_storage::create::{
    BuildError, BuildInput, BuildOptions, BuildProgress, CancellationToken, CreatedTorrent,
    TorrentFile, build_torrent,
};

const PIECE: u32 = 32 * 1024;
const TREE: &[(&str, u32, u8)] = &[
    ("alpha/nested.bin", 3100, 1),
    ("alpha-/alt.bin", 2 * PIECE + 113, 2),
    ("boundary.bin", PIECE, 3),
    ("empty.bin", 0, 4),
    ("z-final.bin", 19001, 5),
    ("zz-empty.bin", 0, 6),
];

fn options(format: TorrentFormat) -> BuildOptions {
    BuildOptions {
        metainfo: MetainfoOptions {
            format,
            piece_size: PieceSize::Bytes(PIECE),
            ..MetainfoOptions::default()
        },
        hash_workers: NonZeroUsize::new(2),
        ..BuildOptions::default()
    }
}

fn build(input: BuildInput, options: BuildOptions) -> Result<CreatedTorrent, BuildError> {
    build_torrent(input, options, &CancellationToken::default(), |_| {})
}

fn write_pattern(path: &Path, size: u32, seed: u8) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let bytes: Vec<_> = (0..size)
        .map(|i| (31 * i + (i >> 8) + u32::from(seed)) as u8)
        .collect();
    fs::write(path, bytes).unwrap();
}

fn expect_reference(result: &CreatedTorrent, reference: &[u8]) -> Metainfo {
    let expected = Metainfo::from_bytes(reference).unwrap();
    assert_eq!(result.torrent.info_hash, expected.info_hash);
    assert_eq!(result.torrent.bytes(), reference);
    expected
}

#[test]
fn single_file_matches_libtorrent_for_all_formats() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("solo.bin");
    write_pattern(&path, 2 * PIECE + 113, 17);

    let variants: [(TorrentFormat, &[u8]); 3] = [
        (
            TorrentFormat::V1,
            include_bytes!("../../nt-metainfo/tests/fixtures/builder/single-v1.torrent"),
        ),
        (
            TorrentFormat::V2,
            include_bytes!("../../nt-metainfo/tests/fixtures/builder/single-v2.torrent"),
        ),
        (
            TorrentFormat::Hybrid,
            include_bytes!("../../nt-metainfo/tests/fixtures/builder/single-hybrid.torrent"),
        ),
    ];
    for (format, reference) in variants {
        let result = build(BuildInput::Path(path.clone()), options(format)).unwrap();
        let parsed = expect_reference(&result, reference);
        assert!(parsed.is_single_file());
        assert_eq!(parsed.num_pieces(), 3);
        assert_eq!(parsed.piece_len(PieceIndex(2)), 113);
        assert_eq!(
            parsed.piece_layer(0).map(<[_]>::len),
            (format != TorrentFormat::V1).then_some(3)
        );
        assert_eq!(parsed.files[0].path, ["solo.bin"]);
        assert_eq!(result.hash_workers, 2);
    }
}

#[test]
fn recursive_directory_matches_libtorrent_for_all_formats() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("tree");
    for (relative, length, seed) in TREE.iter().rev() {
        write_pattern(&path.join(relative), *length, *seed);
    }

    let variants: [(TorrentFormat, &[u8]); 3] = [
        (
            TorrentFormat::V1,
            include_bytes!("../../nt-metainfo/tests/fixtures/builder/tree-v1.torrent"),
        ),
        (
            TorrentFormat::V2,
            include_bytes!("../../nt-metainfo/tests/fixtures/builder/tree-v2.torrent"),
        ),
        (
            TorrentFormat::Hybrid,
            include_bytes!("../../nt-metainfo/tests/fixtures/builder/tree-hybrid.torrent"),
        ),
    ];
    for (format, reference) in variants {
        let result = build(BuildInput::Path(path.clone()), options(format)).unwrap();
        let parsed = expect_reference(&result, reference);
        let real: Vec<_> = parsed.files.iter().filter(|file| !file.pad).collect();
        assert_eq!(
            real.iter()
                .map(|file| file.path.join("/"))
                .collect::<Vec<_>>(),
            TREE.iter().map(|file| file.0).collect::<Vec<_>>()
        );
        assert_eq!(parsed.content_length(), 120_518);
        assert_eq!(real[3].length, 0);
        assert!(real[3].pieces_root.is_none());
        let pads: Vec<_> = parsed
            .files
            .iter()
            .filter(|file| file.pad)
            .map(|file| file.length)
            .collect();
        match format {
            TorrentFormat::V1 => {
                assert!(pads.is_empty());
                assert_eq!(real[1].offset, 3100);
                assert_eq!(parsed.num_pieces(), 4);
            }
            TorrentFormat::V2 | TorrentFormat::Hybrid => {
                assert_eq!(parsed.num_pieces(), 6);
                assert!(real.iter().all(|file| file.offset % u64::from(PIECE) == 0));
                assert_eq!(real[2].length, u64::from(PIECE));
                let alt = parsed
                    .files
                    .iter()
                    .position(|file| file.path == ["alpha-", "alt.bin"])
                    .unwrap();
                assert_eq!(parsed.piece_layer(alt).unwrap().len(), 3);
                if format == TorrentFormat::Hybrid {
                    assert_eq!(pads, [29_668, 32_655, 13_767]);
                } else {
                    assert!(pads.is_empty());
                }
            }
        }
    }
}

#[test]
fn explicit_paths_are_sorted_and_independent_of_local_names() {
    let temp = tempfile::tempdir().unwrap();
    let mut files = Vec::new();
    for (index, (relative, length, seed)) in TREE.iter().rev().enumerate() {
        let source = temp.path().join(index.to_string());
        write_pattern(&source, *length, *seed);
        files.push(TorrentFile {
            path: relative.split('/').map(str::to_owned).collect(),
            source,
        });
    }
    let input = BuildInput::Files {
        name: "tree".into(),
        files,
    };
    let result = build(input, options(TorrentFormat::Hybrid)).unwrap();
    expect_reference(
        &result,
        include_bytes!("../../nt-metainfo/tests/fixtures/builder/tree-hybrid.torrent"),
    );
}

#[test]
fn hybrid_padding_does_not_shadow_real_content() {
    let temp = tempfile::tempdir().unwrap();
    fs::write(temp.path().join(".pad"), b"real content").unwrap();
    fs::write(temp.path().join("other"), b"other content").unwrap();
    let result = build(
        BuildInput::Path(temp.path().to_owned()),
        options(TorrentFormat::Hybrid),
    )
    .unwrap();
    let parsed = Metainfo::from_bytes(result.torrent.bytes()).unwrap();
    assert_eq!(parsed.files[0].path, [".pad"]);
    assert!(!parsed.files[0].pad);
    assert!(parsed.files[1].pad);
    assert_eq!(parsed.files[1].path[0], ".pad.1");
}

#[test]
fn empty_single_and_multi_file_torrents_use_no_hash_workers() {
    let temp = tempfile::tempdir().unwrap();
    let single = temp.path().join("empty");
    fs::write(&single, []).unwrap();
    fs::write(temp.path().join("empty-too"), []).unwrap();
    for path in [single.as_path(), temp.path()] {
        for format in [TorrentFormat::V1, TorrentFormat::V2, TorrentFormat::Hybrid] {
            let mut progress = Vec::new();
            let result = build_torrent(
                BuildInput::Path(path.to_owned()),
                options(format),
                &CancellationToken::default(),
                |sample| progress.push(sample),
            )
            .unwrap();
            assert_eq!(
                progress,
                [BuildProgress {
                    bytes_hashed: 0,
                    total_bytes: 0
                }]
            );
            assert_eq!(result.torrent.piece_count, 0);
            assert_eq!(result.hash_workers, 0);
            let parsed = Metainfo::from_bytes(result.torrent.bytes()).unwrap();
            assert_eq!(parsed.files.len(), if path == single { 1 } else { 2 });
            assert!(
                parsed
                    .files
                    .iter()
                    .all(|file| file.offset == 0 && !file.pad && file.pieces_root.is_none())
            );
        }
    }
}

#[test]
fn excessive_piece_count_is_rejected_before_reading() {
    let file = tempfile::NamedTempFile::with_prefix("too-many-pieces").unwrap();
    file.as_file().set_len(2 * 1024 * 1024 + 1).unwrap();
    let settings = BuildOptions {
        metainfo: MetainfoOptions {
            format: TorrentFormat::V1,
            piece_size: PieceSize::Bytes(1),
            ..MetainfoOptions::default()
        },
        ..BuildOptions::default()
    };
    let result = build_torrent(
        BuildInput::Path(file.path().to_owned()),
        settings,
        &CancellationToken::default(),
        |_| panic!("invalid plan reached the hashing stage"),
    );
    assert!(matches!(
        result,
        Err(BuildError::Metainfo(PlanError::Limit("piece count")))
    ));
}

#[test]
fn progress_is_serial_on_caller_thread_and_supports_cancellation() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("data");
    write_pattern(&path, 6 * PIECE + 13, 42);
    let input = BuildInput::Path(path);
    let caller = thread::current().id();
    let cancel = CancellationToken::default();
    let mut events = Vec::new();
    let result = build_torrent(
        input.clone(),
        options(TorrentFormat::Hybrid),
        &cancel,
        |sample| {
            assert_eq!(thread::current().id(), caller);
            assert_eq!(sample.total_bytes, u64::from(6 * PIECE + 13));
            events.push(sample.bytes_hashed);
        },
    )
    .unwrap();
    assert_eq!(result.torrent.piece_count, 7);
    assert_eq!(
        events,
        [
            0,
            PIECE,
            2 * PIECE,
            3 * PIECE,
            4 * PIECE,
            5 * PIECE,
            6 * PIECE,
            6 * PIECE + 13
        ]
        .map(u64::from)
    );

    let signal = cancel.clone();
    events.clear();
    let cancelled = build_torrent(
        input.clone(),
        options(TorrentFormat::Hybrid),
        &cancel,
        |sample| {
            events.push(sample.bytes_hashed);
            if sample.bytes_hashed > 0 {
                signal.cancel();
            }
        },
    );
    assert!(matches!(cancelled, Err(BuildError::Cancelled)));
    assert_eq!(events, [0, u64::from(PIECE)]);
    assert!(matches!(
        build_torrent(input, BuildOptions::default(), &cancel, |_| panic!(
            "cancelled before scanning"
        )),
        Err(BuildError::Cancelled)
    ));
}

#[test]
fn source_size_changes_are_reported() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("data");
    fs::write(&path, b"before").unwrap();
    let result = build_torrent(
        BuildInput::Path(path.clone()),
        BuildOptions::default(),
        &CancellationToken::default(),
        |_| fs::write(&path, b"different length").unwrap(),
    );
    assert!(matches!(result, Err(BuildError::SourceChanged(changed)) if changed == path));
}

#[test]
fn ignore_hidden_paths_in_both_input_modes() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("tree");
    for relative in ["ok", ".hidden", ".hidden-dir/file"] {
        write_pattern(&path.join(relative), 5, 0);
    }
    let settings = BuildOptions {
        ignore_hidden: true,
        ..BuildOptions::default()
    };
    let result = build(BuildInput::Path(path.clone()), settings.clone()).unwrap();
    let parsed = Metainfo::from_bytes(result.torrent.bytes()).unwrap();
    assert_eq!(parsed.files.len(), 1);
    assert_eq!(parsed.files[0].path, ["ok"]);
    let listed = BuildInput::Files {
        name: "tree".into(),
        files: vec![
            TorrentFile {
                path: vec!["ok".into()],
                source: path.join(".hidden"),
            },
            TorrentFile {
                path: vec![".hidden-dir".into(), "file".into()],
                source: PathBuf::from("unused"),
            },
        ],
    };
    assert_eq!(
        result.torrent.bytes(),
        build(listed, settings).unwrap().torrent.bytes()
    );
}

#[cfg(unix)]
#[test]
fn symlinks_are_skipped_or_rejected_without_following() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("tree");
    write_pattern(&path.join("file"), 10, 0);
    symlink("file", path.join("link")).unwrap();
    symlink("missing", path.join("dangling")).unwrap();
    symlink(".", path.join("directory-link")).unwrap();
    let input = BuildInput::Path(path.clone());
    let result = build(input.clone(), BuildOptions::default()).unwrap();
    assert_eq!(
        Metainfo::from_bytes(result.torrent.bytes())
            .unwrap()
            .files
            .len(),
        1
    );
    let strict = BuildOptions {
        reject_symlinks: true,
        ..BuildOptions::default()
    };
    assert!(matches!(build(input, strict), Err(BuildError::Symlink(_))));
    assert!(matches!(
        build(
            BuildInput::Path(path.join("directory-link/")),
            BuildOptions::default()
        ),
        Err(BuildError::Metainfo(PlanError::NoFiles))
    ));
}
