#![allow(clippy::unwrap_used)]

use nt_core::{Id20, Id32, PieceIndex};

use super::*;

const FORMATS: [TorrentFormat; 3] = [TorrentFormat::V1, TorrentFormat::V2, TorrentFormat::Hybrid];
const NAME: &str = "árvíz";

fn assemble(plan: &BuildPlan) -> BuiltTorrent {
    let mut assembler = plan.assembler();
    for piece in plan.pieces() {
        if plan.format().has_v1() {
            assembler.set_v1_piece(piece.index, Id20([1; 20])).unwrap();
        }
        if let Some(v2) = piece.v2 {
            for (index, _) in v2.leaves() {
                assembler
                    .set_v2_leaf(v2.file_index, index, Id32([2; 32]))
                    .unwrap();
            }
        }
    }
    assembler.finish().unwrap()
}

fn assert_matches_fresh_parse(result: &BuiltTorrent) {
    let retained = &result.metainfo;
    let fresh = Metainfo::from_bytes(result.bytes()).unwrap();
    assert_eq!(retained.name, fresh.name);
    assert_eq!(retained.info_hash, fresh.info_hash);
    assert_eq!(retained.piece_length, fresh.piece_length);
    assert_eq!(retained.total_length, fresh.total_length);
    assert_eq!(retained.private, fresh.private);
    assert_eq!(retained.trackers, fresh.trackers);
    assert_eq!(retained.url_list, fresh.url_list);
    assert_eq!(retained.comment, fresh.comment);
    assert_eq!(retained.created_by, fresh.created_by);
    assert_eq!(retained.creation_date, fresh.creation_date);
    assert_eq!(retained.files, fresh.files);
    assert_eq!(retained.piece_hashes_v1(), fresh.piece_hashes_v1());
    assert_eq!(retained.raw_info(), fresh.raw_info());
    assert_eq!(retained.num_pieces(), fresh.num_pieces());
    for index in 0..fresh.files.len() {
        assert_eq!(retained.piece_layer(index), fresh.piece_layer(index));
    }
    for index in 0..fresh.num_pieces() {
        assert_eq!(
            retained.piece_len(PieceIndex(index)),
            fresh.piece_len(PieceIndex(index))
        );
    }
}

#[test]
fn single_file_uses_override_in_name_and_v2_tree() {
    for format in FORMATS {
        let plan = BuildPlan::single(
            "source.bin".into(),
            u64::from(BLOCK_SIZE) + 12,
            BuildOptions {
                format,
                name: Some(NAME.into()),
                private: true,
                comment: Some("retained from the outer dictionary".into()),
                ..BuildOptions::default()
            },
        )
        .unwrap();
        assert_eq!(plan.files().next().unwrap().1.path, [NAME]);
        let result = assemble(&plan);
        assert_matches_fresh_parse(&result);
        assert_eq!(result.metainfo.name, NAME);
        assert_eq!(result.metainfo.files[0].path, [NAME]);
        assert!(result.metainfo.is_single_file());

        if format.has_v2() {
            let info = nt_bencode::decode(result.info_bytes()).unwrap();
            let tree = info.as_dict().unwrap().get_dict(b"file tree").unwrap();
            assert!(
                tree.get_dict(NAME.as_bytes())
                    .unwrap()
                    .get_dict(b"")
                    .is_some()
            );
            assert!(tree.get(b"source.bin").is_none());
        }
    }
}

#[test]
fn multi_file_uses_override_for_root_only() {
    for format in FORMATS {
        let plan = BuildPlan::multi(
            "source".into(),
            vec![
                InputFile::new(vec!["first.bin".into()], 3),
                InputFile::new(vec!["nested".into(), "second.bin".into()], 5),
            ],
            BuildOptions {
                format,
                name: Some(NAME.into()),
                ..BuildOptions::default()
            },
        )
        .unwrap();
        let result = assemble(&plan);
        assert_matches_fresh_parse(&result);
        assert_eq!(result.metainfo.name, NAME);
        assert!(!result.metainfo.is_single_file());
        let paths: Vec<_> = result
            .metainfo
            .files
            .iter()
            .filter(|file| !file.pad)
            .map(|file| file.path.as_slice())
            .collect();
        assert_eq!(paths[0], ["first.bin"]);
        assert_eq!(paths[1], ["nested", "second.bin"]);
        assert_eq!(paths.len(), 2);
    }
}

#[test]
fn rejects_nonportable_name_overrides() {
    for name in [
        "", ".", "..", "a/b", "a\\b", "a\0b", "CON", "a:", "a.", "a ",
    ] {
        let options = BuildOptions {
            name: Some(name.into()),
            ..BuildOptions::default()
        };
        assert!(matches!(
            BuildPlan::single("source.bin".into(), 1, options.clone()),
            Err(BuildError::InvalidPath(path)) if path == name
        ));
        assert!(matches!(
            BuildPlan::multi("source".into(), vec![InputFile::new(vec!["file".into()], 1)], options),
            Err(BuildError::InvalidPath(path)) if path == name
        ));
    }
}

#[test]
fn file_attributes_round_trip_in_all_formats() {
    for format in FORMATS {
        let options = BuildOptions {
            format,
            ..BuildOptions::default()
        };
        let payload = InputFile {
            executable: true,
            hidden: true,
            sha1: Some(Id20([4; 20])),
            ..InputFile::new(vec!["nested".into(), "payload".into()], 7)
        };
        let link = InputFile {
            hidden: true,
            symlink_target: Some(payload.path.clone()),
            ..InputFile::new(vec!["link".into()], 0)
        };
        let single = InputFile {
            path: vec!["payload".into()],
            ..payload.clone()
        };
        let result = assemble(&BuildPlan::single_with_file(single, options.clone()).unwrap());
        assert_matches_fresh_parse(&result);
        let file = &result.metainfo.files[0];
        assert!(file.hidden && file.executable);
        assert_eq!(file.sha1, Some(Id20([4; 20])));

        let plan = BuildPlan::multi("root".into(), vec![payload, link], options).unwrap();
        assert_eq!(plan.content_bytes(), 7);
        assert!(plan.v2_piece(0, 0).is_none());
        assert!(matches!(
            plan.pieces().next().unwrap().ranges[0],
            PieceRange::File { file_index: 1, .. }
        ));
        let result = assemble(&plan);
        assert_matches_fresh_parse(&result);
        assert_eq!(
            result.metainfo.files[0].symlink_target.as_deref().unwrap(),
            ["nested", "payload"]
        );
        assert!(result.metainfo.files[0].hidden);
        assert!(result.metainfo.files[1].executable && result.metainfo.files[1].hidden);
        assert_eq!(result.metainfo.files[1].sha1, Some(Id20([4; 20])));
        assert_eq!(
            result
                .metainfo
                .file_slices(PieceIndex(0))
                .next()
                .unwrap()
                .file_index,
            1
        );
    }
}

#[test]
fn builder_rejects_invalid_symlinks_at_planning_time() {
    let plan = |length, target: &str| {
        BuildPlan::multi(
            "root".into(),
            vec![
                InputFile {
                    symlink_target: Some(vec![target.into()]),
                    ..InputFile::new(vec!["link".into()], length)
                },
                InputFile::new(vec!["payload".into()], 7),
            ],
            BuildOptions::default(),
        )
    };
    assert!(plan(0, "payload").is_ok());
    assert!(matches!(
        plan(1, "payload"),
        Err(BuildError::InvalidOption(_))
    ));
    assert!(matches!(
        plan(0, "missing"),
        Err(BuildError::InvalidOption(_))
    ));
    assert!(matches!(plan(0, ".."), Err(BuildError::InvalidPath(_))));
}

#[test]
fn optional_attributes_leave_legacy_info_hashes_unchanged() {
    for (format, v1, v2) in [
        (
            TorrentFormat::V1,
            Some("aa521c69654105ea2b14a6f5f6dc8b9b902fc790"),
            None,
        ),
        (
            TorrentFormat::V2,
            None,
            Some("c6ba7886916e847ce6b198d03729bf3628fb55d6ff0c8121ba90ee3a5ece02b2"),
        ),
        (
            TorrentFormat::Hybrid,
            Some("9320d5300e0de87d0b37612b6640c3934b484394"),
            Some("fdb7a0b8433baccd6f351c6790d0ae5c8d0dce802693bb045598908c84631a17"),
        ),
    ] {
        let plan = BuildPlan::single(
            "seed.bin".into(),
            7,
            BuildOptions {
                format,
                ..BuildOptions::default()
            },
        )
        .unwrap();
        let hash = assemble(&plan).info_hash;
        assert_eq!(hash.v1().map(|id| id.to_string()).as_deref(), v1);
        assert_eq!(hash.v2().map(|id| id.to_string()).as_deref(), v2);
    }
}
