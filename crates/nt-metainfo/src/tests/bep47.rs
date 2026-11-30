use super::*;
use crate::SymlinkNeutralizationReason::{self, *};
use crate::{MAX_METAINFO_WARNINGS, MetainfoWarning, PathError};
use sha2::Digest;

fn v1_single(fields: V) -> V {
    fields
        .with("name", "file")
        .with("pieces", Vec::<u8>::new())
        .with("piece length", i64::from(PL))
}

fn v2_single(fields: V) -> V {
    v2_info(
        "file",
        V::dict().with("file", V::dict().with("", fields)),
        PL,
    )
}

fn target(components: &[&str]) -> V {
    V::List(components.iter().copied().map(V::from).collect())
}

fn symlink(components: &[&str]) -> V {
    V::dict()
        .with("attr", "l")
        .with("symlink path", target(components))
}

fn v1_link(fields: V) -> V {
    v1_multi(
        "root",
        vec![
            v1_file(4, &["before"], false),
            fields.with("path", target(&["elsewhere", "link"])),
            v1_file(6, &["nested", "target"], false),
        ],
        10,
        PL,
    )
}

fn v2_link(fields: V) -> V {
    v2_info(
        "root",
        V::dict()
            .with("before", v2_leaf(4, &Id32([1; 32])))
            .with(
                "elsewhere",
                V::dict().with("link", V::dict().with("", fields)),
            )
            .with(
                "nested",
                V::dict().with("target", v2_leaf(6, &Id32([2; 32]))),
            ),
        PL,
    )
}

fn assert_neutralized(meta: &Metainfo, file_index: usize, reason: SymlinkNeutralizationReason) {
    let link = &meta.files[file_index];
    assert!(link.is_symlink());
    assert_eq!(link.length, 0);
    assert_eq!(link.symlink_target, None);
    assert_eq!(link.pieces_root, None);
    assert!(meta.v2_file(file_index).is_none());
    assert_eq!(
        meta.warnings(),
        [MetainfoWarning::SymlinkNeutralized { file_index, reason }]
    );
    assert_eq!(meta.dropped_warning_count(), 0);
}

#[test]
fn decodes_attributes_and_sha1_on_each_file_representation() {
    for (attr, flags) in [
        (b"p".as_slice(), (true, false, false)),
        (b"x", (false, true, false)),
        (b"h", (false, false, true)),
        (b"hxpqxp\xff", (true, true, true)),
        (b"q\xff", (false, false, false)),
    ] {
        let fields = V::dict()
            .with("attr", attr)
            .with("length", 0)
            .with("sha1", vec![9; 20]);
        for info in [
            v1_single(fields.clone()),
            v1_multi(
                "root",
                vec![fields.clone().with("path", target(&["file"]))],
                0,
                PL,
            ),
            v2_single(fields),
        ] {
            let meta = Metainfo::from_bytes(&wrap(info)).unwrap();
            let file = &meta.files[0];
            assert_eq!((file.pad, file.executable, file.hidden), flags);
            assert!(!file.is_symlink());
            assert_eq!(file.sha1, Some(Id20([9; 20])));
        }
    }
}

#[test]
fn rejects_malformed_sha1_on_each_file_representation() {
    for hash in [
        V::Bytes(vec![]),
        V::Bytes(vec![9; 19]),
        V::Bytes(vec![9; 21]),
        V::Int(20),
    ] {
        let fields = V::dict().with("length", 0).with("sha1", hash);
        for info in [
            v1_single(fields.clone()),
            v1_multi(
                "root",
                vec![fields.clone().with("path", target(&["file"]))],
                0,
                PL,
            ),
            v2_single(fields),
        ] {
            assert_eq!(
                Metainfo::from_info_bytes(&info.to_bytes()).unwrap_err(),
                MetainfoError::Field("sha1")
            );
        }
    }
}

#[test]
fn v1_symlink_occupies_no_bytes_even_in_the_middle_of_a_piece() {
    for (fields, flags) in [
        (symlink(&["nested", "target"]), (false, false, false)),
        (
            symlink(&["nested", "target"])
                .with("length", 0)
                .with("attr", "lxqhp"),
            (true, true, true),
        ),
    ] {
        let meta = Metainfo::from_bytes(&wrap(v1_link(fields))).unwrap();
        assert!(meta.warnings().is_empty());
        let link = &meta.files[1];
        assert_eq!((link.pad, link.executable, link.hidden), flags);
        assert!(link.is_symlink());
        assert_eq!(
            link.symlink_target.as_deref().unwrap(),
            ["nested", "target"]
        );
        assert_eq!((link.offset, link.length, meta.files[2].offset), (4, 0, 4));
        assert_eq!((meta.content_length(), meta.num_pieces()), (10, 1));
        assert_eq!(
            meta.file_slices(PieceIndex(0))
                .map(|slice| (slice.file_index, slice.len))
                .collect::<Vec<_>>(),
            [(0, 4), (2, 6)]
        );
    }
}

#[test]
fn v2_symlink_can_omit_length_and_merkle_root() {
    let tree = V::dict()
        .with("link", V::dict().with("", symlink(&["nested"])))
        .with(
            "nested",
            V::dict().with("target", v2_leaf(2, &Id32([7; 32]))),
        );
    let meta = Metainfo::from_bytes(&wrap(v2_info("root", tree, PL))).unwrap();
    assert!(meta.warnings().is_empty());
    assert_eq!(meta.files[0].symlink_target.as_deref().unwrap(), ["nested"]);
    assert_eq!(meta.files[0].pieces_root, None);
    assert_eq!((meta.total_length, meta.num_pieces()), (2, 1));
    assert!(meta.v2_file(0).is_none());
    assert_eq!(meta.v2_file_index(&[b"link"]), Some(0));
    assert_eq!(
        meta.file_slices(PieceIndex(0)).next().unwrap().file_index,
        1
    );
}

#[test]
fn neutralizes_unsafe_or_unlisted_symlink_targets() {
    let oversized = "a".repeat(crate::MAX_COMPONENT_LEN + 1);
    for (path, error) in [
        (vec![], PathError::Empty),
        (vec!["", "nested"], PathError::Empty),
        (vec!["..", "target"], PathError::Traversal),
        (vec!["a", "..", "..", "b"], PathError::Traversal),
        (vec!["nested", "."], PathError::Traversal),
        (vec!["/etc"], PathError::Separator),
        (vec![r"\server\share"], PathError::Separator),
        (vec!["nested/target"], PathError::Separator),
        (vec!["nested", "target\0"], PathError::Separator),
        (vec!["..."], PathError::Empty),
        (vec![oversized.as_str()], PathError::TooLong),
    ] {
        for info in [v1_link(symlink(&path)), v2_link(symlink(&path))] {
            let meta = Metainfo::from_bytes(&wrap(info)).unwrap();
            assert_neutralized(&meta, 1, InvalidComponent(error));
            assert_eq!(meta.files[1].path, ["elsewhere", "link"]);
        }
    }
    for (path, reason) in [
        (&["C:", "target"][..], DrivePrefix),
        (&["c:target"][..], DrivePrefix),
        (&["missing"][..], UnlistedTarget),
        (&["Nested"][..], UnlistedTarget),
        (&["nest"][..], UnlistedTarget),
        (&["before", "target"][..], UnlistedTarget),
        (&["elsewhere", "link"][..], UnlistedTarget),
        (&["elsewhere"][..], UnlistedTarget),
    ] {
        for info in [v1_link(symlink(path)), v2_link(symlink(path))] {
            let meta = Metainfo::from_info_bytes(&info.to_bytes()).unwrap();
            assert_neutralized(&meta, 1, reason);
        }
    }
}

#[test]
fn neutralizes_targets_that_only_name_padding() {
    for path in [&[".pad"][..], &[".pad", "1"][..]] {
        let info = v1_multi(
            "root",
            vec![
                v1_file(1, &[".pad", "1"], true),
                symlink(path).with("path", target(&["link"])),
            ],
            1,
            PL,
        );
        let meta = Metainfo::from_info_bytes(&info.to_bytes()).unwrap();
        assert_neutralized(&meta, 1, UnlistedTarget);
    }
}

#[test]
fn neutralizes_targets_exceeding_the_path_depth_limit() {
    let info = v1_link(symlink(&["part"; MAX_PATH_DEPTH + 1]));
    let meta = Metainfo::from_info_bytes(&info.to_bytes()).unwrap();
    assert_neutralized(&meta, 1, PathDepth);
}

#[test]
fn sanitizes_target_and_charges_it_to_path_budgets() {
    let info = v1_multi(
        "r",
        vec![
            symlink(&["CON."]).with("path", target(&["l"])),
            v1_file(0, &["CON."], false),
        ],
        0,
        PL,
    )
    .to_bytes();
    let meta = Metainfo::from_info_bytes(&info).unwrap();
    assert_eq!(meta.files[0].symlink_target.as_deref().unwrap(), ["_CON"]);
    for (limits, budget) in [
        (
            MetainfoLimits {
                max_name_bytes: 9,
                ..MetainfoLimits::default()
            },
            "total path bytes",
        ),
        (
            MetainfoLimits {
                max_path_components: 2,
                ..MetainfoLimits::default()
            },
            "total path components",
        ),
    ] {
        assert_eq!(
            Metainfo::from_info_bytes_with_limits(&info, limits).unwrap_err(),
            MetainfoError::Limit(budget)
        );
    }
}

#[test]
fn neutralizes_missing_or_malformed_link_fields() {
    let link = V::dict().with("attr", "l");
    for fields in [
        link.clone(),
        link.clone().with("symlink path", "target"),
        link.with("symlink path", V::List(vec![V::Int(1)])),
    ] {
        for info in [v1_link(fields.clone()), v2_link(fields)] {
            let meta = Metainfo::from_info_bytes(&info.to_bytes()).unwrap();
            assert_neutralized(&meta, 1, InvalidTargetField);
        }
    }
    for info in [
        v1_single(symlink(&["missing"])),
        v2_single(symlink(&["missing"])),
    ] {
        let meta = Metainfo::from_info_bytes(&info.to_bytes()).unwrap();
        assert_neutralized(&meta, 0, UnlistedTarget);
    }
}

#[test]
fn symlinks_ignore_the_encoded_length() {
    for length in [V::Int(1), V::Int(-1), V::from("0")] {
        let fields = symlink(&["nested", "target"]).with("length", length);
        let single = v1_single(fields.clone());
        let meta = Metainfo::from_info_bytes(&single.to_bytes()).unwrap();
        assert_neutralized(&meta, 0, UnlistedTarget);
        assert_eq!((meta.total_length, meta.num_pieces()), (0, 0));
        for (info, pieces, next_offset) in [
            (v1_link(fields.clone()), 1, 4),
            (v2_link(fields), 2, u64::from(PL)),
        ] {
            let meta = Metainfo::from_info_bytes(&info.to_bytes()).unwrap();
            let link = &meta.files[1];
            assert!(link.is_symlink());
            assert_eq!(
                link.symlink_target.as_deref().unwrap(),
                ["nested", "target"]
            );
            assert_eq!(
                (link.length, link.offset, meta.files[2].offset),
                (0, next_offset, next_offset)
            );
            assert_eq!((meta.total_length, meta.num_pieces()), (10, pieces));
            assert!(meta.warnings().is_empty());
        }
    }
}

#[test]
fn hybrid_merges_attributes_and_neutralizes_symlink_disagreements() {
    let info = |v1_link: V, v2_link: V| {
        hybrid_info(
            vec![
                v1_file(1, &["first"], false),
                v1_file(i64::from(PL) - 1, &[".pad", "fill"], true),
                v1_link.with("path", target(&["link"])),
                v1_file(0, &["payload"], false).with("attr", "x"),
            ],
            u64::from(PL),
            V::dict()
                .with("first", v2_leaf(1, &Id32([4; 32])))
                .with("link", V::dict().with("", v2_link))
                .with(
                    "payload",
                    V::dict().with(
                        "",
                        V::dict()
                            .with("length", 0)
                            .with("attr", "h")
                            .with("sha1", vec![3; 20]),
                    ),
                ),
            PL,
        )
    };
    let valid = symlink(&["payload"]);
    let meta = Metainfo::from_bytes(&wrap(info(valid.clone(), valid.clone()))).unwrap();
    assert!(meta.warnings().is_empty());
    assert!(meta.files[2].is_symlink());
    assert_eq!(
        meta.files[2].symlink_target.as_deref().unwrap(),
        ["payload"]
    );
    assert_eq!(
        (
            meta.files[3].executable,
            meta.files[3].hidden,
            meta.files[3].sha1
        ),
        (true, true, Some(Id20([3; 20])))
    );
    let empty = V::dict().with("length", 0);
    let malformed = V::dict().with("attr", "l");
    for (v1, v2, reason) in [
        (valid.clone(), symlink(&["first"]), HybridMismatch),
        (valid.clone(), malformed.clone(), HybridMismatch),
        (malformed.clone(), valid.clone(), InvalidTargetField),
        (malformed.clone(), malformed, InvalidTargetField),
        (valid.clone(), empty.clone(), HybridMismatch),
        (empty, valid, HybridMismatch),
    ] {
        let bytes = info(v1, v2).to_bytes();
        let meta = Metainfo::from_info_bytes(&bytes).unwrap();
        assert_neutralized(&meta, 2, reason);
        assert_eq!(meta.files[2].path, ["link"]);
        assert_eq!(meta.raw_info(), bytes);
        assert_eq!(
            meta.info_hash.v1(),
            Id20::from_slice(&sha1::Sha1::digest(&bytes))
        );
        assert_eq!(
            meta.info_hash.v2(),
            Id32::from_slice(&sha2::Sha256::digest(&bytes))
        );
    }
}

#[test]
fn caps_retained_warnings_and_counts_all_neutralizations() {
    let count = MAX_METAINFO_WARNINGS + 7;
    let files = (0..count)
        .map(|index| {
            symlink(&[if index % 2 == 0 { ".." } else { "missing" }])
                .with("path", target(&[&format!("link-{index}")]))
        })
        .collect();
    let info = v1_multi("root", files, 0, PL).to_bytes();
    let meta = Metainfo::from_info_bytes(&info).unwrap();
    assert_eq!(meta.files.len(), count);
    assert!(
        meta.files
            .iter()
            .all(|file| file.is_symlink() && file.symlink_target.is_none())
    );
    assert_eq!(meta.warnings().len(), MAX_METAINFO_WARNINGS);
    assert_eq!(meta.dropped_warning_count(), 7);
}
