use super::*;
use crate::{MAX_STORAGE_PATH_MAPPING_BYTES, MAX_STORAGE_PATH_MAPPINGS, StoragePathMappingError};

fn multi(paths: &[&[&str]]) -> Metainfo {
    let files = paths.iter().map(|path| v1_file(1, path, false)).collect();
    Metainfo::from_bytes(&wrap(v1_multi("root", files, paths.len() as u64, PL))).unwrap()
}

fn mappings(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(from, to)| ((*from).into(), (*to).into()))
        .collect()
}

#[test]
fn longest_original_prefix_wins_without_chaining_and_preserves_wire_identity() {
    let mut meta = multi(&[&["old", "a"], &["old", "nested", "b"], &["other", "c"]]);
    let original = meta.clone();
    meta.set_storage_root_name("local-root".into()).unwrap();
    meta.set_storage_path_mappings(mappings(&[
        ("old", "other"),
        ("old/nested", "relocated"),
        ("old/nested/b", "exact.bin"),
        ("other", "last"),
    ]))
    .unwrap();
    assert_eq!(meta.storage_file_path(0), ["local-root", "other", "a"]);
    assert_eq!(meta.storage_file_path(1), ["local-root", "exact.bin"]);
    assert_eq!(meta.storage_file_path(2), ["local-root", "last", "c"]);
    assert_eq!(meta.files, original.files);
    assert_eq!(meta.raw_info(), original.raw_info());
    assert_eq!(meta.info_hash, original.info_hash);
    assert_eq!(meta.num_pieces(), original.num_pieces());
    assert_eq!(
        torrent_file_bytes(&meta, &[], &[]),
        torrent_file_bytes(&original, &[], &[])
    );
    meta.set_storage_path_mappings(vec![]).unwrap();
    assert_eq!(meta.storage_file_path(0), ["local-root", "old", "a"]);
}

#[test]
fn directory_mapping_moves_every_member_and_single_file_can_use_nested_destination() {
    let mut meta = multi(&[&["old", "a"], &["old", "nested", "b"]]);
    meta.set_storage_path_mappings(mappings(&[("old", "new/nested")]))
        .unwrap();
    assert_eq!(meta.storage_relative_path(0), ["new", "nested", "a"]);
    assert_eq!(
        meta.storage_relative_path(1),
        ["new", "nested", "nested", "b"]
    );
    let info = V::dict()
        .with("name", "one")
        .with("length", 1)
        .with("piece length", i64::from(PL))
        .with("pieces", pieces_for(1, PL));
    let mut meta = Metainfo::from_bytes(&wrap(info)).unwrap();
    meta.set_storage_path_mappings(mappings(&[("one", "folder/renamed")]))
        .unwrap();
    assert_eq!(meta.storage_file_path(0), ["folder", "renamed"]);
    assert_eq!(meta.files[0].path, ["one"]);
}

#[test]
fn swaps_component_boundaries_and_setter_order_are_stable() {
    let original = multi(&[&["a", "file"], &["b", "file"], &["ab", "file"]]);
    let mut first = original.clone();
    first.set_storage_root_name("local".into()).unwrap();
    first
        .set_storage_path_mappings(mappings(&[("a", "b"), ("b", "a")]))
        .unwrap();
    let mut second = original;
    second
        .set_storage_path_mappings(mappings(&[("b", "a"), ("a", "b")]))
        .unwrap();
    second.set_storage_root_name("local".into()).unwrap();
    for index in 0..3 {
        assert_eq!(
            first.storage_file_path(index),
            second.storage_file_path(index)
        );
    }
    assert_eq!(first.storage_file_path(0), ["local", "b", "file"]);
    assert_eq!(first.storage_file_path(1), ["local", "a", "file"]);
    assert_eq!(first.storage_file_path(2), ["local", "ab", "file"]);
}

#[test]
fn sources_use_parsed_sanitized_names() {
    let mut meta = multi(&[&["raw?name"]]);
    assert_eq!(meta.files[0].path, ["raw_name"]);
    meta.set_storage_path_mappings(mappings(&[("raw_name", "local")]))
        .unwrap();
    assert_eq!(meta.storage_relative_path(0), ["local"]);
    assert!(matches!(
        meta.set_storage_path_mappings(mappings(&[("raw?name", "local")])),
        Err(StoragePathMappingError::UnsafePath(_))
    ));
}

#[test]
fn invalid_mappings_preserve_previous_paths() {
    let mut meta = multi(&[&["old", "a"], &["old", "b"], &["other"]]);
    meta.set_storage_path_mappings(mappings(&[("old", "kept")]))
        .unwrap();
    let before: Vec<_> = (0..meta.files.len())
        .map(|i| meta.storage_file_path(i))
        .collect();
    for pairs in [
        vec![("missing", "new")],
        vec![("old", "a"), ("old", "b")],
        vec![("old/a", "other")],
        vec![("old/a", "other/child")],
        vec![("old/a", "old")],
        vec![("old/a", "OLD/b")],
        vec![("old/a", "New/a"), ("old/b", "new/b")],
        vec![("old/a", "café"), ("old/b", "cafe\u{301}")],
    ] {
        assert!(
            meta.set_storage_path_mappings(mappings(&pairs)).is_err(),
            "{pairs:?}"
        );
        assert_eq!(
            (0..meta.files.len())
                .map(|i| meta.storage_file_path(i))
                .collect::<Vec<_>>(),
            before
        );
    }
}

#[test]
fn rejects_unsafe_sources_and_destinations() {
    let mut meta = multi(&[&["file"]]);
    for unsafe_path in [
        "",
        "/absolute",
        "a//b",
        "a/",
        ".",
        "..",
        "a/../b",
        "a\\b",
        "C:/file",
        "con",
        "aux.txt",
        "LPT¹",
        "a:b",
        "a?",
        "trailing.",
        "trailing ",
        "a\0b",
    ] {
        for pair in [(unsafe_path, "ok"), ("file", unsafe_path)] {
            assert!(
                meta.set_storage_path_mappings(mappings(&[pair])).is_err(),
                "{pair:?}"
            );
        }
    }
    assert!(
        meta.set_storage_path_mappings(mappings(&[("file", &"x".repeat(256))]))
            .is_err()
    );
}

#[test]
fn rejects_mapping_budgets_and_expanded_depth() {
    let mut meta = multi(&[&["old", "file"]]);
    assert!(matches!(
        meta.set_storage_path_mappings(vec![
            ("old".into(), "new".into());
            MAX_STORAGE_PATH_MAPPINGS + 1
        ]),
        Err(StoragePathMappingError::Limit(_))
    ));
    assert!(matches!(
        meta.set_storage_path_mappings(vec![(
            "old".into(),
            "x".repeat(MAX_STORAGE_PATH_MAPPING_BYTES)
        )]),
        Err(StoragePathMappingError::Limit(_))
    ));
    let destination = vec!["x"; MAX_PATH_DEPTH].join("/");
    assert!(matches!(
        meta.set_storage_path_mappings(mappings(&[("old", &destination)])),
        Err(StoragePathMappingError::Limit(_))
    ));
}

#[test]
fn fails_closed_for_padding_links_and_changed_target_subtrees() {
    let link = V::dict()
        .with("attr", "l")
        .with("path", V::List(vec![V::from("links"), V::from("alias")]))
        .with("symlink path", V::List(vec![V::from("target")]));
    let info = v1_multi(
        "root",
        vec![
            v1_file(1, &["target", "file"], false),
            v1_file(1, &["unrelated"], false),
            v1_file(1, &["padding", "pad"], true),
            link,
        ],
        3,
        PL,
    );
    let mut meta = Metainfo::from_bytes(&wrap(info)).unwrap();
    for pair in [
        ("padding", "renamed"),
        ("padding/pad", "renamed"),
        ("links", "renamed"),
        ("links/alias", "renamed"),
        ("target", "renamed"),
        ("target/file", "renamed"),
        ("unrelated", "target/new"),
        ("unrelated", "padding/pad"),
    ] {
        assert!(
            meta.set_storage_path_mappings(mappings(&[pair])).is_err(),
            "{pair:?}"
        );
    }
    assert!(
        meta.set_storage_path_mappings(mappings(&[("target", "moved"), ("target/file", "split"),]))
            .is_err()
    );
    meta.set_storage_path_mappings(mappings(&[("unrelated", "renamed")]))
        .unwrap();
    assert_eq!(meta.storage_relative_path(1), ["renamed"]);
    assert_eq!(meta.files[3].symlink_target.as_ref().unwrap(), &["target"]);
}

#[test]
fn v2_mapping_preserves_tree_addressing_layers_and_geometry() {
    let (root, _) = v2_file(7, PL);
    let info = v2_info(
        "root",
        V::dict().with("old", V::dict().with("file", v2_leaf(7, &root))),
        PL,
    );
    let mut meta = Metainfo::from_bytes(&wrap(info)).unwrap();
    let original = meta.clone();
    meta.set_storage_path_mappings(mappings(&[("old", "new"), ("old/file", "elsewhere")]))
        .unwrap();
    assert_eq!(meta.storage_file_path(0), ["root", "elsewhere"]);
    assert_eq!(meta.files, original.files);
    assert_eq!(meta.info_hash, original.info_hash);
    assert_eq!(meta.raw_info(), original.raw_info());
    assert_eq!(meta.piece_layer(0), original.piece_layer(0));
    assert_eq!(
        meta.file_slices(PieceIndex(0)).collect::<Vec<_>>(),
        original.file_slices(PieceIndex(0)).collect::<Vec<_>>()
    );
}
