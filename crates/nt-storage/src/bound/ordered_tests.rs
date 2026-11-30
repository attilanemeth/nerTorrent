#![allow(clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::ops::Bound::{Included, Unbounded};
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use nt_core::PieceIndex;
use nt_metainfo::path::component_key;
use proptest::prelude::*;

use super::OrderedPathKey;
use crate::bound::{
    BoundFilePool, BoundFileStorage, FileIdentity, OutputLocation, OutputPathKey, SaveDirectory,
};
use crate::{LayoutFile, Storage, StorageLayout};

type PathIndex<'a> = BTreeMap<FileIdentity, BTreeMap<&'a [String], Vec<usize>>>;

#[derive(Default)]
struct Index<'a> {
    roots: PathIndex<'a>,
    anchors: PathIndex<'a>,
    identities: BTreeMap<FileIdentity, Vec<usize>>,
}

impl<'a> Index<'a> {
    fn new(keys: &'a [OutputPathKey]) -> Self {
        let mut index = Self::default();
        for (position, key) in keys.iter().enumerate() {
            for (path_index, (directory, components)) in [
                (&mut index.roots, key.ordered()),
                (&mut index.anchors, key.ordered_anchor()),
            ] {
                path_index
                    .entry(directory)
                    .or_default()
                    .entry(components)
                    .or_default()
                    .push(position);
            }
            index.add_identity(position, key);
        }
        index
    }

    fn add_identity(&mut self, position: usize, key: &OutputPathKey) {
        if let Some(identity) = key.file_identity() {
            self.identities.entry(identity).or_default().push(position);
        }
    }

    fn matching(&self, query: &OutputPathKey) -> BTreeSet<usize> {
        let mut matches = BTreeSet::new();
        match_paths(&self.roots, query.ordered(), &mut matches);
        match_paths(&self.anchors, query.ordered_anchor(), &mut matches);
        if let Some(identity) = query.file_identity()
            && let Some(aliases) = self.identities.get(&identity)
        {
            matches.extend(aliases);
        }
        matches
    }
}

fn match_paths(index: &PathIndex<'_>, key: OrderedPathKey<'_>, matches: &mut BTreeSet<usize>) {
    let (directory, components) = key;
    let Some(paths) = index.get(&directory) else {
        return;
    };
    for len in 1..components.len() {
        if let Some(owners) = paths.get(&components[..len]) {
            matches.extend(owners);
        }
    }
    for (_, owners) in paths
        .range::<[String], _>((Included(components), Unbounded))
        .take_while(|(path, _)| path.starts_with(components))
    {
        matches.extend(owners);
    }
}

fn layout(path: impl Into<PathBuf>) -> StorageLayout {
    StorageLayout::new(
        vec![LayoutFile {
            path: path.into(),
            length: 4,
            pad: false,
        }],
        4,
    )
    .unwrap()
}

fn key(root: &SaveDirectory, path: &str) -> OutputPathKey {
    layout(path)
        .output_path_keys_in(root)
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone()
}

#[test]
fn root_projection_uses_folded_nfc_components_and_component_prefixes() {
    let temp = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(temp.path().join("first")).unwrap();
    let other_root = SaveDirectory::open(temp.path().join("second")).unwrap();
    let parent = key(&root, "CafÉ");
    let equal = key(&root, "CAFE\u{301}");
    let child = key(&root, "café/child");
    let sibling = key(&root, "café2");
    let elsewhere = key(&other_root, "café");

    assert_eq!(parent.ordered().1, ["café"]);
    assert_eq!(parent.ordered(), equal.ordered());
    assert!(parent.ordered() < child.ordered());
    assert!(child.ordered() < sibling.ordered());
    assert_ne!(parent.ordered().0, elsewhere.ordered().0);

    let held = [parent, child, sibling, elsewhere];
    let index = Index::new(&held);
    assert_eq!(index.matching(&equal), BTreeSet::from([0, 1]));
    assert_eq!(index.matching(&held[1]), BTreeSet::from([0, 1]));
    assert_eq!(index.matching(&held[2]), BTreeSet::from([2]));
    assert_eq!(index.matching(&held[3]), BTreeSet::from([3]));
}

#[test]
fn same_deepest_parent_can_alias_across_roots() {
    let temp = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    let subdirectory = SaveDirectory::open(temp.path().join("nested")).unwrap();
    let held = [key(&root, "nested/payload")];
    let query = key(&subdirectory, "payload/missing-child");
    assert_ne!(held[0].ordered().0, query.ordered().0);
    assert_eq!(held[0].ordered_anchor().0, query.ordered_anchor().0);
    assert_eq!(held[0].ordered_anchor().1, ["payload"]);
    assert_eq!(query.ordered_anchor().1, ["payload", "missing-child"]);
    assert_eq!(Index::new(&held).matching(&query), BTreeSet::from([0]));
    assert_eq!(Index::new(&[query]).matching(&held[0]), BTreeSet::from([0]));
}

#[test]
fn same_root_path_still_matches_after_a_parent_is_created() {
    let temp = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    let held = [key(&root, "nested/payload")];
    fs::create_dir(temp.path().join("nested")).unwrap();
    let query = key(&root, "nested/payload");

    assert_eq!(held[0].ordered(), query.ordered());
    assert_ne!(held[0].ordered_anchor().0, query.ordered_anchor().0);
    assert_eq!(Index::new(&held).matching(&query), BTreeSet::from([0]));
}

#[test]
fn an_earlier_sibling_can_hide_a_reserved_ancestor() {
    let temp = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    let held = [key(&root, "parent"), key(&root, "parent/a")];
    let query = key(&root, "parent/b");
    assert!(held[0].ordered() < held[1].ordered());
    assert!(held[1].ordered() < query.ordered());
    assert_eq!(Index::new(&held).matching(&query), BTreeSet::from([0]));
}

#[test]
fn lazy_identity_finds_hard_link_under_another_root_after_publication() {
    let temp = tempfile::tempdir().unwrap();
    let first = temp.path().join("first");
    let second = temp.path().join("second");
    let root = SaveDirectory::open(&first).unwrap();
    let alias_root = SaveDirectory::open(&second).unwrap();
    let prepared = layout("payload").output_path_keys_in(&root).unwrap();
    let held = [prepared.keys().next().unwrap().clone()];
    let mut index = Index::new(&held);
    assert_eq!(held[0].file_identity(), None);

    let storage = BoundFileStorage::new(prepared, Arc::new(BoundFilePool::default()));
    storage
        .write(PieceIndex(0), 0, &[Bytes::from_static(b"data")])
        .unwrap();
    storage.flush().unwrap();
    fs::hard_link(first.join("payload"), second.join("alias")).unwrap();
    let alias = key(&alias_root, "alias");

    assert_ne!(held[0].ordered().0, alias.ordered().0);
    assert_ne!(held[0].ordered_anchor().0, alias.ordered_anchor().0);
    assert!(held[0].conflicts_with(&alias));
    assert!(index.matching(&alias).is_empty());
    index.add_identity(0, &held[0]);
    assert_eq!(index.matching(&alias), BTreeSet::from([0]));
    assert_eq!(Index::new(&[alias]).matching(&held[0]), BTreeSet::from([0]));
}

fn identity() -> impl Strategy<Value = FileIdentity> {
    (0..2u64, 0..4u64).prop_map(|(volume, index)| FileIdentity { volume, index })
}

fn random_key() -> impl Strategy<Value = OutputPathKey> {
    let component = prop_oneof![
        prop::sample::select(vec![
            "a",
            "A",
            "ab",
            "é",
            "E\u{301}",
            "\u{10ffff}",
            "\u{10ffff}a"
        ])
        .prop_map(str::to_owned),
        "[a-z]{1,8}",
    ];
    (
        identity(),
        identity(),
        prop::collection::vec(component, 1..6),
        any::<usize>(),
        prop::option::of(identity()),
    )
        .prop_map(|(root, anchor, components, depth, identity)| {
            let depth = depth % components.len();
            OutputPathKey {
                location: OutputLocation {
                    root,
                    anchor: if depth == 0 { root } else { anchor },
                    depth,
                    components: components.iter().map(|name| component_key(name)).collect(),
                },
                identity: Arc::new(crate::bound::IdentityCell::new(identity)),
            }
        })
}

proptest! {
    #[test]
    fn indexed_ranges_and_identities_return_exactly_the_pairwise_matches(
        first in prop::collection::vec(random_key(), 0..24),
        second in prop::collection::vec(random_key(), 0..24),
    ) {
        for (held, queries) in [(&first, &second), (&second, &first)] {
            let index = Index::new(held);
            for query in queries {
                let expected = held.iter().enumerate()
                    .filter_map(|(i, key)| key.conflicts_with(query).then_some(i))
                    .collect::<BTreeSet<_>>();
                prop_assert_eq!(index.matching(query), expected);
            }
        }
    }
}
