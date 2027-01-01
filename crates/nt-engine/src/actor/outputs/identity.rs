//! Indexed comparisons of transient and authoritative ownership observations.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::Hash;
use std::ops::Bound::{Included, Unbounded};

use nt_api::TorrentId;
use nt_storage::bound::{ClaimPath, FileIdentity};

/// Which part of a claim an indexed entry belongs to. Distinguishes the main
/// payload paths from a possible magnet root and pending-deletion roots so a
/// decision can apply the check-kind gating without scanning the whole library.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub(super) enum PathKind {
    Main,
    MagnetRoot,
    PendingRoot,
}

/// An owner and the kind of the path entry it holds.
pub(super) type OwnerEntry = (TorrentId, PathKind);

/// An [`OwnerEntry`] with the number of distinct observed variants of that owner
/// referencing the same physical key (a hardlinked pair, the logical and `.part`
/// forms, or shared-parent uncertainty entries). The physical index keeps a
/// reference count so unindexing one variant never drops another variant's
/// ownership of the same key.
type OwnerRef = (OwnerEntry, u32);

/// Index the candidate once. Suffixes are borrowed from the observations and
/// ordered by directory identity followed by their folded path components.
pub(super) struct IdentityIndex<'a, I> {
    entries: HashSet<I>,
    locations: BTreeSet<(I, &'a [String])>,
    regular_file_parents: HashSet<I>,
    unresolved_file_parents: HashSet<I>,
}

impl<I> Default for IdentityIndex<'_, I> {
    fn default() -> Self {
        Self {
            entries: HashSet::new(),
            locations: BTreeSet::new(),
            regular_file_parents: HashSet::new(),
            unresolved_file_parents: HashSet::new(),
        }
    }
}

impl<'a, I: Copy + Ord + Hash> IdentityIndex<'a, I> {
    pub(super) fn insert(
        &mut self,
        entry: Option<I>,
        locations: impl Iterator<Item = (I, &'a [String])>,
    ) {
        self.entries.extend(entry);
        self.locations.extend(locations);
    }

    pub(super) fn overlaps<'b>(
        &self,
        entry: Option<I>,
        locations: impl Iterator<Item = (I, &'b [String])>,
    ) -> bool {
        entry.is_some_and(|id| self.entries.contains(&id) || self.has_descendant(id, &[]))
            || locations.into_iter().any(|(id, suffix)| {
                // A proposed file can itself be an existing directory (possibly via
                // an alias of its name). Its leaf ID then matches a parent's ID.
                self.entries.contains(&id)
                    || (0..suffix.len()).any(|end| self.locations.contains(&(id, &suffix[..end])))
                    || self.has_descendant(id, suffix)
            })
    }

    pub(super) fn record_regular_file(&mut self, parent: I, name_is_unresolved: bool) {
        self.regular_file_parents.insert(parent);
        if name_is_unresolved {
            self.unresolved_file_parents.insert(parent);
        }
    }

    pub(super) fn may_share_regular_file(&self, parent: I, name_is_unresolved: bool) -> bool {
        self.unresolved_file_parents.contains(&parent)
            || (name_is_unresolved && self.regular_file_parents.contains(&parent))
    }

    fn has_descendant(&self, id: I, prefix: &[String]) -> bool {
        self.locations
            .range((Included((id, prefix)), Unbounded))
            .next()
            .is_some_and(|(directory, path)| *directory == id && path.starts_with(prefix))
    }
}

/// Owned, cacheable observation of one output path variant (a logical file, its
/// appended `.part` form, or a whole-root `None` claim). Converted once from
/// [`ClaimPath`] and stored in the reverse owner index; it is the persistent
/// counterpart of the transient [`IdentityIndex`].
///
/// `I` is [`FileIdentity`] in production; the index stays generic so unit tests
/// exercise the alias logic with synthetic identities without touching a disk.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(super) struct ObservedPath<I> {
    entry: Option<I>,
    locations: Vec<(I, Vec<String>)>,
    regular_file_parent: Option<I>,
    name_is_unresolved: bool,
}

impl<I> ObservedPath<I> {
    #[cfg(test)]
    pub(super) fn new(
        entry: Option<I>,
        locations: Vec<(I, Vec<String>)>,
        regular_file_parent: Option<I>,
        name_is_unresolved: bool,
    ) -> Self {
        Self {
            entry,
            locations,
            regular_file_parent,
            name_is_unresolved,
        }
    }

    pub(super) fn name_is_unresolved(&self) -> bool {
        self.name_is_unresolved
    }
}

impl<I: Copy> ObservedPath<I> {
    pub(super) fn entry(&self) -> Option<I> {
        self.entry
    }

    pub(super) fn locations(&self) -> impl Iterator<Item = (I, &[String])> {
        self.locations
            .iter()
            .map(|(id, suffix)| (*id, suffix.as_slice()))
    }

    pub(super) fn regular_file_parent(&self) -> Option<I> {
        self.regular_file_parent
    }
}

impl ObservedPath<FileIdentity> {
    /// Convert a transient filesystem observation into its owned, indexable form.
    pub(super) fn from_claim(path: &ClaimPath) -> Self {
        Self {
            entry: path.entry(),
            locations: path
                .locations()
                .map(|(id, suffix)| (id, suffix.to_vec()))
                .collect(),
            regular_file_parent: path.regular_file_parent(),
            name_is_unresolved: path.name_is_unresolved(),
        }
    }
}

/// An observed path tagged with the claim part it belongs to.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(super) struct TaggedPath<I> {
    pub(super) kind: PathKind,
    pub(super) path: ObservedPath<I>,
}

/// The physical observation of one claim's outputs, in the canonical
/// `observed_outputs` order (see `Claim::kinded_outputs`). Holds the per-variant
/// observations of every file (and its `.part` form) and whole-root outputs.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(super) struct ClaimObservation<I> {
    paths: Vec<TaggedPath<I>>,
}

impl<I> Default for ClaimObservation<I> {
    fn default() -> Self {
        Self { paths: Vec::new() }
    }
}

impl<I> ClaimObservation<I> {
    pub(super) fn new(paths: Vec<TaggedPath<I>>) -> Self {
        Self { paths }
    }

    pub(super) fn paths(&self) -> &[TaggedPath<I>] {
        &self.paths
    }

    pub(super) fn paths_mut(&mut self) -> &mut Vec<TaggedPath<I>> {
        &mut self.paths
    }

    pub(super) fn into_paths(self) -> Vec<TaggedPath<I>> {
        self.paths
    }
}

/// Authoritative in-memory reverse owner index over physical observations.
///
/// It is the persistent, owner-keyed counterpart of the transient
/// [`IdentityIndex`]: each claim's observation is indexed once and a fresh
/// candidate is checked against it by reverse lookup. Entries are tagged with
/// [`PathKind`] so decisions can apply check gating without a library scan.
pub(super) struct OwnershipIndex<I> {
    entries: HashMap<I, Vec<OwnerRef>>,
    locations: BTreeMap<(I, Vec<String>), Vec<OwnerRef>>,
    regular_file_parents: HashMap<I, Vec<OwnerRef>>,
    unresolved_file_parents: HashMap<I, Vec<OwnerRef>>,
}

impl<I> Default for OwnershipIndex<I> {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            locations: BTreeMap::new(),
            regular_file_parents: HashMap::new(),
            unresolved_file_parents: HashMap::new(),
        }
    }
}

/// Authoritative lexical path trie: normalized absolute component paths to the
/// owners that reserve an equal, ancestor, or descendant path. Lets a decision
/// reject a lexical overlap without scanning every claim's files.
#[derive(Default)]
pub(super) struct LexicalIndex {
    paths: BTreeMap<Vec<String>, Vec<OwnerEntry>>,
}

fn push_unique(owners: &mut Vec<OwnerEntry>, owner: TorrentId, kind: PathKind) {
    if !owners.contains(&(owner, kind)) {
        owners.push((owner, kind));
    }
}

fn dedup(owners: &mut Vec<OwnerEntry>) {
    owners.sort_unstable();
    owners.dedup();
}

/// Increment the reference count of `(owner, kind)` in a physical key's holder.
fn increment(refs: &mut Vec<OwnerRef>, owner: TorrentId, kind: PathKind) {
    if let Some((_, count)) = refs
        .iter_mut()
        .find(|((o, k), _)| *o == owner && *k == kind)
    {
        *count += 1;
    } else {
        refs.push(((owner, kind), 1));
    }
}

/// Decrement the reference count of `(owner, kind)`, returning whether the key is
/// now empty and should be removed.
fn decrement(refs: &mut Vec<OwnerRef>, owner: TorrentId, kind: PathKind) -> bool {
    if let Some(index) = refs
        .iter()
        .position(|((o, k), _)| *o == owner && *k == kind)
    {
        if refs[index].1 > 1 {
            refs[index].1 -= 1;
        } else {
            refs.swap_remove(index);
        }
    }
    refs.is_empty()
}

/// The distinct owners (deduplicated) referencing a physical key.
fn owners_of(refs: &[OwnerRef]) -> impl Iterator<Item = OwnerEntry> + '_ {
    refs.iter().map(|((owner, kind), _)| (*owner, *kind))
}

impl<I: Copy + Ord + Hash> OwnershipIndex<I> {
    /// Index every observed path of `observation` under `owner`.
    pub(super) fn insert(&mut self, owner: TorrentId, observation: &ClaimObservation<I>) {
        for tagged in observation.paths() {
            self.index_path(owner, tagged.kind, &tagged.path);
        }
    }

    /// Drop every entry `observation` contributed for `owner`.
    pub(super) fn remove(&mut self, owner: TorrentId, observation: &ClaimObservation<I>) {
        for tagged in observation.paths() {
            self.unindex_path(owner, tagged.kind, &tagged.path);
        }
    }

    /// Index one observed path. Used for scoped mutation updates.
    pub(super) fn index_path(&mut self, owner: TorrentId, kind: PathKind, path: &ObservedPath<I>) {
        if let Some(entry) = path.entry() {
            increment(self.entries.entry(entry).or_default(), owner, kind);
        }
        for (directory, suffix) in path.locations() {
            increment(
                self.locations
                    .entry((directory, suffix.to_vec()))
                    .or_default(),
                owner,
                kind,
            );
        }
        if let Some(parent) = path.regular_file_parent() {
            increment(
                self.regular_file_parents.entry(parent).or_default(),
                owner,
                kind,
            );
            if path.name_is_unresolved() {
                increment(
                    self.unresolved_file_parents.entry(parent).or_default(),
                    owner,
                    kind,
                );
            }
        }
    }

    /// Drop one observed path's entries.
    pub(super) fn unindex_path(
        &mut self,
        owner: TorrentId,
        kind: PathKind,
        path: &ObservedPath<I>,
    ) {
        if let Some(entry) = path.entry() {
            let empty = self
                .entries
                .get_mut(&entry)
                .is_some_and(|refs| decrement(refs, owner, kind));
            if empty {
                self.entries.remove(&entry);
            }
        }
        for (directory, suffix) in path.locations() {
            let key = (directory, suffix.to_vec());
            let empty = self
                .locations
                .get_mut(&key)
                .is_some_and(|refs| decrement(refs, owner, kind));
            if empty {
                self.locations.remove(&key);
            }
        }
        if let Some(parent) = path.regular_file_parent() {
            let empty = self
                .regular_file_parents
                .get_mut(&parent)
                .is_some_and(|refs| decrement(refs, owner, kind));
            if empty {
                self.regular_file_parents.remove(&parent);
            }
            if path.name_is_unresolved() {
                let empty = self
                    .unresolved_file_parents
                    .get_mut(&parent)
                    .is_some_and(|refs| decrement(refs, owner, kind));
                if empty {
                    self.unresolved_file_parents.remove(&parent);
                }
            }
        }
    }

    /// Owners whose stored observation overlaps `entry`/`locations`, deduplicated.
    /// This is the exact inverse of [`IdentityIndex::overlaps`], returning owners
    /// instead of a boolean.
    pub(super) fn overlapping_owners<'a>(
        &self,
        entry: Option<I>,
        locations: impl Iterator<Item = (I, &'a [String])>,
    ) -> Vec<OwnerEntry> {
        let mut owners = Vec::new();
        if let Some(id) = entry {
            if let Some(held) = self.entries.get(&id) {
                owners.extend(owners_of(held));
            }
            owners.extend(self.descendant_owners(id, &[]));
        }
        for (directory, suffix) in locations {
            if let Some(held) = self.entries.get(&directory) {
                owners.extend(owners_of(held));
            }
            for end in 0..suffix.len() {
                if let Some(held) = self.locations.get(&(directory, suffix[..end].to_vec())) {
                    owners.extend(owners_of(held));
                }
            }
            owners.extend(self.descendant_owners(directory, suffix));
        }
        dedup(&mut owners);
        owners
    }

    /// Owners that may share the same regular file under `parent`, mirroring
    /// [`IdentityIndex::may_share_regular_file`].
    pub(super) fn regular_file_owners(
        &self,
        parent: I,
        name_is_unresolved: bool,
    ) -> Vec<OwnerEntry> {
        let mut owners = Vec::new();
        if let Some(held) = self.unresolved_file_parents.get(&parent) {
            owners.extend(owners_of(held));
        }
        if name_is_unresolved && let Some(held) = self.regular_file_parents.get(&parent) {
            owners.extend(owners_of(held));
        }
        dedup(&mut owners);
        owners
    }

    fn descendant_owners(&self, directory: I, prefix: &[String]) -> Vec<OwnerEntry> {
        let mut owners = Vec::new();
        for ((held, path), held_owners) in self
            .locations
            .range((Included((directory, prefix.to_vec())), Unbounded))
        {
            if *held != directory || !path.starts_with(prefix) {
                break;
            }
            owners.extend(owners_of(held_owners));
        }
        owners
    }
}

impl LexicalIndex {
    /// Index `owner`'s normalized absolute paths under `kind`.
    pub(super) fn insert(&mut self, owner: TorrentId, kind: PathKind, paths: &[Vec<String>]) {
        for path in paths {
            push_unique(self.paths.entry(path.clone()).or_default(), owner, kind);
        }
    }

    /// Drop `owner`'s normalized absolute paths under `kind`.
    pub(super) fn remove(&mut self, owner: TorrentId, kind: PathKind, paths: &[Vec<String>]) {
        for path in paths {
            retain_owner_sorted(&mut self.paths, path, owner, kind);
        }
    }

    /// Owners whose indexed path is an equal, ancestor, or descendant of `full`.
    pub(super) fn overlapping_owners(&self, full: &[String]) -> Vec<OwnerEntry> {
        let mut owners = Vec::new();
        for len in 0..=full.len() {
            if let Some(held) = self.paths.get(&full[..len]) {
                owners.extend_from_slice(held);
            }
        }
        for (path, held) in self
            .paths
            .range::<Vec<String>, _>((Included(full.to_vec()), Unbounded))
        {
            if !path.starts_with(full) {
                break;
            }
            owners.extend_from_slice(held);
        }
        dedup(&mut owners);
        owners
    }
}

fn retain_owner_sorted<K: Ord>(
    map: &mut BTreeMap<K, Vec<OwnerEntry>>,
    key: &K,
    owner: TorrentId,
    kind: PathKind,
) {
    let empty = map.get_mut(key).is_some_and(|held| {
        held.retain(|&(other, other_kind)| other != owner || other_kind != kind);
        held.is_empty()
    });
    if empty {
        map.remove(key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matching_leaf_identity_requires_the_same_volume_across_roots() {
        let mut index = IdentityIndex::default();
        let name = ["payload".to_owned()];
        index.insert(Some((1, 47)), [((1, 11), name.as_slice())].into_iter());
        assert!(index.overlaps(Some((1, 47)), [((1, 21), name.as_slice())].into_iter()));
        assert!(!index.overlaps(Some((2, 47)), [((2, 11), name.as_slice())].into_iter()));
    }

    #[test]
    fn fat_files_without_inodes_use_names_or_uncertainty_within_their_parent() {
        let parent = (1, 21);
        let other_parent = (1, 22);
        let other_volume = (2, 21);
        let actual = ["actual name".to_owned()];
        let sibling = ["sibling".to_owned()];
        let mut index = IdentityIndex::default();
        index.insert(None, [(parent, actual.as_slice())].into_iter());
        index.record_regular_file(parent, false);

        assert!(index.overlaps(None, [(parent, actual.as_slice())].into_iter()));
        assert!(!index.overlaps(None, [(parent, sibling.as_slice())].into_iter()));
        assert!(!index.may_share_regular_file(parent, false));
        assert!(index.may_share_regular_file(parent, true));
        assert!(!index.may_share_regular_file(other_parent, true));
        assert!(!index.may_share_regular_file(other_volume, true));
        assert!(!index.overlaps(None, [(other_volume, actual.as_slice())].into_iter()));

        let mut unresolved = IdentityIndex::default();
        unresolved.record_regular_file(parent, true);
        assert!(unresolved.may_share_regular_file(parent, false));
        assert!(unresolved.may_share_regular_file(parent, true));
        assert!(!unresolved.may_share_regular_file(other_parent, false));
        assert!(!unresolved.may_share_regular_file(other_volume, false));
    }

    #[test]
    fn common_directory_identity_compares_unresolved_suffixes() {
        let child = ["missing".to_owned(), "child".to_owned()];
        let sibling = ["missing".to_owned(), "sibling".to_owned()];
        let long = [
            "long directory".to_owned(),
            child[0].clone(),
            child[1].clone(),
        ];
        let short = ["alias~1".to_owned(), child[0].clone(), child[1].clone()];
        let mut index = IdentityIndex::default();
        index.insert(
            None::<u32>,
            [(1, long.as_slice()), (2, child.as_slice())].into_iter(),
        );
        assert!(index.overlaps(
            None,
            [(1, short.as_slice()), (2, child.as_slice())].into_iter()
        ));
        assert!(!index.overlaps(None, [(2, sibling.as_slice())].into_iter()));
        assert!(!index.overlaps(None, [(3, child.as_slice())].into_iter()));
        assert!(index.overlaps(None, [(2, &child[..1])].into_iter()));
        assert!(index.overlaps(None, [(2, &[][..])].into_iter()));
        assert!(index.overlaps(Some(2), std::iter::empty()));

        let mut whole = IdentityIndex::default();
        whole.insert(None::<u32>, [(2, &[][..])].into_iter());
        assert!(whole.overlaps(None, [(2, child.as_slice())].into_iter()));
        assert!(!whole.overlaps(None, [(3, child.as_slice())].into_iter()));
    }
}

#[cfg(test)]
mod ownership_tests {
    use super::*;

    type Id = (u64, u64);

    fn suffix(parts: &[&str]) -> Vec<String> {
        parts.iter().map(|part| part.to_string()).collect()
    }

    fn observed(
        entry: Option<Id>,
        locations: Vec<(Id, Vec<String>)>,
        parent: Option<Id>,
        unresolved: bool,
    ) -> ObservedPath<Id> {
        ObservedPath::new(entry, locations, parent, unresolved)
    }

    fn tagged(kind: PathKind, path: ObservedPath<Id>) -> TaggedPath<Id> {
        TaggedPath { kind, path }
    }

    fn observation(paths: Vec<TaggedPath<Id>>) -> ClaimObservation<Id> {
        ClaimObservation::new(paths)
    }

    fn query<'a>(
        locations: &'a [(Id, Vec<String>)],
    ) -> impl Iterator<Item = (Id, &'a [String])> + 'a {
        locations
            .iter()
            .map(|(id, suffix)| (*id, suffix.as_slice()))
    }

    #[test]
    fn leaf_identity_requires_the_same_volume_and_index() {
        let mut index = OwnershipIndex::default();
        index.insert(
            TorrentId(1),
            &observation(vec![tagged(
                PathKind::Main,
                observed(Some((1, 47)), Vec::new(), None, false),
            )]),
        );
        index.insert(
            TorrentId(2),
            &observation(vec![tagged(
                PathKind::Main,
                observed(Some((2, 47)), Vec::new(), None, false),
            )]),
        );
        let no_locations = || std::iter::empty::<(Id, &[String])>();
        assert_eq!(
            index.overlapping_owners(Some((1, 47)), no_locations()),
            vec![(TorrentId(1), PathKind::Main)]
        );
        assert_eq!(
            index.overlapping_owners(Some((2, 47)), no_locations()),
            vec![(TorrentId(2), PathKind::Main)]
        );
        assert!(
            index
                .overlapping_owners(Some((1, 48)), no_locations())
                .is_empty()
        );
    }

    #[test]
    fn whole_root_reservation_blocks_every_path_beneath_it() {
        let root = (1, 11);
        let mut index = OwnershipIndex::default();
        index.insert(
            TorrentId(1),
            &observation(vec![tagged(
                PathKind::Main,
                observed(None, vec![(root, Vec::new())], None, false),
            )]),
        );
        let child = vec![(root, suffix(&["folder", "payload"]))];
        assert_eq!(
            index.overlapping_owners(None, query(&child)),
            vec![(TorrentId(1), PathKind::Main)]
        );
        let other = vec![((2, 11), suffix(&["folder", "payload"]))];
        assert!(index.overlapping_owners(None, query(&other)).is_empty());
    }

    #[test]
    fn descendant_and_ancestor_locations_overlap() {
        let root = (1, 11);
        let mut index = OwnershipIndex::default();
        index.insert(
            TorrentId(1),
            &observation(vec![tagged(
                PathKind::Main,
                observed(
                    Some((1, 47)),
                    vec![(root, suffix(&["folder", "payload"]))],
                    Some(root),
                    false,
                ),
            )]),
        );
        let sibling = vec![(root, suffix(&["folder", "sibling"]))];
        assert!(index.overlapping_owners(None, query(&sibling)).is_empty());
        let ancestor = vec![(root, suffix(&["folder"]))];
        assert_eq!(
            index.overlapping_owners(None, query(&ancestor)),
            vec![(TorrentId(1), PathKind::Main)]
        );
        let descendant = vec![(root, suffix(&["folder", "payload", "child"]))];
        assert_eq!(
            index.overlapping_owners(None, query(&descendant)),
            vec![(TorrentId(1), PathKind::Main)]
        );
        let no_locations = || std::iter::empty::<(Id, &[String])>();
        assert_eq!(
            index.overlapping_owners(Some((1, 47)), no_locations()),
            vec![(TorrentId(1), PathKind::Main)]
        );
    }

    #[test]
    fn regular_file_sharing_mirrors_uncertainty_rules() {
        let parent = (1, 21);
        let other_parent = (1, 22);
        let actual = vec![(parent, suffix(&["actual name"]))];
        let mut index = OwnershipIndex::default();
        index.insert(
            TorrentId(1),
            &observation(vec![tagged(
                PathKind::Main,
                observed(
                    None,
                    vec![(parent, suffix(&["actual name"]))],
                    Some(parent),
                    false,
                ),
            )]),
        );
        assert_eq!(
            index.overlapping_owners(None, query(&actual)),
            vec![(TorrentId(1), PathKind::Main)]
        );
        let sibling = vec![(parent, suffix(&["sibling"]))];
        assert!(index.overlapping_owners(None, query(&sibling)).is_empty());
        assert!(index.regular_file_owners(parent, false).is_empty());
        assert_eq!(
            index.regular_file_owners(parent, true),
            vec![(TorrentId(1), PathKind::Main)]
        );
        assert!(index.regular_file_owners(other_parent, true).is_empty());
    }

    #[test]
    fn remove_drops_only_the_removed_owner() {
        let mut index = OwnershipIndex::default();
        let shared = observation(vec![tagged(
            PathKind::Main,
            observed(Some((1, 47)), Vec::new(), None, false),
        )]);
        index.insert(TorrentId(1), &shared);
        index.insert(TorrentId(2), &shared);
        let no_locations = || std::iter::empty::<(Id, &[String])>();
        let mut expected = index.overlapping_owners(Some((1, 47)), no_locations());
        expected.sort_unstable();
        assert_eq!(
            expected,
            vec![
                (TorrentId(1), PathKind::Main),
                (TorrentId(2), PathKind::Main)
            ]
        );
        index.remove(TorrentId(1), &shared);
        assert_eq!(
            index.overlapping_owners(Some((1, 47)), no_locations()),
            vec![(TorrentId(2), PathKind::Main)]
        );
    }

    #[test]
    fn lexical_index_finds_ancestors_equals_and_descendants() {
        let mut index = LexicalIndex::default();
        let base = vec!["downloads".to_owned(), "torrent".to_owned()];
        let file = vec![
            "downloads".to_owned(),
            "torrent".to_owned(),
            "payload".to_owned(),
        ];
        index.insert(TorrentId(1), PathKind::Main, std::slice::from_ref(&file));
        assert_eq!(
            index.overlapping_owners(&file),
            vec![(TorrentId(1), PathKind::Main)]
        );
        // ancestor
        assert_eq!(
            index.overlapping_owners(&base),
            vec![(TorrentId(1), PathKind::Main)]
        );
        // descendant
        let descendant = vec![
            "downloads".to_owned(),
            "torrent".to_owned(),
            "payload".to_owned(),
            "child".to_owned(),
        ];
        assert_eq!(
            index.overlapping_owners(&descendant),
            vec![(TorrentId(1), PathKind::Main)]
        );
        // unrelated
        let unrelated = vec!["downloads".to_owned(), "other".to_owned()];
        assert!(index.overlapping_owners(&unrelated).is_empty());
    }

    #[test]
    fn unindexing_one_variant_keeps_a_shared_identity() {
        let mut index = OwnershipIndex::default();
        let shared = (1u64, 47u64);
        // Two variants of the same owner reference the same physical identity
        // (e.g. a hardlinked pair, or the logical and `.part` forms).
        let a = observed(Some(shared), Vec::new(), None, false);
        let b = observed(Some(shared), Vec::new(), None, false);
        index.insert(
            TorrentId(1),
            &observation(vec![
                tagged(PathKind::Main, a.clone()),
                tagged(PathKind::Main, b.clone()),
            ]),
        );
        let no_locations = || std::iter::empty::<(Id, &[String])>();
        assert_eq!(
            index.overlapping_owners(Some(shared), no_locations()),
            vec![(TorrentId(1), PathKind::Main)]
        );
        // Unindexing one variant keeps the shared identity owned.
        index.unindex_path(TorrentId(1), PathKind::Main, &a);
        assert_eq!(
            index.overlapping_owners(Some(shared), no_locations()),
            vec![(TorrentId(1), PathKind::Main)]
        );
        // Unindexing the last variant drops it.
        index.unindex_path(TorrentId(1), PathKind::Main, &b);
        assert!(
            index
                .overlapping_owners(Some(shared), no_locations())
                .is_empty()
        );
    }
}
