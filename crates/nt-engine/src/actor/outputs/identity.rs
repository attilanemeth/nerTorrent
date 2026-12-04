//! Indexed comparisons of transient filesystem observations.

use std::collections::{BTreeSet, HashSet};
use std::hash::Hash;
use std::ops::Bound::{Included, Unbounded};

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
