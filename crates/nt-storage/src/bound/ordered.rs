use super::{FileIdentity, OutputPathKey};

/// A directory identity and the canonical caseless NFC path components relative
/// to that directory. Ordered lexicographically, first by identity, then by
/// component sequence.
pub type OrderedPathKey<'a> = (FileIdentity, &'a [String]);

impl OutputPathKey {
    /// Returns the bound save root and its relative path components without allocation.
    ///
    /// # Indexed conflict lookup
    ///
    /// Keep two path indexes, one for this projection and one for
    /// [`Self::ordered_anchor`]. For example, each index can be a
    /// `BTreeMap<FileIdentity, BTreeMap<Vec<String>, Owner>>`. Copy the component
    /// slices when inserting into an owned index. For each query projection
    /// `(directory, components)`, look up the inner map for `directory` and:
    ///
    /// 1. Look up each proper prefix with `paths.get(&components[..len])` for
    ///    `len` in `1..components.len()`. These are the reserved ancestors.
    /// 2. Seek at the inclusive lower bound with
    ///    `paths.range::<[String], _>((Included(components), Unbounded))`. Take
    ///    entries while the indexed component slice starts with `components`.
    ///    This contiguous range includes equality and all reserved descendants.
    ///    For a yes/no check, inspecting its first entry suffices.
    ///
    /// A lexicographic predecessor can be a sibling of the query and mask a
    /// reserved ancestor. Keep root and anchor projections in separate indexes:
    /// comparing a root projection to an anchor projection can report spurious
    /// conflicts. Store all owners per entry if the index can hold duplicate keys.
    ///
    /// Also keep a separate ordered index by [`FileIdentity`]. If
    /// [`Self::file_identity`] returns `Some(id)`, check this index for `id`
    /// across all roots and anchors. The union of the two path lookups and the
    /// identity lookup is exactly [`Self::conflicts_with`].
    ///
    /// A missing payload can acquire an identity when storage creates it. Keep
    /// identity publication and the reservation checks coordinated so every
    /// published identity participates in lookup. If updates can lag, include a
    /// live identity check for reservations whose identities are pending in the
    /// index. An insertion-time identity snapshot alone misses aliases to files
    /// created after reservation.
    #[must_use]
    pub fn ordered(&self) -> OrderedPathKey<'_> {
        (self.location.root, &self.location.components)
    }

    /// Returns the deepest existing parent at preparation time and the remaining
    /// path components without allocation. This catches outputs reached from
    /// different save roots or through different spellings of the same parent.
    /// See [`Self::ordered`] for the conflict lookup recipe.
    #[must_use]
    pub fn ordered_anchor(&self) -> OrderedPathKey<'_> {
        (self.location.anchor, self.location.tail())
    }
}

#[cfg(test)]
#[path = "ordered_tests.rs"]
mod tests;
