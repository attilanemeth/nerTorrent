//! Session-wide reservation of output paths (audit M5): two torrents must never write the
//! same file, nor a file where the other needs a directory.
//!
//! The table is session state behind a short `std` mutex in `Shared` (never held across an
//! `.await`). Keys come from [`nt_storage::StorageLayout::output_path_keys`], which resolves
//! the save root and folds names the way the filesystem aliases them.
//!
//! Two keys conflict exactly when `OutputPathKey::conflicts_with` says so. The table answers
//! that with ordered indexes instead of comparing pairwise (the recipe documented on
//! `OutputPathKey::ordered`): one path index per projection (root and anchor), where
//! ancestors are point lookups of the proper prefixes and equal-or-descendant keys are the
//! contiguous range that starts at the key; plus an index by file identity for aliases.
//! A reservation costs O(new keys x log held).
//!
//! File identities are published lazily (a payload created after reservation gets its
//! identity on first write). Held keys whose identity was unknown at insertion stay in a
//! `pending` list that every `reserve` refreshes into the identity index first, so a
//! published identity always takes part in the lookup.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::Bound::{Included, Unbounded};
use std::path::Path;

use nt_core::Id20;
use nt_storage::bound::{
    FileIdentity, ObservedMutationScope, OutputMutationEvent, OutputMutationOutcome,
    OutputMutationPhase, OutputPathKey,
};

/// Path index: directory identity -> component path -> owners holding that exact path.
type PathIndex = BTreeMap<FileIdentity, BTreeMap<Vec<String>, Vec<Id20>>>;
/// Root identity and folded root-relative components identifying one output path.
type PathIdentity = (FileIdentity, Vec<String>);

/// The owner id under which a torrent's move target is reserved while its current files are
/// still reserved too: every byte of the info hash inverted (a real info hash colliding with
/// it is as unlikely as any other collision).
pub(crate) fn shadow_owner(owner: Id20) -> Id20 {
    let mut bytes = owner.0;
    for b in &mut bytes {
        *b = !*b;
    }
    Id20(bytes)
}

#[derive(Default)]
struct MutationMarkers {
    dirty: bool,
    topology_dirty: bool,
    frozen: bool,
    mutating: usize,
}

struct ActiveMutation {
    source: Id20,
    owners: HashSet<Id20>,
    scopes: Vec<ObservedMutationScope>,
    /// Read-only storages cannot issue real payload mutations, so their active
    /// guards represent logical invalidation and may share with read-only candidates.
    read_only: bool,
}

#[derive(Default)]
pub(crate) struct OutputTable {
    readers: HashSet<Id20>,
    /// The reservation keys themselves: clones share the lazily published identities.
    held: HashMap<Id20, Vec<OutputPathKey>>,
    root: PathIndex,
    anchor: PathIndex,
    identities: BTreeSet<(FileIdentity, Id20)>,
    /// Legacy untracked owners whose lazy identities need a per-owner rebuild.
    pending: HashSet<Id20>,
    /// Owners whose tracker publishes identity changes synchronously.
    tracked: HashSet<Id20>,
    /// Conservative per-owner freshness and active-mutation state.
    markers: HashMap<Id20, MutationMarkers>,
    /// Begin observations and affected owners, keyed by globally unique ID.
    active_mutations: HashMap<u64, ActiveMutation>,
    /// Every held or observed path and its current identity. `None` retains a
    /// pending path for a later scoped event without a global refresh.
    path_identities: HashMap<Id20, BTreeMap<PathIdentity, Option<FileIdentity>>>,
    /// Number of paths contributing each identity for one owner. The global
    /// `(identity, owner)` pair is removed only when this count reaches zero.
    identity_counts: HashMap<Id20, BTreeMap<FileIdentity, usize>>,
}

/// Some owner holding a path that is equal to, an ancestor of, or a descendant of `at`.
fn path_conflict(
    index: &PathIndex,
    (dir, comps): (FileIdentity, &[String]),
    conflicts: impl Fn(&Id20) -> bool,
) -> Option<Id20> {
    let paths = index.get(&dir)?;
    for len in 0..comps.len() {
        if let Some(o) = paths.get(&comps[..len])
            && let Some(owner) = o.iter().find(|owner| conflicts(owner))
        {
            return Some(*owner);
        }
    }
    paths
        .range::<[String], _>((Included(comps), Unbounded))
        .take_while(|(path, _)| path.starts_with(comps))
        .find_map(|(_, owners)| owners.iter().find(|owner| conflicts(owner)).copied())
}

/// Every owner holding a path that overlaps `at`, including conservative
/// ancestors and descendants. Unlike `path_conflict`, this does not stop at the
/// first match because a mutation can affect several owners.
fn path_owners(index: &PathIndex, (dir, comps): (FileIdentity, &[String])) -> HashSet<Id20> {
    let mut result = HashSet::new();
    let Some(paths) = index.get(&dir) else {
        return result;
    };
    for len in 0..comps.len() {
        if let Some(owners) = paths.get(&comps[..len]) {
            result.extend(owners.iter().copied());
        }
    }
    for (_, owners) in paths
        .range::<[String], _>((Included(comps), Unbounded))
        .take_while(|(path, _)| path.starts_with(comps))
    {
        result.extend(owners.iter().copied());
    }
    result
}

fn index_path(index: &mut PathIndex, (dir, comps): (FileIdentity, &[String]), owner: Id20) {
    let owners = index
        .entry(dir)
        .or_default()
        .entry(comps.to_vec())
        .or_default();
    if !owners.contains(&owner) {
        owners.push(owner);
    }
}

fn unindex_path(index: &mut PathIndex, (dir, comps): (FileIdentity, &[String]), owner: &Id20) {
    let Some(paths) = index.get_mut(&dir) else {
        return;
    };
    if let Some(owners) = paths.get_mut(comps) {
        owners.retain(|o| o != owner);
        if owners.is_empty() {
            paths.remove(comps);
        }
    }
    if paths.is_empty() {
        index.remove(&dir);
    }
}

/// Whether verified directory chains or FAT naming evidence changed. Leaf
/// identity and presence changes are intentionally excluded: those can be
/// refreshed exactly without rebuilding path anchors.
fn topology_changed(before: &[ObservedMutationScope], after: &[ObservedMutationScope]) -> bool {
    if before.len() != after.len() {
        return true;
    }
    before.iter().zip(after).any(|(before, after)| {
        if before.scope != after.scope {
            return true;
        }
        match (&before.observation, &after.observation) {
            (Some(before), Some(after)) => {
                let unclassified_creation = before.entry().is_none()
                    && after.entry().is_some()
                    && after.regular_file_parent().is_none();
                let unclassified_removal = before.entry().is_some()
                    && before.regular_file_parent().is_none()
                    && after.entry().is_none();
                let regular_parent_changed = before.entry().is_some()
                    && after.entry().is_some()
                    && before.regular_file_parent() != after.regular_file_parent();
                unclassified_creation
                    || unclassified_removal
                    || regular_parent_changed
                    || before.name_is_unresolved() != after.name_is_unresolved()
                    || before.locations().ne(after.locations())
            }
            _ => true,
        }
    })
}

impl OutputTable {
    pub(crate) fn contains(&self, owner: &Id20) -> bool {
        self.held.contains_key(owner)
    }
    /// Marks an owner whose tracker publishes identity changes synchronously.
    pub(crate) fn track_owner(&mut self, owner: Id20) {
        self.tracked.insert(owner);
    }

    /// Rebuilds only legacy untracked owners with pending identities. Tracked
    /// owners never enter this path because their events update exact paths.
    fn refresh_pending(&mut self) {
        let owners: Vec<_> = self.pending.iter().copied().collect();
        for owner in owners {
            if self.tracked.contains(&owner) {
                self.pending.remove(&owner);
            } else {
                self.refresh_identities(owner);
            }
        }
    }

    /// Legacy fallback for callers without a mutation tracker. The rebuild is
    /// proportional to this owner's keys, never to the library's identity set.
    fn refresh_identities(&mut self, owner: Id20) {
        self.clear_path_identities(owner);
        self.pending.remove(&owner);
        let keys = self.held.get(&owner).cloned().unwrap_or_default();
        let mut has_pending = false;
        for key in keys {
            let identity = key.file_identity();
            has_pending |= identity.is_none();
            let (root, components) = key.ordered();
            self.set_path_identity(owner, (root, components.to_vec()), identity);
        }
        if has_pending && !self.tracked.contains(&owner) {
            self.pending.insert(owner);
        }
    }

    /// Removes only this owner's path contributions and global identity pairs.
    fn clear_path_identities(&mut self, owner: Id20) {
        self.path_identities.remove(&owner);
        if let Some(counts) = self.identity_counts.remove(&owner) {
            for identity in counts.into_keys() {
                self.identities.remove(&(identity, owner));
            }
        }
    }

    /// Updates one path and its identity reference count without scanning any
    /// other owner's keys or the library-wide identity set.
    fn set_path_identity(
        &mut self,
        owner: Id20,
        path: PathIdentity,
        identity: Option<FileIdentity>,
    ) {
        let previous = self
            .path_identities
            .get(&owner)
            .and_then(|paths| paths.get(&path))
            .copied()
            .flatten();
        let contains = self
            .path_identities
            .get(&owner)
            .is_some_and(|paths| paths.contains_key(&path));
        if contains && previous == identity {
            return;
        }
        if let Some(previous) = previous {
            self.remove_identity_reference(owner, previous);
        }
        self.path_identities
            .entry(owner)
            .or_default()
            .insert(path, identity);
        if let Some(identity) = identity {
            self.add_identity_reference(owner, identity);
        }
    }

    fn add_identity_reference(&mut self, owner: Id20, identity: FileIdentity) {
        let count = self
            .identity_counts
            .entry(owner)
            .or_default()
            .entry(identity)
            .or_default();
        *count += 1;
        if *count == 1 {
            self.identities.insert((identity, owner));
        }
    }

    fn remove_identity_reference(&mut self, owner: Id20, identity: FileIdentity) {
        let mut remove_pair = false;
        if let Some(counts) = self.identity_counts.get_mut(&owner) {
            if let Some(count) = counts.get_mut(&identity) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    counts.remove(&identity);
                    remove_pair = true;
                }
            }
            if counts.is_empty() {
                self.identity_counts.remove(&owner);
            }
        }
        if remove_pair {
            self.identities.remove(&(identity, owner));
        }
    }

    fn is_uncertain(&self, owner: &Id20) -> bool {
        self.markers.get(owner).is_some_and(|markers| {
            markers.dirty || markers.topology_dirty || markers.frozen || markers.mutating != 0
        })
    }

    fn conflicts(&self, owner: &Id20, read_only: bool) -> bool {
        if read_only && self.readers.contains(owner) {
            // Read-only sharing remains valid while the existing owner awaits
            // fresh observation after a logical reservation invalidation.
            return false;
        }
        self.is_uncertain(owner) || !read_only || !self.readers.contains(owner)
    }

    fn clear_markers_if_idle(&mut self, owner: Id20) {
        if self
            .markers
            .get(&owner)
            .is_some_and(|markers| markers.mutating == 0)
        {
            self.markers.remove(&owner);
        }
    }

    fn identity_conflict_matching(
        &self,
        id: FileIdentity,
        conflicts: impl Fn(&Id20) -> bool,
    ) -> Option<Id20> {
        let lo = (id, Id20([0; 20]));
        let hi = (id, Id20([0xff; 20]));
        self.identities
            .range(lo..=hi)
            .find(|(_, owner)| conflicts(owner))
            .map(|&(_, owner)| owner)
    }

    fn identity_conflict(&self, id: FileIdentity, read_only: bool) -> Option<Id20> {
        self.identity_conflict_matching(id, |owner| self.conflicts(owner, read_only))
    }

    /// Whether a logical candidate already conflicts with a different owner's held key.
    /// Same-owner reservations and move shadows can be excluded by the caller.
    pub(crate) fn has_held_conflict(&self, excluded: &[Id20], key: &OutputPathKey) -> bool {
        let other = |owner: &Id20| !excluded.contains(owner);
        let identity = key.file_identity();
        path_conflict(&self.root, key.ordered(), other)
            .or_else(|| path_conflict(&self.anchor, key.ordered_anchor(), other))
            .or_else(|| identity.and_then(|id| self.identity_conflict_matching(id, other)))
            .is_some()
    }

    /// Reserves `keys` for `owner`, or returns a torrent that holds a conflicting key.
    /// All-or-nothing; reserving again for the same owner is a no-op.
    pub(crate) fn reserve(&mut self, owner: Id20, keys: &[OutputPathKey]) -> Result<(), Id20> {
        self.reserve_with_access(owner, keys, false)
    }

    pub(crate) fn reserve_with_access(
        &mut self,
        owner: Id20,
        keys: &[OutputPathKey],
        read_only: bool,
    ) -> Result<(), Id20> {
        if self.held.contains_key(&owner) {
            return Ok(());
        }
        self.refresh_pending();
        let key_identities: Vec<_> = keys.iter().map(OutputPathKey::file_identity).collect();
        if let Some(other) = self.active_conflict(owner, keys, &key_identities, read_only) {
            return Err(other);
        }
        let conflicts = |owner: &Id20| self.conflicts(owner, read_only);
        for (key, identity) in keys.iter().zip(&key_identities) {
            if let Some(other) = path_conflict(&self.root, key.ordered(), conflicts)
                .or_else(|| path_conflict(&self.anchor, key.ordered_anchor(), conflicts))
                .or_else(|| (*identity).and_then(|id| self.identity_conflict(id, read_only)))
            {
                return Err(other);
            }
        }
        let mut has_pending = false;
        for (key, identity) in keys.iter().zip(&key_identities) {
            index_path(&mut self.root, key.ordered(), owner);
            index_path(&mut self.anchor, key.ordered_anchor(), owner);
            let (root, components) = key.ordered();
            self.set_path_identity(owner, (root, components.to_vec()), *identity);
            has_pending |= identity.is_none();
        }
        if has_pending && !self.tracked.contains(&owner) {
            self.pending.insert(owner);
        } else {
            self.pending.remove(&owner);
        }
        self.held.insert(owner, keys.to_vec());
        if read_only {
            self.readers.insert(owner);
        }
        Ok(())
    }

    fn affected_owners(&self, source: Id20, scopes: &[ObservedMutationScope]) -> HashSet<Id20> {
        let mut owners = HashSet::new();
        if self.held.contains_key(&source) {
            owners.insert(source);
        }
        for observed in scopes {
            let scope = &observed.scope;
            let Some(observation) = observed.observation.as_ref() else {
                if let Some(root) = scope.root.identity {
                    let relative = scope.relative.as_deref().unwrap_or(Path::new(""));
                    let key = nt_storage::OutputPathKey::from_path(relative);
                    owners.extend(path_owners(&self.root, (root, key.components())));
                    owners.extend(path_owners(&self.anchor, (root, key.components())));
                }
                continue;
            };
            if let Some(root) = scope.root.identity {
                let relative = scope.relative.as_deref().unwrap_or(Path::new(""));
                let key = nt_storage::OutputPathKey::from_path(relative);
                owners.extend(path_owners(&self.root, (root, key.components())));
            }
            if let Some((directory, suffix)) = observation.locations().last() {
                owners.extend(path_owners(&self.anchor, (directory, suffix)));
                if observation.name_is_unresolved() {
                    owners.extend(path_owners(&self.anchor, (directory, &[])));
                }
            }
            if let Some(identity) = observation.entry() {
                let lo = (identity, Id20([0; 20]));
                let hi = (identity, Id20([0xff; 20]));
                owners.extend(self.identities.range(lo..=hi).map(|(_, owner)| *owner));
            }
            if observation.name_is_unresolved()
                && let Some(parent) = observation.regular_file_parent()
            {
                owners.extend(path_owners(&self.anchor, (parent, &[])));
            }
        }
        owners.retain(|owner| self.held.contains_key(owner));
        owners
    }

    fn update_path_identities(&mut self, source: Id20, scopes: &[ObservedMutationScope]) {
        if !self.held.contains_key(&source) {
            return;
        }
        for observed in scopes {
            let (Some(root), Some(relative), Some(observation)) = (
                observed.scope.root.identity,
                observed.scope.relative.as_deref(),
                observed.observation.as_ref(),
            ) else {
                continue;
            };
            let key = nt_storage::OutputPathKey::from_path(relative);
            let path = (root, key.components().to_vec());
            self.set_path_identity(source, path, observation.entry());
        }
    }

    /// Checks active event identities and locations through the existing
    /// indexes. It never walks every key held by an active owner.
    fn active_conflict(
        &self,
        owner: Id20,
        keys: &[OutputPathKey],
        key_identities: &[Option<FileIdentity>],
        read_only: bool,
    ) -> Option<Id20> {
        for active in self.active_mutations.values() {
            if active.source == owner || (read_only && active.read_only) {
                continue;
            }
            let blame = active
                .owners
                .iter()
                .next()
                .copied()
                .unwrap_or(active.source);
            let is_active = |other: &Id20| *other == active.source || active.owners.contains(other);

            for (key, identity) in keys.iter().zip(key_identities) {
                if let Some(other) = path_conflict(&self.root, key.ordered(), is_active)
                    .or_else(|| path_conflict(&self.anchor, key.ordered_anchor(), is_active))
                    .or_else(|| {
                        (*identity).and_then(|id| self.identity_conflict_matching(id, is_active))
                    })
                {
                    return Some(other);
                }
            }
            for observed in &active.scopes {
                if let Some(observation) = observed.observation.as_ref()
                    && let Some(identity) = observation.entry()
                    && key_identities.contains(&Some(identity))
                {
                    return Some(blame);
                }
                let Some(root) = observed.scope.root.identity else {
                    continue;
                };
                let relative = observed.scope.relative.as_deref().unwrap_or(Path::new(""));
                let scope = nt_storage::OutputPathKey::from_path(relative);
                if keys.iter().any(|key| {
                    let (candidate_root, components) = key.ordered();
                    candidate_root == root
                        && (components.starts_with(scope.components())
                            || scope.components().starts_with(components))
                }) {
                    return Some(blame);
                }
                if let Some(observation) = observed.observation.as_ref()
                    && let Some((directory, suffix)) = observation.locations().last()
                    && path_conflict(&self.anchor, (directory, suffix), is_active).is_some()
                {
                    return Some(blame);
                }
            }
        }
        None
    }

    /// Applies one bounded in-memory notification. Filesystem observations are
    /// already owned by the event; this method performs no I/O and never calls
    /// back into session reservation code.
    pub(crate) fn apply_mutation(&mut self, source: Id20, event: &OutputMutationEvent) {
        self.track_owner(source);
        match event.phase {
            OutputMutationPhase::Begin => {
                if self.active_mutations.contains_key(&event.mutation_id) {
                    if self.held.contains_key(&source) {
                        let markers = self.markers.entry(source).or_default();
                        markers.dirty = true;
                        markers.frozen = true;
                    }
                    return;
                }
                let owners = self.affected_owners(source, &event.scopes);
                for owner in &owners {
                    let markers = self.markers.entry(*owner).or_default();
                    markers.mutating += 1;
                    markers.dirty = true;
                }
                self.active_mutations.insert(
                    event.mutation_id,
                    ActiveMutation {
                        source,
                        owners,
                        scopes: event.scopes.clone(),
                        read_only: self.readers.contains(&source),
                    },
                );
            }
            OutputMutationPhase::Finish(outcome) => {
                let invalidated = outcome == OutputMutationOutcome::Invalidated;
                let Some(active) = self.active_mutations.remove(&event.mutation_id) else {
                    if self.held.contains_key(&source) {
                        let markers = self.markers.entry(source).or_default();
                        markers.dirty = true;
                        markers.topology_dirty |= invalidated;
                        if !invalidated {
                            markers.frozen = true;
                        }
                    }
                    return;
                };
                for owner in &active.owners {
                    if let Some(markers) = self.markers.get_mut(owner) {
                        markers.mutating = markers.mutating.saturating_sub(1);
                    }
                }
                let mut owners = active.owners.clone();
                owners.extend(self.affected_owners(source, &event.scopes));
                let topology_changed = topology_changed(&active.scopes, &event.scopes);
                let current =
                    event.observations_current && outcome == OutputMutationOutcome::Applied;

                if current {
                    self.update_path_identities(source, &event.scopes);
                    for owner in &owners {
                        if !self.tracked.contains(owner) {
                            self.refresh_identities(*owner);
                        }
                    }
                }
                for owner in owners {
                    if !self.held.contains_key(&owner) {
                        continue;
                    }
                    let markers = self.markers.entry(owner).or_default();
                    markers.dirty = true;
                    if topology_changed || invalidated {
                        markers.topology_dirty = true;
                    }
                    if !current {
                        // In-memory invalidation is known topology churn, not
                        // unknown filesystem state, so it must not freeze.
                        if !invalidated {
                            markers.frozen = true;
                        }
                    } else if owner == source
                        && !topology_changed
                        && !markers.topology_dirty
                        && !markers.frozen
                    {
                        markers.dirty = false;
                    }
                }
            }
        }
    }

    /// Makes `fresh` the reservation of `owner` in place of both its old keys and the keys
    /// held under `shadow` (the reservation taken for a move, see `torrent/relocate.rs`),
    /// in one step. `fresh` are the keys of the storage that now serves the torrent, so
    /// identities published later reach the table. If `fresh` is refused (an alias found
    /// while the files moved), the shadow's keys, which were accepted a moment ago, are
    /// kept instead.
    pub(crate) fn promote(&mut self, owner: Id20, shadow: &Id20, fresh: &[OutputPathKey]) {
        debug_assert!(
            !self.readers.contains(&owner),
            "read-only owners cannot move"
        );
        let accepted = self.held.get(shadow).cloned().unwrap_or_default();
        self.release(shadow);
        self.unindex(&owner);
        if self.reserve(owner, fresh).is_ok() {
            self.clear_markers_if_idle(owner);
        } else {
            let _ = self.reserve(owner, &accepted);
        }
    }

    /// Replaces `owner`'s reservation by `fresh` (the same torrent's files, rebound after the
    /// save location was replaced), or returns the torrent whose keys conflict. On a
    /// conflict the old reservation stays as it was. The owner's own old keys never conflict
    /// with the new ones.
    pub(crate) fn replace(&mut self, owner: Id20, fresh: &[OutputPathKey]) -> Result<(), Id20> {
        let old = self.held.get(&owner).cloned().unwrap_or_default();
        let read_only = self.readers.contains(&owner);
        self.unindex(&owner);
        match self.reserve_with_access(owner, fresh, read_only) {
            Ok(()) => {
                self.clear_markers_if_idle(owner);
                Ok(())
            }
            Err(other) => {
                let _ = self.reserve_with_access(owner, &old, read_only);
                Err(other)
            }
        }
    }

    /// Removes indexing without clearing freshness markers. Compound replace
    /// and promote operations use this to preserve conservative state on error.
    fn unindex(&mut self, owner: &Id20) {
        self.readers.remove(owner);
        self.clear_path_identities(*owner);
        self.pending.remove(owner);
        let Some(keys) = self.held.remove(owner) else {
            return;
        };
        for key in &keys {
            unindex_path(&mut self.root, key.ordered(), owner);
            unindex_path(&mut self.anchor, key.ordered_anchor(), owner);
        }
    }

    /// Drops everything `owner` reserved and forgets its mutation markers.
    pub(crate) fn release(&mut self, owner: &Id20) {
        self.unindex(owner);
        self.markers.remove(owner);
        for active in self.active_mutations.values_mut() {
            active.owners.remove(owner);
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use nt_storage::bound::{BoundFileStorage, ClaimProbe, OutputMutationTracker, SaveDirectory};
    use nt_storage::{LayoutFile, StorageLayout};
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};

    fn mutation_tempdir() -> tempfile::TempDir {
        // Mutation observations require canonical roots; macOS's temp directory
        // normally uses /var, a symlink to /private/var.
        tempfile::tempdir_in(std::env::temp_dir().canonicalize().unwrap()).unwrap()
    }

    fn keys(root: &Path, paths: &[&str]) -> Vec<OutputPathKey> {
        let files = paths
            .iter()
            .map(|p| LayoutFile {
                path: PathBuf::from(p),
                length: 1,
                pad: false,
            })
            .collect();
        let layout = StorageLayout::new(files, 16384).unwrap();
        let prepared = layout
            .output_path_keys_in(&SaveDirectory::open(root).unwrap())
            .unwrap();
        prepared.keys().cloned().collect()
    }

    fn mutation(
        root: &SaveDirectory,
        mutation_id: u64,
        phase: OutputMutationPhase,
        observations_current: bool,
        paths: &[&str],
    ) -> OutputMutationEvent {
        let scopes = paths
            .iter()
            .map(|path| root.mutation_scope(Some(Path::new(path))))
            .collect::<Vec<_>>();
        let mut probe = ClaimProbe::default();
        let scopes = scopes
            .into_iter()
            .map(|scope| {
                let observation = probe
                    .observe(
                        root.path(),
                        root.allowed_root().unwrap_or(root.path()),
                        scope.relative.as_deref(),
                    )
                    .unwrap();
                ObservedMutationScope {
                    scope,
                    observation: Some(observation),
                }
            })
            .collect();
        OutputMutationEvent {
            mutation_id,
            generation: mutation_id * 2,
            phase,
            active_mutations: 1,
            observations_current,
            scopes,
        }
    }

    fn invalidation(
        mutation_id: u64,
        phase: OutputMutationPhase,
        scopes: Vec<nt_storage::OutputMutationScope>,
    ) -> OutputMutationEvent {
        OutputMutationEvent {
            mutation_id,
            generation: mutation_id * 2,
            phase,
            active_mutations: 1,
            observations_current: false,
            scopes: scopes
                .into_iter()
                .map(|scope| ObservedMutationScope {
                    scope,
                    observation: None,
                })
                .collect(),
        }
    }

    #[derive(Default)]
    struct EngineLike {
        in_flight: HashMap<u64, Vec<PathBuf>>,
    }

    impl EngineLike {
        fn apply(&mut self, event: &OutputMutationEvent) {
            match event.phase {
                OutputMutationPhase::Begin => {
                    let paths =
                        event
                            .scopes
                            .iter()
                            .map(|observed| {
                                observed.scope.root.path.join(
                                    observed.scope.relative.as_deref().unwrap_or(Path::new("")),
                                )
                            })
                            .collect();
                    self.in_flight.insert(event.mutation_id, paths);
                }
                OutputMutationPhase::Finish(_) => {
                    self.in_flight.remove(&event.mutation_id);
                }
            }
        }

        fn conflicts(&self, candidate: &Path) -> bool {
            self.in_flight
                .values()
                .flatten()
                .any(|scope| candidate.starts_with(scope) || scope.starts_with(candidate))
        }
    }

    fn partial_storage(
        root: &SaveDirectory,
        path: &Path,
    ) -> (BoundFileStorage, Vec<OutputPathKey>) {
        let layout = StorageLayout::new(
            vec![LayoutFile {
                path: path.to_path_buf(),
                length: 1,
                pad: false,
            }],
            1,
        )
        .unwrap();
        let prepared = layout.output_path_keys_in_partial(root).unwrap();
        let keys = prepared.keys().cloned().collect();
        (BoundFileStorage::new(prepared, Default::default()), keys)
    }

    fn tracked(
        table: &Arc<Mutex<OutputTable>>,
        engine: &Arc<Mutex<EngineLike>>,
        owner: Id20,
    ) -> (OutputMutationTracker, Arc<Mutex<Vec<OutputMutationEvent>>>) {
        let events = Arc::new(Mutex::new(Vec::new()));
        let table = Arc::clone(table);
        let engine = Arc::clone(engine);
        let captured = Arc::clone(&events);
        let tracker = OutputMutationTracker::new(move |event| {
            table.lock().unwrap().apply_mutation(owner, &event);
            engine.lock().unwrap().apply(&event);
            captured.lock().unwrap().push(event);
        });
        (tracker, events)
    }

    #[test]
    fn same_owner_and_edge_cases() {
        let root = tempfile::tempdir().unwrap();
        let k = |p: &[&str]| keys(root.path(), p);
        let (a, b) = (Id20([1; 20]), Id20([2; 20]));
        let mut t = OutputTable::default();
        t.reserve(a, &k(&["a"])).unwrap();
        assert!(
            t.reserve(b, &k(&["ab"])).is_ok(),
            "siblings with a common prefix"
        );
        assert_eq!(t.reserve(Id20([4; 20]), &k(&["a/x"])), Err(a));
        assert!(
            t.reserve(a, &k(&["zzz"])).is_ok(),
            "same owner twice is a no-op"
        );
        // A failed reservation holds nothing.
        assert!(!t.held.contains_key(&Id20([4; 20])));
        t.release(&a);
        assert!(t.reserve(Id20([4; 20]), &k(&["a/x"])).is_ok());
    }

    #[test]
    fn replace_swaps_the_owners_keys_and_keeps_the_old_ones_on_a_clash() {
        let root = tempfile::tempdir().unwrap();
        let (a, b) = (Id20([1; 20]), Id20([2; 20]));
        let mut t = OutputTable::default();
        t.reserve(a, &keys(root.path(), &["old/f"])).unwrap();
        t.reserve(b, &keys(root.path(), &["taken/f"])).unwrap();
        // The same files again (a rebound location): no clash with the owner's own keys.
        assert_eq!(t.replace(a, &keys(root.path(), &["old/f"])), Ok(()));
        assert_eq!(t.replace(a, &keys(root.path(), &["new/f"])), Ok(()));
        assert!(
            t.reserve(Id20([4; 20]), &keys(root.path(), &["old/f"]))
                .is_ok()
        );
        t.release(&Id20([4; 20]));
        // Another torrent's paths: refused, and the old reservation still stands.
        assert_eq!(t.replace(a, &keys(root.path(), &["taken/f"])), Err(b));
        assert_eq!(
            t.reserve(Id20([4; 20]), &keys(root.path(), &["new/f"])),
            Err(a)
        );
    }

    #[test]
    fn a_move_target_is_reserved_beside_the_old_keys_then_replaces_them() {
        let root = tempfile::tempdir().unwrap();
        let (a, b) = (Id20([1; 20]), Id20([2; 20]));
        let shadow = shadow_owner(a);
        assert_ne!(shadow, a);
        let mut t = OutputTable::default();
        let old = keys(root.path(), &["old/f"]);
        t.reserve(a, &old).unwrap();
        let new = keys(root.path(), &["new/f"]);
        t.reserve(shadow, &new).unwrap();
        // Both are taken while the files move.
        assert_eq!(t.reserve(b, &keys(root.path(), &["new/f"])), Err(shadow));
        assert_eq!(t.reserve(b, &keys(root.path(), &["old/f"])), Err(a));
        t.promote(a, &shadow, &new);
        assert_eq!(t.reserve(b, &keys(root.path(), &["new/f"])), Err(a));
        assert!(!t.held.contains_key(&shadow));
        // The old place is free, the new one is the torrent's.
        assert!(t.reserve(b, &keys(root.path(), &["old/f"])).is_ok());
        assert_eq!(
            t.reserve(Id20([3; 20]), &keys(root.path(), &["new/f"])),
            Err(a)
        );
        t.release(&a);
        assert!(
            t.reserve(Id20([3; 20]), &keys(root.path(), &["new/f"]))
                .is_ok()
        );
    }

    #[test]
    fn other_spellings_of_the_root_conflict() {
        let root = tempfile::tempdir().unwrap();
        let (a, b) = (Id20([1; 20]), Id20([2; 20]));
        let mut t = OutputTable::default();
        t.reserve(a, &keys(root.path(), &["d/f"])).unwrap();
        assert_eq!(
            t.reserve(b, &keys(&root.path().join("."), &["d/f"])),
            Err(a)
        );
        let other = tempfile::tempdir().unwrap();
        assert!(t.reserve(b, &keys(other.path(), &["d/f"])).is_ok());
    }

    #[test]
    fn existing_alias_conflicts_by_identity() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("one"), b"x").unwrap();
        let (a, b) = (Id20([1; 20]), Id20([2; 20]));
        let mut t = OutputTable::default();
        t.reserve(a, &keys(root.path(), &["one"])).unwrap();
        #[cfg(unix)]
        {
            let other = tempfile::tempdir().unwrap();
            std::fs::hard_link(root.path().join("one"), other.path().join("two")).unwrap();
            assert_eq!(t.reserve(b, &keys(other.path(), &["two"])), Err(a));
        }
        let _ = b;
    }

    /// Reference model: the pairwise rule the indexes must reproduce.
    #[derive(Default)]
    struct Pairwise(Vec<(Id20, Vec<OutputPathKey>)>);

    impl Pairwise {
        fn reserve(&mut self, owner: Id20, keys: &[OutputPathKey]) -> bool {
            if self.0.iter().any(|(o, _)| *o == owner) {
                return true;
            }
            let hit = self.0.iter().any(|(_, held)| {
                keys.iter()
                    .any(|k| held.iter().any(|h| k.conflicts_with(h)))
            });
            if !hit {
                self.0.push((owner, keys.to_vec()));
            }
            !hit
        }

        fn release(&mut self, owner: &Id20) {
            self.0.retain(|(o, _)| o != owner);
        }
    }

    struct Rng(u64);

    impl Rng {
        fn next(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % n as u64) as usize
        }
    }

    #[test]
    fn decisions_match_conflicts_with() {
        // Case variants, NFC/NFD spellings, prefixes, descendants and (unix) hard links.
        const PATHS: &[&str] = &[
            "a",
            "A",
            "ab",
            "a/x",
            "A/X",
            "a/x/y",
            "a/b",
            "ab/c",
            "\u{e9}",
            "e\u{301}",
            "\u{e9}/f",
            "e\u{301}/f",
            "d/f",
            "D/F",
            "d",
            "link1",
            "link2",
            "pre-existing",
        ];
        let (mut accepted, mut rejected) = (0u32, 0u32);
        for seed in 1..=200u64 {
            let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
            for d in &dirs {
                std::fs::write(d.path().join("pre-existing"), b"x").unwrap();
            }
            std::fs::write(dirs[0].path().join("link1"), b"x").unwrap();
            #[cfg(unix)]
            std::fs::hard_link(dirs[0].path().join("link1"), dirs[1].path().join("link2")).unwrap();
            #[cfg(not(unix))]
            std::fs::write(dirs[1].path().join("link2"), b"x").unwrap();
            let roots = [
                dirs[0].path().to_path_buf(),
                dirs[1].path().to_path_buf(),
                dirs[0].path().join("."),
            ];
            let mut table = OutputTable::default();
            let mut model = Pairwise::default();
            let mut live: Vec<Id20> = Vec::new();
            for step in 0..40u8 {
                if !live.is_empty() && rng.next(4) == 0 {
                    let o = live.swap_remove(rng.next(live.len()));
                    table.release(&o);
                    model.release(&o);
                    continue;
                }
                let owner = Id20([
                    seed as u8, step, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                ]);
                let n = 1 + rng.next(3);
                let mut chosen: Vec<&str> = Vec::new();
                while chosen.len() < n {
                    let p = PATHS[rng.next(PATHS.len())];
                    if !chosen.contains(&p) {
                        chosen.push(p);
                    }
                }
                // Layout construction may reject paths that collide inside one torrent.
                let root = &roots[rng.next(roots.len())];
                let files = chosen
                    .iter()
                    .map(|p| LayoutFile {
                        path: PathBuf::from(p),
                        length: 1,
                        pad: false,
                    })
                    .collect();
                let Ok(layout) = StorageLayout::new(files, 16384) else {
                    continue;
                };
                let Ok(prepared) = layout.output_path_keys_in(&SaveDirectory::open(root).unwrap())
                else {
                    continue;
                };
                let ks: Vec<OutputPathKey> = prepared.keys().cloned().collect();
                let want = model.reserve(owner, &ks);
                let got = table.reserve(owner, &ks);
                assert_eq!(
                    got.is_ok(),
                    want,
                    "seed {seed} step {step} paths {chosen:?}"
                );
                if let Err(other) = got {
                    rejected += 1;
                    assert!(
                        model.0.iter().any(|(o, held)| *o == other
                            && ks.iter().any(|k| held.iter().any(|h| k.conflicts_with(h)))),
                        "blamed owner must really conflict"
                    );
                } else {
                    accepted += 1;
                    live.push(owner);
                }
            }
        }
        eprintln!("oracle decisions: {accepted} accepted, {rejected} rejected");
        let total = accepted + rejected;
        assert!(
            accepted * 5 >= total && rejected * 5 >= total,
            "oracle must exercise both outcomes: {accepted} accepted, {rejected} rejected"
        );
    }

    #[test]
    fn identity_published_after_reservation_is_seen() {
        let (r1, r2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (a, b) = (Id20([1; 20]), Id20([2; 20]));
        let ka = keys(r1.path(), &["later"]);
        let mut t = OutputTable::default();
        t.reserve(a, &ka).unwrap();
        // The payload appears (and is hard-linked elsewhere) after the reservation; the
        // owner's storage would publish the identity on its first write.
        let kb_pre = keys(r2.path(), &["alias"]);
        assert!(t.reserve(b, &kb_pre).is_ok());
        t.release(&b);
        #[cfg(unix)]
        {
            std::fs::write(r1.path().join("later"), b"x").unwrap();
            std::fs::hard_link(r1.path().join("later"), r2.path().join("alias")).unwrap();
            let kb = keys(r2.path(), &["alias"]);
            // `a`'s identity is still unpublished, so only the pairwise rule can't see it
            // either; both agree that there is no conflict yet.
            assert_eq!(
                kb.iter().any(|k| ka.iter().any(|h| k.conflicts_with(h))),
                t.reserve(b, &kb).is_err()
            );
        }
    }

    #[test]
    fn mutation_marks_only_affected_owners_and_current_finish_clears() {
        let temp = mutation_tempdir();
        std::fs::write(temp.path().join("a"), b"a").unwrap();
        std::fs::write(temp.path().join("b"), b"b").unwrap();
        let root = SaveDirectory::open(temp.path()).unwrap();
        let (a, b) = (Id20([1; 20]), Id20([2; 20]));
        let mut table = OutputTable::default();
        table.reserve(a, &keys(temp.path(), &["a"])).unwrap();
        table.reserve(b, &keys(temp.path(), &["b"])).unwrap();

        let begin = mutation(&root, 1, OutputMutationPhase::Begin, true, &["a"]);
        table.apply_mutation(a, &begin);
        assert!(table.is_uncertain(&a));
        assert!(!table.is_uncertain(&b));
        let finish = mutation(
            &root,
            1,
            OutputMutationPhase::Finish(OutputMutationOutcome::Applied),
            true,
            &["a"],
        );
        table.apply_mutation(a, &finish);
        assert!(!table.is_uncertain(&a));
        assert!(table.active_mutations.is_empty());
    }

    #[test]
    fn stale_finish_retains_frozen_conflict_hint_until_idle_rebind() {
        let temp = mutation_tempdir();
        std::fs::write(temp.path().join("a"), b"a").unwrap();
        let root = SaveDirectory::open(temp.path()).unwrap();
        let (a, b) = (Id20([1; 20]), Id20([2; 20]));
        let mut table = OutputTable::default();
        table.reserve(a, &keys(temp.path(), &["a"])).unwrap();
        let begin = mutation(&root, 2, OutputMutationPhase::Begin, true, &["a"]);
        table.apply_mutation(a, &begin);
        let finish = mutation(
            &root,
            2,
            OutputMutationPhase::Finish(OutputMutationOutcome::Uncertain),
            false,
            &["a"],
        );
        table.apply_mutation(a, &finish);

        assert!(table.markers[&a].frozen);
        assert_eq!(table.markers[&a].mutating, 0);
        assert_eq!(table.reserve(b, &keys(temp.path(), &["a"])), Err(a));
        table
            .replace(a, &keys(temp.path(), &["replacement"]))
            .unwrap();
        assert!(!table.is_uncertain(&a));
    }

    #[test]
    fn invalidation_marks_source_and_aliases_dirty_without_freezing() {
        let temp = mutation_tempdir();
        std::fs::write(temp.path().join("a"), b"a").unwrap();
        std::fs::write(temp.path().join("b"), b"b").unwrap();
        let root = SaveDirectory::open(temp.path()).unwrap();
        let (a, b) = (Id20([1; 20]), Id20([2; 20]));
        let mut table = OutputTable::default();
        table.reserve(a, &keys(temp.path(), &["a"])).unwrap();
        table.reserve(b, &keys(temp.path(), &["b"])).unwrap();
        let scopes = vec![root.mutation_scope(None)];

        let begin = invalidation(6, OutputMutationPhase::Begin, scopes.clone());
        table.apply_mutation(a, &begin);
        assert_eq!(table.markers[&a].mutating, 1);
        assert_eq!(table.markers[&b].mutating, 1);
        let finish = invalidation(
            6,
            OutputMutationPhase::Finish(OutputMutationOutcome::Invalidated),
            scopes,
        );
        table.apply_mutation(a, &finish);

        for owner in [a, b] {
            let markers = &table.markers[&owner];
            assert!(markers.dirty);
            assert!(markers.topology_dirty);
            assert!(!markers.frozen);
            assert_eq!(markers.mutating, 0);
        }
        table.replace(a, &keys(temp.path(), &["a"])).unwrap();
        table.replace(b, &keys(temp.path(), &["b"])).unwrap();
        assert!(!table.is_uncertain(&a));
        assert!(!table.is_uncertain(&b));
    }

    #[test]
    fn simultaneous_disjoint_logical_rechecks_use_candidate_scopes() {
        let temp = mutation_tempdir();
        let table = Arc::new(Mutex::new(OutputTable::default()));
        let mut owners = Vec::new();
        let mut storages = Vec::new();
        let mut reservations = Vec::new();
        let mut trackers = Vec::new();
        let mut engines = Vec::new();
        let mut logs = Vec::new();

        for index in 0..4u8 {
            let owner = Id20([index + 1; 20]);
            let engine = Arc::new(Mutex::new(EngineLike::default()));
            let (tracker, events) = tracked(&table, &engine, owner);
            let root =
                SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
                    .unwrap();
            let path = PathBuf::from(format!("verify-{index}.bin"));
            let (storage, keys) = partial_storage(&root, &path);
            table.lock().unwrap().reserve(owner, &keys).unwrap();
            owners.push(owner);
            storages.push(storage);
            reservations.push(keys);
            trackers.push(tracker);
            engines.push(engine);
            logs.push(events);
        }

        let mut guards = Vec::new();
        for (index, storage) in storages.iter().enumerate() {
            guards.extend(crate::session::guard_storage_roots(
                &table,
                &[owners[index]],
                &[storage, storage],
            ));
            let events = logs[index].lock().unwrap();
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].phase, OutputMutationPhase::Begin);
            let mut paths: Vec<_> = events[0]
                .scopes
                .iter()
                .map(|observed| observed.scope.relative.as_deref().unwrap())
                .collect();
            paths.sort_unstable();
            let canonical = PathBuf::from(format!("verify-{index}.bin"));
            let partial = PathBuf::from(format!("verify-{index}.bin.part"));
            assert_eq!(paths, vec![canonical.as_path(), partial.as_path()]);
            assert!(
                events[0]
                    .scopes
                    .iter()
                    .all(|observed| observed.observation.is_none())
            );
        }
        assert_eq!(guards.len(), 4);

        // Every logical guard remains active while all four disjoint rechecks commit.
        for index in 0..4 {
            table
                .lock()
                .unwrap()
                .replace(owners[index], &reservations[index])
                .unwrap();
        }
        for candidate in 0..4 {
            for suffix in [".bin", ".bin.part"] {
                let path = temp.path().join(format!("verify-{candidate}{suffix}"));
                for (index, engine) in engines.iter().enumerate() {
                    if index != candidate {
                        assert!(!engine.lock().unwrap().conflicts(&path));
                    }
                }
            }
        }

        let root = SaveDirectory::open(temp.path()).unwrap();
        let (_overlap, overlap) = partial_storage(&root, Path::new("verify-0.bin"));
        assert!(
            table
                .lock()
                .unwrap()
                .reserve(Id20([5; 20]), &overlap)
                .is_err()
        );
        let (_disjoint, disjoint) = partial_storage(&root, Path::new("verify-4.bin"));
        table
            .lock()
            .unwrap()
            .reserve(Id20([6; 20]), &disjoint)
            .unwrap();
        assert!(
            engines[0]
                .lock()
                .unwrap()
                .conflicts(&temp.path().join("verify-0.bin"))
        );
        assert!(
            engines[0]
                .lock()
                .unwrap()
                .conflicts(&temp.path().join("verify-0.bin.part"))
        );
        assert!(
            !engines[1]
                .lock()
                .unwrap()
                .conflicts(&temp.path().join("verify-0.bin"))
        );

        crate::session::finish_storage_guards(guards);
        for tracker in trackers {
            assert!(!tracker.is_frozen());
        }
        for events in logs {
            let events = events.lock().unwrap();
            assert_eq!(events.len(), 2);
            assert_eq!(
                events[1].phase,
                OutputMutationPhase::Finish(OutputMutationOutcome::Invalidated)
            );
        }
        for engine in engines {
            assert!(engine.lock().unwrap().in_flight.is_empty());
        }
    }

    #[test]
    fn conflicting_logical_candidate_retains_whole_root_scope() {
        let temp = mutation_tempdir();
        std::fs::write(temp.path().join("original.bin"), b"x").unwrap();
        std::fs::hard_link(
            temp.path().join("original.bin"),
            temp.path().join("alias.bin"),
        )
        .unwrap();
        let table = Arc::new(Mutex::new(OutputTable::default()));

        let first_owner = Id20([1; 20]);
        let first_engine = Arc::new(Mutex::new(EngineLike::default()));
        let (first_tracker, _first_events) = tracked(&table, &first_engine, first_owner);
        let first_root =
            SaveDirectory::open_within_tracked(temp.path(), None, false, Some(first_tracker))
                .unwrap();
        let (_first_storage, first_keys) = partial_storage(&first_root, Path::new("original.bin"));
        table
            .lock()
            .unwrap()
            .reserve(first_owner, &first_keys)
            .unwrap();

        let second_owner = Id20([2; 20]);
        let second_engine = Arc::new(Mutex::new(EngineLike::default()));
        let (second_tracker, second_events) = tracked(&table, &second_engine, second_owner);
        let second_root = SaveDirectory::open_within_tracked(
            temp.path(),
            None,
            false,
            Some(second_tracker.clone()),
        )
        .unwrap();
        let (second_storage, second_keys) = partial_storage(&second_root, Path::new("alias.bin"));
        let guards =
            crate::session::guard_storage_roots(&table, &[second_owner], &[&second_storage]);

        assert_eq!(guards.len(), 1);
        let events = second_events.lock().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].scopes.len(), 1);
        assert!(events[0].scopes[0].scope.relative.is_none());
        drop(events);
        assert!(
            second_engine
                .lock()
                .unwrap()
                .conflicts(&temp.path().join("unrelated.bin"))
        );
        assert!(
            table
                .lock()
                .unwrap()
                .reserve(second_owner, &second_keys)
                .is_err()
        );

        let plain = SaveDirectory::open(temp.path()).unwrap();
        let (_unique, unique) = partial_storage(&plain, Path::new("unique.bin"));
        assert!(
            table
                .lock()
                .unwrap()
                .reserve(Id20([3; 20]), &unique)
                .is_err()
        );

        crate::session::finish_storage_guards(guards);
        assert!(!second_tracker.is_frozen());
        assert!(second_engine.lock().unwrap().in_flight.is_empty());
    }

    #[test]
    fn read_only_sharing_survives_dirty_logical_rebind() {
        let temp = mutation_tempdir();
        std::fs::write(temp.path().join("shared.bin"), b"data").unwrap();
        let root = SaveDirectory::open(temp.path()).unwrap();
        let (a, b, c, d) = (Id20([1; 20]), Id20([2; 20]), Id20([3; 20]), Id20([4; 20]));
        let mut table = OutputTable::default();
        let a_keys = keys(temp.path(), &["shared.bin"]);
        let b_keys = keys(temp.path(), &["shared.bin"]);
        table.reserve_with_access(a, &a_keys, true).unwrap();
        table.reserve_with_access(b, &b_keys, true).unwrap();

        let scopes = vec![root.mutation_scope(Some(Path::new("shared.bin")))];
        let begin = invalidation(40, OutputMutationPhase::Begin, scopes.clone());
        table.apply_mutation(a, &begin);
        assert!(table.markers[&a].dirty);
        assert!(table.markers[&b].dirty);

        let c_keys = keys(temp.path(), &["shared.bin"]);
        table.reserve_with_access(c, &c_keys, true).unwrap();
        let d_keys = keys(temp.path(), &["shared.bin"]);
        assert!(table.reserve_with_access(d, &d_keys, false).is_err());

        let finish = invalidation(
            40,
            OutputMutationPhase::Finish(OutputMutationOutcome::Invalidated),
            scopes,
        );
        table.apply_mutation(a, &finish);
        table.replace(c, &c_keys).unwrap();
        assert!(table.reserve_with_access(d, &d_keys, false).is_err());
    }

    #[test]
    fn real_whole_root_mutation_still_blocks_disjoint_candidates() {
        let temp = mutation_tempdir();
        let table = Arc::new(Mutex::new(OutputTable::default()));
        let engine = Arc::new(Mutex::new(EngineLike::default()));
        let owner = Id20([1; 20]);
        let (tracker, _events) = tracked(&table, &engine, owner);
        let root =
            SaveDirectory::open_within_tracked(temp.path(), None, false, Some(tracker.clone()))
                .unwrap();
        let (_storage, keys) = partial_storage(&root, Path::new("owned.bin"));
        table.lock().unwrap().reserve(owner, &keys).unwrap();

        let plain = SaveDirectory::open(temp.path()).unwrap();
        let (_before, before) = partial_storage(&plain, Path::new("before.bin"));
        table
            .lock()
            .unwrap()
            .reserve(Id20([2; 20]), &before)
            .unwrap();
        let during = temp.path().join("during.bin");
        assert!(!engine.lock().unwrap().conflicts(&during));

        let guard = tracker.guard(vec![root.mutation_scope(None)]).unwrap();
        assert!(engine.lock().unwrap().conflicts(&during));
        let (_during, during_keys) = partial_storage(&plain, Path::new("during.bin"));
        assert!(
            table
                .lock()
                .unwrap()
                .reserve(Id20([3; 20]), &during_keys)
                .is_err()
        );

        drop(guard);
        assert!(tracker.is_frozen());
        assert!(!engine.lock().unwrap().conflicts(&during));
    }

    #[test]
    fn unmatched_finish_distinguishes_invalidation_from_uncertainty() {
        let temp = mutation_tempdir();
        std::fs::write(temp.path().join("a"), b"a").unwrap();
        std::fs::write(temp.path().join("b"), b"b").unwrap();
        let root = SaveDirectory::open(temp.path()).unwrap();
        let (a, b) = (Id20([1; 20]), Id20([2; 20]));
        let mut table = OutputTable::default();
        table.reserve(a, &keys(temp.path(), &["a"])).unwrap();
        table.reserve(b, &keys(temp.path(), &["b"])).unwrap();

        let invalidated = invalidation(
            7,
            OutputMutationPhase::Finish(OutputMutationOutcome::Invalidated),
            Vec::new(),
        );
        table.apply_mutation(a, &invalidated);
        assert!(table.markers[&a].dirty);
        assert!(table.markers[&a].topology_dirty);
        assert!(!table.markers[&a].frozen);

        let uncertain = mutation(
            &root,
            8,
            OutputMutationPhase::Finish(OutputMutationOutcome::Uncertain),
            false,
            &["b"],
        );
        table.apply_mutation(b, &uncertain);
        assert!(table.markers[&b].dirty);
        assert!(table.markers[&b].frozen);
        assert!(table.active_mutations.is_empty());
    }

    #[test]
    fn ancestor_change_stays_dirty_until_fresh_reservations() {
        let temp = mutation_tempdir();
        let root = SaveDirectory::open(temp.path()).unwrap();
        let (a, b) = (Id20([1; 20]), Id20([2; 20]));
        let mut table = OutputTable::default();
        table
            .reserve(a, &keys(temp.path(), &["parent/file"]))
            .unwrap();
        let begin = mutation(&root, 3, OutputMutationPhase::Begin, true, &["parent/file"]);
        table.apply_mutation(a, &begin);
        std::fs::create_dir(temp.path().join("parent")).unwrap();
        std::fs::write(temp.path().join("parent/file"), b"a").unwrap();
        let finish = mutation(
            &root,
            3,
            OutputMutationPhase::Finish(OutputMutationOutcome::Applied),
            true,
            &["parent/file"],
        );
        table.apply_mutation(a, &finish);

        assert!(table.markers[&a].topology_dirty);
        assert_eq!(
            table.reserve(b, &keys(temp.path(), &["parent/file"])),
            Err(a)
        );
        table
            .replace(a, &keys(temp.path(), &["parent/file"]))
            .unwrap();
        assert!(!table.is_uncertain(&a));
    }

    #[test]
    fn directory_leaf_creation_is_a_topology_change() {
        let temp = mutation_tempdir();
        let root = SaveDirectory::open(temp.path()).unwrap();
        let a = Id20([1; 20]);
        let mut table = OutputTable::default();
        table
            .reserve(a, &keys(temp.path(), &["parent/file"]))
            .unwrap();
        let begin = mutation(&root, 4, OutputMutationPhase::Begin, true, &["parent"]);
        table.apply_mutation(a, &begin);
        std::fs::create_dir(temp.path().join("parent")).unwrap();
        let finish = mutation(
            &root,
            4,
            OutputMutationPhase::Finish(OutputMutationOutcome::Applied),
            true,
            &["parent"],
        );
        table.apply_mutation(a, &finish);
        assert!(table.markers[&a].topology_dirty);
    }

    #[cfg(unix)]
    #[test]
    fn regular_file_creation_is_an_identity_update() {
        let temp = mutation_tempdir();
        let root = SaveDirectory::open(temp.path()).unwrap();
        let a = Id20([1; 20]);
        let mut table = OutputTable::default();
        table.reserve(a, &keys(temp.path(), &["file"])).unwrap();
        let begin = mutation(&root, 5, OutputMutationPhase::Begin, true, &["file"]);
        table.apply_mutation(a, &begin);
        std::fs::write(temp.path().join("file"), b"a").unwrap();
        let finish = mutation(
            &root,
            5,
            OutputMutationPhase::Finish(OutputMutationOutcome::Applied),
            true,
            &["file"],
        );
        table.apply_mutation(a, &finish);
        assert!(!table.markers[&a].topology_dirty);
        assert!(!table.is_uncertain(&a));
    }

    #[test]
    fn overlapping_finishes_balance_counts_without_clearing_frozen() {
        let temp = mutation_tempdir();
        std::fs::write(temp.path().join("a"), b"a").unwrap();
        let root = SaveDirectory::open(temp.path()).unwrap();
        let a = Id20([1; 20]);
        let mut table = OutputTable::default();
        table.reserve(a, &keys(temp.path(), &["a"])).unwrap();
        for id in [10, 11] {
            let begin = mutation(&root, id, OutputMutationPhase::Begin, true, &["a"]);
            table.apply_mutation(a, &begin);
        }
        assert_eq!(table.markers[&a].mutating, 2);
        let first = mutation(
            &root,
            10,
            OutputMutationPhase::Finish(OutputMutationOutcome::Uncertain),
            false,
            &["a"],
        );
        table.apply_mutation(a, &first);
        assert_eq!(table.markers[&a].mutating, 1);
        let second = mutation(
            &root,
            11,
            OutputMutationPhase::Finish(OutputMutationOutcome::Applied),
            true,
            &["a"],
        );
        table.apply_mutation(a, &second);
        assert_eq!(table.markers[&a].mutating, 0);
        assert!(table.markers[&a].frozen);
        assert!(table.is_uncertain(&a));
    }

    #[test]
    fn begin_waits_for_reserve_and_mutation_follows_commit() {
        let temp = mutation_tempdir();
        std::fs::write(temp.path().join("a"), b"a").unwrap();
        std::fs::write(temp.path().join("b"), b"b").unwrap();
        let root = SaveDirectory::open(temp.path()).unwrap();
        let (a, b) = (Id20([1; 20]), Id20([2; 20]));
        let outputs = Arc::new(Mutex::new(OutputTable::default()));
        crate::session::with_output_table(&outputs, |table| {
            table.reserve(a, &keys(temp.path(), &["a"])).unwrap();
        });
        let order = Arc::new(Mutex::new(Vec::new()));
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let mut table = outputs.lock().unwrap();
        let worker_outputs = Arc::clone(&outputs);
        let worker_order = Arc::clone(&order);
        let event = mutation(&root, 15, OutputMutationPhase::Begin, true, &["a"]);
        let worker = std::thread::spawn(move || {
            started_tx.send(()).unwrap();
            crate::session::notify_output_mutation(&worker_outputs, a, event);
            worker_order.lock().unwrap().push("mutation");
            done_tx.send(()).unwrap();
        });
        started_rx.recv().unwrap();
        let reserved = table.reserve(b, &keys(temp.path(), &["b"]));
        order.lock().unwrap().push("reserve-commit");
        assert!(reserved.is_ok());
        assert!(done_rx.try_recv().is_err());
        drop(table);
        done_rx.recv().unwrap();
        worker.join().unwrap();
        assert_eq!(*order.lock().unwrap(), ["reserve-commit", "mutation"]);
    }

    #[cfg(unix)]
    #[test]
    fn active_internal_alias_uses_event_identity_and_scopes() {
        let first = mutation_tempdir();
        let second = mutation_tempdir();
        std::fs::write(first.path().join("source"), b"x").unwrap();
        std::fs::hard_link(first.path().join("source"), second.path().join("alias")).unwrap();
        let root = SaveDirectory::open(first.path()).unwrap();
        let (a, b) = (Id20([1; 20]), Id20([2; 20]));
        let mut table = OutputTable::default();
        table.track_owner(a);
        table
            .reserve(a, &keys(first.path(), &["source", "target"]))
            .unwrap();

        let begin = mutation(
            &root,
            30,
            OutputMutationPhase::Begin,
            true,
            &["source", "target"],
        );
        table.apply_mutation(a, &begin);
        assert_eq!(table.reserve(b, &keys(second.path(), &["alias"])), Err(a));
        assert_eq!(table.reserve(b, &keys(first.path(), &["target"])), Err(a));

        let finish = mutation(
            &root,
            30,
            OutputMutationPhase::Finish(OutputMutationOutcome::Applied),
            true,
            &["source", "target"],
        );
        table.apply_mutation(a, &finish);
        assert_eq!(table.reserve(b, &keys(second.path(), &["alias"])), Err(a));
        assert_eq!(table.reserve(b, &keys(first.path(), &["target"])), Err(a));
    }

    #[test]
    fn warm_disjoint_reserve_does_not_read_tracked_pending_keys() {
        let temp = mutation_tempdir();
        let mut table = OutputTable::default();
        for index in 1..=64u8 {
            let owner = Id20([index; 20]);
            let name = format!("missing-{index}");
            table.track_owner(owner);
            table
                .reserve(owner, &keys(temp.path(), &[name.as_str()]))
                .unwrap();
        }
        std::fs::write(temp.path().join("candidate"), b"x").unwrap();
        let candidate = keys(temp.path(), &["candidate"]);
        nt_storage::bench_counters::take();

        assert!(table.reserve(Id20([255; 20]), &candidate).is_ok());
        let counts = nt_storage::bench_counters::take();
        assert_eq!(counts.pending_identity_reads, 0);
    }

    #[test]
    fn active_conflict_does_not_scan_active_owner_keys() {
        let temp = mutation_tempdir();
        std::fs::write(temp.path().join("candidate"), b"x").unwrap();
        let root = SaveDirectory::open(temp.path()).unwrap();
        let active = Id20([1; 20]);
        let mut table = OutputTable::default();
        table.track_owner(active);
        for index in 0..32 {
            let name = format!("missing-{index}");
            table
                .reserve(active, &keys(temp.path(), &[name.as_str()]))
                .unwrap();
        }
        let begin = mutation(&root, 40, OutputMutationPhase::Begin, true, &["moving"]);
        table.apply_mutation(active, &begin);
        let candidate = keys(temp.path(), &["candidate"]);
        nt_storage::bench_counters::take();

        assert!(table.reserve(Id20([2; 20]), &candidate).is_ok());
        let counts = nt_storage::bench_counters::take();
        assert_eq!(counts.pending_identity_reads, 0);
    }

    #[test]
    fn removing_one_owner_preserves_other_identity_indices() {
        let temp = mutation_tempdir();
        std::fs::write(temp.path().join("a"), b"a").unwrap();
        std::fs::write(temp.path().join("b"), b"b").unwrap();
        let (a, b, c) = (Id20([1; 20]), Id20([2; 20]), Id20([3; 20]));
        let a_keys = keys(temp.path(), &["a"]);
        let b_keys = keys(temp.path(), &["b"]);
        let a_identity = a_keys[0].file_identity().unwrap();
        let b_identity = b_keys[0].file_identity().unwrap();
        let mut table = OutputTable::default();
        table.reserve(a, &a_keys).unwrap();
        table.reserve(b, &b_keys).unwrap();

        table.release(&a);
        assert!(!table.identities.contains(&(a_identity, a)));
        assert!(table.identities.contains(&(b_identity, b)));
        assert!(!table.path_identities.contains_key(&a));
        assert!(table.path_identities.contains_key(&b));
        assert_eq!(table.reserve(c, &b_keys), Err(b));
    }

    #[cfg(unix)]
    #[test]
    fn shared_identity_is_removed_only_after_its_last_path() {
        let temp = mutation_tempdir();
        std::fs::write(temp.path().join("original"), b"x").unwrap();
        std::fs::hard_link(temp.path().join("original"), temp.path().join("alias")).unwrap();
        let owner = Id20([1; 20]);
        let original_keys = keys(temp.path(), &["original"]);
        let alias_keys = keys(temp.path(), &["alias"]);
        let keys = [original_keys, alias_keys].concat();
        let identity = keys[0].file_identity().unwrap();
        let mut table = OutputTable::default();
        table.reserve(owner, &keys).unwrap();

        for (index, key) in keys.iter().enumerate() {
            let (root, components) = key.ordered();
            table.set_path_identity(owner, (root, components.to_vec()), None);
            if index + 1 < keys.len() {
                assert!(table.identities.contains(&(identity, owner)));
            }
        }
        assert!(!table.identities.contains(&(identity, owner)));
    }

    #[test]
    fn late_finish_after_release_does_not_recreate_owner() {
        let temp = mutation_tempdir();
        std::fs::write(temp.path().join("a"), b"a").unwrap();
        let root = SaveDirectory::open(temp.path()).unwrap();
        let a = Id20([1; 20]);
        let mut table = OutputTable::default();
        table.reserve(a, &keys(temp.path(), &["a"])).unwrap();
        let begin = mutation(&root, 20, OutputMutationPhase::Begin, true, &["a"]);
        table.apply_mutation(a, &begin);
        table.release(&a);
        let finish = mutation(
            &root,
            20,
            OutputMutationPhase::Finish(OutputMutationOutcome::Uncertain),
            false,
            &["a"],
        );
        table.apply_mutation(a, &finish);
        assert!(!table.contains(&a));
        assert!(!table.markers.contains_key(&a));
        assert!(table.active_mutations.is_empty());
    }

    #[test]
    #[cfg_attr(debug_assertions, ignore = "timing check, run in release")]
    fn reserve_with_100_torrents_of_1000_files_is_fast() {
        let root = tempfile::tempdir().unwrap();
        let mut t = OutputTable::default();
        let names = |n: usize| -> Vec<String> {
            (0..1000)
                .map(|i| format!("t{n}/d{}/f{i}", i % 10))
                .collect()
        };
        for n in 0..100 {
            let v = names(n);
            let refs: Vec<&str> = v.iter().map(String::as_str).collect();
            t.reserve(Id20([n as u8 + 1; 20]), &keys(root.path(), &refs))
                .unwrap();
        }
        let v = names(100);
        let refs: Vec<&str> = v.iter().map(String::as_str).collect();
        let ks = keys(root.path(), &refs);
        let start = std::time::Instant::now();
        t.reserve(Id20([200; 20]), &ks).unwrap();
        let took = start.elapsed();
        assert!(took.as_millis() < 50, "reserve took {took:?}");
        eprintln!("reserve of 1000 keys against 100k held: {took:?}");
    }
}
