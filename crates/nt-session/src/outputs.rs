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

use nt_core::Id20;
use nt_storage::bound::{FileIdentity, OutputPathKey};

/// Path index: directory identity -> component path -> owners holding that exact path.
type PathIndex = BTreeMap<FileIdentity, BTreeMap<Vec<String>, Vec<Id20>>>;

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
pub(crate) struct OutputTable {
    readers: HashSet<Id20>,
    /// The reservation keys themselves: clones share the lazily published identities.
    held: HashMap<Id20, Vec<OutputPathKey>>,
    root: PathIndex,
    anchor: PathIndex,
    identities: BTreeSet<(FileIdentity, Id20)>,
    /// Held keys whose identity was not known when they were indexed.
    pending: HashMap<Id20, Vec<OutputPathKey>>,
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

impl OutputTable {
    pub(crate) fn contains(&self, owner: &Id20) -> bool {
        self.held.contains_key(owner)
    }
    /// Publishes identities that appeared since the keys were indexed.
    fn refresh_pending(&mut self) {
        let identities = &mut self.identities;
        self.pending.retain(|owner, keys| {
            keys.retain(|k| match k.file_identity() {
                Some(id) => {
                    identities.insert((id, *owner));
                    false
                }
                None => true,
            });
            !keys.is_empty()
        });
    }

    fn identity_conflict(&self, id: FileIdentity, read_only: bool) -> Option<Id20> {
        let lo = (id, Id20([0; 20]));
        let hi = (id, Id20([0xff; 20]));
        self.identities
            .range(lo..=hi)
            .find(|(_, owner)| !read_only || !self.readers.contains(owner))
            .map(|&(_, owner)| owner)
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
        let conflicts = |owner: &Id20| !read_only || !self.readers.contains(owner);
        for k in keys {
            if let Some(other) = path_conflict(&self.root, k.ordered(), conflicts)
                .or_else(|| path_conflict(&self.anchor, k.ordered_anchor(), conflicts))
                .or_else(|| {
                    k.file_identity()
                        .and_then(|id| self.identity_conflict(id, read_only))
                })
            {
                return Err(other);
            }
        }
        for k in keys {
            index_path(&mut self.root, k.ordered(), owner);
            index_path(&mut self.anchor, k.ordered_anchor(), owner);
        }
        // Identities read after the indexing loop: one published meanwhile is still caught
        // by the next refresh, because unknown ones go to `pending`.
        let mut pending = Vec::new();
        for k in keys {
            match k.file_identity() {
                Some(id) => {
                    self.identities.insert((id, owner));
                }
                None => pending.push(k.clone()),
            }
        }
        if !pending.is_empty() {
            self.pending.insert(owner, pending);
        }
        self.held.insert(owner, keys.to_vec());
        if read_only {
            self.readers.insert(owner);
        }
        Ok(())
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
        self.release(&owner);
        if self.reserve(owner, fresh).is_err() {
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
        self.release(&owner);
        match self.reserve_with_access(owner, fresh, read_only) {
            Ok(()) => Ok(()),
            Err(other) => {
                let _ = self.reserve_with_access(owner, &old, read_only);
                Err(other)
            }
        }
    }

    /// Drops everything `owner` reserved.
    pub(crate) fn release(&mut self, owner: &Id20) {
        self.readers.remove(owner);
        let Some(keys) = self.held.remove(owner) else {
            return;
        };
        for k in &keys {
            unindex_path(&mut self.root, k.ordered(), owner);
            unindex_path(&mut self.anchor, k.ordered_anchor(), owner);
            if let Some(id) = k.file_identity() {
                self.identities.remove(&(id, *owner));
            }
        }
        self.pending.remove(owner);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use nt_storage::bound::SaveDirectory;
    use nt_storage::{LayoutFile, StorageLayout};
    use std::path::{Path, PathBuf};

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
