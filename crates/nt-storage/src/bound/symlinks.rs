use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::PoisonError;

use super::mutation::mutation_guards;
use super::{
    BoundFileStorage, CreationState, FileIdentity, OutputMutationOutcome, OwnedLinks,
    OwnedLinksError, PreparedLayout, RemovalAttempt, RemovalEvidence, SaveDirectory, SymlinkPolicy,
    directory::Directory,
    link::{Link, relative_target, verify_target},
    output_error,
    owned_links::portable_path,
    platform, reservation_changed,
};
use crate::layout::SymlinkTarget;
use crate::{Storage, StorageLayout};

/// Number of BEP 47 entries handled by one successful creation pass.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SymlinkCreation {
    /// New directory entries created by this call.
    pub created: usize,
    /// Existing symlinks with the expected relative target.
    pub already_present: usize,
    /// Usable links skipped by the selected policy.
    pub skipped_policy: usize,
    /// Entries whose metainfo targets were neutralized.
    pub skipped_neutralized: usize,
    /// New links skipped because Windows denied the symlink creation privilege.
    pub skipped_unsupported: usize,
    /// Entries that failed (missing or unsafe target, conflicting entry, I/O error).
    pub failed: usize,
}

/// Number of owned links handled by one removal pass.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SymlinkRemoval {
    /// Links unlinked by this call.
    pub removed: usize,
    /// Owned links that could not be removed (replaced by the user, I/O error). They stay
    /// owned.
    pub failed: usize,
}

impl BoundFileStorage {
    /// Create enabled BEP 47 links on a disk worker after their payload files
    /// and directories exist. Keep the prepared output paths reserved.
    /// Windows uses Developer Mode or the symlink creation privilege when
    /// available and counts entries skipped for lack of privilege.
    ///
    /// # Errors
    /// Tries every link and returns the first missing or unsafe target,
    /// conflicting entry or I/O error at the end; use
    /// [`Self::create_symlinks_counted`] for the counts of a partial pass.
    /// Other creations are retained and tracked. Retry after resolving
    /// the error. An identical existing link is accepted but never owned: only
    /// links this call creates are tracked and later removed.
    pub fn create_symlinks(&self) -> io::Result<SymlinkCreation> {
        match self.create_symlinks_counted() {
            (result, None) => Ok(result),
            (_, Some(error)) => Err(error),
        }
    }

    /// Like [`Self::create_symlinks`], but a failing link does not stop the pass: the
    /// counts of the whole pass come back with the first error, if any.
    pub fn create_symlinks_counted(&self) -> (SymlinkCreation, Option<io::Error>) {
        self.create_symlinks_counted_except(&[])
    }

    /// Like [`Self::create_symlinks_counted`], excluding skipped entries by layout index.
    pub fn create_symlinks_counted_except(
        &self,
        skipped: &[bool],
    ) -> (SymlinkCreation, Option<io::Error>) {
        if self.is_read_only() {
            return (SymlinkCreation::default(), None);
        }
        let symlinks = &self.layout().symlinks;
        let mut result = SymlinkCreation::default();
        let mut first_error = None;
        let mut creation = self
            .prepared
            .creation
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for (&index, target) in &symlinks.targets {
            let Some(target) = target else {
                result.skipped_neutralized += 1;
                continue;
            };
            if symlinks.policy == SymlinkPolicy::Skip || skipped.get(index) == Some(&true) {
                result.skipped_policy += 1;
                continue;
            }
            let path = &self.layout().files()[index].path;
            match self
                .prepared
                .create_symlink(index, path, target, &mut creation)
            {
                Ok(true) => result.created += 1,
                Ok(false) => result.already_present += 1,
                #[cfg(windows)]
                Err(error) if super::link::privilege_not_held(&error) => {
                    result.skipped_unsupported += 1;
                }
                Err(error) => {
                    result.failed += 1;
                    first_error.get_or_insert_with(|| output_error(path, error));
                }
            }
        }
        (result, first_error)
    }

    /// Remove owned links on a disk worker when deleting a
    /// torrent. The caller must hold the reservations and quiesce payload I/O.
    /// Returns the number of links removed. Ownership lives in the prepared
    /// layout and carries over through relocation and rollback.
    ///
    /// # Errors
    /// Tries every owned link and returns the first I/O error or replaced path at
    /// the end; use [`Self::remove_symlinks_counted`] for the counts. A link that
    /// could not be removed stays owned. Already removed links are harmless.
    /// Retry to remove the remaining links.
    pub fn remove_symlinks(&self) -> io::Result<usize> {
        match self.remove_symlinks_counted() {
            (result, None) => Ok(result.removed),
            (_, Some(error)) => Err(error),
        }
    }

    /// Like [`Self::remove_symlinks`], but a failing link does not stop the pass: the
    /// counts come back with the first error, if any.
    pub fn remove_symlinks_counted(&self) -> (SymlinkRemoval, Option<io::Error>) {
        if let Err(error) = self.require_writable() {
            return (SymlinkRemoval::default(), Some(error));
        }
        self.prepared.remove_symlinks()
    }

    /// Snapshot tracked ownership after creation or after installing a
    /// relocated layout. Persist the encoded snapshot with this torrent's state.
    ///
    /// # Errors
    /// Returns an error if ownership exceeds the record's encoding limits.
    pub fn export_owned_links(&self) -> Result<OwnedLinks, OwnedLinksError> {
        let creation = self
            .prepared
            .creation
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let layout = self.layout();
        let mut record = OwnedLinks::default();
        for index in creation.symlinks.keys() {
            let path = &layout.files()[*index].path;
            let target = layout.symlinks.targets[index]
                .as_ref()
                .ok_or(OwnedLinksError::Malformed)?;
            let parent = path.parent().ok_or(OwnedLinksError::Malformed)?;
            record.insert(
                &portable_path(path),
                &portable_path(&relative_target(parent, &target.path)),
            )?;
        }
        Ok(record)
    }

    /// Restore ownership on a disk worker after opening and reserving the layout.
    /// Call before relocating, removing or creating links. Returns the number
    /// of verified links. Missing, inaccessible, conflicting and stale entries
    /// are dropped. This operation never creates links or follows their targets.
    ///
    /// Only recorded links are owned. A missing or unreadable record (pass the
    /// `decode_or_empty` result) means own nothing, so an identical link that
    /// was not created by us is never adopted; at worst a link is left orphaned.
    pub fn import_owned_links(&self, record: &OwnedLinks) -> usize {
        let layout = self.layout();
        let mut creation = self
            .prepared
            .creation
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        creation.symlinks.clear();
        for (&index, target) in &layout.symlinks.targets {
            let Some(target) = target.as_ref().filter(|_| layout.symlinks.reserves(index)) else {
                continue;
            };
            let path = &layout.files()[index].path;
            let Some(parent) = path.parent() else {
                continue;
            };
            let relative = relative_target(parent, &target.path);
            if record.target(&portable_path(path)) != Some(portable_path(&relative).as_str()) {
                continue;
            }
            let root = &self.prepared.root;
            if let Ok(parent) = root.open_parent(path)
                && let Ok(link) =
                    Link::new(root, parent.as_ref().unwrap_or(&root.handle), path, target)
                && let Ok(Some(identity)) = link.matching(&relative)
            {
                creation.symlinks.insert(index, identity);
            }
        }
        creation.symlinks.len()
    }
}

impl StorageLayout {
    /// Resolve saved link ownership at journal capture. Stale targets are ignored
    /// as in the normal import. The identities must still match the entries
    /// captured for deletion before any of these links can be journaled as owned.
    ///
    /// # Errors
    /// The save directory or a recorded link could not be inspected.
    pub fn recorded_removal_links(
        &self,
        root: &SaveDirectory,
        record: &OwnedLinks,
    ) -> io::Result<BTreeMap<PathBuf, FileIdentity>> {
        let mut owned = BTreeMap::new();
        for (path, target) in self.removal_links() {
            let relative = relative_target(
                path.parent().ok_or(io::ErrorKind::InvalidInput)?,
                &target.path,
            );
            if record.target(&portable_path(path)) != Some(portable_path(&relative).as_str()) {
                continue;
            }
            let parent = match root.open_parent(path) {
                Ok(parent) => parent,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(output_error(path, error)),
            };
            let link = Link::new(root, parent.as_ref().unwrap_or(&root.handle), path, target)?;
            match link.matching(&relative) {
                Ok(Some(identity)) => {
                    owned.insert(path.to_path_buf(), identity);
                }
                Ok(None) => {}
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(output_error(path, error)),
            }
        }
        Ok(owned)
    }

    /// Remove links proven owned at capture, checking both the target from this
    /// layout and the leaf identity and length from the journal.
    ///
    /// # Errors
    /// The first mismatch or I/O error, after trying the other owned links.
    pub fn remove_journaled_links(
        &self,
        root: &SaveDirectory,
        expected: impl Fn(&Path) -> Option<RemovalEvidence>,
        attempt: RemovalAttempt,
    ) -> io::Result<()> {
        let mut first_error = None;
        for (path, target) in self.removal_links() {
            if let Some(evidence) = expected(path)
                && let Err(error) = remove_symlink(
                    root,
                    path,
                    target,
                    evidence.identity,
                    Some((evidence, attempt)),
                )
            {
                first_error.get_or_insert_with(|| output_error(path, error));
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    fn removal_links(&self) -> impl Iterator<Item = (&Path, &SymlinkTarget)> {
        self.symlinks.targets.iter().filter_map(|(&index, target)| {
            target
                .as_ref()
                .filter(|_| self.symlinks.reserves(index))
                .map(|target| (self.files()[index].path.as_path(), target))
        })
    }
}

impl PreparedLayout {
    fn create_symlink(
        &self,
        index: usize,
        path: &Path,
        target: &SymlinkTarget,
        creation: &mut CreationState,
    ) -> io::Result<bool> {
        verify_target(&self.root, target)?;
        let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
        let relative = relative_target(parent, &target.path);
        self.root.sync_new_root_parents()?;
        self.root
            .with_created_parent(path, &mut creation.directories, |chain, _| {
                let link = Link::new(&self.root, chain.last(), path, target)?;
                let (identity, created) = link.create(&relative)?;
                if created {
                    creation.symlinks.insert(index, identity);
                }
                if creation.symlinks.get(&index) == Some(&identity) {
                    for (dir, relative) in chain.directories(parent) {
                        Directory::new(dir, &self.root, relative).sync()?;
                    }
                }
                Ok(created)
            })
    }

    fn remove_symlinks(&self) -> (SymlinkRemoval, Option<io::Error>) {
        let mut creation = self.creation.lock().unwrap_or_else(PoisonError::into_inner);
        let mut result = SymlinkRemoval::default();
        let mut first_error = None;
        // A snapshot: a link that fails stays owned and must not block the others.
        let owned: Vec<_> = creation.symlinks.iter().map(|(&i, &id)| (i, id)).collect();
        for (index, identity) in owned {
            match self.remove_symlink(index, identity) {
                Ok(removed) => {
                    result.removed += usize::from(removed);
                    creation.symlinks.remove(&index);
                }
                Err(error) => {
                    result.failed += 1;
                    let path = &self.layout.files()[index].path;
                    first_error.get_or_insert_with(|| output_error(path, error));
                }
            }
        }
        (result, first_error)
    }

    fn remove_symlink(&self, index: usize, identity: super::FileIdentity) -> io::Result<bool> {
        let path = &self.layout.files()[index].path;
        let target = self.layout.symlinks.targets[&index]
            .as_ref()
            .ok_or(io::ErrorKind::InvalidInput)?;
        remove_symlink(&self.root, path, target, identity, None)
    }
}

fn remove_symlink(
    root: &SaveDirectory,
    path: &Path,
    target: &SymlinkTarget,
    identity: FileIdentity,
    evidence: Option<(RemovalEvidence, RemovalAttempt)>,
) -> io::Result<bool> {
    let parent = match root.open_parent(path) {
        Ok(parent) => parent,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(err),
    };
    let parent = parent.as_ref().unwrap_or(&root.handle);
    let link = Link::new(root, parent, path, target)?;
    let relative = relative_target(
        path.parent().ok_or(io::ErrorKind::InvalidInput)?,
        &target.path,
    );
    let removed = match link.matching(&relative)? {
        Some(found) if found == identity => {
            if let Some((evidence, attempt)) = evidence {
                let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
                let guards = mutation_guards(&[(root, Some(path))])?;
                let (result, outcome) =
                    match platform::remove_payload(parent, name, Some(evidence), attempt) {
                        Ok(removed) => (Ok(removed), OutputMutationOutcome::Applied),
                        Err(error) => (Err(error.error), error.outcome),
                    };
                guards.finish_result(outcome, result)?
            } else {
                link.remove()?;
                true
            }
        }
        Some(_) => return Err(reservation_changed()),
        None => false,
    };
    link.directory.sync()?;
    Ok(removed)
}

#[cfg(test)]
mod tests;
