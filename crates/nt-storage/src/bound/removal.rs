use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::PoisonError;
use std::time::{SystemTime, UNIX_EPOCH};

use super::directory::Directory;
use super::mutation::{mutation_guards, outcome_for_result};
use super::{
    BoundFileStorage, CreatedDirectory, FileIdentity, OutputMutationOutcome, SaveDirectory,
    platform, reservation_changed,
};
use nt_metainfo::path::is_sanitized_component;

/// The kind of filesystem entry observed without following links.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemovalKind {
    /// A regular payload.
    File,
    /// A symlink, including a dangling link.
    Symlink,
    /// A Windows directory symlink.
    DirectorySymlink,
    /// The save directory itself.
    Directory,
}

/// How much identity evidence is required for a journaled deletion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemovalAttempt {
    /// The first attempt in the process that captured the evidence.
    Live,
    /// Recovery can encounter recycled filesystem IDs.
    Replay,
}

/// Durable evidence of the object named at capture time. Directory length is
/// omitted because it changes as its children are removed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RemovalEvidence {
    pub(super) identity: FileIdentity,
    /// The no-follow entry type.
    pub kind: RemovalKind,
    /// Observed length in bytes, or zero for a directory.
    pub len: u64,
    pub(super) created: Option<SystemTime>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    generation: Option<u64>,
}

impl RemovalEvidence {
    pub(super) fn new(
        identity: FileIdentity,
        kind: RemovalKind,
        len: u64,
        created: Option<SystemTime>,
        generation: Option<u64>,
    ) -> io::Result<Self> {
        let evidence = Self {
            identity,
            kind,
            len,
            created: created.filter(|time| *time > UNIX_EPOCH),
            generation: generation.filter(|&generation| generation != 0),
        };
        if !evidence.is_usable() {
            return Err(io::Error::other("filesystem entry has no usable identity"));
        }
        Ok(evidence)
    }

    /// Whether the serialized identity and type are usable on this platform.
    #[must_use]
    pub fn is_usable(self) -> bool {
        self.identity.index != 0
            && (self.kind != RemovalKind::DirectorySymlink || cfg!(windows))
            && (self.kind != RemovalKind::Directory || self.len == 0)
    }

    /// Whether this entry has the identity held by live storage.
    #[must_use]
    pub fn matches_identity(self, identity: FileIdentity) -> bool {
        self.identity == identity
    }

    pub(super) fn verify(self, current: Self, attempt: RemovalAttempt) -> io::Result<()> {
        let matches_incarnation = match (self.created, self.generation) {
            (Some(created), _) => current.created == Some(created),
            (None, Some(generation)) if generation != 0 => current.generation == Some(generation),
            _ if attempt == RemovalAttempt::Live => true,
            _ => {
                return Err(io::Error::other(
                    "pending deletion has no birth time or filesystem generation",
                ));
            }
        };
        if self.identity == current.identity
            && self.kind == current.kind
            && self.len == current.len
            && matches_incarnation
        {
            Ok(())
        } else {
            Err(reservation_changed())
        }
    }
}

fn checked_name(path: &Path) -> io::Result<&OsStr> {
    let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
    if !path.components().all(|part| {
        matches!(part, Component::Normal(name) if name.to_str().is_some_and(is_sanitized_component))
    }) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(name)
}

/// Ownership evidence for a payload directory: its relative path, volume and
/// file identity, and birth time. The birth time guards against reused filesystem IDs.
pub type OwnedDirectory = (PathBuf, [u64; 2], SystemTime);

fn directory_evidence(path: &Path, directory: CreatedDirectory) -> Option<OwnedDirectory> {
    let created = directory.created.filter(|time| *time >= UNIX_EPOCH)?;
    Some((
        path.to_path_buf(),
        [directory.identity.volume, directory.identity.index],
        created,
    ))
}

impl SaveDirectory {
    /// The bound root's identity. Call on a disk worker.
    ///
    /// # Errors
    /// The root cannot be inspected or its identity is unusable.
    pub fn removal_evidence(&self) -> io::Result<RemovalEvidence> {
        self.check_payload_parent(Path::new(""), &self.handle)?;
        let directory = CreatedDirectory::of(&self.handle)?;
        RemovalEvidence::new(
            directory.identity,
            RemovalKind::Directory,
            0,
            directory.created,
            platform::directory_generation(&self.handle),
        )
    }

    /// Verify that this bound root matches the deletion journal.
    ///
    /// # Errors
    /// The root is unavailable or has changed.
    pub fn verify_removal_root(
        &self,
        evidence: RemovalEvidence,
        attempt: RemovalAttempt,
    ) -> io::Result<()> {
        evidence.verify(self.removal_evidence()?, attempt)
    }

    /// Capture a relative leaf, including a dangling symlink. A missing leaf or
    /// parent is recorded as absent. Call on a disk worker.
    ///
    /// # Errors
    /// An unsafe path, unusable entry type or identity, or a filesystem failure.
    pub fn removal_entry_evidence(&self, path: &Path) -> io::Result<Option<RemovalEvidence>> {
        let name = checked_name(path)?;
        let relative = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
        let (parent, depth) = self.existing_directory(relative)?;
        let parent = parent.as_ref().unwrap_or(&self.handle);
        if depth != relative.components().count() {
            let ancestor = relative.components().take(depth).collect::<PathBuf>();
            self.check_payload_parent(&ancestor, parent)?;
            return Ok(None);
        }
        self.check_payload_parent(relative, parent)?;
        platform::entry_evidence(parent, name)
    }

    /// Snapshot the identity of a relative payload directory for empty
    /// directory pruning. Call on a disk worker.
    ///
    /// # Errors
    /// An invalid component, a symlink, or a filesystem failure.
    pub fn payload_directory_evidence(&self, path: &Path) -> io::Result<Option<OwnedDirectory>> {
        if path.as_os_str().is_empty() || !path.components().all(|part| {
            matches!(part, Component::Normal(name) if name.to_str().is_some_and(is_sanitized_component))
        }) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let (directory, depth) = self.existing_directory(path)?;
        let Some(directory) = directory.filter(|_| depth == path.components().count()) else {
            return Ok(None);
        };
        Ok(directory_evidence(path, CreatedDirectory::of(&directory)?))
    }
}

impl BoundFileStorage {
    /// Whether this live storage manages BEP 47 links in memory. A storage
    /// configured to skip links falls back to the saved ownership record.
    #[must_use]
    pub fn manages_symlinks(&self) -> bool {
        self.prepared.layout.symlinks.policy == super::SymlinkPolicy::Create
    }

    /// Resolve captured output paths against live reservations and link ownership.
    /// The returned values borrow the layout and are used on a disk worker.
    #[must_use]
    pub fn removal_reservations(&self) -> BTreeMap<&Path, (FileIdentity, RemovalKind)> {
        let creation = self
            .prepared
            .creation
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        self.prepared
            .layout
            .files()
            .iter()
            .zip(&self.prepared.keys)
            .enumerate()
            .filter_map(|(index, (_file, key))| {
                let reservation = creation
                    .symlinks
                    .get(&index)
                    .copied()
                    .map(|id| (id, RemovalKind::Symlink))
                    .or_else(|| {
                        key.as_ref()
                            .and_then(super::OutputPathKey::file_identity)
                            .map(|id| (id, RemovalKind::File))
                    })?;
                Some((self.prepared.physical_path(index), reservation))
            })
            .collect()
    }

    /// Snapshot the directories actually created by this storage. Call on a disk worker.
    /// Filesystems without a usable birth time cannot provide durable ownership evidence.
    #[must_use]
    pub fn owned_directories(&self) -> Vec<OwnedDirectory> {
        self.prepared
            .creation
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .directories
            .iter()
            .filter_map(|(path, dir)| directory_evidence(path, *dir))
            .collect()
    }
}

/// A payload deletion in one bound save directory. Batch the directory flushes so
/// several unlinks in the same directory need only one durability barrier.
#[derive(Debug)]
pub struct PayloadRemoval<'a> {
    root: &'a SaveDirectory,
    attempt: RemovalAttempt,
    owned: BTreeMap<&'a Path, ([u64; 2], SystemTime)>,
    changed: BTreeSet<PathBuf>,
}

impl<'a> PayloadRemoval<'a> {
    /// Starts a deletion pass. Only parents with matching ownership evidence may be pruned.
    #[must_use]
    pub fn new(
        root: &'a SaveDirectory,
        owned: &'a [OwnedDirectory],
        attempt: RemovalAttempt,
    ) -> Self {
        Self {
            root,
            attempt,
            owned: owned
                .iter()
                .map(|(path, id, created)| (path.as_path(), (*id, *created)))
                .collect(),
            changed: BTreeSet::new(),
        }
    }

    /// Delete a named payload without following links. With `unlink` false, only
    /// prune owned parents for a separately managed link. Missing entries are harmless.
    ///
    /// # Errors
    /// Returns an error for an unsafe path, a linked parent or a filesystem failure.
    pub fn remove(
        &mut self,
        path: &Path,
        expected: Option<RemovalEvidence>,
        unlink: bool,
    ) -> io::Result<()> {
        let name = checked_name(path)?;
        let mut relative = PathBuf::new();
        let mut names = Vec::new();
        let mut directories: Vec<std::fs::File> = Vec::new();
        for part in path
            .parent()
            .ok_or(io::ErrorKind::InvalidInput)?
            .components()
        {
            let parent = directories.last().unwrap_or(&self.root.handle);
            match platform::open_dir(parent, part.as_os_str()) {
                Ok(child) => {
                    directories.push(child);
                    names.push(part.as_os_str());
                    relative.push(part);
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => break,
                Err(error) => return Err(error),
            }
        }

        // Include absent entries: a previous attempt may have unlinked them and
        // failed to sync. If a parent is missing, sync its nearest existing ancestor.
        self.changed.insert(relative.clone());
        let parent = directories.last().unwrap_or(&self.root.handle);
        self.root.check_payload_parent(&relative, parent)?;
        if Some(relative.as_path()) == path.parent() {
            if unlink {
                let guards = mutation_guards(&[(self.root, Some(path))])?;
                let (result, outcome) =
                    match platform::remove_payload(parent, name, expected, self.attempt) {
                        Ok(removed) => (Ok(removed), OutputMutationOutcome::Applied),
                        Err(error) => (Err(error.error), error.outcome),
                    };
                guards.finish_result(outcome, result)?;
            } else if let Some(current) = platform::entry_evidence(parent, name)? {
                expected
                    .ok_or_else(reservation_changed)?
                    .verify(current, self.attempt)?;
            }
        }

        while let Some(name) = names.pop() {
            let Some(&(id, created)) = self.owned.get(relative.as_path()) else {
                break;
            };
            directories.pop();
            relative.pop();
            let parent = directories.last().unwrap_or(&self.root.handle);
            self.root.check_payload_parent(&relative, parent)?;
            let pruned = relative.join(name);
            match prune(self.root, parent, name, id, created, &pruned) {
                Ok(true) => {
                    self.changed.remove(&relative.join(name));
                    self.changed.insert(relative.clone());
                }
                Ok(false) => break,
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Flushes the affected directories before the pending deletion may be cleared.
    ///
    /// # Errors
    /// The first directory sync or open failure, after attempting all remaining directories.
    pub fn sync(self) -> io::Result<()> {
        self.sync_with(|directory, _| directory.sync())
    }

    fn sync_with(self, sync: impl Fn(Directory<'_>, &Path) -> io::Result<()>) -> io::Result<()> {
        let mut first_error = None;
        let mut synced = BTreeSet::new();
        for path in self.changed.iter().rev() {
            let result = (|| {
                // A directory may have been pruned by a later unlink, or removed
                // between attempts. Flush the surviving parent that names it.
                let (handle, depth) = self.root.existing_directory(path)?;
                let relative: PathBuf = path.components().take(depth).collect();
                if synced.insert(relative.clone()) {
                    let handle = handle.as_ref().unwrap_or(&self.root.handle);
                    self.root.check_payload_parent(&relative, handle)?;
                    sync(Directory::new(handle, self.root, &relative), &relative)?;
                }
                Ok(())
            })();
            if let Err(error) = result {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

fn prune(
    root: &SaveDirectory,
    parent: &std::fs::File,
    name: &OsStr,
    id: [u64; 2],
    created: SystemTime,
    path: &Path,
) -> io::Result<bool> {
    let child = match platform::open_dir(parent, name) {
        Ok(child) => child,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(true),
        Err(error) => return Err(error),
    };
    let dir = CreatedDirectory::of(&child)?;
    if [dir.identity.volume, dir.identity.index] != id || dir.created != Some(created) {
        return Ok(false);
    }
    let guards = mutation_guards(&[(root, Some(path))])?;
    let result = platform::remove_dir(parent, name);
    let outcome = outcome_for_result(
        &result,
        &[io::ErrorKind::NotFound, io::ErrorKind::DirectoryNotEmpty],
    );
    match guards.finish_result(outcome, result) {
        Err(error) if error.kind() == io::ErrorKind::DirectoryNotEmpty => Ok(false),
        result => missing_ok(result).map(|()| true),
    }
}

fn missing_ok(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::fs;

    use super::*;
    use crate::{LayoutFile, StorageLayout};

    #[test]
    fn replay_requires_a_matching_birth_time_or_generation() {
        let identity = FileIdentity {
            volume: 1,
            index: 2,
        };
        let observed = |created, generation| {
            RemovalEvidence::new(identity, RemovalKind::File, 1, created, generation).unwrap()
        };
        let no_discriminator = observed(None, None);
        let old_generation = observed(None, Some(41));
        let new_generation = observed(None, Some(42));
        let created = UNIX_EPOCH + std::time::Duration::from_secs(1);
        let birth_time = observed(Some(created), None);
        assert!(
            no_discriminator
                .verify(no_discriminator, RemovalAttempt::Live)
                .is_ok()
        );
        assert!(
            no_discriminator
                .verify(no_discriminator, RemovalAttempt::Replay)
                .is_err()
        );
        assert!(
            no_discriminator
                .verify(birth_time, RemovalAttempt::Replay)
                .is_err()
        );
        assert!(
            old_generation
                .verify(old_generation, RemovalAttempt::Replay)
                .is_ok()
        );
        assert!(
            old_generation
                .verify(new_generation, RemovalAttempt::Replay)
                .is_err()
        );
        assert!(
            birth_time
                .verify(birth_time, RemovalAttempt::Replay)
                .is_ok()
        );
        assert!(
            birth_time
                .verify(no_discriminator, RemovalAttempt::Replay)
                .is_err()
        );
    }

    #[test]
    fn flushes_each_payload_directory_after_unlink_and_retries_missing_entries() {
        let temp = tempfile::tempdir().unwrap();
        let data = temp.path().join("data");
        fs::create_dir(&data).unwrap();
        for name in ["one", "two"] {
            fs::write(data.join(name), b"payload").unwrap();
        }
        let root = SaveDirectory::open(temp.path()).unwrap();
        let paths = ["data/one", "data/two", "data/already-absent/three"].map(Path::new);
        let evidence = paths.map(|path| root.removal_entry_evidence(path).unwrap());
        for fail in [true, false] {
            let mut removal = PayloadRemoval::new(&root, &[], RemovalAttempt::Live);
            for (path, expected) in paths.into_iter().zip(evidence) {
                removal.remove(path, expected, true).unwrap();
            }
            let synced = RefCell::new(Vec::new());
            let result = removal.sync_with(|_, path| {
                assert!(fs::read_dir(&data).unwrap().next().is_none());
                synced.borrow_mut().push(path.to_path_buf());
                if fail {
                    Err(io::Error::other("injected sync failure"))
                } else {
                    Ok(())
                }
            });
            assert_eq!(result.is_err(), fail);
            assert_eq!(synced.into_inner(), [PathBuf::from("data")]);
        }
    }

    #[cfg(windows)]
    #[test]
    fn directory_symlink_removal_compares_the_reparse_entry_and_keeps_its_target() {
        use std::os::windows::fs::symlink_dir;

        let temp = tempfile::tempdir().unwrap();
        let target = temp.path().join("target");
        let link = temp.path().join("link");
        fs::create_dir(&target).unwrap();
        fs::write(target.join("keep"), b"keep").unwrap();
        match symlink_dir(&target, &link) {
            Err(error) if super::super::link::privilege_not_held(&error) => return,
            result => result.unwrap(),
        }
        let root = SaveDirectory::open(temp.path()).unwrap();
        let path = Path::new("link");
        let expected = root.removal_entry_evidence(path).unwrap().unwrap();
        assert_eq!(expected.kind, RemovalKind::DirectorySymlink);

        fs::rename(&link, temp.path().join("original-link")).unwrap();
        symlink_dir(&target, &link).unwrap();
        let mut removal = PayloadRemoval::new(&root, &[], RemovalAttempt::Live);
        assert!(removal.remove(path, Some(expected), true).is_err());
        assert_eq!(fs::read(link.join("keep")).unwrap(), b"keep");
        fs::remove_dir(&link).unwrap();
        fs::rename(temp.path().join("original-link"), &link).unwrap();
        removal.remove(path, Some(expected), true).unwrap();
        removal.sync().unwrap();
        assert_eq!(fs::read(target.join("keep")).unwrap(), b"keep");
    }

    #[test]
    fn prunes_owned_empty_parents_without_removing_preexisting_or_replaced_directories() {
        use crate::Storage;

        let temp = tempfile::tempdir().unwrap();
        let root = SaveDirectory::open(temp.path()).unwrap();
        fs::create_dir(temp.path().join("user")).unwrap();
        let file = |path: &str| LayoutFile {
            path: path.into(),
            length: 1,
            pad: false,
        };
        let layout =
            StorageLayout::new(vec![file("user/owned/file"), file("replaced/file")], 1).unwrap();
        let storage = BoundFileStorage::new(
            layout.output_path_keys_in(&root).unwrap(),
            Default::default(),
        );
        storage
            .write(
                nt_core::PieceIndex(0),
                0,
                &[bytes::Bytes::from_static(b"x")],
            )
            .unwrap();
        storage
            .write(
                nt_core::PieceIndex(1),
                0,
                &[bytes::Bytes::from_static(b"x")],
            )
            .unwrap();
        storage.flush().unwrap();
        let owned = storage.owned_directories();
        assert_eq!(owned.len(), 2);
        // A torrent's files are closed before its payload is removed. Windows also refuses to
        // rename a directory while a file under it is open.
        storage.close_handles();

        fs::rename(temp.path().join("replaced"), temp.path().join("old")).unwrap();
        fs::create_dir(temp.path().join("replaced")).unwrap();
        let mut removal = PayloadRemoval::new(&root, &owned, RemovalAttempt::Live);
        let path = Path::new("user/owned/file");
        removal
            .remove(path, root.removal_entry_evidence(path).unwrap(), true)
            .unwrap();
        removal
            .remove(Path::new("user/already-absent/file"), None, true)
            .unwrap();
        removal
            .remove(Path::new("replaced/file"), None, true)
            .unwrap();
        let synced = RefCell::new(Vec::new());
        removal
            .sync_with(|_, path| {
                assert!(!temp.path().join("user/owned").exists());
                synced.borrow_mut().push(path.to_path_buf());
                Ok(())
            })
            .unwrap();
        assert_eq!(
            synced.into_inner(),
            [PathBuf::from("user"), PathBuf::from("replaced")]
        );
        assert!(temp.path().join("user").is_dir());
        assert!(temp.path().join("replaced").is_dir());
        assert!(temp.path().join("old/file").exists());
    }
}
