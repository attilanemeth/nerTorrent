use std::collections::{BTreeSet, HashMap};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError, RwLock};

use super::{
    Access, OutputPathKey, PreparedLayout, SaveDirectory, conflicting_outputs, output_error,
};
use crate::StorageLayout;

/// Append the incomplete-file suffix to the logical filename, including names
/// already ending in `.part` (which become `.part.part`).
#[must_use]
pub fn partial_file_path(logical: &Path) -> PathBuf {
    let mut name = logical.as_os_str().to_os_string();
    name.push(".part");
    PathBuf::from(name)
}

#[derive(Debug)]
pub(super) struct PartialPaths {
    pub(super) paths: Vec<PathBuf>,
    pub(super) keys: Vec<Option<OutputPathKey>>,
    pub(super) active: Vec<AtomicBool>,
    // Serializes physical-name transitions with opens and retains post-rename
    // directory barriers until a successful sync, independently of selection.
    pub(super) gate: RwLock<BTreeSet<usize>>,
    #[cfg(test)]
    fail_directory_sync: AtomicBool,
}

impl StorageLayout {
    /// Reserve both logical and incomplete names, adopting an existing `.part`
    /// only when its logical name is absent. New payloads use the incomplete name.
    /// Logical metainfo paths and piece offsets remain unchanged.
    ///
    /// # Errors
    /// Both variants exist, generated names collide, or a filesystem lookup fails.
    pub fn output_path_keys_in_partial(self, root: &SaveDirectory) -> io::Result<PreparedLayout> {
        let mut prepared = self.output_path_keys_in(root)?;
        let mut partial = PartialPaths {
            paths: Vec::with_capacity(prepared.keys.len()),
            keys: Vec::with_capacity(prepared.keys.len()),
            active: Vec::with_capacity(prepared.keys.len()),
            gate: RwLock::default(),
            #[cfg(test)]
            fail_directory_sync: AtomicBool::new(false),
        };
        for (index, file) in prepared.layout.files().iter().enumerate() {
            let path = partial_file_path(&file.path);
            let key = if file.pad {
                None
            } else {
                Some(
                    root.prepare_entry(&path, true)
                        .map_err(|e| output_error(&path, e))?,
                )
            };
            let canonical = prepared.keys[index]
                .as_ref()
                .and_then(OutputPathKey::file_identity);
            if canonical.is_some()
                && key
                    .as_ref()
                    .and_then(OutputPathKey::file_identity)
                    .is_some()
            {
                return Err(conflicting_outputs(&file.path, &path));
            }
            partial
                .active
                .push(AtomicBool::new(!file.pad && canonical.is_none()));
            partial.paths.push(path);
            partial.keys.push(key);
        }
        // Check before sharing identities between a file's two reservations.
        // Sorting detects both exact and file/directory conflicts in O(n log n).
        let mut entries: Vec<_> = prepared
            .keys
            .iter()
            .zip(prepared.layout.files())
            .filter_map(|(key, file)| key.as_ref().map(|key| (key, file.path.as_path())))
            .chain(
                partial
                    .keys
                    .iter()
                    .zip(&partial.paths)
                    .filter_map(|(key, path)| key.as_ref().map(|key| (key, path.as_path()))),
            )
            .collect();
        let mut identities = HashMap::new();
        for (key, path) in &entries {
            if let Some(identity) = key.file_identity()
                && let Some(first) = identities.insert(identity, *path)
            {
                return Err(conflicting_outputs(first, path));
            }
        }
        entries.sort_unstable_by_key(|(key, _)| &key.location.components);
        for pair in entries.windows(2) {
            if pair[1]
                .0
                .location
                .components
                .starts_with(&pair[0].0.location.components)
            {
                return Err(conflicting_outputs(pair[0].1, pair[1].1));
            }
        }
        entries.sort_unstable_by_key(|(key, _)| (key.location.anchor, key.location.tail()));
        for pair in entries.windows(2) {
            if pair[0].0.location.anchor == pair[1].0.location.anchor
                && pair[1]
                    .0
                    .location
                    .tail()
                    .starts_with(pair[0].0.location.tail())
            {
                return Err(conflicting_outputs(pair[0].1, pair[1].1));
            }
        }
        drop(entries);
        for (canonical, incomplete) in prepared.keys.iter_mut().zip(&mut partial.keys) {
            if let (Some(canonical), Some(incomplete)) = (canonical, incomplete) {
                if incomplete.file_identity().is_some() {
                    canonical.identity = Arc::clone(&incomplete.identity);
                } else {
                    incomplete.identity = Arc::clone(&canonical.identity);
                }
            }
        }
        prepared.partial = Some(partial);
        Ok(prepared)
    }
}

impl PreparedLayout {
    pub(super) fn check_alternate_absent(&self, index: usize) -> io::Result<()> {
        let Some(partial) = &self.partial else {
            return Ok(());
        };
        if self.layout.files()[index].pad {
            return Ok(());
        }
        let alternate = if partial.active[index].load(Ordering::Acquire) {
            &self.layout.files()[index].path
        } else {
            &partial.paths[index]
        };
        match self.root.open_file(alternate, Access::Inspect) {
            Ok(_) => Err(conflicting_outputs(self.physical_path(index), alternate)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }

    pub(super) fn physical_path(&self, index: usize) -> &Path {
        if let Some(partial) = &self.partial
            && partial.active[index].load(Ordering::Acquire)
        {
            return &partial.paths[index];
        }
        &self.layout.files()[index].path
    }

    pub(super) fn prepare_in(&self, root: &SaveDirectory) -> io::Result<Self> {
        if self.partial.is_some() {
            self.layout.clone().output_path_keys_in_partial(root)
        } else {
            self.layout.clone().output_path_keys_in(root)
        }
    }

    pub(super) fn publish_file(&self, index: usize) -> io::Result<()> {
        let Some(partial) = &self.partial else {
            return Ok(());
        };
        let mut pending = partial.gate.write().unwrap_or_else(PoisonError::into_inner);
        let logical = &self.layout.files()[index].path;
        let parent = self.root.open_parent(logical)?;
        let directory = super::directory::Directory::new(
            parent.as_ref().unwrap_or(&self.root.handle),
            &self.root,
            logical.parent().ok_or(io::ErrorKind::InvalidInput)?,
        );
        if partial.active[index].load(Ordering::Acquire) {
            let source = directory.entry(
                partial.paths[index]
                    .file_name()
                    .ok_or(io::ErrorKind::InvalidInput)?,
            );
            let (file, info) = source.open(Access::Inspect)?;
            let key = self.keys[index]
                .as_ref()
                .ok_or(io::ErrorKind::InvalidInput)?;
            let expected = key.file_identity();
            if Some(info.identity) != expected {
                let same_volume = expected.is_some_and(|id| id.volume == info.identity.volume);
                if !(same_volume && !super::platform::stable_file_index(&file)) {
                    return Err(super::reservation_changed());
                }
                key.identity.refresh(info.identity);
            }
            info.check_write()?;
            drop(file);
            source.rename_to(
                directory.entry(logical.file_name().ok_or(io::ErrorKind::InvalidInput)?),
                || {
                    pending.insert(index);
                    partial.active[index].store(false, Ordering::Release);
                },
            )?;
        }
        if pending.contains(&index) {
            partial.sync_directory(directory)?;
            pending.remove(&index);
        }
        Ok(())
    }

    pub(super) fn sync_publications(&self) -> io::Result<()> {
        let Some(partial) = &self.partial else {
            return Ok(());
        };
        let mut pending = partial.gate.write().unwrap_or_else(PoisonError::into_inner);
        while let Some(&index) = pending.first() {
            let logical = &self.layout.files()[index].path;
            let parent = self.root.open_parent(logical)?;
            let directory = super::directory::Directory::new(
                parent.as_ref().unwrap_or(&self.root.handle),
                &self.root,
                logical.parent().ok_or(io::ErrorKind::InvalidInput)?,
            );
            partial.sync_directory(directory)?;
            pending.remove(&index);
        }
        Ok(())
    }
}

impl PartialPaths {
    fn sync_directory(&self, directory: super::directory::Directory<'_>) -> io::Result<()> {
        #[cfg(test)]
        if self.fail_directory_sync.swap(false, Ordering::Relaxed) {
            return Err(io::Error::other(
                "injected publication directory sync failure",
            ));
        }
        directory.sync()
    }
}

#[cfg(test)]
mod tests;
