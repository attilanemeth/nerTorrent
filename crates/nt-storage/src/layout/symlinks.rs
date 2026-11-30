use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};

use nt_metainfo::Metainfo;
use nt_metainfo::path::{find_conflict, is_sanitized_component};

use super::{LayoutError, StorageLayout};

/// Whether bound storage may materialize validated BEP 47 links.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum SymlinkPolicy {
    /// Leave links virtual (the default).
    #[default]
    Skip,
    /// Reserve link paths and allow explicit creation. Windows skips new links
    /// when the operating system denies the symlink creation privilege.
    Create,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct Symlinks {
    pub(crate) policy: SymlinkPolicy,
    // Indexed by the byte layout, which can contain synthetic padding.
    pub(crate) targets: BTreeMap<usize, Option<SymlinkTarget>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SymlinkTarget {
    pub(crate) path: PathBuf,
    pub(crate) is_directory: bool,
}

impl Symlinks {
    pub(crate) fn reserves(&self, index: usize) -> bool {
        self.policy == SymlinkPolicy::Create
            && self.targets.get(&index).is_some_and(Option::is_some)
    }
}

impl StorageLayout {
    /// Attach BEP 47 entries before preparing bound output reservations.
    ///
    /// `torrent_root` is relative to the save directory. For the usual
    /// multi-file layout this is the torrent name. Use an empty path for a
    /// layout whose entries are directly relative to the save directory.
    /// Each link must already have a virtual zero-length entry in the layout
    /// at its metainfo path. Synthetic padding may appear between entries.
    ///
    /// [`SymlinkPolicy::Create`] includes usable links in
    /// [`crate::bound::PreparedLayout::keys`]. After payload setup, call
    /// [`crate::bound::BoundFileStorage::create_symlinks`] on a disk worker.
    ///
    /// # Errors
    /// Returns an error for an unsafe path, a link or target that does not
    /// match the storage layout, or conflicting reserved output paths.
    pub fn with_symlinks(
        mut self,
        policy: SymlinkPolicy,
        metainfo: &Metainfo,
        torrent_root: &Path,
    ) -> Result<Self, LayoutError> {
        if !torrent_root.components().all(|component| {
            matches!(component, Component::Normal(name) if name.to_str().is_some_and(is_sanitized_component))
        }) {
            return Err(LayoutError::UnsafePath(torrent_root.to_owned()));
        }
        let entries: BTreeMap<_, _> = self
            .files()
            .iter()
            .enumerate()
            .filter(|(_, file)| file.pad && file.length == 0)
            .map(|(index, file)| (file.path.as_path(), index))
            .collect();
        let payloads: BTreeSet<_> = self
            .files()
            .iter()
            .filter(|file| !file.pad)
            .map(|file| file.path.as_path())
            .collect();
        let mut targets = BTreeMap::new();
        for entry in metainfo.files.iter().filter(|entry| entry.is_symlink()) {
            let path = join_components(torrent_root, &entry.path)?;
            let index = entries
                .get(path.as_path())
                .copied()
                .ok_or_else(|| LayoutError::InvalidSymlink(path.clone()))?;
            let target = if let Some(components) = &entry.symlink_target {
                let target = join_components(torrent_root, components)?;
                let payload = payloads
                    .range(target.as_path()..)
                    .next()
                    .filter(|path| path.starts_with(&target))
                    .ok_or_else(|| LayoutError::InvalidSymlink(target.clone()))?;
                Some(SymlinkTarget {
                    is_directory: *payload != target,
                    path: target,
                })
            } else {
                None
            };
            if targets.insert(index, target).is_some() {
                return Err(LayoutError::InvalidSymlink(path));
            }
        }
        let symlinks = Symlinks { policy, targets };
        let paths: Vec<_> = self
            .files()
            .iter()
            .enumerate()
            .filter(|(index, file)| !file.pad || symlinks.reserves(*index))
            .map(|(_, file)| &file.path)
            .collect();
        let components: Vec<Vec<_>> = paths
            .iter()
            .map(|path| {
                path.components()
                    .filter_map(|part| part.as_os_str().to_str())
                    .collect()
            })
            .collect();
        if let Some((first, second)) = find_conflict(&components) {
            return Err(LayoutError::PathConflict {
                first: paths[first].clone(),
                second: paths[second].clone(),
            });
        }
        self.symlinks = symlinks;
        Ok(self)
    }
}

fn join_components(root: &Path, components: &[String]) -> Result<PathBuf, LayoutError> {
    if components.is_empty() || !components.iter().all(|part| is_sanitized_component(part)) {
        return Err(LayoutError::InvalidSymlink(root.to_owned()));
    }
    let mut path = root.to_owned();
    path.extend(components);
    Ok(path)
}
