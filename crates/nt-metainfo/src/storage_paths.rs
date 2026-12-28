use std::collections::{BTreeSet, HashMap};

use crate::path::{component_key, find_conflict, is_sanitized_component};
use crate::{MAX_NAME_BYTES, MAX_PATH_COMPONENTS, MAX_PATH_DEPTH, Metainfo};

/// Maximum number of local file or directory mappings per torrent.
pub const MAX_STORAGE_PATH_MAPPINGS: usize = 4096;
/// Maximum combined UTF-8 bytes of mapping sources and destinations.
pub const MAX_STORAGE_PATH_MAPPING_BYTES: usize = 1024 * 1024;

/// A local mapping could not be applied without changing or ambiguously addressing payloads.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoragePathMappingError {
    /// A source or destination is not a portable, relative slash-separated path.
    #[error("local path must be a portable relative path: {0:?}")]
    UnsafePath(String),
    /// Two mappings have the same original source.
    #[error("duplicate local path mapping source: {0:?}")]
    DuplicateSource(String),
    /// A source names neither an original file nor an original directory.
    #[error("local path mapping source does not exist: {0:?}")]
    MissingSource(String),
    /// A mapping includes a padding or symlink entry.
    #[error("local path mapping includes a padding or symlink entry: {0:?}")]
    UnsupportedEntry(String),
    /// Moving a symlink target would require rewriting BEP 47 semantics.
    #[error("local path mapping affects a symlink target: {0:?}")]
    SymlinkTarget(String),
    /// Two effective paths alias or overlap as a file and directory.
    #[error("conflicting local paths: {first:?} and {second:?}")]
    Conflict {
        /// First conflicting effective path.
        first: String,
        /// Second conflicting effective path.
        second: String,
    },
    /// Input or expanded paths exceed a resource budget.
    #[error("local path mapping exceeds limit: {0}")]
    Limit(&'static str),
}

impl Metainfo {
    /// Replace local file and directory mappings before binding storage.
    ///
    /// Sources use parsed, sanitized original paths relative to the torrent root
    /// (a single-file source is its original filename).
    /// The longest matching original component prefix wins; destinations
    /// are never remapped. An empty list resets the mapping. The multi-file root
    /// override is independent. Metadata, identity and piece geometry are unchanged.
    ///
    /// # Errors
    /// Rejects unsafe, missing or duplicate sources, conflicting outputs, excessive
    /// paths, and mappings affecting padding, symlinks or symlink targets.
    /// Validation is atomic: an error preserves the previous mappings.
    pub fn set_storage_path_mappings(
        &mut self,
        mappings: Vec<(String, String)>,
    ) -> Result<(), StoragePathMappingError> {
        if mappings.is_empty() {
            self.storage_paths = None;
            return Ok(());
        }
        let paths = mapped_paths(self, mappings)?;
        self.storage_paths = Some(paths);
        Ok(())
    }

    /// Effective local components relative to the torrent root.
    /// For single-file torrents this is relative to the save directory.
    ///
    /// # Panics
    /// Panics if `index` is not a file index.
    #[must_use]
    pub fn storage_relative_path(&self, index: usize) -> &[String] {
        self.storage_paths
            .as_ref()
            .map_or_else(|| self.files[index].path.as_slice(), |paths| &paths[index])
    }

    /// Full effective local path relative to the save directory, including the
    /// independent storage root for multi-file torrents.
    ///
    /// # Panics
    /// Panics if `index` is not a file index.
    #[must_use]
    pub fn storage_file_path(&self, index: usize) -> Vec<String> {
        let relative = self.storage_relative_path(index);
        let mut path = Vec::with_capacity(relative.len() + usize::from(!self.is_single_file()));
        if !self.is_single_file() {
            path.push(self.storage_root_name().to_owned());
        }
        path.extend_from_slice(relative);
        path
    }
}

struct Mapping {
    destination: Vec<String>,
    matched: bool,
}

fn mapped_paths(
    meta: &Metainfo,
    mappings: Vec<(String, String)>,
) -> Result<Vec<Vec<String>>, StoragePathMappingError> {
    use StoragePathMappingError as Error;
    if mappings.len() > MAX_STORAGE_PATH_MAPPINGS {
        return Err(Error::Limit("mapping count"));
    }
    let bytes = mappings.iter().fold(0usize, |total, (from, to)| {
        total.saturating_add(from.len()).saturating_add(to.len())
    });
    if bytes > MAX_STORAGE_PATH_MAPPING_BYTES {
        return Err(Error::Limit("mapping bytes"));
    }
    let mut by_source = HashMap::with_capacity(mappings.len());
    for (from, to) in mappings {
        let source = parse_path(&from)?;
        let destination = parse_path(&to)?;
        if by_source
            .insert(
                source,
                Mapping {
                    destination,
                    matched: false,
                },
            )
            .is_some()
        {
            return Err(Error::DuplicateSource(from));
        }
    }
    // Protect both files and directories named by valid links. Caseless keys also
    // catch new destinations entering these directories on portable filesystems.
    let targets: BTreeSet<Vec<String>> = meta
        .files
        .iter()
        .filter_map(|file| file.symlink_target.as_ref())
        .map(|path| path.iter().map(|part| component_key(part)).collect())
        .collect();
    let special: BTreeSet<Vec<String>> = meta
        .files
        .iter()
        .filter(|file| file.pad || file.is_symlink())
        .map(|file| file.path.iter().map(|part| component_key(part)).collect())
        .collect();
    let mut paths = Vec::with_capacity(meta.files.len());
    let (mut name_bytes, mut components) = (meta.name.len(), 0usize);
    for file in &meta.files {
        let mut best = None;
        for depth in 1..=file.path.len() {
            if let Some(mapping) = by_source.get_mut(&file.path[..depth]) {
                if file.pad || file.is_symlink() {
                    return Err(Error::UnsupportedEntry(file.path.join("/")));
                }
                mapping.matched = true;
                best = Some(depth);
            }
        }
        let path = if let Some(depth) = best {
            let destination = &by_source[&file.path[..depth]].destination;
            let tail = &file.path[depth..];
            if destination.len() + tail.len() > MAX_PATH_DEPTH {
                return Err(Error::Limit("expanded path depth"));
            }
            destination.iter().chain(tail).cloned().collect::<Vec<_>>()
        } else {
            file.path.clone()
        };
        if path != file.path && overlaps_target(&special, &path) {
            return Err(Error::UnsupportedEntry(path.join("/")));
        }
        if path != file.path
            && (overlaps_target(&targets, &file.path) || overlaps_target(&targets, &path))
        {
            return Err(Error::SymlinkTarget(file.path.join("/")));
        }
        name_bytes = name_bytes.saturating_add(path.iter().map(String::len).sum::<usize>());
        components = components.saturating_add(path.len());
        if name_bytes > MAX_NAME_BYTES || components > MAX_PATH_COMPONENTS {
            return Err(Error::Limit("expanded paths"));
        }
        paths.push(path);
    }
    if let Some(source) = by_source
        .iter()
        .filter(|(_, mapping)| !mapping.matched)
        .map(|(source, _)| source)
        .min()
    {
        return Err(Error::MissingSource(source.join("/")));
    }
    // Pad paths are virtual and may already overlap in valid wire metadata.
    let concrete: Vec<Vec<&str>> = paths
        .iter()
        .zip(&meta.files)
        .filter(|(_, file)| !file.pad || file.is_symlink())
        .map(|(path, _)| path.iter().map(String::as_str).collect())
        .collect();
    if let Some((first, second)) = find_conflict(&concrete) {
        return Err(Error::Conflict {
            first: concrete[first].join("/"),
            second: concrete[second].join("/"),
        });
    }
    Ok(paths)
}

fn parse_path(path: &str) -> Result<Vec<String>, StoragePathMappingError> {
    let parts: Vec<_> = path.split('/').collect();
    if parts.len() > MAX_PATH_DEPTH {
        return Err(StoragePathMappingError::Limit("mapping path depth"));
    }
    if !parts.iter().all(|part| is_sanitized_component(part)) {
        return Err(StoragePathMappingError::UnsafePath(path.to_owned()));
    }
    Ok(parts.into_iter().map(str::to_owned).collect())
}

fn overlaps_target(targets: &BTreeSet<Vec<String>>, path: &[String]) -> bool {
    if targets.is_empty() {
        return false;
    }
    let key: Vec<_> = path.iter().map(|part| component_key(part)).collect();
    (1..=key.len()).any(|depth| targets.contains(&key[..depth]))
        || targets
            .range(key.clone()..)
            .next()
            .is_some_and(|target| target.starts_with(&key))
}
