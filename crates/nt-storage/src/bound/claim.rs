//! Read-only observations for library ownership checks.

use std::ffi::OsString;
use std::fs::File;
use std::io;
use std::path::{Component, Path, PathBuf};

use super::{FileIdentity, platform, root};
use crate::layout::key_component;

/// A read-only filesystem walk with a cache of the last existing parent chain.
/// Walk nearby paths together to reuse their directory lookups. Keep a probe
/// only for the duration of one ownership comparison, on a blocking worker.
#[derive(Debug, Default)]
pub struct ClaimProbe {
    volume: PathBuf,
    directories: Vec<Directory>,
    missing: Option<OsString>,
    ignore_inaccessible: bool,
}

#[derive(Debug)]
struct Directory {
    name: OsString,
    handle: File,
    identity: FileIdentity,
}

impl Directory {
    fn new(name: OsString, handle: File) -> io::Result<Self> {
        let identity = platform::directory_identity(&handle)?.for_claim()?;
        Ok(Self {
            name,
            handle,
            identity,
        })
    }
}

pub(super) enum EntryIdentity {
    Stable {
        id: FileIdentity,
        regular: bool,
    },
    #[cfg(any(target_vendor = "apple", target_os = "linux"))]
    FatFile(Option<OsString>),
}

/// Existing identities and the folded names still needed to reach an output.
/// An absent entry still has a destination relative to every verified ancestor.
#[derive(Debug)]
pub struct ClaimPath {
    directories: Vec<FileIdentity>,
    components: Vec<String>,
    entry: Option<FileIdentity>,
    regular_file_parent: Option<FileIdentity>,
    name_is_unresolved: bool,
}

impl ClaimPath {
    /// Stable leaf identity, including a symlink's own identity.
    #[must_use]
    pub fn entry(&self) -> Option<FileIdentity> {
        self.entry
    }

    /// Verified parent of an existing regular file on the same volume.
    #[must_use]
    pub fn regular_file_parent(&self) -> Option<FileIdentity> {
        self.regular_file_parent
    }

    /// Whether an existing FAT-family file had neither a stable inode nor a
    /// verified name. Only another regular file in its parent can be an alias.
    #[must_use]
    pub fn name_is_unresolved(&self) -> bool {
        self.name_is_unresolved
    }

    /// Each verified directory and the remaining folded names. A verified
    /// on-disk leaf name replaces the requested spelling. An existing
    /// whole-root claim also has a location with an empty suffix.
    pub fn locations(&self) -> impl Iterator<Item = (FileIdentity, &[String])> {
        self.directories
            .iter()
            .enumerate()
            .map(|(depth, &id)| (id, &self.components[depth..]))
    }
}

impl ClaimProbe {
    /// Keep observations of reachable ancestors when a Unix subtree cannot be
    /// inspected. Admission can still compare lexical claims independently.
    #[must_use]
    pub fn ignoring_inaccessible() -> Self {
        Self {
            ignore_inaccessible: true,
            ..Self::default()
        }
    }

    fn skip_error(&self, error: &io::Error) -> bool {
        error.kind() == io::ErrorKind::NotFound
            || (cfg!(unix)
                && self.ignore_inaccessible
                && error.kind() == io::ErrorKind::PermissionDenied)
    }

    /// Inspect an output using its original names. `None` claims the entire save root.
    /// Missing volumes have no directory identities. Missing parents leave an
    /// unresolved suffix and are never created.
    ///
    /// # Errors
    /// Returns an error for an invalid path, a linked directory, an unusable
    /// identity, or a filesystem failure other than a missing entry or an
    /// inaccessible Unix subtree when configured to skip it.
    pub fn observe(
        &mut self,
        save: &Path,
        allowed: &Path,
        relative: Option<&Path>,
    ) -> io::Result<ClaimPath> {
        self.observe_with(save, allowed, relative, platform::claim_entry_identity)
    }

    fn observe_with(
        &mut self,
        save: &Path,
        allowed: &Path,
        relative: Option<&Path>,
        identify_entry: impl FnOnce(&File, FileIdentity, &std::ffi::OsStr) -> io::Result<EntryIdentity>,
    ) -> io::Result<ClaimPath> {
        let (volume, tail) = root::confined_tail(save, allowed)?;
        if relative.is_some_and(|path| {
            path.as_os_str().is_empty()
                || path
                    .components()
                    .any(|part| !matches!(part, Component::Normal(_)))
        }) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        if self.volume != volume {
            let directory = platform::open_claim_root(volume)
                .and_then(|handle| Directory::new(OsString::new(), handle));
            self.directories = match directory {
                Ok(directory) => vec![directory],
                Err(error) if self.skip_error(&error) => Vec::new(),
                Err(error) => return Err(error),
            };
            self.volume = volume.to_path_buf();
            self.missing = None;
        }

        let components: Vec<_> = tail
            .components()
            .chain(relative.into_iter().flat_map(Path::components))
            .collect();
        let parent_depth = components.len() - usize::from(relative.is_some());
        let parents = &components[..parent_depth];
        let common = parents
            .iter()
            .zip(self.directories.iter().skip(1))
            .take_while(|(part, directory)| part.as_os_str() == directory.name)
            .count();
        if common + 1 < self.directories.len() {
            self.directories.truncate(common + 1);
            self.missing = None;
        }
        // Descent uses only the bound parent handle, preserving the original
        // spelling even when the filesystem offers another name for the directory.
        for part in &parents[common..] {
            let name = part.as_os_str();
            if self.missing.as_deref() == Some(name) {
                break;
            }
            let Some(parent) = self.directories.last() else {
                break;
            };
            match platform::open_claim_dir(&parent.handle, name) {
                Ok(handle) => {
                    self.directories
                        .push(Directory::new(name.to_owned(), handle)?);
                    self.missing = None;
                }
                Err(error) if self.skip_error(&error) => {
                    self.missing = Some(name.to_owned());
                    break;
                }
                Err(error) => return Err(error),
            }
        }
        let mut observed = ClaimPath {
            directories: self
                .directories
                .iter()
                .map(|directory| directory.identity)
                .collect(),
            components: components.iter().copied().map(key_component).collect(),
            entry: None,
            regular_file_parent: None,
            name_is_unresolved: false,
        };
        if let Some(part) = components.get(parent_depth)
            && self.directories.len() == parent_depth + 1
        {
            let parent = &self.directories[parent_depth];
            match identify_entry(&parent.handle, parent.identity, part.as_os_str()) {
                Ok(EntryIdentity::Stable { id, regular }) => {
                    observed.entry = Some(id.for_claim()?);
                    if regular && id.volume == parent.identity.volume {
                        observed.regular_file_parent = Some(parent.identity);
                    }
                }
                #[cfg(any(target_vendor = "apple", target_os = "linux"))]
                Ok(EntryIdentity::FatFile(name)) => {
                    observed.regular_file_parent = Some(parent.identity);
                    observed.name_is_unresolved = name.is_none();
                    if let Some(name) = name {
                        observed.components[parent_depth] = key_component(Component::Normal(&name));
                    }
                }
                Err(error) if self.skip_error(&error) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(observed)
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    #[cfg(any(target_vendor = "apple", target_os = "linux"))]
    #[test]
    fn unstable_fat_entries_keep_parent_and_verified_name() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let mut probe = ClaimProbe::default();
        let requested = Some(Path::new("alias"));
        let named = probe
            .observe_with(&root, &root, requested, |_, _, _| {
                Ok(EntryIdentity::FatFile(Some("Actual Name".into())))
            })
            .unwrap();
        let (parent, suffix) = named.locations().last().unwrap();
        assert_eq!(suffix, ["actual name"]);
        assert_eq!(named.entry(), None);
        assert_eq!(named.regular_file_parent(), Some(parent));
        assert!(!named.name_is_unresolved());

        let unnamed = probe
            .observe_with(&root, &root, requested, |_, _, _| {
                Ok(EntryIdentity::FatFile(None))
            })
            .unwrap();
        assert_eq!(unnamed.entry(), None);
        assert_eq!(unnamed.regular_file_parent(), Some(parent));
        assert!(unnamed.name_is_unresolved());

        let missing = probe.observe(&root, &root, requested).unwrap();
        assert_eq!(missing.regular_file_parent(), None);
        assert!(!missing.name_is_unresolved());
    }

    #[test]
    fn missing_save_root_and_leaf_keep_their_full_suffix() {
        let temp = tempfile::tempdir().unwrap();
        let allowed = temp.path().canonicalize().unwrap();
        let missing = allowed.join("missing").join("root");
        let mut probe = ClaimProbe::default();
        let existing = probe.observe(&allowed, &allowed, None).unwrap();
        let (id, suffix) = existing.locations().last().unwrap();
        assert!(suffix.is_empty());
        for name in ["file", "sibling"] {
            let observed = probe
                .observe(&missing, &allowed, Some(Path::new(name)))
                .unwrap();
            assert_eq!(observed.entry(), None);
            let (anchor, suffix) = observed.locations().last().unwrap();
            assert_eq!(anchor, id);
            assert_eq!(suffix, ["missing", "root", name]);
        }
        assert_eq!(fs::read_dir(allowed).unwrap().count(), 0);
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux"))]
    #[test]
    fn search_only_ancestors_still_provide_leaf_identity() {
        use std::os::unix::fs::PermissionsExt as _;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let ancestor = root.join("ancestor");
        fs::create_dir_all(ancestor.join("save")).unwrap();
        fs::write(ancestor.join("save/file"), b"payload").unwrap();
        let mut probe = ClaimProbe::default();
        let path = Path::new("ancestor/save/file");
        let expected = probe.observe(&root, &root, Some(path)).unwrap().entry();
        assert!(expected.is_some());

        let original = fs::metadata(&ancestor).unwrap().permissions();
        fs::set_permissions(&ancestor, fs::Permissions::from_mode(0o111)).unwrap();
        let observed = ClaimProbe::default().observe(&root, &root, Some(path));
        fs::set_permissions(&ancestor, original).unwrap();
        assert_eq!(observed.unwrap().entry(), expected);
    }

    #[cfg(unix)]
    #[test]
    fn inaccessible_subtree_keeps_lexical_suffix_and_does_not_hide_siblings() {
        use std::os::unix::fs::PermissionsExt as _;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let blocked = root.join("blocked");
        fs::create_dir(&blocked).unwrap();
        fs::write(blocked.join("file"), b"payload").unwrap();
        fs::write(root.join("sibling"), b"payload").unwrap();
        let mut probe = ClaimProbe::ignoring_inaccessible();
        let original = fs::metadata(&blocked).unwrap().permissions();
        fs::set_permissions(&blocked, fs::Permissions::from_mode(0o000)).unwrap();
        let path = Some(Path::new("blocked/file"));
        let strict = ClaimProbe::default().observe(&root, &root, path);
        let observed = probe.observe(&root, &root, path);
        let sibling = probe.observe(&root, &root, Some(Path::new("sibling")));
        fs::set_permissions(&blocked, original).unwrap();

        // A privileged runner can bypass Unix mode bits.
        if let Err(error) = strict {
            assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
            let observed = observed.unwrap();
            assert!(observed.entry().is_none());
            assert!(
                observed
                    .locations()
                    .any(|(_, suffix)| suffix == ["blocked", "file"])
            );
        }
        assert!(sibling.unwrap().entry().is_some());
    }

    #[cfg(unix)]
    #[test]
    fn symlink_leaves_are_observed_without_following_linked_parents() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        fs::create_dir(root.join("target")).unwrap();
        symlink("target", root.join("link")).unwrap();
        symlink("absent", root.join("dangling")).unwrap();
        let mut probe = ClaimProbe::ignoring_inaccessible();
        let mut observe = |name| probe.observe(&root, &root, Some(Path::new(name)));
        let target = observe("target").unwrap().entry().unwrap();
        let link = observe("link").unwrap().entry().unwrap();
        assert_ne!(target, link);
        assert!(observe("dangling").unwrap().entry().is_some());
        assert_ne!(
            observe("link/child").unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert_ne!(
            observe("dangling/child").unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
    }
}
