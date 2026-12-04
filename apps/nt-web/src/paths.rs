//! Save-path validation shared by remote interfaces.

use std::fmt;
use std::fs;
use std::io::{self, ErrorKind};
use std::path::{Component, MAIN_SEPARATOR_STR, Path, PathBuf};

use nt_engine::SavePathScope;

/// Why a requested save path cannot be used.
#[derive(Debug)]
pub enum PathError {
    /// The path is relative or lacks a Windows drive or share.
    NotAbsolute,
    /// A component cannot be used as a directory name.
    InvalidComponent,
    /// An existing prefix could not be resolved to a directory.
    Resolve(io::Error),
    /// The resolved path falls outside every allowed directory.
    OutsideAllowedDirs,
}

impl fmt::Display for PathError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotAbsolute => f.write_str("must be an absolute path"),
            Self::InvalidComponent => f.write_str("contains an invalid path component"),
            Self::Resolve(e) => write!(f, "cannot resolve directory: {e}"),
            Self::OutsideAllowedDirs => f.write_str("is outside [web] allowed_dirs"),
        }
    }
}

impl std::error::Error for PathError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Resolve(e) => Some(e),
            _ => None,
        }
    }
}

/// Checks that an absolute save path is at or below an allowed directory.
///
/// The normalized request must start with a configured root or its resolved spelling
/// before the request path is accessed. The longest existing prefix is then resolved
/// through symlinks and checked again. Missing subdirectories are allowed. Pass the
/// configured default directory as the sole root for an empty config list.
///
/// On success this returns the lexically normalized input, not the resolved path, so the
/// engine stores and reports back the directory the client sent (clients compare it with
/// what they sent). This function accesses the filesystem and should run on a blocking
/// thread.
///
/// # Errors
/// The save path is invalid, cannot be resolved, or has no matching allowed root. An
/// allowed root that cannot be resolved does not grant access.
pub fn allowed_path(allowed_dirs: &[PathBuf], path: &Path) -> Result<PathBuf, PathError> {
    authorize_path(allowed_dirs, path).map(|checked| checked.path)
}

/// A validated remote path, with its original spelling and durable storage scope.
#[derive(Debug)]
pub struct AuthorizedPath {
    /// Normalized path to report to clients.
    pub path: PathBuf,
    /// The canonical destination and allowed root at authorization time.
    pub scope: SavePathScope,
}

/// Validates a remote save path and records the deepest matching allowed root.
pub fn authorize_path(allowed_dirs: &[PathBuf], path: &Path) -> Result<AuthorizedPath, PathError> {
    authorize_directory(allowed_dirs, path, DirectoryTarget::Destination)
}

/// Returns the canonical path of the nearest existing directory for a remote request.
///
/// Applies the save-path checks and requires the existing directory itself to be within
/// an allowed root. Call on a blocking thread.
///
/// # Errors
/// The request is invalid, an existing prefix cannot be resolved, or the nearest
/// existing directory is outside every allowed root.
pub fn authorize_existing_ancestor(
    allowed_dirs: &[PathBuf],
    path: &Path,
) -> Result<PathBuf, PathError> {
    authorize_directory(allowed_dirs, path, DirectoryTarget::ExistingAncestor)
        .map(|checked| checked.scope.resolved_path)
}

#[derive(Clone, Copy)]
enum DirectoryTarget {
    Destination,
    ExistingAncestor,
}

fn authorize_directory(
    allowed_dirs: &[PathBuf],
    path: &Path,
    target: DirectoryTarget,
) -> Result<AuthorizedPath, PathError> {
    let normalized = normalize(path)?;
    let restricted_prefix = network_or_device_path(&normalized);
    let mut lexical_match = false;
    let mut resolved_roots = Vec::new();
    for root in allowed_dirs.iter().filter_map(|dir| normalize(dir).ok()) {
        // Resolving a trusted local root can yield a network path (e.g. a junction).
        // An explicit network or device spelling requires an explicit root of that kind.
        if restricted_prefix && !network_or_device_path(&root) {
            continue;
        }
        let matches_config = normalized.starts_with(&root);
        if let Ok(resolved_root) = resolve_directory(&root, DirectoryTarget::Destination) {
            lexical_match |= matches_config || normalized.starts_with(&resolved_root);
            resolved_roots.push(resolved_root);
        }
    }
    if !lexical_match {
        return Err(PathError::OutsideAllowedDirs);
    }
    let resolved = resolve_directory(&normalized, target)?;
    let allowed_root = resolved_roots
        .into_iter()
        .filter(|dir| resolved.starts_with(dir))
        .max_by_key(|dir| dir.components().count())
        .ok_or(PathError::OutsideAllowedDirs)?;
    Ok(AuthorizedPath {
        path: normalized,
        scope: SavePathScope {
            allowed_root,
            resolved_path: resolved,
        },
    })
}

#[cfg(windows)]
fn network_or_device_path(path: &Path) -> bool {
    use std::path::Prefix;

    matches!(
        path.components().next(),
        Some(Component::Prefix(prefix))
            if matches!(
                prefix.kind(),
                Prefix::UNC(..) | Prefix::VerbatimUNC(..) | Prefix::DeviceNS(_) | Prefix::Verbatim(_)
            )
    )
}

#[cfg(not(windows))]
fn network_or_device_path(_: &Path) -> bool {
    false
}

fn normalize(path: &Path) -> Result<PathBuf, PathError> {
    if !path.is_absolute() {
        return Err(PathError::NotAbsolute);
    }
    let mut normalized = PathBuf::new();
    let mut names = Vec::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                names.pop();
            }
            Component::Normal(name) => {
                // On Windows these can reparse as a drive prefix or separator when
                // a component is appended to the resolved prefix.
                if cfg!(windows)
                    && name
                        .as_encoded_bytes()
                        .iter()
                        .any(|b| matches!(b, b':' | b'/'))
                {
                    return Err(PathError::InvalidComponent);
                }
                names.push(name);
            }
            Component::Prefix(_) | Component::RootDir => normalized.push(component.as_os_str()),
        }
    }
    // The absolute root already ends in a separator. Append single names without
    // reparsing the whole path for each component (as Windows verbatim push does).
    for (index, name) in names.into_iter().enumerate() {
        if index > 0 {
            normalized.as_mut_os_string().push(MAIN_SEPARATOR_STR);
        }
        normalized.as_mut_os_string().push(name);
    }
    Ok(normalized)
}

fn resolve_directory(mut prefix: &Path, target: DirectoryTarget) -> Result<PathBuf, PathError> {
    let mut missing = Vec::new();
    loop {
        match fs::canonicalize(prefix) {
            Ok(mut resolved) => {
                if !fs::metadata(&resolved)
                    .map_err(PathError::Resolve)?
                    .is_dir()
                {
                    return Err(PathError::Resolve(ErrorKind::NotADirectory.into()));
                }
                if matches!(target, DirectoryTarget::Destination) {
                    resolved.extend(missing.into_iter().rev());
                }
                return Ok(resolved);
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {
                // A dangling symlink exists but cannot be canonicalized. Do not
                // mistake it for a missing component and append it unchecked.
                match fs::symlink_metadata(prefix) {
                    Err(e) if e.kind() == ErrorKind::NotFound => {}
                    Err(e) => return Err(PathError::Resolve(e)),
                    Ok(_) => return Err(PathError::Resolve(e)),
                }
                let (Some(parent), Some(name)) = (prefix.parent(), prefix.file_name()) else {
                    return Err(PathError::Resolve(e));
                };
                missing.push(name);
                prefix = parent;
            }
            Err(e) => return Err(PathError::Resolve(e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn directories() -> (tempfile::TempDir, [PathBuf; 1], PathBuf) {
        let temp = tempfile::tempdir().expect("temporary directory");
        let root = temp.path().join("data");
        let outside = temp.path().join("data2");
        fs::create_dir(&root).expect("allowed directory");
        fs::create_dir(&outside).expect("sibling directory");
        (temp, [root], outside)
    }

    #[test]
    fn accepts_root_and_existing_child() {
        let (_temp, roots, _) = directories();
        let child = roots[0].join("child");
        fs::create_dir(&child).expect("allowed child");
        for path in [&roots[0], &child] {
            assert_eq!(allowed_path(&roots, path).expect("allowed path"), *path);
        }
    }

    #[test]
    fn rejects_outside_and_lexical_escape() {
        let (_temp, roots, outside) = directories();
        for path in [outside, roots[0].join("missing/../../data2")] {
            assert!(matches!(
                allowed_path(&roots, &path),
                Err(PathError::OutsideAllowedDirs)
            ));
        }
    }

    #[test]
    fn outside_paths_have_the_same_error_regardless_of_file_type() {
        let (_temp, roots, outside) = directories();
        let file = outside.join("file");
        fs::write(&file, b"").expect("write outside file");
        for path in [
            outside.join("missing/child"),
            file.join("child"),
            file,
            outside,
        ] {
            assert!(matches!(
                allowed_path(&roots, &path),
                Err(PathError::OutsideAllowedDirs)
            ));
        }
    }

    #[test]
    fn accepts_missing_subdirectories_after_lexical_cleanup() {
        let (_temp, roots, _) = directories();
        assert_eq!(
            allowed_path(&roots, &roots[0].join("missing/.././new/deeper")).expect("allowed"),
            roots[0].join("new").join("deeper")
        );
    }

    #[test]
    fn existing_ancestor_requires_an_allowed_root_on_disk() {
        let (_temp, [root], _) = directories();
        let existing = root.join("downloads");
        fs::create_dir(&existing).unwrap();
        let missing_root = existing.join("missing");
        let requested = missing_root.join("child");
        assert!(matches!(
            authorize_existing_ancestor(std::slice::from_ref(&missing_root), &requested),
            Err(PathError::OutsideAllowedDirs)
        ));
        let canonical = existing.canonicalize().unwrap();
        assert_eq!(
            authorize_existing_ancestor(&[missing_root, root], &requested).unwrap(),
            canonical
        );
    }

    #[test]
    fn rejects_relative_path() {
        assert!(matches!(
            allowed_path(&[], Path::new("relative/path")),
            Err(PathError::NotAbsolute)
        ));
    }

    #[cfg(unix)]
    #[test]
    fn filesystem_root_allows_paths_on_unix() {
        let (_temp, _, outside) = directories();
        assert_eq!(
            allowed_path(&[PathBuf::from("/")], &outside).expect("allowed"),
            outside
        );
    }

    #[cfg(unix)]
    #[test]
    fn rejects_symlinked_prefix_escape_even_for_missing_children() {
        let (_temp, roots, outside) = directories();
        let link = roots[0].join("link");
        std::os::unix::fs::symlink(outside, &link).expect("symlink");
        for path in [link.clone(), link.join("missing/child")] {
            assert!(matches!(
                allowed_path(&roots, &path),
                Err(PathError::OutsideAllowedDirs)
            ));
            assert!(matches!(
                authorize_existing_ancestor(&roots, &path),
                Err(PathError::OutsideAllowedDirs)
            ));
        }
    }

    #[cfg(unix)]
    #[test]
    fn rejects_dangling_symlink_in_prefix() {
        let (_temp, roots, outside) = directories();
        let link = roots[0].join("dangling");
        std::os::unix::fs::symlink(outside.join("missing"), &link).expect("symlink");
        assert!(matches!(
            allowed_path(&roots, &link.join("child")),
            Err(PathError::Resolve(_))
        ));
    }

    #[cfg(unix)]
    #[test]
    fn resolves_symlinks_for_the_check_but_returns_the_input() {
        let (temp, roots, _) = directories();
        let alias = temp.path().join("alias");
        let child = roots[0].join("child");
        fs::create_dir(&child).expect("allowed child");
        std::os::unix::fs::symlink(&roots[0], &alias).expect("root symlink");
        std::os::unix::fs::symlink(&child, roots[0].join("link")).expect("child symlink");
        let requested = alias.join("link/new");
        assert_eq!(
            allowed_path(std::slice::from_ref(&alias), &requested).expect("allowed"),
            requested
        );
        assert!(matches!(
            allowed_path(&roots, &requested),
            Err(PathError::OutsideAllowedDirs)
        ));
        let resolved = roots[0].canonicalize().expect("canonical root").join("new");
        assert_eq!(
            allowed_path(&[alias], &resolved).expect("allowed"),
            resolved
        );
    }

    #[test]
    fn records_the_canonical_destination_and_matching_allowed_root() {
        let (_temp, roots, _) = directories();
        let canonical = roots[0].canonicalize().unwrap();
        let nested = roots[0].join("nested");
        let requested = nested.join("missing");
        let checked = authorize_path(&[roots[0].clone(), nested], &requested).unwrap();
        assert_eq!(checked.path, requested);
        assert_eq!(checked.scope.allowed_root, canonical.join("nested"));
        assert_eq!(
            checked.scope.resolved_path,
            canonical.join("nested").join("missing")
        );
    }

    #[cfg(windows)]
    #[test]
    fn unconfigured_network_and_device_paths_are_outside() {
        let (_temp, roots, _) = directories();
        for path in [
            r"\\localhost\unconfigured\child",
            r"\\?\UNC\localhost\unconfigured\child",
            r"\\.\NUL\child",
            r"\\?\GLOBALROOT\Device\Null\child",
        ] {
            assert!(matches!(
                allowed_path(&roots, Path::new(path)),
                Err(PathError::OutsideAllowedDirs)
            ));
        }
    }

    #[cfg(windows)]
    #[test]
    fn handles_windows_drive_paths() {
        assert_eq!(
            normalize(Path::new(r"C:\..\data\.\old\..\new")).expect("absolute path"),
            Path::new(r"C:\data\new")
        );
        assert_eq!(
            normalize(Path::new(r"\\?\C:\data\.\old\..\new")).expect("absolute path"),
            Path::new(r"\\?\C:\data\new")
        );
        for path in [r"C:data\new", r"\data\new"] {
            assert!(matches!(
                allowed_path(&[], Path::new(path)),
                Err(PathError::NotAbsolute)
            ));
        }
        assert!(matches!(
            normalize(Path::new(r"C:\data\D:other")),
            Err(PathError::InvalidComponent)
        ));
    }
}
