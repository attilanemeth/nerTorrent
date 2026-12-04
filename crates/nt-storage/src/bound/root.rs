//! Open or create a save root without following a link in an untrusted component.

use std::ffi::OsStr;
use std::fs::{self, File};
use std::io;
use std::path::{Component, Path};

use super::platform;

#[cfg(unix)]
pub(super) fn mount_root(
    path: &Path,
    device: u64,
    stat_device: impl Fn(&Path) -> io::Result<u64>,
) -> io::Result<&Path> {
    if stat_device(path)? != device {
        return Err(io::Error::other(
            "save directory changed devices while opening it",
        ));
    }
    let mut mount = path;
    for parent in path.ancestors().skip(1) {
        if stat_device(parent)? != device {
            break;
        }
        mount = parent;
    }
    Ok(mount)
}

pub(crate) fn open_local(path: &Path, create: bool) -> io::Result<(File, usize)> {
    open_local_checking_parent(path, create, &|_, _| Ok(()))
}

pub(super) fn open_local_checking_parent(
    path: &Path,
    create: bool,
    check_parent: &impl Fn(&Path, &File) -> io::Result<()>,
) -> io::Result<(File, usize)> {
    match platform::open_root(path) {
        Err(error) if create && error.kind() == io::ErrorKind::NotFound => {}
        result => {
            let handle = result?;
            #[cfg(windows)]
            platform::directory_identity(&handle)?;
            return Ok((handle, 0));
        }
    }

    let mut base = path;
    let mut missing = Vec::new();
    // A local caller chooses a trusted path. Allow pre-existing aliases above the
    // missing suffix (for example /var on macOS), then pin the existing ancestor.
    let (mut handle, mut resolved) = loop {
        let name = base.file_name().ok_or(io::ErrorKind::InvalidInput)?;
        missing.push(name);
        base = base.parent().ok_or(io::ErrorKind::InvalidInput)?;
        match base.canonicalize() {
            Ok(resolved) => break (platform::open_root(&resolved)?, resolved),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    };
    for name in missing.iter().rev() {
        resolved.push(name);
        handle = open_child(&handle, name, &resolved, true, check_parent)?.0;
    }
    Ok((handle, missing.len()))
}

pub(super) fn open_confined(
    path: &Path,
    allowed: &Path,
    create: bool,
    check_parent: &impl Fn(&Path, &File) -> io::Result<()>,
) -> io::Result<(File, usize)> {
    let (volume, tail) = confined_tail(path, allowed)?;
    let mut current = volume.to_path_buf();
    let mut handle = platform::open_root(volume)?;
    let mut created = 0;
    for part in tail.components() {
        let name = part.as_os_str();
        current.push(name);
        let (child, new) = open_child(&handle, name, &current, create, check_parent)?;
        handle = child;
        created = if new || created != 0 { created + 1 } else { 0 };
    }
    // Compare the pathname and the bound directory. Later payload opens are
    // relative to this handle and reject links at every descent.
    verify_directory(path, path, &handle)?;
    Ok((handle, created))
}

pub(super) fn confined_tail<'a>(
    path: &'a Path,
    allowed: &Path,
) -> io::Result<(&'a Path, &'a Path)> {
    if !path.is_absolute()
        || !allowed.is_absolute()
        || !path.starts_with(allowed)
        || path.components().any(|part| part == Component::ParentDir)
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "save directory is outside its recorded allowed root",
        ));
    }
    // Walk from the filesystem root. The allowed root itself might have been
    // missing at authorization time, or one of its parents might have changed.
    let volume = path.ancestors().last().ok_or(io::ErrorKind::InvalidInput)?;
    let tail = path.strip_prefix(volume).map_err(io::Error::other)?;
    if tail
        .components()
        .any(|part| !matches!(part, Component::Normal(_)))
    {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok((volume, tail))
}

pub(super) fn verify_directory(path: &Path, root: &Path, handle: &File) -> io::Result<()> {
    let resolved = path.canonicalize()?;
    if !resolved.starts_with(root)
        || platform::directory_identity(handle)?
            != platform::directory_identity(&platform::open_root(&resolved)?)?
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("save directory changed or resolved outside its recorded root: {path:?}"),
        ));
    }
    Ok(())
}

fn open_child(
    parent: &File,
    name: &OsStr,
    path: &Path,
    create: bool,
    check_parent: &impl Fn(&Path, &File) -> io::Result<()>,
) -> io::Result<(File, bool)> {
    let open = || {
        let metadata = fs::symlink_metadata(path)?;
        if metadata.is_symlink() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("symbolic links are not allowed in a save directory component: {path:?}"),
            ));
        }
        if !metadata.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::NotADirectory,
                format!("save directory component is not a directory: {path:?}"),
            ));
        }
        platform::open_dir(parent, name)
    };
    // Keep native error codes so callers can distinguish device loss from unsafe paths.
    match open() {
        Err(error) if create && error.kind() == io::ErrorKind::NotFound => {
            let parent_path = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
            verify_directory(parent_path, parent_path, parent)?;
            check_parent(parent_path, parent)?;
            let created = match platform::create_dir(parent, name) {
                Ok(()) => true,
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => false,
                Err(error) => return Err(error),
            };
            open().map(|handle| (handle, created))
        }
        result => result.map(|handle| (handle, false)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn confined_creation_checks_the_bound_parent_before_creating_a_directory() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let scope = temp.path().canonicalize()?;
        let missing = scope.join("missing");
        let save = missing.join("downloads");
        let check_parent = |path: &Path, handle: &File| {
            assert_eq!(path, scope);
            assert_eq!(
                platform::directory_identity(handle)?,
                platform::directory_identity(&platform::open_root(&scope)?)?,
            );
            Err(io::Error::other("save volume changed"))
        };

        let error = open_confined(&save, &scope, true, &check_parent).unwrap_err();
        assert_eq!(error.to_string(), "save volume changed");
        assert!(!missing.exists());
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn mount_binding_survives_device_renumbering_and_rejects_an_empty_mountpoint() -> io::Result<()>
    {
        let mount = Path::new("/media/torrents");
        let save = mount.join("downloads");
        let observed_root = |device, mounted| {
            mount_root(&save, device, |path| {
                Ok(if mounted && path.starts_with(mount) {
                    device
                } else {
                    1
                })
            })
        };
        let recorded = observed_root(42, true)?;
        assert_eq!(recorded, mount);
        assert_eq!(observed_root(99, true)?, recorded);
        let leftover = observed_root(1, false)?;
        assert_eq!(leftover, Path::new("/"));
        assert_ne!(leftover, recorded);
        Ok(())
    }
}
