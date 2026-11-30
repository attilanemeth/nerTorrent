//! Open or create a save root without following a link in an untrusted component.

use std::ffi::OsStr;
use std::fs::{self, File};
use std::io;
use std::path::{Component, Path};

use super::platform;

pub(crate) fn open_local(path: &Path, create: bool) -> io::Result<(File, usize)> {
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
        handle = open_child(&handle, name, &resolved, true)?.0;
    }
    Ok((handle, missing.len()))
}

pub(super) fn open_confined(
    path: &Path,
    allowed: &Path,
    create: bool,
) -> io::Result<(File, usize)> {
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
    let mut current = volume.to_path_buf();
    let mut handle = platform::open_root(volume)?;
    let mut created = 0;
    let tail = path.strip_prefix(volume).map_err(io::Error::other)?;
    for part in tail.components() {
        let Component::Normal(name) = part else {
            return Err(io::ErrorKind::InvalidInput.into());
        };
        current.push(name);
        let (child, new) = open_child(&handle, name, &current, create)?;
        handle = child;
        created = if new || created != 0 { created + 1 } else { 0 };
    }
    // Compare the pathname and the bound directory. Later payload opens are
    // relative to this handle and reject links at every descent.
    verify_directory(path, path, &handle)?;
    Ok((handle, created))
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

fn open_child(parent: &File, name: &OsStr, path: &Path, create: bool) -> io::Result<(File, bool)> {
    let open = || {
        let metadata = fs::symlink_metadata(path)?;
        if metadata.is_symlink() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "symbolic links are not allowed",
            ));
        }
        if !metadata.is_dir() {
            return Err(io::ErrorKind::NotADirectory.into());
        }
        platform::open_dir(parent, name)
    };
    let result = match open() {
        Err(error) if create && error.kind() == io::ErrorKind::NotFound => {
            let parent_path = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
            verify_directory(parent_path, parent_path, parent)?;
            let created = match platform::create_dir(parent, name) {
                Ok(()) => true,
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => false,
                Err(error) => return Err(error),
            };
            open().map(|handle| (handle, created))
        }
        result => result.map(|handle| (handle, false)),
    };
    result.map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("cannot use save directory component {path:?}: {error}"),
        )
    })
}
