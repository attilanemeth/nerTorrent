use std::ffi::OsStr;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};

use super::{
    Access, CreatedDirectories, CreatedDirectory, FileInfo, SaveDirectory, platform,
    reservation_changed,
};

impl SaveDirectory {
    pub(super) fn create_file(
        &self,
        path: &Path,
        directories: &mut CreatedDirectories,
    ) -> io::Result<(File, FileInfo)> {
        self.with_created_parent(path, directories, |chain, name| {
            create_payload(chain.last(), name)
        })
    }

    pub(super) fn with_created_parent<T>(
        &self,
        path: &Path,
        directories: &mut CreatedDirectories,
        operation: impl FnOnce(&ParentChain<'_>, &OsStr) -> io::Result<T>,
    ) -> io::Result<T> {
        let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
        let parents = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
        let mut chain = ParentChain {
            root: &self.handle,
            children: Vec::new(),
        };
        let mut created = Vec::new();
        let mut relative = PathBuf::new();
        let result = (|| {
            for component in parents.components() {
                let name = component.as_os_str();
                let parent = chain.last();
                relative.push(name);
                let mut made = false;
                let child = match platform::open_dir(parent, name) {
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {
                        self.check_payload_parent(
                            relative.parent().ok_or(io::ErrorKind::InvalidInput)?,
                            parent,
                        )?;
                        match platform::create_dir(parent, name) {
                            Ok(()) => {
                                made = true;
                                created.push((chain.children.len(), name, relative.clone()));
                            }
                            // Another writer can create a shared parent first.
                            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                            Err(error) => return Err(error),
                        }
                        platform::open_dir(parent, name)?
                    }
                    result => result?,
                };
                if made {
                    directories.insert(relative.clone(), CreatedDirectory::of(&child)?);
                }
                chain.children.push(child);
            }
            self.check_payload_parent(parents, chain.last())?;
            operation(&chain, name)
        })();

        if result.is_err() {
            for (depth, name, relative) in created.into_iter().rev() {
                chain.children.truncate(depth);
                let removed = platform::remove_dir(chain.last(), name);
                if removed.is_ok() {
                    directories.remove(&relative);
                }
                remove_created(removed);
            }
        }
        result
    }
}

pub(super) struct ParentChain<'a> {
    root: &'a File,
    children: Vec<File>,
}

impl ParentChain<'_> {
    pub(super) fn last(&self) -> &File {
        self.children.last().unwrap_or(self.root)
    }

    pub(super) fn directories<'a>(
        &'a self,
        parent: &'a Path,
    ) -> impl Iterator<Item = (&'a File, &'a Path)> {
        self.children
            .iter()
            .rev()
            .chain(std::iter::once(self.root))
            .zip(parent.ancestors())
    }
}

fn create_payload(parent: &File, name: &OsStr) -> io::Result<(File, FileInfo)> {
    let file = platform::open_file(parent, name, Access::Create).map_err(|error| {
        if error.kind() == io::ErrorKind::AlreadyExists {
            reservation_changed()
        } else {
            error
        }
    })?;
    let info = platform::file_info(&file).and_then(|info| {
        info.check_write()?;
        Ok(info)
    });
    match info {
        Ok(info) => Ok((file, info)),
        Err(error) => {
            drop(file);
            remove_created(platform::remove_file(parent, name));
            Err(error)
        }
    }
}

fn remove_created(result: io::Result<()>) {
    if let Err(error) = result
        && !matches!(
            error.kind(),
            io::ErrorKind::NotFound | io::ErrorKind::DirectoryNotEmpty
        )
    {
        tracing::warn!(kind = ?error.kind(), "Could not remove an incomplete payload entry");
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    #[test]
    fn failed_creation_removes_only_new_parent_directories() {
        let temp = tempfile::tempdir().unwrap();
        let existing = temp.path().join("existing");
        fs::create_dir(&existing).unwrap();
        let root = SaveDirectory::open(temp.path()).unwrap();

        let mut directories = CreatedDirectories::new();
        let result = root.with_created_parent(
            Path::new("existing/new/deeper/payload"),
            &mut directories,
            |_, _| {
                assert!(existing.join("new/deeper").is_dir());
                Err::<(), _>(reservation_changed())
            },
        );
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidData);
        assert_eq!(fs::read_dir(existing).unwrap().count(), 0);
        assert!(directories.is_empty());
    }
}
