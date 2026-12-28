use std::ffi::OsStr;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};

use super::directory::Directory;
use super::mutation::mutation_guards;
use super::{
    Access, CreatedDirectories, CreatedDirectory, FileInfo, OutputMutationOutcome, SaveDirectory,
    platform, reservation_changed,
};

impl SaveDirectory {
    #[cfg(test)]
    pub(super) fn create_file(
        &self,
        path: &Path,
        directories: &mut CreatedDirectories,
    ) -> io::Result<(File, FileInfo)> {
        self.create_file_with_publication(path, directories, |_| {}, || {})
    }

    pub(super) fn create_file_with_publication(
        &self,
        path: &Path,
        directories: &mut CreatedDirectories,
        on_publication: impl FnOnce(&FileInfo),
        on_rollback: impl Fn(),
    ) -> io::Result<(File, FileInfo)> {
        self.create_file_synced_with_publication(
            path,
            directories,
            Self::sync_new_root_parents,
            |directory| directory.sync(),
            on_publication,
            on_rollback,
        )
    }

    #[cfg(test)]
    fn create_file_synced(
        &self,
        path: &Path,
        directories: &mut CreatedDirectories,
        sync_root_parents: impl FnOnce(&Self) -> io::Result<()>,
        sync_directory: impl FnMut(Directory<'_>) -> io::Result<()>,
    ) -> io::Result<(File, FileInfo)> {
        self.create_file_synced_with_publication(
            path,
            directories,
            sync_root_parents,
            sync_directory,
            |_| {},
            || {},
        )
    }

    pub(super) fn create_file_synced_with_publication(
        &self,
        path: &Path,
        directories: &mut CreatedDirectories,
        sync_root_parents: impl FnOnce(&Self) -> io::Result<()>,
        mut sync_directory: impl FnMut(Directory<'_>) -> io::Result<()>,
        on_publication: impl FnOnce(&FileInfo),
        on_rollback: impl Fn(),
    ) -> io::Result<(File, FileInfo)> {
        sync_root_parents(self)?;
        self.with_created_parent(path, directories, |chain, name| {
            let (file, info) =
                create_payload(self, chain.last(), name, path, on_publication, &on_rollback)?;
            let persist = (|| {
                file.sync_all()?;
                let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
                for (directory, relative) in chain.directories(parent) {
                    sync_directory(Directory::new(directory, self, relative))?;
                }
                Ok(())
            })();
            if let Err(error) = persist {
                // No payload write has been admitted yet. Leave no unreserved empty leaf
                // behind when its creation could not be made durable. Clear the early
                // identity publication before the tracked compensating unlink.
                on_rollback();
                drop(file);
                let directory = Directory::new(
                    chain.last(),
                    self,
                    path.parent().ok_or(io::ErrorKind::InvalidInput)?,
                );
                remove_created(directory.entry(name).remove());
                return Err(error);
            }
            Ok((file, info))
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
                        match create_dir_tracked(self, parent, name, &relative) {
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
                let removed = remove_dir_tracked(self, chain.last(), name, &relative);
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

fn create_payload(
    root: &SaveDirectory,
    parent: &File,
    name: &OsStr,
    path: &Path,
    on_publication: impl FnOnce(&FileInfo),
    on_rollback: &dyn Fn(),
) -> io::Result<(File, FileInfo)> {
    let directory = Directory::new(
        parent,
        root,
        path.parent().ok_or(io::ErrorKind::InvalidInput)?,
    );
    let (file, info) = directory
        .entry(name)
        .open_with_publication(Access::Create, on_publication)
        .map_err(|error| {
            if error.kind() == io::ErrorKind::AlreadyExists {
                reservation_changed()
            } else {
                error
            }
        })?;
    if let Err(error) = info.check_write() {
        on_rollback();
        drop(file);
        remove_created(directory.entry(name).remove());
        return Err(error);
    }
    Ok((file, info))
}

fn create_dir_tracked(
    root: &SaveDirectory,
    parent: &File,
    name: &OsStr,
    relative: &Path,
) -> io::Result<()> {
    let guards = mutation_guards(&[(root, Some(relative))])?;
    let result = platform::create_dir(parent, name);
    let outcome = if result.is_ok() {
        OutputMutationOutcome::Applied
    } else {
        OutputMutationOutcome::Uncertain
    };
    guards.finish_result(outcome, result)
}

fn remove_dir_tracked(
    root: &SaveDirectory,
    parent: &File,
    name: &OsStr,
    relative: &Path,
) -> io::Result<()> {
    let guards = mutation_guards(&[(root, Some(relative))])?;
    let result = platform::remove_dir(parent, name);
    let outcome = if result.is_ok() {
        OutputMutationOutcome::Applied
    } else {
        OutputMutationOutcome::Uncertain
    };
    guards.finish_result(outcome, result)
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

    #[test]
    fn creation_syncs_every_containing_directory_before_returning() {
        let temp = tempfile::tempdir().unwrap();
        let root = SaveDirectory::open(temp.path()).unwrap();
        let mut directories = CreatedDirectories::new();
        let mut synced = Vec::new();
        let (file, _) = root
            .create_file_synced(
                Path::new("one/two/payload"),
                &mut directories,
                SaveDirectory::sync_new_root_parents,
                |directory| {
                    synced.push(directory.identity()?);
                    directory.sync()
                },
            )
            .unwrap();
        assert_eq!(file.metadata().unwrap().len(), 0);
        assert_eq!(
            synced,
            ["one/two", "one", ""].map(|path| {
                SaveDirectory::open(temp.path().join(path))
                    .unwrap()
                    .identity
            })
        );
    }

    #[test]
    fn directory_sync_failure_cannot_publish_a_created_payload() {
        let temp = tempfile::tempdir().unwrap();
        fs::create_dir(temp.path().join("existing")).unwrap();
        fs::write(temp.path().join("existing/keep"), b"keep").unwrap();
        let root = SaveDirectory::open(temp.path()).unwrap();
        let mut directories = CreatedDirectories::new();
        let error = root
            .create_file_synced(
                Path::new("existing/new/payload"),
                &mut directories,
                SaveDirectory::sync_new_root_parents,
                |_| Err(io::Error::other("directory sync failed")),
            )
            .unwrap_err();
        assert_eq!(error.to_string(), "directory sync failed");
        assert!(!temp.path().join("existing/new").exists());
        assert_eq!(
            fs::read(temp.path().join("existing/keep")).unwrap(),
            b"keep"
        );
        assert!(directories.is_empty());
        root.create_file(Path::new("existing/new/payload"), &mut directories)
            .unwrap();
        assert!(temp.path().join("existing/new/payload").is_file());
    }

    #[test]
    fn new_root_parent_failure_prevents_payload_creation_and_can_be_retried() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("new/save");
        let root = SaveDirectory::open(&path).unwrap();
        let mut directories = CreatedDirectories::new();
        let error = root
            .create_file_synced(
                Path::new("nested/payload"),
                &mut directories,
                |root| {
                    assert_eq!(root.new_root_depth, 2);
                    Err(io::Error::other("root parent sync failed"))
                },
                |_| panic!("payload creation must wait for the root parents"),
            )
            .unwrap_err();
        assert_eq!(error.to_string(), "root parent sync failed");
        assert!(!path.join("nested").exists());
        root.create_file(Path::new("nested/payload"), &mut directories)
            .unwrap();
        assert!(path.join("nested/payload").is_file());
    }
}
