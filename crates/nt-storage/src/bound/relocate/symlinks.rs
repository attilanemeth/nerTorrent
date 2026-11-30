use std::io;
use std::path::Path;
use std::sync::PoisonError;

use crate::bound::link::{Link, relative_target};
use crate::bound::output_error;
use crate::layout::SymlinkTarget;

use super::{
    CreationState, Directory, FileIdentity, PayloadProgress, PreparedLayout, RelocateAction,
    SaveDirectory, missing_ok, move_error, record_progress, reservation_changed,
};

#[derive(Debug, PartialEq, Eq)]
pub(super) struct RelocatedLink {
    index: usize,
    source_identity: FileIdentity,
    destination_identity: FileIdentity,
    destination_created: bool,
}

pub(super) fn relocate(
    source: &PreparedLayout,
    destination: &SaveDirectory,
    creation: &mut CreationState,
    actions: &mut Vec<RelocateAction>,
    moved: &mut usize,
) -> io::Result<()> {
    let source_creation = source
        .creation
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    for (&index, &identity) in &source_creation.symlinks {
        let mut progress = PayloadProgress::default();
        let result = move_link(
            source,
            destination,
            creation,
            index,
            identity,
            &mut progress,
        );
        record_progress(&mut creation.directories, actions, &mut progress);
        *moved += usize::from(progress.counted);
        let path = &source.layout.files()[index].path;
        result.map_err(|error| move_error(*moved, Some(path), error))?;
    }
    Ok(())
}

fn move_link(
    source: &PreparedLayout,
    destination: &SaveDirectory,
    creation: &mut CreationState,
    index: usize,
    identity: FileIdentity,
    progress: &mut PayloadProgress,
) -> io::Result<()> {
    let path = &source.layout.files()[index].path;
    let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    let target = link_target(source, index)?;
    let relative = relative_target(parent, &target.path);
    let Some(source_parent) = missing_ok(source.root.open_parent(path))? else {
        return Ok(());
    };
    let home = Link::new(
        &source.root,
        source_parent.as_ref().unwrap_or(&source.root.handle),
        path,
        target,
    )?;
    match home.matching(&relative)? {
        None => return Ok(()),
        Some(found) if found != identity => return Err(reservation_changed()),
        Some(_) => {}
    }

    // Recreate the relative link at the same layout path. This also handles
    // cross-device moves, and the source remains intact until publication.
    destination.with_created_parent(path, &mut progress.directories, |chain, _| {
        let away = Link::new(destination, chain.last(), path, target)?;
        if home.directory.identity()? == away.directory.identity()? {
            creation.symlinks.insert(index, identity);
            return Ok(());
        }
        let (destination_identity, destination_created) = away.create(&relative)?;
        // Only a link we created becomes owned; a pre-existing destination
        // link with the expected text is left alone and never recorded.
        if destination_created {
            creation.symlinks.insert(index, destination_identity);
        }
        progress.action = Some(RelocateAction::RelocatedLink(RelocatedLink {
            index,
            source_identity: identity,
            destination_identity,
            destination_created,
        }));
        for (directory, relative) in chain.directories(parent) {
            Directory::new(directory, destination, relative).sync()?;
        }
        home.remove()?;
        progress.counted = true;
        home.directory.sync()
    })
}

impl RelocatedLink {
    pub(super) fn undo(
        &self,
        source: &PreparedLayout,
        destination: &SaveDirectory,
        creation: &mut CreationState,
    ) -> io::Result<()> {
        let path = &source.layout.files()[self.index].path;
        self.undo_link(source, destination, creation, path)
            .map_err(|error| output_error(path, error))
    }

    fn undo_link(
        &self,
        source: &PreparedLayout,
        destination: &SaveDirectory,
        creation: &mut CreationState,
        path: &Path,
    ) -> io::Result<()> {
        let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
        let target = link_target(source, self.index)?;
        let relative = relative_target(parent, &target.path);
        let destination_parent = destination.open_parent(path)?;
        let away = Link::new(
            destination,
            destination_parent.as_ref().unwrap_or(&destination.handle),
            path,
            target,
        )?;
        let away_identity = away.matching(&relative)?;
        if away_identity.is_some_and(|found| found != self.destination_identity) {
            return Err(reservation_changed());
        }

        source
            .root
            .with_created_parent(path, &mut creation.directories, |chain, _| {
                let home = Link::new(&source.root, chain.last(), path, target)?;
                if let Some(identity) = home.matching(&relative)? {
                    // Home survives if removing it failed after publication.
                    if identity == self.source_identity {
                        creation.symlinks.insert(self.index, identity);
                    } else if creation.symlinks.get(&self.index) != Some(&identity) {
                        return Err(reservation_changed());
                    }
                } else {
                    away_identity.ok_or(io::ErrorKind::NotFound)?;
                    let (identity, created) = home.create(&relative)?;
                    if !created {
                        return Err(reservation_changed());
                    }
                    creation.symlinks.insert(self.index, identity);
                }
                for (directory, relative) in chain.directories(parent) {
                    Directory::new(directory, &source.root, relative).sync()?;
                }
                if self.destination_created {
                    if away_identity.is_some() {
                        away.remove()?;
                    }
                    away.directory.sync()?;
                }
                Ok(())
            })
    }
}

fn link_target(source: &PreparedLayout, index: usize) -> io::Result<&SymlinkTarget> {
    source
        .layout
        .symlinks
        .targets
        .get(&index)
        .and_then(Option::as_ref)
        .ok_or_else(|| io::ErrorKind::InvalidInput.into())
}
