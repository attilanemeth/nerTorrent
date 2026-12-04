use std::collections::HashSet;
use std::io;
use std::sync::PoisonError;

use super::super::output_error;
use super::{
    Access, CreatedDirectories, Directory, PayloadMove, PreparedLayout, RelocateAction,
    RelocateJournal, SaveDirectory, Step, copy_then_publish, missing_ok, remove_created_dir,
    rename_payload, reservation_changed, step, temp_conflicts,
};

impl RelocateJournal {
    /// Undo this attempt on a blocking disk worker and prepare fresh source keys.
    /// Keep both save locations reserved and all payload I/O quiesced until the
    /// caller installs the returned layout. Prepare a new destination reservation
    /// before starting a new move after rollback.
    ///
    /// Entries are undone in reverse order. Destination files that were already
    /// present are left in place. Only empty directories created by this attempt
    /// are eligible for removal.
    ///
    /// # Errors
    /// Stops at the first I/O error or identity conflict. Call again with the same
    /// journal to resume, including when a previous attempt stopped during an
    /// undo operation. Calling again after success is also safe.
    pub fn undo(&mut self) -> io::Result<PreparedLayout> {
        self.completed = false;
        let mut creation = self
            .source
            .creation
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let temp_conflicts = temp_conflicts(&self.source);
        while let Some(action) = self.actions.last_mut() {
            match action {
                RelocateAction::Renamed { file, .. } => undo_payload(
                    &self.source,
                    &self.destination,
                    &mut creation.directories,
                    file,
                    Undo::Rename,
                    &temp_conflicts,
                )?,
                RelocateAction::Copied {
                    file,
                    destination_owned,
                } => undo_payload(
                    &self.source,
                    &self.destination,
                    &mut creation.directories,
                    file,
                    if *destination_owned {
                        Undo::Copy
                    } else {
                        Undo::RestoreDuplicate
                    },
                    &temp_conflicts,
                )?,
                RelocateAction::AdoptedExisting { .. } => {}
                RelocateAction::RelocatedLink(link) => {
                    link.undo(&self.source, &self.destination, &mut creation)?;
                }
                RelocateAction::CreatedDir { path, identity } => {
                    remove_created_dir(&self.destination, path, *identity)
                        .map_err(|error| output_error(path, error))?;
                }
            }
            self.actions.pop();
        }
        let fresh = self
            .source
            .layout
            .clone()
            .output_path_keys_in(&self.source.root)?;
        let mut fresh_creation = fresh
            .creation
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        fresh_creation.directories.clone_from(&creation.directories);
        fresh_creation.symlinks.clone_from(&creation.symlinks);
        drop(fresh_creation);
        Ok(fresh)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Undo {
    Rename,
    Copy,
    RestoreDuplicate,
}

fn undo_payload(
    source: &PreparedLayout,
    destination: &SaveDirectory,
    directories: &mut CreatedDirectories,
    file: &mut PayloadMove,
    undo: Undo,
    temp_conflicts: &HashSet<String>,
) -> io::Result<()> {
    let path = &source.layout.files()[file.index].path;
    let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    let destination_parent = destination
        .open_parent(path)
        .map_err(|error| output_error(path, error))?;
    let destination_dir = Directory::new(
        destination_parent.as_ref().unwrap_or(&destination.handle),
        destination,
        parent,
    );
    source
        .root
        .with_created_parent(path, directories, |chain, name| {
            let home = Directory::new(chain.last(), &source.root, parent).entry(name);
            let away = destination_dir.entry(name);
            let existing_home = missing_ok(home.open(Access::Inspect))?;
            if existing_home
                .as_ref()
                .is_some_and(|(_, info)| info.identity != file.home_identity)
            {
                return Err(reservation_changed());
            }
            let at_destination = missing_ok(away.open(Access::Read))?;
            if at_destination
                .as_ref()
                .is_some_and(|(_, info)| info.identity != file.destination_identity)
            {
                return Err(reservation_changed());
            }

            // Persist the home path before publishing a payload or treating a
            // previously restored copy as the only durable one.
            for (directory, relative) in chain.directories(parent) {
                Directory::new(directory, &source.root, relative).sync()?;
            }
            if existing_home.is_none() {
                let (input, info) = at_destination.as_ref().ok_or(io::ErrorKind::NotFound)?;
                if undo == Undo::Rename {
                    rename_payload(away, home, || {})?;
                    home.directory.sync()?;
                    return away.directory.sync();
                }
                copy_then_publish(home, input, info, temp_conflicts, |identity| {
                    file.home_identity = identity;
                })?;
            }
            if undo == Undo::RestoreDuplicate {
                return Ok(());
            }
            if at_destination.is_some() {
                away.remove()?;
                if undo == Undo::Copy {
                    step(Step::SourceRemoved)?;
                }
            }
            away.directory.sync()
        })
        .map_err(|error| output_error(path, error))
}
