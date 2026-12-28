mod rollback;
mod symlinks;

use std::collections::{BTreeMap, HashSet};
use std::ffi::OsStr;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError};

use nt_metainfo::path::component_key;

use super::directory::{Directory, Entry};
use super::mutation::{mutation_guards, outcome_for_result};
use super::{
    Access, CreatedDirectories, CreationState, FileIdentity, FileInfo, FileStat, OutputPathKey,
    PreparedLayout, SaveDirectory, platform as bound_fs, reservation_changed,
};

const TEMP_PREFIX: &str = ".nt-relocate-";
static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

/// Relocation evidence indexed by file. The historical name predates journaled renames:
/// older writers record only off-length copies, while [`RelocateRecovery::with_rename_evidence`]
/// records identities at every length. The serialized map shape is unchanged.
pub type OffLengthCopies = BTreeMap<usize, (FileIdentity, u64)>;

type PersistCopy = dyn FnMut(usize, FileIdentity, u64) -> io::Result<()> + Send;

/// Evidence for retrying a move and a callback to persist payload file identities.
/// Bind this evidence to the same torrent and destination as the original move.
pub struct RelocateRecovery {
    copies: OffLengthCopies,
    persist: Box<PersistCopy>,
    journal_renames: bool,
}

impl std::fmt::Debug for RelocateRecovery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RelocateRecovery")
            .field("copies", &self.copies)
            .finish_non_exhaustive()
    }
}

impl RelocateRecovery {
    /// The callback runs on the relocation worker and must save the evidence durably
    /// before returning success. For a copy it runs after syncing the destination
    /// and before removing the source.
    pub fn new(
        copies: OffLengthCopies,
        persist: impl FnMut(usize, FileIdentity, u64) -> io::Result<()> + Send + 'static,
    ) -> Self {
        Self {
            copies,
            persist: Box::new(persist),
            journal_renames: false,
        }
    }

    /// Also records stable identities at every length before a same-device rename and before
    /// removing a source after copying or adopting its destination. Use when the caller can
    /// replay a move after any payload mutation; destination-only leaves then require proof.
    #[must_use]
    pub fn with_rename_evidence(mut self) -> Self {
        self.journal_renames = true;
        self
    }

    fn journaling(&self) -> bool {
        self.journal_renames
    }

    /// Whether this move is resuming with previously published copies.
    #[must_use]
    pub fn is_retry(&self) -> bool {
        !self.copies.is_empty()
    }

    fn persist_evidence(
        &mut self,
        index: usize,
        identity: FileIdentity,
        len: u64,
    ) -> io::Result<()> {
        if self.copies.get(&index) != Some(&(identity, len)) {
            (self.persist)(index, identity, len)?;
            self.copies.insert(index, (identity, len));
        }
        Ok(())
    }
}

/// A failed relocation and the changes made before it stopped.
#[derive(Debug, thiserror::Error)]
#[error("{source}")]
pub struct RelocateError {
    /// Changes that can be undone while both save locations remain reserved.
    ///
    /// Boxed so the `Err` variant stays small (on Windows the journal's save root is large).
    pub journal: Box<RelocateJournal>,
    /// The I/O error with relocation progress and path context.
    pub source: io::Error,
}

/// In-memory record of one relocation attempt, bound to its original save roots.
#[derive(Debug)]
pub struct RelocateJournal {
    source: Arc<PreparedLayout>,
    destination: SaveDirectory,
    actions: Vec<RelocateAction>,
    completed: bool,
}

/// What a relocation establishes about a payload in the layout being installed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelocateVerification {
    /// The same file was renamed. Only this prefix carries its previous verification.
    Renamed(u64),
    /// The payload may be present but its contents need verification.
    Recheck,
    /// The layout has no real file for this payload at its new location.
    Missing,
}

impl PreparedLayout {
    /// Conservative verification evidence for a restored layout after undo.
    /// Entries follow the original layout indices. Padding and empty files have no evidence.
    #[must_use]
    pub fn relocation_verification(&self) -> Vec<Option<RelocateVerification>> {
        self.layout
            .files()
            .iter()
            .zip(&self.keys)
            .map(|(file, key)| {
                (!file.pad && file.length != 0).then(|| {
                    if key
                        .as_ref()
                        .and_then(OutputPathKey::file_identity)
                        .is_some()
                    {
                        RelocateVerification::Recheck
                    } else {
                        RelocateVerification::Missing
                    }
                })
            })
            .collect()
    }
}

impl RelocateJournal {
    /// Classifies the real payloads at their original indices in the installed layout.
    /// Call on a blocking worker, with payload I/O quiesced. Reinspect renamed files so
    /// a replacement or change since staging cannot inherit verified pieces.
    /// Incomplete operations provide no rename evidence, even if publication began.
    #[must_use]
    pub fn verification(&self, fresh: &PreparedLayout) -> Vec<Option<RelocateVerification>> {
        let mut evidence = fresh.relocation_verification();
        if !self.completed
            || fresh.root.identity != self.destination.identity
            || fresh.layout.files() != self.source.layout.files()
        {
            return evidence;
        }
        for action in &self.actions {
            let RelocateAction::Renamed { file, source } = action else {
                continue;
            };
            if evidence[file.index].is_none() {
                continue;
            }
            let path = fresh.physical_path(file.index);
            let installed = fresh
                .root
                .open_file(path, Access::Inspect)
                .and_then(|handle| {
                    let info = bound_fs::file_info(&handle)?;
                    Ok((info, bound_fs::stable_file_index(&handle)))
                });
            evidence[file.index] = Some(match installed {
                Ok((info, true))
                    if source.modified.is_some()
                        && info.modified == source.modified
                        && info.len == source.len
                        && Some(info.identity)
                            == fresh.keys[file.index]
                                .as_ref()
                                .and_then(OutputPathKey::file_identity)
                        && info.identity == file.home_identity
                        && info.identity == file.destination_identity =>
                {
                    RelocateVerification::Renamed(source.len)
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    RelocateVerification::Missing
                }
                _ => RelocateVerification::Recheck,
            });
        }
        evidence
    }
}

#[derive(Debug, PartialEq, Eq)]
enum RelocateAction {
    Renamed {
        file: PayloadMove,
        source: FileStat,
    },
    Copied {
        file: PayloadMove,
        // False if an equal destination was already present when the source
        // name was removed. Rollback restores the source via a separate copy.
        destination_owned: bool,
    },
    AdoptedExisting {
        index: usize,
    },
    RelocatedLink(symlinks::RelocatedLink),
    CreatedDir {
        path: PathBuf,
        identity: FileIdentity,
    },
}

#[derive(Debug, PartialEq, Eq)]
struct PayloadMove {
    index: usize,
    home_identity: FileIdentity,
    destination_identity: FileIdentity,
}

#[derive(Default)]
struct PayloadProgress {
    directories: CreatedDirectories,
    action: Option<RelocateAction>,
    counted: bool,
}

struct CopyEvidence<'a> {
    in_memory: &'a mut OffLengthCopies,
    recovery: Option<&'a mut RelocateRecovery>,
}

impl CopyEvidence<'_> {
    fn recorded(&self, index: usize) -> Option<(FileIdentity, u64)> {
        self.recovery.as_ref()?.copies.get(&index).copied()
    }

    fn journaling(&self) -> bool {
        self.recovery
            .as_ref()
            .is_some_and(|recovery| recovery.journaling())
    }

    fn before_remove(
        &mut self,
        index: usize,
        source_entry: Entry<'_>,
        source: &FileInfo,
        target: Entry<'_>,
        copy_id: FileIdentity,
        payload_len: u64,
    ) -> io::Result<()> {
        if source.len == payload_len && !self.journaling() {
            // Legacy recovery did not journal full-length files. Content equality can explain
            // a copy, but it cannot prove ownership well enough to delete the last source.
            if self.recovery.is_some() && self.recorded(index) != Some((copy_id, source.len)) {
                return Err(collision());
            }
            return Ok(());
        }
        self.in_memory.insert(index, (copy_id, source.len));
        if let Some(recovery) = &mut self.recovery {
            copy_id.for_claim()?;
            let (_, current) = target.open(Access::Inspect)?;
            if (current.identity, current.len) != (copy_id, source.len) {
                return Err(collision());
            }
            recovery.persist_evidence(index, copy_id, source.len)?;
            let (_, current) = target.open(Access::Inspect)?;
            if (current.identity, current.len) != (copy_id, source.len) {
                return Err(collision());
            }
            let (_, current) = source_entry.open(Access::Inspect)?;
            if (current.identity, current.len) != (source.identity, source.len) {
                return Err(reservation_changed());
            }
        }
        Ok(())
    }
}

pub(super) fn relocate(
    source: &Arc<PreparedLayout>,
    new_root: &SaveDirectory,
    destination: &PreparedLayout,
    prepare_source: impl FnOnce() -> io::Result<()>,
    recovery: Option<&mut RelocateRecovery>,
) -> Result<(PreparedLayout, RelocateJournal), RelocateError> {
    let mut actions = Vec::new();
    let result = relocate_inner(
        source,
        new_root,
        destination,
        prepare_source,
        recovery,
        &mut actions,
    );
    let journal = RelocateJournal {
        source: Arc::clone(source),
        destination: new_root.clone(),
        actions,
        completed: result.is_ok(),
    };
    match result {
        Ok(fresh) => Ok((fresh, journal)),
        Err(source) => Err(RelocateError {
            journal: Box::new(journal),
            source,
        }),
    }
}

fn relocate_inner(
    source: &PreparedLayout,
    new_root: &SaveDirectory,
    destination: &PreparedLayout,
    prepare_source: impl FnOnce() -> io::Result<()>,
    mut recovery: Option<&mut RelocateRecovery>,
    actions: &mut Vec<RelocateAction>,
) -> io::Result<PreparedLayout> {
    if new_root.identity != destination.root.identity {
        let error = io::Error::new(
            io::ErrorKind::InvalidInput,
            "destination reservation belongs to a different save directory",
        );
        return Err(move_error(0, None, error));
    }
    prepare_source().map_err(|error| move_error(0, None, error))?;
    let files = source.layout.files();
    if files != destination.layout.files()
        || source.layout.piece_length() != destination.layout.piece_length()
        || source.layout.symlinks != destination.layout.symlinks
    {
        return Err(move_error(0, None, io::ErrorKind::InvalidInput.into()));
    }
    if let Some(record) = &recovery
        && record.copies.iter().any(|(&index, &(identity, _))| {
            identity.for_claim().is_err() || files.get(index).is_none_or(|file| file.pad)
        })
    {
        return Err(move_error(0, None, io::ErrorKind::InvalidData.into()));
    }
    #[cfg(windows)]
    if new_root.refs && recovery.as_ref().is_some_and(|record| record.is_retry()) {
        return Err(move_error(0, None, unstable_identity()));
    }

    let mut moved = 0;
    let mut creation = destination
        .creation
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    let same_root = source.root.identity == new_root.identity;
    if same_root {
        if recovery.as_ref().is_some_and(|record| record.is_retry()) {
            return Err(move_error(0, None, collision()));
        }
        if !std::ptr::eq(source, destination) {
            let created = source
                .creation
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            creation.directories.extend(
                created
                    .directories
                    .iter()
                    .map(|(path, &id)| (path.clone(), id)),
            );
            creation
                .symlinks
                .extend(created.symlinks.iter().map(|(&index, &id)| (index, id)));
        }
    } else {
        let temp_conflicts = temp_conflicts(source);

        new_root
            .sync_new_root_parents()
            .map_err(|err| move_error(moved, None, err))?;
        for (index, file) in files.iter().enumerate().filter(|(_, file)| !file.pad) {
            let mut progress = PayloadProgress::default();
            let result = relocate_payload(
                source,
                new_root,
                destination,
                index,
                CopyEvidence {
                    in_memory: &mut creation.off_length_copies,
                    recovery: recovery.as_deref_mut(),
                },
                &temp_conflicts,
                &mut progress,
            );
            record_progress(&mut creation.directories, actions, &mut progress);
            moved += usize::from(progress.counted);
            result.map_err(|error| move_error(moved, Some(&file.path), error))?;
        }
        symlinks::relocate(source, new_root, &mut creation, actions, &mut moved)?;
    }

    let fresh = source
        .prepare_in(new_root)
        .map_err(|err| move_error(moved, None, err))?;
    if !same_root {
        source
            .prune_directories(new_root.identity)
            .map_err(|err| move_error(moved, None, err))?;
    }
    let mut fresh_creation = fresh
        .creation
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    fresh_creation.directories.clone_from(&creation.directories);
    fresh_creation.symlinks.clone_from(&creation.symlinks);
    drop(fresh_creation);
    Ok(fresh)
}

fn record_progress(
    directories: &mut CreatedDirectories,
    actions: &mut Vec<RelocateAction>,
    progress: &mut PayloadProgress,
) {
    actions.extend(progress.directories.iter().map(|(path, directory)| {
        RelocateAction::CreatedDir {
            path: path.clone(),
            identity: directory.identity,
        }
    }));
    directories.append(&mut progress.directories);
    actions.extend(progress.action.take());
}

fn relocate_payload(
    source: &PreparedLayout,
    new_root: &SaveDirectory,
    destination: &PreparedLayout,
    index: usize,
    mut evidence: CopyEvidence<'_>,
    temp_conflicts: &HashSet<String>,
    progress: &mut PayloadProgress,
) -> io::Result<()> {
    let PayloadProgress {
        directories,
        action,
        counted,
    } = progress;
    let payload = &source.layout.files()[index];
    let source_key = source.keys[index]
        .as_ref()
        .ok_or(io::ErrorKind::InvalidInput)?;
    let destination_key = destination.keys[index]
        .as_ref()
        .ok_or(io::ErrorKind::InvalidInput)?;
    // On restart, an already-moved canonical file has no source entry from
    // which to infer its variant. The destination's selected name supplies it;
    // the existing recovery checks below still require identity evidence.
    let path = if source.partial.is_some()
        && source_key.file_identity().is_none()
        && destination_key.file_identity().is_some()
    {
        destination.physical_path(index)
    } else {
        source.physical_path(index)
    };
    let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
    let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;

    // Relocation preserves the physical suffix. An existing opposite variant
    // cannot be merged or silently adopted as the same output.
    if source.partial.is_some() {
        let alternate = if path == payload.path {
            super::partial_file_path(&payload.path)
        } else {
            payload.path.clone()
        };
        match new_root.open_file(&alternate, Access::Inspect) {
            Ok(_) => return Err(collision()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }

    let source_parent = missing_ok(source.root.open_parent(path))?;
    let source_entry = source_parent.as_ref().map(|directory| {
        Directory::new(
            directory.as_ref().unwrap_or(&source.root.handle),
            &source.root,
            parent,
        )
        .entry(name)
    });
    let existing_source = match source_entry {
        Some(entry) => missing_ok(entry.open(Access::Read))?,
        None => None,
    };

    let Some((source_file, source_info)) = existing_source else {
        let recorded = evidence.recorded(index);
        if let Some(directory) = missing_ok(new_root.open_parent(path))? {
            let directory = Directory::new(
                directory.as_ref().unwrap_or(&new_root.handle),
                new_root,
                parent,
            );
            let Some((_, info)) = missing_ok(directory.entry(name).open(Access::Inspect))? else {
                return recorded.map_or(Ok(()), |_| Err(collision()));
            };
            // A destination-only leaf needs positive evidence, not merely the expected length.
            // Legacy full-length recovery is also fail-closed when its old map has no proof.
            let proof_required = evidence.journaling()
                || (evidence.recovery.is_some() && info.len == payload.length);
            if proof_required && recorded != Some((info.identity, info.len)) {
                return Err(collision());
            }
            if recorded.is_some_and(|copy| copy != (info.identity, info.len)) {
                return Err(collision());
            }
            if destination_key
                .file_identity()
                .is_some_and(|id| id != info.identity)
            {
                return Err(reservation_changed());
            }
            if info.len != payload.length
                && source_key.file_identity() != Some(info.identity)
                && recorded.or_else(|| evidence.in_memory.get(&index).copied())
                    != Some((info.identity, info.len))
            {
                return Err(collision());
            }
            destination_key.identity.get_or_init(|| info.identity);
            *action = Some(RelocateAction::AdoptedExisting { index });
            *counted = true;
            directory.sync()?;
        } else if recorded.is_some() {
            return Err(collision());
        }
        return Ok(());
    };
    if source_key.file_identity() != Some(source_info.identity) {
        return Err(reservation_changed());
    }
    let source_entry = source_entry.ok_or(io::ErrorKind::NotFound)?;

    let copied_action = |destination_identity, destination_owned| RelocateAction::Copied {
        file: PayloadMove {
            index,
            home_identity: source_info.identity,
            destination_identity,
        },
        destination_owned,
    };
    new_root.with_created_parent(path, directories, |chain, name| {
        let target = Directory::new(chain.last(), new_root, parent).entry(name);
        let occupied = missing_ok(target.open(Access::Read))?;
        if let Some((_, info)) = &occupied
            && evidence.recorded(index).is_some_and(|record| {
                let rename_intent = evidence
                    .recovery
                    .as_ref()
                    .is_some_and(|r| r.journal_renames)
                    && record == (source_info.identity, source_info.len);
                record != (info.identity, info.len) && !rename_intent
            })
        {
            return Err(collision());
        }
        #[cfg(windows)]
        if new_root.refs
            && occupied.is_some()
            && evidence.recovery.is_some()
            && source_info.len != payload.length
        {
            return Err(unstable_identity());
        }
        if let Some(expected) = destination_key.file_identity()
            && occupied
                .as_ref()
                .is_none_or(|(_, info)| info.identity != expected)
        {
            return Err(reservation_changed());
        }

        if let Some((file, info)) = &occupied {
            if source_info.identity == info.identity
                && source_entry.directory.identity()? == target.directory.identity()?
            {
                destination_key.identity.get_or_init(|| info.identity);
                *action = Some(RelocateAction::AdoptedExisting { index });
                *counted = true;
                return Ok(());
            }
            if source_info.identity != info.identity
                && (source_info.len != info.len || !same_contents(&source_file, file)?)
            {
                return Err(collision());
            }
            target.sync_file()?;
        }
        // Persist the directory chain before publishing a new name or
        // relying on a destination that already exists.
        for (directory, relative) in chain.directories(parent) {
            Directory::new(directory, new_root, relative).sync()?;
        }

        let newly_copied = occupied.is_none();
        if let Some((_, info)) = occupied {
            destination_key.identity.get_or_init(|| info.identity);
            evidence.before_remove(
                index,
                source_entry,
                &source_info,
                target,
                info.identity,
                payload.length,
            )?;
            source_entry.remove()?;
            *action = Some(copied_action(info.identity, false));
        } else {
            if let Some(recovery) = evidence.recovery.as_mut().filter(|r| r.journal_renames)
                && source_info.identity.volume == target.directory.identity()?.volume
            {
                // A restart may find only the renamed file. The source identity survives
                // rename, so record it at every length before changing either name. If rename
                // falls back to copying, before_remove replaces this with the copy's identity.
                recovery.persist_evidence(
                    index,
                    source_info.identity.for_claim()?,
                    source_info.len,
                )?;
                let (_, current) = source_entry.open(Access::Inspect)?;
                if (current.identity, current.len) != (source_info.identity, source_info.len) {
                    return Err(reservation_changed());
                }
            }
            match rename_payload(source_entry, target, || {
                *action = Some(RelocateAction::Renamed {
                    file: PayloadMove {
                        index,
                        home_identity: source_info.identity,
                        destination_identity: source_info.identity,
                    },
                    source: FileStat {
                        len: source_info.len,
                        modified: source_info
                            .modified
                            .filter(|_| bound_fs::stable_file_index(&source_file)),
                    },
                });
                destination_key
                    .identity
                    .get_or_init(|| source_info.identity);
            }) {
                Ok(()) => {
                    *counted = true;
                    target.directory.sync()?;
                    return source_entry.directory.sync();
                }
                Err(error) if error.kind() == io::ErrorKind::CrossesDevices && action.is_none() => {
                    #[cfg(windows)]
                    if new_root.refs
                        && evidence.recovery.is_some()
                        && source_info.len != payload.length
                    {
                        return Err(unstable_identity());
                    }
                    // This is the actual copy filesystem, including a mount nested below
                    // the target root. Previously moved files and existing copies already
                    // count in its available space. Copy can still fail if space changes.
                    if source_info.len > target.directory.available_space()? {
                        return Err(io::ErrorKind::StorageFull.into());
                    }
                    let mut published = None;
                    copy_then_publish(
                        target,
                        &source_file,
                        &source_info,
                        temp_conflicts,
                        |identity| {
                            *action = Some(copied_action(identity, true));
                            destination_key.identity.get_or_init(|| identity);
                            published = Some(identity);
                        },
                    )?;
                    let identity = published.ok_or_else(reservation_changed)?;
                    evidence.before_remove(
                        index,
                        source_entry,
                        &source_info,
                        target,
                        identity,
                        payload.length,
                    )?;
                    source_entry.remove()?;
                }
                Err(error) => return Err(error),
            }
        }
        *counted = true;
        if newly_copied {
            step(Step::SourceRemoved)?;
        }
        source_entry.directory.sync()
    })
}

fn temp_conflicts(source: &PreparedLayout) -> HashSet<String> {
    source
        .layout
        .files()
        .iter()
        .enumerate()
        .filter(|(index, file)| !file.pad || source.layout.symlinks.reserves(*index))
        .flat_map(|(_, file)| file.path.components())
        .map(|part| component_key(&part.as_os_str().to_string_lossy()))
        .filter(|name| name.starts_with(TEMP_PREFIX))
        .collect()
}

impl PreparedLayout {
    fn prune_directories(&self, destination_root: FileIdentity) -> io::Result<()> {
        let mut creation = self.creation.lock().unwrap_or_else(PoisonError::into_inner);
        // Reverse path order visits descendants before their parents.
        let mut removed = Vec::new();
        for (path, directory) in creation.directories.iter().rev() {
            let identity = directory.identity;
            if identity == destination_root {
                continue;
            }
            if remove_created_dir(&self.root, path, identity)? {
                removed.push(path.clone());
            }
        }
        for path in removed {
            creation.directories.remove(&path);
        }
        Ok(())
    }
}

/// Returns whether this directory identity is gone from the path.
fn remove_created_dir(
    root: &SaveDirectory,
    path: &Path,
    identity: FileIdentity,
) -> io::Result<bool> {
    let Some(parent) = missing_ok(root.open_parent(path))? else {
        return Ok(true);
    };
    let parent = parent.as_ref().unwrap_or(&root.handle);
    let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
    let Some(child) = missing_ok(bound_fs::open_dir(parent, name))? else {
        return Ok(true);
    };
    if bound_fs::directory_identity(&child)? != identity {
        return Ok(true);
    }
    drop(child);
    let guards = mutation_guards(&[(root, Some(path))])?;
    let result = bound_fs::remove_dir(parent, name);
    let outcome = outcome_for_result(
        &result,
        &[io::ErrorKind::NotFound, io::ErrorKind::DirectoryNotEmpty],
    );
    match guards.finish_result(outcome, result) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::DirectoryNotEmpty => Ok(false),
        Err(error) => Err(error),
    }
}

fn copy_then_publish(
    target: Entry<'_>,
    input: &File,
    source_info: &FileInfo,
    temp_conflicts: &HashSet<String>,
    on_publish: impl FnOnce(FileIdentity),
) -> io::Result<()> {
    let (name, mut output) = create_stage(target.directory, temp_conflicts)?;
    let stage = target.directory.entry(OsStr::new(&name));
    let mut stage_removed = false;
    let result = (|| {
        let copied = io::copy(&mut input.take(source_info.len), &mut output)?;
        output.sync_all()?;
        step(Step::FileSynced)?;
        let output_info = bound_fs::file_info(&output)?;
        if copied != source_info.len
            || output_info.len != copied
            || bound_fs::file_info(input)?.len != source_info.len
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "payload length changed during copy",
            ));
        }
        drop(output);
        target.directory.sync()?;
        step(Step::StagingSynced)?;
        stage.rename_to(target, || on_publish(output_info.identity))?;
        stage_removed = true;
        step(Step::Published)?;
        target.directory.sync()?;
        step(Step::PublicationSynced)?;
        Ok(())
    })();
    if !stage_removed
        && let Err(error) = stage.remove()
        && error.kind() != io::ErrorKind::NotFound
    {
        tracing::warn!(kind = ?error.kind(), "Could not remove relocation staging file");
    }
    result
}

fn create_stage(
    directory: Directory<'_>,
    temp_conflicts: &HashSet<String>,
) -> io::Result<(String, File)> {
    loop {
        let serial = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
        let name = format!("{TEMP_PREFIX}{}-{serial}.tmp", std::process::id());
        if !temp_conflicts.contains(&name) {
            #[cfg(test)]
            super::mutation::staging_hook(directory.root.path(), OsStr::new(&name))?;
            match directory.entry(OsStr::new(&name)).open(Access::Create) {
                Ok((file, _)) => return Ok((name, file)),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error),
            }
        }
    }
}

fn same_contents(source: &File, target: &File) -> io::Result<bool> {
    let mut source = BufReader::new(source);
    let mut target = BufReader::new(target);
    loop {
        let left = source.fill_buf()?;
        let right = target.fill_buf()?;
        let len = left.len().min(right.len());
        if len == 0 {
            return Ok(left.is_empty() && right.is_empty());
        }
        if left[..len] != right[..len] {
            return Ok(false);
        }
        source.consume(len);
        target.consume(len);
    }
}

fn missing_ok<T>(result: io::Result<T>) -> io::Result<Option<T>> {
    match result {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        result => result.map(Some),
    }
}

fn collision() -> io::Error {
    io::Error::new(
        io::ErrorKind::AlreadyExists,
        "destination contains a different payload",
    )
}

#[cfg(windows)]
fn unstable_identity() -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        "journaled move recovery requires a stable destination file identity",
    )
}

fn move_error(moved: usize, path: Option<&Path>, error: io::Error) -> io::Error {
    let path = path.map_or_else(String::new, |path| format!(" at {path:?}"));
    io::Error::new(
        error.kind(),
        format!("relocation stopped after {moved} file(s) moved{path}: {error}"),
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    RenamePayload,
    FileSynced,
    StagingSynced,
    Published,
    PublicationSynced,
    SourceRemoved,
}

fn rename_payload(
    source: Entry<'_>,
    target: Entry<'_>,
    on_publish: impl FnOnce(),
) -> io::Result<()> {
    step(Step::RenamePayload)?;
    source.rename_to(target, on_publish)
}

#[cfg(not(any(test, feature = "test-relocate")))]
fn step(_: Step) -> io::Result<()> {
    Ok(())
}

#[cfg(any(test, feature = "test-relocate"))]
fn step(phase: Step) -> io::Result<()> {
    HOOK.with_borrow_mut(|hook| hook.as_mut().map_or(Ok(()), |hook| hook(phase)))
}

#[cfg(any(test, feature = "test-relocate"))]
type Hook = Box<dyn FnMut(Step) -> io::Result<()>>;

#[cfg(any(test, feature = "test-relocate"))]
thread_local! {
    static HOOK: std::cell::RefCell<Option<Hook>> = const { std::cell::RefCell::new(None) };
}

#[cfg(feature = "test-relocate")]
pub fn with_relocate_hook<T>(
    hook: impl FnMut(Step) -> io::Result<()> + 'static,
    run: impl FnOnce() -> T,
) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            HOOK.with_borrow_mut(|slot| *slot = None);
        }
    }
    HOOK.with_borrow_mut(|slot| {
        assert!(slot.is_none());
        *slot = Some(Box::new(hook));
    });
    let _reset = Reset;
    run()
}

#[cfg(test)]
mod tests;
