//! Durable payload removal, shared by live commands and startup recovery.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::{Arc, OnceLock};

use nt_api::command::{CommandError, CommandErrorCode};
use nt_session::{PreparedPayloadRemoval, TorrentHandle};
use nt_storage::Storage;
use nt_storage::bound::{
    BoundFileStorage, FileIdentity, OffLengthCopies, OutputMutationTracker, RemovalAttempt,
    RemovalKind, SaveDirectory,
};

use super::{Entry, Magnet, Metainfo, OutputPaths, OutputRoot, Outputs, Path, PathBuf, Session};
use super::{blocking, cmd_err, io_err, metainfo_limit, read_capped};
use crate::store::{
    DeleteEntry, DeleteRoot, RootEvidence, StoredDelete, StoredSource, delete_content,
    removal_entries, removal_path, sync_state_dir,
};

pub(super) struct Prepared {
    pub(super) plan: (StoredDelete, Arc<Metainfo>),
    pub(super) held: Option<PreparedPayloadRemoval>,
}

pub(super) type Preparation = Result<Option<Prepared>, CommandError>;

struct EvidenceInput {
    record: StoredDelete,
    source: StoredSource,
    meta: Option<Arc<Metainfo>>,
    magnet: Option<Magnet>,
    completion_volume: Option<nt_session::SaveVolume>,
    off_length_copies: OffLengthCopies,
}

/// Take only the inputs needed by the worker. The library entry stays on the engine actor.
pub(super) fn prepare(
    dir: PathBuf,
    session: Arc<Session>,
    outputs: Arc<Outputs>,
    entry: &Entry,
) -> impl Future<Output = Preparation> + Send + use<> {
    let handle = entry.handle.clone();
    let offline_verified = entry.verified_bytes;
    let other = entry.other_storage_root();
    let interrupted_move = other.is_some();
    let mut roots = Vec::new();
    if let Some(primary) = &entry.output_root {
        roots.push(primary.clone());
        if let Some(other) = other
            && primary.path != other.path
        {
            roots.push(other.clone());
        }
    }
    let mut input = EvidenceInput {
        record: StoredDelete {
            id: entry.id,
            key: entry.key.clone(),
            root_name: match &entry.source {
                StoredSource::File { root_name, .. } | StoredSource::Seed { root_name, .. } => {
                    root_name.clone()
                }
                StoredSource::Magnet { .. } => None,
            },
            path_mappings: match &entry.source {
                StoredSource::File { path_mappings, .. }
                | StoredSource::Seed { path_mappings, .. } => path_mappings.clone(),
                StoredSource::Magnet { .. } => Vec::new(),
            },
            other_key: None,
            roots,
            evidence: None,
            info_dictionary: false,
        },
        source: entry.source.clone(),
        meta: entry.meta.clone(),
        magnet: entry.magnet.clone(),
        completion_volume: entry
            .completion
            .as_ref()
            .filter(|completion| completion.target.started)
            .map(|completion| completion.target.volume.clone()),
        off_length_copies: entry
            .interrupted_move
            .as_ref()
            .map(|record| record.off_length_copies.clone())
            .unwrap_or_default(),
    };
    async move {
        if input.record.roots.is_empty() {
            return Err(io_err(&io::Error::other(
                "cannot recover the torrent's claimed save directory",
            )));
        }
        input
            .record
            .validate_roots()
            .map_err(|error| io_err(&error))?;
        // Stop transfers before the potentially slow ownership scan. Keep the
        // reversible hold until deletion is published, restoring it on failure.
        let held = match &handle {
            Some(handle) => Some(
                handle
                    .prepare_payload_removal()
                    .await
                    .map_err(|error| io_err(&error))?,
            ),
            None => None,
        };
        let id = input.record.id;
        let roots: Vec<_> = input.record.roots.iter().map(OutputRoot::from).collect();
        let heap_bytes = roots.capacity() * size_of::<OutputRoot>()
            + roots.iter().map(OutputRoot::heap_bytes).sum::<usize>();
        let inspection = session
            .run_disk_maintenance(heap_bytes, move || Ok(outputs.inspect_removal(id, &roots)))
            .await
            .map_err(|error| io_err(&error))
            .and_then(|result| result);
        let (exclusive, adopted_meta) = match inspection {
            Ok(result) => result,
            Err(error) => {
                if let Some(held) = held {
                    held.restore().await;
                }
                return Err(error);
            }
        };
        if !exclusive {
            if let Some(held) = held {
                held.restore().await;
            }
            return if interrupted_move {
                Err(cmd_err(
                    CommandErrorCode::InvalidState,
                    "cannot establish exclusive ownership of both storage move locations",
                ))
            } else {
                Ok(None)
            };
        }
        input.meta = input.meta.or(adopted_meta);
        prepare_evidence(dir, &session, input, handle, offline_verified, held)
            .await
            .map(Some)
            .map_err(|error| io_err(&error))
    }
}

async fn prepare_evidence(
    dir: PathBuf,
    session: &Arc<Session>,
    mut input: EvidenceInput,
    handle: Option<TorrentHandle>,
    offline_verified: u64,
    held: Option<PreparedPayloadRemoval>,
) -> io::Result<Prepared> {
    let verified_bytes = match &handle {
        Some(handle) => {
            let stats = handle.stats();
            stats.is_durable_complete().then_some(stats.verified_bytes)
        }
        None => Some(offline_verified),
    };
    if input.meta.is_none() {
        input.meta = handle.as_ref().and_then(TorrentHandle::metainfo);
    }
    let storage = held
        .as_ref()
        .and_then(PreparedPayloadRemoval::storage)
        .cloned();
    let plan = capture(dir, session, input, verified_bytes, storage).await;
    match plan {
        Ok(plan) => Ok(Prepared { plan, held }),
        Err(error) => {
            if let Some(held) = held {
                held.restore().await;
            }
            Err(error)
        }
    }
}

async fn capture(
    dir: PathBuf,
    session: &Arc<Session>,
    input: EvidenceInput,
    verified_bytes: Option<u64>,
    storage: Option<Arc<BoundFileStorage>>,
) -> io::Result<(StoredDelete, Arc<Metainfo>)> {
    let EvidenceInput {
        mut record,
        source,
        meta,
        magnet,
        completion_volume,
        off_length_copies,
    } = input;
    let meta = match (meta, magnet) {
        (None, Some(magnet)) => {
            let session = Arc::clone(session);
            blocking(move || Ok(session.cached_magnet_metainfo(&magnet).map(Arc::new))).await?
        }
        (meta, _) => meta,
    }
    .ok_or_else(|| io::Error::other("cannot recover the torrent's file layout"))?;
    let session_dir = session.state_dir().map(Path::to_path_buf);
    let budget = session.disk_maintenance_budget();
    let heap_bytes = record.heap_bytes()
        + dir.capacity()
        + match &source {
            StoredSource::File {
                path,
                root_name,
                path_mappings,
            }
            | StoredSource::Seed {
                path,
                root_name,
                path_mappings,
            } => {
                path.capacity()
                    + root_name.as_ref().map_or(0, String::capacity)
                    + crate::store::path_mappings_heap_bytes(path_mappings)
            }
            StoredSource::Magnet { uri } => uri.capacity(),
        }
        + session_dir.as_ref().map_or(0, PathBuf::capacity);
    session
        .run_disk_maintenance(heap_bytes, move || {
            let wire_id = record.key.parse().map_err(io::Error::other)?;
            if !meta.info_hash.swarm_ids().any(|(_, id)| id == wire_id) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "pending deletion metadata does not match",
                ));
            }
            record.other_key = meta
                .info_hash
                .swarm_ids()
                .map(|(_, hash)| hash.to_hex())
                .find(|key| *key != record.key);

            // Leave room for the small fixed-size replay closure and its reply handle.
            let record_budget = budget.saturating_sub(1024).saturating_sub(
                dir.capacity()
                    .max(session_dir.as_ref().map_or(0, PathBuf::capacity)),
            );
            let file_count = removal_entries(&meta).count();
            let snapshot_bytes = record.roots.len()
                * (size_of::<RootEvidence>() + file_count * size_of::<DeleteEntry>());
            if record.heap_bytes().saturating_add(snapshot_bytes) > record_budget {
                return Err(io::Error::other(
                    "pending deletion exceeds the disk job byte budget",
                ));
            }

            let [primary, also @ ..] = record.roots.as_mut_slice() else {
                return Err(io::ErrorKind::InvalidData.into());
            };
            let save = open_root(primary)?;
            if let Some(storage) = &storage {
                // Validate the live binding before granting authority to the object
                // currently named by the journal path.
                if !save.same_directory(storage.save_directory()) {
                    return Err(io::Error::other(
                        "save directory no longer matches live storage",
                    ));
                }
                primary.remember_directories(storage.owned_directories());
            }
            let saved_links = if storage
                .as_ref()
                .is_some_and(|storage| storage.manages_symlinks())
            {
                BTreeMap::new()
            } else {
                Session::capture_removal_links(session_dir.as_deref(), &meta, wire_id, &save)?
            };
            let mut evidence = Vec::with_capacity(1 + also.len());
            evidence.push(capture_root(
                &save,
                &meta,
                storage.as_deref(),
                &saved_links,
            )?);
            if !meta.is_single_file()
                && meta.total_length > 0
                && verified_bytes == Some(meta.total_length)
            {
                remember_seed_directories(primary, &save, &meta, &evidence[0]);
            }
            for root in also {
                let save = open_root(root)?;
                if let Some(volume) = &completion_volume
                    && nt_session::save_volume(&save, &root.path)? != *volume
                {
                    return Err(io::Error::other(
                        "the saved completion volume is unavailable",
                    ));
                }
                let other = capture_root(&save, &meta, None, &BTreeMap::new())?;
                verify_split_roots(&evidence[0], &other, &off_length_copies)?;
                evidence.push(other);
            }
            record.evidence = Some(evidence);
            record.validate_evidence(&meta)?;
            if record.heap_bytes() > record_budget {
                return Err(io::Error::other(
                    "pending deletion exceeds the disk job byte budget",
                ));
            }
            let kept = record.metadata_path(&dir)?;
            record.info_dictionary = !matches!(source, StoredSource::File { path, .. } | StoredSource::Seed { path, .. } if path == kept
            && std::fs::symlink_metadata(&kept).is_ok_and(|meta| meta.is_file()));
            Ok((record, meta))
        })
        .await
}

fn open_root(root: &DeleteRoot) -> io::Result<SaveDirectory> {
    SaveDirectory::open_within(&root.path, Some(&root.allowed_root), false)
}

pub(super) fn capture_root(
    save: &SaveDirectory,
    meta: &Metainfo,
    storage: Option<&BoundFileStorage>,
    saved_links: &BTreeMap<PathBuf, FileIdentity>,
) -> io::Result<RootEvidence> {
    let root = save.removal_evidence()?;
    let live = storage
        .map(BoundFileStorage::removal_reservations)
        .unwrap_or_default();
    // v2 inserts virtual padding into the storage layout, so its indices need
    // not match metainfo indices.
    let physical_indices: BTreeMap<_, _> = storage
        .into_iter()
        .flat_map(|storage| storage.layout().files().iter().enumerate())
        .filter(|(_, file)| !file.pad)
        .map(|(index, file)| (file.path.as_path(), index))
        .collect();
    let mut entries = Vec::with_capacity(removal_entries(meta).count());
    for (index, file) in removal_entries(meta) {
        let logical = removal_path(meta, index)?;
        let path = if file.is_symlink() {
            logical.clone()
        } else if let Some(storage) = storage {
            let physical_index = physical_indices
                .get(logical.as_path())
                .ok_or(io::ErrorKind::InvalidData)?;
            storage.physical_file_path(*physical_index)?
        } else {
            let partial = nt_storage::partial_file_path(&logical);
            match (
                save.removal_entry_evidence(&logical)?,
                save.removal_entry_evidence(&partial)?,
            ) {
                (Some(_), Some(_)) => {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        format!("payload index {index} has both canonical and partial files"),
                    ));
                }
                (None, Some(_)) => partial,
                _ => logical.clone(),
            }
        };
        let partial = path != logical;
        if partial && path != nt_storage::partial_file_path(&logical) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("payload index {index} has an unexpected physical path"),
            ));
        }
        let evidence = save.removal_entry_evidence(&path)?;
        let reservation = live.get(path.as_path()).copied();
        let saved_link = saved_links.get(&path).copied();
        if let Some(evidence) = evidence
            && ((storage.is_some() && !file.is_symlink() && reservation.is_none())
                || reservation.is_some_and(|(id, kind)| {
                    !evidence.matches_identity(id)
                        || (kind == RemovalKind::File && evidence.kind != RemovalKind::File)
                })
                || saved_link.is_some_and(|id| !evidence.matches_identity(id)))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("payload index {index} no longer matches its reservation"),
            ));
        }
        entries.push(DeleteEntry {
            index: u32::try_from(index).map_err(io::Error::other)?,
            partial,
            evidence,
            owned_link: evidence.is_some()
                && (reservation.is_some_and(|(_, kind)| kind == RemovalKind::Symlink)
                    || saved_link.is_some()),
        });
    }
    save.verify_removal_root(root, RemovalAttempt::Live)?;
    Ok(RootEvidence { root, entries })
}

/// Rejects a delete-with-files when an interrupted move left a file at the secondary
/// root that cannot be proven ours. A file present only at the secondary root, or at
/// both roots with different identities, is deletable only with durable proof: either
/// it is demonstrably the same file as the primary, or its identity is a journaled
/// payload with matching length. A collision leaves a destination-only file (the move refuses to
/// touch a conflicting destination); deleting it would erase data this torrent never
/// owned. Files absent at the secondary root never need proof. Genuine split roots
/// whose files lack proof conservatively refuse delete-with-files until recovery
/// re-establishes ownership; remove-without-data stays available.
fn verify_split_roots(
    primary: &RootEvidence,
    also: &RootEvidence,
    copies: &OffLengthCopies,
) -> io::Result<()> {
    for (primary_entry, also_entry) in primary.entries.iter().zip(&also.entries) {
        debug_assert_eq!(primary_entry.index, also_entry.index);
        let Some(also) = also_entry.evidence else {
            continue;
        };
        let index = also_entry.index as usize;
        // The same file observed at both roots: a hard link or an adopted payload.
        let same_primary = primary_entry
            .evidence
            .is_some_and(|primary| primary == also);
        // A journaled payload copy establishes both the identity and length created by the move.
        let recorded = copies
            .get(&index)
            .is_some_and(|(identity, len)| also.matches_identity(*identity) && also.len == *len);
        if same_primary || recorded {
            continue;
        }
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "payload index {index} exists at the secondary storage root without move \
                 evidence; refusing delete-with-files"
            ),
        ));
    }
    Ok(())
}

/// Complete multi-file seeds can come from an existing directory tree. Keep the
/// identities of parents of listed payloads so those directories can also be
/// pruned when empty, using the same evidence for live deletion and replay.
fn remember_seed_directories(
    root: &mut DeleteRoot,
    save: &SaveDirectory,
    meta: &Metainfo,
    evidence: &RootEvidence,
) {
    let mut seen: BTreeSet<_> = root
        .directories
        .iter()
        .map(|(path, _, _)| path.clone())
        .collect();
    for ((index, file), entry) in removal_entries(meta).zip(&evidence.entries) {
        if file.is_symlink() || entry.evidence.is_none() {
            continue;
        }
        let Ok(path) = removal_path(meta, index) else {
            continue;
        };
        if path.parent().is_some_and(|parent| seen.contains(parent)) {
            continue;
        }
        for parent in path
            .ancestors()
            .skip(1)
            .take_while(|path| !path.as_os_str().is_empty())
        {
            if seen.insert(parent.to_path_buf())
                && let Ok(Some(evidence)) = save.payload_directory_evidence(parent)
            {
                root.directories.push(evidence);
            }
        }
    }
}

/// Keep the save directory's last component unfollowed. Canonicalizing its
/// existing ancestors records the same local aliases storage accepts, such as
/// /var on macOS, while replay can reject any subsequent change to a symlink.
pub(super) fn absolute_save_path(path: &Path) -> io::Result<PathBuf> {
    let absolute = std::path::absolute(path.components().collect::<PathBuf>())?;
    let (Some(parent), Some(name)) = (absolute.parent(), absolute.file_name()) else {
        return absolute.canonicalize();
    };
    let mut ancestor = parent;
    let mut suffix = vec![name];
    loop {
        match ancestor.canonicalize() {
            Ok(mut resolved) => {
                resolved.extend(suffix.into_iter().rev());
                return Ok(resolved);
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let Some(name) = ancestor.file_name() else {
                    return Err(error);
                };
                suffix.push(name);
                ancestor = ancestor.parent().ok_or(error)?;
            }
            Err(error) => return Err(error),
        }
    }
}

pub(super) async fn run(
    session: &Session,
    mut entry: Entry,
    deletion: Option<(StoredDelete, Arc<Metainfo>)>,
    active_keys: Vec<String>,
    held: Option<nt_session::CommittedPayloadRemoval>,
    mutations: OutputMutationTracker,
) -> io::Result<()> {
    if let Some((record, meta)) = deletion {
        let prepared =
            prepare_live_cleanup(session, held.is_some(), record, meta, mutations.clone()).await;
        entry.stop_with_removal(held).await;
        let (record, meta, primary) = prepared?;
        return delete_payload(
            session,
            record,
            meta,
            active_keys,
            primary,
            RemovalAttempt::Live,
            mutations,
        )
        .await;
    }
    entry.stop().await;
    if let Ok(wire_id) = entry.key.parse() {
        session.forget_torrent(wire_id);
        let resume_hash = entry
            .meta
            .as_ref()
            .map(|m| m.info_hash)
            .or_else(|| entry.magnet.as_ref().map(|m| m.info_hash));
        report_state_cleanup(
            session
                .remove_torrent_state_for(
                    wire_id,
                    resume_hash,
                    active_keys
                        .into_iter()
                        .filter_map(|key| key.parse().ok())
                        .collect(),
                    false,
                )
                .await,
        );
    }
    if let StoredSource::File { path, .. } | StoredSource::Seed { path, .. } = entry.source {
        blocking(move || {
            let _ = std::fs::remove_file(path);
            Ok(())
        })
        .await?;
    }
    Ok(())
}

pub(super) async fn recover(
    session: &Session,
    dir: PathBuf,
    outputs: Arc<Outputs>,
    record: StoredDelete,
    active_keys: Vec<String>,
    synced: Arc<OnceLock<()>>,
) -> io::Result<()> {
    let mutations = outputs.mutation_tracker(record.id);
    let heap_bytes = record.heap_bytes() + dir.capacity();
    let (record, meta) = session
        .run_disk_maintenance(heap_bytes, move || {
            let meta = restore_claim(&dir, &record, &outputs)?;
            // A process restart can see a rename whose directory sync failed. Make it
            // durable before replay touches data. One successful sync covers startup recovery.
            if synced.get().is_none() {
                sync_state_dir(&dir)?;
                synced.get_or_init(|| ());
            }
            Ok((record, meta))
        })
        .await?;
    delete_payload(
        session,
        record,
        meta,
        active_keys,
        None,
        RemovalAttempt::Replay,
        mutations,
    )
    .await
}

/// Validates saved deletion metadata and narrows its claim without modifying payload.
/// Startup uses this before admitting any shared seed; replay revalidates it before deletion.
pub(super) fn restore_claim(
    dir: &Path,
    record: &StoredDelete,
    outputs: &Outputs,
) -> io::Result<Arc<Metainfo>> {
    record.validate_roots()?;
    if record.evidence.is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "legacy pending deletion has no filesystem identity evidence",
        ));
    }
    let bytes = read_capped(&record.metadata_path(dir)?, metainfo_limit())?;
    let mut meta = if record.info_dictionary {
        Metainfo::from_info_bytes(&bytes)
    } else {
        Metainfo::from_bytes(&bytes)
    }
    .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    if let Some(name) = &record.root_name {
        meta.set_storage_root_name(name.clone())
            .map_err(io::Error::other)?;
    }
    meta.set_storage_path_mappings(record.path_mappings.clone())
        .map_err(io::Error::other)?;
    if !meta
        .info_hash
        .swarm_ids()
        .any(|(_, id)| id.to_hex() == record.key)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "pending deletion metadata does not match",
        ));
    }
    record.validate_evidence(&meta)?;
    outputs.recover_removal(record.id, OutputPaths::for_removal(&meta, record)?)?;
    Ok(Arc::new(meta))
}

type BoundCleanup = io::Result<(SaveDirectory, io::Result<()>)>;

async fn prepare_live_cleanup(
    session: &Session,
    live: bool,
    record: StoredDelete,
    meta: Arc<Metainfo>,
    mutations: OutputMutationTracker,
) -> io::Result<(StoredDelete, Arc<Metainfo>, Option<BoundCleanup>)> {
    if !live || !meta.files.iter().any(|file| file.is_symlink()) {
        return Ok((record, meta, None));
    }
    session
        .run_disk_maintenance(record.heap_bytes(), move || {
            let evidence = record.validate_evidence(&meta)?;
            let primary = bind_and_remove_links(
                &record.roots[0],
                &evidence[0],
                &meta,
                RemovalAttempt::Live,
                mutations,
            );
            Ok((record, meta, Some(primary)))
        })
        .await
}

async fn delete_payload(
    session: &Session,
    record: StoredDelete,
    meta: Arc<Metainfo>,
    active_keys: Vec<String>,
    mut primary: Option<BoundCleanup>,
    attempt: RemovalAttempt,
    mutations: OutputMutationTracker,
) -> io::Result<()> {
    let id = record
        .key
        .parse()
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    let info_hash = meta.info_hash;
    let payload = session
        .run_disk_maintenance(record.heap_bytes(), move || {
            // Validate every root's layout and index coverage before mutating any root.
            let evidence = record.validate_evidence(&meta)?;
            let mut first = None;
            for (root, evidence) in record.roots.iter().zip(evidence) {
                let bound = primary.take().unwrap_or_else(|| {
                    bind_and_remove_links(root, evidence, &meta, attempt, mutations.clone())
                });
                let result = bound.and_then(|(save, links)| {
                    save.verify_removal_root(evidence.root, attempt)?;
                    let files =
                        delete_content(&save, &root.directories, &evidence.entries, &meta, attempt);
                    links.and(files)
                });
                if let Err(error) = result {
                    first.get_or_insert_with(|| {
                        io::Error::new(
                            error.kind(),
                            format!("save directory {}: {error}", root.path.display()),
                        )
                    });
                }
            }
            first.map_or(Ok(()), Err)
        })
        .await;
    session.forget_torrent(id);
    let state = session
        .remove_torrent_state_for(
            id,
            Some(info_hash),
            active_keys
                .into_iter()
                .filter_map(|key| key.parse().ok())
                .collect(),
            payload.is_err(),
        )
        .await;
    payload.and(state)
}

fn bind_and_remove_links(
    root: &DeleteRoot,
    evidence: &RootEvidence,
    meta: &Metainfo,
    attempt: RemovalAttempt,
    mutations: OutputMutationTracker,
) -> BoundCleanup {
    let save = SaveDirectory::open_within_tracked(
        &root.path,
        Some(&root.allowed_root),
        false,
        Some(mutations),
    )?;
    save.verify_removal_root(evidence.root, attempt)?;
    let owned_links = removal_entries(meta)
        .zip(&evidence.entries)
        .filter_map(|((index, _), entry)| entry.owned_link.then_some((index, entry.evidence)))
        .map(|(index, evidence)| Ok((removal_path(meta, index)?, evidence)))
        .collect::<io::Result<BTreeMap<_, _>>>()?;
    let links = if owned_links.is_empty() {
        Ok(())
    } else {
        Session::remove_journaled_links(
            meta,
            &save,
            |path| owned_links.get(path).copied().flatten(),
            attempt,
        )
    };
    Ok((save, links))
}

fn report_state_cleanup(result: io::Result<()>) {
    if let Err(error) = result {
        tracing::warn!("cannot delete the state files of a removed torrent: {error}");
    }
}

pub(super) fn discard_metadata(dir: &Path, record: &StoredDelete) {
    let result = record.metadata_path(dir).and_then(std::fs::remove_file);
    if let Err(error) = result
        && error.kind() != io::ErrorKind::NotFound
    {
        tracing::warn!("cannot delete the metadata of a removed torrent: {error}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nt_storage::{LayoutFile, StorageLayout};

    fn root_evidence(save: &SaveDirectory) -> RootEvidence {
        RootEvidence {
            root: save.removal_evidence().unwrap(),
            entries: vec![DeleteEntry {
                index: 0,
                partial: false,
                evidence: save
                    .removal_entry_evidence(std::path::Path::new("payload"))
                    .unwrap(),
                owned_link: false,
            }],
        }
    }

    #[test]
    fn secondary_delete_proof_requires_matching_identity_and_length() {
        let primary_dir = tempfile::tempdir().unwrap();
        let secondary_dir = tempfile::tempdir().unwrap();
        let primary = SaveDirectory::open(primary_dir.path()).unwrap();
        let secondary = SaveDirectory::open(secondary_dir.path()).unwrap();
        let payload = secondary_dir.path().join("payload");
        std::fs::write(&payload, b"data").unwrap();
        let layout = StorageLayout::new(
            vec![LayoutFile {
                path: "payload".into(),
                length: 4,
                pad: false,
            }],
            4,
        )
        .unwrap();
        let prepared = layout.output_path_keys_in(&secondary).unwrap();
        let identity = prepared.keys().next().unwrap().file_identity().unwrap();
        let primary = root_evidence(&primary);
        let secondary = root_evidence(&secondary);
        let mut copies = OffLengthCopies::new();

        copies.insert(0, (identity, 4));
        assert!(verify_split_roots(&primary, &secondary, &copies).is_ok());

        // The identity still matches, but the journaled length does not describe the live file.
        copies.insert(0, (identity, 3));
        let error = verify_split_roots(&primary, &secondary, &copies).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(std::fs::read(payload).unwrap(), b"data");
    }
}
