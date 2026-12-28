//! Library-level output claims, including torrents without a session handle.

mod comparison;
mod identity;

use std::collections::{BTreeSet, HashMap};
use std::io;
use std::ops::Bound::{Included, Unbounded};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use nt_api::TorrentId;
use nt_api::command::{CommandError, CommandErrorCode};
use nt_metainfo::Metainfo;
use nt_storage::bound::{ClaimPath, ClaimProbe};
use nt_storage::{LayoutFile, OutputPathKey, StorageLayout, partial_file_path};

use self::comparison::{Check, Comparison, Competitor};
use super::cmd_err;
use crate::store::{DeleteRoot, StoredDelete};

const MAX_CLAIM_ATTEMPTS: usize = 4;

fn output_layout(meta: &Metainfo) -> io::Result<Arc<StorageLayout>> {
    let mut files: Vec<_> = meta
        .files
        .iter()
        .enumerate()
        .filter(|(_, file)| !file.pad)
        .map(|(index, _)| {
            let path = meta.storage_file_path(index).iter().collect();
            // The claim tracks locations, including empty and skipped files and BEP 47 links.
            LayoutFile {
                path,
                length: 0,
                pad: false,
            }
        })
        .collect();
    files.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    StorageLayout::new(files, 1)
        .map(Arc::new)
        .map_err(io::Error::other)
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct OutputRoot {
    pub path: PathBuf,
    allowed: PathBuf,
}

impl From<&DeleteRoot> for OutputRoot {
    fn from(root: &DeleteRoot) -> Self {
        Self {
            path: root.path.clone(),
            allowed: root.allowed_root.clone(),
        }
    }
}

impl OutputRoot {
    pub(super) fn heap_bytes(&self) -> usize {
        self.path.capacity() + self.allowed.capacity()
    }
}

pub(super) struct OutputPaths {
    root: OutputRoot,
    root_key: OutputPathKey,
    files: BTreeSet<OutputPathKey>,
    layout: Option<Arc<StorageLayout>>,
}

impl PartialEq for OutputPaths {
    fn eq(&self, other: &Self) -> bool {
        self.root_key == other.root_key && self.files == other.files
    }
}

impl Eq for OutputPaths {}

pub(super) type ResolvedOutput = Arc<OutputPaths>;

pub(super) enum RestoredOutput {
    Known(ResolvedOutput),
    UnverifiedMagnet(ResolvedOutput),
}

impl OutputPaths {
    pub(super) fn for_metainfo(meta: &Metainfo, root: OutputRoot) -> io::Result<ResolvedOutput> {
        Ok(Self::resolve(output_layout(meta)?, root))
    }

    pub(super) fn for_removal(
        meta: &Metainfo,
        record: &StoredDelete,
    ) -> io::Result<Vec<ResolvedOutput>> {
        let layout = output_layout(meta)?;
        Ok(record
            .roots
            .iter()
            .map(|root| Self::resolve(Arc::clone(&layout), root.into()))
            .collect())
    }

    /// Uses storage's case folding at the already resolved save root.
    pub(super) fn resolve(layout: Arc<StorageLayout>, root: OutputRoot) -> ResolvedOutput {
        Arc::new(Self {
            root_key: OutputPathKey::from_path(&root.path),
            root,
            files: layout.output_path_keys_at_partial(Path::new("")),
            layout: Some(layout),
        })
    }

    /// Legacy magnets may have written payload without a surviving metadata cache.
    /// An empty relative key reserves the whole root.
    pub(super) fn whole_root(root: OutputRoot) -> ResolvedOutput {
        Arc::new(Self {
            root_key: OutputPathKey::from_path(&root.path),
            root,
            files: BTreeSet::from([OutputPathKey::from_path(Path::new(""))]),
            layout: None,
        })
    }

    pub(super) fn at_root(&self, root: OutputRoot) -> ResolvedOutput {
        match &self.layout {
            Some(layout) => Self::resolve(Arc::clone(layout), root),
            None => Self::whole_root(root),
        }
    }

    fn observe<'a>(
        &'a self,
        probe: &'a mut ClaimProbe,
    ) -> impl Iterator<Item = io::Result<ClaimPath>> + 'a {
        let paths = self
            .layout
            .iter()
            .flat_map(|layout| layout.files())
            .flat_map(|file| [file.path.clone(), partial_file_path(&file.path)])
            .map(Some);
        let whole = self.layout.is_none().then_some(None);
        paths.chain(whole).map(|path| {
            #[cfg(test)]
            tests::OBSERVATIONS.with(|count| count.set(count.get() + 1));
            probe.observe(&self.root.path, &self.root.allowed, path.as_deref())
        })
    }

    fn conflicts_with(&self, other: &Self) -> bool {
        if self.files.is_empty() || other.files.is_empty() {
            return false;
        }
        let root = self.root_key.components();
        let other_root = other.root_key.components();
        if root == other_root {
            let (small, large) = if self.files.len() <= other.files.len() {
                (self, other)
            } else {
                (other, self)
            };
            return small
                .files
                .iter()
                .any(|key| large.contains_overlap(key.components()));
        }
        if let Some(prefix) = root.strip_prefix(other_root) {
            return self.conflicts_with_parent(other, prefix);
        }
        other_root
            .strip_prefix(root)
            .is_some_and(|prefix| other.conflicts_with_parent(self, prefix))
    }

    fn conflicts_with_parent(&self, parent: &Self, prefix: &[String]) -> bool {
        // A parent output can obstruct the nested root itself. Otherwise compare
        // only the parent's outputs beneath that root, using relative names.
        parent.contains_ancestor(prefix)
            || parent
                .below(prefix)
                .any(|path| self.contains_overlap(&path[prefix.len()..]))
    }

    fn contains_ancestor(&self, query: &[String]) -> bool {
        (0..query.len()).any(|len| self.files.contains(&query[..len]))
    }

    fn contains_overlap(&self, query: &[String]) -> bool {
        self.contains_ancestor(query) || self.below(query).next().is_some()
    }

    fn below(&self, prefix: &[String]) -> impl Iterator<Item = &[String]> {
        self.files
            .range::<[String], _>((Included(prefix), Unbounded))
            .map(OutputPathKey::components)
            .take_while(|path| path.starts_with(prefix))
    }
}

#[derive(Default)]
struct Claim {
    read_only: bool,
    root: Option<OutputRoot>,
    paths: Vec<ResolvedOutput>,
    moving_to: Option<MoveClaim>,
    possible_magnet_root: Option<ResolvedOutput>,
    pending_roots: Vec<ResolvedOutput>,
    extra_removal_paths: Vec<ResolvedOutput>,
    removal: RemovalState,
    unresolved: bool,
    /// Verified magnet metadata, available as soon as the output is reserved.
    magnet_meta: Option<Arc<Metainfo>>,
}

#[derive(Default, PartialEq, Eq)]
enum RemovalState {
    #[default]
    Active,
    Preparing,
    Published,
}

struct MoveClaim {
    root: OutputRoot,
    paths: Option<ResolvedOutput>,
}

impl Claim {
    fn paths(&self) -> impl Iterator<Item = &ResolvedOutput> {
        self.paths
            .iter()
            .chain(
                self.moving_to
                    .iter()
                    .filter_map(|target| target.paths.as_ref()),
            )
            .chain(&self.extra_removal_paths)
    }

    fn layout(&self) -> Option<&Arc<StorageLayout>> {
        self.paths.first()?.layout.as_ref()
    }
}

#[derive(Default)]
struct ClaimTable {
    revision: u64,
    claims: HashMap<TorrentId, Claim>,
}

impl ClaimTable {
    fn compare(&self, id: TorrentId, candidates: Vec<ResolvedOutput>, check: Check) -> Comparison {
        let mut comparison = Comparison {
            read_only: false,
            candidates,
            competitors: Vec::new(),
            pending: Vec::new(),
            unresolved: false,
            check,
        };
        // An empty layout reserves nothing. In contrast, an entirely unknown
        // layout cannot authorize deleting files.
        if !comparison
            .candidates
            .iter()
            .any(|paths| !paths.files.is_empty())
        {
            return comparison;
        }
        for (&other, claim) in &self.claims {
            if other == id {
                continue;
            }
            let competitor = |paths: &ResolvedOutput| Competitor {
                read_only: claim.read_only,
                id: other,
                paths: Arc::clone(paths),
                removing: claim.removal != RemovalState::Active,
            };
            comparison.competitors.extend(
                claim
                    .paths()
                    .filter(|paths| !paths.files.is_empty())
                    .map(competitor),
            );
            if !matches!(check, Check::Admission { .. }) && claim.removal != RemovalState::Published
            {
                comparison.unresolved |= check.deleting() && claim.unresolved;
                comparison
                    .competitors
                    .extend(claim.possible_magnet_root.iter().map(competitor));
            }
            // A replay checks the restored library and already narrowed removals.
            // Two records can reserve the same whole root for unrelated payloads.
            if matches!(
                check,
                Check::Admission { pending: true } | Check::MoveSource | Check::LiveRemoval
            ) {
                comparison
                    .pending
                    .extend(claim.pending_roots.iter().map(competitor));
            }
        }
        comparison
    }
}

/// Shared by the engine, magnet adoption workers and deletion recovery. All
/// ownership edits advance the revision. The mutex never covers filesystem I/O.
#[derive(Default)]
pub(super) struct Outputs {
    table: Mutex<ClaimTable>,
    #[cfg(test)]
    after_snapshot: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Outputs {
    #[cfg(test)]
    pub(super) fn after_next_snapshot(&self, hook: impl FnOnce() + Send + 'static) {
        *self.after_snapshot.lock().unwrap() = Some(Box::new(hook));
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ClaimTable> {
        self.table.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn update<T>(&self, edit: impl FnOnce(&mut HashMap<TorrentId, Claim>) -> T) -> T {
        let mut table = self.lock();
        let result = edit(&mut table.claims);
        table.revision += 1;
        result
    }

    fn transact<T, const N: usize>(
        &self,
        snapshot: impl Fn(&ClaimTable) -> Result<[Comparison; N], CommandError>,
        extras: &[OutputRoot],
        publish: impl FnOnce(
            &mut HashMap<TorrentId, Claim>,
            bool,
            Vec<ResolvedOutput>,
        ) -> Result<T, CommandError>,
    ) -> Result<T, CommandError> {
        for _ in 0..MAX_CLAIM_ATTEMPTS {
            let (revision, mut comparisons) = {
                let table = self.lock();
                (table.revision, snapshot(&table)?)
            };
            #[cfg(test)]
            {
                let hook = self.after_snapshot.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
            let mut additional = Vec::new();
            let decision = comparisons
                .iter_mut()
                .try_fold(true, |exclusive, comparison| {
                    additional.extend(comparison.include_removal_roots(extras));
                    comparison.check().map(|current| exclusive && current)
                });
            let mut table = self.lock();
            if table.revision == revision {
                let result = publish(&mut table.claims, decision?, additional)?;
                table.revision += 1;
                return Ok(result);
            }
        }
        Err(cmd_err(
            CommandErrorCode::Busy,
            "output claims changed during inspection; retry the command",
        ))
    }

    pub(super) fn register_unresolved(&self, id: TorrentId, root: Option<OutputRoot>) {
        self.update(|claims| {
            claims.insert(
                id,
                Claim {
                    root,
                    ..Claim::default()
                },
            )
        });
    }

    #[cfg(test)]
    pub(super) fn insert(&self, id: TorrentId, paths: ResolvedOutput) -> Result<(), CommandError> {
        self.insert_with_access(id, paths, false)
    }

    pub(super) fn set_read_only(&self, id: TorrentId) {
        self.update(|claims| {
            if let Some(claim) = claims.get_mut(&id) {
                claim.read_only = true;
            }
        });
    }

    /// Validates the complete restored graph before any torrent or deletion starts.
    pub(super) fn validate_read_only(&self) -> Result<(), CommandError> {
        let mut comparisons = Vec::new();
        {
            let table = self.lock();
            let seeds: Vec<_> = table
                .claims
                .iter()
                .filter(|(_, claim)| claim.read_only)
                .collect();
            for (_, claim) in &seeds {
                if claim.unresolved || claim.paths.is_empty() || claim.moving_to.is_some() {
                    return Err(cmd_err(
                        CommandErrorCode::InvalidState,
                        "cannot resolve restored seed-only output claims",
                    ));
                }
            }
            // Active seeds may overlap each other and have the same set of writer
            // competitors. Compare their union once, rather than observing every
            // writer again for each seed. Observations live only for this check.
            // Exceptional removal states keep their per-ID exclusions.
            let batch = seeds.iter().all(|(_, claim)| {
                claim.removal == RemovalState::Active && claim.pending_roots.is_empty()
            });
            let groups: Vec<_> = if batch {
                seeds.first().map_or_else(Vec::new, |(id, _)| {
                    vec![(
                        **id,
                        seeds
                            .iter()
                            .flat_map(|(_, claim)| claim.paths.clone())
                            .collect(),
                    )]
                })
            } else {
                seeds
                    .iter()
                    .map(|(id, claim)| (**id, claim.paths.clone()))
                    .collect()
            };
            tracing::info!(
                seed_only_torrents = seeds.len(),
                ownership_passes = groups.len(),
                "validating restored seed-only ownership"
            );
            for (id, candidates) in groups {
                let mut comparison =
                    table.compare(id, candidates, Check::Admission { pending: true });
                comparison.read_only = true;
                // Unknown writer layouts reserve their whole root during restoration.
                for (&other, writer) in &table.claims {
                    if other != id
                        && !writer.read_only
                        && writer.pending_roots.is_empty()
                        && (writer.unresolved || writer.paths.is_empty())
                    {
                        let root = writer.root.clone().ok_or_else(|| {
                            cmd_err(
                                CommandErrorCode::InvalidState,
                                "cannot resolve restored writer output claims",
                            )
                        })?;
                        comparison.competitors.push(Competitor {
                            read_only: false,
                            id: other,
                            paths: OutputPaths::whole_root(root),
                            removing: writer.removal != RemovalState::Active,
                        });
                    }
                }
                comparisons.push(comparison);
            }
        }
        for mut comparison in comparisons {
            comparison.check()?;
        }
        tracing::info!("restored seed-only ownership validated");
        Ok(())
    }

    pub(super) fn insert_with_access(
        &self,
        id: TorrentId,
        paths: ResolvedOutput,
        read_only: bool,
    ) -> Result<(), CommandError> {
        self.transact(
            |table| {
                let mut comparison = table.compare(
                    id,
                    vec![Arc::clone(&paths)],
                    Check::Admission { pending: true },
                );
                comparison.read_only = read_only;
                Ok([comparison])
            },
            &[],
            |claims, _, _| {
                claims.insert(
                    id,
                    Claim {
                        read_only,
                        root: Some(paths.root.clone()),
                        paths: vec![Arc::clone(&paths)],
                        ..Claim::default()
                    },
                );
                Ok(())
            },
        )
    }

    pub(super) fn restore(
        &self,
        id: TorrentId,
        root: Option<OutputRoot>,
        output: io::Result<RestoredOutput>,
        interrupted_move: Option<ResolvedOutput>,
    ) {
        let mut claim = Claim {
            root,
            ..Claim::default()
        };
        match output {
            Ok(RestoredOutput::Known(output)) => claim.paths.push(output),
            Ok(RestoredOutput::UnverifiedMagnet(root)) => claim.possible_magnet_root = Some(root),
            Err(error) => {
                tracing::warn!(id = id.0, %error, "cannot resolve the torrent output path");
                claim.unresolved = true;
            }
        }
        claim.paths.extend(interrupted_move);
        self.update(|claims| claims.insert(id, claim));
    }

    /// Reject a lexical overlap with a frozen claim before queueing disk work.
    pub(super) fn check_removing_overlap(
        &self,
        candidate: &OutputPaths,
    ) -> Result<(), CommandError> {
        if let Some((id, _)) = self.lock().claims.iter().find(|(_, claim)| {
            claim.removal != RemovalState::Active
                && claim.paths().any(|paths| candidate.conflicts_with(paths))
        }) {
            return Err(cmd_err(
                CommandErrorCode::Busy,
                format!("output path conflicts with torrent {}", id.0),
            ));
        }
        Ok(())
    }

    pub(super) fn adopt(&self, id: TorrentId, meta: &Arc<Metainfo>, root: &Path) -> io::Result<()> {
        self.claim_magnet(id, meta, root).map_err(|error| {
            let kind = if error.code == CommandErrorCode::Busy {
                io::ErrorKind::WouldBlock
            } else {
                io::ErrorKind::Other
            };
            io::Error::new(kind, error.message)
        })
    }

    fn magnet_claim(table: &ClaimTable, id: TorrentId) -> Result<&Claim, CommandError> {
        table
            .claims
            .get(&id)
            .filter(|claim| claim.removal == RemovalState::Active)
            .ok_or_else(|| cmd_err(CommandErrorCode::Busy, "the torrent is being removed"))
    }

    fn magnet_root<'a>(claim: &'a Claim, root: &Path) -> Result<&'a OutputRoot, CommandError> {
        claim
            .root
            .iter()
            .chain(claim.moving_to.iter().map(|target| &target.root))
            .find(|candidate| candidate.path == root)
            .ok_or_else(|| {
                cmd_err(
                    CommandErrorCode::Busy,
                    "the torrent save directory changed; retry the command",
                )
            })
    }

    pub(super) fn claim_magnet(
        &self,
        id: TorrentId,
        meta: &Arc<Metainfo>,
        root: &Path,
    ) -> Result<(), CommandError> {
        let recorded = Self::magnet_root(Self::magnet_claim(&self.lock(), id)?, root)?.clone();
        let paths =
            OutputPaths::for_metainfo(meta, recorded).map_err(|error| super::io_err(&error))?;
        self.transact(
            |table| {
                let claim = Self::magnet_claim(table, id)?;
                if Self::magnet_root(claim, root)? != &paths.root {
                    return Err(cmd_err(
                        CommandErrorCode::Busy,
                        "the torrent save directory changed; retry the command",
                    ));
                }
                // A restored magnet can confirm its existing exact outputs even
                // while replay holds a broad pending-root reservation.
                let pending = !claim.paths.contains(&paths);
                Ok([table.compare(id, vec![Arc::clone(&paths)], Check::Admission { pending })])
            },
            &[],
            |claims, _, _| {
                let claim = claims.get_mut(&id).expect("magnet claim was checked");
                claim.magnet_meta = Some(Arc::clone(meta));
                claim.unresolved = false;
                claim.possible_magnet_root = None;
                if !claim
                    .paths
                    .iter()
                    .any(|existing| existing.root == paths.root && **existing == *paths)
                {
                    claim.paths.push(Arc::clone(&paths));
                }
                Ok(())
            },
        )
    }

    pub(super) fn layout(&self, id: TorrentId) -> Option<Arc<StorageLayout>> {
        self.lock().claims.get(&id)?.layout().cloned()
    }

    pub(super) fn begin_move(&self, id: TorrentId, root: OutputRoot) -> Result<bool, CommandError> {
        let paths = self
            .layout(id)
            .map(|layout| OutputPaths::resolve(layout, root.clone()));
        let before_metadata = paths.is_none();
        self.transact(
            |table| {
                // A magnet worker may have supplied metadata since we read the layout.
                if before_metadata
                    && table
                        .claims
                        .get(&id)
                        .is_some_and(|claim| claim.layout().is_some())
                {
                    return Err(cmd_err(
                        CommandErrorCode::Busy,
                        "metadata arrived during the path change; retry the command",
                    ));
                }
                // A restored library may contain aliases of the source. Keep
                // every possible source after a move with uncertain cleanup.
                let sources = table
                    .claims
                    .get(&id)
                    .into_iter()
                    .flat_map(|claim| &claim.paths)
                    .cloned()
                    .collect();
                Ok([
                    table.compare(id, sources, Check::MoveSource),
                    table.compare(
                        id,
                        paths.iter().cloned().collect(),
                        Check::Admission { pending: true },
                    ),
                ])
            },
            &[],
            |claims, _, _| {
                if let Some(claim) = claims.get_mut(&id) {
                    claim.moving_to = Some(MoveClaim {
                        root,
                        paths: paths.clone(),
                    });
                }
                Ok(before_metadata)
            },
        )
    }

    pub(super) fn finish_move(&self, id: TorrentId, moved: bool, uncertain: bool) {
        self.update(|claims| {
            if let Some(claim) = claims.get_mut(&id)
                && let Some(target) = claim.moving_to.take()
            {
                if moved {
                    claim.root = Some(target.root);
                    if target.paths.is_some() {
                        claim.paths.clear();
                    }
                }
                if (moved || uncertain)
                    && let Some(paths) = target.paths
                    && !claim
                        .paths
                        .iter()
                        .any(|existing| existing.root == paths.root && **existing == *paths)
                {
                    claim.paths.push(paths);
                }
            }
        });
    }

    /// Checks a frozen claim before capturing removal evidence. Only an exclusive, known
    /// layout may be deleted. Keep its claim until deletion finishes.
    pub(super) fn inspect_removal(
        &self,
        id: TorrentId,
        roots: &[OutputRoot],
    ) -> Result<(bool, Option<Arc<Metainfo>>), CommandError> {
        self.transact(
            |table| {
                let paths = table
                    .claims
                    .get(&id)
                    .filter(|claim| {
                        claim.removal == RemovalState::Preparing && claim.layout().is_some()
                    })
                    .into_iter()
                    .flat_map(Claim::paths)
                    .cloned()
                    .collect();
                Ok([table.compare(id, paths, Check::LiveRemoval)])
            },
            roots,
            |claims, exclusive, extra| {
                if exclusive && let Some(claim) = claims.get_mut(&id) {
                    claim.extra_removal_paths = extra;
                    return Ok((true, claim.magnet_meta.clone()));
                }
                Ok((false, None))
            },
        )
    }

    /// Reserve every queued record before accepting adds or moves. Recovery narrows
    /// each reservation once the metainfo can be checked against the restored library.
    pub(super) fn reserve_pending(&self, record: &StoredDelete) -> io::Result<()> {
        record.validate_roots()?;
        let pending_roots = record
            .roots
            .iter()
            .map(|root| OutputPaths::whole_root(root.into()))
            .collect();
        self.update(|claims| {
            claims.insert(
                record.id,
                Claim {
                    pending_roots,
                    removal: RemovalState::Published,
                    ..Claim::default()
                },
            )
        });
        Ok(())
    }

    pub(super) fn recover_removal(
        &self,
        id: TorrentId,
        paths: Vec<ResolvedOutput>,
    ) -> io::Result<()> {
        self.transact(
            |table| Ok([table.compare(id, paths.clone(), Check::Replay)]),
            &[],
            |claims, exclusive, _| {
                if !exclusive {
                    return Err(cmd_err(
                        CommandErrorCode::Busy,
                        "pending deletion overlaps another torrent",
                    ));
                }
                claims.insert(
                    id,
                    Claim {
                        paths: paths.clone(),
                        removal: RemovalState::Published,
                        ..Claim::default()
                    },
                );
                Ok(())
            },
        )
        .map_err(|error| io::Error::other(error.message))
    }

    /// Freeze adoption while keeping possible roots protected until publication.
    pub(super) fn freeze_removal(&self, id: TorrentId) {
        self.update(|claims| {
            if let Some(claim) = claims.get_mut(&id) {
                claim.removal = RemovalState::Preparing;
            }
        });
    }

    pub(super) fn set_removing(&self, id: TorrentId, removing: bool) {
        self.update(|claims| {
            if let Some(claim) = claims.get_mut(&id) {
                claim.removal = if removing {
                    RemovalState::Published
                } else {
                    claim.extra_removal_paths.clear();
                    RemovalState::Active
                };
            }
        });
    }

    pub(super) fn release(&self, id: TorrentId) {
        self.update(|claims| claims.remove(&id));
    }
}
#[cfg(test)]
mod tests;

#[cfg(test)]
mod admission_bench;
