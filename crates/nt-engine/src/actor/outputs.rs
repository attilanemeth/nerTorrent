//! Library-level output claims, including torrents without a session handle.

use std::collections::{BTreeSet, HashMap};
use std::io;
use std::ops::Bound::{Included, Unbounded};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use nt_api::TorrentId;
use nt_api::command::{CommandError, CommandErrorCode};
use nt_metainfo::Metainfo;
use nt_storage::{LayoutFile, StorageLayout};

use super::cmd_err;

fn output_layout(meta: &Metainfo) -> io::Result<Arc<StorageLayout>> {
    let files = meta
        .files
        .iter()
        .filter(|file| !file.pad)
        .map(|file| {
            let mut path = PathBuf::new();
            if !meta.is_single_file() {
                path.push(&meta.name);
            }
            path.extend(&file.path);
            // The claim tracks locations, including empty and skipped files and BEP 47 links.
            LayoutFile {
                path,
                length: 0,
                pad: false,
            }
        })
        .collect();
    StorageLayout::new(files, 1)
        .map(Arc::new)
        .map_err(io::Error::other)
}

#[derive(PartialEq, Eq)]
pub(super) struct OutputPaths(BTreeSet<Vec<String>>);

pub(super) type ResolvedOutput = (Arc<StorageLayout>, OutputPaths);

pub(super) enum RestoredOutput {
    Known(ResolvedOutput),
    UnverifiedMagnet(OutputPaths),
}

impl OutputPaths {
    pub(super) fn for_metainfo(meta: &Metainfo, root: &Path) -> io::Result<ResolvedOutput> {
        let layout = output_layout(meta)?;
        let paths = Self::resolve(&layout, root)?;
        Ok((layout, paths))
    }

    /// Uses storage's case folding and save-root resolution without creating directories.
    pub(super) fn resolve(layout: &StorageLayout, root: &Path) -> io::Result<Self> {
        Ok(Self(
            layout
                .output_path_keys(root)?
                .iter()
                .map(|key| key.components().to_vec())
                .collect(),
        ))
    }

    /// Legacy magnets may have written payload without a surviving metadata cache.
    /// Resolve a marker below the save root with the same rules as a regular output.
    pub(super) fn possible_magnet_root(root: &Path) -> io::Result<Self> {
        let layout = StorageLayout::new(
            vec![LayoutFile {
                path: "_".into(),
                length: 0,
                pad: false,
            }],
            1,
        )
        .map_err(io::Error::other)?;
        let paths = Self::resolve(&layout, root)?;
        Ok(Self(
            paths
                .0
                .into_iter()
                .map(|mut path| {
                    path.pop();
                    path
                })
                .collect(),
        ))
    }

    fn conflicts_with(&self, other: &Self) -> bool {
        if self.0.len() > other.0.len() {
            return other.conflicts_with(self);
        }
        self.0.iter().any(|key| {
            let query = key.as_slice();
            (1..query.len()).any(|len| other.0.contains(&query[..len]))
                || other
                    .0
                    .range::<[String], _>((Included(query), Unbounded))
                    .next()
                    .is_some_and(|path| path.starts_with(query))
        })
    }
}

#[derive(Default)]
struct Claim {
    layout: Option<Arc<StorageLayout>>,
    paths: Vec<OutputPaths>,
    moving_to: Option<OutputPaths>,
    possible_magnet_root: Option<OutputPaths>,
    removing: bool,
    unresolved: bool,
}

impl Claim {
    fn paths(&self) -> impl Iterator<Item = &OutputPaths> {
        self.paths.iter().chain(&self.moving_to)
    }

    fn new(output: Option<ResolvedOutput>) -> Self {
        output.map_or_else(Self::default, |(layout, paths)| Self {
            layout: Some(layout),
            paths: vec![paths],
            ..Self::default()
        })
    }
}

/// The engine updates claims, and session workers claim newly resolved magnet outputs.
/// Hold the mutex only for comparisons and updates of already resolved paths.
#[derive(Default)]
pub(super) struct Outputs(Mutex<HashMap<TorrentId, Claim>>);

impl Outputs {
    fn conflict(
        claims: &HashMap<TorrentId, Claim>,
        id: TorrentId,
        paths: &OutputPaths,
    ) -> Option<CommandError> {
        let (other, claim) = claims.iter().find(|(other, claim)| {
            **other != id && claim.paths().any(|held| held.conflicts_with(paths))
        })?;
        let code = if claim.removing {
            CommandErrorCode::Busy
        } else {
            CommandErrorCode::Duplicate
        };
        Some(cmd_err(
            code,
            format!("output path conflicts with torrent {}", other.0),
        ))
    }

    pub(super) fn insert(
        &self,
        id: TorrentId,
        output: Option<ResolvedOutput>,
    ) -> Result<(), CommandError> {
        let mut claims = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((_, paths)) = &output
            && let Some(error) = Self::conflict(&claims, id, paths)
        {
            return Err(error);
        }
        claims.insert(id, Claim::new(output));
        Ok(())
    }

    pub(super) fn restore(&self, id: TorrentId, output: io::Result<RestoredOutput>) {
        let claim = match output {
            Ok(RestoredOutput::Known(output)) => Claim::new(Some(output)),
            Ok(RestoredOutput::UnverifiedMagnet(root)) => Claim {
                possible_magnet_root: Some(root),
                ..Claim::default()
            },
            Err(error) => {
                tracing::warn!(id = id.0, %error, "cannot resolve the torrent output path");
                Claim {
                    unresolved: true,
                    ..Claim::default()
                }
            }
        };
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id, claim);
    }

    pub(super) fn adopt(&self, id: TorrentId, meta: &Metainfo, root: &Path) -> io::Result<()> {
        let (layout, paths) = OutputPaths::for_metainfo(meta, root)?;
        let mut claims = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(error) = Self::conflict(&claims, id, &paths) {
            return Err(io::Error::other(error.message));
        }
        let claim = claims
            .get_mut(&id)
            .filter(|c| !c.removing)
            .ok_or_else(|| io::Error::other("the torrent is being removed"))?;
        claim.layout = Some(layout);
        claim.unresolved = false;
        claim.possible_magnet_root = None;
        if !claim.paths.contains(&paths) {
            claim.paths.push(paths);
        }
        Ok(())
    }

    pub(super) fn layout(&self, id: TorrentId) -> Option<Arc<StorageLayout>> {
        let claims = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        claims.get(&id)?.layout.clone()
    }

    pub(super) fn begin_move(&self, id: TorrentId, paths: OutputPaths) -> Result<(), CommandError> {
        let mut claims = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(error) = Self::conflict(&claims, id, &paths) {
            return Err(error);
        }
        if let Some(claim) = claims.get_mut(&id) {
            claim.moving_to = Some(paths);
        }
        Ok(())
    }

    pub(super) fn finish_move(&self, id: TorrentId, moved: bool, uncertain: bool) {
        let mut claims = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(claim) = claims.get_mut(&id)
            && let Some(paths) = claim.moving_to.take()
        {
            if moved {
                claim.paths.clear();
            }
            if (moved || uncertain) && !claim.paths.contains(&paths) {
                claim.paths.push(paths);
            }
        }
    }

    /// Freezes the claim before a detached removal. Only an exclusive, known layout may
    /// be deleted. Keep its claim until deletion finishes so a magnet cannot adopt it.
    pub(super) fn begin_removal(&self, id: TorrentId, delete_files: bool) -> bool {
        let mut claims = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(claim) = claims.get(&id) else {
            return false;
        };
        let exclusive = delete_files
            && !claim.paths.is_empty()
            && !claims
                .values()
                .any(|other| other.unresolved && !other.removing)
            && claim.paths().all(|paths| {
                Self::conflict(&claims, id, paths).is_none()
                    && !claims.iter().any(|(other, claim)| {
                        *other != id
                            && !claim.removing
                            && claim
                                .possible_magnet_root
                                .as_ref()
                                .is_some_and(|root| root.conflicts_with(paths))
                    })
            });
        if let Some(claim) = claims.get_mut(&id) {
            claim.removing = true;
        }
        exclusive
    }

    pub(super) fn release(&self, id: TorrentId) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&id);
    }
}
