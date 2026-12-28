//! Decide ownership from a snapshot of the library's claims.

use std::sync::Arc;

use nt_api::TorrentId;
use nt_api::command::{CommandError, CommandErrorCode};
use nt_storage::bound::{ClaimProbe, FileIdentity};

use super::super::io_err;
use super::identity::IdentityIndex;
use super::{OutputPaths, OutputRoot, ResolvedOutput, cmd_err};

#[derive(Clone, Copy)]
pub(super) enum Check {
    Admission { pending: bool },
    MoveSource,
    LiveRemoval,
    Replay,
}

impl Check {
    pub(super) fn deleting(self) -> bool {
        matches!(self, Self::LiveRemoval | Self::Replay)
    }
}

pub(super) struct Competitor {
    pub(super) read_only: bool,
    pub(super) id: TorrentId,
    pub(super) paths: ResolvedOutput,
    pub(super) removing: bool,
}

impl Competitor {
    fn error(&self) -> CommandError {
        let code = if self.removing {
            CommandErrorCode::Busy
        } else {
            CommandErrorCode::InvalidState
        };
        cmd_err(
            code,
            format!("output path conflicts with torrent {}", self.id.0),
        )
    }
}

pub(super) struct Comparison {
    pub(super) read_only: bool,
    pub(super) candidates: Vec<ResolvedOutput>,
    pub(super) competitors: Vec<Competitor>,
    pub(super) pending: Vec<Competitor>,
    pub(super) unresolved: bool,
    pub(super) check: Check,
}

impl Comparison {
    pub(super) fn include_removal_roots(&mut self, roots: &[OutputRoot]) -> Vec<ResolvedOutput> {
        let Some(layout) = self
            .candidates
            .first()
            .and_then(|path| path.layout.as_ref())
        else {
            return Vec::new();
        };
        let additional: Vec<_> = roots
            .iter()
            .filter(|root| !self.candidates.iter().any(|paths| paths.root == **root))
            .map(|root| OutputPaths::resolve(Arc::clone(layout), root.clone()))
            .collect();
        self.candidates.extend(additional.iter().cloned());
        additional
    }

    pub(super) fn check(&mut self) -> Result<bool, CommandError> {
        if self.read_only && matches!(self.check, Check::Admission { .. }) {
            self.competitors
                .retain(|other| !other.read_only || other.removing);
        }
        let deleting = self.check.deleting();
        if deleting && (self.candidates.is_empty() || self.unresolved) {
            return Ok(false);
        }
        let lexical = |other: &Competitor| {
            self.candidates
                .iter()
                .any(|candidate| candidate.conflicts_with(&other.paths))
        };
        if let Some(other) = self.competitors.iter().find(|other| lexical(other)) {
            return if deleting {
                Ok(false)
            } else {
                Err(other.error())
            };
        }
        let pending = self
            .pending
            .iter()
            .find(|other| lexical(other))
            .map(Competitor::error);
        if (!deleting && pending.is_some())
            || (self.competitors.is_empty() && (pending.is_some() || self.pending.is_empty()))
        {
            return pending.map_or(Ok(true), Err);
        }

        self.candidates
            .sort_unstable_by(|a, b| a.root.path.cmp(&b.root.path));
        for group in [&mut self.competitors, &mut self.pending] {
            group.sort_unstable_by(|a, b| a.paths.root.path.cmp(&b.paths.root.path));
        }
        let mut probe =
            if deleting || self.read_only || self.competitors.iter().any(|other| other.read_only) {
                ClaimProbe::default()
            } else {
                ClaimProbe::ignoring_inaccessible()
            };
        let mut observed = Vec::new();
        for paths in &self.candidates {
            for path in paths.observe(&mut probe) {
                observed.push(path.map_err(|error| io_err(&error))?);
            }
        }
        let mut index = IdentityIndex::<FileIdentity>::default();
        for path in &observed {
            index.insert(path.entry(), path.locations());
            if let Some(parent) = path.regular_file_parent() {
                index.record_regular_file(parent, path.name_is_unresolved());
            }
        }
        if let Some(other) = Self::physical_conflict(&self.competitors, &index, &mut probe)? {
            return if deleting {
                Ok(false)
            } else {
                Err(other.error())
            };
        }
        if let Some(error) = pending {
            return Err(error);
        }
        Self::physical_conflict(&self.pending, &index, &mut probe)?
            .map_or(Ok(true), |other| Err(other.error()))
    }

    fn physical_conflict<'a>(
        competitors: &'a [Competitor],
        index: &IdentityIndex<'_, FileIdentity>,
        probe: &mut ClaimProbe,
    ) -> Result<Option<&'a Competitor>, CommandError> {
        for other in competitors {
            for path in other.paths.observe(probe) {
                let path = path.map_err(|error| io_err(&error))?;
                if index.overlaps(path.entry(), path.locations())
                    || path.regular_file_parent().is_some_and(|parent| {
                        index.may_share_regular_file(parent, path.name_is_unresolved())
                    })
                {
                    return Ok(Some(other));
                }
            }
        }
        Ok(None)
    }
}
