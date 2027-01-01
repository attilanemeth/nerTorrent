//! Decide ownership from a snapshot of the library's claims.

use std::borrow::Cow;
use std::sync::Arc;

use nt_api::TorrentId;
use nt_api::command::{CommandError, CommandErrorCode};
use nt_storage::bound::{ClaimProbe, FileIdentity};

use super::super::io_err;
use super::identity::{ClaimObservation, IdentityIndex, PathKind, TaggedPath};
use super::{OutputPaths, OutputRoot, ResolvedOutput, cmd_err, observe_outputs};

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

/// Full-observation comparison for startup and conservative removal fallback.
/// Startup can share its fresh index-building observations within the same pass.
pub(super) struct Comparison {
    pub(super) read_only: bool,
    pub(super) candidates: Vec<ResolvedOutput>,
    pub(super) competitors: Vec<Competitor>,
    pub(super) pending: Vec<Competitor>,
    pub(super) unresolved: bool,
    pub(super) check: Check,
}

enum Lexical {
    Resolve(bool),
    Proceed { pending: Option<CommandError> },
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

    fn retain_read_only_sharers(&mut self) {
        if self.read_only && matches!(self.check, Check::Admission { .. }) {
            self.competitors
                .retain(|other| !other.read_only || other.removing);
        }
    }

    fn lexical(&self) -> Result<Lexical, CommandError> {
        let deleting = self.check.deleting();
        if deleting && (self.candidates.is_empty() || self.unresolved) {
            return Ok(Lexical::Resolve(false));
        }
        let overlaps = |other: &Competitor| {
            self.candidates
                .iter()
                .any(|candidate| candidate.conflicts_with(&other.paths))
        };
        if let Some(other) = self.competitors.iter().find(|other| overlaps(other)) {
            return if deleting {
                Ok(Lexical::Resolve(false))
            } else {
                Err(other.error())
            };
        }
        let pending = self
            .pending
            .iter()
            .find(|other| overlaps(other))
            .map(Competitor::error);
        if (!deleting && pending.is_some())
            || (self.competitors.is_empty() && (pending.is_some() || self.pending.is_empty()))
        {
            return match pending {
                Some(error) => Err(error),
                None => Ok(Lexical::Resolve(true)),
            };
        }
        Ok(Lexical::Proceed { pending })
    }

    pub(super) fn check(&mut self) -> Result<bool, CommandError> {
        self.check_with(|_| None)
    }

    pub(super) fn check_with<'a>(
        &mut self,
        mut cached: impl FnMut(&ResolvedOutput) -> Option<&'a [TaggedPath<FileIdentity>]>,
    ) -> Result<bool, CommandError> {
        self.retain_read_only_sharers();
        let deleting = self.check.deleting();
        let pending = match self.lexical()? {
            Lexical::Resolve(result) => return Ok(result),
            Lexical::Proceed { pending } => pending,
        };

        self.candidates
            .sort_unstable_by(|a, b| a.root.path.cmp(&b.root.path));
        for group in [&mut self.competitors, &mut self.pending] {
            group.sort_unstable_by(|a, b| a.paths.root.path.cmp(&b.paths.root.path));
        }
        let mut probe = probe_for(self.check, self.read_only, &self.competitors);
        let mut observed = Vec::new();
        for paths in &self.candidates {
            observed.push(match cached(paths) {
                Some(paths) => Cow::Borrowed(paths),
                None => Cow::Owned(
                    observe_outputs(&[(PathKind::Main, Arc::clone(paths))], &mut probe)
                        .map_err(|error| io_err(&error))?
                        .into_paths(),
                ),
            });
        }
        let mut index = IdentityIndex::<FileIdentity>::default();
        for tagged in observed.iter().flat_map(|group| group.iter()) {
            let path = &tagged.path;
            index.insert(path.entry(), path.locations());
            if let Some(parent) = path.regular_file_parent() {
                index.record_regular_file(parent, path.name_is_unresolved());
            }
        }
        if let Some(other) = physical_conflict(&self.competitors, &index, &mut cached, &mut probe)?
        {
            return if deleting {
                Ok(false)
            } else {
                Err(other.error())
            };
        }
        if let Some(error) = pending {
            return Err(error);
        }
        physical_conflict(&self.pending, &index, &mut cached, &mut probe)?
            .map_or(Ok(true), |other| Err(other.error()))
    }
}

/// A candidate-only decision, resolved against the authoritative indexes under
/// the ownership lock. The snapshot holds only the candidate paths; competitor
/// ownership is read from the indexes at decision time.
pub(super) struct Admission {
    pub(super) self_id: TorrentId,
    pub(super) read_only: bool,
    pub(super) candidates: Vec<ResolvedOutput>,
    pub(super) check: Check,
    pub(super) observed: ClaimObservation<FileIdentity>,
}

impl Admission {
    pub(super) fn new(
        self_id: TorrentId,
        read_only: bool,
        candidates: Vec<ResolvedOutput>,
        check: Check,
    ) -> Self {
        Self {
            self_id,
            read_only,
            candidates,
            check,
            observed: ClaimObservation::default(),
        }
    }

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

    /// Observe the candidate paths once (plus one whole-root anchor per output).
    /// Runs outside the ownership lock; no competitor filesystem I/O.
    pub(super) fn observe(&mut self) -> Result<(), CommandError> {
        self.candidates
            .sort_unstable_by(|a, b| a.root.path.cmp(&b.root.path));
        let kinded: Vec<_> = self
            .candidates
            .iter()
            .map(|output| (PathKind::Main, Arc::clone(output)))
            .collect();
        let mut probe = probe_for(self.check, self.read_only, &[]);
        self.observed = observe_outputs(&kinded, &mut probe).map_err(|error| io_err(&error))?;
        Ok(())
    }

    /// Whether the candidate points at any existing file (a real leaf identity or
    /// a regular-file parent). Used to gate conservatively against dirty owners.
    pub(super) fn has_existing_file(&self) -> bool {
        self.observed.paths().iter().any(|tagged| {
            tagged.path.entry().is_some() || tagged.path.regular_file_parent().is_some()
        })
    }
}

fn probe_for(check: Check, read_only: bool, competitors: &[Competitor]) -> ClaimProbe {
    if check.deleting() || read_only || competitors.iter().any(|other| other.read_only) {
        ClaimProbe::default()
    } else {
        ClaimProbe::ignoring_inaccessible()
    }
}

fn physical_conflict<'a, 'b>(
    competitors: &'a [Competitor],
    index: &IdentityIndex<'_, FileIdentity>,
    cached: &mut impl FnMut(&ResolvedOutput) -> Option<&'b [TaggedPath<FileIdentity>]>,
    probe: &mut ClaimProbe,
) -> Result<Option<&'a Competitor>, CommandError> {
    for other in competitors {
        if let Some(paths) = cached(&other.paths) {
            for tagged in paths {
                let path = &tagged.path;
                if overlaps(
                    index,
                    path.entry(),
                    path.locations(),
                    path.regular_file_parent(),
                    path.name_is_unresolved(),
                ) {
                    return Ok(Some(other));
                }
            }
        } else {
            // Probe one variant at a time: an established conflict must win over
            // an inaccessible later path, including during removal recovery.
            for path in other.paths.observe(probe) {
                let path = path.map_err(|error| io_err(&error))?;
                if overlaps(
                    index,
                    path.entry(),
                    path.locations(),
                    path.regular_file_parent(),
                    path.name_is_unresolved(),
                ) {
                    return Ok(Some(other));
                }
            }
        }
    }
    Ok(None)
}

fn overlaps<'a>(
    index: &IdentityIndex<'_, FileIdentity>,
    entry: Option<FileIdentity>,
    locations: impl Iterator<Item = (FileIdentity, &'a [String])>,
    regular_file_parent: Option<FileIdentity>,
    name_is_unresolved: bool,
) -> bool {
    index.overlaps(entry, locations)
        || regular_file_parent
            .is_some_and(|parent| index.may_share_regular_file(parent, name_is_unresolved))
}
