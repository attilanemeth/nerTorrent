//! Library-level output claims, including torrents without a session handle.

mod comparison;
mod identity;
mod startup_observation;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::io;
use std::ops::Bound::{Included, Unbounded};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use nt_api::TorrentId;
use nt_api::command::{CommandError, CommandErrorCode};
use nt_metainfo::Metainfo;
use nt_storage::bound::{
    ClaimPath, ClaimProbe, FileIdentity, ObservedMutationScope, OutputMutationEvent,
    OutputMutationOutcome, OutputMutationPhase, OutputMutationTracker, OutputRecoveryToken,
};
use nt_storage::{LayoutFile, OutputPathKey, StorageLayout, partial_file_path};

use self::comparison::{Admission, Check, Comparison, Competitor};
use self::identity::{
    ClaimObservation, LexicalIndex, ObservedPath, OwnershipIndex, PathKind, TaggedPath,
};
use super::cmd_err;
use super::io_err;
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

/// One observable entry of an output: a layout file (two variants, the logical
/// name and its `.part` form) or a whole-root claim (one `None` variant).
#[derive(Clone, PartialEq, Eq)]
enum ObservedEntry {
    File(PathBuf),
    Whole,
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

    pub(super) fn resolve(layout: Arc<StorageLayout>, root: OutputRoot) -> ResolvedOutput {
        Arc::new(Self {
            root_key: OutputPathKey::from_path(&root.path),
            root,
            files: layout.output_path_keys_at_partial(Path::new("")),
            layout: Some(layout),
        })
    }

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

    /// The observable entries of this output, in `observe` order. Used by startup
    /// and re-observe paths; the bounded periodic check uses [`Self::entry_count`]
    /// and [`Self::entry_variants`] instead to avoid cloning the whole layout.
    fn observed_entries(&self) -> Vec<ObservedEntry> {
        match &self.layout {
            Some(layout) => layout
                .files()
                .iter()
                .map(|file| ObservedEntry::File(file.path.clone()))
                .collect(),
            None => vec![ObservedEntry::Whole],
        }
    }

    /// Number of observable entries (one per file, or one whole-root entry).
    fn entry_count(&self) -> usize {
        match &self.layout {
            Some(layout) => layout.files().len(),
            None => 1,
        }
    }

    /// Whether this output is a whole-root reservation (one `None` variant).
    fn is_whole(&self) -> bool {
        self.layout.is_none()
    }

    /// The variant paths of entry `index`, cloning only that one file.
    fn entry_variants(&self, index: usize) -> Option<Vec<Option<PathBuf>>> {
        match &self.layout {
            Some(layout) => {
                let file = layout.files().get(index)?;
                Some(vec![
                    Some(file.path.clone()),
                    Some(partial_file_path(&file.path)),
                ])
            }
            None => (index == 0).then(|| vec![None]),
        }
    }

    /// Normalized absolute component paths of every reserved path (logical and
    /// `.part` forms, or the whole root).
    fn full_paths(&self) -> Vec<Vec<String>> {
        let root = self.root_key.components();
        self.files
            .iter()
            .map(|key| {
                let mut full = root.to_vec();
                full.extend(key.components().iter().cloned());
                full
            })
            .collect()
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

/// Observe every output of `outputs` once (file variants) into an owned,
/// indexable observation.
fn observe_outputs(
    outputs: &[(PathKind, ResolvedOutput)],
    probe: &mut ClaimProbe,
) -> io::Result<ClaimObservation<FileIdentity>> {
    let mut paths = Vec::new();
    for (kind, output) in outputs {
        for path in output.observe(probe) {
            paths.push(TaggedPath {
                kind: *kind,
                path: ObservedPath::from_claim(&path?),
            });
        }
    }
    Ok(ClaimObservation::new(paths))
}

/// Normalized absolute path of a mutation scope.
fn scope_full_path(root_path: &Path, relative: Option<&Path>) -> Vec<String> {
    let mut full = OutputPathKey::from_path(root_path).components().to_vec();
    if let Some(relative) = relative {
        full.extend(
            OutputPathKey::from_path(relative)
                .components()
                .iter()
                .cloned(),
        );
    }
    full
}

fn path_overlap(a: &[String], b: &[String]) -> bool {
    a.starts_with(b) || b.starts_with(a)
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
    magnet_meta: Option<Arc<Metainfo>>,
    /// Per-owner token bumped under lock on every observation change.
    generation: u64,
    /// The indexed physical observation; `None` while never observed.
    observation: Option<ClaimObservation<FileIdentity>>,
    /// Bounded periodic-check cursor into the flattened entry list.
    cursor: CheckCursor,
    /// Frozen by an unexpected structural mismatch; work is stopped until recovery.
    frozen: bool,
    freeze_reason: Option<CommandError>,
    /// Gated: the observation is stale and admission must be conservative until a
    /// fresh full observation reconciles it.
    dirty: bool,
    /// Number of in-flight storage mutations currently affecting this claim.
    in_flight: u64,
    /// Cached (root path, relative path) → flat variant index for O(1) mutation
    /// scope resolution; rebuilt with the observation.
    variant_index: HashMap<(PathBuf, PathBuf), (usize, PathKind)>,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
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

#[derive(Default, Clone, Copy)]
struct CheckCursor {
    entry: usize,
}

#[derive(Debug)]
pub(super) enum CheckOutcome {
    ReachedEnd,
    InProgress,
    Stale,
    Frozen(CommandError),
}

#[derive(Default)]
pub(super) struct IndexReport {
    pub(super) observed: usize,
    pub(super) unresolved: Vec<TorrentId>,
}

impl Claim {
    fn needs_removal_baseline(&self) -> bool {
        self.observation.is_none()
            && (self.paths().any(|paths| !paths.files.is_empty())
                || !self.pending_roots.is_empty()
                || (self.removal != RemovalState::Published && self.possible_magnet_root.is_some()))
    }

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

    /// Every output whose physical presence is indexed, tagged with the claim
    /// part it belongs to, in a stable order.
    fn kinded_outputs(&self) -> Vec<(PathKind, ResolvedOutput)> {
        let mut outputs = Vec::new();
        for path in self.paths() {
            outputs.push((PathKind::Main, Arc::clone(path)));
        }
        if let Some(root) = &self.possible_magnet_root {
            outputs.push((PathKind::MagnetRoot, Arc::clone(root)));
        }
        for path in &self.pending_roots {
            outputs.push((PathKind::PendingRoot, Arc::clone(path)));
        }
        outputs
    }

    /// Maps each (root path, file path) and its `.part` form to the flat variant
    /// index in the observation, for O(1) mutation-scope resolution.
    fn compute_variant_index(&self) -> HashMap<(PathBuf, PathBuf), (usize, PathKind)> {
        let mut index = HashMap::new();
        let mut flat = 0usize;
        for (kind, output) in self.kinded_outputs() {
            for entry in output.observed_entries() {
                if let ObservedEntry::File(path) = entry {
                    index.insert((output.root.path.clone(), path.clone()), (flat, kind));
                    index.insert(
                        (output.root.path.clone(), partial_file_path(&path)),
                        (flat + 1, kind),
                    );
                    flat += 2;
                } else {
                    flat += 1;
                }
            }
        }
        index
    }
}

/// The `paths` vector a finish-move would produce, without mutating the claim.
fn post_move_paths(claim: &Claim, moved: bool, uncertain: bool) -> Vec<ResolvedOutput> {
    let Some(target) = claim.moving_to.as_ref() else {
        return claim.paths.clone();
    };
    let mut paths = claim.paths.clone();
    if moved && target.paths.is_some() {
        paths.clear();
    }
    if (moved || uncertain)
        && let Some(target_paths) = &target.paths
        && !paths
            .iter()
            .any(|existing| existing.root == target_paths.root && **existing == **target_paths)
    {
        paths.push(Arc::clone(target_paths));
    }
    paths
}

fn post_move_kinded(
    claim: &Claim,
    moved: bool,
    uncertain: bool,
) -> Vec<(PathKind, ResolvedOutput)> {
    let mut outputs: Vec<(PathKind, ResolvedOutput)> = post_move_paths(claim, moved, uncertain)
        .into_iter()
        .map(|output| (PathKind::Main, output))
        .collect();
    if let Some(root) = &claim.possible_magnet_root {
        outputs.push((PathKind::MagnetRoot, Arc::clone(root)));
    }
    for path in &claim.pending_roots {
        outputs.push((PathKind::PendingRoot, Arc::clone(path)));
    }
    outputs
}

struct InFlightMutation {
    source: Option<TorrentId>,
    affected: Vec<TorrentId>,
    /// Full lexical paths of the mutation scopes, for the admission gate.
    paths: Vec<Vec<String>>,
}

#[derive(Default)]
struct ClaimTable {
    revision: u64,
    /// Retiring or rebinding a claim can invalidate a candidate's observed aliases.
    /// Publishing another new claim cannot: it is checked against the current index.
    binding_revision: u64,
    claims: HashMap<TorrentId, Claim>,
    lexical: LexicalIndex,
    physical: OwnershipIndex<FileIdentity>,
    trackers: HashMap<TorrentId, OutputMutationTracker>,
    in_flight: HashMap<u64, InFlightMutation>,
    /// Number of claims whose output path could not be resolved (O(1) deleting gate).
    unresolved_count: usize,
    /// Claims with reservations but no physical baseline. Destructive checks
    /// cannot prove disjointness against them from the reverse index.
    unobserved: HashSet<TorrentId>,
    /// Startup narrows pending deletions before the first full index build.
    initialized: bool,
}

enum Role {
    Competitor,
    Pending,
}

enum UpdatePlan {
    Dirty,
    Apply(Vec<(usize, PathKind, ObservedPath<FileIdentity>)>, bool),
}

impl ClaimTable {
    fn read_only_comparisons(&self) -> Result<Vec<Comparison>, CommandError> {
        let seeds: Vec<_> = self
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
        let mut comparisons = Vec::with_capacity(groups.len());
        for (id, candidates) in groups {
            let mut comparison = self.compare(id, candidates, Check::Admission { pending: true });
            comparison.read_only = true;
            for (&other, writer) in &self.claims {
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
        Ok(comparisons)
    }

    /// Only called in index construction, before releasing the ownership lock or
    /// starting torrents. Borrow this pass's observations; never cache a verdict.
    fn validate_initialized_read_only(&self, unresolved: &[TorrentId]) -> Result<(), CommandError> {
        let comparisons = self.read_only_comparisons()?;
        if comparisons.is_empty() {
            return Ok(());
        }
        let unresolved: HashSet<_> = unresolved.iter().copied().collect();
        let mut observed = HashMap::new();
        for (id, claim) in &self.claims {
            if unresolved.contains(id) {
                continue;
            }
            let Some(observation) = &claim.observation else {
                continue;
            };
            let mut offset = 0;
            for (_, output) in claim.kinded_outputs() {
                let count = output.entry_count() * if output.is_whole() { 1 } else { 2 };
                let paths = &observation.paths()[offset..offset + count];
                // Claims retain each Arc for the entire comparison. Pointer identity
                // selects an observation, not an on-disk identity or a path verdict.
                observed.insert(Arc::as_ptr(&output), paths);
                offset += count;
            }
        }
        for mut comparison in comparisons {
            // Unknown roots and failed observations use the comparison's strict
            // fresh probe, including its early exit on the first physical conflict.
            comparison.check_with(|output| observed.get(&Arc::as_ptr(output)).copied())?;
        }
        tracing::info!("restored seed-only ownership validated");
        Ok(())
    }

    /// Full-observation comparison for startup validation and removal fallback.
    fn compare(&self, id: TorrentId, candidates: Vec<ResolvedOutput>, check: Check) -> Comparison {
        let mut comparison = Comparison {
            read_only: false,
            candidates,
            competitors: Vec::new(),
            pending: Vec::new(),
            unresolved: false,
            check,
        };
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

    /// Index-based decision for a candidate-only admission. Runs under the lock.
    fn decide(&self, admission: &Admission) -> Result<bool, CommandError> {
        let check = admission.check;
        let deleting = check.deleting();
        if deleting && (admission.candidates.is_empty() || self.has_unresolved()) {
            return Ok(false);
        }
        // In-flight gate: a file being created is absent but reserved.
        if self.candidate_hits_in_flight(admission) {
            return Err(cmd_err(
                CommandErrorCode::Busy,
                "an output is being changed by another torrent; retry",
            ));
        }
        // Dirty gate: a stale owner's identities cannot be trusted to prove
        // disjointness of a freshly observed existing file. Only owners that the
        // candidate actually matches are gated; unrelated owners never retry, and
        // read-only sharing is exempt (a read-only seed may share a file with
        // another read-only owner even while that owner is awaiting a fresh
        // observation after a logical reservation invalidation).
        if admission.has_existing_file() {
            for tagged in admission.observed.paths() {
                let mut owners = self
                    .physical
                    .overlapping_owners(tagged.path.entry(), tagged.path.locations());
                if let Some(parent) = tagged.path.regular_file_parent() {
                    owners.extend(
                        self.physical
                            .regular_file_owners(parent, tagged.path.name_is_unresolved()),
                    );
                }
                if owners.iter().any(|(owner, kind)| {
                    *owner != admission.self_id
                        && self.claims.get(owner).is_some_and(|claim| {
                            claim.dirty
                                && !(admission.read_only
                                    && matches!(admission.check, Check::Admission { .. })
                                    && *kind != PathKind::PendingRoot
                                    && claim.read_only
                                    && claim.removal == RemovalState::Active)
                        })
                }) {
                    return Err(cmd_err(
                        CommandErrorCode::Busy,
                        "output ownership is being reconciled; retry",
                    ));
                }
            }
        }
        for output in &admission.candidates {
            for full in output.full_paths() {
                for (owner, kind) in self.lexical.overlapping_owners(&full) {
                    if owner == admission.self_id {
                        continue;
                    }
                    if let Some(result) =
                        self.resolve(owner, kind, check, admission.read_only, deleting)
                    {
                        return result;
                    }
                }
            }
        }
        if deleting
            && self.unobserved.len() > usize::from(self.unobserved.contains(&admission.self_id))
        {
            return Err(cmd_err(
                CommandErrorCode::Busy,
                "output ownership has not been established for another torrent; recheck it",
            ));
        }
        for tagged in admission.observed.paths() {
            let mut owners = self
                .physical
                .overlapping_owners(tagged.path.entry(), tagged.path.locations());
            if let Some(parent) = tagged.path.regular_file_parent() {
                owners.extend(
                    self.physical
                        .regular_file_owners(parent, tagged.path.name_is_unresolved()),
                );
            }
            for (owner, kind) in owners {
                if owner == admission.self_id {
                    continue;
                }
                if let Some(result) =
                    self.resolve(owner, kind, check, admission.read_only, deleting)
                {
                    return result;
                }
            }
        }
        Ok(true)
    }

    fn resolve(
        &self,
        owner: TorrentId,
        kind: PathKind,
        check: Check,
        read_only: bool,
        deleting: bool,
    ) -> Option<Result<bool, CommandError>> {
        let claim = self.claims.get(&owner)?;
        let removing = claim.removal != RemovalState::Active;
        let role = match kind {
            PathKind::Main => Role::Competitor,
            PathKind::MagnetRoot => {
                if !matches!(check, Check::Admission { .. })
                    && claim.removal != RemovalState::Published
                {
                    Role::Competitor
                } else {
                    return None;
                }
            }
            PathKind::PendingRoot => {
                if matches!(
                    check,
                    Check::Admission { pending: true } | Check::MoveSource | Check::LiveRemoval
                ) {
                    Role::Pending
                } else {
                    return None;
                }
            }
        };
        // Read-only seeds may share; a read-only admission ignores non-removing
        // read-only competitors.
        if read_only
            && matches!(check, Check::Admission { .. })
            && matches!(role, Role::Competitor)
            && claim.read_only
            && !removing
        {
            return None;
        }
        let code = if removing {
            CommandErrorCode::Busy
        } else {
            CommandErrorCode::InvalidState
        };
        let error = cmd_err(
            code,
            format!("output path conflicts with torrent {}", owner.0),
        );
        match role {
            Role::Competitor => {
                if deleting {
                    Some(Ok(false))
                } else {
                    Some(Err(error))
                }
            }
            Role::Pending => Some(Err(error)),
        }
    }

    fn has_unresolved(&self) -> bool {
        self.unresolved_count > 0
    }

    fn candidate_hits_in_flight(&self, admission: &Admission) -> bool {
        admission.candidates.iter().any(|output| {
            self.in_flight.values().any(|mutation| {
                output
                    .full_paths()
                    .iter()
                    .any(|full| mutation.paths.iter().any(|scope| path_overlap(full, scope)))
            })
        })
    }

    fn insert_claim(&mut self, id: TorrentId, mut claim: Claim) {
        let variant_index = claim.compute_variant_index();
        claim.variant_index = variant_index;
        let kinded = claim.kinded_outputs();
        for (kind, output) in &kinded {
            self.lexical.insert(id, *kind, &output.full_paths());
        }
        if claim.unresolved {
            self.unresolved_count += 1;
        }
        if claim.needs_removal_baseline() {
            self.unobserved.insert(id);
        } else {
            self.unobserved.remove(&id);
        }
        let observation = claim.observation.clone();
        self.claims.insert(id, claim);
        if let Some(observation) = observation {
            self.physical.insert(id, &observation);
        }
    }

    fn release(&mut self, id: TorrentId) {
        self.unobserved.remove(&id);
        let kinded = self.claims.get(&id).map(Claim::kinded_outputs);
        if let Some(kinded) = kinded {
            for (kind, output) in &kinded {
                self.lexical.remove(id, *kind, &output.full_paths());
            }
        }
        if let Some(claim) = self.claims.remove(&id) {
            self.binding_revision += 1;
            if claim.unresolved {
                self.unresolved_count -= 1;
            }
            if let Some(observation) = &claim.observation {
                self.physical.remove(id, observation);
            }
        }
    }

    /// Reindex the lexical entries of `id` from `old` to `new`.
    fn reindex_lexical(
        &mut self,
        id: TorrentId,
        old: &[(PathKind, ResolvedOutput)],
        new: &[(PathKind, ResolvedOutput)],
    ) {
        self.binding_revision += 1;
        if let Some(claim) = self.claims.get_mut(&id) {
            claim.generation += 1;
            if claim.needs_removal_baseline() {
                self.unobserved.insert(id);
            } else {
                self.unobserved.remove(&id);
            }
        }
        for (kind, output) in old {
            self.lexical.remove(id, *kind, &output.full_paths());
        }
        for (kind, output) in new {
            self.lexical.insert(id, *kind, &output.full_paths());
        }
    }

    /// Mark a claim gated: its observation is stale, admission must be
    /// conservative, but the retained (stale) entries still block aliases.
    fn mark_dirty(&mut self, id: TorrentId) {
        if let Some(claim) = self.claims.get_mut(&id) {
            claim.dirty = true;
            claim.generation += 1;
            claim.cursor = CheckCursor::default();
        }
    }

    fn freeze(&mut self, id: TorrentId, reason: CommandError) {
        self.mark_dirty(id);
        if let Some(claim) = self.claims.get_mut(&id) {
            claim.frozen = true;
            claim.freeze_reason = Some(reason);
        }
        // Stop subsequent tracked mutations synchronously. `freeze` is atomic and
        // safe while holding the ownership-table lock.
        if let Some(tracker) = self.trackers.get(&id) {
            tracker.freeze();
        }
    }

    /// Replace a claim's observation and clear its dirty gate.
    fn reobserve(&mut self, id: TorrentId, observation: ClaimObservation<FileIdentity>) {
        let old = {
            let Some(claim) = self.claims.get_mut(&id) else {
                return;
            };
            claim.generation += 1;
            claim.cursor = CheckCursor::default();
            claim.dirty = false;
            claim.observation.take()
        };
        if let Some(old) = old {
            self.physical.remove(id, &old);
        }
        self.unobserved.remove(&id);
        self.physical.insert(id, &observation);
        if let Some(claim) = self.claims.get_mut(&id) {
            let variant_index = claim.compute_variant_index();
            claim.observation = Some(observation);
            claim.variant_index = variant_index;
        }
    }

    fn mutation_begin(&mut self, source: Option<TorrentId>, event: &OutputMutationEvent) {
        let mut affected: Vec<TorrentId> = source.into_iter().collect();
        let mut paths = Vec::new();
        for scope in &event.scopes {
            let full = scope_full_path(&scope.scope.root.path, scope.scope.relative.as_deref());
            paths.push(full.clone());
            if let Some(observation) = &scope.observation {
                let observed = ObservedPath::from_claim(observation);
                let mut owners = self
                    .physical
                    .overlapping_owners(observed.entry(), observed.locations());
                if let Some(parent) = observed.regular_file_parent() {
                    owners.extend(
                        self.physical
                            .regular_file_owners(parent, observed.name_is_unresolved()),
                    );
                }
                for (owner, _kind) in owners {
                    if source != Some(owner) && !affected.contains(&owner) {
                        affected.push(owner);
                    }
                }
            }
            for (owner, _kind) in self.lexical.overlapping_owners(&full) {
                if source != Some(owner) && !affected.contains(&owner) {
                    affected.push(owner);
                }
            }
        }
        for &owner in &affected {
            if let Some(claim) = self.claims.get_mut(&owner) {
                claim.in_flight += 1;
            }
        }
        self.in_flight.insert(
            event.mutation_id,
            InFlightMutation {
                source,
                affected,
                paths,
            },
        );
    }

    fn mutation_finish(
        &mut self,
        source: Option<TorrentId>,
        event: &OutputMutationEvent,
        outcome: OutputMutationOutcome,
    ) {
        let Some(in_flight) = self.in_flight.remove(&event.mutation_id) else {
            // A real mutation Finish whose Begin was never observed (e.g. a
            // subscription taken after the mutation started) is unknown: freeze
            // the captured source. An explicit in-memory invalidation never has
            // filesystem uncertainty, even when its Begin was not observed.
            if let Some(source) = source {
                if matches!(outcome, OutputMutationOutcome::Invalidated) {
                    self.mark_dirty(source);
                } else {
                    self.freeze(
                        source,
                        cmd_err(
                            CommandErrorCode::InvalidState,
                            "an output mutation completed without a matching begin",
                        ),
                    );
                }
            }
            return;
        };
        let source = in_flight.source;
        for &owner in &in_flight.affected {
            if let Some(claim) = self.claims.get_mut(&owner) {
                claim.in_flight = claim.in_flight.saturating_sub(1);
            }
        }
        let aliases: Vec<TorrentId> = in_flight
            .affected
            .iter()
            .copied()
            .filter(|&owner| source != Some(owner))
            .collect();
        let Some(source) = source else {
            // Ownerless (host) mutation: mark the affected owners dirty.
            for &owner in &in_flight.affected {
                self.mark_dirty(owner);
            }
            return;
        };
        match outcome {
            OutputMutationOutcome::Uncertain => {
                self.freeze(
                    source,
                    cmd_err(
                        CommandErrorCode::InvalidState,
                        "a storage mutation left an output in an unknown state",
                    ),
                );
                for &owner in &aliases {
                    self.mark_dirty(owner);
                }
            }
            OutputMutationOutcome::Invalidated => {
                // A pure in-memory reservation invalidation, not a filesystem
                // operation: no freeze, just mark the affected owners dirty so a
                // fresh observation reconciles them.
                self.mark_dirty(source);
                for &owner in &aliases {
                    self.mark_dirty(owner);
                }
            }
            OutputMutationOutcome::Applied if event.observations_current => {
                self.apply_scoped_update(source, &event.scopes);
                for &owner in &aliases {
                    self.mark_dirty(owner);
                }
            }
            OutputMutationOutcome::Applied => {
                self.mark_dirty(source);
                for &owner in &aliases {
                    self.mark_dirty(owner);
                }
            }
        }
    }

    /// Install fresh post-observations for ordinary file scopes. Parent/whole-root
    /// scopes are not representable without re-walking descendants, so they fall
    /// back to the dirty gate.
    fn apply_scoped_update(&mut self, source: TorrentId, scopes: &[ObservedMutationScope]) {
        let plan = {
            let Some(claim) = self.claims.get(&source) else {
                return;
            };
            if claim.observation.is_none() {
                UpdatePlan::Dirty
            } else {
                let mut updates = Vec::new();
                let mut unrepresentable = false;
                for scope in scopes {
                    let Some(observation) = &scope.observation else {
                        continue;
                    };
                    match scope_variant_index(
                        claim,
                        &scope.scope.root.path,
                        scope.scope.relative.as_deref(),
                    ) {
                        Some((index, kind)) => {
                            updates.push((index, kind, ObservedPath::from_claim(observation)))
                        }
                        None => unrepresentable = true,
                    }
                }
                UpdatePlan::Apply(updates, unrepresentable)
            }
        };
        match plan {
            UpdatePlan::Dirty => self.mark_dirty(source),
            UpdatePlan::Apply(updates, unrepresentable) => {
                let old_paths: Vec<(PathKind, ObservedPath<FileIdentity>)> = {
                    let Some(claim) = self.claims.get(&source) else {
                        return;
                    };
                    let Some(observation) = &claim.observation else {
                        return;
                    };
                    updates
                        .iter()
                        .map(|(index, kind, _)| (*kind, observation.paths()[*index].path.clone()))
                        .collect()
                };
                for (kind, old) in &old_paths {
                    self.physical.unindex_path(source, *kind, old);
                }
                for (_, kind, new) in &updates {
                    self.physical.index_path(source, *kind, new);
                }
                if let Some(claim) = self.claims.get_mut(&source)
                    && let Some(observation) = claim.observation.as_mut()
                {
                    for (index, kind, new) in &updates {
                        observation.paths_mut()[*index] = TaggedPath {
                            kind: *kind,
                            path: new.clone(),
                        };
                    }
                    claim.generation += 1;
                }
                // Unknown staging scopes (e.g. a relocate's `.tmp` file) are
                // retained as a conservative gate; the periodic check reconciles.
                if unrepresentable {
                    self.mark_dirty(source);
                }
            }
        }
    }
}

/// The flat variant index in an observation for a mutation scope's file, or
/// `None` when the scope is a directory/whole-root that cannot be represented as
/// a single variant. O(1) via the claim's cached variant index.
fn scope_variant_index(
    claim: &Claim,
    root_path: &Path,
    relative: Option<&Path>,
) -> Option<(usize, PathKind)> {
    let relative = relative?;
    claim
        .variant_index
        .get(&(root_path.to_path_buf(), relative.to_path_buf()))
        .copied()
}

/// Shared by the engine, magnet adoption workers and deletion recovery. All
/// ownership edits advance the revision. Live operations observe outside the
/// mutex; startup validation may probe unresolved roots while holding it, before
/// any torrent starts.
#[derive(Default)]
pub(super) struct Outputs {
    table: Mutex<ClaimTable>,
    #[cfg(test)]
    after_snapshot: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    after_admission_observation: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    after_recovery_observation: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    after_removal_observation: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    removal_observation_error: Mutex<Option<io::Error>>,
}

impl Outputs {
    #[cfg(test)]
    pub(super) fn after_next_recovery(&self, hook: impl FnOnce() + Send + 'static) {
        *self.after_recovery_observation.lock().unwrap() = Some(Box::new(hook));
    }

    #[cfg(test)]
    pub(super) fn after_next_snapshot(&self, hook: impl FnOnce() + Send + 'static) {
        *self.after_snapshot.lock().unwrap() = Some(Box::new(hook));
    }

    #[cfg(test)]
    pub(super) fn fail_next_removal_observation(&self, error: io::Error) {
        *self.removal_observation_error.lock().unwrap() = Some(error);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ClaimTable> {
        self.table.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Memoized per-owner mutation tracker with a weak-capturing callback.
    pub(super) fn mutation_tracker(self: &Arc<Self>, id: TorrentId) -> OutputMutationTracker {
        let mut table = self.lock();
        if let Some(tracker) = table.trackers.get(&id) {
            return tracker.clone();
        }
        let weak = Arc::downgrade(self);
        let callback = move |event: OutputMutationEvent| {
            let Some(outputs) = weak.upgrade() else {
                return;
            };
            outputs.on_mutation_event(Some(id), event);
        };
        let tracker = OutputMutationTracker::new(callback);
        table.trackers.insert(id, tracker.clone());
        tracker
    }

    /// Ownerless mutation tracker for host-created directories (save and
    /// incomplete roots). A fresh tracker per operation so a failure on one host
    /// directory cannot freeze unrelated root creation; only lexical/alias-affected
    /// claims are reconciled.
    pub(super) fn host_mutation_tracker(self: &Arc<Self>) -> OutputMutationTracker {
        let weak = Arc::downgrade(self);
        let callback = move |event: OutputMutationEvent| {
            let Some(outputs) = weak.upgrade() else {
                return;
            };
            outputs.on_mutation_event(None, event);
        };
        OutputMutationTracker::new(callback)
    }

    fn on_mutation_event(&self, source: Option<TorrentId>, event: OutputMutationEvent) {
        let mut table = self.lock();
        match event.phase {
            OutputMutationPhase::Begin => table.mutation_begin(source, &event),
            OutputMutationPhase::Finish(outcome) => table.mutation_finish(source, &event, outcome),
        }
    }

    fn update<T>(&self, edit: impl FnOnce(&mut ClaimTable) -> T) -> T {
        let mut table = self.lock();
        let result = edit(&mut table);
        table.revision += 1;
        result
    }

    fn transact<T>(
        &self,
        snapshot: impl Fn(&ClaimTable) -> Result<Vec<Admission>, CommandError>,
        extras: &[OutputRoot],
        publish: impl FnOnce(
            &mut ClaimTable,
            bool,
            Vec<ResolvedOutput>,
            Vec<ClaimObservation<FileIdentity>>,
        ) -> Result<T, CommandError>,
    ) -> Result<T, CommandError> {
        for _ in 0..MAX_CLAIM_ATTEMPTS {
            let (revision, mut admissions) = {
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
            let mut first_error = None;
            for admission in &mut admissions {
                additional.extend(admission.include_removal_roots(extras));
                if let Err(error) = admission.observe() {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                    break;
                }
            }
            if let Some(error) = first_error {
                return Err(error);
            }
            let mut table = self.lock();
            if table.revision != revision {
                continue;
            }
            let decision = admissions.iter().try_fold(true, |exclusive, admission| {
                table.decide(admission).map(|current| exclusive && current)
            })?;
            let observations: Vec<_> = admissions
                .iter_mut()
                .map(|admission| std::mem::take(&mut admission.observed))
                .collect();
            let result = publish(&mut table, decision, additional, observations)?;
            table.revision += 1;
            return Ok(result);
        }
        Err(cmd_err(
            CommandErrorCode::Busy,
            "output claims changed during inspection; retry the command",
        ))
    }

    /// Startup-only destructive comparison, before competitor baselines have
    /// been installed. Live checks use the authoritative indexes instead.
    fn transact_fresh<T>(
        &self,
        snapshot: impl Fn(&ClaimTable) -> Result<Vec<Comparison>, CommandError>,
        extras: &[OutputRoot],
        publish: impl FnOnce(&mut ClaimTable, bool, Vec<ResolvedOutput>) -> Result<T, CommandError>,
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
            if table.revision != revision {
                continue;
            }
            let result = publish(&mut table, decision?, additional)?;
            table.revision += 1;
            return Ok(result);
        }
        Err(cmd_err(
            CommandErrorCode::Busy,
            "output claims changed during inspection; retry the command",
        ))
    }

    /// Observe only the deleting owner, then compare against the current indexes.
    /// The held torrent cannot start new payload work. Scoped mutation generations
    /// detect changes to its aliases without retrying for unrelated library edits.
    fn transact_removal<T>(
        &self,
        id: TorrentId,
        check: Check,
        replay_paths: Option<&[ResolvedOutput]>,
        roots: &[OutputRoot],
        publish: impl FnOnce(
            &mut ClaimTable,
            bool,
            Vec<ResolvedOutput>,
            ClaimObservation<FileIdentity>,
        ) -> Result<T, CommandError>,
    ) -> Result<T, CommandError> {
        let expected = if replay_paths.is_some() {
            RemovalState::Published
        } else {
            RemovalState::Preparing
        };
        for _ in 0..MAX_CLAIM_ATTEMPTS {
            let (generation, mut admission, retained) = {
                let table = self.lock();
                let claim = table
                    .claims
                    .get(&id)
                    .filter(|claim| claim.removal == expected)
                    .ok_or_else(|| {
                        cmd_err(CommandErrorCode::Busy, "the removal claim changed; retry")
                    })?;
                let candidates = replay_paths.map_or_else(
                    || {
                        claim
                            .layout()
                            .into_iter()
                            .flat_map(|_| claim.paths().cloned())
                            .collect()
                    },
                    <[ResolvedOutput]>::to_vec,
                );
                let retained = if replay_paths.is_none() {
                    claim
                        .kinded_outputs()
                        .into_iter()
                        .filter(|(kind, _)| *kind != PathKind::Main)
                        .collect::<Vec<_>>()
                } else {
                    Vec::new()
                };
                (
                    claim.generation,
                    Admission::new(id, false, candidates, check),
                    retained,
                )
            };
            #[cfg(test)]
            {
                let hook = self.after_snapshot.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
            let extra = admission.include_removal_roots(roots);
            // Preserve the claim's variant order for subsequent scoped updates.
            let kinded = admission
                .candidates
                .iter()
                .map(|output| (PathKind::Main, Arc::clone(output)))
                .collect::<Vec<_>>();
            let mut probe = ClaimProbe::default();
            #[cfg(test)]
            if let Some(error) = self.removal_observation_error.lock().unwrap().take() {
                return Err(io_err(&error));
            }
            admission.observed =
                observe_outputs(&kinded, &mut probe).map_err(|error| io_err(&error))?;
            let retained =
                observe_outputs(&retained, &mut probe).map_err(|error| io_err(&error))?;
            #[cfg(test)]
            {
                let hook = self.after_removal_observation.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
            let mut table = self.lock();
            let Some(claim) = table.claims.get(&id) else {
                return Err(cmd_err(CommandErrorCode::Busy, "the removal claim changed"));
            };
            if claim.generation != generation || claim.removal != expected {
                continue;
            }
            if claim.in_flight != 0 {
                return Err(cmd_err(
                    CommandErrorCode::Busy,
                    "an output is being changed during removal; retry",
                ));
            }
            let exclusive = table.decide(&admission)?;
            let mut observation = admission.observed;
            observation
                .paths_mut()
                .extend(retained.paths().iter().cloned());
            let result = publish(&mut table, exclusive, extra, observation)?;
            table.revision += 1;
            return Ok(result);
        }
        Err(cmd_err(
            CommandErrorCode::Busy,
            "the torrent's outputs changed during removal inspection; retry",
        ))
    }

    pub(super) fn register_unresolved(&self, id: TorrentId, root: Option<OutputRoot>) {
        self.update(|table| {
            table.insert_claim(
                id,
                Claim {
                    root,
                    ..Claim::default()
                },
            );
        });
    }

    #[cfg(test)]
    pub(super) fn insert(&self, id: TorrentId, paths: ResolvedOutput) -> Result<(), CommandError> {
        self.insert_with_access(id, paths, false)
    }

    pub(super) fn set_read_only(&self, id: TorrentId) {
        self.update(|table| {
            if let Some(claim) = table.claims.get_mut(&id) {
                claim.read_only = true;
            }
        });
    }

    #[cfg(test)]
    pub(super) fn validate_read_only(&self) -> Result<(), CommandError> {
        let comparisons = self.lock().read_only_comparisons()?;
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
        for _ in 0..MAX_CLAIM_ATTEMPTS {
            let binding_revision = self.lock().binding_revision;
            let mut admission = Admission::new(
                id,
                read_only,
                vec![Arc::clone(&paths)],
                Check::Admission { pending: true },
            );
            #[cfg(test)]
            {
                let hook = self.after_snapshot.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
            admission.observe()?;
            #[cfg(test)]
            {
                let hook = self.after_admission_observation.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
            // Check newly published competitors against the current index, without
            // restarting a slow scan for unrelated additions. A retired or rebound
            // claim can change the candidate's aliases, so retain retries for those.
            let mut table = self.lock();
            if table.binding_revision != binding_revision {
                continue;
            }
            table.decide(&admission)?;
            table.insert_claim(
                id,
                Claim {
                    read_only,
                    root: Some(paths.root.clone()),
                    paths: vec![Arc::clone(&paths)],
                    observation: Some(admission.observed),
                    ..Claim::default()
                },
            );
            table.revision += 1;
            return Ok(());
        }
        Err(cmd_err(
            CommandErrorCode::Busy,
            "output bindings changed during inspection; retry the command",
        ))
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
        self.update(|table| table.insert_claim(id, claim));
    }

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
                let pending = !claim.paths.contains(&paths);
                Ok(vec![Admission::new(
                    id,
                    false,
                    vec![Arc::clone(&paths)],
                    Check::Admission { pending },
                )])
            },
            &[],
            |table, _, _, mut observations| {
                let old_kinded = {
                    let claim = table.claims.get(&id).expect("magnet claim was checked");
                    claim.kinded_outputs()
                };
                let observation = observations.pop();
                {
                    let claim = table.claims.get_mut(&id).expect("magnet claim was checked");
                    claim.magnet_meta = Some(Arc::clone(meta));
                    if claim.unresolved {
                        claim.unresolved = false;
                        table.unresolved_count -= 1;
                    }
                    claim.possible_magnet_root = None;
                    if !claim
                        .paths
                        .iter()
                        .any(|existing| existing.root == paths.root && **existing == *paths)
                    {
                        claim.paths.push(Arc::clone(&paths));
                    }
                }
                let new_kinded = table
                    .claims
                    .get(&id)
                    .map(Claim::kinded_outputs)
                    .unwrap_or_default();
                table.reindex_lexical(id, &old_kinded, &new_kinded);
                if let Some(observation) = observation {
                    table.reobserve(id, observation);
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
                let sources = table
                    .claims
                    .get(&id)
                    .into_iter()
                    .flat_map(|claim| &claim.paths)
                    .cloned()
                    .collect();
                Ok(vec![
                    Admission::new(id, false, sources, Check::MoveSource),
                    Admission::new(
                        id,
                        false,
                        paths.iter().cloned().collect(),
                        Check::Admission { pending: true },
                    ),
                ])
            },
            &[],
            |table, _, _, mut observations| {
                let old_kinded = table.claims.get(&id).map(Claim::kinded_outputs);
                if let Some(claim) = table.claims.get_mut(&id) {
                    claim.moving_to = Some(MoveClaim {
                        root,
                        paths: paths.clone(),
                    });
                }
                let new_kinded = table.claims.get(&id).map(Claim::kinded_outputs);
                if let (Some(old), Some(new)) = (old_kinded, new_kinded) {
                    table.reindex_lexical(id, &old, &new);
                }
                // Rebuild the observation to match the new two-root shape: the
                // source and target candidate observations concatenate exactly to
                // the claim's post-move `kinded_outputs`.
                let target_obs = observations.pop().unwrap_or_default();
                let source_obs = observations.pop().unwrap_or_default();
                let mut combined = ClaimObservation::default();
                combined
                    .paths_mut()
                    .extend(source_obs.paths().iter().cloned());
                combined
                    .paths_mut()
                    .extend(target_obs.paths().iter().cloned());
                table.reobserve(id, combined);
                Ok(before_metadata)
            },
        )
    }

    /// Completes a storage move. Observes the new target before committing; on
    /// observation failure the claim (and both reservations) is retained and the
    /// move is left for the caller to retry.
    pub(super) fn finish_move(
        &self,
        id: TorrentId,
        moved: bool,
        uncertain: bool,
    ) -> Result<(), CommandError> {
        let (generation, old_kinded, new_kinded, tracker, token) = {
            let table = self.lock();
            let Some(claim) = table.claims.get(&id) else {
                return Ok(());
            };
            if claim.moving_to.is_none() {
                return Ok(());
            }
            let old_kinded = claim.kinded_outputs();
            let new_kinded = post_move_kinded(claim, moved, uncertain);
            let tracker = table.trackers.get(&id).cloned();
            let token = tracker.as_ref().map(OutputMutationTracker::recovery_token);
            (claim.generation, old_kinded, new_kinded, tracker, token)
        };
        if !(moved || uncertain) {
            // Aborted before any mutation: drop the reservation only.
            let mut table = self.lock();
            let Some(claim) = table.claims.get_mut(&id) else {
                return Ok(());
            };
            if claim.generation != generation {
                return Err(cmd_err(
                    CommandErrorCode::Busy,
                    "output changed during the move",
                ));
            }
            claim.moving_to = None;
            let new = claim.kinded_outputs();
            table.reindex_lexical(id, &old_kinded, &new);
            table.mark_dirty(id);
            return Ok(());
        }
        let mut probe = ClaimProbe::ignoring_inaccessible();
        let observation =
            observe_outputs(&new_kinded, &mut probe).map_err(|error| io_err(&error))?;
        let post_generation = {
            let mut table = self.lock();
            let Some(claim) = table.claims.get_mut(&id) else {
                return Ok(());
            };
            if claim.generation != generation {
                return Err(cmd_err(
                    CommandErrorCode::Busy,
                    "output changed during the move",
                ));
            }
            let target = match claim.moving_to.take() {
                Some(target) => target,
                None => return Ok(()),
            };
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
            let new = claim.kinded_outputs();
            table.reindex_lexical(id, &old_kinded, &new);
            table.reobserve(id, observation);
            table.claims.get(&id).map(|claim| claim.generation)
        };
        // Release the tracker stop gate and the claim freeze outside the lock.
        self.clear_recovery_gate(id, tracker, token, post_generation)
    }

    /// After a completed structural recovery, releases the storage tracker's stop
    /// gate outside the ownership lock, then re-checks the claim generation before
    /// clearing the engine-side freeze.
    fn clear_recovery_gate(
        &self,
        id: TorrentId,
        tracker: Option<OutputMutationTracker>,
        token: Option<OutputRecoveryToken>,
        post_generation: Option<u64>,
    ) -> Result<(), CommandError> {
        let Some(post_generation) = post_generation else {
            return Ok(());
        };
        match (tracker, token) {
            (Some(tracker), Some(token)) => {
                if tracker.mark_recovered(token) {
                    let mut table = self.lock();
                    if let Some(claim) = table.claims.get_mut(&id) {
                        if claim.generation != post_generation {
                            tracker.freeze();
                            return Err(cmd_err(
                                CommandErrorCode::Busy,
                                "output changed during recovery; retry",
                            ));
                        }
                        claim.frozen = false;
                        claim.freeze_reason = None;
                    }
                    Ok(())
                } else {
                    tracker.freeze();
                    Err(cmd_err(
                        CommandErrorCode::Busy,
                        "an output mutated during recovery; retry",
                    ))
                }
            }
            _ => {
                let mut table = self.lock();
                if let Some(claim) = table.claims.get_mut(&id) {
                    if claim.generation != post_generation {
                        return Err(cmd_err(
                            CommandErrorCode::Busy,
                            "output changed during recovery; retry",
                        ));
                    }
                    claim.frozen = false;
                    claim.freeze_reason = None;
                }
                Ok(())
            }
        }
    }

    pub(super) fn inspect_removal(
        &self,
        id: TorrentId,
        roots: &[OutputRoot],
    ) -> Result<(bool, Option<Arc<Metainfo>>), CommandError> {
        self.transact_removal(
            id,
            Check::LiveRemoval,
            None,
            roots,
            |table, exclusive, extra, observation| {
                if exclusive {
                    let old = table.claims[&id].kinded_outputs();
                    let meta = {
                        let claim = table
                            .claims
                            .get_mut(&id)
                            .expect("removal claim was checked");
                        claim.extra_removal_paths.extend(extra);
                        claim.magnet_meta.clone()
                    };
                    let new = table.claims[&id].kinded_outputs();
                    table.reindex_lexical(id, &old, &new);
                    table.reobserve(id, observation);
                    Ok((true, meta))
                } else {
                    Ok((false, None))
                }
            },
        )
    }

    pub(super) fn reserve_pending(&self, record: &StoredDelete) -> io::Result<()> {
        record.validate_roots()?;
        let pending_roots = record
            .roots
            .iter()
            .map(|root| OutputPaths::whole_root(root.into()))
            .collect();
        self.update(|table| {
            table.insert_claim(
                record.id,
                Claim {
                    pending_roots,
                    removal: RemovalState::Published,
                    ..Claim::default()
                },
            );
        });
        Ok(())
    }

    pub(super) fn recover_removal(
        &self,
        id: TorrentId,
        paths: Vec<ResolvedOutput>,
    ) -> io::Result<()> {
        if self.lock().initialized {
            return self
                .transact_removal(
                    id,
                    Check::Replay,
                    Some(&paths),
                    &[],
                    |table, exclusive, _, observation| {
                        if !exclusive {
                            return Err(cmd_err(
                                CommandErrorCode::Busy,
                                "pending deletion overlaps another torrent",
                            ));
                        }
                        table.release(id);
                        table.insert_claim(
                            id,
                            Claim {
                                paths: paths.clone(),
                                removal: RemovalState::Published,
                                observation: Some(observation),
                                ..Claim::default()
                            },
                        );
                        Ok(())
                    },
                )
                .map_err(|error| io::Error::other(error.message));
        }
        let compare_paths = paths.clone();
        self.transact_fresh(
            move |table| {
                Ok(vec![table.compare(
                    id,
                    compare_paths.clone(),
                    Check::Replay,
                )])
            },
            &[],
            move |table, exclusive, _| {
                if !exclusive {
                    return Err(cmd_err(
                        CommandErrorCode::Busy,
                        "pending deletion overlaps another torrent",
                    ));
                }
                // The queued reservation (whole roots) is narrowed to the resolved
                // paths; drop the old claim's lexical and physical entries first.
                table.release(id);
                table.insert_claim(
                    id,
                    Claim {
                        paths,
                        removal: RemovalState::Published,
                        ..Claim::default()
                    },
                );
                Ok(())
            },
        )
        .map_err(|error| io::Error::other(error.message))
    }

    pub(super) fn freeze_removal(&self, id: TorrentId) {
        self.update(|table| {
            if let Some(claim) = table.claims.get_mut(&id) {
                claim.removal = RemovalState::Preparing;
                claim.generation += 1;
            }
        });
    }

    pub(super) fn set_removing(&self, id: TorrentId, removing: bool) {
        self.update(|table| {
            let old = table
                .claims
                .get(&id)
                .filter(|claim| !removing && !claim.extra_removal_paths.is_empty())
                .map(Claim::kinded_outputs);
            let mut trimmed = None;
            if let Some(claim) = table.claims.get_mut(&id) {
                claim.generation += 1;
                claim.removal = if removing {
                    RemovalState::Published
                } else {
                    if !claim.extra_removal_paths.is_empty()
                        && let Some(observation) = &claim.observation
                    {
                        let extra_variants = claim
                            .extra_removal_paths
                            .iter()
                            .map(|paths| paths.entry_count() * 2)
                            .sum::<usize>();
                        let main_variants = observation
                            .paths()
                            .iter()
                            .take_while(|path| path.kind == PathKind::Main)
                            .count();
                        let mut observation = observation.clone();
                        observation
                            .paths_mut()
                            .drain(main_variants - extra_variants..main_variants);
                        trimmed = Some(observation);
                    }
                    claim.extra_removal_paths.clear();
                    RemovalState::Active
                };
                if claim.needs_removal_baseline() {
                    table.unobserved.insert(id);
                } else {
                    table.unobserved.remove(&id);
                }
            }
            if let Some(old) = old {
                let new = table.claims[&id].kinded_outputs();
                table.reindex_lexical(id, &old, &new);
                if let Some(observation) = trimmed {
                    table.reobserve(id, observation);
                }
            }
        });
    }

    pub(super) fn release(&self, id: TorrentId) {
        self.update(|table| table.release(id));
    }

    pub(super) fn is_frozen(&self, id: TorrentId) -> bool {
        let table = self.lock();
        if table.claims.get(&id).is_some_and(|claim| claim.frozen) {
            return true;
        }
        // The storage tracker's local stop gate also blocks the owner.
        table
            .trackers
            .get(&id)
            .is_some_and(OutputMutationTracker::is_frozen)
    }

    /// Observe every restored claim once and build the authoritative indexes. Call
    /// on a blocking worker after claims are restored and pending removals
    /// reserved, before any torrent starts.
    #[cfg(test)]
    pub(super) fn initialize_index(&self) -> io::Result<IndexReport> {
        self.initialize_index_checked(false)
    }

    /// Build and validate from one fresh observation pass before starting torrents.
    /// A later call observes the filesystem again; no startup verdict is reused.
    pub(super) fn initialize_and_validate_read_only(&self) -> io::Result<IndexReport> {
        self.initialize_index_checked(true)
    }

    fn initialize_index_checked(&self, validate: bool) -> io::Result<IndexReport> {
        self.initialize_index_with_workers(validate, startup_observation::WORKERS)
    }

    fn initialize_index_with_workers(
        &self,
        validate: bool,
        workers: usize,
    ) -> io::Result<IndexReport> {
        let mut report = IndexReport::default();
        let mut claims: Vec<startup_observation::StartupClaim> = {
            let table = self.lock();
            table
                .claims
                .iter()
                .map(|(&id, claim)| (id, claim.kinded_outputs()))
                .collect()
        };
        // Nearby roots keep each worker's bound ancestor chain useful. The ID
        // tie-breaker also makes the fair scheduling order reproducible.
        claims.sort_unstable_by(|(left_id, left), (right_id, right)| {
            left.first()
                .map(|(_, output)| &output.root.path)
                .cmp(&right.first().map(|(_, output)| &output.root.path))
                .then_with(|| left_id.cmp(right_id))
        });
        #[cfg(test)]
        let latency = tests::STARTUP_OBSERVATION_LATENCY.with(|latency| latency.get());
        let fresh = startup_observation::observe(&claims, workers, |probe, output, path| {
            #[cfg(test)]
            if !latency.is_zero() {
                std::thread::sleep(latency);
            }
            probe.observe(&output.root.path, &output.root.allowed, path)
        })?;
        let mut observations: Vec<(TorrentId, ClaimObservation<FileIdentity>)> = Vec::new();
        for ((id, _), observation) in claims.into_iter().zip(fresh) {
            match observation {
                Ok(observation) => {
                    report.observed += observation.paths().len();
                    observations.push((id, observation));
                }
                Err(error) => {
                    tracing::warn!(id = id.0, %error, "cannot observe the torrent output path");
                    report.unresolved.push(id);
                }
            }
        }
        let mut table = self.lock();
        for (id, observation) in observations {
            table.reobserve(id, observation);
        }
        for id in &report.unresolved {
            table.freeze(
                *id,
                cmd_err(
                    CommandErrorCode::InvalidState,
                    "cannot establish the torrent output path",
                ),
            );
        }
        table.initialized = true;
        if validate {
            table
                .validate_initialized_read_only(&report.unresolved)
                .map_err(|error| io::Error::other(error.message))?;
        }
        Ok(report)
    }

    /// Advance one claim's bounded periodic re-observation cursor by up to `budget`
    /// path variants, comparing each fresh observation to the stored expectation.
    /// Only changed variants are reindexed; an all-clean pass clears the dirty gate.
    pub(super) fn check_active(&self, id: TorrentId, budget: u32) -> CheckOutcome {
        let (generation, cursor, outputs) = {
            let table = self.lock();
            let Some(claim) = table.claims.get(&id) else {
                return CheckOutcome::ReachedEnd;
            };
            if let Some(reason) = &claim.freeze_reason {
                return CheckOutcome::Frozen(reason.clone());
            }
            (claim.generation, claim.cursor, claim.kinded_outputs())
        };
        // A magnet registered before metadata adoption reserves no paths yet:
        // nothing to observe, so it is a completed pass, not a missing baseline.
        if outputs.is_empty() {
            return CheckOutcome::ReachedEnd;
        }

        let mut probe = ClaimProbe::ignoring_inaccessible();
        let mut observed: Vec<(usize, bool, Vec<ObservedPath<FileIdentity>>)> = Vec::new();
        let mut freeze: Option<CommandError> = None;
        let mut entries_seen = 0usize;
        let mut variants_seen = 0usize;
        let mut budget_left = budget;
        let mut reached_end = true;

        'outer: for (_kind, output) in &outputs {
            let count = output.entry_count();
            let per_entry = if output.is_whole() { 1 } else { 2 };
            // Skip whole outputs past the cursor arithmetically (no layout clone).
            if entries_seen + count <= cursor.entry {
                entries_seen += count;
                variants_seen += count * per_entry;
                continue;
            }
            let skip_in_output = cursor.entry.saturating_sub(entries_seen);
            entries_seen += skip_in_output;
            variants_seen += skip_in_output * per_entry;
            for index in skip_in_output..count {
                // The variant count is uniform per output (2 per file, 1 whole),
                // so the budget check needs no clone.
                if (per_entry as u32) > budget_left {
                    reached_end = false;
                    break 'outer;
                }
                budget_left -= per_entry as u32;
                #[cfg(test)]
                tests::ENTRY_VISITS.with(|count| count.set(count.get() + 1));
                let Some(variants) = output.entry_variants(index) else {
                    break 'outer;
                };
                let variant_count = variants.len();
                let mut fresh = Vec::with_capacity(variant_count);
                for variant in &variants {
                    #[cfg(test)]
                    tests::ACTIVE_OBSERVATIONS.with(|count| count.set(count.get() + 1));
                    match probe.observe(&output.root.path, &output.root.allowed, variant.as_deref())
                    {
                        Ok(claim_path) => fresh.push(ObservedPath::from_claim(&claim_path)),
                        Err(error) => {
                            freeze = Some(cmd_err(
                                CommandErrorCode::Io,
                                format!("cannot inspect an output: {error}"),
                            ));
                            break 'outer;
                        }
                    }
                }
                observed.push((variants_seen, output.is_whole(), fresh));
                entries_seen += 1;
                variants_seen += variant_count;
            }
        }

        let cursor_entry = if reached_end { 0 } else { entries_seen };
        let mut table = self.lock();
        if !table
            .claims
            .get(&id)
            .is_some_and(|claim| claim.generation == generation)
        {
            return CheckOutcome::Stale;
        }
        if let Some(reason) = freeze {
            table.freeze(id, reason.clone());
            return CheckOutcome::Frozen(reason);
        }
        // Classify and apply changed variants against the stored observation.
        let mut any_change = false;
        let mut mismatch: Option<CommandError> = None;
        {
            let Some(claim) = table.claims.get(&id) else {
                return CheckOutcome::ReachedEnd;
            };
            let Some(observation) = &claim.observation else {
                // Never observed: the baseline invariant is violated. Fail closed
                // with an actionable error rather than returning InProgress forever
                // (which would livelock the activation loop).
                let reason = cmd_err(
                    CommandErrorCode::InvalidState,
                    "output ownership has not been established for this torrent; recheck it",
                );
                table.freeze(id, reason.clone());
                return CheckOutcome::Frozen(reason);
            };
            for (base, entry, fresh) in &observed {
                // Shape invariant: the observation must cover every current variant.
                // A stale shape (after a path change) is rebuilt, never silently
                // skipped. With path changes re-observing, this should not fire.
                if *base + fresh.len() > observation.paths().len() {
                    table.mark_dirty(id);
                    return CheckOutcome::Stale;
                }
                let stored = &observation.paths()[*base..*base + fresh.len()];
                if let Err(reason) = classify_entry(*entry, stored, fresh) {
                    mismatch = Some(reason);
                    break;
                }
                if stored
                    .iter()
                    .zip(fresh)
                    .any(|(tagged, new)| &tagged.path != new)
                {
                    any_change = true;
                }
            }
        }
        if let Some(reason) = mismatch {
            table.freeze(id, reason.clone());
            return CheckOutcome::Frozen(reason);
        }
        if any_change {
            // Targeted reindex of changed variants.
            let updates: Vec<(usize, PathKind, ObservedPath<FileIdentity>)> = observed
                .iter()
                .flat_map(|(base, _entry, fresh)| {
                    fresh.iter().enumerate().map(move |(offset, path)| {
                        let index = base + offset;
                        (index, path)
                    })
                })
                .filter_map(|(index, path)| {
                    table
                        .claims
                        .get(&id)
                        .and_then(|claim| claim.observation.as_ref())
                        .map(|observation| (observation.paths()[index].kind, index, path.clone()))
                })
                .map(|(kind, index, path)| (index, kind, path))
                .collect();
            let old_paths: Vec<(PathKind, ObservedPath<FileIdentity>)> = {
                table
                    .claims
                    .get(&id)
                    .and_then(|claim| claim.observation.as_ref())
                    .map(|observation| {
                        updates
                            .iter()
                            .filter_map(|(index, kind, _)| {
                                observation
                                    .paths()
                                    .get(*index)
                                    .map(|tagged| (*kind, tagged.path.clone()))
                            })
                            .collect()
                    })
                    .unwrap_or_default()
            };
            for (kind, old) in &old_paths {
                table.physical.unindex_path(id, *kind, old);
            }
            for (_, kind, new) in &updates {
                table.physical.index_path(id, *kind, new);
            }
            if let Some(claim) = table.claims.get_mut(&id)
                && let Some(observation) = claim.observation.as_mut()
            {
                for (index, kind, new) in &updates {
                    observation.paths_mut()[*index] = TaggedPath {
                        kind: *kind,
                        path: new.clone(),
                    };
                }
            }
        }
        if let Some(claim) = table.claims.get_mut(&id) {
            claim.generation += 1;
            claim.cursor = CheckCursor {
                entry: cursor_entry,
            };
            if reached_end {
                claim.dirty = false;
            }
        }
        if reached_end {
            CheckOutcome::ReachedEnd
        } else {
            CheckOutcome::InProgress
        }
    }

    /// Explicit recovery: re-observe the whole claim, validate it against the rest
    /// of the library, and clear the freeze only if no conflict remains.
    pub(super) fn recover(&self, id: TorrentId, budget: u32) -> io::Result<()> {
        let (generation, kinded, tracker, token) = {
            let table = self.lock();
            let Some(claim) = table.claims.get(&id) else {
                return Err(io::Error::other("unknown output claim"));
            };
            let tracker = table.trackers.get(&id).cloned();
            let token = tracker.as_ref().map(OutputMutationTracker::recovery_token);
            (claim.generation, claim.kinded_outputs(), tracker, token)
        };
        let variants: usize = kinded
            .iter()
            .map(|(_, output)| output.entry_count() * if output.is_whole() { 1 } else { 2 })
            .sum();
        if variants > budget as usize {
            return Err(io::Error::other(
                "recovery budget too small to rescan the claim",
            ));
        }
        let mut probe = ClaimProbe::ignoring_inaccessible();
        let observation = observe_outputs(&kinded, &mut probe)?;
        #[cfg(test)]
        {
            let hook = self.after_recovery_observation.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        let post_generation = {
            let mut table = self.lock();
            if table
                .claims
                .get(&id)
                .is_none_or(|claim| claim.generation != generation)
            {
                return Err(io::Error::other(
                    "the output claim changed during recovery; retry",
                ));
            }
            if let Some(other) = conflict_with_other(&table.physical, &observation, id) {
                return Err(io::Error::other(format!(
                    "the recovered output still conflicts with torrent {}",
                    other.0
                )));
            }
            // Publish the fresh observation, keeping the claim frozen until the
            // tracker gate is released below.
            table.reobserve(id, observation);
            table.claims.get(&id).map(|claim| claim.generation)
        };
        self.clear_recovery_gate(id, tracker, token, post_generation)
            .map_err(|error| io::Error::other(error.message))
    }
}

/// Owners other than `self_id` whose stored observation overlaps `observation`.
fn conflict_with_other(
    index: &OwnershipIndex<FileIdentity>,
    observation: &ClaimObservation<FileIdentity>,
    self_id: TorrentId,
) -> Option<TorrentId> {
    for tagged in observation.paths() {
        let mut owners = index.overlapping_owners(tagged.path.entry(), tagged.path.locations());
        if let Some(parent) = tagged.path.regular_file_parent() {
            owners.extend(index.regular_file_owners(parent, tagged.path.name_is_unresolved()));
        }
        if let Some((other, _kind)) = owners.into_iter().find(|&(owner, _)| owner != self_id) {
            return Some(other);
        }
    }
    None
}

/// Classify a fresh observation of one entry against its stored expectation.
/// Expected progressions (missing → partial → complete) are accepted; any
/// disappearance or identity change is a mismatch that freezes the claim.
fn classify_entry(
    is_whole: bool,
    stored: &[TaggedPath<FileIdentity>],
    fresh: &[ObservedPath<FileIdentity>],
) -> Result<(), CommandError> {
    if is_whole {
        return Ok(());
    }
    let stored_final = stored.first();
    let stored_partial = stored.get(1);
    let (fresh_final, fresh_partial) = (fresh.first(), fresh.get(1));
    let final_change = entry_change(stored_final, fresh_final);
    let partial_change = entry_change(stored_partial, fresh_partial);
    if matches!(final_change, EntryChange::Replaced)
        || matches!(partial_change, EntryChange::Replaced)
    {
        return Err(cmd_err(
            CommandErrorCode::InvalidState,
            "an output file's identity changed",
        ));
    }
    if matches!(final_change, EntryChange::Disappeared) {
        return Err(cmd_err(
            CommandErrorCode::InvalidState,
            "an output file was removed",
        ));
    }
    if matches!(partial_change, EntryChange::Disappeared)
        && !matches!(final_change, EntryChange::Appeared)
    {
        return Err(cmd_err(
            CommandErrorCode::InvalidState,
            "a partial output was removed before completion",
        ));
    }
    Ok(())
}

#[derive(PartialEq, Eq)]
enum EntryChange {
    Unchanged,
    Appeared,
    Disappeared,
    Replaced,
}

fn entry_change(
    stored: Option<&TaggedPath<FileIdentity>>,
    fresh: Option<&ObservedPath<FileIdentity>>,
) -> EntryChange {
    let stored_entry = stored.and_then(|tagged| tagged.path.entry());
    let fresh_entry = fresh.and_then(|path| path.entry());
    match (stored_entry, fresh_entry) {
        (None, None) => EntryChange::Unchanged,
        (None, Some(_)) => EntryChange::Appeared,
        (Some(_), None) => EntryChange::Disappeared,
        (Some(a), Some(b)) if a == b => EntryChange::Unchanged,
        (Some(_), Some(_)) => EntryChange::Replaced,
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod admission_bench;
