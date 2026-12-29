//! Synchronous, scoped notifications for payload namespace mutations.
//!
//! A tracker belongs to one library owner. The engine normally captures its
//! `TorrentId` in the callback; storage and session never interpret that ID.
//! Generations are local to a tracker. Mutation IDs are globally unique only
//! so independently constructed trackers for the same owner cannot collide in
//! an active-mutation map; they are not a global generation or invalidation
//! epoch.
//!
//! Filesystem observations are made on the calling storage worker, outside the
//! emission lock. Emission is serialized per tracker and callbacks are invoked
//! while that lock is held. Callbacks therefore must be bounded, in-memory
//! operations: no filesystem I/O, async waiting, actor replies, new session
//! reserve/release/unregister operations, shutdown, or calls back into
//! `guard`/`subscribe`. Synchronous mutation bookkeeping may take the session
//! table lock.
//! Callbacks must not drop the last session output guard or move shadow. In
//! particular, an engine must never acquire the emission lock while holding
//! its ownership lock, and session code must never acquire a tracker while
//! holding the reservation-table lock (callbacks take the opposite order).
//! `Drop` can briefly wait for these bounded in-memory critical sections, but
//! does no I/O and performs no async wait.
//!
//! `recovery_token()` and `freeze()` are atomic and safe while the engine holds
//! its ownership-table lock. `mark_recovered(token)` takes the emission mutex
//! and must be called after dropping that table lock. `freeze()` advances the
//! generation before setting the flag; recovery rechecks the generation after
//! clearing it and restores the flag if a newer freeze raced the reset.
//!
//! Pre/post walks can overlap another guard on the same tracker. Every event
//! carries `active_mutations` and `observations_current`. A false
//! `observations_current` means the observations are hints only: recipients
//! must retain the affected owner's dirty marker and must not install the
//! observations as authoritative. `Uncertain` also freezes real filesystem
//! mutations; `Invalidated` marks in-memory topology changes dirty without a
//! tracker freeze. Active mutation IDs and counts let the recipient keep that
//! marker until a fresh, non-overlapped observation or recovery completes.

#[cfg(test)]
use std::ffi::OsStr;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use super::{ClaimPath, ClaimProbe, FileIdentity, SaveDirectory};

/// Globally unique mutation identifier. This is not a generation counter.
static NEXT_MUTATION_ID: AtomicU64 = AtomicU64::new(1);
static NEXT_TRACKER_ID: AtomicU64 = AtomicU64::new(1);

#[cfg(test)]
thread_local! {
    static OBSERVATION_HOOK: std::cell::RefCell<Option<Box<dyn Fn()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn observation_hook() {
    OBSERVATION_HOOK.with(|hook| {
        if let Some(hook) = hook.borrow().as_ref() {
            hook();
        }
    });
}

#[cfg(test)]
thread_local! {
    static RECOVERY_HOOK: std::cell::RefCell<Option<Box<dyn Fn()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn recovery_hook() {
    RECOVERY_HOOK.with(|hook| {
        if let Some(hook) = hook.borrow().as_ref() {
            hook();
        }
    });
}

#[cfg(test)]
type IoHook = Box<dyn Fn() -> io::Result<()>>;
#[cfg(test)]
type StagingHook = Box<dyn Fn(&Path, &OsStr) -> io::Result<()>>;

#[cfg(test)]
thread_local! {
    static RENAME_HOOK: std::cell::RefCell<Option<IoHook>> =
        const { std::cell::RefCell::new(None) };
    static MKDIR_HOOK: std::cell::RefCell<Option<IoHook>> =
        const { std::cell::RefCell::new(None) };
    static STAGING_HOOK: std::cell::RefCell<Option<StagingHook>> =
        const { std::cell::RefCell::new(None) };
    static REMOVE_PAYLOAD_HOOK: std::cell::RefCell<Option<IoHook>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn rename_hook() -> io::Result<()> {
    RENAME_HOOK.with(|hook| hook.borrow().as_ref().map_or(Ok(()), |hook| hook()))
}

#[cfg(test)]
pub(crate) fn mkdir_hook() -> io::Result<()> {
    MKDIR_HOOK.with(|hook| hook.borrow().as_ref().map_or(Ok(()), |hook| hook()))
}

#[cfg(test)]
pub(crate) fn staging_hook(root: &Path, name: &OsStr) -> io::Result<()> {
    STAGING_HOOK.with(|hook| {
        hook.borrow()
            .as_ref()
            .map_or(Ok(()), |hook| hook(root, name))
    })
}

#[cfg(test)]
pub(crate) fn remove_payload_hook() -> io::Result<()> {
    REMOVE_PAYLOAD_HOOK.with(|hook| hook.borrow().as_ref().map_or(Ok(()), |hook| hook()))
}

type Callback = Arc<dyn Fn(OutputMutationEvent) + Send + Sync + 'static>;

/// A filesystem root used to construct fresh, confined claim observations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputMutationRoot {
    /// The bound root identity, or `None` before creation/while unavailable.
    pub identity: Option<FileIdentity>,
    /// Recorded absolute save-root spelling.
    pub path: PathBuf,
    /// Recorded absolute confinement root. For local storage this equals `path`.
    pub allowed: PathBuf,
}

impl OutputMutationRoot {
    /// Constructs a root description for an engine-owned storage operation.
    #[must_use]
    pub fn new(identity: Option<FileIdentity>, path: PathBuf, allowed: PathBuf) -> Self {
        Self {
            identity,
            path,
            allowed,
        }
    }
}

/// One root-relative path whose structure may change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputMutationScope {
    pub root: OutputMutationRoot,
    /// `None` reserves/observes the whole root; `Some` is a relative entry.
    pub relative: Option<PathBuf>,
}

impl OutputMutationScope {
    /// Constructs a scope for an engine-owned storage operation.
    #[must_use]
    pub fn new(root: OutputMutationRoot, relative: Option<PathBuf>) -> Self {
        Self { root, relative }
    }

    /// Constructs a whole-root scope before a root has been bound.
    #[must_use]
    pub fn whole_root(path: &Path, allowed: &Path) -> Self {
        Self {
            root: OutputMutationRoot::new(None, path.to_path_buf(), allowed.to_path_buf()),
            relative: None,
        }
    }
}

/// A scope paired with its fresh read-only observation.
#[derive(Debug, Clone)]
pub struct ObservedMutationScope {
    pub scope: OutputMutationScope,
    /// `None` means that the resulting structure could not be established.
    pub observation: Option<ClaimPath>,
}

/// The phase of one scoped mutation notification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputMutationPhase {
    Begin,
    Finish(OutputMutationOutcome),
}

/// What is known about the mutation or invalidation when Finish is emitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputMutationOutcome {
    /// The resulting namespace is known. This includes a successful mutation
    /// and an atomic syscall error that provably made no change, such as EXDEV,
    /// EEXIST, or ENOENT. It does not mean the operation returned success or
    /// that the namespace changed.
    Applied,
    /// The mutation may have occurred, or the resulting namespace cannot be
    /// established. Recovery is required before further tracked mutations.
    Uncertain,
    /// An in-memory ownership or reservation invalidation completed without a
    /// filesystem mutation permit. Recipients must mark the affected topology
    /// dirty, but this is not filesystem uncertainty and must not freeze the
    /// tracker.
    Invalidated,
}

/// Classifies a result only at a single atomic syscall boundary. `known_no_change`
/// must contain only errors for which that syscall guarantees no namespace change.
/// Multi-step publication and cleanup must not use this helper to hide partial state.
pub(crate) fn outcome_for_result<T>(
    result: &io::Result<T>,
    known_no_change: &[io::ErrorKind],
) -> OutputMutationOutcome {
    match result {
        Ok(_) => OutputMutationOutcome::Applied,
        Err(error) if known_no_change.contains(&error.kind()) => OutputMutationOutcome::Applied,
        Err(_) => OutputMutationOutcome::Uncertain,
    }
}

/// Classifies one atomic syscall error using the same rules as
/// [`outcome_for_result`].
pub(crate) fn outcome_for_error(
    error: &io::Error,
    known_no_change: &[io::ErrorKind],
) -> OutputMutationOutcome {
    if known_no_change.contains(&error.kind()) {
        OutputMutationOutcome::Applied
    } else {
        OutputMutationOutcome::Uncertain
    }
}

/// A synchronous notification delivered on the storage worker.
#[derive(Debug, Clone)]
pub struct OutputMutationEvent {
    /// Globally unique across trackers, including trackers for the same owner.
    pub mutation_id: u64,
    /// Generation local to the emitting tracker.
    pub generation: u64,
    pub phase: OutputMutationPhase,
    /// Number of active guards on this tracker, including this event's guard.
    pub active_mutations: usize,
    /// Whether every supplied observation is complete and no overlapping guard
    /// makes it stale. False requires conservative dirty/frozen handling. True
    /// describes freshness only, not claim completeness: whole-root and parent
    /// scopes still require affected descendants to be reobserved before a
    /// claim is made authoritative again.
    pub observations_current: bool,
    pub scopes: Vec<ObservedMutationScope>,
}

/// A snapshot of one tracker's recovery generation. Capture it before starting
/// a fresh structure walk; a newer mutation or `freeze()` invalidates it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputRecoveryToken {
    generation: u64,
}

impl OutputRecoveryToken {
    /// The tracker generation captured by this token.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.generation
    }
}

struct Emission {
    active: usize,
}

struct Inner {
    id: u64,
    generation: AtomicU64,
    frozen: AtomicBool,
    emission: Mutex<Emission>,
    listeners: Mutex<Vec<Callback>>,
}

/// Cloneable owner-scoped mutation notifier.
#[derive(Clone)]
pub struct OutputMutationTracker {
    inner: Arc<Inner>,
}

impl fmt::Debug for OutputMutationTracker {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OutputMutationTracker")
            .field("id", &self.inner.id)
            .field("generation", &self.generation())
            .finish_non_exhaustive()
    }
}

impl OutputMutationTracker {
    /// Creates a tracker with its first bounded in-memory callback.
    #[must_use]
    pub fn new(callback: impl Fn(OutputMutationEvent) + Send + Sync + 'static) -> Self {
        Self {
            inner: Arc::new(Inner {
                id: NEXT_TRACKER_ID.fetch_add(1, Ordering::Relaxed),
                generation: AtomicU64::new(0),
                frozen: AtomicBool::new(false),
                emission: Mutex::new(Emission { active: 0 }),
                listeners: Mutex::new(vec![Arc::new(callback)]),
            }),
        }
    }

    /// Adds another callback sharing this tracker's generation and emission
    /// order. Subscribe before exposing the binding to storage workers.
    #[must_use]
    pub fn subscribe(
        &self,
        callback: impl Fn(OutputMutationEvent) + Send + Sync + 'static,
    ) -> Self {
        self.inner
            .listeners
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Arc::new(callback));
        self.clone()
    }

    /// Unique tracker identity, used only to make subscriptions idempotent.
    #[must_use]
    pub fn id(&self) -> u64 {
        self.inner.id
    }

    /// Returns the current generation without acquiring the emission lock.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.inner.generation.load(Ordering::Acquire)
    }

    /// Whether an uncertain Finish has stopped subsequent tracked mutations.
    #[must_use]
    pub fn is_frozen(&self) -> bool {
        self.inner.frozen.load(Ordering::Acquire)
    }

    /// Captures the generation used to condition a recovery reset. This is an
    /// atomic read and is safe while the engine holds its ownership-table lock.
    #[must_use]
    pub fn recovery_token(&self) -> OutputRecoveryToken {
        OutputRecoveryToken {
            generation: self.inner.generation.load(Ordering::SeqCst),
        }
    }

    /// Freezes subsequent tracked mutations without acquiring the emission
    /// mutex. The engine can call this while holding its ownership-table lock.
    ///
    /// The generation is advanced first so every in-flight recovery token is
    /// invalidated. `mark_recovered` rechecks that generation after clearing
    /// the flag and restores it if this freeze raced the reset. Guard Begin
    /// rechecks the flag under the emission mutex before any payload work.
    pub fn freeze(&self) {
        self.inner.generation.fetch_add(1, Ordering::SeqCst);
        self.inner.frozen.store(true, Ordering::SeqCst);
    }

    /// Releases the local stop gate only if `token` is still current and no
    /// mutation is active. Returns false without clearing the gate when a newer
    /// mutation or `freeze()` raced recovery.
    ///
    /// This method acquires the emission mutex. Call it after dropping the
    /// engine ownership-table lock, never while holding that lock. Successful
    /// recovery does not advance the generation. Session markers still require
    /// their own idle rebind or release.
    #[must_use]
    pub fn mark_recovered(&self, token: OutputRecoveryToken) -> bool {
        let emission = lock(&self.inner.emission);
        if emission.active != 0 || self.inner.generation.load(Ordering::SeqCst) != token.generation
        {
            return false;
        }
        self.inner.frozen.store(false, Ordering::SeqCst);
        #[cfg(test)]
        recovery_hook();
        if self.inner.generation.load(Ordering::SeqCst) != token.generation {
            // `freeze()` does not take the emission mutex. If it raced the
            // reset, restore its gate before allowing another guard Begin.
            self.inner.frozen.store(true, Ordering::SeqCst);
            return false;
        }
        true
    }

    fn ensure_mutable(&self) -> io::Result<()> {
        if self.is_frozen() {
            return Err(frozen_mutation_error());
        }
        Ok(())
    }

    /// Whether two handles share the same generation and emission sequence.
    #[must_use]
    pub fn shares_tracker(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    /// Takes fresh pre-observations and emits Begin before any guarded mutation.
    ///
    /// # Errors
    /// Returns an observation error without emitting Begin or permitting the
    /// guarded mutation. This fails closed when the affected structure cannot
    /// be established.
    pub fn guard(&self, scopes: Vec<OutputMutationScope>) -> io::Result<OutputMutationGuard> {
        self.ensure_mutable()?;
        let observation_generation = self.generation();
        let observed = observe(&scopes)?;
        self.begin(
            scopes,
            observed,
            Some(observation_generation),
            GuardPermit::FilesystemMutation,
        )
    }

    /// Emits a scoped Begin without filesystem I/O for an in-memory ownership
    /// invalidation on an async actor. This guard has no filesystem mutation
    /// permit: unknown Finish and Drop emit `Invalidated`, never `Uncertain`,
    /// and do not set the tracker-local freeze. Recipients must retain dirty
    /// topology state until a storage worker completes fresh recovery. The
    /// explicit outcome distinguishes this operation from mutation failures,
    /// including when the scope list is empty.
    #[must_use]
    pub fn guard_uncertain(&self, scopes: Vec<OutputMutationScope>) -> OutputMutationGuard {
        let observed = scopes
            .iter()
            .cloned()
            .map(|scope| ObservedMutationScope {
                scope,
                observation: None,
            })
            .collect();
        match self.begin(scopes, observed, None, GuardPermit::InMemoryInvalidation) {
            Ok(guard) => guard,
            Err(_) => unreachable!("in-memory invalidations bypass the frozen-mutation gate"),
        }
    }

    fn begin(
        &self,
        scopes: Vec<OutputMutationScope>,
        observed: Vec<ObservedMutationScope>,
        observation_generation: Option<u64>,
        permit: GuardPermit,
    ) -> io::Result<OutputMutationGuard> {
        debug_assert_eq!(
            observation_generation.is_some(),
            permit == GuardPermit::FilesystemMutation
        );
        let mut emission = lock(&self.inner.emission);
        if observation_generation.is_some() && self.is_frozen() {
            return Err(frozen_mutation_error());
        }
        let observations_current = observation_generation.is_some_and(|generation| {
            emission.active == 0 && self.inner.generation.load(Ordering::Acquire) == generation
        }) && observed.iter().all(|scope| scope.observation.is_some());
        let mutation_id = NEXT_MUTATION_ID.fetch_add(1, Ordering::Relaxed);
        let generation = self.inner.generation.fetch_add(1, Ordering::AcqRel) + 1;
        emission.active += 1;
        let active_mutations = emission.active;
        emit(
            &self.inner,
            OutputMutationEvent {
                mutation_id,
                generation,
                phase: OutputMutationPhase::Begin,
                active_mutations,
                observations_current,
                scopes: observed,
            },
        );
        drop(emission);
        Ok(OutputMutationGuard {
            tracker: self.clone(),
            mutation_id,
            scopes,
            finished: false,
            permit,
        })
    }

    fn finish(
        &self,
        mutation_id: u64,
        outcome: OutputMutationOutcome,
        scopes: Vec<ObservedMutationScope>,
        observation_generation: u64,
        permit: GuardPermit,
    ) {
        let mut emission = lock(&self.inner.emission);
        let active_mutations = emission.active;
        let observations_current = permit == GuardPermit::FilesystemMutation
            && active_mutations == 1
            && self.inner.generation.load(Ordering::Acquire) == observation_generation
            && scopes.iter().all(|scope| scope.observation.is_some());
        // Release the active count before invoking user code so a panicking
        // callback cannot leave the tracker permanently busy. Callback panic is
        // nevertheless outside the API contract.
        emission.active = emission.active.saturating_sub(1);
        if outcome == OutputMutationOutcome::Uncertain && permit == GuardPermit::FilesystemMutation
        {
            self.inner.frozen.store(true, Ordering::Release);
        }
        let generation = self.inner.generation.fetch_add(1, Ordering::AcqRel) + 1;
        emit(
            &self.inner,
            OutputMutationEvent {
                mutation_id,
                generation,
                phase: OutputMutationPhase::Finish(outcome),
                active_mutations,
                observations_current,
                scopes,
            },
        );
    }
}

fn frozen_mutation_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "payload mutations are frozen until ownership structure recovery completes",
    )
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Emit while the caller holds the per-tracker emission lock. The listener
/// lock is only used to clone the callback list and is never held during a
/// callback, preventing listener-list lock recursion.
fn emit(inner: &Inner, event: OutputMutationEvent) {
    let listeners = lock(&inner.listeners).clone();
    for listener in listeners {
        listener(event.clone());
    }
}

/// The operations a guard is permitted to represent. This is explicit so an
/// empty scope list cannot make an in-memory invalidation look like a real
/// filesystem mutation, or vice versa.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GuardPermit {
    FilesystemMutation,
    InMemoryInvalidation,
}

/// A single active mutation or invalidation guard. Dropping it emits the
/// unknown outcome for its permit; it may briefly wait for the bounded callback.
#[derive(Debug)]
pub struct OutputMutationGuard {
    tracker: OutputMutationTracker,
    mutation_id: u64,
    scopes: Vec<OutputMutationScope>,
    finished: bool,
    permit: GuardPermit,
}

impl OutputMutationGuard {
    /// Takes fresh post-observations for a filesystem mutation guard and emits
    /// Finish. Observation failure is reported as `Uncertain` and returned after
    /// the notification is emitted. In-memory invalidation guards must use
    /// [`Self::finish_uncertain`] or Drop, which emit `Invalidated` without I/O.
    pub fn finish(mut self, outcome: OutputMutationOutcome) -> io::Result<()> {
        self.finished = true;
        let observation_generation = self.tracker.generation();
        let (scopes, error) = observe_partial(&self.scopes);
        let outcome = if error.is_some() {
            OutputMutationOutcome::Uncertain
        } else {
            outcome
        };
        self.tracker.finish(
            self.mutation_id,
            outcome,
            scopes,
            observation_generation,
            self.permit,
        );
        error.map_or(Ok(()), Err)
    }

    /// Emits the unknown Finish for this guard's permit without post-observation
    /// I/O. Filesystem mutation guards emit `Uncertain` and freeze; guards from
    /// [`OutputMutationTracker::guard_uncertain`] emit `Invalidated` and do not
    /// freeze.
    pub fn finish_uncertain(mut self) {
        self.finished = true;
        self.finish_unknown_inner();
    }

    fn finish_unknown_inner(&self) {
        let scopes = self
            .scopes
            .iter()
            .cloned()
            .map(|scope| ObservedMutationScope {
                scope,
                observation: None,
            })
            .collect();
        let outcome = match self.permit {
            GuardPermit::FilesystemMutation => OutputMutationOutcome::Uncertain,
            GuardPermit::InMemoryInvalidation => OutputMutationOutcome::Invalidated,
        };
        self.tracker.finish(
            self.mutation_id,
            outcome,
            scopes,
            self.tracker.generation(),
            self.permit,
        );
    }
}

impl Drop for OutputMutationGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        // No post-walk is attempted during drop. In particular, unwinding never
        // performs filesystem I/O; only the bounded emission callback is waited
        // for, as documented on the tracker.
        self.finish_unknown_inner();
    }
}

fn observe(scopes: &[OutputMutationScope]) -> io::Result<Vec<ObservedMutationScope>> {
    let (observed, error) = observe_partial(scopes);
    match error {
        Some(error) => Err(error),
        None => Ok(observed),
    }
}

fn observe_partial(
    scopes: &[OutputMutationScope],
) -> (Vec<ObservedMutationScope>, Option<io::Error>) {
    let mut probe = ClaimProbe::default();
    let mut first_error = None;
    let observed = scopes
        .iter()
        .map(|scope| {
            #[cfg(test)]
            observation_hook();
            let observation = match probe.observe(
                &scope.root.path,
                &scope.root.allowed,
                scope.relative.as_deref(),
            ) {
                Ok(observation) => Some(observation),
                Err(error) => {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                    None
                }
            };
            ObservedMutationScope {
                scope: scope.clone(),
                observation,
            }
        })
        .collect();
    (observed, first_error)
}

/// A group used when one operation touches roots with different trackers.
/// Each tracker receives its own scoped Begin/Finish pair.
#[derive(Debug, Default)]
pub(crate) struct OutputMutationGuards(Vec<OutputMutationGuard>);

impl OutputMutationGuards {
    pub(crate) fn finish(mut self, outcome: OutputMutationOutcome) -> io::Result<()> {
        let mut first_error = None;
        for guard in std::mem::take(&mut self.0) {
            if let Err(error) = guard.finish(outcome)
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Finishes the guards without changing the filesystem operation's result.
    /// Post-observation failure is already emitted as `Uncertain` and freezes
    /// subsequent tracked mutations until `mark_recovered`. Logging it here
    /// must not skip ownership bookkeeping or trigger an inappropriate
    /// rollback after the namespace mutation has happened; any later mutation
    /// attempt fails at its guard instead of continuing while frozen.
    pub(crate) fn finish_result<T>(
        self,
        outcome: OutputMutationOutcome,
        result: io::Result<T>,
    ) -> io::Result<T> {
        if let Err(error) = self.finish(outcome) {
            tracing::warn!(%error, "could not observe a completed payload mutation");
        }
        result
    }
}

/// Builds guards for all supplied roots, coalescing scopes that share a tracker.
pub(crate) fn mutation_guards(
    roots: &[(&SaveDirectory, Option<&Path>)],
) -> io::Result<OutputMutationGuards> {
    let mut groups: Vec<(OutputMutationTracker, Vec<OutputMutationScope>)> = Vec::new();
    for (root, relative) in roots {
        let Some(tracker) = root.output_mutations() else {
            continue;
        };
        let scope = root.mutation_scope(*relative);
        if let Some((_, scopes)) = groups
            .iter_mut()
            .find(|(candidate, _)| candidate.shares_tracker(tracker))
        {
            scopes.push(scope);
        } else {
            groups.push((tracker.clone(), vec![scope]));
        }
    }

    let mut guards = Vec::with_capacity(groups.len());
    for (tracker, scopes) in groups {
        guards.push(tracker.guard(scopes)?);
    }
    Ok(OutputMutationGuards(guards))
}

#[cfg(test)]
mod tests;
