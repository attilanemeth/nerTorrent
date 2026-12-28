//! Slow add preparation runs independently; only the engine publishes the library.

use std::collections::{HashMap, HashSet};

use tokio::sync::OwnedSemaphorePermit;
use tokio::task::Id as TaskId;

use super::*;

/// Concurrent add preparations. Small candidates share these slots, so a single
/// slow (many-file) candidate no longer blocks every later import.
const MAX_ACTIVE_ADDS: usize = 4;
/// Concurrent "large" (many-file) candidates. Their ownership probe walks two
/// paths per file (the logical name and its `.part` form) and can hold a
/// blocking worker for minutes on a slow share. Reserve the remaining slots for
/// small candidates so a queue of large adds cannot starve unrelated small ones.
const MAX_LARGE_ADDS: usize = 1;
/// Concurrent metainfo loads (parse plus root-name/path-mapping application).
/// Loads are cheap compared to the ownership probe, but still bound the retained
/// metainfo while they run. Up to this many raw `.torrent` buffers can be in
/// flight outside the pending-byte budget, an overshoot of at most
/// `MAX_LOADING_ADDS * MAX_TORRENT_FILE` bytes.
const MAX_LOADING_ADDS: usize = 4;
/// At most this many expensive loads (a filesystem metainfo read or a large
/// in-memory buffer) run at once. One of the [`MAX_LOADING_ADDS`] load slots is
/// reserved for a cheap in-memory import, so a small `Bytes`/magnet RPC is never
/// queued behind a full set of stalled filesystem reads.
const MAX_EXPENSIVE_LOADING: usize = MAX_LOADING_ADDS - 1;
/// A cheap load is an in-memory `Bytes`/magnet import with no save scopes and at
/// most this many retained bytes; it cannot stall on the filesystem.
const CHEAP_LOAD_BYTES: usize = 64 * 1024;
/// Files (excluding pads) at or above this count classify a torrent as "large".
const LARGE_FILE_THRESHOLD: usize = 1024;
/// At most this many large (many-file) candidates may wait parked behind the
/// occupied large lane. Capping the parked backlog reserves queue slots for
/// small candidates, which would otherwise be rejected behind a full queue.
const MAX_PARKED_LARGE: usize = 3;
/// Half of the pending-byte budget is the parked-large reserve; the other half
/// stays available to small candidates even while the large backlog is full.
const LARGE_BACKLOG_BYTES: usize = crate::MAILBOX_PAYLOAD_BYTES / 2;

#[derive(Default)]
pub(super) struct Additions {
    /// Adds waiting to be loaded (parsed), in arrival order.
    pending: VecDeque<Request>,
    /// Retained-metainfo estimate of the `pending` and `ready` backlogs.
    pending_bytes: usize,
    /// Loaded adds waiting for a preparation slot, in arrival order.
    ready: VecDeque<Ready>,
    /// Replies and payload permits for jobs still in flight (loading or
    /// preparing), keyed by the task id the job reports. Keeping these in the
    /// actor rather than the task lets a panicked task still reply and release
    /// its budget.
    active: HashMap<TaskId, Active>,
    /// Info-hash keys of adds that left the mailbox but have not yet published
    /// or been rejected, so a parallel duplicate cannot double-claim an output.
    inflight: HashSet<String>,
    pub(super) jobs: JoinSet<AddJob>,
}

struct Active {
    /// Wire info-hash key in hex; empty until the add is loaded.
    key: String,
    /// Whether the candidate is "large" (see [`LARGE_FILE_THRESHOLD`]).
    large: bool,
    /// Whether the load is cheap (small in-memory `Bytes`/magnet, no scopes).
    cheap: bool,
    /// Retained-metainfo estimate, carried across the load/prepare split.
    bytes: usize,
    reply: oneshot::Sender<CommandResult>,
    // Admission must continue accounting for a request after it leaves the mailbox.
    _payload_budget: Option<OwnedSemaphorePermit>,
}

struct Ready {
    loaded: Box<Loaded>,
    id: TorrentId,
    active: Active,
}

pub(super) enum AddJob {
    Loaded(Result<Box<Loaded>, CommandError>),
    Prepared(Result<Box<Prepared>, CommandError>),
}

pub(super) fn is_add(command: &Command) -> bool {
    matches!(
        command,
        Command::AddTorrent { .. } | Command::AddSeed { .. } | Command::AddMagnet { .. }
    )
}

/// A cheap load is a small in-memory import that cannot stall on the
/// filesystem: a `Bytes` metainfo or a magnet URI, with no save scopes to
/// recheck, whose retained request bytes fit [`CHEAP_LOAD_BYTES`].
fn is_cheap_load(command: &Command, scopes: Option<&SaveScopes>, bytes: usize) -> bool {
    if bytes > CHEAP_LOAD_BYTES || scopes.is_some() {
        return false;
    }
    match command {
        Command::AddTorrent { source, .. } | Command::AddSeed { source, .. } => {
            matches!(source, MetainfoSource::Bytes(_))
        }
        Command::AddMagnet { .. } => true,
        _ => false,
    }
}

#[cfg(test)]
fn metainfo_source_path(command: &Command) -> Option<&Path> {
    match command {
        Command::AddTorrent {
            source: MetainfoSource::Path(path),
            ..
        }
        | Command::AddSeed {
            source: MetainfoSource::Path(path),
            ..
        } => Some(path),
        _ => None,
    }
}

fn is_add_message(message: &Msg) -> bool {
    match message {
        Msg::Command(command, ..)
        | Msg::ScopedCommand(command, ..)
        | Msg::AutoConfirmMagnet(command, ..) => is_add(command),
        _ => false,
    }
}

struct Request {
    command: Command,
    scopes: Option<SaveScopes>,
    auto_confirm: bool,
    active: Active,
}

impl Request {
    fn new(queued: QueuedMsg) -> Self {
        let QueuedMsg {
            msg,
            _payload_budget,
        } = queued;
        let (command, scopes, auto_confirm, reply) = match msg {
            Msg::Command(command, reply) => (command, None, false, reply),
            Msg::ScopedCommand(command, scopes, reply) => (command, Some(scopes), false, reply),
            Msg::AutoConfirmMagnet(command, scopes, reply) => (command, scopes, true, reply),
            _ => unreachable!("only add messages enter the preparation queue"),
        };
        let bytes = request_bytes(&command, scopes.as_ref());
        let cheap = is_cheap_load(&command, scopes.as_ref(), bytes);
        Self {
            command,
            scopes,
            auto_confirm,
            active: Active {
                key: String::new(),
                large: false,
                cheap,
                bytes,
                reply,
                _payload_budget,
            },
        }
    }
}

// The mailbox's permits cover edit/import options. Pending adds also retain
// metainfo, paths and labels, so bound their allocated buffers independently.
fn request_bytes(command: &Command, scopes: Option<&SaveScopes>) -> usize {
    let (save_path, labels, mut bytes) = match command {
        Command::AddTorrent {
            source,
            root_name,
            path_mappings,
            save_path,
            labels,
            ..
        }
        | Command::AddSeed {
            source,
            root_name,
            path_mappings,
            save_path,
            labels,
            ..
        } => {
            let source = match source {
                MetainfoSource::Bytes(bytes) => bytes.capacity(),
                MetainfoSource::Path(path) => path.capacity(),
            };
            (
                save_path,
                labels,
                source
                    .saturating_add(root_name.as_ref().map_or(0, String::capacity))
                    .saturating_add(crate::store::path_mappings_heap_bytes(path_mappings)),
            )
        }
        Command::AddMagnet {
            uri,
            save_path,
            labels,
            ..
        } => (save_path, labels, uri.capacity()),
        _ => unreachable!("only add commands enter preparation"),
    };
    bytes = bytes
        .saturating_add(save_path.capacity())
        .saturating_add(labels.capacity().saturating_mul(size_of::<String>()));
    for label in labels {
        bytes = bytes.saturating_add(label.capacity());
    }
    if let Command::AddTorrent {
        incomplete_path,
        file_priorities,
        ..
    }
    | Command::AddMagnet {
        incomplete_path,
        file_priorities,
        ..
    } = command
    {
        bytes = bytes
            .saturating_add(incomplete_path.as_ref().map_or(0, PathBuf::capacity))
            .saturating_add(
                file_priorities
                    .capacity()
                    .saturating_mul(size_of::<(FileIndex, FilePriority)>()),
            );
    }
    if let Some(scopes) = scopes {
        for scope in std::iter::once(&scopes.save).chain(scopes.incomplete.as_ref()) {
            bytes = bytes
                .saturating_add(scope.allowed_root.capacity())
                .saturating_add(scope.resolved_path.capacity());
        }
    }
    bytes
}

impl Additions {
    fn backlog_byte_budget(cheap: bool) -> usize {
        if cheap {
            crate::MAILBOX_PAYLOAD_BYTES
        } else {
            crate::MAILBOX_PAYLOAD_BYTES.saturating_sub(CHEAP_LOAD_BYTES)
        }
    }

    fn loading(&self) -> usize {
        self.active.values().filter(|a| a.key.is_empty()).count()
    }

    fn expensive_loading(&self) -> usize {
        self.active
            .values()
            .filter(|a| a.key.is_empty() && !a.cheap)
            .count()
    }

    fn preparing(&self) -> usize {
        self.active.values().filter(|a| !a.key.is_empty()).count()
    }

    fn large_preparing(&self) -> usize {
        self.active
            .values()
            .filter(|a| !a.key.is_empty() && a.large)
            .count()
    }
}

impl Actor {
    pub(super) async fn handle_queued(&mut self, queued: QueuedMsg, pending_limit: usize) {
        if !is_add_message(&queued.msg) {
            let QueuedMsg {
                msg,
                _payload_budget,
            } = queued;
            self.handle(msg).await;
            return;
        }
        let request = Request::new(queued);
        // Bound the not-yet-prepared backlog by count and retained metainfo. A
        // cheap in-memory import has a count slot and byte reserve that expensive
        // imports cannot consume. Loading jobs count too: moving their results
        // into `ready` must not consume that reserved slot.
        let cheap = request.active.cheap;
        let count_limit = if cheap {
            pending_limit
        } else {
            pending_limit.saturating_sub(1)
        };
        let byte_budget = Additions::backlog_byte_budget(cheap);
        let backlog = !self.additions.pending.is_empty() || !self.additions.ready.is_empty();
        let lone = self.additions.active.is_empty() && !backlog;
        if self.additions.pending.len() + self.additions.ready.len() + self.additions.loading()
            >= count_limit
            || (!lone
                && request.active.bytes > byte_budget.saturating_sub(self.additions.pending_bytes))
        {
            let _ = request.active.reply.send(Err(cmd_err(
                CommandErrorCode::Busy,
                "the engine's add preparation queue is full",
            )));
            return;
        }
        self.additions.pending_bytes += request.active.bytes;
        self.additions.pending.push_back(request);
        self.start_loads();
    }

    fn start_loads(&mut self) {
        while let Some(request) = self.next_loadable() {
            self.additions.pending_bytes -= request.active.bytes;
            let Request {
                command,
                scopes,
                auto_confirm,
                active,
            } = request;
            self.spawn_loading(active, command, scopes, auto_confirm);
        }
    }

    /// Pops the next pending request that may start loading. Expensive loads
    /// share at most [`MAX_EXPENSIVE_LOADING`] slots; the remaining slot is
    /// reserved for a cheap load, which is also preferred over an expensive one
    /// so it bypasses blocked filesystem reads.
    fn next_loadable(&mut self) -> Option<Request> {
        let cheap_index = self
            .additions
            .pending
            .iter()
            .position(|request| request.active.cheap);
        if self.additions.loading() >= MAX_LOADING_ADDS {
            return None;
        }
        if self.additions.expensive_loading() >= MAX_EXPENSIVE_LOADING {
            return cheap_index.and_then(|i| self.additions.pending.remove(i));
        }
        if let Some(i) = cheap_index {
            return self.additions.pending.remove(i);
        }
        self.additions.pending.pop_front()
    }

    fn spawn_loading(
        &mut self,
        active: Active,
        command: Command,
        scopes: Option<SaveScopes>,
        auto_confirm: bool,
    ) {
        #[cfg(test)]
        let shared = Arc::clone(&self.shared);
        let task = self.additions.jobs.spawn(async move {
            #[cfg(test)]
            if metainfo_source_path(&command).is_some()
                && let Err(error) = blocking(move || shared.wait_before_path_load()).await
            {
                return AddJob::Loaded(Err(io_err(&error)));
            }
            AddJob::Loaded(
                Loaded::load(command, scopes, auto_confirm)
                    .await
                    .map(Box::new),
            )
        });
        self.additions.active.insert(task.id(), active);
    }

    fn can_prepare(&self, large: bool) -> bool {
        self.additions.preparing() < MAX_ACTIVE_ADDS
            && (!large || self.additions.large_preparing() < MAX_LARGE_ADDS)
    }

    /// Whether a loaded candidate may join the `ready` backlog. A large import
    /// that can start immediately never parks, so it bypasses the backlog
    /// budget; a large import that must park is capped by count and by its byte
    /// reserve, so a stream of huge imports cannot fill the shared backlog and
    /// starve small adds. Small imports share the remaining byte budget.
    fn check_ready_admission(
        &self,
        large: bool,
        cheap: bool,
        retained: usize,
    ) -> Option<CommandError> {
        if large && !self.can_prepare(large) {
            let parked = self
                .additions
                .ready
                .iter()
                .filter(|ready| ready.active.large)
                .count();
            let parked_bytes: usize = self
                .additions
                .ready
                .iter()
                .filter(|ready| ready.active.large)
                .map(|ready| ready.active.bytes)
                .sum();
            if parked >= MAX_PARKED_LARGE
                || parked_bytes.saturating_add(retained) > LARGE_BACKLOG_BYTES
            {
                return Some(cmd_err(
                    CommandErrorCode::Busy,
                    "the engine's add preparation queue is full",
                ));
            }
        }
        let backlog = !self.additions.pending.is_empty() || !self.additions.ready.is_empty();
        // An oversized import may bypass the shared byte budget only when it is
        // a true lone import (nothing in flight) or it can start immediately
        // (never parking). Otherwise it is parked, so it must fit the budget.
        let can_start = self.additions.active.is_empty() && !backlog || self.can_prepare(large);
        if !can_start
            && retained
                > Additions::backlog_byte_budget(cheap).saturating_sub(self.additions.pending_bytes)
        {
            return Some(cmd_err(
                CommandErrorCode::Busy,
                "the engine's add preparation queue is full",
            ));
        }
        None
    }

    fn start_prepares(&mut self) {
        while let Some(index) = self
            .additions
            .ready
            .iter()
            .position(|ready| self.can_prepare(ready.active.large))
        {
            let Some(ready) = self.additions.ready.remove(index) else {
                continue;
            };
            self.additions.pending_bytes -= ready.active.bytes;
            let Ready { loaded, id, active } = ready;
            self.spawn_preparing(active, id, loaded);
        }
    }

    fn spawn_preparing(&mut self, active: Active, id: TorrentId, loaded: Box<Loaded>) {
        let context = Context::new(self);
        let task = self.additions.jobs.spawn(async move {
            AddJob::Prepared(loaded.prepare(id, context).await.map(Box::new))
        });
        self.additions.active.insert(task.id(), active);
    }

    pub(super) async fn on_add_prepared(&mut self, done: Result<(TaskId, AddJob), JoinError>) {
        let (task, job) = match done {
            Ok(pair) => pair,
            Err(error) => {
                // The task panicked: its `Active` is still keyed by the task id.
                if let Some(active) = self.additions.active.remove(&error.id()) {
                    // A preparing task reserves its hash; release it so a later
                    // import of the same torrent is not rejected as a duplicate.
                    if !active.key.is_empty() {
                        self.additions.inflight.remove(&active.key);
                    }
                    let _ = active.reply.send(Err(cmd_err(
                        CommandErrorCode::Io,
                        format!("add preparation failed: {error}"),
                    )));
                }
                self.start_prepares();
                self.start_loads();
                return;
            }
        };
        let Some(active) = self.additions.active.remove(&task) else {
            return;
        };
        match job {
            AddJob::Loaded(Ok(loaded)) => self.on_add_loaded(active, *loaded).await,
            AddJob::Loaded(Err(error)) => {
                self.publish_command_effects();
                let _ = active.reply.send(Err(error));
                self.start_loads();
            }
            AddJob::Prepared(result) => {
                self.additions.inflight.remove(&active.key);
                let result = match result {
                    Ok(prepared) => self.commit_add(*prepared).await,
                    Err(error) => Err(error),
                };
                self.publish_command_effects();
                let _ = active.reply.send(result);
                self.start_prepares();
                self.start_loads();
            }
        }
    }

    async fn on_add_loaded(&mut self, mut active: Active, loaded: Loaded) {
        let key = loaded.key();
        // The real retained metainfo is known only after parsing: a path source
        // was charged just its path at admission. Recheck the byte budget and the
        // parked-large reserve before reserving a hash or an id, so an oversized
        // candidate is rejected rather than parked behind the large lane.
        let retained = loaded.retained_bytes().max(active.bytes);
        let large = loaded.is_large();
        if let Some(error) = self.check_ready_admission(large, active.cheap, retained) {
            self.publish_command_effects();
            let _ = active.reply.send(Err(error));
            self.start_loads();
            return;
        }
        let admission = self
            .check_new(&key, loaded.admission_path(), loaded.is_magnet())
            .and_then(|()| {
                if self.additions.inflight.contains(&key) {
                    Err(cmd_err(
                        CommandErrorCode::Duplicate,
                        "torrent already added",
                    ))
                } else {
                    self.new_id()
                }
            });
        match admission {
            Ok(id) => {
                self.additions.inflight.insert(key.clone());
                active.key = key;
                active.large = large;
                active.bytes = retained;
                self.additions.pending_bytes += retained;
                self.additions.ready.push_back(Ready {
                    loaded: Box::new(loaded),
                    id,
                    active,
                });
                self.start_prepares();
                self.start_loads();
            }
            Err(error) => {
                self.publish_command_effects();
                let _ = active.reply.send(Err(error));
                self.start_loads();
            }
        }
    }

    // Direct actor callers use the same preparation and commit path. The mailbox
    // dispatch above leaves the actor free instead of awaiting the preparation.
    pub(super) async fn add_inline(
        &mut self,
        command: Command,
        scopes: Option<SaveScopes>,
        auto_confirm: bool,
    ) -> CommandResult {
        let loaded = self
            .wait_with_queries(Loaded::load(command, scopes, auto_confirm))
            .await?;
        self.check_new(&loaded.key(), loaded.admission_path(), loaded.is_magnet())?;
        let id = self.new_id()?;
        let context = Context::new(self);
        let prepared = self.wait_with_queries(loaded.prepare(id, context)).await?;
        self.commit_add(prepared).await
    }

    async fn commit_add(&mut self, mut prepared: Prepared) -> CommandResult {
        let entry = &prepared.entry;
        let id = entry.id;
        if let Err(error) = self.check_new(&entry.key, &entry.save_path, entry.magnet.is_some()) {
            self.wait_with_queries(prepared.discard()).await;
            return Err(error);
        }
        // No preparation owns a saved list image. This image includes every
        // command and completion processed while the filesystem work was pending.
        let stored = entry.stored();
        // A cancelled waiter cannot cancel a submitted list write. Preserve the
        // claim and metainfo once publication can start, even if the actor is
        // then dropped. Only a confirmed rejection makes releasing them safe.
        prepared.claim.keep();
        let created_copy = prepared
            .copy
            .as_mut()
            .is_some_and(|copy| std::mem::take(&mut copy.created));
        let result = self
            .save_proposed_list_in_mode(ListSaveMode::Add, |state| state.torrents.push(stored))
            .await;
        if let ListCommit::Rejected(error) = result {
            prepared.claim.outputs = Some(Arc::clone(&self.outputs));
            if let Some(copy) = &mut prepared.copy {
                copy.created = created_copy;
            }
            self.wait_with_queries(prepared.discard()).await;
            return Err(error);
        }
        if let Some(start) = prepared.start.take() {
            let (ready, registered) = oneshot::channel();
            let _ = start.send(ready);
            let _ = self.wait_with_queries(registered).await;
        }
        self.entries.push(prepared.entry);
        if let ListCommit::Published(mut error) = result {
            error
                .message
                .push_str(". The torrent remains in the library");
            return Err(error);
        }
        Ok(CommandOutcome::Added { id })
    }

    pub(super) async fn shutdown_additions(&mut self) {
        self.additions.pending.clear();
        self.additions.ready.clear();
        self.additions.pending_bytes = 0;
        self.additions.inflight.clear();
        // Do not abort a submitted filesystem closure: it can still acquire a
        // claim or create a metainfo file after its async waiter is cancelled.
        // Drain every preparation and discard its result without publishing.
        while let Some(done) = self.additions.jobs.join_next().await {
            if let Ok(AddJob::Prepared(Ok(prepared))) = done {
                prepared.discard().await;
            }
        }
        self.additions.active.clear();
    }
}

struct Context {
    session: Arc<Session>,
    outputs: Arc<Outputs>,
    state_dir: PathBuf,
    #[cfg(any(test, feature = "test-util"))]
    shared: Arc<Shared>,
}

impl Context {
    fn new(actor: &Actor) -> Self {
        Self {
            session: Arc::clone(&actor.session),
            outputs: Arc::clone(&actor.outputs),
            state_dir: actor.state_dir.clone(),
            #[cfg(any(test, feature = "test-util"))]
            shared: Arc::clone(&actor.shared),
        }
    }
}

pub(super) struct Loaded {
    kind: Kind,
    settings: AddSettings,
}

enum Kind {
    Torrent {
        bytes: Vec<u8>,
        meta: Arc<Metainfo>,
        content: TorrentContent,
        root_name: Option<String>,
        path_mappings: Vec<(String, String)>,
        seed_only: bool,
    },
    Magnet {
        uri: String,
        magnet: Magnet,
        awaiting_file_selection: bool,
        auto_confirm: bool,
    },
}

impl Loaded {
    async fn load(
        command: Command,
        scopes: Option<SaveScopes>,
        auto_confirm: bool,
    ) -> Result<Self, CommandError> {
        if let Some(scopes) = &scopes {
            Actor::check_command_scopes(scopes).await?;
        }
        let (kind, settings) = match command {
            Command::AddTorrent {
                source,
                root_name,
                path_mappings,
                save_path,
                incomplete_path,
                paused,
                preallocation,
                file_priorities,
                labels,
            } => {
                let (save_scope, incomplete) = completion::split_scopes(scopes, incomplete_path)?;
                let labels = normalize_labels(labels)?;
                let (bytes, meta, content) = load_torrent(
                    source,
                    root_name.clone(),
                    path_mappings.clone(),
                    TorrentContent::New,
                )
                .await?;
                validate_file_priorities(meta.files.len(), &file_priorities)?;
                (
                    Kind::Torrent {
                        bytes,
                        meta: Arc::new(meta),
                        content,
                        root_name,
                        path_mappings,
                        seed_only: false,
                    },
                    AddSettings {
                        save_path,
                        save_scope,
                        incomplete,
                        paused,
                        preallocation,
                        file_priorities,
                        labels,
                    },
                )
            }
            Command::AddSeed {
                source,
                root_name,
                path_mappings,
                save_path,
                paused,
                labels,
            } => {
                let (save_scope, incomplete) = completion::split_scopes(scopes, None)?;
                let labels = normalize_labels(labels)?;
                let (bytes, meta, content) = load_torrent(
                    source,
                    root_name.clone(),
                    path_mappings.clone(),
                    TorrentContent::New,
                )
                .await?;
                (
                    Kind::Torrent {
                        bytes,
                        meta: Arc::new(meta),
                        content,
                        root_name,
                        path_mappings,
                        seed_only: true,
                    },
                    AddSettings {
                        save_path,
                        save_scope,
                        incomplete,
                        paused,
                        preallocation: Some(Preallocation::None),
                        file_priorities: Vec::new(),
                        labels,
                    },
                )
            }
            Command::AddMagnet {
                uri,
                save_path,
                incomplete_path,
                paused,
                preallocation,
                select_files_before_download,
                file_priorities,
                labels,
            } => {
                let (save_scope, incomplete) = completion::split_scopes(scopes, incomplete_path)?;
                let labels = normalize_labels(labels)?;
                let magnet = Magnet::parse(uri.trim()).map_err(|error| {
                    cmd_err(
                        CommandErrorCode::InvalidInput,
                        format!("not a valid magnet link: {error}"),
                    )
                })?;
                (
                    Kind::Magnet {
                        uri: uri.trim().to_owned(),
                        magnet,
                        awaiting_file_selection: select_files_before_download,
                        auto_confirm,
                    },
                    AddSettings {
                        save_path,
                        save_scope,
                        incomplete,
                        paused,
                        preallocation,
                        file_priorities,
                        labels,
                    },
                )
            }
            _ => unreachable!("only add commands enter preparation"),
        };
        Ok(Self { kind, settings })
    }

    fn key(&self) -> String {
        match &self.kind {
            Kind::Torrent { meta, .. } => meta.info_hash.wire_id(),
            Kind::Magnet { magnet, .. } => magnet.info_hash.wire_id(),
        }
        .to_hex()
    }

    fn is_magnet(&self) -> bool {
        matches!(self.kind, Kind::Magnet { .. })
    }

    /// Whether the ownership probe will walk enough paths to classify this
    /// candidate as "large" for lane admission. Magnets resolve lazily and never
    /// observe a full file layout during preparation.
    fn is_large(&self) -> bool {
        match &self.kind {
            Kind::Torrent { meta, .. } => {
                meta.files.iter().filter(|file| !file.pad).count() >= LARGE_FILE_THRESHOLD
            }
            Kind::Magnet { .. } => false,
        }
    }

    /// An estimate of the metainfo retained by this candidate
    /// once parsed. A path source only charged its path at admission; loading
    /// reads the raw `.torrent` bytes and the parser keeps a decoded copy of the
    /// info dictionary (`raw_info`), so the real retention is much larger.
    ///
    /// The estimate accounts for the raw buffer, the decoded info copy, the
    /// decoded file table (each file's path and symlink-target components) and
    /// the decoded strings (name, trackers, web seeds, comment, created-by).
    /// Parser-private geometry and path indexes remain bounded by the metainfo
    /// limits; this queue estimate is not a process-wide heap limit.
    fn retained_bytes(&self) -> usize {
        match &self.kind {
            Kind::Torrent { bytes, meta, .. } => {
                let mut retained = bytes.capacity();
                // The parser keeps a copy of the info dictionary (`raw_info`).
                retained = retained.saturating_add(meta.raw_info().len());
                // Decoded BEP 52 piece layers live outside raw_info. Reserve a
                // second input-sized buffer for their payload and map overhead.
                if meta.info_hash.v2().is_some() {
                    retained = retained.saturating_add(bytes.capacity().saturating_mul(2));
                }
                retained = retained.saturating_add(meta.name.capacity());
                for tier in &meta.trackers {
                    retained = retained
                        .saturating_add(tier.capacity().saturating_mul(size_of::<String>()));
                    for url in tier {
                        retained = retained.saturating_add(url.capacity());
                    }
                }
                retained = retained
                    .saturating_add(meta.url_list.capacity().saturating_mul(size_of::<String>()));
                for url in &meta.url_list {
                    retained = retained.saturating_add(url.capacity());
                }
                if let Some(seeds) = &meta.http_seeds {
                    retained = retained
                        .saturating_add(seeds.capacity().saturating_mul(size_of::<String>()));
                    for seed in seeds {
                        retained = retained.saturating_add(seed.capacity());
                    }
                }
                retained =
                    retained.saturating_add(meta.comment.as_ref().map_or(0, String::capacity));
                retained =
                    retained.saturating_add(meta.created_by.as_ref().map_or(0, String::capacity));
                // Decoded file table: entry overhead plus each path and
                // symlink-target component's string allocation.
                retained = retained.saturating_add(
                    meta.files
                        .capacity()
                        .saturating_mul(size_of::<nt_metainfo::FileEntry>()),
                );
                for file in &meta.files {
                    retained = retained
                        .saturating_add(file.path.capacity().saturating_mul(size_of::<String>()));
                    for component in &file.path {
                        retained = retained.saturating_add(component.capacity());
                    }
                    if let Some(target) = &file.symlink_target {
                        retained = retained
                            .saturating_add(target.capacity().saturating_mul(size_of::<String>()));
                        for component in target {
                            retained = retained.saturating_add(component.capacity());
                        }
                    }
                }
                retained
            }
            Kind::Magnet { uri, .. } => uri.capacity(),
        }
    }

    fn admission_path(&self) -> &Path {
        if self.is_magnet() {
            self.settings
                .incomplete
                .as_ref()
                .map_or(&self.settings.save_path, |(path, _)| path)
        } else {
            &self.settings.save_path
        }
    }

    async fn prepare(mut self, id: TorrentId, context: Context) -> Result<Prepared, CommandError> {
        let key = self.key();
        #[cfg(any(test, feature = "test-util"))]
        {
            let shared = Arc::clone(&context.shared);
            let gate_key = key.clone();
            blocking(move || shared.wait_before_add_preparation(&gate_key))
                .await
                .map_err(|error| io_err(&error))?;
        }
        #[cfg(test)]
        if context
            .shared
            .panic_add_preparation
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            panic!("test-induced add preparation panic");
        }
        let AddSettings {
            save_path,
            save_scope,
            incomplete,
            paused,
            preallocation,
            file_priorities,
            labels,
        } = self.settings;
        let meta = match &self.kind {
            Kind::Torrent { meta, .. } => Some(meta),
            Kind::Magnet { .. } => None,
        };
        let (location, completion) =
            completion::add_location(save_path, save_scope, incomplete, meta).await?;
        let StoredCompletion {
            path: save_path,
            scope: save_scope,
            output_root,
            volume: save_volume,
            create_missing: create_save_root,
            ..
        } = location;
        let seed_only = matches!(
            self.kind,
            Kind::Torrent {
                seed_only: true,
                ..
            }
        );
        if seed_only && create_save_root {
            return Err(cmd_err(
                CommandErrorCode::InvalidInput,
                "seed-only mode requires an existing download directory",
            ));
        }
        let (meta, content, stopped, file_priorities) = match &mut self.kind {
            Kind::Torrent { meta, content, .. } => {
                let stopped = if paused && !seed_only {
                    let meta = Arc::clone(meta);
                    let root = output_root.path.clone();
                    let session = Arc::clone(&context.session);
                    let priorities = session_priorities(&file_priorities);
                    blocking(move || {
                        Ok(session
                            .stopped_selection(&meta, &root, &[], &priorities)
                            .map(|selection| (meta, selection)))
                    })
                    .await
                    .map_err(|error| add_err(&AddTorrentError::Output(error)))?
                } else {
                    None
                };
                (
                    Some(Arc::clone(meta)),
                    std::mem::replace(content, TorrentContent::New),
                    stopped,
                    file_priorities,
                )
            }
            Kind::Magnet {
                awaiting_file_selection: true,
                ..
            } => {
                if !file_priorities.is_empty() {
                    return Err(cmd_err(
                        CommandErrorCode::InvalidInput,
                        "set file priorities when confirming the selection",
                    ));
                }
                (None, TorrentContent::New, None, file_priorities)
            }
            Kind::Magnet { magnet, .. } => {
                let session = Arc::clone(&context.session);
                let magnet = magnet.clone();
                let root = output_root.path.clone();
                blocking(move || {
                    let mut stopped = None;
                    let cached = session.cached_magnet_metainfo(&magnet).map(|meta| {
                        validate_file_priorities(meta.files.len(), &file_priorities)?;
                        let meta = Arc::new(meta);
                        if paused {
                            stopped = session
                                .stopped_selection(
                                    &meta,
                                    &root,
                                    &magnet.select_only,
                                    &session_priorities(&file_priorities),
                                )
                                .map(|selection| (Arc::clone(&meta), selection));
                        }
                        let mut content = TorrentContent::New;
                        content.check(&meta);
                        Ok((meta, content))
                    });
                    Ok(cached.transpose().map(|cached| {
                        let (meta, content) = cached
                            .map_or((None, TorrentContent::New), |(meta, content)| {
                                (Some(meta), content)
                            });
                        (meta, content, stopped, file_priorities)
                    }))
                })
                .await
                .map_err(|error| io_err(&error))??
            }
        };
        let claim = claim_output(&context, id, meta.as_ref(), &output_root, seed_only).await?;
        let mut copy = None;
        let (source, magnet, awaiting_file_selection, auto_confirm) = match self.kind {
            Kind::Torrent {
                bytes,
                root_name,
                path_mappings,
                ..
            } => {
                let kept = blocking({
                    let dir = context.state_dir.join(TORRENT_DIR);
                    let key = key.clone();
                    let runtime = tokio::runtime::Handle::current();
                    move || {
                        let (path, created) = keep_metainfo(&dir, &key, id, &bytes)?;
                        Ok(MetainfoCopy {
                            path,
                            created,
                            runtime,
                        })
                    }
                })
                .await
                .map_err(|error| io_err(&error))?;
                let path = kept.path.clone();
                copy = Some(kept);
                let source = if seed_only {
                    StoredSource::Seed {
                        path,
                        root_name,
                        path_mappings,
                    }
                } else {
                    StoredSource::File {
                        path,
                        root_name,
                        path_mappings,
                    }
                };
                (source, None, false, false)
            }
            Kind::Magnet {
                uri,
                magnet,
                awaiting_file_selection,
                auto_confirm,
            } => (
                StoredSource::Magnet { uri },
                Some(magnet),
                awaiting_file_selection,
                auto_confirm,
            ),
        };
        let content_size = meta.as_ref().map(|meta| meta.content_length());
        let mut entry = Entry {
            id,
            key,
            source,
            // Cached magnet metainfo reserves ownership and supplies the stopped
            // selection, but adoption still belongs to the magnet/session path.
            meta: if magnet.is_some() { None } else { meta },
            magnet,
            content_size,
            content,
            save_path,
            save_scope,
            output_root: Some(output_root),
            interrupted_move_root: None,
            interrupted_move: None,
            completion,
            save_volume: Some(save_volume),
            create_save_root,
            paused,
            preallocation,
            file_priorities: sort_file_priorities(file_priorities),
            magnet_selection: if awaiting_file_selection {
                MagnetSelection::Awaiting
            } else {
                MagnetSelection::Default
            },
            auto_confirm,
            auto_confirmation_queued: false,
            offline_files: None,
            handle: None,
            observer: None,
            cached_row: None,
            tracker_issues: Vec::new(),
            tracker_revision: TrackerRevision(RandomState::new().hash_one(id)),
            tracker_override: None,
            limits: Limits::default(),
            seeding_override: None,
            sequential: false,
            sequential_override: None,
            last: None,
            rate_history: RateHistoryBuffer::default(),
            verified_bytes: 0,
            selection: None,
            seeding_goal_reached: false,
            totals: StoredTotals::default(),
            labels,
            error: None,
            moving: false,
            pending_remove: None,
            readers: None,
        };
        entry.remember_stopped_selection(stopped);
        let info_hash = entry.meta.as_ref().map(|meta| meta.info_hash);
        let magnet = entry.magnet.clone();
        let session = Arc::clone(&context.session);
        let saved_added_at = blocking(move || {
            let hash = info_hash.or_else(|| {
                let magnet = magnet.as_ref()?;
                Some(
                    session
                        .cached_magnet_metainfo(magnet)
                        .map_or(magnet.info_hash, |meta| meta.info_hash),
                )
            });
            Ok(hash.and_then(|hash| session.saved_added_at(hash)))
        })
        .await
        .unwrap_or_default();
        entry.totals.added_at = Some(saved_added_at.unwrap_or_else(crate::create::unix_now));
        let mut prepared = Prepared {
            entry,
            start: None,
            claim,
            copy,
        };
        if !prepared.entry.paused || prepared.entry.awaiting_file_selection() {
            let (start, ready) = oneshot::channel();
            prepared.start = Some(start);
            if let Err(error) = prepared
                .entry
                .start(&context.session, context.outputs, Some(ready))
                .await
            {
                prepared.discard().await;
                return Err(add_err(&error));
            }
        }
        #[cfg(test)]
        if context
            .shared
            .panic_add_preparation_after_start
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            panic!("test-induced post-start add preparation panic");
        }
        Ok(prepared)
    }
}

pub(super) struct Prepared {
    entry: Entry,
    start: Option<oneshot::Sender<oneshot::Sender<()>>>,
    claim: Claim,
    copy: Option<MetainfoCopy>,
}

impl Prepared {
    async fn discard(mut self) {
        // Keep ownership until the gated session has released its reservation.
        self.start.take();
        if let Some(handle) = &self.entry.handle {
            handle.shutdown().await;
        }
        drop(self.claim);
        if let Some(mut copy) = self.copy.take() {
            copy.discard().await;
        }
    }
}

struct Claim {
    id: TorrentId,
    outputs: Option<Arc<Outputs>>,
}

impl Claim {
    fn keep(&mut self) {
        self.outputs = None;
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        if let Some(outputs) = &self.outputs {
            outputs.release(self.id);
        }
    }
}

async fn claim_output(
    context: &Context,
    id: TorrentId,
    meta: Option<&Arc<Metainfo>>,
    root: &DeleteRoot,
    seed_only: bool,
) -> Result<Claim, CommandError> {
    let outputs = Arc::clone(&context.outputs);
    let root = OutputRoot::from(root);
    let Some(meta) = meta else {
        let claim = Claim {
            id,
            outputs: Some(Arc::clone(&outputs)),
        };
        outputs.register_unresolved(id, Some(root));
        return Ok(claim);
    };
    let meta = Arc::clone(meta);
    // Reject frozen lexical overlaps before waiting for a maintenance worker.
    blocking({
        let root = root.clone();
        let meta = Arc::clone(&meta);
        let outputs = Arc::clone(&outputs);
        move || {
            let output = OutputPaths::for_metainfo(&meta, root)?;
            Ok(outputs.check_removing_overlap(&output))
        }
    })
    .await
    .map_err(|error| io_err(&error))??;
    // Add preparation is already serialized and bounded by Additions. Ownership
    // lookups must not wait behind long payload reads on the shared disk pool.
    blocking(move || {
        let result = (|| {
            let output = OutputPaths::for_metainfo(&meta, root).map_err(|error| io_err(&error))?;
            outputs.insert_with_access(id, output, seed_only)?;
            // The worker owns the guard: dropping its async receiver does not
            // stop the filesystem work or leave a late claim unowned.
            Ok(Claim {
                id,
                outputs: Some(outputs),
            })
        })();
        Ok(result)
    })
    .await
    .map_err(|error| io_err(&error))?
}

struct MetainfoCopy {
    path: PathBuf,
    created: bool,
    runtime: tokio::runtime::Handle,
}

impl MetainfoCopy {
    async fn discard(&mut self) {
        if self.created {
            let path = self.path.clone();
            let _ = blocking(move || std::fs::remove_file(path)).await;
            self.created = false;
        }
    }
}

impl Drop for MetainfoCopy {
    fn drop(&mut self) {
        if self.created {
            // The ordinary error/shutdown paths await discard. This also covers
            // an abandoned blocking result or an unexpectedly cancelled actor.
            let path = self.path.clone();
            self.runtime.spawn_blocking(move || {
                let _ = std::fs::remove_file(path);
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn ownership_admission_does_not_wait_for_busy_payload_workers() {
        let work = tempfile::tempdir().unwrap();
        let session = Arc::new(
            Session::new(nt_session::SessionConfig {
                listen_addr: None,
                utp: nt_session::UtpPolicy::Disabled,
                enable_dht: false,
                enable_trackers: false,
                enable_portmap: false,
                disk_threads: 1,
                ..Default::default()
            })
            .await
            .unwrap(),
        );
        let meta = Arc::new(
            Metainfo::from_bytes(
                b"d4:infod6:lengthi1e4:name3:new12:piece lengthi16384e6:pieces20:00000000000000000000ee",
            )
            .unwrap(),
        );
        let (location, _) =
            completion::add_location(work.path().join("payload"), None, None, Some(&meta))
                .await
                .unwrap();
        let context = Context {
            session: Arc::clone(&session),
            outputs: Arc::default(),
            state_dir: work.path().join("state"),
            shared: Arc::default(),
        };
        let (entered, waiting) = oneshot::channel();
        let (release, proceed) = oneshot::channel();
        let occupied = Arc::clone(&session);
        let payload_job = tokio::spawn(async move {
            occupied
                .run_disk_maintenance(0, move || {
                    let _ = entered.send(());
                    let _ = proceed.blocking_recv();
                    Ok(())
                })
                .await
        });
        tokio::time::timeout(Duration::from_secs(10), waiting)
            .await
            .unwrap()
            .unwrap();
        let admitted = tokio::time::timeout(
            Duration::from_secs(2),
            claim_output(
                &context,
                TorrentId(1),
                Some(&meta),
                &location.output_root,
                false,
            ),
        )
        .await;
        // Release before asserting so a regression cannot leave a blocked worker.
        let _ = release.send(());
        payload_job.await.unwrap().unwrap();
        let _claim = admitted
            .expect("an unrelated payload read blocked ownership admission")
            .unwrap();
        session.shutdown().await;
    }

    #[tokio::test]
    async fn cancelled_worker_waiter_does_not_leave_a_late_output_claim() {
        let work = tempfile::tempdir().unwrap();
        let session = Arc::new(
            Session::new(nt_session::SessionConfig {
                listen_addr: None,
                utp: nt_session::UtpPolicy::Disabled,
                enable_dht: false,
                enable_trackers: false,
                enable_portmap: false,
                ..Default::default()
            })
            .await
            .unwrap(),
        );
        let outputs = Arc::new(Outputs::default());
        let context = Context {
            session: Arc::clone(&session),
            outputs: Arc::clone(&outputs),
            state_dir: work.path().join("state"),
            shared: Arc::default(),
        };
        let references = Arc::strong_count(&outputs) - 1; // The task consumes context.
        let meta = Arc::new(
            Metainfo::from_bytes(
                b"d4:infod6:lengthi1e4:name3:new12:piece lengthi16384e6:pieces20:00000000000000000000ee",
            )
            .unwrap(),
        );
        let (location, _) =
            completion::add_location(work.path().join("payload"), None, None, Some(&meta))
                .await
                .unwrap();
        let (entered, waiting) = oneshot::channel();
        let (release, proceed) = oneshot::channel();
        outputs.after_next_snapshot(move || {
            let _ = entered.send(());
            let _ = proceed.blocking_recv();
        });
        let id = TorrentId(1);
        let task = tokio::spawn(async move {
            claim_output(&context, id, Some(&meta), &location.output_root, false).await
        });
        tokio::time::timeout(Duration::from_secs(10), waiting)
            .await
            .unwrap()
            .unwrap();
        task.abort();
        assert!(matches!(task.await, Err(error) if error.is_cancelled()));
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            // The worker closure owns an Arc until both its result and guard have
            // been dropped. Waiting on that lifetime avoids a timing-based sleep.
            while Arc::strong_count(&outputs) != references {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(outputs.layout(id).is_none());
        session.shutdown().await;
    }
}
