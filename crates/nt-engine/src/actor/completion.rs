//! The durable completion target and the engine's retry policy.

use nt_storage::bound::{RemovalKind, SaveDirectory};
use tokio::time::Instant;

use super::*;
use crate::store::{removal_entries, removal_path};

const FIRST_RETRY: Duration = Duration::from_secs(30);
const MAX_RETRY: Duration = Duration::from_secs(10 * 60);

pub(super) struct CompletionMove {
    pub(super) target: StoredCompletion,
    pub(super) error: Option<String>,
    retry: Option<(Instant, Duration)>,
    // A runtime move also has a write-ahead marker. Only a restarted move must keep
    // its source check deferred and treat a successful rollback as possibly split.
    pub(super) recovering: bool,
}

impl From<StoredCompletion> for CompletionMove {
    fn from(target: StoredCompletion) -> Self {
        Self {
            recovering: target.started,
            target,
            error: None,
            retry: None,
        }
    }
}

impl StoredCompletion {
    pub(super) async fn check_target(&self) -> Result<(), CommandError> {
        if !self.output_root.is_valid()
            || self.scope.as_ref().is_some_and(|scope| {
                scope.resolved_path != self.output_root.path
                    || scope.allowed_root != self.output_root.allowed_root
            })
        {
            return Err(cmd_err(
                CommandErrorCode::InvalidState,
                "invalid saved completion directory",
            ));
        }
        let (volume, missing) = capture_save_location(&self.output_root, self.scope.is_some())
            .await
            .map_err(|error| io_err(&error))?;
        if volume != self.volume || (missing && !self.create_missing) {
            return Err(cmd_err(
                CommandErrorCode::Io,
                "the saved completion directory or volume is unavailable",
            ));
        }
        Ok(())
    }
}

impl Entry {
    pub(super) fn completion_started(&self) -> bool {
        self.completion
            .as_ref()
            .is_some_and(|completion| completion.target.started)
    }

    pub(super) fn other_storage_root(&self) -> Option<&DeleteRoot> {
        self.interrupted_move_root.as_ref().or_else(|| {
            self.completion
                .as_ref()
                .filter(|completion| completion.target.started)
                .map(|completion| &completion.target.output_root)
        })
    }

    fn completion_ready(&self) -> bool {
        self.completion.as_ref().is_some_and(|completion| {
            !self.moving
                && !self.paused
                && self.error.is_none()
                && self.pending_remove.is_none()
                && (completion.recovering
                    || self.last.as_ref().is_some_and(|stats| {
                        !stats.moving && stats.error.is_none() && stats.is_durable_finished()
                    }))
        })
    }

    pub(super) fn completion_due(&self, now: Instant) -> bool {
        self.completion_ready()
            && self
                .completion
                .as_ref()
                .and_then(|completion| completion.retry)
                .is_none_or(|(due, _)| due <= now)
    }

    pub(super) fn completion_failed(&mut self, now: Instant, message: String) {
        if let Some(completion) = &mut self.completion {
            let delay = completion
                .retry
                .map_or(FIRST_RETRY, |(_, previous)| (previous * 2).min(MAX_RETRY));
            completion.retry = Some((now + delay, delay));
            completion.error = Some(message);
            self.cached_row = None;
        }
    }
}

impl Actor {
    pub(super) async fn begin_completion_move(&mut self, i: usize) {
        let entry = &self.entries[i];
        if self.rechecks.contains(entry.id) {
            return;
        }
        let Some(completion) = &entry.completion else {
            return;
        };
        let id = entry.id;
        let recovering = completion.recovering;
        let target = completion.target.clone();
        let result = async {
            target.check_target().await?;
            if recovering && self.outputs.layout(id).is_none() {
                return Err(cmd_err(CommandErrorCode::InvalidState, UNSETTLED_MOVE));
            }
            self.begin_move_with_recovery(
                id,
                target.path,
                target.scope,
                MoveOrigin::Completion,
                recovering,
            )
            .await
            .map_err(|(_, error)| error)
        }
        .await;
        if let Err(error) = result {
            self.entries[i].completion_failed(Instant::now(), error.message);
            self.publish_command_effects();
        }
    }

    pub(super) async fn resume_with_completion(&mut self, i: usize) -> Result<(), CommandError> {
        self.rechecks.require_settled(self.entries[i].id)?;
        let Some(completion) = &self.entries[i].completion else {
            return self.resume(i).await;
        };
        if completion.recovering {
            // Record the user's intent without releasing the session's recovery pause.
            if self.entries[i].paused {
                self.commit_entry(i, |stored| {
                    stored.paused = false;
                    stored.seeding_goal_reached = Some(false);
                })
                .await?;
                self.entries[i].paused = false;
                self.entries[i].seeding_goal_reached = false;
                self.entries[i].cached_row = None;
            }
        } else {
            self.resume(i).await?;
        }
        self.sample_entries();
        if self.entries[i].completion_ready() {
            self.begin_completion_move(i).await;
        }
        Ok(())
    }
}

pub(super) type IncompletePath = (PathBuf, Option<SavePathScope>);

pub(super) fn mismatched_scopes() -> CommandError {
    cmd_err(
        CommandErrorCode::InvalidInput,
        "an incomplete path and its scope must be supplied together",
    )
}

pub(super) fn split_scopes(
    scopes: Option<SaveScopes>,
    incomplete: Option<PathBuf>,
) -> Result<(Option<SavePathScope>, Option<IncompletePath>), CommandError> {
    let (save_scope, incomplete_scope) = scopes.map_or((None, None), |scopes| {
        (Some(scopes.save), scopes.incomplete)
    });
    if save_scope.is_some() && incomplete_scope.is_some() != incomplete.is_some() {
        return Err(mismatched_scopes());
    }
    Ok((save_scope, incomplete.map(|path| (path, incomplete_scope))))
}

pub(super) async fn add_location(
    path: PathBuf,
    scope: Option<SavePathScope>,
    incomplete: Option<IncompletePath>,
    meta: Option<&Arc<Metainfo>>,
) -> Result<(StoredCompletion, Option<CompletionMove>), CommandError> {
    if path.as_os_str().is_empty()
        || incomplete
            .as_ref()
            .is_some_and(|(path, _)| path.as_os_str().is_empty())
    {
        return Err(cmd_err(
            CommandErrorCode::InvalidInput,
            "no download folder given",
        ));
    }
    let output_error = |error| {
        if meta.is_some() {
            add_err(&AddTorrentError::Output(error))
        } else {
            io_err(&error)
        }
    };
    let target = capture_location(path, scope).await.map_err(output_error)?;
    let Some((path, scope)) = incomplete else {
        return Ok((target, None));
    };
    let initial = capture_location(path, scope).await.map_err(output_error)?;
    if initial.output_root.path == target.output_root.path {
        return Ok((target, None));
    }
    if let Some(meta) = meta {
        let final_only = blocking({
            let meta = Arc::clone(meta);
            let initial = initial.output_root.clone();
            let target = target.output_root.clone();
            move || Ok(has_payload(&target, &meta)? && !has_payload(&initial, &meta)?)
        })
        .await
        .map_err(output_error)?;
        if final_only {
            return Ok((target, None));
        }
    }
    Ok((initial, Some(CompletionMove::from(target))))
}

async fn capture_location(
    path: PathBuf,
    scope: Option<SavePathScope>,
) -> io::Result<StoredCompletion> {
    let output_root = capture_output_root(&path, scope.as_ref()).await?;
    let (volume, create_missing) = capture_save_location(&output_root, scope.is_some()).await?;
    Ok(StoredCompletion {
        path,
        scope,
        output_root,
        volume,
        create_missing,
        started: false,
    })
}

fn has_payload(root: &DeleteRoot, meta: &Metainfo) -> io::Result<bool> {
    let directory = match SaveDirectory::open_within(&root.path, Some(&root.allowed_root), false) {
        Ok(directory) => directory,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    for (index, _) in removal_entries(meta).filter(|(_, file)| !file.is_symlink()) {
        if directory
            .removal_entry_evidence(&removal_path(meta, index)?)?
            .is_some_and(|evidence| evidence.kind == RemovalKind::File)
        {
            return Ok(true);
        }
    }
    Ok(false)
}
