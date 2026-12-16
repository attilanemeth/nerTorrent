//! Lets the host choose priorities while the engine still owns the payload hold.

use std::collections::BTreeSet;
use std::mem::size_of;
use std::sync::Arc;

use nt_api::command::{CommandErrorCode, FilePriority};
use nt_api::{FileIndex, TorrentId};
use tokio::task::{JoinError, JoinSet};

use super::{Actor, Entry};
use crate::{MAILBOX_PAYLOAD_BYTES, MagnetSelectionPolicy};

type Priorities = Vec<(FileIndex, FilePriority)>;
type Selection = (TorrentId, Option<Priorities>);

#[derive(Default)]
pub(super) struct AutoConfirmation {
    policy: Option<MagnetSelectionPolicy>,
    // At most one ID per library entry, removed on confirmation or removal.
    pub(super) ready: BTreeSet<TorrentId>,
    pub(super) jobs: JoinSet<Selection>,
}

impl AutoConfirmation {
    pub(super) fn queue_if_ready(&mut self, entry: &mut Entry) {
        if entry.auto_confirm
            && !entry.auto_confirmation_queued
            && entry.awaiting_file_selection()
            && entry.meta.is_some()
            && self.policy.is_some()
        {
            // Keep the marker after popping the ID so a declined hold is evaluated once.
            entry.auto_confirmation_queued = true;
            self.ready.insert(entry.id);
        }
    }
}

impl Actor {
    pub(crate) fn set_magnet_selection_policy(&mut self, policy: Option<MagnetSelectionPolicy>) {
        self.auto_confirmation.policy = policy;
        self.auto_confirmation.ready.clear();
        for entry in &mut self.entries {
            entry.auto_confirmation_queued = false;
            self.auto_confirmation.queue_if_ready(entry);
        }
    }

    pub(super) fn start_auto_confirmation(&mut self) {
        let auto = &mut self.auto_confirmation;
        if !auto.jobs.is_empty() {
            return;
        }
        let Some(policy) = &auto.policy else { return };
        while let Some(id) = auto.ready.pop_first() {
            let Some(entry) = self.entries.iter().find(|entry| entry.id == id) else {
                continue;
            };
            if let Some(meta) = &entry.meta
                && entry.pending_remove.is_none()
            {
                let meta = Arc::clone(meta);
                let policy = Arc::clone(policy);
                auto.jobs.spawn_blocking(move || (id, policy(&meta)));
                break;
            }
        }
    }

    pub(super) async fn finish_auto_confirmation(&mut self, result: Result<Selection, JoinError>) {
        match result {
            Ok((id, Some(files))) => {
                if files.len() > MAILBOX_PAYLOAD_BYTES / size_of::<(FileIndex, FilePriority)>() {
                    tracing::warn!(
                        torrent_id = id.0,
                        "automatic file selection exceeds the priority batch limit"
                    );
                } else if let Ok(i) = self.require_pending_selection(id) {
                    let paused = self.entries[i].paused;
                    if let Err(error) = self.confirm_file_selection(i, files, paused).await
                        && error.code != CommandErrorCode::NotFound
                    {
                        tracing::warn!(torrent_id = id.0, code = ?error.code, "could not confirm automatic file selection");
                    }
                    self.publish_command_effects();
                }
            }
            Ok((_, None)) => {}
            Err(_) => tracing::warn!("automatic file selection worker failed"),
        }
        self.start_auto_confirmation();
    }
}
