//! Durable copy evidence and replay of interrupted storage moves.

use nt_session::{MoveError, PendingStorageMove};
use nt_storage::bound::RelocateRecovery;

use super::*;

impl Actor {
    pub(super) fn relocation_recovery(
        &self,
        i: usize,
        root: &DeleteRoot,
        save_path: &Path,
        save_scope: Option<&SavePathScope>,
    ) -> RelocateRecovery {
        let entry = &self.entries[i];
        let id = entry.id;
        let copies = entry
            .interrupted_move
            .as_ref()
            .map(|record| record.off_length_copies.clone())
            .unwrap_or_default();
        let target = (root.clone(), save_path.to_path_buf(), save_scope.cloned());
        let events = self.moves_tx.clone();
        let recovery = RelocateRecovery::new(copies, move |index, identity, len| {
            let (reply, saved) = oneshot::channel();
            events
                .send(MoveEvent::RelocationEvidence {
                    id,
                    target: Box::new(target.clone()),
                    index,
                    identity,
                    len,
                    reply,
                })
                .map_err(|_| io::ErrorKind::BrokenPipe)?;
            saved
                .blocking_recv()
                .map_err(|_| io::ErrorKind::BrokenPipe)?
        });
        if entry.completion_started() || entry.interrupted_move.is_some() {
            recovery.with_rename_evidence()
        } else {
            recovery
        }
    }

    pub(super) async fn record_relocation_evidence(
        &mut self,
        id: TorrentId,
        (root, save_path, save_scope): (DeleteRoot, PathBuf, Option<SavePathScope>),
        index: usize,
        identity: FileIdentity,
        len: u64,
    ) -> io::Result<()> {
        let i = self.find(id).ok_or(io::ErrorKind::NotFound)?;
        let entry = &mut self.entries[i];
        entry.interrupted_move_root = Some(root);
        entry
            .interrupted_move
            .get_or_insert_with(|| InterruptedMove {
                save_path,
                save_scope,
                off_length_copies: BTreeMap::new(),
            })
            .off_length_copies
            .insert(index, (identity, len));
        self.try_persist(ListSaveMode::MoveJournal).await
    }

    pub(super) async fn recover_interrupted_move(&mut self, i: usize) {
        let entry = &self.entries[i];
        let id = entry.id;
        let Some(record) = &entry.interrupted_move else {
            return;
        };
        // A zero-entry intent (persisted before a manual move started) still names the
        // destination root; recovery re-runs the relocation and re-adopts already-moved
        // files by identity and length, so an empty copy map is no longer a dead end.
        if !entry
            .interrupted_move_root
            .as_ref()
            .is_some_and(DeleteRoot::is_valid)
            || self.outputs.layout(id).is_none()
        {
            self.entries[i].error = Some(UNSETTLED_MOVE.into());
            return;
        }
        let (reply, _) = oneshot::channel();
        if let Err((_, error)) = self
            .begin_move_with_recovery(
                id,
                record.save_path.clone(),
                record.save_scope.clone(),
                MoveOrigin::User { reply },
                true,
            )
            .await
        {
            self.entries[i].error = Some(error.message);
        }
    }

    pub(super) async fn start_move_recovery_handle(
        &mut self,
        i: usize,
    ) -> Result<(), CommandError> {
        let entry = &mut self.entries[i];
        if entry.handle.is_none() {
            entry
                .start(&self.session, Arc::clone(&self.outputs), None)
                .await
                .map_err(|error| add_err(&error))?;
        }
        if let Some(handle) = &entry.handle {
            entry.restore_settings(&self.session, handle).await;
        }
        Ok(())
    }

    pub(super) async fn finish_move_recovery(
        &mut self,
        i: usize,
        installed: bool,
        result: &Result<(), MoveError>,
    ) {
        let entry = &mut self.entries[i];
        if installed {
            if !entry.paused
                && matches!(result, Ok(()) | Err(MoveError::NotRecorded))
                && let Some(handle) = &entry.handle
            {
                let _ = handle.resume().await;
            }
        } else {
            entry.stop().await;
            entry.error = Some(
                result
                    .as_ref()
                    .err()
                    .map_or_else(|| UNSETTLED_MOVE.into(), ToString::to_string),
            );
        }
    }
}

pub(super) async fn prepare(
    mut handle: TorrentHandle,
    destination: &Path,
    allowed_root: Option<PathBuf>,
    before_metadata: bool,
    recovery: RelocateRecovery,
    recovering: bool,
    pinned: Option<(nt_session::SaveVolume, bool)>,
) -> Result<PendingStorageMove, MoveError> {
    if recovering && handle.metainfo().is_none() {
        // A restored magnet binds cached metadata asynchronously.
        tokio::time::timeout(Duration::from_secs(30), async {
            while handle.metainfo().is_none() {
                if handle.stats().state == nt_session::TorrentState::Error
                    || !handle.changed().await
                {
                    return Err(MoveError::BadState(
                        "the recorded metadata could not be restored",
                    ));
                }
            }
            Ok(())
        })
        .await
        .map_err(|_| MoveError::BadState("waiting for the recorded metadata"))??;
    }
    if let Some(binding) = pinned {
        return handle
            .prepare_storage_move_to_volume(destination, allowed_root, binding, recovery)
            .await;
    }
    handle
        .prepare_storage_move_with_recovery(
            destination,
            allowed_root,
            before_metadata,
            Some(recovery),
        )
        .await
}
