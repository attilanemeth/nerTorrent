use std::sync::Arc;

use nt_api::command::{CommandErrorCode, FilePriority};
use nt_api::read::{ReadError, ReadMode};
use nt_api::{FileIndex, TorrentId};
use nt_session::{TorrentHandle, TorrentState};
use tokio::sync::{Semaphore, watch};

use super::{Actor, Entry};
use crate::MAX_READERS_PER_TORRENT;
use crate::readers::{OpenReader, ReaderLifetime, ResumeReader, next_order};

pub(super) struct EntryReaders {
    limit: Arc<Semaphore>,
    removed: watch::Sender<bool>,
    pub(super) last_pause: u64,
}

impl Default for EntryReaders {
    fn default() -> Self {
        Self {
            limit: Arc::new(Semaphore::new(MAX_READERS_PER_TORRENT)),
            removed: watch::channel(false).0,
            last_pause: 0,
        }
    }
}

impl EntryReaders {
    pub(super) fn remove(self) {
        self.removed.send_replace(true);
    }
}

impl Entry {
    fn reader_storage(&self) -> Result<bool, ReadError> {
        if self.moving || self.require_settled_storage().is_err() {
            return Err(ReadError::Busy);
        }
        if self.awaiting_file_selection() {
            return Err(ReadError::Busy);
        }
        if let Some(handle) = &self.handle {
            let stats = handle.stats();
            if stats.moving {
                return Err(ReadError::Busy);
            }
            if stats.state == TorrentState::Error || stats.error.is_some() {
                return Err(ReadError::StorageUnavailable);
            }
            return Ok(self.paused || stats.state == TorrentState::Paused);
        } else if self.error.is_some() || self.last.as_ref().is_some_and(|s| s.error.is_some()) {
            return Err(ReadError::StorageUnavailable);
        }
        Ok(self.paused)
    }

    fn offline_file_skipped(&self, file: FileIndex, index: usize) -> bool {
        if let Some(priority) = self
            .offline_files
            .as_ref()
            .and_then(|files| files.selection.file_priorities.get(index))
        {
            return *priority == nt_session::FilePriority::Skip;
        }
        self.file_priorities
            .iter()
            .rev()
            .find(|(i, _)| *i == file)
            .is_some_and(|(_, priority)| *priority == FilePriority::Skip)
    }
}

impl Actor {
    pub(super) fn admit_reader(
        &mut self,
        id: TorrentId,
        file: FileIndex,
        mode: ReadMode,
    ) -> Result<OpenReader, ReadError> {
        let i = self.find(id).ok_or(ReadError::NotFound)?;
        if self.rechecks.contains(id) && matches!(mode, ReadMode::Playback { .. }) {
            return Err(ReadError::Busy);
        }
        let entry = &self.entries[i];
        if entry.pending_remove.is_some() {
            return Err(ReadError::NotFound);
        }
        let paused = entry.reader_storage()?;
        let torrent = self.running_handle(i).ok().cloned();
        let meta = entry.meta.clone().or_else(|| torrent.as_ref()?.metainfo());
        let meta = meta.ok_or(ReadError::NoMetadata)?;
        let index = usize::try_from(file.0).map_err(|_| ReadError::InvalidFile)?;
        let item = meta.files.get(index).ok_or(ReadError::InvalidFile)?;
        if item.pad || item.is_symlink() {
            return Err(ReadError::InvalidFile);
        }
        let playback = match mode {
            ReadMode::Passive => None,
            ReadMode::Playback { bytes_per_sec } => {
                Some((bytes_per_sec, next_order(&self.reader_bounds.order)))
            }
        };
        if torrent.is_none() {
            if playback.is_none() || !entry.paused {
                return Err(ReadError::Stopped);
            }
            if entry.offline_file_skipped(file, index) {
                return Err(ReadError::Skipped);
            }
        }
        let global = Arc::clone(&self.reader_bounds.readers)
            .try_acquire_owned()
            .map_err(|_| ReadError::Busy)?;
        let entry = &mut self.entries[i];
        let readers = entry.readers.get_or_insert_with(EntryReaders::default);
        let local = Arc::clone(&readers.limit)
            .try_acquire_owned()
            .map_err(|_| ReadError::Busy)?;
        Ok(OpenReader {
            torrent,
            file: index,
            paused,
            lease: [global, local],
            payload: Arc::clone(&self.reader_bounds.payload),
            order: Arc::clone(&self.reader_bounds.order),
            playback,
            lifetime: ReaderLifetime {
                shutdown: self.reader_bounds.shutdown.subscribe(),
                removed: readers.removed.subscribe(),
            },
        })
    }

    pub(super) async fn resume_reader(
        &mut self,
        request: ResumeReader,
    ) -> Result<TorrentHandle, ReadError> {
        let i = self.find(request.id).ok_or(ReadError::Stopped)?;
        if self.rechecks.contains(request.id) {
            return Err(ReadError::Busy);
        }
        let entry = &self.entries[i];
        let readers = entry.readers.as_ref().ok_or(ReadError::Stopped)?;
        if !request.entry.same_channel(&readers.removed.subscribe()) {
            return Err(ReadError::Stopped);
        }
        if let Some(actor) = &request.actor
            && entry
                .handle
                .as_ref()
                .is_none_or(|handle| !handle.same_actor(actor))
        {
            return Err(ReadError::Stopped);
        }
        if entry.pending_remove.is_some() {
            return if request.opening {
                Err(ReadError::NotFound)
            } else {
                // A seek during removal preparation can still read if removal rolls back.
                request.actor.ok_or(ReadError::Stopped)
            };
        }
        let paused = match entry.reader_storage() {
            Err(ReadError::Busy) if !request.opening => {
                return request.actor.ok_or(ReadError::Stopped);
            }
            result => result?,
        };
        let newer_pause = readers.last_pause > request.order;
        if paused && !newer_pause {
            // Account for a seeding-goal pause that has not reached the periodic engine tick.
            if let Some(observer) = &mut self.entries[i].observer
                && let Some(stats) = observer.poll_stats()
            {
                self.sampling.stats_cloned += 1;
                self.list_dirty |= self.entries[i].apply_stats(stats, &mut self.alerts);
            }
            if self.entries[i].paused {
                let result = self.resume_with_completion(i).await;
                self.publish_command_effects();
                result.map_err(|error| match error.code {
                    CommandErrorCode::Busy => ReadError::Busy,
                    CommandErrorCode::Io => ReadError::StorageUnavailable,
                    _ => ReadError::Stopped,
                })?;
            }
        }
        self.running_handle(i).cloned().map_err(|_| {
            if newer_pause {
                ReadError::Paused
            } else {
                ReadError::Stopped
            }
        })
    }
}
