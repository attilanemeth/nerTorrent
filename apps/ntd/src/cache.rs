//! Torrent data that is deliberately absent from the engine's pollable rows.

use std::collections::HashMap;

use nt_api::TorrentId;
use nt_api::command::CommandError;
use nt_api::snapshot::Snapshot;

#[derive(Debug, Default)]
pub(crate) struct Cache {
    entries: HashMap<TorrentId, Entry>,
    // Set only after refreshing a snapshot with no unresolved entries.
    warmed_version: Option<u64>,
    pub(crate) refresh_count: u64,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Entry {
    pub download: Option<u64>,
    pub upload: Option<u64>,
    // None while a magnet awaits metadata.
    files: Option<usize>,
}

impl Entry {
    pub fn file_count(&self) -> usize {
        self.files.unwrap_or_default()
    }
}

/// Keep the configured speed even when its cap is disabled. The engine stores
/// effective caps only, so a disabled speed is retained for this daemon run.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RateLimit {
    pub bytes_per_second: u64,
    pub enabled: bool,
}

impl RateLimit {
    pub fn from_engine(effective: Option<u64>, remembered: Option<u64>) -> Self {
        Self {
            bytes_per_second: effective.or(remembered).unwrap_or(100_000),
            enabled: effective.is_some(),
        }
    }

    pub fn effective(self) -> Option<u64> {
        self.enabled.then_some(self.bytes_per_second)
    }
}

impl Cache {
    pub fn get(&self, id: TorrentId) -> Option<&Entry> {
        self.entries.get(&id)
    }

    pub fn get_mut(&mut self, id: TorrentId) -> Option<&mut Entry> {
        self.entries.get_mut(&id)
    }

    pub fn remove(&mut self, id: TorrentId) {
        if self.entries.remove(&id).is_some() {
            self.warmed_version = None;
        }
    }

    pub fn is_warm_for(&self, version: u64) -> bool {
        self.warmed_version == Some(version)
    }

    /// Drop stale entries and report whether an unpublished torrent lacks a file count.
    pub fn retain(&mut self, snapshot: &Snapshot, is_pending: impl Fn(TorrentId) -> bool) -> bool {
        let mut unresolved = false;
        self.entries.retain(|&id, entry| {
            if snapshot.torrents.contains_key(&id) {
                return true;
            }
            let pending = is_pending(id);
            unresolved |= pending && entry.files.is_none();
            pending
        });
        unresolved
    }

    /// Fill missing entries and refresh just the file count after magnet metadata arrives.
    pub async fn refresh<F: Future<Output = Result<Option<usize>, CommandError>>>(
        &mut self,
        snapshot: &Snapshot,
        mut unresolved: bool,
        mut file_count: impl FnMut(TorrentId) -> F,
    ) {
        self.refresh_count += 1;
        tracing::trace!(refresh_count = self.refresh_count, "RPC cache refreshes");
        for (&id, torrent) in &snapshot.torrents {
            if let Some(entry) = self.entries.get_mut(&id) {
                if entry.files.is_none()
                    && torrent.row.pieces_total != 0
                    && let Ok(count) = file_count(id).await
                {
                    entry.files = count;
                }
                unresolved |= entry.files.is_none();
            } else if let Ok(count) = file_count(id).await {
                unresolved |= count.is_none();
                self.insert(id, count);
            } else {
                unresolved = true;
            }
        }
        self.warmed_version = (!unresolved).then_some(snapshot.version);
    }

    pub fn insert(&mut self, id: TorrentId, files: Option<usize>) {
        if files.is_none() {
            self.warmed_version = None;
        }
        self.entries.insert(
            id,
            Entry {
                download: None,
                upload: None,
                files,
            },
        );
    }
}
