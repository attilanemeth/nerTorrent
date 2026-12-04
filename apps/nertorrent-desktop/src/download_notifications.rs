//! Completion tracking for the desktop alert consumer.

use std::collections::HashSet;

use nt_api::alert::Alert;
use nt_api::snapshot::{Snapshot, TorrentState};

// Retain hashes for the app run, even if a torrent is removed or the engine restarts.
// At the limit, suppress further notifications so old hashes can never notify again.
const MAX_COMPLETED_HASHES: usize = 16_384;

#[derive(Debug, Default)]
pub(crate) struct DownloadNotifications {
    completed: HashSet<String>,
}

impl DownloadNotifications {
    pub(crate) fn from_startup(snapshot: &Snapshot) -> Self {
        let mut notifications = Self::default();
        for torrent in snapshot.torrents.values() {
            let row = &torrent.row;
            // Restored paused or checking rows can still carry their saved completion time.
            if row.downloaded == 0
                && (row.completed_at.is_some() || row.state == TorrentState::Seeding)
            {
                notifications.record_completion(&row.info_hash);
            }
        }
        notifications
    }

    fn record_completion(&mut self, hash: &str) -> bool {
        !hash.is_empty()
            && self.completed.len() < MAX_COMPLETED_HASHES
            && self.completed.insert(hash.to_owned())
    }

    pub(crate) fn finished<'a>(
        &mut self,
        snapshot: &'a Snapshot,
        alerts: &[Alert],
        enabled: bool,
    ) -> impl Iterator<Item = &'a str> {
        alerts.iter().filter_map(move |alert| {
            let Alert::TorrentFinished { id } = alert else {
                return None;
            };
            let row = &snapshot.torrents.get(id)?.row;
            // A successful initial check also emits TorrentFinished. A run-scoped payload
            // count distinguishes downloads even when sampling coalesces Downloading and
            // Seeding, or the queue masks the visible transfer state.
            (self.record_completion(&row.info_hash) && enabled && row.downloaded > 0)
                .then_some(row.name.as_str())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nt_api::TorrentId;
    use nt_api::snapshot::{TorrentRow, TorrentSnapshot};

    fn snapshot(id: TorrentId, state: TorrentState, downloaded: u64) -> Snapshot {
        let mut row = TorrentRow::new(id, "Debian".into(), Default::default(), state);
        row.info_hash = "ab".repeat(20);
        row.downloaded = downloaded;
        Snapshot {
            torrents: [(id, TorrentSnapshot::new(row))].into(),
            ..Snapshot::default()
        }
    }

    #[test]
    fn only_a_new_download_completion_notifies() {
        let id = TorrentId(1);
        let downloading = snapshot(id, TorrentState::Downloading, 0);
        let finished = snapshot(id, TorrentState::Seeding, 1024);
        let alert = [Alert::TorrentFinished { id }];
        let mut notifications = DownloadNotifications::from_startup(&downloading);
        assert_eq!(
            notifications.finished(&finished, &alert, true).next(),
            Some("Debian")
        );
        assert_eq!(notifications.finished(&finished, &alert, true).next(), None);

        // A re-add can change the ID, but the hash stays the same.
        let id = TorrentId(2);
        let readded = snapshot(id, TorrentState::Seeding, 1024);
        let alert = [Alert::TorrentFinished { id }];
        assert_eq!(notifications.finished(&readded, &alert, true).next(), None);
    }

    #[test]
    fn restored_and_existing_data_do_not_notify() {
        let id = TorrentId(1);
        let mut restored = snapshot(id, TorrentState::Checking, 0);
        restored.torrents.get_mut(&id).unwrap().row.completed_at = Some(1);
        let mut notifications = DownloadNotifications::from_startup(&restored);
        let finished = snapshot(id, TorrentState::Seeding, 1024);
        let alert = [Alert::TorrentFinished { id }];
        assert_eq!(notifications.finished(&finished, &alert, true).next(), None);

        let mut notifications = DownloadNotifications::default();
        let verified_on_disk = snapshot(id, TorrentState::Seeding, 0);
        assert_eq!(
            notifications
                .finished(&verified_on_disk, &alert, true)
                .next(),
            None
        );
    }

    #[test]
    fn turning_notifications_on_does_not_replay_a_finished_download() {
        let id = TorrentId(1);
        let mut notifications = DownloadNotifications::default();
        let finished = snapshot(id, TorrentState::Seeding, 1024);
        let alert = [Alert::TorrentFinished { id }];
        assert_eq!(
            notifications.finished(&finished, &alert, false).next(),
            None
        );
        assert_eq!(notifications.finished(&finished, &alert, true).next(), None);
    }

    #[test]
    fn reaching_the_hash_limit_does_not_evict_old_completions() {
        let mut notifications = DownloadNotifications::default();
        for hash in 0..MAX_COMPLETED_HASHES {
            assert!(notifications.record_completion(&format!("{hash:040x}")));
        }
        assert!(!notifications.record_completion(&format!("{MAX_COMPLETED_HASHES:040x}")));
        assert!(notifications.completed.contains(&format!("{:040x}", 0)));
        assert_eq!(notifications.completed.len(), MAX_COMPLETED_HASHES);
    }
}
