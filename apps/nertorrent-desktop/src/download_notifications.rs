//! Completion tracking for the desktop alert consumer.

use std::collections::{BTreeSet, HashSet, VecDeque};
use std::sync::Mutex;

use nt_api::TorrentId;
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

const MAX_SUSPICIOUS_TRACKED: usize = 16_384;

#[derive(Default)]
pub(crate) struct SuspiciousNotifications {
    in_flight: usize,
    confirmed: HashSet<(u64, TorrentId)>,
    order: VecDeque<(u64, TorrentId)>,
    pending: BTreeSet<TorrentId>,
    generation: u64,
}

/// Holds off delivery while a sheet command is still waiting for its engine receipt.
pub(crate) struct SheetConfirmation<'a> {
    notifications: &'a Mutex<SuspiciousNotifications>,
    generation: u64,
}

impl<'a> SheetConfirmation<'a> {
    pub(crate) fn new(notifications: &'a Mutex<SuspiciousNotifications>, generation: u64) -> Self {
        crate::lock(notifications).in_flight += 1;
        Self {
            notifications,
            generation,
        }
    }

    pub(crate) fn confirm(self, id: TorrentId) {
        crate::lock(self.notifications).record_confirmation(self.generation, id);
    }
}

impl Drop for SheetConfirmation<'_> {
    fn drop(&mut self) {
        crate::lock(self.notifications).in_flight -= 1;
    }
}

impl SuspiciousNotifications {
    fn record_confirmation(&mut self, generation: u64, id: TorrentId) {
        let key = (generation, id);
        if self.confirmed.insert(key) {
            self.order.push_back(key);
            if self.order.len() > MAX_SUSPICIOUS_TRACKED
                && let Some(oldest) = self.order.pop_front()
            {
                self.confirmed.remove(&oldest);
            }
        }
    }

    pub(crate) fn collect<'a>(
        &mut self,
        generation: u64,
        snapshot: &'a Snapshot,
        alerts: &[Alert],
        enabled: bool,
    ) -> Vec<(TorrentId, &'a str)> {
        if self.generation != generation {
            self.generation = generation;
            self.pending.clear();
        }
        if !enabled {
            self.pending.clear();
            return Vec::new();
        }
        for alert in alerts {
            if let Alert::SuspiciousContent { id, .. } = alert
                && self.pending.len() < MAX_SUSPICIOUS_TRACKED
            {
                self.pending.insert(*id);
            }
        }
        let mut notices = Vec::new();
        self.pending.retain(|id| {
            let Some(torrent) = snapshot.torrents.get(id) else {
                return false;
            };
            if self.confirmed.contains(&(generation, *id)) {
                return false;
            }
            if self.in_flight != 0 || torrent.row.awaiting_file_selection {
                return true;
            }
            notices.push((*id, torrent.row.name.as_str()));
            false
        });
        notices
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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

#[cfg(test)]
mod suspicious_tests {
    use super::*;
    use nt_api::snapshot::{ContentRisk, TorrentRow, TorrentSnapshot};

    fn snapshot(ids: &[(TorrentId, bool)]) -> Snapshot {
        Snapshot {
            torrents: ids
                .iter()
                .map(|&(id, held)| {
                    let mut row = TorrentRow::new(
                        id,
                        format!("Torrent {}", id.0),
                        Default::default(),
                        TorrentState::Paused,
                    );
                    row.awaiting_file_selection = held;
                    (id, TorrentSnapshot::new(row))
                })
                .collect(),
            ..Snapshot::default()
        }
    }

    fn alert(id: TorrentId) -> Alert {
        Alert::SuspiciousContent {
            id,
            risk: ContentRisk::Danger,
        }
    }

    #[test]
    fn waits_for_sheet_receipts_then_only_notifies_a_dialogless_add() {
        let confirmed = TorrentId(1);
        let dialogless = TorrentId(2);
        let state = Mutex::new(SuspiciousNotifications::default());
        let reply = SheetConfirmation::new(&state, 0);
        let snapshot = snapshot(&[(confirmed, false), (dialogless, false)]);
        let alerts = [alert(confirmed), alert(dialogless)];
        assert!(
            crate::lock(&state)
                .collect(0, &snapshot, &alerts, true)
                .is_empty()
        );
        reply.confirm(confirmed);
        assert_eq!(
            crate::lock(&state).collect(0, &snapshot, &[], true),
            [(dialogless, "Torrent 2")]
        );
        assert!(
            crate::lock(&state)
                .collect(0, &snapshot, &[], true)
                .is_empty()
        );
    }

    #[test]
    fn held_magnets_wait_for_confirmation_and_cancelled_ones_do_not_notify() {
        let confirmed = TorrentId(1);
        let cancelled = TorrentId(2);
        let state = Mutex::new(SuspiciousNotifications::default());
        let held = snapshot(&[(confirmed, true), (cancelled, true)]);
        let alerts = [alert(confirmed), alert(cancelled)];
        assert!(
            crate::lock(&state)
                .collect(0, &held, &alerts, true)
                .is_empty()
        );
        SheetConfirmation::new(&state, 0).confirm(confirmed);
        let after = snapshot(&[(confirmed, false)]);
        assert!(crate::lock(&state).collect(0, &after, &[], true).is_empty());
    }

    #[test]
    fn disabling_warnings_discards_pending_alerts_and_engine_generations_are_distinct() {
        let id = TorrentId(1);
        let mut notifications = SuspiciousNotifications::default();
        notifications.record_confirmation(0, id);
        let held = snapshot(&[(id, true)]);
        let resolved = snapshot(&[(id, false)]);
        assert!(
            notifications
                .collect(1, &held, &[alert(id)], false)
                .is_empty()
        );
        assert!(notifications.collect(1, &resolved, &[], true).is_empty());
        assert_eq!(
            notifications.collect(1, &resolved, &[alert(id)], true),
            [(id, "Torrent 1")]
        );
    }

    #[test]
    fn failed_confirmation_releases_pending_alerts_and_tracking_is_bounded() {
        let state = Mutex::new(SuspiciousNotifications::default());
        drop(SheetConfirmation::new(&state, 0));
        let id = TorrentId(1);
        let snapshot = snapshot(&[(id, false)]);
        let mut notifications = crate::lock(&state);
        assert_eq!(
            notifications.collect(0, &snapshot, &[alert(id)], true),
            [(id, "Torrent 1")]
        );
        for index in 0..=MAX_SUSPICIOUS_TRACKED {
            notifications.record_confirmation(0, TorrentId(index as u64));
        }
        assert_eq!(notifications.confirmed.len(), MAX_SUSPICIOUS_TRACKED);
        assert!(!notifications.confirmed.contains(&(0, TorrentId(0))));
    }
}
