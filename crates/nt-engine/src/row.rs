//! Mapping from engine stats to `nt-api` rows.

use std::path::Path;

use nt_api::TorrentId;
use nt_api::snapshot::{Progress, TorrentRow, TorrentState, VerificationState};
use nt_session::{
    TorrentState as EngineState, TorrentStats, VerificationState as SessionVerification,
};

use crate::store::{StoredSelection, StoredTotals};

/// The numbers a row needs, from live stats or (for a stopped torrent) remembered values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Sample<'a> {
    pub state: TorrentState,
    pub verification: VerificationState,
    pub pieces_have: u32,
    pub pieces_total: u32,
    pub verified_bytes: u64,
    pub total_bytes: u64,
    pub wanted_bytes: u64,
    pub wanted_verified_bytes: u64,
    pub seeding_goal_reached: bool,
    pub downloaded: u64,
    pub uploaded: u64,
    pub download_rate: u64,
    pub upload_rate: u64,
    pub peers: u64,
    pub seeds: u64,
    pub peers_sending: u64,
    pub peers_receiving: u64,
    pub webseeds_sending: u64,
    pub pieces_checked: u32,
    pub pieces_check_total: u32,
    pub last_activity: Option<i64>,
    /// The session's queue holds the torrent back (no free slot).
    pub queued: bool,
    pub error: Option<&'a str>,
    pub moving: bool,
    pub sequential: bool,
    /// All-time counters and times (run-scoped `downloaded`/`uploaded` stay separate).
    pub totals: StoredTotals,
}

impl<'a> Sample<'a> {
    pub(crate) fn from_stats(s: &'a TorrentStats) -> Self {
        Self {
            state: match s.state {
                EngineState::FetchingMetadata => TorrentState::FetchingMetadata,
                EngineState::Checking => TorrentState::Checking,
                EngineState::Paused => TorrentState::Paused,
                EngineState::Downloading => TorrentState::Downloading,
                // A torrent that finished its selected files uploads what it has: the API
                // has no separate state for it (the file rows show what is skipped).
                EngineState::Seeding | EngineState::Finished => TorrentState::Seeding,
                EngineState::Error => TorrentState::Error,
            },
            verification: match s.verification {
                SessionVerification::Idle => VerificationState::Idle,
                SessionVerification::Queued => VerificationState::Queued,
                SessionVerification::Checking => VerificationState::Checking,
            },
            pieces_have: s.pieces_have,
            pieces_total: s.pieces_total,
            verified_bytes: s.verified_bytes,
            total_bytes: s.total_bytes,
            wanted_bytes: s.wanted_bytes,
            wanted_verified_bytes: s.wanted_verified_bytes,
            seeding_goal_reached: s.seeding_goal_reached,
            downloaded: s.downloaded,
            uploaded: s.uploaded,
            download_rate: s.download_rate,
            upload_rate: s.upload_rate,
            peers: s.peers as u64,
            seeds: s.seeds as u64,
            peers_sending: s.peers_sending_to_us as u64,
            peers_receiving: s.peers_getting_from_us as u64,
            webseeds_sending: s.webseeds_active as u64,
            pieces_checked: s.pieces_checked,
            pieces_check_total: s.pieces_check_total,
            last_activity: s.last_activity,
            queued: s.queued,
            error: s.error.as_deref(),
            moving: s.moving,
            sequential: s.sequential,
            totals: StoredTotals::from_settled_stats(s),
        }
    }

    /// A torrent that has not reported yet. `pieces_total` 0 means the metadata is unknown.
    pub(crate) fn idle(
        pieces_total: u32,
        total_bytes: u64,
        verified_bytes: u64,
        selection: Option<&StoredSelection>,
        totals: StoredTotals,
    ) -> Self {
        let verified_bytes = verified_bytes.min(total_bytes);
        let wanted_bytes = selection.map_or(total_bytes, |s| s.wanted_bytes.min(total_bytes));
        let wanted_verified_bytes = selection
            .map_or(verified_bytes, |s| s.wanted_verified_bytes)
            .min(wanted_bytes.min(verified_bytes));
        let pieces_have = if total_bytes == 0 {
            0
        } else {
            u32::try_from(
                u128::from(pieces_total) * u128::from(verified_bytes) / u128::from(total_bytes),
            )
            .unwrap_or(pieces_total)
        };
        Self {
            state: if pieces_total == 0 {
                TorrentState::FetchingMetadata
            } else {
                TorrentState::Checking
            },
            verification: VerificationState::Idle,
            pieces_have,
            pieces_total,
            verified_bytes,
            total_bytes,
            wanted_bytes,
            wanted_verified_bytes,
            seeding_goal_reached: false,
            downloaded: 0,
            uploaded: 0,
            download_rate: 0,
            upload_rate: 0,
            peers: 0,
            seeds: 0,
            peers_sending: 0,
            peers_receiving: 0,
            webseeds_sending: 0,
            pieces_checked: 0,
            pieces_check_total: 0,
            last_activity: None,
            queued: false,
            error: None,
            moving: false,
            sequential: false,
            totals,
        }
    }
}

fn progress(s: &Sample<'_>) -> Progress {
    let ppm = if s.state == TorrentState::FetchingMetadata {
        0
    } else if s.total_bytes == 0 {
        1_000_000
    } else {
        (u128::from(s.verified_bytes.min(s.total_bytes)) * 1_000_000 / u128::from(s.total_bytes))
            as u32
    };
    Progress::try_from(ppm).unwrap_or(Progress::ZERO)
}

/// Builds a list row. Errors take precedence over moves, pause and transfer queue holds.
pub(crate) fn torrent_row(
    id: TorrentId,
    name: String,
    save_path: &Path,
    paused: bool,
    local_error: Option<&str>,
    s: &Sample<'_>,
) -> TorrentRow {
    let state = if local_error.is_some() || s.state == TorrentState::Error {
        TorrentState::Error
    } else if s.moving {
        TorrentState::Moving
    } else if paused {
        TorrentState::Paused
    } else if s.queued
        && matches!(
            s.state,
            TorrentState::Checking | TorrentState::Downloading | TorrentState::Seeding
        )
    {
        TorrentState::Queued
    } else {
        s.state
    };
    let live = !paused && local_error.is_none() && state != TorrentState::Queued;
    let mut row = TorrentRow::new(id, name, save_path.to_path_buf(), state);
    row.verification = if state == TorrentState::Error {
        VerificationState::Idle
    } else {
        s.verification
    };
    row.progress = progress(s);
    row.download_rate = if live { s.download_rate } else { 0 };
    row.upload_rate = if live { s.upload_rate } else { 0 };
    row.downloaded = s.downloaded;
    row.uploaded = s.uploaded;
    row.peers = if live { s.peers } else { 0 };
    row.seeds = if live { s.seeds } else { 0 };
    row.peers_sending = if live { s.peers_sending } else { 0 };
    row.peers_receiving = if live { s.peers_receiving } else { 0 };
    row.webseeds_sending = if state == TorrentState::Downloading {
        s.webseeds_sending
    } else {
        0
    };
    row.pieces_checked = s.pieces_checked;
    row.pieces_check_total = s.pieces_check_total;
    row.pieces_have = s.pieces_have;
    row.pieces_total = s.pieces_total;
    row.verified_bytes = s.verified_bytes;
    row.total_bytes = s.total_bytes;
    row.wanted_bytes = s.wanted_bytes;
    row.wanted_verified_bytes = s.wanted_verified_bytes;
    row.seeding_goal_reached = state == TorrentState::Paused && s.seeding_goal_reached;
    row.eta_secs = (state == TorrentState::Downloading && s.download_rate > 0)
        .then(|| s.wanted_bytes.saturating_sub(s.wanted_verified_bytes) / s.download_rate);
    row.ratio_milli = (s.downloaded > 0).then(|| {
        u64::try_from(u128::from(s.uploaded) * 1000 / u128::from(s.downloaded)).unwrap_or(u64::MAX)
    });
    row.sequential = s.sequential;
    row.total_uploaded = s.totals.uploaded;
    row.total_downloaded = s.totals.downloaded;
    row.active_secs = s.totals.active_secs;
    row.seeding_secs = s.totals.seeding_secs;
    row.added_at = s.totals.added_at;
    row.completed_at = s.totals.completed_at;
    row.activity_date = s.last_activity;
    row.error = local_error.or(s.error).map(str::to_owned);
    row
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Sample<'static> {
        Sample {
            state: TorrentState::Downloading,
            verification: VerificationState::Idle,
            pieces_have: 5,
            pieces_total: 10,
            verified_bytes: 500,
            total_bytes: 1000,
            wanted_bytes: 1000,
            wanted_verified_bytes: 500,
            seeding_goal_reached: false,
            downloaded: 600,
            uploaded: 300,
            download_rate: 50,
            upload_rate: 10,
            peers: 4,
            seeds: 2,
            peers_sending: 3,
            peers_receiving: 1,
            webseeds_sending: 2,
            pieces_checked: 4,
            pieces_check_total: 10,
            last_activity: Some(1_700_000_500),
            queued: false,
            error: None,
            moving: false,
            sequential: false,
            totals: StoredTotals {
                uploaded: 9_000,
                downloaded: 4_000,
                active_secs: 3_725,
                seeding_secs: 119,
                added_at: Some(1_700_000_000),
                completed_at: None,
            },
        }
    }

    #[test]
    fn totals_and_times_map_with_second_precision() {
        let r = torrent_row(
            TorrentId(1),
            "n".into(),
            Path::new("/d"),
            false,
            None,
            &sample(),
        );
        assert_eq!((r.total_uploaded, r.total_downloaded), (9_000, 4_000));
        // Run-scoped counters are untouched.
        assert_eq!((r.uploaded, r.downloaded), (300, 600));
        assert_eq!((r.active_secs, r.seeding_secs), (3_725, 119));
        assert_eq!((r.added_at, r.completed_at), (Some(1_700_000_000), None));
    }

    #[test]
    fn idle_row_reports_remembered_totals() {
        let totals = sample().totals;
        let s = Sample::idle(10, 1000, 1000, None, totals);
        let r = torrent_row(TorrentId(1), "n".into(), Path::new("/d"), true, None, &s);
        assert_eq!(r.state, TorrentState::Paused);
        assert_eq!((r.uploaded, r.downloaded), (0, 0));
        assert_eq!((r.total_uploaded, r.total_downloaded), (9_000, 4_000));
        assert_eq!(r.seeding_secs, 119);
        assert_eq!(r.added_at, Some(1_700_000_000));
    }

    #[test]
    fn idle_row_reports_remembered_file_selection_and_goal_stop() {
        let selection = StoredSelection {
            pieces_total: 10,
            total_bytes: 1000,
            wanted_bytes: 500,
            wanted_verified_bytes: 500,
        };
        let s = Sample {
            seeding_goal_reached: true,
            ..Sample::idle(10, 1000, 600, Some(&selection), StoredTotals::default())
        };
        let r = torrent_row(TorrentId(1), "n".into(), Path::new("/d"), true, None, &s);
        assert_eq!(r.progress.as_ppm(), 600_000);
        assert_eq!((r.wanted_bytes, r.wanted_verified_bytes), (500, 500));
        assert!(r.seeding_goal_reached);
    }

    #[test]
    fn moving_row() {
        let s = Sample {
            moving: true,
            ..sample()
        };
        let r = torrent_row(TorrentId(1), "n".into(), Path::new("/d"), false, None, &s);
        assert_eq!(r.state, TorrentState::Moving);
        let r = torrent_row(TorrentId(1), "n".into(), Path::new("/d"), true, None, &s);
        assert_eq!(r.state, TorrentState::Moving);
        let r = torrent_row(
            TorrentId(1),
            "n".into(),
            Path::new("/d"),
            false,
            Some("x"),
            &s,
        );
        assert_eq!(r.state, TorrentState::Error);
    }

    #[test]
    fn live_row() {
        let r = torrent_row(
            TorrentId(1),
            "n".into(),
            Path::new("/d"),
            false,
            None,
            &sample(),
        );
        assert_eq!(r.state, TorrentState::Downloading);
        assert_eq!(r.progress.as_ppm(), 500_000);
        assert_eq!(r.eta_secs, Some(10));
        assert_eq!(r.ratio_milli, Some(500));
        assert_eq!(r.peers, 4);
        assert_eq!(r.seeds, 2);
        assert_eq!((r.peers_sending, r.peers_receiving), (3, 1));
        assert_eq!(r.webseeds_sending, 2);
        assert_eq!((r.pieces_checked, r.pieces_check_total), (4, 10));
        assert_eq!(r.activity_date, Some(1_700_000_500));
    }

    #[test]
    fn paused_row_keeps_progress_and_zeroes_rates() {
        let r = torrent_row(
            TorrentId(1),
            "n".into(),
            Path::new("/d"),
            true,
            None,
            &sample(),
        );
        assert_eq!(r.state, TorrentState::Paused);
        assert_eq!(r.progress.as_ppm(), 500_000);
        assert_eq!((r.download_rate, r.upload_rate, r.peers), (0, 0, 0));
        assert_eq!(r.seeds, 0);
        assert_eq!((r.peers_sending, r.peers_receiving), (0, 0));
        assert_eq!(r.webseeds_sending, 0);
        assert_eq!((r.pieces_checked, r.pieces_check_total), (4, 10));
        assert_eq!(r.activity_date, Some(1_700_000_500));
        assert_eq!(r.eta_secs, None);
    }

    #[test]
    fn verification_is_independent_of_pause_and_transfer_queue_state() {
        for phase in [VerificationState::Queued, VerificationState::Checking] {
            let sample = Sample {
                state: TorrentState::Checking,
                verification: phase,
                pieces_have: 0,
                verified_bytes: 0,
                queued: true,
                ..sample()
            };
            let paused = torrent_row(
                TorrentId(1),
                "n".into(),
                Path::new("/d"),
                true,
                None,
                &sample,
            );
            assert_eq!(paused.state, TorrentState::Paused);
            assert_eq!(paused.verification, phase);
            assert_eq!((paused.download_rate, paused.upload_rate), (0, 0));
            let queued = torrent_row(
                TorrentId(1),
                "n".into(),
                Path::new("/d"),
                false,
                None,
                &sample,
            );
            assert_eq!(queued.state, TorrentState::Queued);
            assert_eq!(queued.verification, phase);
            let failed = torrent_row(
                TorrentId(1),
                "n".into(),
                Path::new("/d"),
                true,
                Some("failed"),
                &sample,
            );
            assert_eq!(failed.state, TorrentState::Error);
            assert_eq!(failed.verification, VerificationState::Idle);
        }
        let idle = Sample::idle(10, 1000, 0, None, StoredTotals::default());
        assert_eq!(idle.verification, VerificationState::Idle);
    }

    #[test]
    fn session_failure_overrides_pause_and_clears_verification() {
        let failed = Sample {
            state: TorrentState::Error,
            error: Some("cannot read payload"),
            verification: VerificationState::Checking,
            ..sample()
        };
        let row = torrent_row(
            TorrentId(1),
            "n".into(),
            Path::new("/d"),
            true,
            None,
            &failed,
        );
        assert_eq!(row.state, TorrentState::Error);
        assert_eq!(row.error.as_deref(), Some("cannot read payload"));
        assert_eq!(row.verification, VerificationState::Idle);
        assert_eq!((row.download_rate, row.upload_rate), (0, 0));
    }

    #[test]
    fn queued_row_is_idle_and_shows_queued() {
        let queued = Sample {
            queued: true,
            peers: 0,
            ..sample()
        };
        let r = torrent_row(
            TorrentId(1),
            "n".into(),
            Path::new("/d"),
            false,
            None,
            &queued,
        );
        assert_eq!(r.state, TorrentState::Queued);
        assert_eq!(r.webseeds_sending, 0);
        assert_eq!((r.download_rate, r.upload_rate, r.peers), (0, 0, 0));
        // The user's pause wins over the queue.
        let r = torrent_row(
            TorrentId(1),
            "n".into(),
            Path::new("/d"),
            true,
            None,
            &queued,
        );
        assert_eq!(r.state, TorrentState::Paused);
    }

    #[test]
    fn local_error_and_metadata() {
        let r = torrent_row(
            TorrentId(1),
            "n".into(),
            Path::new("/d"),
            false,
            Some("boom"),
            &sample(),
        );
        assert_eq!(
            (r.state, r.error.as_deref()),
            (TorrentState::Error, Some("boom"))
        );
        let m = Sample::idle(0, 0, 0, None, StoredTotals::default());
        let r = torrent_row(TorrentId(2), "n".into(), Path::new("/d"), false, None, &m);
        assert_eq!(r.state, TorrentState::FetchingMetadata);
        assert_eq!(r.progress, Progress::ZERO);
        let done = Sample {
            state: TorrentState::Seeding,
            verified_bytes: 1000,
            ..sample()
        };
        let r = torrent_row(
            TorrentId(3),
            "n".into(),
            Path::new("/d"),
            false,
            None,
            &done,
        );
        assert_eq!(r.progress, Progress::COMPLETE);
        assert_eq!(
            r.webseeds_sending, 0,
            "a completed torrent cannot retain stale web-seed activity"
        );
    }

    #[test]
    fn idle_clamps_verified() {
        let s = Sample::idle(10, 1000, 5000, None, StoredTotals::default());
        assert_eq!((s.verified_bytes, s.pieces_have), (1000, 10));
    }
}
