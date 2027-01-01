//! Transmission's torrent-get projection over a row and the daemon cache.

pub(super) mod detail;

use nt_api::command::Limits;
use nt_api::snapshot::{
    SeedingGoalsSource, SeedingGoalsView, TorrentRow, TorrentState, VerificationState,
};
use nt_engine::files::FileTableRow;
use serde_json::{Map, Value, json};

use super::arguments::{invalid, opt_str};
use super::files::{priority_number, wanted};

use crate::cache::{Entry, RateLimit};

#[derive(Debug)]
pub(super) struct Values {
    pub goals: SeedingGoalsView,
    pub file_count: usize,
    pub desired_available: u64,
    pub transfer_seconds: Option<(u64, u64)>,
    pub peer_limit: Option<usize>,
    pub files: Vec<FileTableRow>,
    pub tracker_list: String,
    pub trackers: Vec<Value>,
    pub summary: Option<nt_engine::TorrentDetail>,
    pub magnet_link: String,
    pub start_date: i64,
    pub peers: Vec<Value>,
    pub peers_from: Option<Value>,
    pub tracker_stats: Vec<Value>,
    pub pieces: String,
    download_limit: RateLimit,
    upload_limit: RateLimit,
}

impl Values {
    pub fn new(entry: Option<&Entry>, goals: SeedingGoalsView, limits: Limits) -> Self {
        Self {
            goals,
            file_count: entry.map_or(0, Entry::file_count),
            desired_available: 0,
            transfer_seconds: None,
            peer_limit: None,
            files: Vec::new(),
            tracker_list: String::new(),
            trackers: Vec::new(),
            summary: None,
            magnet_link: String::new(),
            start_date: 0,
            peers: Vec::new(),
            peers_from: None,
            tracker_stats: Vec::new(),
            pieces: String::new(),
            download_limit: RateLimit::from_engine(limits.download, entry.and_then(|e| e.download)),
            upload_limit: RateLimit::from_engine(limits.upload, entry.and_then(|e| e.upload)),
        }
    }
}

pub(super) fn status(row: &TorrentRow) -> u8 {
    match row.state {
        TorrentState::Error => 0,
        TorrentState::Moving => 1,
        _ if row.verification == VerificationState::Queued => 1,
        _ if row.verification == VerificationState::Checking => 2,
        // A magnet awaiting metadata also has zero bytes left until its selection is known.
        state
            if row.complete_path.is_some()
                && (state == TorrentState::Seeding
                    || ((row.pieces_total > 0 || row.completed_at.is_some())
                        && left_until_done(row) == 0)) =>
        {
            4
        }
        TorrentState::Paused => 0,
        TorrentState::Checking => 2,
        TorrentState::Queued if left_until_done(row) == 0 => 5,
        TorrentState::Queued => 3,
        TorrentState::FetchingMetadata | TorrentState::Downloading => 4,
        TorrentState::Seeding => 6,
    }
}

fn verifying(row: &TorrentRow) -> bool {
    !matches!(row.state, TorrentState::Error | TorrentState::Moving)
        && (row.verification != VerificationState::Idle || row.state == TorrentState::Checking)
}

pub(super) fn left_until_done(row: &TorrentRow) -> u64 {
    row.wanted_bytes.saturating_sub(row.wanted_verified_bytes)
}

fn size_when_done(row: &TorrentRow) -> u64 {
    // Transmission includes data we already have even when it is now skipped.
    row.verified_bytes.saturating_add(left_until_done(row))
}

fn fraction(have: u64, size: u64) -> f64 {
    if size == 0 {
        0.0
    } else {
        have.min(size) as f64 / size as f64
    }
}

fn goal_mode(inherited: bool, threshold_present: bool) -> u8 {
    match (inherited, threshold_present) {
        (true, _) => 0,
        (false, true) => 1,
        (false, false) => 2,
    }
}

pub(super) fn ratio_mode(goals: SeedingGoalsView) -> u8 {
    goal_mode(
        matches!(
            goals.source,
            SeedingGoalsSource::Inherited | SeedingGoalsSource::RatioInherited
        ),
        goals.ratio_milli.is_some(),
    )
}

pub(super) fn idle_mode(goals: SeedingGoalsView) -> u8 {
    goal_mode(
        matches!(
            goals.source,
            SeedingGoalsSource::Inherited | SeedingGoalsSource::TimeInherited
        ),
        goals.seed_time_secs.is_some(),
    )
}

type RenderDetail = fn(&TorrentRow, &mut Values) -> Value;

enum Field {
    Snapshot(fn(&TorrentRow) -> Value),
    Detail(RenderDetail),
}

impl Field {
    fn render(&self, row: &TorrentRow, values: &mut Values) -> Value {
        match self {
            Self::Snapshot(render) => render(row),
            Self::Detail(render) => render(row, values),
        }
    }
}

fn lookup(name: &str) -> Option<Field> {
    let render: fn(&TorrentRow) -> Value = match name {
        "id" => |row| json!(row.id.0),
        "hashString" => |row| json!(row.info_hash.to_ascii_lowercase()),
        "name" => |row| json!(row.name),
        "nt-seed-only" => |row| json!(row.seed_only),
        "downloadDir" => |row| {
            json!(
                row.complete_path
                    .as_ref()
                    .unwrap_or(&row.save_path)
                    .to_string_lossy()
            )
        },
        "totalSize" => |row| json!(row.total_bytes),
        "sizeWhenDone" => |row| json!(size_when_done(row)),
        "leftUntilDone" => |row| json!(left_until_done(row)),
        "haveValid" => |row| json!(row.verified_bytes),
        "pieceCount" => |row| json!(row.pieces_total),
        // The engine has no separate counters for these Transmission metrics.
        "haveUnchecked" | "corruptEver" | "editDate" | "manualAnnounceTime" => |_| json!(0),
        "etaIdle" => |_| json!(-1),
        "bandwidthPriority" => |_| json!(0),
        "group" | "source" | "torrentFile" => |_| json!(""),
        "isStalled" => |_| json!(false), // No stalled-queue exemption.
        "percentComplete" => |row| json!(fraction(row.verified_bytes, row.total_bytes)),
        "percentDone" => |row| json!(fraction(row.verified_bytes, size_when_done(row))),
        "status" => |row| json!(status(row)),
        "isFinished" => |row| {
            json!(
                row.complete_path.is_none()
                    && !verifying(row)
                    && row.seeding_goal_reached
                    && left_until_done(row) == 0
            )
        },
        "eta" => |row| {
            if verifying(row) {
                json!(-1)
            } else {
                row.eta_secs.map_or_else(|| json!(-1), |eta| json!(eta))
            }
        },
        "rateDownload" => |row| json!(row.download_rate),
        "rateUpload" => |row| json!(row.upload_rate),
        "honorsSessionLimits" => |_| json!(true),
        "uploadedEver" => |row| json!(row.total_uploaded),
        "downloadedEver" => |row| json!(row.total_downloaded),
        "uploadRatio" => |row| {
            // Transmission 4.0.6 uses the completed size even for pre-existing data.
            json!(match (size_when_done(row), row.total_uploaded) {
                (0, 0) => -1.0, // TR_RATIO_NA
                (0, _) => -2.0, // TR_RATIO_INF
                (size, uploaded) => uploaded as f64 / size as f64,
            })
        },
        "addedDate" => |row| json!(row.added_at.unwrap_or_default()),
        "doneDate" => |row| json!(row.completed_at.unwrap_or_default()),
        "error" => |row| {
            json!(if row.move_error.is_some() || row.error.is_some() {
                3
            } else {
                0
            })
        },
        "errorString" => |row| {
            json!(
                row.move_error
                    .as_deref()
                    .or(row.error.as_deref())
                    .unwrap_or_default()
            )
        },
        "labels" => |row| json!(row.labels),
        "queuePosition" => |row| json!(row.queue_position.map_or(-1, i64::from)),
        "peersConnected" => |row| json!(row.peers),
        "peersSendingToUs" => |row| json!(row.peers_sending),
        "peersGettingFromUs" => |row| json!(row.peers_receiving),
        "webseedsSendingToUs" => |row| json!(row.webseeds_sending),
        "activityDate" => |row| json!(row.activity_date.unwrap_or_default()),
        "recheckProgress" => |row| {
            json!(
                if verifying(row) && row.verification != VerificationState::Queued {
                    fraction(
                        u64::from(row.pieces_checked),
                        u64::from(row.pieces_check_total),
                    )
                } else {
                    0.0
                }
            )
        },
        _ => return lookup_detail(name).map(Field::Detail),
    };
    Some(Field::Snapshot(render))
}

fn lookup_detail(name: &str) -> Option<RenderDetail> {
    Some(match name {
        "metadataPercentComplete" => |_, v| {
            json!(
                if v.summary.as_ref().is_some_and(|d| d.piece_length.is_some()) {
                    1.0
                } else {
                    0.0
                }
            )
        },
        "magnetLink" => |_, v| Value::String(std::mem::take(&mut v.magnet_link)),
        "startDate" => |_, v| json!(v.start_date),
        "comment" => |_, v| {
            json!(
                v.summary
                    .as_ref()
                    .and_then(|d| d.comment.as_deref())
                    .unwrap_or_default()
            )
        },
        "creator" => |_, v| {
            json!(
                v.summary
                    .as_ref()
                    .and_then(|d| d.created_by.as_deref())
                    .unwrap_or_default()
            )
        },
        "dateCreated" => |_, v| {
            json!(
                v.summary
                    .as_ref()
                    .and_then(|d| d.creation_date)
                    .unwrap_or_default()
            )
        },
        "pieceSize" => |_, v| {
            json!(
                v.summary
                    .as_ref()
                    .and_then(|d| d.piece_length)
                    .unwrap_or_default()
            )
        },
        "isPrivate" => |_, v| json!(v.summary.as_ref().is_some_and(|d| d.private)),
        "webseeds" => |_, v| {
            json!(
                v.summary
                    .as_ref()
                    .map_or(&[][..], |d| d.web_seeds.as_slice())
            )
        },
        "peers" => |_, v| Value::Array(std::mem::take(&mut v.peers)),
        "peersFrom" => |_, v| {
            v.peers_from
                .take()
                .unwrap_or_else(|| detail::peers_from(&[]))
        },
        "trackerStats" => |_, v| Value::Array(std::mem::take(&mut v.tracker_stats)),
        "pieces" => |_, v| Value::String(std::mem::take(&mut v.pieces)),
        "desiredAvailable" => |row, v| json!(v.desired_available.min(left_until_done(row))),
        "downloadLimit" => |_, v| json!(v.download_limit.bytes_per_second / 1000),
        "downloadLimited" => |_, v| json!(v.download_limit.enabled),
        "uploadLimit" => |_, v| json!(v.upload_limit.bytes_per_second / 1000),
        "uploadLimited" => |_, v| json!(v.upload_limit.enabled),
        "peer-limit" | "maxConnectedPeers" => |_, v| json!(v.peer_limit),
        "secondsSeeding" => |row, v| {
            json!(
                v.transfer_seconds
                    .map_or(row.seeding_secs, |(_, seed)| seed)
            )
        },
        "secondsDownloading" => |row, v| {
            json!(v.transfer_seconds.map_or_else(
                || row.active_secs.saturating_sub(row.seeding_secs),
                |(download, _)| download,
            ))
        },
        "seedRatioLimit" => |_, v| json!(v.goals.ratio_milli.unwrap_or_default() as f64 / 1000.0),
        "seedRatioMode" => |_, v| json!(ratio_mode(v.goals)),
        "seedIdleLimit" => |_, v| json!(v.goals.seed_time_secs.unwrap_or_default() / 60),
        "seedIdleMode" => |_, v| json!(idle_mode(v.goals)),
        "fileCount" | "file-count" => |_, v| json!(v.file_count),
        "files" => |_, v| {
            Value::Array(
                v.files
                    .iter()
                    .map(|file| {
                        json!({
                            "name": file.path,
                            "length": file.size,
                            "bytesCompleted": file.completed_bytes,
                        })
                    })
                    .collect(),
            )
        },
        "fileStats" => |_, v| {
            Value::Array(
                v.files
                    .iter()
                    .map(|file| {
                        json!({
                            "bytesCompleted": file.completed_bytes,
                            "wanted": wanted(file.priority),
                            "priority": priority_number(file.priority),
                        })
                    })
                    .collect(),
            )
        },
        // Transmission 4.0.6 uses integers here in both row formats.
        "wanted" => |_, v| {
            v.files
                .iter()
                .map(|file| json!(u8::from(wanted(file.priority))))
                .collect()
        },
        "priorities" => |_, v| {
            v.files
                .iter()
                .map(|file| json!(priority_number(file.priority)))
                .collect()
        },
        "trackerList" => |_, v| Value::String(std::mem::take(&mut v.tracker_list)),
        "trackers" => |_, v| Value::Array(std::mem::take(&mut v.trackers)),
        _ => return None,
    })
}

pub(super) struct Projection {
    fields: Vec<(String, Field)>,
    table: bool,
}

impl Projection {
    pub fn parse(args: &Map<String, Value>) -> Result<Self, String> {
        let requested = args
            .get("fields")
            .and_then(Value::as_array)
            .ok_or("no fields specified")?;
        let mut fields = Vec::new();
        for name in requested {
            let name = name.as_str().ok_or_else(|| invalid("fields"))?;
            // Repeated names would multiply the reply (rows x requested names) for no benefit.
            if !fields.iter().any(|(seen, _)| seen == name)
                && let Some(field) = lookup(name)
            {
                fields.push((name.to_owned(), field));
            }
        }

        let table = match opt_str(args, "format")? {
            None | Some("objects") => false,
            Some("table") => true,
            Some(_) => return Err(invalid("format")),
        };
        Ok(Self { fields, table })
    }

    pub fn includes(&self, names: &[&str]) -> bool {
        self.fields
            .iter()
            .any(|(name, _)| names.contains(&name.as_str()))
    }

    pub fn is_snapshot_only(&self) -> bool {
        self.fields
            .iter()
            .all(|(_, field)| matches!(field, Field::Snapshot(_)))
    }

    pub fn render<'row>(&self, rows: impl Iterator<Item = (&'row TorrentRow, Values)>) -> Value {
        let mut torrents = Vec::with_capacity(rows.size_hint().0 + usize::from(self.table));
        if self.table {
            torrents.push(self.fields.iter().map(|(name, _)| json!(name)).collect());
        }
        // Parsed fields are unique. Each owned detail has one consumer, so move
        // prepared JSON into the response rather than deep-copying it at every poll.
        torrents.extend(rows.map(|(row, mut values)| {
            if self.table {
                self.fields
                    .iter()
                    .map(|(_, field)| field.render(row, &mut values))
                    .collect()
            } else {
                Value::Object(
                    self.fields
                        .iter()
                        .map(|(name, field)| (name.clone(), field.render(row, &mut values)))
                        .collect(),
                )
            }
        }));
        Value::Object(Map::from_iter([(
            "torrents".into(),
            Value::Array(torrents),
        )]))
    }
}

#[cfg(test)]
mod bench;

#[cfg(test)]
mod ownership_tests;

#[cfg(test)]
mod tests {
    use nt_api::TorrentId;
    use nt_api::snapshot::Progress;

    use super::*;

    #[test]
    fn every_torrent_state_has_the_transmission_status() {
        for (state, incomplete, complete) in [
            (TorrentState::Paused, 0, 0),
            (TorrentState::Error, 0, 0),
            (TorrentState::Moving, 1, 1),
            (TorrentState::Checking, 2, 2),
            (TorrentState::Queued, 3, 5),
            (TorrentState::FetchingMetadata, 4, 4),
            (TorrentState::Downloading, 4, 4),
            (TorrentState::Seeding, 6, 6),
        ] {
            let mut row = TorrentRow::new(TorrentId(7), "example".into(), "/data".into(), state);
            row.wanted_bytes = 16;
            let mut values = Values::new(None, SeedingGoalsView::default(), Limits::default());
            let finished = lookup("isFinished").expect("field");
            assert_eq!(status(&row), incomplete, "{state:?}");
            assert_eq!(finished.render(&row, &mut values), false);
            row.progress = Progress::COMPLETE;
            row.wanted_verified_bytes = 16;
            assert_eq!(status(&row), complete, "{state:?}");
            assert_eq!(finished.render(&row, &mut values), false);
        }
    }

    #[test]
    fn verification_phase_overrides_pause_queue_and_completion_presentation() {
        let mut values = Values::new(None, Default::default(), Default::default());
        for state in [
            TorrentState::Paused,
            TorrentState::Queued,
            TorrentState::Downloading,
            TorrentState::Seeding,
        ] {
            let mut row = TorrentRow::new(TorrentId(7), "example".into(), "/data".into(), state);
            row.pieces_total = 10;
            row.wanted_bytes = 100;
            row.wanted_verified_bytes = 100;
            row.seeding_goal_reached = true;
            row.eta_secs = Some(8);
            // Both phases can have zero progress. The scheduler's phase is authoritative.
            for (verification, expected) in [
                (VerificationState::Queued, 1),
                (VerificationState::Checking, 2),
            ] {
                row.verification = verification;
                assert_eq!(status(&row), expected, "{state:?} {verification:?}");
                assert_eq!(
                    lookup("isFinished").unwrap().render(&row, &mut values),
                    false
                );
                assert_eq!(lookup("eta").unwrap().render(&row, &mut values), -1);
                row.complete_path = Some("/finished".into());
                assert_eq!(
                    status(&row),
                    expected,
                    "completion target must not hide verification"
                );
                row.complete_path = None;
            }
            row.verification = VerificationState::Idle;
            assert_eq!(lookup("eta").unwrap().render(&row, &mut values), 8);
            assert_eq!(
                lookup("isFinished").unwrap().render(&row, &mut values),
                true
            );
        }
    }

    #[test]
    fn errors_and_moves_take_precedence_over_a_stale_verification_phase() {
        let mut row = TorrentRow::new(
            TorrentId(7),
            "example".into(),
            "/data".into(),
            TorrentState::Paused,
        );
        row.complete_path = Some("/finished".into());
        row.pieces_total = 1;
        row.wanted_bytes = 1;
        row.wanted_verified_bytes = 1;
        for verification in [VerificationState::Queued, VerificationState::Checking] {
            row.verification = verification;
            row.state = TorrentState::Error;
            assert_eq!(status(&row), 0);
            row.state = TorrentState::Moving;
            assert_eq!(status(&row), 1);
        }
        row.state = TorrentState::Paused;
        row.complete_path = None;
        row.verification = VerificationState::Idle;
        assert_eq!(
            status(&row),
            0,
            "a completed paused recheck returns to stopped"
        );
    }

    #[test]
    fn a_completed_file_selection_is_reported_as_done() {
        let mut row = TorrentRow::new(
            TorrentId(7),
            "two files".into(),
            "/data".into(),
            TorrentState::Seeding,
        );
        row.total_bytes = 40_960;
        row.pieces_total = 3;
        row.wanted_bytes = 16_384;
        row.wanted_verified_bytes = 16_384;
        row.verified_bytes = 16_384;
        row.progress = Progress::try_from(400_000).expect("progress");

        let args = json!({"fields": [
            "sizeWhenDone", "leftUntilDone", "percentDone", "percentComplete",
            "haveValid", "desiredAvailable", "status", "isFinished"
        ]});
        let projection = Projection::parse(args.as_object().expect("arguments")).expect("fields");
        let read = |row: &TorrentRow| {
            let values = Values::new(None, SeedingGoalsView::default(), Limits::default());
            projection.render(std::iter::once((row, values)))["torrents"][0].clone()
        };
        let mut expected = json!({
            "sizeWhenDone": 16_384, "leftUntilDone": 0, "percentDone": 1.0,
            "percentComplete": 0.4, "haveValid": 16_384, "desiredAvailable": 0,
            "status": 6, "isFinished": false
        });
        assert_eq!(read(&row), expected);
        row.state = TorrentState::Queued;
        expected["status"] = json!(5);
        assert_eq!(read(&row), expected);
        row.state = TorrentState::Paused;
        expected["status"] = json!(0);
        assert_eq!(read(&row), expected);
        row.seeding_goal_reached = true;
        expected["isFinished"] = json!(true);
        assert_eq!(read(&row), expected);

        // A previously verified piece still counts toward sizeWhenDone after being skipped.
        row.verified_bytes += 8192;
        expected["sizeWhenDone"] = json!(24_576);
        expected["haveValid"] = json!(24_576);
        expected["percentComplete"] = json!(0.6);
        assert_eq!(read(&row), expected);

        row.wanted_bytes += 8192;
        let incomplete = read(&row);
        assert_eq!(incomplete["leftUntilDone"], 8192);
        assert_eq!(incomplete["isFinished"], false);
    }

    #[test]
    fn arr_poll_reports_completion_only_after_the_move() {
        let mut row = TorrentRow::new(
            TorrentId(7),
            "example".into(),
            "/staging".into(),
            TorrentState::Downloading,
        );
        row.complete_path = Some("/target".into());
        row.pieces_total = 1;
        row.wanted_bytes = 16;
        let args = json!({"fields": ["downloadDir", "status", "isFinished", "leftUntilDone", "error", "errorString"]});
        let projection = Projection::parse(args.as_object().unwrap()).unwrap();
        let poll = |row: &TorrentRow| {
            let values = Values::new(None, Default::default(), Default::default());
            projection.render(std::iter::once((row, values)))["torrents"][0].clone()
        };
        let mut expected = json!({"downloadDir": "/target", "status": 4, "isFinished": false, "leftUntilDone": 16, "error": 0, "errorString": ""});
        assert_eq!(poll(&row), expected);

        row.wanted_verified_bytes = 16;
        row.state = TorrentState::Seeding;
        expected["leftUntilDone"] = json!(0);
        assert_eq!(poll(&row), expected);

        row.move_error = Some("target unavailable".into());
        row.seeding_goal_reached = true;
        expected["error"] = json!(3);
        expected["errorString"] = json!("target unavailable");
        for state in [
            TorrentState::Seeding,
            TorrentState::Queued,
            TorrentState::Paused,
        ] {
            row.state = state;
            assert_eq!(poll(&row), expected);
        }

        row.state = TorrentState::Moving;
        row.move_error = None;
        expected["status"] = json!(1);
        expected["error"] = json!(0);
        expected["errorString"] = json!("");
        assert_eq!(poll(&row), expected);

        row.save_path = row.complete_path.take().unwrap();
        row.state = TorrentState::Seeding;
        expected["status"] = json!(6);
        expected["isFinished"] = json!(true);
        assert_eq!(poll(&row), expected);
    }

    #[test]
    fn field_projection_uses_snapshot_totals_and_cached_detail() {
        let mut row = TorrentRow::new(
            TorrentId(7),
            "example".into(),
            "/data".into(),
            TorrentState::Error,
        );
        row.info_hash = "A".repeat(40);
        row.total_bytes = 100;
        row.verified_bytes = 50;
        row.wanted_bytes = 100;
        row.wanted_verified_bytes = 50;
        row.progress = Progress::try_from(500_000).expect("progress");
        row.eta_secs = Some(7);
        row.download_rate = 12;
        row.upload_rate = 13;
        row.total_uploaded = 900;
        row.total_downloaded = 600;
        row.uploaded = 9;
        row.downloaded = 6;
        row.active_secs = 180;
        row.seeding_secs = 60;
        row.added_at = Some(1000);
        row.completed_at = Some(1100);
        row.error = Some("no space".into());
        row.labels = vec!["tv".into()];
        row.queue_position = Some(3);
        row.peers = 2;
        row.peers_sending = 1;
        row.peers_receiving = 2;
        let mut values = Values {
            goals: SeedingGoalsView {
                ratio_milli: Some(2250),
                source: SeedingGoalsSource::Custom,
                ..SeedingGoalsView::default()
            },
            file_count: 4,
            desired_available: 30,
            ..Values::new(None, SeedingGoalsView::default(), Limits::default())
        };
        for (name, expected) in json!({
            "id": 7, "hashString": "a".repeat(40), "name": "example", "downloadDir": "/data",
            "totalSize": 100, "sizeWhenDone": 100, "leftUntilDone": 50, "haveValid": 50,
            "percentDone": 0.5, "percentComplete": 0.5, "desiredAvailable": 30,
            "status": 0, "isFinished": false, "eta": 7,
            "rateDownload": 12, "rateUpload": 13, "uploadedEver": 900, "downloadedEver": 600,
            "uploadRatio": 9.0, "secondsSeeding": 60, "secondsDownloading": 120,
            "addedDate": 1000, "doneDate": 1100, "error": 3, "errorString": "no space",
            "seedRatioLimit": 2.25, "seedRatioMode": 1, "seedIdleLimit": 0, "seedIdleMode": 2,
            "downloadLimit": 100, "downloadLimited": false, "uploadLimit": 100,
            "uploadLimited": false, "honorsSessionLimits": true,
            "fileCount": 4, "file-count": 4, "labels": ["tv"], "queuePosition": 3,
            "peersConnected": 2, "peersSendingToUs": 1, "peersGettingFromUs": 2,
            "metadataPercentComplete": 0.0
        })
        .as_object()
        .expect("object")
        {
            assert_eq!(
                lookup(name)
                    .expect("supported field")
                    .render(&row, &mut values),
                *expected,
                "{name}"
            );
        }

        let empty = TorrentRow::new(
            TorrentId(8),
            "magnet".into(),
            "/data".into(),
            TorrentState::FetchingMetadata,
        );
        let mut values = Values::new(None, SeedingGoalsView::default(), Limits::default());
        for (name, expected) in json!({
            "totalSize": 0, "eta": -1, "uploadRatio": -1.0, "doneDate": 0, "addedDate": 0,
            "error": 0, "errorString": "", "queuePosition": -1, "seedRatioMode": 0,
            "seedIdleMode": 0, "fileCount": 0
        })
        .as_object()
        .expect("object")
        {
            assert_eq!(
                lookup(name)
                    .expect("supported field")
                    .render(&empty, &mut values),
                *expected,
                "{name}"
            );
        }
        assert!(lookup("future-field").is_none());
    }

    #[test]
    fn table_header_preserves_field_order_and_matches_its_rows() {
        let row = TorrentRow::new(
            TorrentId(9),
            "episode".into(),
            "/data".into(),
            TorrentState::Paused,
        );
        let values = Values::new(None, SeedingGoalsView::default(), Limits::default());
        let args = json!({"fields": ["name", "unknown", "id"], "format": "table"});
        let projection = Projection::parse(args.as_object().expect("arguments")).expect("fields");
        assert_eq!(
            projection.render(std::iter::once((&row, values))),
            json!({
                "torrents": [["name", "id"], ["episode", 9]]
            })
        );
        assert_eq!(
            projection.render(std::iter::empty()),
            json!({"torrents": [["name", "id"]]})
        );

        let args = json!({"fields": ["name", "unknown", "id", "name", "id"]});
        let projection = Projection::parse(args.as_object().expect("arguments")).expect("fields");
        let values = Values::new(None, SeedingGoalsView::default(), Limits::default());
        assert_eq!(
            projection.render(std::iter::once((&row, values))),
            json!({
                "torrents": [{"name": "episode", "id": 9}]
            })
        );
    }

    #[test]
    fn recheck_progress_follows_phase_with_legacy_fallback() {
        let mut values = Values::new(None, Default::default(), Default::default());
        let field = lookup("recheckProgress").unwrap();
        for state in [
            TorrentState::Paused,
            TorrentState::Queued,
            TorrentState::Checking,
        ] {
            let mut row = TorrentRow::new(TorrentId(7), "example".into(), "/data".into(), state);
            row.pieces_check_total = 8;
            row.pieces_checked = 8;
            row.verification = VerificationState::Queued;
            assert_eq!(status(&row), 1);
            assert_eq!(
                field.render(&row, &mut values),
                json!(0.0),
                "stale counters while queued"
            );

            row.verification = VerificationState::Checking;
            assert_eq!(status(&row), 2);
            for (checked, total, expected) in [(0, 8, 0.0), (3, 8, 0.375), (9, 8, 1.0), (3, 0, 0.0)]
            {
                row.pieces_checked = checked;
                row.pieces_check_total = total;
                assert_eq!(
                    field.render(&row, &mut values),
                    json!(expected),
                    "{state:?}"
                );
            }

            row.pieces_checked = 3;
            row.pieces_check_total = 8;
            row.verification = VerificationState::Idle;
            let expected = if state == TorrentState::Checking {
                0.375
            } else {
                0.0
            };
            assert_eq!(
                field.render(&row, &mut values),
                json!(expected),
                "legacy {state:?}"
            );
            row.state = TorrentState::Seeding;
            row.pieces_checked = 8;
            assert_eq!(
                field.render(&row, &mut values),
                json!(0.0),
                "completed check"
            );

            for state in [TorrentState::Error, TorrentState::Moving] {
                row.state = state;
                row.verification = VerificationState::Checking;
                assert_eq!(field.render(&row, &mut values), json!(0.0), "{state:?}");
                assert_eq!(
                    status(&row),
                    if state == TorrentState::Error { 0 } else { 1 }
                );
            }
        }
    }

    #[test]
    fn telemetry_projection_counts_check_decisions_not_valid_pieces() {
        let mut row = TorrentRow::new(
            TorrentId(7),
            "example".into(),
            "/data".into(),
            TorrentState::Checking,
        );
        row.pieces_have = 0;
        row.pieces_checked = 3;
        row.pieces_check_total = 8;
        row.activity_date = Some(1_700_000_000);
        let mut values = Values::new(None, SeedingGoalsView::default(), Limits::default());
        assert_eq!(
            lookup("recheckProgress").unwrap().render(&row, &mut values),
            json!(0.375)
        );
        assert_eq!(
            lookup("activityDate").unwrap().render(&row, &mut values),
            json!(1_700_000_000)
        );
        row.pieces_checked = 8;
        assert_eq!(
            lookup("recheckProgress").unwrap().render(&row, &mut values),
            json!(1.0)
        );
        for state in [
            TorrentState::Downloading,
            TorrentState::Seeding,
            TorrentState::Paused,
            TorrentState::Queued,
            TorrentState::Moving,
            TorrentState::FetchingMetadata,
            TorrentState::Error,
        ] {
            row.state = state;
            assert_eq!(
                lookup("recheckProgress").unwrap().render(&row, &mut values),
                json!(0.0)
            );
        }
        row.state = TorrentState::Downloading;
        row.webseeds_sending = 2;
        assert_eq!(
            lookup("webseedsSendingToUs")
                .unwrap()
                .render(&row, &mut values),
            json!(2)
        );
        let args = json!({"fields": ["activityDate", "webseedsSendingToUs", "recheckProgress"]});
        assert!(
            Projection::parse(args.as_object().unwrap())
                .unwrap()
                .is_snapshot_only()
        );
    }
}
