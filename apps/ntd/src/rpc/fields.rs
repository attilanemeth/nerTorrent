//! Transmission's torrent-get projection over a row and the daemon cache.

use nt_api::snapshot::{Progress, SeedingGoalsSource, SeedingGoalsView, TorrentRow, TorrentState};
use serde_json::{Map, Value, json};

use super::arguments::{invalid, opt_str};

use crate::cache::Entry;

#[derive(Debug, Clone, Copy)]
pub(super) struct Values {
    pub goals: SeedingGoalsView,
    pub file_count: usize,
}

impl Values {
    pub fn new(entry: Option<&Entry>, goals: SeedingGoalsView) -> Self {
        Self {
            goals,
            file_count: entry.map_or(0, Entry::file_count),
        }
    }
}

pub(super) fn status(row: &TorrentRow) -> u8 {
    match row.state {
        TorrentState::Paused | TorrentState::Error => 0,
        TorrentState::Moving => 1,
        TorrentState::Checking => 2,
        TorrentState::Queued if row.progress == Progress::COMPLETE => 5,
        TorrentState::Queued => 3,
        TorrentState::FetchingMetadata | TorrentState::Downloading => 4,
        TorrentState::Seeding => 6,
    }
}

pub(super) fn goal_mode(source: SeedingGoalsSource, threshold_present: bool) -> u8 {
    match (source, threshold_present) {
        (SeedingGoalsSource::Inherited, _) => 0,
        (SeedingGoalsSource::Custom, true) => 1,
        (SeedingGoalsSource::Custom, false) => 2,
    }
}

pub(super) type Field = fn(&TorrentRow, Values) -> Value;

pub(super) fn lookup(name: &str) -> Option<Field> {
    Some(match name {
        "id" => |row, _| json!(row.id.0),
        "hashString" => |row, _| json!(row.info_hash.to_ascii_lowercase()),
        "name" => |row, _| json!(row.name),
        "downloadDir" => |row, _| json!(row.save_path.to_string_lossy()),
        "totalSize" | "sizeWhenDone" => |row, _| json!(row.total_bytes),
        "leftUntilDone" => |row, _| json!(row.total_bytes.saturating_sub(row.verified_bytes)),
        "haveValid" => |row, _| json!(row.verified_bytes),
        "percentDone" => |row, _| json!(f64::from(row.progress.as_ppm()) / 1_000_000.0),
        "status" => |row, _| json!(status(row)),
        "isFinished" => {
            |row, _| json!(row.progress == Progress::COMPLETE && row.state == TorrentState::Paused)
        }
        "eta" => |row, _| row.eta_secs.map_or_else(|| json!(-1), |eta| json!(eta)),
        "rateDownload" => |row, _| json!(row.download_rate),
        "rateUpload" => |row, _| json!(row.upload_rate),
        "uploadedEver" => |row, _| json!(row.total_uploaded),
        "downloadedEver" => |row, _| json!(row.total_downloaded),
        "uploadRatio" => |row, _| {
            if row.total_downloaded == 0 {
                json!(-1.0)
            } else {
                json!(row.total_uploaded as f64 / row.total_downloaded as f64)
            }
        },
        "secondsSeeding" => |row, _| json!(row.seeding_secs),
        "secondsDownloading" => |row, _| json!(row.active_secs.saturating_sub(row.seeding_secs)),
        "addedDate" => |row, _| json!(row.added_at.unwrap_or_default()),
        "doneDate" => |row, _| json!(row.completed_at.unwrap_or_default()),
        "error" => |row, _| json!(if row.error.is_some() { 3 } else { 0 }),
        "errorString" => |row, _| json!(row.error.as_deref().unwrap_or_default()),
        "seedRatioLimit" => |_, v| json!(v.goals.ratio_milli.unwrap_or_default() as f64 / 1000.0),
        "seedRatioMode" => |_, v| json!(goal_mode(v.goals.source, v.goals.ratio_milli.is_some())),
        "seedIdleLimit" => |_, v| json!(v.goals.seed_time_secs.unwrap_or_default() / 60),
        "seedIdleMode" => |_, v| json!(goal_mode(v.goals.source, v.goals.seed_time_secs.is_some())),
        "fileCount" | "file-count" => |_, v| json!(v.file_count),
        "labels" => |row, _| json!(row.labels),
        "queuePosition" => |row, _| json!(row.queue_position.map_or(-1, i64::from)),
        "peersConnected" => |row, _| json!(row.peers),
        "peersSendingToUs" => |row, _| json!(row.peers_sending),
        "peersGettingFromUs" => |row, _| json!(row.peers_receiving),
        "metadataPercentComplete" => |row, _| {
            json!(if row.state == TorrentState::FetchingMetadata {
                0.0
            } else {
                1.0
            })
        },
        _ => return None,
    })
}

pub(super) fn render<'a>(
    args: &Map<String, Value>,
    rows: impl Iterator<Item = (&'a TorrentRow, Values)>,
) -> Result<Value, String> {
    let requested = args
        .get("fields")
        .and_then(Value::as_array)
        .ok_or("no fields specified")?;
    let mut fields = Vec::with_capacity(requested.len());
    for name in requested {
        let name = name.as_str().ok_or_else(|| invalid("fields"))?;
        // Repeated names would multiply the reply (rows x requested names) for no benefit.
        if !fields.iter().any(|(seen, _)| *seen == name)
            && let Some(field) = lookup(name)
        {
            fields.push((name, field));
        }
    }

    let table = match opt_str(args, "format")? {
        None | Some("objects") => false,
        Some("table") => true,
        Some(_) => return Err(invalid("format")),
    };
    let mut torrents = Vec::with_capacity(rows.size_hint().0 + usize::from(table));
    if table {
        torrents.push(Value::Array(
            fields.iter().map(|(name, _)| json!(name)).collect(),
        ));
    }
    torrents.extend(rows.map(|(row, values)| {
        if table {
            Value::Array(fields.iter().map(|(_, field)| field(row, values)).collect())
        } else {
            Value::Object(
                fields
                    .iter()
                    .map(|(name, field)| ((*name).to_owned(), field(row, values)))
                    .collect(),
            )
        }
    }));
    Ok(Value::Object(Map::from_iter([(
        "torrents".into(),
        Value::Array(torrents),
    )])))
}

#[cfg(test)]
mod tests {
    use nt_api::TorrentId;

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
            let values = Values::new(None, SeedingGoalsView::default());
            let finished = lookup("isFinished").expect("field");
            let metadata = lookup("metadataPercentComplete").expect("field");
            assert_eq!(status(&row), incomplete, "{state:?}");
            assert_eq!(finished(&row, values), false);
            assert_eq!(
                metadata(&row, values),
                if state == TorrentState::FetchingMetadata {
                    0.0
                } else {
                    1.0
                }
            );
            row.progress = Progress::COMPLETE;
            assert_eq!(status(&row), complete, "{state:?}");
            assert_eq!(finished(&row, values), state == TorrentState::Paused);
        }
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
        let values = Values {
            goals: SeedingGoalsView {
                ratio_milli: Some(2250),
                source: SeedingGoalsSource::Custom,
                ..SeedingGoalsView::default()
            },
            file_count: 4,
        };
        for (name, expected) in json!({
            "id": 7, "hashString": "a".repeat(40), "name": "example", "downloadDir": "/data",
            "totalSize": 100, "sizeWhenDone": 100, "leftUntilDone": 50, "haveValid": 50,
            "percentDone": 0.5, "status": 0, "isFinished": false, "eta": 7,
            "rateDownload": 12, "rateUpload": 13, "uploadedEver": 900, "downloadedEver": 600,
            "uploadRatio": 1.5, "secondsSeeding": 60, "secondsDownloading": 120,
            "addedDate": 1000, "doneDate": 1100, "error": 3, "errorString": "no space",
            "seedRatioLimit": 2.25, "seedRatioMode": 1, "seedIdleLimit": 0, "seedIdleMode": 2,
            "fileCount": 4, "file-count": 4, "labels": ["tv"], "queuePosition": 3,
            "peersConnected": 2, "peersSendingToUs": 1, "peersGettingFromUs": 2,
            "metadataPercentComplete": 1.0
        })
        .as_object()
        .expect("object")
        {
            assert_eq!(
                lookup(name).expect("supported field")(&row, values),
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
        let values = Values::new(None, SeedingGoalsView::default());
        for (name, expected) in json!({
            "totalSize": 0, "eta": -1, "uploadRatio": -1.0, "doneDate": 0, "addedDate": 0,
            "error": 0, "errorString": "", "queuePosition": -1, "seedRatioMode": 0,
            "seedIdleMode": 0, "fileCount": 0
        })
        .as_object()
        .expect("object")
        {
            assert_eq!(
                lookup(name).expect("supported field")(&empty, values),
                *expected,
                "{name}"
            );
        }
        assert!(lookup("future-field").is_none());
        assert!(lookup("files").is_none());
    }

    #[test]
    fn table_header_preserves_field_order_and_matches_its_rows() {
        let row = TorrentRow::new(
            TorrentId(9),
            "episode".into(),
            "/data".into(),
            TorrentState::Paused,
        );
        let values = Values::new(None, SeedingGoalsView::default());
        let args = json!({"fields": ["name", "unknown", "id"], "format": "table"});
        let args = args.as_object().expect("arguments");
        assert_eq!(
            render(args, std::iter::once((&row, values))),
            Ok(json!({
                "torrents": [["name", "id"], ["episode", 9]]
            }))
        );
        assert_eq!(
            render(args, std::iter::empty()),
            Ok(json!({"torrents": [["name", "id"]]}))
        );

        let args = json!({"fields": ["name", "unknown", "id", "name", "id"]});
        assert_eq!(
            render(
                args.as_object().expect("arguments"),
                std::iter::once((&row, values))
            ),
            Ok(json!({
                "torrents": [{"name": "episode", "id": 9}]
            }))
        );
    }
}
