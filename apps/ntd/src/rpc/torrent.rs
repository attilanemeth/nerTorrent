//! Transmission's torrent operations. The engine owns the torrent state and executes
//! commands, while a daemon task owns the RPC metadata cache and serializes partial edits.

mod seeding;
mod service;
pub(super) mod trackers;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

use base64::Engine as _;
use base64::engine::DecodePaddingMode;
use base64::engine::general_purpose::{GeneralPurpose, GeneralPurposeConfig};
use nt_api::command::{Command, FilePriority, Limits, MetainfoSource, QueueMove};
use nt_api::labels::normalize_labels;
use nt_api::{FileIndex, TorrentId};
use nt_engine::{Engine, TorrentSettingsUpdate};
use serde_json::{Map, Value, json};

use super::arguments::{invalid, opt_bool, opt_str, opt_u64};
use super::files;
use super::ids::{self, Identity};
use crate::cache::{Entry, RateLimit};
use crate::state::LiveSettings;

pub(super) use service::Service;

pub(super) type Reply = Result<Value, String>;

/// Accept standard base64 with or without padding.
const METAINFO_BASE64: GeneralPurpose = GeneralPurpose::new(
    &base64::alphabet::STANDARD,
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

fn labels(args: &Map<String, Value>) -> Result<Option<Vec<String>>, String> {
    let Some(list) = args.get("labels").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let labels = list
        .as_array()
        .ok_or_else(|| invalid("labels"))?
        .iter()
        .map(|value| {
            value
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| invalid("labels"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    normalize_labels(labels).map(Some).map_err(|e| e.message)
}

fn add_download_dir(args: &Map<String, Value>, default_dir: PathBuf) -> Result<PathBuf, String> {
    Ok(opt_str(args, "download-dir")?.map_or(default_dir, PathBuf::from))
}

fn add_file_priorities(
    args: &Map<String, Value>,
) -> Result<Vec<(FileIndex, FilePriority)>, String> {
    let mut files = BTreeMap::<FileIndex, (FilePriority, bool)>::new();
    // Transmission 4's constructor applies low, normal, high in that order. Wanted
    // status is independent of priority, and files-wanted wins over files-unwanted.
    for key in [
        "priority-low",
        "priority-normal",
        "priority-high",
        "files-unwanted",
        "files-wanted",
    ] {
        let Some(value) = args.get(key).filter(|value| !value.is_null()) else {
            continue;
        };
        let list = value.as_array().ok_or_else(|| invalid(key))?;
        for index in list {
            let index = FileIndex(index.as_u64().ok_or_else(|| invalid(key))?);
            let (priority, skip) = files.entry(index).or_default();
            match key {
                "priority-low" => *priority = FilePriority::Low,
                "priority-normal" => *priority = FilePriority::Normal,
                "priority-high" => *priority = FilePriority::High,
                "files-unwanted" => *skip = true,
                _ => *skip = false,
            }
        }
    }
    Ok(files
        .into_iter()
        .map(|(index, (priority, skip))| (index, if skip { FilePriority::Skip } else { priority }))
        .collect())
}

fn add_command(args: &Map<String, Value>, save_path: PathBuf) -> Result<Command, String> {
    let paused = opt_bool(args, "paused")?.unwrap_or(false);
    let labels = labels(args)?.unwrap_or_default();
    let file_priorities = add_file_priorities(args)?;
    if let Some(metainfo) = opt_str(args, "metainfo")? {
        let bytes = METAINFO_BASE64
            .decode(metainfo)
            .map_err(|_| "invalid base64 metainfo")?;
        return Ok(Command::AddTorrent {
            source: MetainfoSource::Bytes(bytes),
            save_path,
            paused,
            preallocation: None,
            file_priorities,
            labels,
        });
    }
    let uri = opt_str(args, "filename")?.ok_or("missing metainfo or filename")?;
    if !uri.starts_with("magnet:") {
        return Err("unsupported filename".into());
    }
    Ok(Command::AddMagnet {
        uri: uri.to_owned(),
        save_path,
        paused,
        preallocation: None,
        select_files_before_download: false,
        file_priorities,
        labels,
    })
}

fn identity_reply(identity: &Identity) -> Value {
    json!({"id": identity.id.0, "name": identity.name, "hashString": identity.hash})
}

#[derive(Debug, Clone)]
struct Set {
    labels: Option<Vec<String>>,
    files: files::Edits,
    seeding: Option<seeding::Update>,
    download: RateUpdate,
    upload: RateUpdate,
    peer_limit: Option<u64>,
    honors_session_limits: Option<bool>,
}

impl Set {
    fn parse(args: &Map<String, Value>) -> Result<Self, String> {
        Ok(Self {
            labels: labels(args)?,
            files: files::Edits::parse(args)?,
            seeding: seeding::Update::parse(args)?,
            download: RateUpdate::parse(args, "downloadLimit", "downloadLimited")?,
            upload: RateUpdate::parse(args, "uploadLimit", "uploadLimited")?,
            peer_limit: opt_u64(args, "peer-limit")?,
            honors_session_limits: opt_bool(args, "honorsSessionLimits")?,
        })
    }

    fn validate_read_only(&self, peer_limit: Option<usize>) -> Result<(), String> {
        let mut unsupported = Vec::new();
        if self.honors_session_limits == Some(false) {
            unsupported.push("honorsSessionLimits");
        }
        if self
            .peer_limit
            .is_some_and(|limit| Some(limit) != peer_limit.map(|n| n as u64))
        {
            unsupported.push("peer-limit");
        }
        if unsupported.is_empty() {
            Ok(())
        } else {
            Err(format!("unsupported arguments: {}", unsupported.join(", ")))
        }
    }

    fn changes_limits(&self) -> bool {
        !self.download.is_empty() || !self.upload.is_empty()
    }

    async fn apply(
        &self,
        engine: &Engine,
        id: TorrentId,
        mut cached: Option<Entry>,
        live: &LiveSettings,
        previous_limits: Option<Arc<OnceLock<Limits>>>,
    ) -> Result<Option<Entry>, String> {
        if let Some(labels) = &self.labels {
            command(
                engine,
                Command::SetLabels {
                    id,
                    labels: labels.clone(),
                },
            )
            .await?;
        }
        self.files.apply(engine, id).await?;
        if self.seeding.is_none() && !self.changes_limits() {
            return Ok(None);
        }

        let remembered_download = cached.and_then(|entry| entry.download);
        let remembered_upload = cached.and_then(|entry| entry.upload);
        let download = self.download;
        let upload = self.upload;
        let seeding = self.seeding.clone();
        let live = live.clone();
        let previous = engine
            .update_torrent_settings(id, move |mut limits, current| {
                if let Some(previous) = previous_limits {
                    let _ = previous.set(limits);
                }
                if !download.is_empty() {
                    limits.download = download
                        .merge(RateLimit::from_engine(limits.download, remembered_download))
                        .effective();
                }
                if !upload.is_empty() {
                    limits.upload = upload
                        .merge(RateLimit::from_engine(limits.upload, remembered_upload))
                        .effective();
                }
                TorrentSettingsUpdate {
                    limits: Some(limits),
                    seeding_goals: seeding.map(|update| update.merge(current, &live)),
                }
            })
            .await
            .map_err(|error| error.message)?;
        if let Some(entry) = &mut cached {
            entry.download = download.remember(previous.download, remembered_download);
            entry.upload = upload.remember(previous.upload, remembered_upload);
        }
        Ok(cached)
    }
}

#[derive(Debug, Clone, Copy)]
struct RateUpdate {
    kbps: Option<u64>,
    enabled: Option<bool>,
}

impl RateUpdate {
    fn parse(args: &Map<String, Value>, rate: &str, enabled: &str) -> Result<Self, String> {
        Ok(Self {
            kbps: opt_u64(args, rate)?,
            enabled: opt_bool(args, enabled)?,
        })
    }

    fn is_empty(&self) -> bool {
        self.kbps.is_none() && self.enabled.is_none()
    }

    fn remember(self, previous: Option<u64>, remembered: Option<u64>) -> Option<u64> {
        if self.is_empty() {
            return remembered;
        }
        let rate = self.merge(RateLimit::from_engine(previous, remembered));
        Some(rate.bytes_per_second)
    }

    fn merge(&self, current: RateLimit) -> RateLimit {
        RateLimit {
            enabled: self.enabled.unwrap_or(current.enabled),
            bytes_per_second: self
                .kbps
                .map_or(current.bytes_per_second, |n| n.saturating_mul(1000)),
        }
    }
}

/// Runs every argument parser of the torrent methods on untrusted JSON. None may panic.
/// Entry point of the `ntd_http_input` fuzz target.
#[doc(hidden)]
pub fn parse_untrusted_arguments(arguments: &Value) {
    let Some(args) = arguments.as_object() else {
        return;
    };
    let _ =
        add_download_dir(args, PathBuf::from("/downloads")).and_then(|dir| add_command(args, dir));
    let _ = Set::parse(args);
    trackers::fuzz_arguments(args);
    let _ = ids::parse_args(args);
    if let Ok(projection) = super::fields::Projection::parse(args) {
        let row = nt_api::snapshot::TorrentRow::new(
            TorrentId(1),
            "fuzz".into(),
            PathBuf::from("/downloads"),
            nt_api::snapshot::TorrentState::Paused,
        );
        let values = super::fields::Values::new(None, Default::default(), Default::default());
        let _ = projection.render(std::iter::once((&row, values)));
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Action {
    Remove,
    Start,
    Stop,
    Verify,
    Reannounce,
    SetLocation,
    Queue(QueueMove),
}

impl Action {
    pub async fn run(
        self,
        ctx: &std::sync::Arc<super::Context>,
        args: &Map<String, Value>,
    ) -> Reply {
        let delete_files =
            matches!(self, Self::Remove) && opt_bool(args, "delete-local-data")?.unwrap_or(false);
        let location = if matches!(self, Self::SetLocation) {
            if !opt_bool(args, "move")?.unwrap_or(false) {
                return Err("torrent-set-location requires move: true".into());
            }
            let location = opt_str(args, "location")?.ok_or("missing location")?;
            Some(
                ctx.checked_save_path(PathBuf::from(location), "location")
                    .await?,
            )
        } else {
            None
        };
        let ids = ctx
            .torrent_service()
            .resolve(ids::parse_args(args)?)
            .await?;
        for id in ids {
            let cmd = match self {
                Self::Remove => {
                    ctx.remove_torrent(id, delete_files).await?;
                    continue;
                }
                Self::Start => Command::Resume { id },
                Self::Stop => Command::Pause { id },
                Self::Verify => Command::Recheck { id },
                Self::Reannounce => Command::ForceReannounce { id },
                Self::SetLocation => Command::MoveStorage {
                    id,
                    save_path: location.as_ref().ok_or("missing location")?.path.clone(),
                },
                Self::Queue(to) => Command::QueueMove { id, to },
            };
            if let Some(location) = &location {
                ctx.engine
                    .command_with_save_scope(cmd, location.scope.clone())
                    .await
                    .map_err(|e| e.message)?;
            } else {
                command(&ctx.engine, cmd).await?;
            }
        }
        Ok(json!({}))
    }
}

async fn command(engine: &Engine, command: Command) -> Result<(), String> {
    engine
        .command(command)
        .await
        .map(|_| ())
        .map_err(|e| e.message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn torrent_set_validates_read_only_peer_and_session_limits() {
        for (args, expected) in [
            (json!({"downloadLimit": 30}), Ok(())),
            (
                json!({"peer-limit": 64.0, "honorsSessionLimits": true}),
                Ok(()),
            ),
            (
                json!({"peer-limit": 63}),
                Err("unsupported arguments: peer-limit".to_owned()),
            ),
            (
                json!({"honorsSessionLimits": false}),
                Err("unsupported arguments: honorsSessionLimits".to_owned()),
            ),
            (
                json!({"peer-limit": 65, "honorsSessionLimits": false}),
                Err("unsupported arguments: honorsSessionLimits, peer-limit".to_owned()),
            ),
        ] {
            let update = Set::parse(args.as_object().unwrap()).unwrap();
            assert_eq!(update.validate_read_only(Some(64)), expected, "{args}");
        }
    }

    #[test]
    fn metainfo_decodes_with_optional_padding_and_labels_are_normalized() {
        let directory = std::env::temp_dir();
        for encoded in ["eA==", "eA"] {
            let args = json!({"metainfo": encoded, "paused": true, "labels": ["TV", "tv"]});
            let command = add_command(args.as_object().expect("arguments"), directory.clone())
                .expect("add command");
            assert_eq!(
                command,
                Command::AddTorrent {
                    source: MetainfoSource::Bytes(b"x".to_vec()),
                    save_path: directory.clone(),
                    paused: true,
                    preallocation: None,
                    file_priorities: Vec::new(),
                    labels: vec!["TV".into()],
                }
            );
        }
        for filename in ["show.torrent", "https://example.test/show.torrent"] {
            let args = json!({"filename": filename});
            assert_eq!(
                add_command(args.as_object().expect("arguments"), directory.clone()),
                Err("unsupported filename".into())
            );
        }
    }

    #[test]
    fn speed_value_and_enabled_flag_can_change_independently() {
        let initial = RateLimit {
            bytes_per_second: 100_000,
            enabled: false,
        };
        let update = |patch: Value, current| {
            RateUpdate::parse(
                patch.as_object().expect("arguments"),
                "downloadLimit",
                "downloadLimited",
            )
            .expect("valid limits")
            .merge(current)
        };
        let configured = update(json!({"downloadLimit": 42}), initial);
        assert_eq!(configured.effective(), None);
        let enabled = update(json!({"downloadLimited": true}), configured);
        assert_eq!(enabled.effective(), Some(42_000));
        let disabled = update(json!({"downloadLimited": false}), enabled);
        assert_eq!(disabled.effective(), None);
        assert_eq!(disabled.bytes_per_second, 42_000);
        assert_eq!(
            update(json!({"downloadLimit": 0}), enabled).effective(),
            Some(0)
        );
    }
}
