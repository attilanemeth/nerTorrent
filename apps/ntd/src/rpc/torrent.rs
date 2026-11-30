//! Transmission's torrent operations. The engine owns the torrent state and executes
//! commands, while a daemon task owns the RPC metadata cache and serializes partial edits.

mod seeding;
mod service;

use std::path::PathBuf;

use base64::Engine as _;
use base64::engine::DecodePaddingMode;
use base64::engine::general_purpose::{GeneralPurpose, GeneralPurposeConfig};
use nt_api::TorrentId;
use nt_api::command::{Command, MetainfoSource, QueueMove};
use nt_api::labels::normalize_labels;
use nt_engine::{Engine, TorrentSettingsUpdate};
use serde_json::{Map, Value, json};

use super::arguments::{invalid, opt_bool, opt_str, opt_u64};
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

fn add_command(
    args: &Map<String, Value>,
    save_path: PathBuf,
) -> Result<(Command, Option<&str>), String> {
    let paused = opt_bool(args, "paused")?.unwrap_or(false);
    let labels = labels(args)?.unwrap_or_default();
    if let Some(metainfo) = opt_str(args, "metainfo")? {
        let bytes = METAINFO_BASE64
            .decode(metainfo)
            .map_err(|_| "invalid base64 metainfo")?;
        return Ok((
            Command::AddTorrent {
                source: MetainfoSource::Bytes(bytes),
                save_path,
                paused,
                preallocation: None,
                labels,
            },
            None,
        ));
    }
    let uri = opt_str(args, "filename")?.ok_or("missing metainfo or filename")?;
    if !uri.starts_with("magnet:") {
        return Err("unsupported filename".into());
    }
    Ok((
        Command::AddMagnet {
            uri: uri.to_owned(),
            save_path,
            paused,
            preallocation: None,
            labels,
        },
        Some(uri),
    ))
}

fn identity_reply(identity: &Identity) -> Value {
    json!({"id": identity.id.0, "name": identity.name, "hashString": identity.hash})
}

#[derive(Debug, Clone)]
struct Set {
    labels: Option<Vec<String>>,
    seeding: Option<seeding::Update>,
    download: RateUpdate,
    upload: RateUpdate,
}

impl Set {
    fn parse(args: &Map<String, Value>) -> Result<Self, String> {
        Ok(Self {
            labels: labels(args)?,
            seeding: seeding::Update::parse(args)?,
            download: RateUpdate::parse(args, "downloadLimit", "downloadLimited")?,
            upload: RateUpdate::parse(args, "uploadLimit", "uploadLimited")?,
        })
    }

    async fn apply(
        &self,
        engine: &Engine,
        id: TorrentId,
        cached: Option<&mut Entry>,
        live: &LiveSettings,
    ) -> Result<(), String> {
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
        if self.seeding.is_none() && self.download.is_empty() && self.upload.is_empty() {
            return Ok(());
        }

        let remembered_download = cached.as_ref().and_then(|entry| entry.download);
        let remembered_upload = cached.as_ref().and_then(|entry| entry.upload);
        let download = self.download;
        let upload = self.upload;
        let seeding = self.seeding.clone();
        let live = live.clone();
        let previous = engine
            .update_torrent_settings(id, move |mut limits, current| {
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
        if let Some(entry) = cached {
            entry.download = download.remember(previous.download, remembered_download);
            entry.upload = upload.remember(previous.upload, remembered_upload);
        }
        Ok(())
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
    let _ = ids::parse_arg(args.get("ids"));
    let row = nt_api::snapshot::TorrentRow::new(
        TorrentId(1),
        "fuzz".into(),
        PathBuf::from("/downloads"),
        nt_api::snapshot::TorrentState::Paused,
    );
    let values = super::fields::Values::new(None, nt_api::snapshot::SeedingGoalsView::default());
    let _ = super::fields::render(args, std::iter::once((&row, values)));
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
            .resolve(ids::parse_arg(args.get("ids"))?)
            .await?;
        for id in ids {
            let cmd = match self {
                Self::Remove => Command::Remove { id, delete_files },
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
            if matches!(self, Self::Remove) {
                ctx.torrent_service().forget(id).await;
            }
        }
        Ok(json!({}))
    }
}

pub(super) fn free_space(args: &Map<String, Value>) -> Reply {
    let path = opt_str(args, "path")?.ok_or("missing path")?;
    Ok(json!({"path": path, "size-bytes": -1}))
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
    fn metainfo_decodes_with_optional_padding_and_labels_are_normalized() {
        let directory = std::env::temp_dir();
        for encoded in ["eA==", "eA"] {
            let args = json!({"metainfo": encoded, "paused": true, "labels": ["TV", "tv"]});
            let (command, magnet) =
                add_command(args.as_object().expect("arguments"), directory.clone())
                    .expect("add command");
            assert_eq!(
                command,
                Command::AddTorrent {
                    source: MetainfoSource::Bytes(b"x".to_vec()),
                    save_path: directory.clone(),
                    paused: true,
                    preallocation: None,
                    labels: vec!["TV".into()],
                }
            );
            assert!(magnet.is_none());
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
