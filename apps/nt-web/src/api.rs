//! The authenticated native command API and metainfo transfers.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use hyper::body::{Body, Bytes};
use hyper::header::{CONTENT_DISPOSITION, CONTENT_TYPE, HeaderValue};
use hyper::{Method, Request, StatusCode};
use nt_api::command::{Command, FilePriority, Preallocation};
use nt_api::{FileIndex, TorrentId};
use nt_engine::Engine;
use ntops::{
    AddMagnetArgs, AddTorrentFileArgs, MoveStorageArgs, PreviewPageArgs, SnapshotArgs, TorrentArgs,
};
use serde::{Deserialize, Deserializer, Serialize};
use tokio::sync::Semaphore;
use url::form_urlencoded;

use crate::request::{
    BODY_READ_TIMEOUT, MAX_JSON_BYTES, ReadError, read_body, read_json_object, unique_header,
};
use crate::{Reply, error, json_reply, response};

const TORRENT_CONTENT_TYPE: &str = "application/x-bittorrent";
use ntops::MAX_TORRENT_BYTES;
const MAX_TORRENT_BASE64_BYTES: usize = MAX_TORRENT_BYTES.div_ceil(3) * 4;
const TORRENT_SIZE_ERROR: &str = "Torrent body exceeds 32 MiB.";
static PREVIEW_UPLOADS: Semaphore = Semaphore::const_new(2);
const COMMAND_PREFIX: &str = "/api/v1/cmd/";
// Up to one million compact [index, priority] pairs plus the command envelope.
const MAX_SELECTION_BYTES: usize = 24 * 1024 * 1024;
const SELECTION_SIZE_ERROR: &str = "File selection body exceeds 24 MiB.";

/// Session settings. A read returns every value. On update, omitted and null
/// fields leave the corresponding settings unchanged.
#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SessionSettings {
    /// Default directory for new downloads.
    pub download_dir: Option<PathBuf>,
    /// Host default for whether new torrents start paused. Read-only.
    pub start_paused: Option<bool>,
    /// Host allocation policy for new torrents. Read-only; absent uses the engine default.
    pub preallocation: Option<Preallocation>,
    /// Global download limit in kB/s (1000 bytes per second).
    pub speed_limit_down: Option<u64>,
    /// Whether the global download limit applies.
    pub speed_limit_down_enabled: Option<bool>,
    /// Global upload limit in kB/s (1000 bytes per second).
    pub speed_limit_up: Option<u64>,
    /// Whether the global upload limit applies.
    pub speed_limit_up_enabled: Option<bool>,
    /// Number of active download slots.
    pub download_queue_size: Option<u32>,
    /// Whether the download queue limit applies.
    pub download_queue_enabled: Option<bool>,
    /// Number of active seeding slots.
    pub seed_queue_size: Option<u32>,
    /// Whether the seeding queue limit applies.
    pub seed_queue_enabled: Option<bool>,
    /// Default seeding share ratio.
    pub seed_ratio_limit: Option<f64>,
    /// Whether the default share ratio applies.
    pub seed_ratio_limited: Option<bool>,
    /// Default limit for time spent seeding, in minutes.
    pub idle_seeding_limit: Option<u64>,
    /// Whether the default seeding time limit applies.
    pub idle_seeding_limit_enabled: Option<bool>,
    /// Persisted torrent network selection. Desktop applies changes on engine restart.
    /// The daemon reads this field from its startup config.
    pub network_interface: Option<nt_engine::NetworkInterface>,
    /// Host support for strict interface and address binding. Read-only.
    pub network_interface_supported: Option<bool>,
    /// Whether this host accepts updates to the setting through the web API. Read-only.
    pub network_interface_editable: Option<bool>,
    /// Announce to every tracker tier for public torrents.
    pub announce_to_all_tiers: Option<bool>,
    /// Announce to every tracker in each selected tier for public torrents.
    pub announce_to_all_trackers: Option<bool>,
    /// Directories the host accepts for saving files (absolute paths). Read-only: returned
    /// by `get_session_settings` and ignored by `set_session_settings`.
    pub allowed_dirs: Option<Vec<PathBuf>>,
}

use crate::paths::AuthorizedPath;

/// Host policy and persistence for the native HTTP API.
pub trait ApiHost: Send + Sync {
    /// Returns the checked path to pass to the engine or the reason for rejecting it.
    /// The web service calls this on a blocking worker.
    ///
    /// # Errors
    /// The path is invalid or outside the host's allowed directories.
    fn check_save_path(&self, path: &Path) -> Result<AuthorizedPath, String>;

    /// Reads the current live settings.
    fn get_session_settings(&self) -> SessionSettings;

    /// Applies and saves the update. Any supplied download directory has already been
    /// checked with [`Self::check_save_path`].
    fn set_session_settings(
        &self,
        settings: SessionSettings,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>>;

    /// Removes one torrent. A host can route this through its own service to track
    /// a confirmed removal.
    fn remove_torrent<'a>(
        &'a self,
        engine: &'a Engine,
        id: TorrentId,
        delete_files: bool,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async move {
            engine
                .command(Command::Remove { id, delete_files })
                .await
                .map(|_| ())
                .map_err(|error| error.message)
        })
    }
}

pub(crate) struct Api {
    engine: Arc<Engine>,
    host: Arc<dyn ApiHost>,
    export_slots: Arc<Semaphore>,
}

pub(crate) enum Route {
    Command,
    Upload,
    Preview,
    PreviewSelection,
    Download(TorrentId),
}

impl Route {
    pub(crate) fn find(path: &str) -> Option<Self> {
        const TORRENTS: &str = "/api/v1/torrents";
        if path == TORRENTS {
            return Some(Self::Upload);
        }
        if path == "/api/v1/torrents/preview" {
            return Some(Self::Preview);
        }
        if path == "/api/v1/torrents/preview/selection" {
            return Some(Self::PreviewSelection);
        }
        if let Some(name) = path.strip_prefix(COMMAND_PREFIX)
            && !name.is_empty()
            && !name.contains('/')
        {
            return Some(Self::Command);
        }
        let id = path
            .strip_prefix("/api/v1/torrents/")?
            .strip_suffix("/torrent")?;
        // Match the canonical decimal representation of nt-api IDs.
        if id.is_empty()
            || (id.starts_with('0') && id.len() > 1)
            || !id.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        id.parse().ok().map(|id| Self::Download(TorrentId(id)))
    }

    pub(crate) fn method(&self) -> Method {
        match self {
            Self::Command | Self::Upload | Self::Preview | Self::PreviewSelection => Method::POST,
            Self::Download(_) => Method::GET,
        }
    }

    pub(crate) async fn handle<B>(self, api: Option<&Api>, request: Request<B>) -> Reply
    where
        B: Body,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let result = match (self, api) {
            (Self::Preview, _) => preview(request).await,
            (Self::PreviewSelection, _) => preview_selection(request).await,
            (Self::Command, Some(api)) => api.command(request).await,
            (Self::Upload, Some(api)) => api.upload(request).await,
            (Self::Download(id), Some(api)) => api.download(id).await,
            _ => return error(StatusCode::NOT_FOUND, "API unavailable."),
        };
        result.unwrap_or_else(|ApiError(status, message)| error(status, message))
    }
}

struct ApiError(StatusCode, String);

impl From<ReadError> for ApiError {
    fn from((status, message): ReadError) -> Self {
        Self(status, message.to_owned())
    }
}

impl From<ntops::Error> for ApiError {
    fn from(error: ntops::Error) -> Self {
        Self(StatusCode::UNPROCESSABLE_ENTITY, error.message)
    }
}

fn task_failed(error: tokio::task::JoinError) -> ApiError {
    tracing::error!(%error, "web API task failed");
    ApiError(
        StatusCode::INTERNAL_SERVER_ERROR,
        "Request task failed.".into(),
    )
}

fn op_reply(result: ntops::Result<impl Serialize>) -> Result<Reply, ApiError> {
    Ok(json_reply(StatusCode::OK, result?))
}

fn content_type(headers: &hyper::HeaderMap) -> Option<&str> {
    unique_header(headers, CONTENT_TYPE)
        .ok()
        .flatten()
        .map(str::trim)
}

async fn torrent_body<B>(headers: &hyper::HeaderMap, body: B) -> Result<Vec<u8>, ApiError>
where
    B: Body,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    Ok(read_body(
        headers,
        body,
        MAX_TORRENT_BYTES,
        TORRENT_SIZE_ERROR,
        BODY_READ_TIMEOUT,
    )
    .await?)
}

async fn preview<B>(request: Request<B>) -> Result<Reply, ApiError>
where
    B: Body,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let (parts, body) = request.into_parts();
    if !content_type(&parts.headers).is_some_and(|ty| ty.eq_ignore_ascii_case(TORRENT_CONTENT_TYPE))
    {
        return Err(ApiError(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Expected application/x-bittorrent.".into(),
        ));
    }
    let page = preview_query(parts.uri.query().unwrap_or_default())?;
    let permit = admit_preview_upload()?;
    let bytes = torrent_body(&parts.headers, body).await?;
    let result = tokio::spawn(async move {
        let _permit = permit;
        ntops::preview_torrent_bytes(bytes, page).await
    })
    .await
    .map_err(task_failed)?;
    op_reply(result)
}

fn admit_preview_upload() -> Result<tokio::sync::SemaphorePermit<'static>, ApiError> {
    PREVIEW_UPLOADS.try_acquire().map_err(|_| {
        ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "Torrent preview is busy. Try again.".into(),
        )
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PreviewSelectionJson {
    metainfo: String,
    rules: ntops::PreviewSelectionRules,
    folder: Option<ntops::PreviewFolder>,
}

async fn preview_selection<B>(request: Request<B>) -> Result<Reply, ApiError>
where
    B: Body,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let (parts, body) = request.into_parts();
    if !content_type(&parts.headers).is_some_and(|ty| ty.eq_ignore_ascii_case("application/json")) {
        return Err(ApiError(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Expected application/json.".into(),
        ));
    }
    let permit = admit_preview_upload()?;
    let args: PreviewSelectionJson = read_json_object(
        &parts.headers,
        body,
        MAX_TORRENT_BASE64_BYTES + MAX_SELECTION_BYTES,
        "JSON torrent selection preview is too large.",
        BODY_READ_TIMEOUT,
    )
    .await?;
    let bytes = decode_metainfo(&args.metainfo)?;
    let result = tokio::spawn(async move {
        let _permit = permit;
        ntops::torrent_selection_summary_bytes(bytes, args.rules, args.folder).await
    })
    .await
    .map_err(task_failed)?;
    op_reply(result)
}

fn preview_query(query: &str) -> Result<Option<PreviewPageArgs>, ApiError> {
    if query.is_empty() {
        return Ok(None);
    }
    let invalid = || {
        ApiError(
            StatusCode::BAD_REQUEST,
            "Expected paged=1 with optional cursor, info_hash and filter.".into(),
        )
    };
    let mut args = PreviewPageArgs::default();
    let mut paged = false;
    for (key, value) in form_urlencoded::parse(query.as_bytes()) {
        let field = match key.as_ref() {
            "paged" if value == "1" && !paged => {
                paged = true;
                continue;
            }
            "cursor" => &mut args.cursor,
            "info_hash" => &mut args.info_hash,
            "filter" => &mut args.filter,
            _ => return Err(invalid()),
        };
        if field.is_some() {
            return Err(invalid());
        }
        *field = Some(value.into_owned());
    }
    if !paged {
        return Err(invalid());
    }
    Ok(Some(args))
}

impl Api {
    pub(crate) fn new(engine: Arc<Engine>, host: Arc<dyn ApiHost>) -> Self {
        Self {
            engine,
            host,
            // The engine serializes metainfo writes. Acquire before spawning so aborted
            // requests cannot accumulate a backlog of detached export tasks.
            export_slots: Arc::new(Semaphore::new(1)),
        }
    }

    async fn checked_path(&self, path: PathBuf) -> Result<AuthorizedPath, ApiError> {
        let host = Arc::clone(&self.host);
        tokio::task::spawn_blocking(move || host.check_save_path(&path))
            .await
            .map_err(task_failed)?
            .map_err(|message| ApiError(StatusCode::FORBIDDEN, message))
    }

    async fn command<B>(&self, request: Request<B>) -> Result<Reply, ApiError>
    where
        B: Body,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let (parts, body) = request.into_parts();
        let name = parts
            .uri
            .path()
            .strip_prefix(COMMAND_PREFIX)
            .unwrap_or_default();
        let engine = &self.engine;
        let (limit, size_error) = match name {
            "confirm_file_selection" | "magnet_selection_summary" | "set_file_priorities" => {
                (MAX_SELECTION_BYTES, SELECTION_SIZE_ERROR)
            }
            _ => (MAX_JSON_BYTES, "JSON body exceeds 1 MiB."),
        };
        // Every allow-listed arm reads its own argument type directly from the request.
        macro_rules! args {
            () => {
                read_json_object(&parts.headers, body, limit, size_error, BODY_READ_TIMEOUT).await?
            };
        }
        macro_rules! run {
            ($op:ident) => {
                op_reply(ntops::$op(engine, args!()).await)?
            };
        }
        let reply = match name {
            "get_snapshot" => {
                json_reply(StatusCode::OK, ntops::get_snapshot(engine, args!()).await)
            }
            "get_detail" => run!(get_detail),
            "get_session_rate_history" => run!(get_session_rate_history),
            "get_torrent_settings" => run!(get_torrent_settings),
            "add_magnet" | "add_magnet_for_selection" => {
                let mut args: AddMagnetArgs = args!();
                let checked = self.checked_path(args.save_path).await?;
                args.save_path = checked.path;
                args.preallocation = args
                    .preallocation
                    .or_else(|| self.host.get_session_settings().preallocation);
                if name == "add_magnet_for_selection" {
                    op_reply(
                        ntops::add_magnet_for_selection(engine, args, Some(checked.scope)).await,
                    )?
                } else {
                    op_reply(
                        ntops::add_magnet_with_scope(engine, args, Some(checked.scope))
                            .await
                            .map(|_| ()),
                    )?
                }
            }
            "get_magnet_files" => run!(get_magnet_files),
            "magnet_selection_summary" => run!(magnet_selection_summary),
            "confirm_file_selection" => run!(confirm_file_selection),
            "cancel_file_selection" => run!(cancel_file_selection),
            "pause" => run!(pause),
            "resume" => run!(resume),
            "remove" => op_reply(
                ntops::remove_with(engine, args!(), |id, delete_files| {
                    self.host.remove_torrent(engine, id, delete_files)
                })
                .await,
            )?,
            "recheck" => run!(recheck),
            "force_reannounce" => run!(force_reannounce),
            "replace_trackers" => run!(replace_trackers),
            "move_storage" => {
                let mut args: MoveStorageArgs = args!();
                let checked = self.checked_path(args.save_path).await?;
                args.save_path = checked.path;
                op_reply(ntops::move_storage_with_scope(engine, args, Some(checked.scope)).await)?
            }
            "set_labels" => run!(set_labels),
            "set_sequential" => run!(set_sequential),
            "set_auto_managed" => run!(set_auto_managed),
            "queue_move" => run!(queue_move),
            "set_torrent_limits" => run!(set_torrent_limits),
            "set_seeding_goals" => run!(set_seeding_goals),
            "clear_seeding_goals" => run!(clear_seeding_goals),
            "set_file_priorities" => run!(set_file_priorities),
            "magnet_uri" => json_reply(StatusCode::OK, ntops::magnet_uri(engine, args!()).await),
            "get_session_settings" => {
                let _: SnapshotArgs = args!();
                let mut settings = self.host.get_session_settings();
                settings.network_interface_supported =
                    Some(nt_engine::NetworkInterface::is_supported());
                json_reply(StatusCode::OK, settings)
            }
            "get_network_interfaces" => {
                let _: SnapshotArgs = args!();
                let interfaces = tokio::task::spawn_blocking(nt_engine::network_interfaces)
                    .await
                    .map_err(task_failed)?
                    .map_err(|error| {
                        ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
                    })?;
                json_reply(StatusCode::OK, interfaces)
            }
            "set_session_settings" => {
                let mut settings: SessionSettings = args!();
                settings.allowed_dirs = None;
                settings.start_paused = None;
                settings.preallocation = None;
                settings.network_interface_supported = None;
                settings.network_interface_editable = None;
                if let Some(selection) = &settings.network_interface {
                    selection.validate().map_err(|error| {
                        ApiError(StatusCode::UNPROCESSABLE_ENTITY, error.to_string())
                    })?;
                }
                if settings.seed_ratio_limit.is_some_and(|ratio| ratio < 0.0) {
                    return Err(ApiError(
                        StatusCode::BAD_REQUEST,
                        "Invalid seed_ratio_limit.".into(),
                    ));
                }
                if let Some(path) = settings.download_dir.take() {
                    settings.download_dir = Some(self.checked_path(path).await?.path);
                }
                self.host
                    .set_session_settings(settings)
                    .await
                    .map_err(|message| ApiError(StatusCode::UNPROCESSABLE_ENTITY, message))?;
                json_reply(StatusCode::OK, ())
            }
            _ => return Err(ApiError(StatusCode::NOT_FOUND, "Unknown command.".into())),
        };
        Ok(reply)
    }

    async fn upload<B>(&self, request: Request<B>) -> Result<Reply, ApiError>
    where
        B: Body,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let (parts, body) = request.into_parts();
        let content_type = content_type(&parts.headers);
        let (bytes, checked, paused, preallocation, file_priorities, labels) =
            if content_type.is_some_and(|ty| ty.eq_ignore_ascii_case(TORRENT_CONTENT_TYPE)) {
                let args = UploadQuery::parse(parts.uri.query().unwrap_or_default())?;
                let checked = self.checked_path(args.save_path).await?;
                let bytes = torrent_body(&parts.headers, body).await?;
                (bytes, checked, args.paused, None, Vec::new(), args.labels)
            } else if content_type.is_some_and(|ty| ty.eq_ignore_ascii_case("application/json")) {
                if parts.uri.query().is_some_and(|query| !query.is_empty()) {
                    return Err(ApiError(
                        StatusCode::BAD_REQUEST,
                        "Send upload options in the JSON body.".into(),
                    ));
                }
                let args: UploadJson = read_json_object(
                    &parts.headers,
                    body,
                    MAX_TORRENT_BASE64_BYTES + MAX_SELECTION_BYTES,
                    "JSON torrent upload is too large.",
                    BODY_READ_TIMEOUT,
                )
                .await?;
                let checked = self.checked_path(args.save_path).await?;
                let (bytes, file_priorities) = ntops::prepare_torrent_upload(
                    decode_metainfo(&args.metainfo)?,
                    args.preview_info_hash,
                    args.file_priorities,
                    args.skip_default,
                    args.selection_rules,
                )
                .await?;
                (
                    bytes,
                    checked,
                    args.paused,
                    args.preallocation,
                    file_priorities,
                    args.labels,
                )
            } else {
                return Err(ApiError(
                    StatusCode::UNSUPPORTED_MEDIA_TYPE,
                    "Expected application/x-bittorrent or application/json.".into(),
                ));
            };
        let host = self.host.get_session_settings();
        let args = AddTorrentFileArgs {
            bytes,
            save_path: checked.path,
            paused: paused.or(host.start_paused).unwrap_or(false),
            preallocation: preallocation.or(host.preallocation),
            file_priorities,
            labels,
        };
        let added =
            ntops::add_torrent_file_with_scope(&self.engine, args, Some(checked.scope)).await?;
        Ok(json_reply(StatusCode::OK, added))
    }

    async fn download(&self, id: TorrentId) -> Result<Reply, ApiError> {
        let permit = Arc::clone(&self.export_slots)
            .acquire_owned()
            .await
            .map_err(|_| {
                ApiError(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Export unavailable.".into(),
                )
            })?;
        let engine = Arc::clone(&self.engine);
        // Dropping this request drops the JoinHandle. The export must keep running to clean
        // up its staging directory after the engine has written the file.
        let bytes = tokio::spawn(async move {
            let _permit = permit;
            ntops::save_torrent_bytes(&engine, TorrentArgs { id }).await
        })
        .await
        .map_err(task_failed)??;
        let mut reply = response(StatusCode::OK, Bytes::from(bytes));
        let headers = reply.headers_mut();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static(TORRENT_CONTENT_TYPE));
        let name = self
            .engine
            .snapshot()
            .torrents
            .get(&id)
            .map(|torrent| torrent.row.name.clone())
            .unwrap_or_default();
        let filename = HeaderValue::try_from(content_disposition(&name, id)).unwrap_or(
            HeaderValue::from_static("attachment; filename=\"download.torrent\""),
        );
        headers.insert(CONTENT_DISPOSITION, filename);
        Ok(reply)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UploadJson {
    metainfo: String,
    save_path: PathBuf,
    #[serde(default, deserialize_with = "deserialize_paused")]
    paused: Option<bool>,
    preallocation: Option<Preallocation>,
    #[serde(default)]
    file_priorities: Vec<(FileIndex, FilePriority)>,
    preview_info_hash: Option<String>,
    skip_default: Option<ntops::SkipDefaultSelection>,
    selection_rules: Option<ntops::PreviewSelectionRules>,
    #[serde(default)]
    labels: Vec<String>,
}

// Omission inherits the host default; a supplied value must still be a boolean.
fn deserialize_paused<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<bool>, D::Error> {
    bool::deserialize(deserializer).map(Some)
}

fn decode_metainfo(encoded: &str) -> Result<Vec<u8>, ApiError> {
    let too_large = || ApiError(StatusCode::PAYLOAD_TOO_LARGE, TORRENT_SIZE_ERROR.into());
    if encoded.len() > MAX_TORRENT_BASE64_BYTES {
        return Err(too_large());
    }
    let bytes = STANDARD
        .decode(encoded)
        .map_err(|_| ApiError(StatusCode::BAD_REQUEST, "Invalid base64 metainfo.".into()))?;
    if bytes.len() > MAX_TORRENT_BYTES {
        return Err(too_large());
    }
    Ok(bytes)
}

struct UploadQuery {
    save_path: PathBuf,
    paused: Option<bool>,
    labels: Vec<String>,
}

impl UploadQuery {
    fn parse(query: &str) -> Result<Self, ApiError> {
        let mut save_path = None;
        let mut paused = None;
        let mut labels = None;
        for (key, value) in form_urlencoded::parse(query.as_bytes()) {
            match key.as_ref() {
                "save_path" if save_path.is_none() => {
                    save_path = Some(PathBuf::from(value.as_ref()))
                }
                "paused" if paused.is_none() => {
                    paused = Some(value.parse().map_err(|_| {
                        ApiError(StatusCode::BAD_REQUEST, "Invalid paused value.".into())
                    })?)
                }
                "labels" if labels.is_none() => {
                    labels = Some(
                        value
                            .split(',')
                            .map(str::trim)
                            .filter(|label| !label.is_empty())
                            .map(str::to_owned)
                            .collect(),
                    )
                }
                _ => {
                    return Err(ApiError(
                        StatusCode::BAD_REQUEST,
                        "Invalid upload query.".into(),
                    ));
                }
            }
        }
        Ok(Self {
            save_path: save_path
                .ok_or_else(|| ApiError(StatusCode::BAD_REQUEST, "Missing save_path.".into()))?,
            paused,
            labels: labels.unwrap_or_default(),
        })
    }
}

/// Builds an RFC 6266 `attachment` disposition for a `.torrent` named after the torrent.
///
/// The plain `filename` is an ASCII fallback: every character outside printable ASCII, and the
/// quote, backslash, `;` and `%` that could end or confuse the parameter, becomes `_`. The
/// `filename*` parameter carries the full name, percent-encoded as UTF-8 (RFC 5987), so the output
/// is always a valid header value no matter what the torrent calls itself.
fn content_disposition(name: &str, id: TorrentId) -> String {
    let name = name.trim();
    let stem = name
        .strip_suffix(".torrent")
        .or_else(|| name.strip_suffix(".TORRENT"))
        .unwrap_or(name);
    let full = if stem.trim().is_empty() {
        format!("torrent-{}.torrent", id.0)
    } else {
        format!("{stem}.torrent")
    };
    let ascii: String = full
        .chars()
        .map(|c| {
            if c.is_ascii_graphic() || c == ' ' {
                if matches!(c, '"' | '\\' | ';' | '%') {
                    '_'
                } else {
                    c
                }
            } else {
                '_'
            }
        })
        .collect();
    let mut encoded = String::with_capacity(full.len() * 3);
    for byte in full.bytes() {
        if byte.is_ascii_alphanumeric()
            || matches!(
                byte,
                b'!' | b'#' | b'$' | b'&' | b'+' | b'-' | b'.' | b'^' | b'_' | b'`' | b'|' | b'~'
            )
        {
            encoded.push(char::from(byte));
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    format!("attachment; filename=\"{ascii}\"; filename*=UTF-8''{encoded}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn disposition(name: &str) -> String {
        content_disposition(name, TorrentId(7))
    }

    #[test]
    fn plain_name_gets_both_parameters() {
        assert_eq!(
            disposition("ubuntu-24.04"),
            "attachment; filename=\"ubuntu-24.04.torrent\"; filename*=UTF-8''ubuntu-24.04.torrent"
        );
    }

    #[test]
    fn spaces_are_kept_in_the_fallback_and_encoded_in_the_extended_form() {
        assert_eq!(
            disposition("My Linux ISO"),
            "attachment; filename=\"My Linux ISO.torrent\"; filename*=UTF-8''My%20Linux%20ISO.torrent"
        );
    }

    #[test]
    fn existing_torrent_suffix_is_not_doubled() {
        assert_eq!(
            disposition("a.torrent"),
            "attachment; filename=\"a.torrent\"; filename*=UTF-8''a.torrent"
        );
    }

    #[test]
    fn empty_names_fall_back_to_the_id() {
        for name in ["", "   ", ".torrent"] {
            assert_eq!(
                disposition(name),
                "attachment; filename=\"torrent-7.torrent\"; filename*=UTF-8''torrent-7.torrent",
                "{name:?}"
            );
        }
    }

    #[test]
    fn non_ascii_is_replaced_in_the_fallback_and_percent_encoded() {
        let value = disposition("Árvíztűrő tükörfúrógép");
        assert!(
            value.starts_with("attachment; filename=\"_rv_zt_r_ t_k_rf_r_g_p.torrent\"; "),
            "{value}"
        );
        assert!(
            value.ends_with("filename*=UTF-8''%C3%81rv%C3%ADzt%C5%B1r%C5%91%20t%C3%BCk%C3%B6rf%C3%BAr%C3%B3g%C3%A9p.torrent"),
            "{value}"
        );
        assert!(value.is_ascii());
    }

    #[test]
    fn quotes_backslashes_semicolons_and_percent_cannot_break_the_header() {
        let value = disposition("a\"b\\c;d%e");
        assert_eq!(
            value,
            "attachment; filename=\"a_b_c_d_e.torrent\"; filename*=UTF-8''a%22b%5Cc%3Bd%25e.torrent"
        );
    }

    #[test]
    fn header_injection_attempts_are_neutralised() {
        let attempts = [
            "x\r\nSet-Cookie: evil=1",
            "x\nX-Evil: 1",
            "x\r\n\r\n<script>",
            "x\"; filename=\"evil.exe",
            "x\u{0}y\u{7f}z",
            "x\u{2028}y",
        ];
        for attempt in attempts {
            let value = disposition(attempt);
            assert!(
                HeaderValue::try_from(value.as_str()).is_ok(),
                "not a valid header value: {value:?}"
            );
            assert!(
                value.chars().all(|c| c.is_ascii_graphic() || c == ' '),
                "{value:?}"
            );
            let fallback = value
                .strip_prefix("attachment; filename=\"")
                .and_then(|rest| rest.split_once("\"; filename*=UTF-8''"))
                .map(|(fallback, _)| fallback)
                .unwrap_or_else(|| panic!("unexpected shape: {value:?}"));
            assert!(
                !fallback.contains(['"', '\\', ';', '\r', '\n']),
                "{value:?}"
            );
        }
    }
}
