//! The authenticated native command API and metainfo transfers.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use hyper::body::{Body, Bytes};
use hyper::header::{CONTENT_DISPOSITION, CONTENT_TYPE, HeaderValue};
use hyper::{Method, Request, StatusCode};
use nt_api::TorrentId;
use nt_engine::Engine;
use ntops::{AddMagnetArgs, AddTorrentFileArgs, MoveStorageArgs, SnapshotArgs, TorrentArgs};
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;
use url::form_urlencoded;

use crate::request::{
    BODY_READ_TIMEOUT, MAX_JSON_BYTES, ReadError, read_body, read_json_object, unique_header,
};
use crate::{Reply, error, json_reply, response};

const TORRENT_CONTENT_TYPE: &str = "application/x-bittorrent";
pub(crate) const MAX_TORRENT_BYTES: usize = 32 * 1024 * 1024;
const COMMAND_PREFIX: &str = "/api/v1/cmd/";

/// Live session settings. A read returns every value. On update, omitted and null
/// fields leave the corresponding settings unchanged.
#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SessionSettings {
    /// Default directory for new downloads.
    pub download_dir: Option<PathBuf>,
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
}

pub(crate) struct Api {
    engine: Arc<Engine>,
    host: Arc<dyn ApiHost>,
    export_slots: Arc<Semaphore>,
}

pub(crate) enum Route {
    Command,
    Upload,
    Download(TorrentId),
}

impl Route {
    pub(crate) fn find(path: &str) -> Option<Self> {
        const TORRENTS: &str = "/api/v1/torrents";
        if path == TORRENTS {
            return Some(Self::Upload);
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
            Self::Command | Self::Upload => Method::POST,
            Self::Download(_) => Method::GET,
        }
    }

    pub(crate) async fn handle<B>(self, api: Option<&Api>, request: Request<B>) -> Reply
    where
        B: Body,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let Some(api) = api else {
            return error(StatusCode::NOT_FOUND, "API unavailable.");
        };
        let result = match self {
            Self::Command => api.command(request).await,
            Self::Upload => api.upload(request).await,
            Self::Download(id) => api.download(id).await,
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
        // Every allow-listed arm reads its own argument type directly from the request.
        macro_rules! args {
            () => {
                read_json_object(
                    &parts.headers,
                    body,
                    MAX_JSON_BYTES,
                    "JSON body exceeds 1 MiB.",
                    BODY_READ_TIMEOUT,
                )
                .await?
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
            "get_torrent_settings" => run!(get_torrent_settings),
            "add_magnet" => {
                let mut args: AddMagnetArgs = args!();
                let checked = self.checked_path(args.save_path).await?;
                args.save_path = checked.path;
                op_reply(ntops::add_magnet_with_scope(engine, args, Some(checked.scope)).await)?
            }
            "pause" => run!(pause),
            "resume" => run!(resume),
            "remove" => run!(remove),
            "recheck" => run!(recheck),
            "force_reannounce" => run!(force_reannounce),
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
                json_reply(StatusCode::OK, self.host.get_session_settings())
            }
            "set_session_settings" => {
                let mut settings: SessionSettings = args!();
                settings.allowed_dirs = None;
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
        if !unique_header(&parts.headers, CONTENT_TYPE).is_ok_and(|content_type| {
            content_type
                .is_some_and(|value| value.trim().eq_ignore_ascii_case(TORRENT_CONTENT_TYPE))
        }) {
            return Err(ApiError(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "Expected application/x-bittorrent.".into(),
            ));
        }
        let args = UploadQuery::parse(parts.uri.query().unwrap_or_default())?;
        let save_path = self.checked_path(args.save_path).await?;
        let bytes = read_body(
            &parts.headers,
            body,
            MAX_TORRENT_BYTES,
            "Torrent body exceeds 32 MiB.",
            BODY_READ_TIMEOUT,
        )
        .await?;
        let added = ntops::add_torrent_file_with_scope(
            &self.engine,
            AddTorrentFileArgs {
                bytes,
                save_path: save_path.path,
                paused: args.paused,
                preallocation: None,
                labels: args.labels,
            },
            Some(save_path.scope),
        )
        .await?;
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

struct UploadQuery {
    save_path: PathBuf,
    paused: bool,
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
            paused: paused.unwrap_or_default(),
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
