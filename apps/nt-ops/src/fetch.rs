//! Fetches metainfo without adding it to the session.

use std::cell::Cell;
use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use nt_api::command::{CommandError, CommandErrorCode, FetchedMetainfo, MetainfoUrl};
use nt_engine::Engine;
use nt_metainfo::Metainfo;
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;
use url::{SyntaxViolation, Url};

use crate::{Error, Result};

const MAX_URL_BYTES: usize = 8 * 1024;
// Match the engine's budget of two maximum-size fetches and bound the work to encode them.
static FETCH_SLOTS: Semaphore = Semaphore::const_new(2);

/// A URL and optional authentication cookie. Both may contain secrets.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FetchTorrentUrlArgs {
    /// HTTP(S) URL of the torrent.
    pub url: String,
    /// Cookie header value for the original origin.
    pub cookie: Option<String>,
}

impl fmt::Debug for FetchTorrentUrlArgs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FetchTorrentUrlArgs")
            .finish_non_exhaustive()
    }
}

/// Validated metainfo for the preview and add flow.
#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FetchedTorrent {
    /// A torrent file returned by the server.
    Torrent {
        /// Original torrent bytes as standard padded base64.
        metainfo: String,
        /// Display name from the metainfo.
        name: String,
    },
    /// A redirect to a magnet URI.
    Magnet {
        /// Validated magnet URI, including its query parameters.
        uri: String,
    },
}

impl fmt::Debug for FetchedTorrent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let variant = match self {
            Self::Torrent { .. } => "Torrent",
            Self::Magnet { .. } => "Magnet",
        };
        f.debug_struct(variant).finish_non_exhaustive()
    }
}

/// Fetches a torrent file or magnet redirect using the engine's network settings.
pub async fn fetch_torrent_url(
    engine: &Engine,
    args: FetchTorrentUrlArgs,
) -> Result<FetchedTorrent> {
    let request = metainfo_url(args)?;
    let permit = FETCH_SLOTS
        .try_acquire()
        .map_err(|_| Error::new("Torrent downloads are busy. Try again."))?;
    match engine.fetch_metainfo(request).await.map_err(fetch_error)? {
        FetchedMetainfo::Torrent(bytes) => tokio::task::spawn_blocking(move || {
            let _permit = permit;
            torrent_reply(bytes)
        })
        .await
        .map_err(|_| Error::new("Could not read the downloaded torrent."))?,
        FetchedMetainfo::Magnet(uri) => Ok(FetchedTorrent::Magnet { uri }),
    }
}

fn metainfo_url(args: FetchTorrentUrlArgs) -> Result<MetainfoUrl> {
    if args.url.len() > MAX_URL_BYTES {
        return Err(Error::new("Torrent URL exceeds 8 KiB."));
    }
    // The parser normalizes away empty userinfo, so also check its syntax event.
    let has_userinfo = Cell::new(false);
    let url = Url::options()
        .syntax_violation_callback(Some(&|violation| {
            if violation == SyntaxViolation::EmbeddedCredentials {
                has_userinfo.set(true);
            }
        }))
        .parse(&args.url)
        .map_err(|_| Error::new("Invalid torrent URL."))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(Error::new("Torrent URL must use HTTP or HTTPS."));
    }
    if has_userinfo.get() {
        return Err(Error::new(
            "Torrent URL must not contain embedded credentials.",
        ));
    }
    let mut request = MetainfoUrl::new(args.url);
    request.cookie = args.cookie;
    Ok(request)
}

fn fetch_error(error: CommandError) -> Error {
    let mut error = Error::from(error);
    if error.code == Some(CommandErrorCode::Network) {
        error.message = format!("Could not download the torrent: {}", error.message);
    }
    error
}

fn torrent_reply(bytes: Vec<u8>) -> Result<FetchedTorrent> {
    // The engine has validated the document. Read its display name on the blocking worker.
    let name = Metainfo::from_bytes(&bytes)
        .map_err(|_| Error::new("Response contains invalid torrent metainfo."))?
        .name;
    Ok(FetchedTorrent::Torrent {
        metainfo: STANDARD.encode(bytes),
        name,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_url_before_fetching() {
        for (url, expected) in [
            ("/file.torrent", "Invalid torrent URL."),
            (
                "ftp://example.com/a.torrent",
                "Torrent URL must use HTTP or HTTPS.",
            ),
            (
                "magnet:?xt=urn:btih:example",
                "Torrent URL must use HTTP or HTTPS.",
            ),
            (
                "https://user:secret@example.com",
                "Torrent URL must not contain embedded credentials.",
            ),
            (
                "https://:secret@example.com",
                "Torrent URL must not contain embedded credentials.",
            ),
            (
                "https://@example.com",
                "Torrent URL must not contain embedded credentials.",
            ),
        ] {
            let error = metainfo_url(FetchTorrentUrlArgs {
                url: url.into(),
                cookie: None,
            })
            .expect_err("invalid URL");
            assert_eq!(error.message, expected);
        }

        let prefix = "https://example.com/a.torrent?token=private@";
        let url = format!("{prefix}{}", "x".repeat(MAX_URL_BYTES - prefix.len()));
        let args = FetchTorrentUrlArgs {
            url: url.clone(),
            cookie: Some("session=private".into()),
        };
        let request = metainfo_url(args).expect("8 KiB URL");
        assert_eq!(request.url, url);
        assert_eq!(request.cookie.as_deref(), Some("session=private"));

        let error = metainfo_url(FetchTorrentUrlArgs {
            url: url + "x",
            cookie: None,
        })
        .expect_err("oversized URL");
        assert_eq!(error.message, "Torrent URL exceeds 8 KiB.");
    }

    #[test]
    fn download_error_preserves_code_and_uses_the_engine_reason() {
        let error = fetch_error(CommandError {
            code: CommandErrorCode::Network,
            message: "destination blocked by address policy".into(),
            existing_id: None,
        });
        assert_eq!(
            error.message,
            "Could not download the torrent: destination blocked by address policy"
        );
        assert_eq!(error.code, Some(CommandErrorCode::Network));
        assert_eq!(error.existing_id, None);
    }

    #[test]
    fn serializes_base64_torrent_bytes_with_the_metainfo_name() {
        let bytes = b"d4:infod6:lengthi1e4:name8:tiny.txt12:piece lengthi16384e6:pieces20:abcdefghijklmnopqrstee";
        let torrent = torrent_reply(bytes.to_vec()).expect("valid torrent");
        assert_eq!(
            serde_json::to_value(torrent).expect("serialize torrent"),
            serde_json::json!({
                "kind": "torrent", "metainfo": STANDARD.encode(bytes), "name": "tiny.txt"
            })
        );
    }
}
