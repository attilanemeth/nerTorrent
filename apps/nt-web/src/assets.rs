use hyper::body::Bytes;
use hyper::header::{CACHE_CONTROL, CONTENT_TYPE, ETAG, HeaderValue, IF_NONE_MATCH};
use hyper::{HeaderMap, StatusCode};

use crate::{Reply, response};

pub(crate) struct Asset {
    path: &'static str,
    content_type: &'static str,
    bytes: &'static [u8],
    etag: [u8; 18],
}

impl Asset {
    const fn new(path: &'static str, content_type: &'static str, bytes: &'static [u8]) -> Self {
        Self {
            path,
            content_type,
            bytes,
            etag: entity_tag(bytes),
        }
    }

    pub(crate) fn serve(&'static self, headers: &HeaderMap) -> Reply {
        let etag = HeaderValue::from_static(
            std::str::from_utf8(&self.etag).expect("ETag is ASCII hexadecimal inside quotes"),
        );
        let matched = headers
            .get_all(IF_NONE_MATCH)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|list| list.split(','))
            .map(str::trim)
            .any(|tag| {
                tag == "*" || tag.strip_prefix("W/").unwrap_or(tag).as_bytes() == etag.as_bytes()
            });
        let mut reply = if matched {
            response(StatusCode::NOT_MODIFIED, Bytes::new())
        } else {
            response(StatusCode::OK, Bytes::from_static(self.bytes))
        };
        let headers = reply.headers_mut();
        headers.insert(ETAG, etag);
        headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        if !matched {
            headers.insert(CONTENT_TYPE, HeaderValue::from_static(self.content_type));
        }
        reply
    }
}

// FNV-1a computes a stable cache validator at compile time from the exact embedded bytes.
const fn entity_tag(bytes: &[u8]) -> [u8; 18] {
    let mut hash = 0xcbf29ce484222325_u64;
    let mut i = 0;
    while i < bytes.len() {
        hash = (hash ^ bytes[i] as u64).wrapping_mul(0x100000001b3);
        i += 1;
    }
    let mut tag = *b"\"0000000000000000\"";
    let mut digit = 16;
    while digit > 0 {
        tag[digit] = b"0123456789abcdef"[(hash & 0xf) as usize];
        hash >>= 4;
        digit -= 1;
    }
    tag
}

macro_rules! ui_asset {
    ($file:literal, $content_type:expr) => {
        Asset::new(
            concat!("/", $file),
            $content_type,
            include_bytes!(concat!("../../../ui/", $file)),
        )
    };
}

const HTML: &str = "text/html; charset=utf-8";
const JS: &str = "text/javascript; charset=utf-8";
static UI: &[Asset] = &[
    ui_asset!("index.html", HTML),
    ui_asset!("login.html", HTML),
    ui_asset!("style.css", "text/css; charset=utf-8"),
    ui_asset!("add-file-tree.js", JS),
    ui_asset!("add-links.js", JS),
    ui_asset!("add-links-sheet.js", JS),
    ui_asset!("suspicious-files.js", JS),
    ui_asset!("preview-pagination.js", JS),
    ui_asset!("add-magnet.js", JS),
    ui_asset!("api.js", JS),
    ui_asset!("detail-files.js", JS),
    ui_asset!("detail-pieces.js", JS),
    ui_asset!("detail-speed.js", JS),
    ui_asset!("detail.js", JS),
    ui_asset!("diff.js", JS),
    ui_asset!("file-browser.js", JS),
    ui_asset!("file-selection.js", JS),
    ui_asset!("filter.js", JS),
    ui_asset!("grid.js", JS),
    ui_asset!("icons.js", JS),
    ui_asset!("label-defaults.js", JS),
    ui_asset!("layout.js", JS),
    ui_asset!("login.js", JS),
    ui_asset!("longpress.js", JS),
    ui_asset!("main.js", JS),
    ui_asset!("menu.js", JS),
    ui_asset!("network-interface.js", JS),
    ui_asset!("playback.js", JS),
    ui_asset!("proxy.js", JS),
    ui_asset!("release-notice.js", JS),
    ui_asset!("remote.js", JS),
    ui_asset!("sheets.js", JS),
    ui_asset!("speed-limits.js", JS),
    ui_asset!("torrent-columns.js", JS),
    ui_asset!("torrent-header.js", JS),
    ui_asset!("torrent-list-prefs.js", JS),
    ui_asset!("torrent-row.js", JS),
    ui_asset!("tracker-editor.js", JS),
    ui_asset!("transport-http.js", JS),
    ui_asset!("update-state.js", JS),
    ui_asset!("updates.js", JS),
    ui_asset!("util.js", JS),
    ui_asset!("webprefs.js", JS),
];
static FAVICON: Asset = Asset::new(
    "/favicon.ico",
    "image/png",
    include_bytes!("../../nertorrent-desktop/icons/32x32.png"),
);

pub(crate) fn find(path: &str) -> Option<&'static Asset> {
    let path = match path {
        "/" => "/index.html",
        "/login" => "/login.html",
        "/favicon.ico" => return Some(&FAVICON),
        path => path,
    };
    UI.iter().find(|asset| asset.path == path)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::collections::BTreeSet;
    use std::fs;
    use std::path::Path;

    use super::*;

    fn list(dir: &Path, relative: &str, files: &mut BTreeSet<String>) {
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = format!("{relative}/{}", entry.file_name().to_str().unwrap());
            if path == "/tests" && entry.file_type().unwrap().is_dir() {
                continue;
            }
            if entry.file_type().unwrap().is_dir() {
                list(&entry.path(), &path, files);
            } else {
                files.insert(path);
            }
        }
    }

    #[test]
    fn embeds_every_ui_file_except_tests() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../ui");
        let mut files = BTreeSet::new();
        list(&root, "", &mut files);
        let embedded: BTreeSet<_> = UI.iter().map(|asset| asset.path.to_owned()).collect();
        assert_eq!(embedded, files);
        assert_eq!(embedded.len(), UI.len());
        for asset in UI {
            assert_eq!(fs::read(root.join(&asset.path[1..])).unwrap(), asset.bytes);
        }
    }

    #[test]
    fn changing_asset_bytes_changes_its_etag() {
        static A: Asset = Asset::new("/x", HTML, b"one");
        static B: Asset = Asset::new("/x", HTML, b"two");
        let headers = HeaderMap::new();
        assert_ne!(
            A.serve(&headers).headers()[ETAG],
            B.serve(&headers).headers()[ETAG]
        );
    }
}
