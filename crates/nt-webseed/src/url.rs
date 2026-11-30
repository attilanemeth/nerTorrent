//! Build BEP 19 request URLs from the original metainfo path bytes.

use std::fmt;

use nt_bencode::{DecodeLimits, Decoder, MAX_DEPTH};
use nt_metainfo::Metainfo;
use thiserror::Error;
use url::Url;

/// A web seed URL or torrent path could not be used for HTTP.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum UrlError {
    #[error("invalid HTTP(S) web seed URL")]
    InvalidSeed,
    #[error("a multi-file web seed URL must end its path with a slash")]
    DirectoryRequired,
    #[error("invalid web seed path component")]
    InvalidComponent,
    #[error("could not read original paths from metainfo")]
    InvalidMetainfo,
    #[error("file has no web seed URL")]
    UnavailableFile,
}

/// One HTTP(S) URL from the torrent's `url-list` or `httpseeds`.
#[derive(Clone)]
pub struct SeedUrl(Url);

impl fmt::Debug for SeedUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SeedUrl").finish_non_exhaustive()
    }
}

impl SeedUrl {
    /// Parses a base URL. User information is rejected and fragments are discarded.
    pub fn parse(input: &str) -> Result<Self, UrlError> {
        let mut url = Url::parse(input).map_err(|_| UrlError::InvalidSeed)?;
        if !is_http_url(&url) {
            return Err(UrlError::InvalidSeed);
        }
        url.set_fragment(None);
        Ok(Self(url))
    }

    pub(crate) fn as_url(&self) -> &Url {
        &self.0
    }

    /// Applies the trailing-slash rule to raw path bytes. An empty `path` denotes a single
    /// file. Appending the path preserves the query as parsed by `url::Url`.
    pub fn file_url(&self, name: &[u8], path: &[&[u8]]) -> Result<Url, UrlError> {
        let mut encoded_name = String::new();
        append_component(&mut encoded_name, name)?;
        let encoded_path = encode_path(path.iter().copied().map(Ok))?;
        self.with_path(&encoded_name, &encoded_path)
    }

    fn with_path(&self, name: &str, path: &str) -> Result<Url, UrlError> {
        let mut url = self.0.clone();
        if self.0.path().ends_with('/') {
            let mut full_path = self.0.path().to_owned();
            full_path.push_str(name);
            full_path.push_str(path);
            url.set_path(&full_path);
        } else if !path.is_empty() {
            return Err(UrlError::DirectoryRequired);
        }
        Ok(url)
    }
}

/// Encoded torrent paths shared by every seed of this torrent. Prepare once alongside
/// the planner before scheduling requests.
#[derive(Debug)]
pub struct TorrentPaths {
    name: String,
    files: Vec<Option<String>>,
}

impl TorrentPaths {
    /// Reads the original names from parsed metainfo, without applying the local filesystem
    /// name substitutions. For v1 and hybrid torrents, UTF-8 alternate fields have the same
    /// precedence as in `nt-metainfo`.
    pub fn from_metainfo(metainfo: &Metainfo) -> Result<Self, UrlError> {
        let raw = metainfo.raw_info();
        let limits = DecodeLimits {
            max_input_len: raw.len(),
            max_string_len: raw.len(),
            max_list_items: raw.len(),
            max_dict_entries: raw.len(),
            max_values: raw.len(),
        };
        // Metainfo already validated this dictionary. Reuse the existing bencode decoder
        // to read v1 fields and the root name without lossy UTF-8 conversion.
        let value = Decoder {
            max_depth: MAX_DEPTH,
        }
        .decode_with_limits(raw, limits)
        .map_err(|_| UrlError::InvalidMetainfo)?;
        let info = value.as_dict().ok_or(UrlError::InvalidMetainfo)?;
        let name = info
            .get_bytes(b"name.utf-8")
            .or_else(|| info.get_bytes(b"name"))
            .ok_or(UrlError::InvalidMetainfo)?;
        let mut encoded_name = String::new();
        append_component(&mut encoded_name, name)?;

        let has_v1 = metainfo.info_hash.v1().is_some();
        let v1_files = has_v1.then(|| info.get_list(b"files")).flatten();
        let single_file = if has_v1 {
            v1_files.is_none()
        } else {
            // Match the engine's v2 single-file convention using the original bytes.
            metainfo.files.len() == 1
                && metainfo
                    .v2_file_tree_path(0)
                    .is_some_and(|path| path.eq(std::iter::once(name)))
        };
        let files = metainfo
            .files
            .iter()
            .enumerate()
            .map(|(index, file)| {
                if file.pad {
                    return Ok(None);
                }
                if single_file {
                    return Ok(Some(String::new()));
                }
                let path = if let Some(files) = v1_files {
                    let file = files
                        .items()
                        .get(index)
                        .and_then(nt_bencode::Value::as_dict)
                        .ok_or(UrlError::InvalidMetainfo)?;
                    let path = file
                        .get_list(b"path.utf-8")
                        .or_else(|| file.get_list(b"path"))
                        .ok_or(UrlError::InvalidMetainfo)?;
                    encode_path(
                        path.iter()
                            .map(|item| item.as_bytes().ok_or(UrlError::InvalidMetainfo)),
                    )?
                } else {
                    let path = metainfo
                        .v2_file_tree_path(index)
                        .ok_or(UrlError::InvalidMetainfo)?;
                    encode_path(path.map(Ok))?
                };
                Ok(Some(path))
            })
            .collect::<Result<Vec<_>, UrlError>>()?;
        Ok(Self {
            name: encoded_name,
            files,
        })
    }

    /// Resolves a real file by its original metainfo index.
    pub fn file_url(&self, seed: &SeedUrl, file_index: usize) -> Result<Url, UrlError> {
        let path = self
            .files
            .get(file_index)
            .and_then(Option::as_deref)
            .ok_or(UrlError::UnavailableFile)?;
        seed.with_path(&self.name, path)
    }
}

pub(crate) fn is_http_url(url: &Url) -> bool {
    matches!(url.scheme(), "http" | "https")
        && url.has_host()
        && url.username().is_empty()
        && url.password().is_none()
}

fn encode_path<'a>(
    path: impl IntoIterator<Item = Result<&'a [u8], UrlError>>,
) -> Result<String, UrlError> {
    let mut encoded = String::new();
    for component in path {
        encoded.push('/');
        append_component(&mut encoded, component?)?;
    }
    Ok(encoded)
}

fn append_component(output: &mut String, component: &[u8]) -> Result<(), UrlError> {
    if matches!(component, b"" | b"." | b"..") {
        return Err(UrlError::InvalidComponent);
    }
    append_percent_encoded(output, component);
    Ok(())
}

pub(crate) fn append_percent_encoded(output: &mut String, bytes: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for &byte in bytes {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            output.push(char::from(byte));
        } else {
            output.push('%');
            output.push(char::from(HEX[usize::from(byte >> 4)]));
            output.push(char::from(HEX[usize::from(byte & 0xf)]));
        }
    }
}

#[cfg(test)]
mod tests;
