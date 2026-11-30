use std::collections::BTreeMap;
use std::path::Path;

use nt_metainfo::path::is_sanitized_component;

// The crate has no other on-disk ownership format. Version 1 uses a flat
// length-prefixed record so parsing needs no recursive or temporary tree.
const HEADER: &[u8; 5] = b"NTOL\x01";
const MAX_ENTRIES: usize = 100_000;
const MAX_PATH_BYTES: usize = 32 * 1024;
const ENTRY_PREFIX_BYTES: usize = 4; // Two u16 string lengths.
const HEADER_BYTES: usize = HEADER.len() + 4; // Followed by a u32 count.

/// Persistable ownership of BEP 47 links in one bound storage layout.
///
/// Paths use UTF-8 and forward slashes on all platforms. Link paths are relative
/// to the save directory and targets are relative to their link's parent.
/// Import validates the record against the layout and disk before using it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnedLinks {
    entries: BTreeMap<String, String>,
    encoded_len: usize,
}

/// An ownership record could not be encoded or decoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum OwnedLinksError {
    /// The record exceeded a size, path length or entry count limit.
    #[error("owned links record exceeds its limits")]
    Limit,
    /// The header, entry count, path or encoding was malformed.
    #[error("malformed owned links record")]
    Malformed,
    /// The record uses a format version other than the supported version.
    #[error("unsupported owned links record version")]
    Version,
}

impl Default for OwnedLinks {
    fn default() -> Self {
        Self {
            entries: BTreeMap::new(),
            encoded_len: HEADER_BYTES,
        }
    }
}

impl OwnedLinks {
    /// Maximum size of an encoded record, including its header.
    pub const MAX_BYTES: usize = 16 * 1024 * 1024;

    /// Link paths and their relative targets in the record's portable spelling.
    pub fn entries(&self) -> impl ExactSizeIterator<Item = (&str, &str)> {
        self.entries
            .iter()
            .map(|(path, target)| (path.as_str(), target.as_str()))
    }

    /// Encode version 1. The magic and version are followed by a little-endian
    /// u32 entry count and entries sorted by link path. Each entry contains two
    /// strings, each prefixed by its little-endian u16 byte length.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(self.encoded_len);
        bytes.extend_from_slice(HEADER);
        bytes.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        for (path, target) in self.entries() {
            for field in [path, target] {
                bytes.extend_from_slice(&(field.len() as u16).to_le_bytes());
                bytes.extend_from_slice(field.as_bytes());
            }
        }
        bytes
    }

    /// Decode a bounded record from untrusted bytes.
    ///
    /// # Errors
    /// Rejects unsupported versions, oversized records, invalid paths,
    /// duplicate or unsorted entries, truncation and trailing data.
    pub fn decode(bytes: &[u8]) -> Result<Self, OwnedLinksError> {
        if bytes.len() > Self::MAX_BYTES {
            return Err(OwnedLinksError::Limit);
        }
        let (header, body) = bytes
            .split_first_chunk::<5>()
            .ok_or(OwnedLinksError::Malformed)?;
        if header[..4] != HEADER[..4] {
            return Err(OwnedLinksError::Malformed);
        }
        if header != HEADER {
            return Err(OwnedLinksError::Version);
        }
        let (count, mut fields) = body
            .split_first_chunk::<4>()
            .ok_or(OwnedLinksError::Malformed)?;
        let count = u32::from_le_bytes(*count) as usize;
        if count > MAX_ENTRIES {
            return Err(OwnedLinksError::Limit);
        }
        if count > fields.len() / (ENTRY_PREFIX_BYTES + 2) {
            return Err(OwnedLinksError::Malformed);
        }
        let mut record = Self::default();
        let mut previous = "";
        for _ in 0..count {
            let path = read_field(&mut fields)?;
            let target = read_field(&mut fields)?;
            if path <= previous {
                return Err(OwnedLinksError::Malformed);
            }
            record.insert(path, target)?;
            previous = path;
        }
        if !fields.is_empty() {
            return Err(OwnedLinksError::Malformed);
        }
        Ok(record)
    }

    /// Decode untrusted bytes, treating any unreadable record (corrupt,
    /// truncated, oversized or an unknown version) as owning nothing. Pass the
    /// result to `import_owned_links` so a bad record owns nothing and never
    /// adopts matching links.
    #[must_use]
    pub fn decode_or_empty(bytes: &[u8]) -> Self {
        Self::decode(bytes).unwrap_or_default()
    }

    pub(super) fn target(&self, path: &str) -> Option<&str> {
        self.entries.get(path).map(String::as_str)
    }

    pub(super) fn insert(&mut self, path: &str, target: &str) -> Result<(), OwnedLinksError> {
        if path.len() > MAX_PATH_BYTES
            || target.len() > MAX_PATH_BYTES
            || self.entries.len() == MAX_ENTRIES
        {
            return Err(OwnedLinksError::Limit);
        }
        let encoded_len = self.encoded_len + ENTRY_PREFIX_BYTES + path.len() + target.len();
        if encoded_len > Self::MAX_BYTES {
            return Err(OwnedLinksError::Limit);
        }
        let depth = path.bytes().filter(|&byte| byte == b'/').count();
        if !path.split('/').all(is_sanitized_component) || !valid_target(target, depth) {
            return Err(OwnedLinksError::Malformed);
        }
        match self.entries.entry(path.to_owned()) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(target.to_owned());
                self.encoded_len = encoded_len;
                Ok(())
            }
            std::collections::btree_map::Entry::Occupied(_) => Err(OwnedLinksError::Malformed),
        }
    }
}

fn valid_target(target: &str, depth: usize) -> bool {
    if target == "." {
        return depth > 0;
    }
    let mut parts = target.split('/').peekable();
    let mut parents = 0;
    while parts.next_if_eq(&"..").is_some() {
        parents += 1;
    }
    if parts.peek().is_none() {
        return parents < depth;
    }
    parents <= depth && parts.all(is_sanitized_component)
}

fn read_field<'a>(bytes: &mut &'a [u8]) -> Result<&'a str, OwnedLinksError> {
    let (length, rest) = bytes
        .split_first_chunk::<2>()
        .ok_or(OwnedLinksError::Malformed)?;
    let length = usize::from(u16::from_le_bytes(*length));
    if length > MAX_PATH_BYTES {
        return Err(OwnedLinksError::Limit);
    }
    let (value, rest) = rest
        .split_at_checked(length)
        .ok_or(OwnedLinksError::Malformed)?;
    *bytes = rest;
    std::str::from_utf8(value).map_err(|_| OwnedLinksError::Malformed)
}

pub(super) fn portable_path(path: &Path) -> String {
    // Symlink paths consist of prevalidated UTF-8 components.
    let mut portable = String::new();
    for part in path.components() {
        if !portable.is_empty() {
            portable.push('/');
        }
        portable.push_str(&part.as_os_str().to_string_lossy());
    }
    portable
}

#[cfg(test)]
mod tests;
