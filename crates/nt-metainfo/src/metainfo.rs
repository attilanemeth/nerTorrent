//! `.torrent` parsing for v1, v2 (BEP 52) and hybrid torrents, and the piece/file geometry.

use std::collections::HashMap;
use std::io::{self, Read};
use std::num::NonZeroUsize;
use std::ops::Range;

use bytes::Bytes;
use nt_bencode::{DecodeLimits, Dict, Value, encode_bytes, encode_int};
use nt_core::{BLOCK_SIZE, Id20, Id32, InfoHash, MAX_TRACKER_URL_BYTES, PieceIndex};
use sha1::Sha1;
use sha2::{Digest, Sha256};
use url::Url;

use crate::decode;
use crate::error::{MetainfoError, PathError, ReadMetainfoError};
use crate::merkle;
use crate::path::{find_conflict, sanitize_component};
use crate::symlink::{
    MetainfoWarning, ParseWarnings, SymlinkNeutralizationReason, invalid_symlink_targets,
    parse_target,
};
use crate::v2::FileTreePaths;

/// Maximum number of files accepted.
pub const MAX_FILES: usize = 1_000_000;
/// Maximum number of components in a file path (excluding the torrent name).
pub const MAX_PATH_DEPTH: usize = 32;
/// Maximum total bytes of all path components.
pub const MAX_NAME_BYTES: usize = 64 * 1024 * 1024;
/// Default maximum number of retained path components across all files.
pub const MAX_PATH_COMPONENTS: usize = 1_000_000;
/// Largest accepted piece length (256 MiB).
pub const MAX_PIECE_LENGTH: u32 = 256 * 1024 * 1024;
/// Default maximum piece count, including v2 per-file alignment (2 Mi pieces).
pub const MAX_PIECES: u32 = 2 * 1024 * 1024;
/// Default maximum encoded bytes of the v2 piece-layers dictionary (32 MiB).
pub const MAX_PIECE_LAYERS_BYTES: usize = 32 * 1024 * 1024;
/// Default maximum nodes in a v2 file tree, including its root.
pub const MAX_FILE_TREE_NODES: usize = 1_000_001;
/// Maximum number of tracker URLs kept.
pub(crate) const MAX_TRACKERS: usize = 1024;
/// Maximum number of web seed URLs kept.
pub(crate) const MAX_WEB_SEEDS: usize = 1024;
/// Maximum bytes per retained BEP 17 URL.
pub(crate) const MAX_HTTP_SEED_URL_BYTES: usize = 8 * 1024;

/// Resource budgets for parsing a complete torrent or its bare info dictionary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetainfoLimits {
    /// Bencode budgets, including encoded input bytes (default 64 MiB).
    pub bencode: DecodeLimits,
    /// Maximum number of files in each representation (default [`MAX_FILES`]).
    pub max_files: usize,
    /// Maximum components per path (default [`MAX_PATH_DEPTH`]).
    /// Nested v2 paths also use the bencode parser's hard depth limit.
    pub max_path_depth: usize,
    /// Maximum bytes of the torrent name, retained paths and symlink targets
    /// (default [`MAX_NAME_BYTES`]).
    pub max_name_bytes: usize,
    /// Maximum retained path components, including repeated prefixes and symlink targets
    /// (default [`MAX_PATH_COMPONENTS`]).
    pub max_path_components: usize,
    /// Maximum number of pieces (default [`MAX_PIECES`]).
    pub max_pieces: u32,
    /// Maximum v2 tree nodes, including directories and empty nodes (default [`MAX_FILE_TREE_NODES`]).
    pub max_file_tree_nodes: usize,
    /// Maximum encoded bytes of the v2 piece-layers dictionary (default [`MAX_PIECE_LAYERS_BYTES`]).
    pub max_piece_layers_bytes: usize,
}

impl Default for MetainfoLimits {
    fn default() -> Self {
        Self {
            bencode: DecodeLimits::default(),
            max_files: MAX_FILES,
            max_path_depth: MAX_PATH_DEPTH,
            max_name_bytes: MAX_NAME_BYTES,
            max_path_components: MAX_PATH_COMPONENTS,
            max_pieces: MAX_PIECES,
            max_file_tree_nodes: MAX_FILE_TREE_NODES,
            max_piece_layers_bytes: MAX_PIECE_LAYERS_BYTES,
        }
    }
}

impl MetainfoLimits {
    fn piece_count(self, count: u64) -> Result<u32, MetainfoError> {
        let count = u32::try_from(count).map_err(|_| MetainfoError::PiecesLength)?;
        if count > self.max_pieces {
            return Err(MetainfoError::Limit("piece count"));
        }
        Ok(count)
    }
}

/// One file of the torrent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileEntry {
    /// Sanitised path components relative to the download root. For a single-file torrent this
    /// is `[name]`; for a multi-file torrent the files live under a directory called
    /// [`Metainfo::name`], which is *not* part of this path.
    /// These original paths remain unchanged by local mappings; use
    /// [`Metainfo::storage_file_path`] when addressing payload on disk.
    pub path: Vec<String>,
    /// Length in bytes. Symlinks always have length zero.
    pub length: u64,
    /// Byte offset in the torrent's piece space. For v1 and hybrid torrents this is the linear
    /// v1 byte space (pad files included). For v2-only torrents every file starts on a piece
    /// boundary (`first_piece * piece_length`).
    pub offset: u64,
    /// BEP 47 padding file (`attr` contains `p`): its bytes are zeros and are never stored.
    pub pad: bool,
    /// BEP 47 executable attribute (`x`).
    pub executable: bool,
    /// BEP 47 hidden attribute (`h`).
    pub hidden: bool,
    /// BEP 47 symlink attribute (`l`). Symlinks occupy no piece data and must be skipped
    /// when accessing or creating payload files.
    pub symlink: bool,
    /// Validated BEP 47 target as sanitised, torrent-root-relative components.
    /// `None` also represents a neutralised symlink, which still has [`Self::is_symlink`] set.
    pub symlink_target: Option<Vec<String>>,
    /// Optional BEP 47 SHA-1 hint for the file contents without padding.
    /// Piece hashes remain the authority for payload verification.
    pub sha1: Option<Id20>,
    /// v2 merkle root of the file (`None` for v1-only torrents, pad files and zero-length entries).
    pub pieces_root: Option<Id32>,
}

impl FileEntry {
    /// Whether this entry describes a BEP 47 symlink.
    #[must_use]
    pub const fn is_symlink(&self) -> bool {
        self.symlink
    }

    /// One past the last byte of the file in piece space.
    #[must_use]
    pub const fn end(&self) -> u64 {
        self.offset + self.length
    }
}

/// The part of a piece that lies in one file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileSlice {
    /// Index into [`Metainfo::files`].
    pub file_index: usize,
    /// Byte offset within that file.
    pub file_offset: u64,
    /// Number of bytes.
    pub len: u32,
    /// Byte offset within the piece.
    pub piece_offset: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Geometry {
    /// v1 / hybrid: pieces tile the linear byte space.
    Linear,
    /// v2-only: every file starts on a piece boundary; pieces never span files.
    Aligned,
}

/// A parsed torrent.
#[derive(Debug, Clone)]
pub struct Metainfo {
    /// v1, v2 or hybrid identity.
    pub info_hash: InfoHash,
    /// Name (sanitised): the file name for single-file torrents, the root directory otherwise.
    pub name: String,
    /// Local multi-file root override. Never encoded into the wire metadata.
    storage_root_name: Option<String>,
    /// Validated local paths, indexed like `files`; wire paths remain in `FileEntry`.
    pub(crate) storage_paths: Option<Vec<Vec<String>>>,
    /// Piece length in bytes.
    pub piece_length: u32,
    /// Length of the piece space in bytes. v1/hybrid: all files including pad files. v2-only:
    /// sum of file lengths. See [`Metainfo::content_length`] for the pad-free size.
    pub total_length: u64,
    /// BEP 27 private flag.
    pub private: bool,
    /// Announce tiers (`announce-list`, falling back to `announce`).
    ///
    /// Imports retain up to 1024 nonempty URLs in tier order and skip empty tiers.
    /// The raw and decoded strings must fit within [`MAX_TRACKER_URL_BYTES`]. If
    /// URL parsing succeeds, the serialized URL must also fit. `announce-list` is
    /// decoded lossily. If no tier survives, `announce` is used if it meets the
    /// same limits and is valid, nonempty UTF-8.
    pub trackers: Vec<Vec<String>>,
    /// BEP 19 web seed URLs (`url-list`).
    pub url_list: Vec<String>,
    /// BEP 17 URLs (`httpseeds`). An explicitly present list may be empty.
    ///
    /// Up to 1024 byte strings are retained in order, with at most 8 KiB per URL.
    /// As with `url-list`, strings are decoded lossily and URL interpretation is
    /// left to the consumer.
    pub http_seeds: Option<Vec<String>>,
    /// Free-form comment.
    pub comment: Option<String>,
    /// Creating program.
    pub created_by: Option<String>,
    /// Creation time (Unix seconds).
    pub creation_date: Option<i64>,
    /// Files in torrent order, including padding and symlink entries.
    pub files: Vec<FileEntry>,
    // Start of the `pieces` byte string payload in `raw_info`. Its length is num_pieces * 20.
    v1_pieces_offset: Option<NonZeroUsize>,
    geometry: Geometry,
    single_file: bool,
    num_pieces: u32,
    layers: HashMap<Id32, Vec<Id32>>,
    raw_info: Bytes,
    warnings: ParseWarnings,
    pub(crate) v2_paths: Option<Box<FileTreePaths>>,
}

/// Serializes a torrent with the supplied tracker tiers and BEP 19 web seeds, preserving the
/// original `info` bytes and including the BEP 17 HTTP seeds and verified BEP 52 piece layers
/// held by `meta`.
/// For v2 metainfo built from bare `info`, any missing layers must be fetched before exporting
/// a complete `.torrent`.
#[must_use]
pub fn torrent_file_bytes(
    meta: &Metainfo,
    trackers: &[Vec<String>],
    url_list: &[String],
) -> Vec<u8> {
    let mut out = vec![b'd'];
    if let Some(first) = trackers.iter().flatten().next() {
        out.extend_from_slice(b"8:announce");
        encode_bytes(&mut out, first.as_bytes());
        out.extend_from_slice(b"13:announce-list");
        encode_tracker_tiers(&mut out, trackers);
    }
    if let Some(seeds) = &meta.http_seeds {
        out.extend_from_slice(b"9:httpseeds");
        encode_string_list(&mut out, seeds);
    }
    out.extend_from_slice(b"4:info");
    out.extend_from_slice(meta.raw_info());
    if meta.info_hash.v2().is_some() {
        out.extend_from_slice(b"12:piece layersd");
        let mut layers: Vec<_> = meta.layers.iter().collect();
        layers.sort_unstable_by_key(|(root, _)| **root);
        for (root, hashes) in layers {
            encode_bytes(&mut out, root.as_bytes());
            out.extend_from_slice((hashes.len() * Id32::LEN).to_string().as_bytes());
            out.push(b':');
            for hash in hashes {
                out.extend_from_slice(hash.as_bytes());
            }
        }
        out.push(b'e');
    }
    if !url_list.is_empty() {
        out.extend_from_slice(b"8:url-list");
        encode_string_list(&mut out, url_list);
    }
    out.push(b'e');
    out
}

/// Rewrites the tracker fields of a saved torrent. The raw `info` dictionary, piece
/// layers and other metainfo fields are preserved. Empty tiers omit both tracker fields.
///
/// # Errors
/// Returns an error if the source cannot be decoded within the default metainfo limits
/// or lacks an `info` dictionary.
pub fn replace_torrent_trackers(
    data: &[u8],
    trackers: &[Vec<String>],
) -> Result<Vec<u8>, MetainfoError> {
    let value = decode::decode(data, MetainfoLimits::default(), false)?;
    let root = value.as_dict().ok_or(MetainfoError::Field("root"))?;
    if root.get_dict(b"info").is_none() {
        return Err(MetainfoError::Field("info"));
    }
    let first = trackers.iter().flatten().next();
    let mut fields: Vec<_> = root
        .iter()
        .filter(|(key, _)| !matches!(*key, b"announce" | b"announce-list"))
        .map(|(key, value)| (key, Some(value)))
        .collect();
    if first.is_some() {
        fields.extend([
            (b"announce".as_slice(), None),
            (b"announce-list".as_slice(), None),
        ]);
    }
    fields.sort_unstable_by_key(|&(key, _)| key);
    let mut out = vec![b'd'];
    for (key, value) in fields {
        encode_bytes(&mut out, key);
        match value {
            Some(Value::Dict(value)) => out.extend_from_slice(value.raw()),
            Some(Value::List(value)) => out.extend_from_slice(value.raw()),
            Some(Value::Bytes(value)) => encode_bytes(&mut out, value),
            Some(Value::Int(value)) => encode_int(&mut out, *value),
            None if key == b"announce-list" => encode_tracker_tiers(&mut out, trackers),
            None => encode_bytes(&mut out, first.map_or(&[][..], |url| url.as_bytes())),
        }
    }
    out.push(b'e');
    Ok(out)
}

fn encode_tracker_tiers(out: &mut Vec<u8>, tiers: &[Vec<String>]) {
    out.push(b'l');
    for tier in tiers {
        encode_string_list(out, tier);
    }
    out.push(b'e');
}

fn encode_string_list(out: &mut Vec<u8>, strings: &[String]) {
    out.push(b'l');
    for s in strings {
        encode_bytes(out, s.as_bytes());
    }
    out.push(b'e');
}

fn sha1(data: &[u8]) -> Id20 {
    Id20::from_slice(Sha1::digest(data).as_slice()).unwrap_or_default()
}

fn sha256(data: &[u8]) -> Id32 {
    Id32::from_slice(Sha256::digest(data).as_slice()).unwrap_or_default()
}

/// Running budget for retained path strings, including shared prefixes cloned for v2 files.
struct NameBudget {
    bytes_left: usize,
    components_left: usize,
}

impl NameBudget {
    fn component(&mut self, raw: &[u8]) -> Result<String, MetainfoError> {
        let s = sanitize_component(raw)?;
        self.charge(s.len(), 1)?;
        Ok(s)
    }

    fn charge(&mut self, bytes: usize, components: usize) -> Result<(), MetainfoError> {
        self.bytes_left = self
            .bytes_left
            .checked_sub(bytes)
            .ok_or(MetainfoError::Limit("total path bytes"))?;
        self.components_left = self
            .components_left
            .checked_sub(components)
            .ok_or(MetainfoError::Limit("total path components"))?;
        Ok(())
    }
}

fn int_u64(v: Option<i64>, field: &'static str) -> Result<u64, MetainfoError> {
    let v = v.ok_or(MetainfoError::Field(field))?;
    u64::try_from(v).map_err(|_| MetainfoError::FileLength)
}

fn string_list(
    v: Option<&Value<'_>>,
    max: usize,
    decode: impl Fn(&[u8]) -> Option<String>,
) -> Vec<String> {
    match v {
        Some(Value::Bytes(b)) if max > 0 => decode(b).into_iter().collect(),
        Some(Value::List(l)) => l
            .iter()
            .filter_map(Value::as_bytes)
            .filter_map(decode)
            .take(max)
            .collect(),
        _ => Vec::new(),
    }
}

pub(super) fn tracker_url_fits(url: &str) -> bool {
    // Keep the original text, but also check the serialization measured by the scheduler.
    url.len() <= MAX_TRACKER_URL_BYTES
        && !Url::parse(url).is_ok_and(|parsed| parsed.as_str().len() > MAX_TRACKER_URL_BYTES)
}

fn parse_trackers(root: &Dict<'_>) -> Vec<Vec<String>> {
    let decode_url = |bytes: &[u8]| {
        if !(1..=MAX_TRACKER_URL_BYTES).contains(&bytes.len()) {
            return None;
        }
        let url = String::from_utf8_lossy(bytes);
        tracker_url_fits(&url).then(|| url.into_owned())
    };
    let mut left = MAX_TRACKERS;
    let mut tiers = Vec::new();
    if let Some(list) = root.get_list(b"announce-list") {
        for tier in list.iter() {
            if left == 0 {
                break;
            }
            let t = string_list(Some(tier), left, decode_url);
            left -= t.len();
            if !t.is_empty() {
                tiers.push(t);
            }
        }
    }
    if tiers.is_empty()
        && let Some(bytes) = root.get_bytes(b"announce")
        && (1..=MAX_TRACKER_URL_BYTES).contains(&bytes.len())
        && let Ok(a) = std::str::from_utf8(bytes)
        && tracker_url_fits(a)
    {
        tiers.push(vec![a.to_owned()]);
    }
    tiers
}

impl Metainfo {
    /// Reads and parses a `.torrent` from a caller-supplied reader with the default budgets.
    /// In an async client, call this on a blocking thread when the reader performs I/O.
    pub fn from_reader(reader: impl Read) -> Result<Self, ReadMetainfoError> {
        Self::from_reader_with_limits(reader, MetainfoLimits::default())
    }

    /// Reads at most `limits.bencode.max_input_len + 1` bytes and parses with the same budgets.
    /// The extra byte distinguishes an oversized input from one exactly at the limit.
    pub fn from_reader_with_limits(
        mut reader: impl Read,
        limits: MetainfoLimits,
    ) -> Result<Self, ReadMetainfoError> {
        let limit = limits.bencode.max_input_len;
        let mut bytes = Vec::new();
        reader.by_ref().take(limit as u64).read_to_end(&mut bytes)?;
        // Read the sentinel separately so it cannot grow the input buffer.
        if bytes.len() == limit && io::copy(&mut reader.take(1), &mut io::sink())? != 0 {
            return Err(ReadMetainfoError::TooLarge { limit });
        }
        Ok(Self::from_bytes_with_limits(&bytes, limits)?)
    }

    /// Parses a complete `.torrent` file.
    pub fn from_bytes(data: &[u8]) -> Result<Self, MetainfoError> {
        Self::from_bytes_with_limits(data, MetainfoLimits::default())
    }

    /// Parses a complete `.torrent` file with explicit resource budgets.
    pub fn from_bytes_with_limits(
        data: &[u8],
        limits: MetainfoLimits,
    ) -> Result<Self, MetainfoError> {
        let root = decode::decode(data, limits, false)?;
        let root = root.as_dict().ok_or(MetainfoError::Field("<root>"))?;
        let info = root.get_dict(b"info").ok_or(MetainfoError::Field("info"))?;
        let layers = root.get_dict(b"piece layers");
        let mut m = Self::from_info(info, layers, limits, None, Bytes::copy_from_slice)?;
        m.trackers = parse_trackers(root);
        m.url_list = string_list(root.get(b"url-list"), MAX_WEB_SEEDS, |bytes| {
            Some(String::from_utf8_lossy(bytes).into_owned())
        });
        m.http_seeds = root.get_list(b"httpseeds").map(|list| {
            list.iter()
                .filter_map(Value::as_bytes)
                .filter(|url| url.len() <= MAX_HTTP_SEED_URL_BYTES)
                .map(String::from_utf8_lossy)
                .filter(|url| url.len() <= MAX_HTTP_SEED_URL_BYTES)
                .take(MAX_WEB_SEEDS)
                .map(std::borrow::Cow::into_owned)
                .collect()
        });
        m.comment = root.get_str(b"comment").map(str::to_owned);
        m.created_by = root.get_str(b"created by").map(str::to_owned);
        m.creation_date = root.get_int(b"creation date");
        Ok(m)
    }

    /// Parses a bare info dictionary, as received through the `ut_metadata` extension (BEP 9).
    /// Trackers and other outer fields are empty; v2 piece layers are not available.
    pub fn from_info_bytes(info: &[u8]) -> Result<Self, MetainfoError> {
        Self::from_info_bytes_with_limits(info, MetainfoLimits::default())
    }

    /// Parses a bare info dictionary with explicit resource budgets.
    pub fn from_info_bytes_with_limits(
        info: &[u8],
        limits: MetainfoLimits,
    ) -> Result<Self, MetainfoError> {
        Self::parse_info_bytes(info, limits, None, Bytes::copy_from_slice)
    }

    /// Parses a bare info dictionary whose exact bytes were already verified.
    ///
    /// The session can call this after verification on its hasher pool. Supply the
    /// full digest for each version present in the dictionary (both for hybrid).
    /// The parser checks the hash variant and validates the metadata. It trusts the
    /// supplied digests without recomputing them.
    pub fn from_verified_info_bytes(
        info: &[u8],
        info_hash: InfoHash,
    ) -> Result<Self, MetainfoError> {
        Self::from_verified_info_bytes_with_limits(info, info_hash, MetainfoLimits::default())
    }

    /// Parses verified info bytes with explicit resource budgets.
    /// See [`Self::from_verified_info_bytes`] for the caller's verification contract.
    pub fn from_verified_info_bytes_with_limits(
        info: &[u8],
        info_hash: InfoHash,
        limits: MetainfoLimits,
    ) -> Result<Self, MetainfoError> {
        Self::parse_info_bytes(info, limits, Some(info_hash), Bytes::copy_from_slice)
    }

    /// Parses verified info bytes and shares their backing buffer without copying it.
    /// Supply a dedicated buffer to avoid retaining unrelated bytes from a larger allocation.
    ///
    /// See [`Self::from_verified_info_bytes`] for the caller's verification contract.
    pub fn from_verified_info_buffer(
        info: &Bytes,
        info_hash: InfoHash,
    ) -> Result<Self, MetainfoError> {
        Self::parse_info_bytes(info, MetainfoLimits::default(), Some(info_hash), |_| {
            info.clone()
        })
    }

    fn parse_info_bytes(
        info: &[u8],
        limits: MetainfoLimits,
        verified_hash: Option<InfoHash>,
        retain_raw: impl FnOnce(&[u8]) -> Bytes,
    ) -> Result<Self, MetainfoError> {
        let v = decode::decode(info, limits, true)?;
        let d = v.as_dict().ok_or(MetainfoError::Field("info"))?;
        Self::from_info(d, None, limits, verified_hash, retain_raw)
    }

    #[allow(clippy::too_many_lines)]
    fn from_info(
        info: &Dict<'_>,
        layers: Option<&Dict<'_>>,
        limits: MetainfoLimits,
        verified_hash: Option<InfoHash>,
        retain_raw: impl FnOnce(&[u8]) -> Bytes,
    ) -> Result<Self, MetainfoError> {
        let meta_version = info.get_int(b"meta version");
        if let Some(v) = meta_version
            && v != 2
        {
            return Err(MetainfoError::MetaVersion(v));
        }
        let has_v1 = info.get(b"pieces").is_some();
        let has_v2 = meta_version == Some(2);
        if !has_v1 && !has_v2 {
            return Err(MetainfoError::NoMetadata);
        }
        if let Some(hash) = verified_hash
            && (hash.v1().is_some() != has_v1 || hash.v2().is_some() != has_v2)
        {
            return Err(MetainfoError::InfoHashVersion);
        }

        let mut budget = NameBudget {
            bytes_left: limits.max_name_bytes,
            components_left: limits.max_path_components,
        };
        let name = sanitize_component(
            info.get_bytes(b"name.utf-8")
                .or_else(|| info.get_bytes(b"name"))
                .ok_or(MetainfoError::Field("name"))?,
        )?;
        budget.charge(name.len(), 0)?;

        let pl_raw = info
            .get_int(b"piece length")
            .ok_or(MetainfoError::Field("piece length"))?;
        let piece_length = u32::try_from(pl_raw)
            .ok()
            .filter(|&p| (1..=MAX_PIECE_LENGTH).contains(&p))
            .ok_or(MetainfoError::PieceLength(pl_raw))?;
        if has_v2 && (piece_length < BLOCK_SIZE || !piece_length.is_power_of_two()) {
            return Err(MetainfoError::PieceLength(pl_raw));
        }

        let raw = info.raw();
        let mut v2_paths = FileTreePaths::default();
        let mut warnings = ParseWarnings::default();
        let v2_files = if has_v2 {
            let tree = info
                .get_dict(b"file tree")
                .ok_or(MetainfoError::Field("file tree"))?;
            Some(TreeWalker::files(
                tree,
                raw,
                &mut v2_paths,
                FileParser {
                    budget: &mut budget,
                    max_path_depth: limits.max_path_depth,
                    // Hybrid indices come from the v1 view, including padding.
                    warnings: (!has_v1).then_some(&mut warnings),
                },
            )?)
        } else {
            None
        };

        let (mut files, total_length, geometry, num_pieces, v1_pieces_offset, single_file);
        if has_v1 {
            single_file = info.get(b"files").is_none();
            let (mut f, total) = parse_v1_files(
                info,
                &name,
                FileParser {
                    budget: &mut budget,
                    max_path_depth: limits.max_path_depth,
                    warnings: Some(&mut warnings),
                },
                limits.max_files,
            )?;
            let pieces = info
                .get_bytes(b"pieces")
                .ok_or(MetainfoError::Field("pieces"))?;
            let n = total.div_ceil(u64::from(piece_length));
            if !pieces.len().is_multiple_of(Id20::LEN) || (pieces.len() / Id20::LEN) as u64 != n {
                return Err(MetainfoError::PiecesLength);
            }
            num_pieces = limits.piece_count(n)?;
            if let Some(v2f) = &v2_files {
                merge_hybrid_files(&mut f, v2f, piece_length, num_pieces, &mut warnings)?;
                v2_paths.set_file_indices(
                    f.iter()
                        .enumerate()
                        .filter_map(|(i, file)| (!file.pad).then_some(i)),
                );
            }
            v1_pieces_offset = Some(
                raw.subslice_range(pieces)
                    .and_then(|range| NonZeroUsize::new(range.start))
                    .ok_or(MetainfoError::Field("pieces"))?,
            );
            files = f;
            total_length = total;
            geometry = Geometry::Linear;
        } else {
            let mut v2f = v2_files.ok_or(MetainfoError::NoMetadata)?;
            let mut next_piece: u32 = 0;
            let mut total: u64 = 0;
            for f in &mut v2f {
                f.offset = u64::from(next_piece) * u64::from(piece_length);
                next_piece = limits.piece_count(
                    u64::from(next_piece) + f.length.div_ceil(u64::from(piece_length)),
                )?;
                total = total
                    .checked_add(f.length)
                    .ok_or(MetainfoError::FileLength)?;
            }
            num_pieces = next_piece;
            // BEP 52 has no separate single-file encoding.
            single_file = matches!(v2f.as_slice(), [f] if f.path.as_slice() == [name.as_str()]);
            files = v2f;
            total_length = total;
            geometry = Geometry::Aligned;
            v1_pieces_offset = None;
        }

        validate_paths(&files)?;
        let invalid_targets: Vec<_> = invalid_symlink_targets(files.iter()).collect();
        for index in invalid_targets {
            files[index].symlink_target = None;
            warnings.neutralized(index, SymlinkNeutralizationReason::UnlistedTarget);
        }

        let layer_map = if has_v2 {
            collect_layers(&files, layers, piece_length)?
        } else {
            HashMap::new()
        };
        v2_paths.index_paths(raw);
        let info_hash = verified_hash.unwrap_or_else(|| match (has_v1, has_v2) {
            (true, true) => InfoHash::Hybrid {
                v1: sha1(raw),
                v2: sha256(raw),
            },
            (true, false) => InfoHash::V1(sha1(raw)),
            _ => InfoHash::V2(sha256(raw)),
        });

        Ok(Self {
            info_hash,
            name,
            storage_root_name: None,
            storage_paths: None,
            piece_length,
            total_length,
            private: info.get_int(b"private") == Some(1),
            trackers: Vec::new(),
            url_list: Vec::new(),
            http_seeds: None,
            comment: None,
            created_by: None,
            creation_date: None,
            files,
            v1_pieces_offset,
            geometry,
            single_file,
            num_pieces,
            layers: layer_map,
            raw_info: retain_raw(raw),
            warnings,
            v2_paths: has_v2.then(|| Box::new(v2_paths)),
        })
    }

    /// Recoverable parse issues, capped at [`crate::MAX_METAINFO_WARNINGS`].
    #[must_use]
    pub fn warnings(&self) -> &[MetainfoWarning] {
        &self.warnings.retained
    }

    /// Number of additional warnings omitted after reaching the warning cap.
    #[must_use]
    pub const fn dropped_warning_count(&self) -> usize {
        self.warnings.dropped
    }

    /// The exact bytes of the info dictionary (what the info hash covers).
    #[must_use]
    pub fn raw_info(&self) -> &[u8] {
        &self.raw_info
    }

    /// Shares the backing buffer of the exact info dictionary without copying its bytes.
    #[must_use]
    pub fn raw_info_bytes(&self) -> Bytes {
        self.raw_info.clone()
    }

    /// Total size of the payload files, excluding pad files and symlinks.
    #[must_use]
    pub fn content_length(&self) -> u64 {
        self.files.iter().filter(|f| !f.pad).map(|f| f.length).sum()
    }

    /// Number of pieces.
    #[must_use]
    pub const fn num_pieces(&self) -> u32 {
        self.num_pieces
    }

    /// True for v1/hybrid torrents encoded without a `files` list, or for a v2-only torrent
    /// whose sole file is directly under the tree root and has the torrent name.
    #[must_use]
    pub const fn is_single_file(&self) -> bool {
        self.single_file
    }

    /// Directory name used for a multi-file torrent on disk. The original
    /// [`Self::name`] remains authoritative for network metadata and web seeds.
    #[must_use]
    pub fn storage_root_name(&self) -> &str {
        self.storage_root_name.as_deref().unwrap_or(&self.name)
    }

    /// Adopt an existing multi-file root without changing metadata or info hashes.
    /// The caller must set this before binding storage. Names must already be
    /// portable path components; invalid names are rejected rather than sanitized.
    pub fn set_storage_root_name(&mut self, name: String) -> Result<(), &'static str> {
        if self.is_single_file() {
            return Err("a local root name requires a multi-file torrent");
        }
        if !crate::path::is_sanitized_component(&name) {
            return Err("local root name must be a portable directory name");
        }
        self.storage_root_name = Some(name);
        Ok(())
    }

    /// Byte offset of a piece in piece space (`index * piece_length`).
    #[must_use]
    pub fn piece_offset(&self, piece: PieceIndex) -> u64 {
        u64::from(piece.0) * u64::from(self.piece_length)
    }

    /// Length of a piece in bytes: `piece_length`, except for the last piece of the torrent
    /// (v1/hybrid) or of each file (v2-only). Zero for an out-of-range index.
    #[must_use]
    pub fn piece_len(&self, piece: PieceIndex) -> u32 {
        if piece.0 >= self.num_pieces {
            return 0;
        }
        let start = self.piece_offset(piece);
        let end = match self.geometry {
            Geometry::Linear => self.total_length,
            Geometry::Aligned => match self.file_at(start) {
                Some(f) => f.end(),
                None => return 0,
            },
        };
        let len = end.saturating_sub(start).min(u64::from(self.piece_length));
        u32::try_from(len).unwrap_or(self.piece_length)
    }

    fn file_at(&self, pos: u64) -> Option<&FileEntry> {
        let i = self.files.partition_point(|f| f.end() <= pos);
        self.files.get(i).filter(|f| f.offset <= pos)
    }

    /// Splits a piece into per-file ranges, in file order. Zero-length files and symlinks
    /// are skipped. Pad files are included (check [`FileEntry::pad`] via `file_index`).
    #[must_use]
    pub fn file_slices(&self, piece: PieceIndex) -> FileSlices<'_> {
        let start = self.piece_offset(piece);
        let len = u64::from(self.piece_len(piece));
        FileSlices {
            files: &self.files,
            idx: self.files.partition_point(|f| f.end() <= start),
            pos: start,
            end: start + len,
            piece_start: start,
        }
    }

    /// v2 piece layer (one hash per piece) of a file, if the torrent carried one. Files no
    /// larger than one piece have no layer: their `pieces_root` is the piece hash.
    #[must_use]
    pub fn piece_layer(&self, file_index: usize) -> Option<&[Id32]> {
        let root = self.files.get(file_index)?.pieces_root?;
        self.layers.get(&root).map(Vec::as_slice)
    }

    /// Expected v1 SHA-1 hashes in piece order, borrowed from the exact info dictionary.
    /// Returns `None` for v2-only torrents. A v1 torrent with zero pieces has an empty slice.
    #[must_use]
    pub fn piece_hashes_v1(&self) -> Option<&[[u8; Id20::LEN]]> {
        let start = self.v1_pieces_offset?.get();
        let end = start + self.num_pieces as usize * Id20::LEN;
        Some(self.raw_info[start..end].as_chunks().0)
    }

    /// Expected v1 SHA-1 hash of a piece, borrowed from the exact info dictionary.
    /// Returns `None` for v2-only torrents or an out-of-range piece index.
    #[must_use]
    #[inline]
    pub fn piece_hash_v1(&self, piece: PieceIndex) -> Option<&[u8; Id20::LEN]> {
        let offset = self.v1_pieces_offset?.get();
        if piece.0 >= self.num_pieces {
            return None;
        }
        let start = offset + piece.get() * Id20::LEN;
        self.raw_info.get(start..start + Id20::LEN)?.try_into().ok()
    }
}

/// Iterator returned by [`Metainfo::file_slices`].
#[derive(Debug, Clone)]
pub struct FileSlices<'a> {
    files: &'a [FileEntry],
    idx: usize,
    pos: u64,
    end: u64,
    piece_start: u64,
}

impl Iterator for FileSlices<'_> {
    type Item = FileSlice;

    fn next(&mut self) -> Option<FileSlice> {
        loop {
            if self.pos >= self.end {
                return None;
            }
            let f = self.files.get(self.idx)?;
            if f.length == 0 || f.end() <= self.pos {
                self.idx += 1;
                continue;
            }
            if f.offset > self.pos {
                return None; // gap: not part of any file
            }
            let take = f.end().min(self.end) - self.pos;
            let slice = FileSlice {
                file_index: self.idx,
                file_offset: self.pos - f.offset,
                len: u32::try_from(take).ok()?,
                piece_offset: u32::try_from(self.pos - self.piece_start).ok()?,
            };
            self.pos += take;
            self.idx += 1;
            return Some(slice);
        }
    }
}

fn validate_paths(files: &[FileEntry]) -> Result<(), MetainfoError> {
    let paths: Vec<_> = files
        .iter()
        .filter(|f| !f.pad || f.is_symlink())
        .map(|f| f.path.iter().map(String::as_str).collect())
        .collect();
    if let Some((a, b)) = find_conflict(&paths) {
        if paths[a] == paths[b] {
            return Err(MetainfoError::DuplicatePath);
        }
        return Err(MetainfoError::PathConflict {
            first: paths[a].join("/"),
            second: paths[b].join("/"),
        });
    }
    Ok(())
}

fn parse_v1_files(
    info: &Dict<'_>,
    name: &str,
    mut parser: FileParser<'_>,
    max_files: usize,
) -> Result<(Vec<FileEntry>, u64), MetainfoError> {
    let Some(files) = info.get(b"files") else {
        if max_files == 0 {
            return Err(MetainfoError::Limit("file count"));
        }
        parser.budget.charge(name.len(), 1)?;
        let f = parser.file(info, vec![name.to_owned()], 0, 0)?;
        let length = f.length;
        return Ok((vec![f], length));
    };
    if info.get(b"length").is_some() {
        return Err(MetainfoError::Field("files"));
    }
    let list = files.as_list().ok_or(MetainfoError::Field("files"))?;
    if list.is_empty() {
        return Err(MetainfoError::NoFiles);
    }
    let mut files = Vec::with_capacity(list.len());
    let mut offset: u64 = 0;
    for item in list.iter() {
        let d = item.as_dict().ok_or(MetainfoError::Field("files"))?;
        let comps = d
            .get_list(b"path.utf-8")
            .or_else(|| d.get_list(b"path"))
            .ok_or(MetainfoError::Field("path"))?;
        if comps.is_empty() {
            return Err(PathError::Empty.into());
        }
        if comps.len() > parser.max_path_depth {
            return Err(MetainfoError::Limit("path depth"));
        }
        let path = comps
            .iter()
            .map(|c| {
                c.as_bytes()
                    .ok_or(MetainfoError::Field("path"))
                    .and_then(|b| parser.budget.component(b))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let file = parser.file(d, path, offset, files.len())?;
        offset = offset
            .checked_add(file.length)
            .ok_or(MetainfoError::FileLength)?;
        files.push(file);
    }
    Ok((files, offset))
}

struct FileParser<'a> {
    budget: &'a mut NameBudget,
    max_path_depth: usize,
    warnings: Option<&'a mut ParseWarnings>,
}

impl FileParser<'_> {
    fn file(
        &mut self,
        dict: &Dict<'_>,
        path: Vec<String>,
        offset: u64,
        file_index: usize,
    ) -> Result<FileEntry, MetainfoError> {
        let attr = dict.get_bytes(b"attr").unwrap_or_default();
        let symlink = attr.contains(&b'l');
        let (length, symlink_target) = if symlink {
            // Like libtorrent, a symlink has an implied zero length in both views.
            let target = match parse_target(dict, self.max_path_depth) {
                Ok(target) => {
                    self.budget
                        .charge(target.iter().map(String::len).sum(), target.len())?;
                    Some(target)
                }
                Err(reason) => {
                    if let Some(warnings) = &mut self.warnings {
                        warnings.neutralized(file_index, reason);
                    }
                    None
                }
            };
            (0, target)
        } else {
            (int_u64(dict.get_int(b"length"), "length")?, None)
        };
        let sha1 = dict
            .get(b"sha1")
            .map(|value| {
                value
                    .as_bytes()
                    .and_then(Id20::from_slice)
                    .ok_or(MetainfoError::Field("sha1"))
            })
            .transpose()?;
        Ok(FileEntry {
            path,
            length,
            offset,
            pad: attr.contains(&b'p'),
            executable: attr.contains(&b'x'),
            hidden: attr.contains(&b'h'),
            symlink,
            symlink_target,
            sha1,
            pieces_root: None,
        })
    }
}

struct TreeWalker<'a> {
    parser: FileParser<'a>,
    path: Vec<String>,
    raw_info_start: usize,
    raw_path: Vec<Range<usize>>,
    paths: &'a mut FileTreePaths,
    out: Vec<FileEntry>,
}

impl<'a> TreeWalker<'a> {
    fn files(
        tree: &Dict<'_>,
        raw_info: &[u8],
        paths: &'a mut FileTreePaths,
        parser: FileParser<'a>,
    ) -> Result<Vec<FileEntry>, MetainfoError> {
        let mut walker = TreeWalker {
            parser,
            path: Vec::new(),
            raw_info_start: raw_info.as_ptr().addr(),
            raw_path: Vec::new(),
            paths,
            out: Vec::new(),
        };
        walker.walk(tree, 0)?;
        if walker.out.is_empty() {
            return Err(MetainfoError::NoFiles);
        }
        Ok(walker.out)
    }

    fn walk(&mut self, node: &Dict<'_>, path_bytes: usize) -> Result<(), MetainfoError> {
        if let Some(leaf) = node.get(b"") {
            if self.path.is_empty() || node.len() != 1 {
                return Err(MetainfoError::Field("file tree"));
            }
            let leaf = leaf.as_dict().ok_or(MetainfoError::Field("file tree"))?;
            return self.push_file(leaf, path_bytes);
        }
        if self.path.len() >= self.parser.max_path_depth {
            return Err(MetainfoError::Limit("path depth"));
        }
        for (key, child) in node.iter() {
            let child = child.as_dict().ok_or(MetainfoError::Field("file tree"))?;
            let component = sanitize_component(key)?;
            let child_path_bytes = path_bytes + component.len();
            // The decoder borrows all keys from the original info dictionary.
            let start = key.as_ptr().addr() - self.raw_info_start;
            self.raw_path.push(start..start + key.len());
            self.path.push(component);
            self.walk(child, child_path_bytes)?;
            self.path.pop();
            self.raw_path.pop();
        }
        Ok(())
    }

    fn push_file(&mut self, leaf: &Dict<'_>, path_bytes: usize) -> Result<(), MetainfoError> {
        self.parser.budget.charge(path_bytes, self.path.len())?;
        let mut file = self
            .parser
            .file(leaf, self.path.clone(), 0, self.out.len())?;
        if file.length > 0 {
            file.pieces_root = Some(
                leaf.get_bytes(b"pieces root")
                    .and_then(Id32::from_slice)
                    .ok_or(MetainfoError::Field("pieces root"))?,
            );
        }
        self.paths.push(self.out.len(), &self.raw_path);
        self.out.push(file);
        Ok(())
    }
}

/// Hybrid: requires matching piece geometry and neutralises inconsistent symlinks.
fn merge_hybrid_files(
    v1: &mut [FileEntry],
    v2: &[FileEntry],
    piece_length: u32,
    num_pieces: u32,
    warnings: &mut ParseWarnings,
) -> Result<(), MetainfoError> {
    let piece_length = u64::from(piece_length);
    let mut next_piece = 0;
    let mut real = v1.iter_mut().enumerate().filter(|(_, f)| !f.pad);
    for b in v2 {
        let (index, a) = real.next().ok_or(MetainfoError::HybridMismatch)?;
        if a.path != b.path || a.length != b.length {
            return Err(MetainfoError::HybridMismatch);
        }
        if a.length != 0
            && (!a.offset.is_multiple_of(piece_length) || a.offset / piece_length != next_piece)
        {
            return Err(MetainfoError::HybridMismatch);
        }
        next_piece += b.length.div_ceil(piece_length);
        if (a.is_symlink() != b.is_symlink() || a.symlink_target != b.symlink_target)
            && (!a.is_symlink() || a.symlink_target.is_some())
        {
            // A v1 symlink with no target already has a warning from parsing.
            a.symlink = true;
            a.symlink_target = None;
            warnings.neutralized(index, SymlinkNeutralizationReason::HybridMismatch);
        }
        a.pieces_root = b.pieces_root;
        a.executable |= b.executable;
        a.hidden |= b.hidden;
        // Preserve the v1 hint when both versions supply one.
        a.sha1 = a.sha1.or(b.sha1);
    }
    if real.next().is_some() || next_piece != u64::from(num_pieces) {
        return Err(MetainfoError::HybridMismatch);
    }
    Ok(())
}

/// Reads and verifies the `piece layers` dictionary for files larger than one piece.
fn collect_layers(
    files: &[FileEntry],
    layers: Option<&Dict<'_>>,
    piece_length: u32,
) -> Result<HashMap<Id32, Vec<Id32>>, MetainfoError> {
    let mut out = HashMap::new();
    let Some(layers) = layers else {
        return Ok(out);
    };
    // Index the supplied roots once: per-file linear dictionary lookups multiply both limits.
    let by_root: HashMap<_, _> = layers
        .iter()
        .filter_map(|(key, value)| Some((Id32::from_slice(key)?, value)))
        .collect();
    for f in files {
        let Some(root) = f.pieces_root else { continue };
        if f.length <= u64::from(piece_length) {
            continue;
        }
        let Some(value) = by_root.get(&root) else {
            continue; // layer absent: tolerated, fetched from peers later
        };
        let raw = value.as_bytes().ok_or(MetainfoError::PieceLayer)?;
        let (hashes, tail) = raw.as_chunks::<{ Id32::LEN }>();
        if !tail.is_empty() || hashes.len() as u64 != f.length.div_ceil(u64::from(piece_length)) {
            return Err(MetainfoError::PieceLayer);
        }
        if out.contains_key(&root) {
            continue;
        }
        let layer: Vec<Id32> = hashes.iter().map(|c| Id32(*c)).collect();
        if !merkle::verify_piece_layer(&layer, piece_length, f.length, &root) {
            return Err(MetainfoError::PieceLayer);
        }
        out.insert(root, layer);
    }
    Ok(out)
}
