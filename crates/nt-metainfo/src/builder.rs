//! Plan and assemble v1, v2 and hybrid torrents from file lengths and caller-supplied hashes.

mod assembly;
mod encoding;
mod layout;
#[cfg(test)]
mod tests;

use std::ops::Range;

use nt_core::{BLOCK_SIZE, Id20, InfoHash, PieceIndex};

use crate::{FileEntry, Metainfo, MetainfoError};

pub use assembly::TorrentAssembler;

/// Torrent protocol versions to include.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TorrentFormat {
    /// BEP 3 SHA-1 piece hashes.
    V1,
    /// BEP 52 SHA-256 file trees and piece layers.
    V2,
    /// Both versions, with BEP 47 padding in a multi-file torrent.
    #[default]
    Hybrid,
}

impl TorrentFormat {
    /// Whether to include v1 piece hashes.
    #[must_use]
    pub const fn has_v1(self) -> bool {
        !matches!(self, Self::V2)
    }

    /// Whether to include v2 file trees and piece layers.
    #[must_use]
    pub const fn has_v2(self) -> bool {
        !matches!(self, Self::V1)
    }
}

/// How to select the piece size.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PieceSize {
    /// Select using [`automatic_piece_size`].
    #[default]
    Auto,
    /// Explicit size in bytes, up to [`crate::MAX_PIECE_LENGTH`]. V2 and hybrid require a power
    /// of two of at least 16 KiB; v1 accepts any positive size.
    Bytes(u32),
}

/// The smallest power-of-two size that fits the payload into at most 2048 pieces, clamped to
/// 16 KiB–16 MiB. File alignment in v2 and hybrid can increase the actual piece count.
#[must_use]
pub fn automatic_piece_size(content_bytes: u64) -> u32 {
    const MAX_AUTO: u64 = 16 * 1024 * 1024;
    content_bytes
        .div_ceil(2048)
        .clamp(u64::from(BLOCK_SIZE), MAX_AUTO)
        .next_power_of_two() as u32
}

/// A BEP 5 DHT bootstrap node. Hostnames and textual IP addresses are accepted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DhtNode {
    /// Hostname or IP address, without a port.
    pub host: String,
    /// UDP port, which must be nonzero.
    pub port: u16,
}

/// Build settings. The default is a hybrid torrent with automatic piece size.
#[derive(Debug, Clone, Default)]
pub struct BuildOptions {
    /// Protocol versions to include.
    pub format: TorrentFormat,
    /// Piece length selection.
    pub piece_size: PieceSize,
    /// Override the supplied file or root directory name with a portable UTF-8 component.
    pub name: Option<String>,
    /// Primary tracker. When unset, the first URL of `announce_list` is used as a fallback.
    pub announce: Option<String>,
    /// Ordered BEP 12 tracker tiers.
    pub announce_list: Vec<Vec<String>>,
    /// BEP 19 web seeds.
    pub url_list: Vec<String>,
    /// Set the BEP 27 private flag.
    pub private: bool,
    /// Free-form comment.
    pub comment: Option<String>,
    /// Creating program.
    pub created_by: Option<String>,
    /// Caller-supplied Unix timestamp in seconds.
    pub creation_date: Option<i64>,
    /// Tracker source tag in the hashed info dictionary.
    pub source: Option<String>,
    /// Optional BEP 5 DHT bootstrap nodes.
    pub nodes: Vec<DhtNode>,
}

/// A payload file or symlink in a torrent. Paths are relative to the torrent root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputFile {
    /// Portable UTF-8 path components.
    pub path: Vec<String>,
    /// File length in bytes. Must be zero for a symlink.
    pub length: u64,
    /// Set the BEP 47 executable attribute.
    pub executable: bool,
    /// Set the BEP 47 hidden attribute.
    pub hidden: bool,
    /// Set the BEP 47 symlink attribute and its target. The target must be a portable,
    /// torrent-root-relative path to a payload file or one of its parent directories.
    pub symlink_target: Option<Vec<String>>,
    /// Optional BEP 47 SHA-1 hint for the file contents without padding.
    pub sha1: Option<Id20>,
}

impl InputFile {
    /// Creates a payload file input without optional file attributes.
    #[must_use]
    pub const fn new(path: Vec<String>, length: u64) -> Self {
        Self {
            path,
            length,
            executable: false,
            hidden: false,
            symlink_target: None,
            sha1: None,
        }
    }
}

/// A validated layout and the metadata settings used to assemble it.
#[derive(Debug)]
pub struct BuildPlan {
    layout: layout::Layout,
    options: BuildOptions,
}

impl BuildPlan {
    /// Plans a single-file torrent. The file path within the torrent is its effective name.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid names, options, lengths or piece geometry.
    pub fn single(name: String, length: u64, options: BuildOptions) -> Result<Self, BuildError> {
        Self::single_with_file(InputFile::new(vec![name], length), options)
    }

    /// Plans a single-file torrent with optional BEP 47 metadata.
    /// The input path must have one component, which [`BuildOptions::name`] may override.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid path, metadata, options or piece geometry.
    pub fn single_with_file(
        mut file: InputFile,
        mut options: BuildOptions,
    ) -> Result<Self, BuildError> {
        if file.path.len() != 1 {
            return Err(BuildError::InvalidPath(file.path.join("/")));
        }
        let name = options.name.take().unwrap_or_else(|| file.path.remove(0));
        file.path = vec![name.clone()];
        Self::new(name, vec![file], true, options)
    }

    /// Plans a multi-file torrent. Entries are sorted by path component for canonical encoding.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid or conflicting paths, invalid options or unsupported geometry.
    pub fn multi(
        name: String,
        files: Vec<InputFile>,
        mut options: BuildOptions,
    ) -> Result<Self, BuildError> {
        let name = options.name.take().unwrap_or(name);
        Self::new(name, files, false, options)
    }

    fn new(
        name: String,
        files: Vec<InputFile>,
        single_file: bool,
        options: BuildOptions,
    ) -> Result<Self, BuildError> {
        encoding::validate_options(&options)?;
        let layout = layout::Layout::new(name, files, single_file, &options)?;
        Ok(Self { layout, options })
    }

    /// Protocol versions included in the plan.
    #[must_use]
    pub const fn format(&self) -> TorrentFormat {
        self.layout.format
    }

    /// Piece length in bytes.
    #[must_use]
    pub const fn piece_length(&self) -> u32 {
        self.layout.piece_length
    }

    /// Number of pieces in the torrent.
    #[must_use]
    pub const fn piece_count(&self) -> u32 {
        self.layout.piece_count
    }

    /// Total length of the real files.
    #[must_use]
    pub const fn content_bytes(&self) -> u64 {
        self.layout.content_bytes
    }

    /// Payload files and symlinks in layout order, paired with their original input indices.
    /// The position in this iterator is the file index used by the piece plan and assembler.
    pub fn files(&self) -> impl ExactSizeIterator<Item = (usize, &FileEntry)> {
        self.layout
            .files
            .iter()
            .map(|file| (file.input_index, &file.entry))
    }

    /// All planned pieces in torrent order. Real ranges are file-relative.
    pub fn pieces(&self) -> impl ExactSizeIterator<Item = PlannedPiece> + '_ {
        (0..self.piece_count()).map(|index| self.layout.piece(PieceIndex(index)))
    }

    /// The v2 byte ranges and Merkle geometry of one piece within a file.
    #[must_use]
    pub fn v2_piece(&self, file_index: usize, piece_in_file: u32) -> Option<V2Piece> {
        self.layout.v2_piece(file_index, piece_in_file)
    }

    /// Starts collecting the hashes required by this plan.
    #[must_use]
    pub fn assembler(&self) -> TorrentAssembler<'_> {
        TorrentAssembler::new(self)
    }
}

/// A span in a piece, in wire order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PieceRange {
    /// Real bytes to read from a source file.
    File {
        /// Index into the plan's files in layout order.
        file_index: usize,
        /// Byte range within that file.
        range: Range<u64>,
    },
    /// Zero bytes appended to the v1 hash for BEP 47 padding.
    Zeroes(u32),
}

/// Source ranges and optional v2 geometry for one torrent piece.
#[derive(Debug)]
pub struct PlannedPiece {
    /// Torrent-wide piece index, used to supply the v1 hash.
    pub index: PieceIndex,
    /// Source bytes in order, with any implicit v2 alignment gaps omitted.
    pub ranges: Vec<PieceRange>,
    /// V2 geometry when the format includes v2.
    pub v2: Option<V2Piece>,
}

/// The v2 leaves for one piece within a file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct V2Piece {
    /// Index into the plan's files in layout order.
    pub file_index: usize,
    /// Piece index relative to the file.
    pub piece_in_file: u32,
    offset: u64,
    length: u32,
    leaf_width: usize,
}

impl V2Piece {
    /// Actual number of leaves. The last leaf can be shorter than 16 KiB.
    #[must_use]
    pub const fn leaf_count(self) -> usize {
        self.length.div_ceil(BLOCK_SIZE) as usize
    }

    /// Width of the piece subtree, including any zero-hash padding.
    /// A file no larger than one piece uses the width of its own Merkle tree.
    #[must_use]
    pub const fn leaf_width(self) -> usize {
        self.leaf_width
    }

    /// Leaf indices and byte ranges, both relative to the start of the file.
    pub fn leaves(self) -> impl ExactSizeIterator<Item = (u64, Range<u64>)> {
        let end = self.offset + u64::from(self.length);
        (0..self.leaf_count()).map(move |index| {
            let start = self.offset + index as u64 * u64::from(BLOCK_SIZE);
            (
                start / u64::from(BLOCK_SIZE),
                start..(start + u64::from(BLOCK_SIZE)).min(end),
            )
        })
    }
}

/// Result of a validated torrent build.
#[derive(Debug)]
pub struct BuiltTorrent {
    /// Complete canonical bencoded `.torrent` bytes.
    bytes: Vec<u8>,
    /// Full v1 or v2 identity, or both for a hybrid torrent.
    pub info_hash: InfoHash,
    /// Piece length in bytes.
    pub piece_length: u32,
    /// Number of pieces in the torrent's piece space.
    pub piece_count: u32,
    /// Parsed metadata retained from the validation pass.
    pub metainfo: Metainfo,
    info_range: Range<usize>,
}

impl BuiltTorrent {
    /// Complete canonical bencoded torrent.
    #[must_use]
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Consumes the result and returns the bencoded torrent.
    #[must_use]
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }

    /// Exact bencoded info dictionary covered by the info hashes.
    #[must_use]
    pub fn info_bytes(&self) -> &[u8] {
        &self.bytes[self.info_range.clone()]
    }
}

/// Errors in the layout, supplied hashes or assembled metadata.
#[derive(Debug, thiserror::Error)]
pub enum BuildError {
    /// The selected inputs contain no files.
    #[error("no files to include")]
    NoFiles,
    /// A name or path cannot be represented as a portable torrent path.
    #[error("invalid torrent path: {0}")]
    InvalidPath(String),
    /// Entries have the same torrent path or one file would also have to be a directory.
    #[error("conflicting torrent path: {0}")]
    PathConflict(String),
    /// The piece size is unsupported for the selected format.
    #[error("invalid piece size {0}")]
    PieceSize(u32),
    /// An option is invalid.
    #[error("invalid build option: {0}")]
    InvalidOption(&'static str),
    /// The build exceeds a format or parser limit.
    #[error("torrent exceeds a limit: {0}")]
    Limit(&'static str),
    /// The hash does not fit the format, slot or leaf count in the plan.
    #[error("unexpected torrent hash: {0}")]
    UnexpectedHash(&'static str),
    /// The slot already has a hash or mixes individual leaves with a complete result.
    #[error("torrent hash already supplied: {0}")]
    DuplicateHash(&'static str),
    /// A required piece or leaf result has not been supplied.
    #[error("missing torrent hash: {0}")]
    MissingHash(&'static str),
    /// The generated torrent was rejected by the parser.
    #[error("generated torrent did not parse: {0}")]
    Parse(#[source] MetainfoError),
    /// The parsed torrent disagrees with the build plan.
    #[error("generated torrent did not round trip: {0}")]
    RoundTrip(&'static str),
}

/// Validates one unmodified, portable torrent path component.
///
/// # Errors
///
/// Returns an error when the component would be rejected or rewritten by the parser.
pub fn validate_component(part: &str) -> Result<(), BuildError> {
    match crate::path::sanitize_component(part.as_bytes()) {
        Ok(portable) if portable == part => Ok(()),
        _ => Err(BuildError::InvalidPath(part.to_owned())),
    }
}

/// Validates a relative torrent path component by component.
///
/// # Errors
///
/// Returns an error for an empty, overly deep or nonportable path.
pub fn validate_path(path: &[String]) -> Result<(), BuildError> {
    if path.is_empty() {
        return Err(BuildError::InvalidPath("empty path".into()));
    }
    if path.len() > crate::MAX_PATH_DEPTH {
        return Err(BuildError::Limit("path depth"));
    }
    path.iter().try_for_each(|part| validate_component(part))
}
