//! Error types.

/// Why a path component was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PathError {
    /// Component is empty (or empty after trimming trailing dots and spaces).
    #[error("empty path component")]
    Empty,
    /// Component is `.` or `..`.
    #[error("path traversal component")]
    Traversal,
    /// Component contains a path separator or NUL.
    #[error("path separator or NUL inside component")]
    Separator,
    /// Component is longer than 255 bytes.
    #[error("path component too long")]
    TooLong,
}

/// Error parsing a `.torrent` file or bare info dictionary.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MetainfoError {
    /// Not valid bencode.
    #[error(transparent)]
    Bencode(#[from] nt_bencode::Error),
    /// A required key is missing or has the wrong type.
    #[error("missing or invalid field `{0}`")]
    Field(&'static str),
    /// `meta version` is present but not 2.
    #[error("unsupported meta version {0}")]
    MetaVersion(i64),
    /// Neither v1 nor v2 fields are present.
    #[error("torrent has neither v1 nor v2 metadata")]
    NoMetadata,
    /// The supplied verified hash variant disagrees with the info dictionary version.
    #[error("verified info hash version does not match the info dictionary")]
    InfoHashVersion,
    /// The torrent contains no files.
    #[error("torrent has no files")]
    NoFiles,
    /// Piece length is out of range or (for v2) not a power of two >= 16 KiB.
    #[error("invalid piece length {0}")]
    PieceLength(i64),
    /// `pieces` length does not match the number of pieces.
    #[error("`pieces` length does not match file sizes")]
    PiecesLength,
    /// A file length is negative or the total overflows.
    #[error("invalid file length")]
    FileLength,
    /// A torrent resource budget was exceeded.
    #[error("torrent exceeds a sanity limit: {0}")]
    Limit(&'static str),
    /// A path component is unsafe.
    #[error("unsafe path: {0}")]
    Path(#[from] PathError),
    /// Legacy error for an invalid symlink target. The parser now reports this via
    /// [`crate::MetainfoWarning::SymlinkNeutralized`].
    #[error("invalid symlink target")]
    SymlinkTarget,
    /// Two files share a path.
    #[error("duplicate file path")]
    DuplicatePath,
    /// Two output paths share a normalised name or have a file/directory conflict.
    #[error("conflicting file paths: {first:?} and {second:?}")]
    PathConflict {
        /// First conflicting path.
        first: String,
        /// Second conflicting path.
        second: String,
    },
    /// A v2 piece layer is malformed or does not match its `pieces root`.
    #[error("invalid piece layer")]
    PieceLayer,
    /// The v1 and v2 file lists or piece alignment disagree.
    #[error("hybrid torrent: v1 and v2 file layouts disagree")]
    HybridMismatch,
}

/// Error reading and parsing a `.torrent` from a reader.
#[derive(Debug, thiserror::Error)]
pub enum ReadMetainfoError {
    /// The reader failed before reaching the end of the input.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// The input exceeds the encoded byte budget.
    #[error("torrent exceeds the {limit}-byte input limit")]
    TooLarge {
        /// Maximum accepted encoded bytes.
        limit: usize,
    },
    /// The bytes were read successfully but could not be parsed as metainfo.
    #[error(transparent)]
    Parse(#[from] MetainfoError),
}

/// Error parsing a magnet link.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MagnetError {
    /// Not a `magnet:?` URI.
    #[error("not a magnet URI")]
    Scheme,
    /// URI is longer than the accepted maximum.
    #[error("magnet URI too long")]
    TooLong,
    /// Bad `%XX` escape.
    #[error("invalid percent-encoding")]
    Percent,
    /// An `xt` value is malformed.
    #[error("invalid info hash in `xt`")]
    BadInfoHash,
    /// Two hashes of the same version differ or an info hash is paired with a BEP 46 source.
    #[error("conflicting torrent identities")]
    Conflict,
    /// No usable `xt=urn:btih:` or `xt=urn:btmh:` parameter.
    #[error("no info hash in magnet URI")]
    NoInfoHash,
}
