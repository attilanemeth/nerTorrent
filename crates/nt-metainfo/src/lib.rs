//! Torrent metainfo and magnet links: v1, v2 (BEP 52) and hybrid (sans-IO).
//!
//! [`Metainfo::from_bytes`] parses a `.torrent`, validating everything against sanity limits
//! and sanitising all file paths so they are safe to join onto a download directory.
//! [`Metainfo::file_slices`] maps a piece to per-file ranges for storage. [`merkle`] holds the
//! BEP 52 tree helpers. [`Magnet`] parses info-hash links and [`MutableMagnet`] parses BEP 46 links.
//!
//! BEP 47 symlinks are metadata-only. Targets must address a regular file or a directory
//! containing regular files in the torrent, using paths relative to the torrent root.
//! Like libtorrent, the parser assigns symlinks zero length in both v1 and v2, regardless
//! of the encoded `length`. Invalid targets and hybrid target disagreements leave a symlink
//! entry with no target and produce a bounded parse warning. The builder requires zero-length
//! symlinks with valid targets.

#![forbid(unsafe_code)]

mod content_check;
mod decode;
mod error;
mod magnet;
pub mod merkle;
mod metainfo;
pub mod path;
mod storage_paths;
mod symlink;
mod v2;

pub mod builder;

pub use content_check::{
    ContentCheck, ContentFile, ContentProfile, ContentRisk, Finding, MAX_SAMPLES, Reason,
    ReasonSet, check_content, check_files, display_path, for_each_finding,
};
pub use error::{MagnetError, MetainfoError, PathError, ReadMetainfoError};
pub use magnet::{
    MAX_MAGNET_SALT_BYTES, MAX_PARAMETER_VALUES, MAX_URI_LEN, Magnet, MagnetLimits, MutableMagnet,
    MutableMagnetError,
};
pub use metainfo::{
    FileEntry, FileSlice, FileSlices, MAX_FILE_TREE_NODES, MAX_FILES, MAX_NAME_BYTES,
    MAX_PATH_COMPONENTS, MAX_PATH_DEPTH, MAX_PIECE_LAYERS_BYTES, MAX_PIECE_LENGTH, MAX_PIECES,
    Metainfo, MetainfoLimits, replace_torrent_trackers, torrent_file_bytes,
};
pub use path::MAX_COMPONENT_LEN;
pub use storage_paths::{
    MAX_STORAGE_PATH_MAPPING_BYTES, MAX_STORAGE_PATH_MAPPINGS, StoragePathMappingError,
};
pub use symlink::{MAX_METAINFO_WARNINGS, MetainfoWarning, SymlinkNeutralizationReason};
pub use v2::V2File;

#[cfg(test)]
mod tests;
