use nt_bencode::Dict;

use crate::path::sanitize_component;
use crate::{FileEntry, PathError};

/// Maximum number of warnings retained by the metainfo parser.
pub const MAX_METAINFO_WARNINGS: usize = 64;

/// A recoverable problem found while parsing metainfo.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum MetainfoWarning {
    /// A BEP 47 entry was retained as a zero-length symlink with no usable target.
    SymlinkNeutralized {
        /// Index into [`crate::Metainfo::files`], including padding entries.
        file_index: usize,
        /// Why the target was discarded.
        reason: SymlinkNeutralizationReason,
    },
}

/// Why a BEP 47 symlink target was discarded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SymlinkNeutralizationReason {
    /// The `symlink path` field is absent or has the wrong type.
    InvalidTargetField,
    /// The target or one of its components failed path sanitisation.
    InvalidComponent(PathError),
    /// The target starts with a Windows drive prefix.
    DrivePrefix,
    /// The target exceeds the configured path depth.
    PathDepth,
    /// The target does not directly name a payload file or a directory containing one.
    UnlistedTarget,
    /// The v1 and v2 views disagree on the symlink attribute or target.
    HybridMismatch,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ParseWarnings {
    pub(crate) retained: Vec<MetainfoWarning>,
    pub(crate) dropped: usize,
}

impl ParseWarnings {
    pub(crate) fn neutralized(&mut self, file_index: usize, reason: SymlinkNeutralizationReason) {
        if self.retained.len() < MAX_METAINFO_WARNINGS {
            self.retained
                .push(MetainfoWarning::SymlinkNeutralized { file_index, reason });
        } else {
            self.dropped += 1;
        }
    }
}

pub(crate) fn parse_target(
    dict: &Dict<'_>,
    max_path_depth: usize,
) -> Result<Vec<String>, SymlinkNeutralizationReason> {
    use SymlinkNeutralizationReason::{
        DrivePrefix, InvalidComponent, InvalidTargetField, PathDepth,
    };

    let target = dict.get_list(b"symlink path").ok_or(InvalidTargetField)?;
    if target.is_empty() {
        return Err(InvalidComponent(PathError::Empty));
    }
    if target.len() > max_path_depth {
        return Err(PathDepth);
    }
    target
        .iter()
        .enumerate()
        .map(|(index, component)| {
            let raw = component.as_bytes().ok_or(InvalidTargetField)?;
            // Check drive prefixes before the general sanitizer rewrites colons.
            if index == 0 && matches!(raw, [drive, b':', ..] if drive.is_ascii_alphabetic()) {
                return Err(DrivePrefix);
            }
            sanitize_component(raw).map_err(InvalidComponent)
        })
        .collect()
}

pub(crate) fn invalid_symlink_targets<'a>(
    files: impl Iterator<Item = &'a FileEntry> + Clone,
) -> impl Iterator<Item = usize> {
    let mut paths = None;
    files.clone().enumerate().filter_map(move |(index, file)| {
        let target = file.symlink_target.as_deref()?;
        let paths = paths.get_or_insert_with(|| {
            // Only concrete payload paths establish containment. Prefixes name their directories.
            let mut paths: Vec<_> = files
                .clone()
                .filter(|file| !file.pad && !file.is_symlink())
                .map(|file| file.path.as_slice())
                .collect();
            paths.sort_unstable();
            paths
        });
        let first = paths.partition_point(|&path| path < target);
        (!paths
            .get(first)
            .is_some_and(|path| path.starts_with(target)))
        .then_some(index)
    })
}
