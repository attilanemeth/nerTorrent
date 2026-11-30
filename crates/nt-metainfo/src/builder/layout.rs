use std::collections::HashSet;

use nt_core::{BLOCK_SIZE, PieceIndex};

use super::{
    BuildError, BuildOptions, InputFile, PieceRange, PieceSize, PlannedPiece, TorrentFormat,
    V2Piece, automatic_piece_size, validate_component, validate_path,
};
use crate::symlink::invalid_symlink_targets;
use crate::{FileEntry, MAX_FILES, MAX_NAME_BYTES, MAX_PIECE_LENGTH};

// Match the parser's default piece-count budget from the metainfo resource-limits change.
const MAX_BUILD_PIECES: u64 = 2 * 1024 * 1024;

#[derive(Debug)]
pub(super) struct PlannedFile {
    pub input_index: usize,
    pub entry: FileEntry,
    pub padding: Option<FileEntry>,
}

#[derive(Debug)]
pub(super) struct Layout {
    pub name: String,
    pub single_file: bool,
    pub files: Vec<PlannedFile>,
    pub format: TorrentFormat,
    pub content_bytes: u64,
    pub piece_length: u32,
    pub piece_count: u32,
}

impl Layout {
    pub fn new(
        name: String,
        input_files: Vec<InputFile>,
        single_file: bool,
        options: &BuildOptions,
    ) -> Result<Self, BuildError> {
        validate_component(&name)?;
        let input = validate_files(input_files)?;
        let content_bytes = input.iter().try_fold(0u64, |total, (_, file)| {
            total
                .checked_add(file.length)
                .ok_or(BuildError::Limit("total file length"))
        })?;
        let piece_length = match options.piece_size {
            PieceSize::Auto => automatic_piece_size(content_bytes),
            PieceSize::Bytes(size) => size,
        };
        let format = options.format;
        if !(1..=MAX_PIECE_LENGTH).contains(&piece_length)
            || (format.has_v2() && (piece_length < BLOCK_SIZE || !piece_length.is_power_of_two()))
        {
            return Err(BuildError::PieceSize(piece_length));
        }

        let piece_bytes = u64::from(piece_length);
        let pad_directory = (format == TorrentFormat::Hybrid
            && input.len() > 1
            && input.iter().any(|(_, file)| file.length % piece_bytes != 0))
        .then(|| pad_directory(&input));
        let mut offset = 0u64;
        let mut files = Vec::with_capacity(input.len());
        let mut v1_entries = input.len();
        let mut path_bytes = name.len();

        for (input_index, file) in input {
            let length = file.length;
            let aligned_length = length.div_ceil(piece_bytes).checked_mul(piece_bytes);
            let entry = FileEntry {
                path: file.path,
                length,
                offset,
                pad: false,
                executable: file.executable,
                hidden: file.hidden,
                symlink: file.symlink_target.is_some(),
                symlink_target: file.symlink_target,
                sha1: file.sha1,
                pieces_root: None,
            };
            offset = add_length(offset, length)?;
            let padding = if let Some(directory) = &pad_directory {
                let pad_length =
                    aligned_length.ok_or(BuildError::Limit("aligned file length"))? - length;
                if pad_length == 0 {
                    None
                } else {
                    let pad = FileEntry {
                        path: vec![directory.clone(), pad_length.to_string()],
                        length: pad_length,
                        offset,
                        pad: true,
                        executable: false,
                        hidden: false,
                        symlink: false,
                        symlink_target: None,
                        sha1: None,
                        pieces_root: None,
                    };
                    offset = add_length(offset, pad_length)?;
                    v1_entries += 1;
                    path_bytes += path_length(&pad.path);
                    Some(pad)
                }
            } else {
                None
            };
            if format == TorrentFormat::V2 {
                // V2 aligns file offsets without putting synthetic files in the file tree.
                offset = add_length(
                    entry.offset,
                    aligned_length.ok_or(BuildError::Limit("aligned file length"))?,
                )?;
            }
            if format.has_v1() && !single_file {
                path_bytes += path_length(&entry.path);
            }
            if format.has_v2() {
                // The parser retains a full path for each v2 file, including shared prefixes.
                path_bytes += path_length(&entry.path);
            }
            if let Some(target) = &entry.symlink_target {
                path_bytes += path_length(target)
                    * if format == TorrentFormat::Hybrid {
                        2
                    } else {
                        1
                    };
            }
            if v1_entries > MAX_FILES {
                return Err(BuildError::Limit("file count including padding"));
            }
            if path_bytes > MAX_NAME_BYTES {
                return Err(BuildError::Limit("total path bytes"));
            }
            files.push(PlannedFile {
                input_index,
                entry,
                padding,
            });
        }
        if invalid_symlink_targets(files.iter().map(|file| &file.entry))
            .next()
            .is_some()
        {
            return Err(BuildError::InvalidOption(
                "symlink target must name a payload file or directory",
            ));
        }
        let piece_count = offset.div_ceil(piece_bytes);
        if piece_count > MAX_BUILD_PIECES {
            return Err(BuildError::Limit("piece count"));
        }
        Ok(Self {
            name,
            single_file,
            files,
            format,
            content_bytes,
            piece_length,
            piece_count: piece_count as u32,
        })
    }

    pub fn piece(&self, index: PieceIndex) -> PlannedPiece {
        let piece_length = u64::from(self.piece_length);
        let start = u64::from(index.0) * piece_length;
        let end = start + piece_length;
        let first = self.files.partition_point(|file| {
            let last = file.padding.as_ref().unwrap_or(&file.entry);
            last.offset + last.length <= start
        });
        let mut ranges = Vec::new();
        let mut v2 = None;
        for (file_index, file) in self.files.iter().enumerate().skip(first) {
            let entry = &file.entry;
            if entry.offset >= end {
                break;
            }
            let first_byte = entry.offset.max(start);
            let end_byte = (entry.offset + entry.length).min(end);
            if first_byte < end_byte {
                ranges.push(PieceRange::File {
                    file_index,
                    range: first_byte - entry.offset..end_byte - entry.offset,
                });
                if self.format.has_v2() {
                    v2 = self.v2_piece(
                        file_index,
                        ((first_byte - entry.offset) / piece_length) as u32,
                    );
                }
            }
            if let Some(pad) = &file.padding {
                let length = (pad.offset + pad.length)
                    .min(end)
                    .saturating_sub(pad.offset.max(start));
                if length != 0 {
                    ranges.push(PieceRange::Zeroes(length as u32));
                }
            }
        }
        PlannedPiece { index, ranges, v2 }
    }

    pub fn v2_piece(&self, file_index: usize, piece_in_file: u32) -> Option<V2Piece> {
        if !self.format.has_v2() {
            return None;
        }
        let file_len = self.files.get(file_index)?.entry.length;
        let offset = u64::from(piece_in_file) * u64::from(self.piece_length);
        let remaining = file_len.checked_sub(offset)?;
        if remaining == 0 {
            return None;
        }
        let length = remaining.min(u64::from(self.piece_length)) as u32;
        let leaf_width = if file_len <= u64::from(self.piece_length) {
            length.div_ceil(BLOCK_SIZE).next_power_of_two()
        } else {
            self.piece_length / BLOCK_SIZE
        } as usize;
        Some(V2Piece {
            file_index,
            piece_in_file,
            offset,
            length,
            leaf_width,
        })
    }

    pub fn entries(&self) -> impl Iterator<Item = &FileEntry> {
        self.files
            .iter()
            .flat_map(|file| std::iter::once(&file.entry).chain(file.padding.as_ref()))
    }
}

fn validate_files(input: Vec<InputFile>) -> Result<Vec<(usize, InputFile)>, BuildError> {
    if input.is_empty() {
        return Err(BuildError::NoFiles);
    }
    if input.len() > MAX_FILES {
        return Err(BuildError::Limit("file count"));
    }
    for file in &input {
        if file.length > i64::MAX as u64 {
            return Err(BuildError::Limit("file length"));
        }
        validate_path(&file.path)?;
        if let Some(target) = &file.symlink_target {
            if file.length != 0 {
                return Err(BuildError::InvalidOption("symlink length must be zero"));
            }
            validate_path(target)?;
        }
    }
    // UTF-8 component order is the bytewise dictionary-key order.
    let mut files: Vec<_> = input.into_iter().enumerate().collect();
    files.sort_unstable_by(|(_, left), (_, right)| left.path.cmp(&right.path));
    for pair in files.windows(2) {
        if pair[1].1.path.starts_with(&pair[0].1.path) {
            return Err(BuildError::PathConflict(pair[0].1.path.join("/")));
        }
    }
    Ok(files)
}

fn add_length(offset: u64, length: u64) -> Result<u64, BuildError> {
    offset
        .checked_add(length)
        .ok_or(BuildError::Limit("torrent byte space"))
}

fn path_length(path: &[String]) -> usize {
    path.iter().map(String::len).sum()
}

fn pad_directory(input: &[(usize, InputFile)]) -> String {
    // BEP 47 recommends `.pad/<length>`. Avoid shadowing real content at that path.
    let roots: HashSet<_> = input
        .iter()
        .map(|(_, file)| file.path[0].as_str())
        .collect();
    let mut directory = String::from(".pad");
    for suffix in 1..=roots.len() {
        if !roots.contains(directory.as_str()) {
            break;
        }
        directory = format!(".pad.{suffix}");
    }
    directory
}
