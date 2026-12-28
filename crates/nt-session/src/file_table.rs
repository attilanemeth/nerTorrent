//! Bounded file projections in metainfo order, including explicit padding.

use std::borrow::Cow;

use nt_core::{BLOCK_SIZE, Bitfield, PieceIndex};
use nt_metainfo::{FileEntry, Metainfo};
use nt_picker::Priority;

/// Parts to sample and the caller's allocation budget for a complete file table.
#[derive(Debug, Clone, Copy, Default)]
pub struct FileTableRequest {
    /// Maximum number of rows. Zero can be used to read only the count.
    pub max_rows: usize,
    /// Maximum cost of all rows and paths combined.
    pub max_bytes: usize,
    /// Budget charged per row.
    pub row_cost: usize,
    /// Budget charged per UTF-8 byte in a path. Zero omits paths.
    pub path_byte_cost: usize,
    /// Sample verified bytes and any received blocks currently held.
    pub completed_bytes: bool,
}

/// File rows in metainfo order. Includes every explicit metainfo entry.
#[derive(Debug, Default)]
pub struct FileTable {
    /// Number of metainfo files, or `None` if metadata is unavailable.
    pub count: Option<usize>,
    /// Rows, empty when the request budget cannot fit the whole table.
    pub rows: Vec<FileTableRow>,
    /// Combined row and path cost charged against the request budget.
    pub cost: usize,
}

/// One file in the projected table.
#[derive(Debug)]
pub struct FileTableRow {
    /// Slash-separated path with the torrent root prefix for multi-file metainfo.
    /// Empty when paths were omitted.
    pub path: String,
    /// File size in bytes.
    pub size: u64,
    /// Verified or held bytes within the file's range.
    pub completed_bytes: u64,
    /// Effective priority including whether the file is skipped.
    pub priority: Priority,
}

pub(crate) enum Coverage<'a> {
    Missing,
    Full,
    Blocks(Cow<'a, Bitfield>),
}

impl FileTable {
    /// Samples metainfo with known priorities and no data held.
    #[must_use]
    pub fn from_metainfo(
        meta: &Metainfo,
        mut request: FileTableRequest,
        priorities: impl FnMut(usize) -> Priority,
    ) -> Self {
        request.completed_bytes = false;
        Self::sample(meta, request, priorities, false, |_| Coverage::Missing)
    }

    pub(crate) fn sample<'a>(
        meta: &Metainfo,
        request: FileTableRequest,
        mut priority: impl FnMut(usize) -> Priority,
        all_pieces: bool,
        mut coverage: impl FnMut(PieceIndex) -> Coverage<'a>,
    ) -> Self {
        let count = meta.files.len();
        let mut table = Self {
            count: Some(count),
            ..Self::default()
        };
        let row_cost = count.saturating_mul(request.row_cost);
        if count > request.max_rows || row_cost > request.max_bytes {
            return table;
        }
        let names = request.path_byte_cost != 0;
        let mut cost = row_cost;
        if names {
            // Check the whole table before copying a path or reserving any row storage.
            for index in 0..meta.files.len() {
                cost = cost
                    .saturating_add(path_len(meta, index).saturating_mul(request.path_byte_cost));
                if cost > request.max_bytes {
                    return table;
                }
            }
        }

        // Adjacent files can share a piece. Sample its block map once and reuse it across
        // their ranges, including when many small files occupy the same piece.
        let mut last = None;
        table.rows = meta
            .files
            .iter()
            .enumerate()
            .map(|(index, file)| {
                let path = if names {
                    file_path(meta, index)
                } else {
                    String::new()
                };
                let completed_bytes = if !request.completed_bytes {
                    0
                } else if all_pieces {
                    file.length
                } else {
                    covered(meta.piece_length, file, |piece, from, to| {
                        if last.as_ref().is_none_or(|(index, _)| *index != piece) {
                            last = Some((piece, coverage(piece)));
                        }
                        match last.as_ref().map(|(_, held)| held) {
                            Some(Coverage::Full) => to - from,
                            Some(Coverage::Blocks(bits)) => covered_blocks(bits, from, to),
                            _ => 0,
                        }
                    })
                };
                FileTableRow {
                    path,
                    size: file.length,
                    completed_bytes,
                    priority: priority(index),
                }
            })
            .collect();
        table.cost = cost;
        table
    }
}

fn path_len(meta: &Metainfo, index: usize) -> usize {
    let relative = meta.storage_relative_path(index);
    relative.iter().map(String::len).sum::<usize>()
        + relative.len().saturating_sub(1)
        + if meta.is_single_file() {
            0
        } else {
            meta.storage_root_name().len() + 1
        }
}

fn file_path(meta: &Metainfo, index: usize) -> String {
    let mut path = String::with_capacity(path_len(meta, index));
    if !meta.is_single_file() {
        path.push_str(meta.storage_root_name());
    }
    for component in meta.storage_relative_path(index) {
        if !path.is_empty() {
            path.push('/');
        }
        path.push_str(component);
    }
    path
}

fn covered(
    piece_length: u32,
    file: &FileEntry,
    mut bytes: impl FnMut(PieceIndex, u64, u64) -> u64,
) -> u64 {
    if file.length == 0 {
        return 0;
    }
    let piece_length = u64::from(piece_length);
    (file.offset / piece_length..file.end().div_ceil(piece_length))
        .map(|piece| {
            let start = piece * piece_length;
            let from = file.offset.saturating_sub(start);
            let to = (file.end() - start).min(piece_length);
            bytes(PieceIndex(piece as u32), from, to)
        })
        .sum()
}

fn covered_blocks(bits: &Bitfield, from: u64, to: u64) -> u64 {
    let block_length = u64::from(BLOCK_SIZE);
    (from / block_length..to.div_ceil(block_length))
        .filter(|&block| bits.get(block as u32))
        .map(|block| {
            let start = block * block_length;
            (start + block_length).min(to) - start.max(from)
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mapped_paths_charge_exact_bytes_before_sampling() {
        let mut meta = Metainfo::from_info_bytes(
            b"d6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:aaaaaaaaaaaaaaaaaaaae",
        )
        .unwrap();
        meta.set_storage_path_mappings(vec![("x".into(), "nested/longer-name".into())])
            .unwrap();
        let request = FileTableRequest {
            max_rows: 1,
            max_bytes: 5 + "nested/longer-name".len() * 2,
            row_cost: 5,
            path_byte_cost: 2,
            completed_bytes: true,
        };
        let rejected = FileTable::sample(
            &meta,
            FileTableRequest {
                max_bytes: request.max_bytes - 1,
                ..request
            },
            |_| panic!("sampled priority before rejecting mapped paths"),
            false,
            |_| panic!("sampled coverage before rejecting mapped paths"),
        );
        assert!(rejected.rows.is_empty());
        let accepted = FileTable::from_metainfo(&meta, request, |_| Priority::Normal);
        assert_eq!(accepted.rows[0].path, "nested/longer-name");
        assert_eq!(accepted.cost, request.max_bytes);
        let numeric = FileTable::from_metainfo(
            &meta,
            FileTableRequest {
                max_bytes: 5,
                path_byte_cost: 0,
                ..request
            },
            |_| Priority::Normal,
        );
        assert_eq!(numeric.rows.len(), 1);
        assert_eq!(numeric.rows[0].path.capacity(), 0);
    }

    #[test]
    fn path_budget_rejects_before_sampling_and_numeric_rows_have_no_path_allocation() {
        let meta = Metainfo::from_info_bytes(
            b"d5:filesld6:lengthi1e4:pathl8:file-oneeed6:lengthi1e4:pathl8:file-twoeee4:name4:root12:piece lengthi16384e6:pieces20:aaaaaaaaaaaaaaaaaaaae",
        ).unwrap();
        let request = FileTableRequest {
            max_rows: 2,
            max_bytes: 36,
            row_cost: 5,
            path_byte_cost: 2,
            completed_bytes: true,
        };
        let rejected = FileTable::sample(
            &meta,
            request,
            |_| panic!("sampled priority"),
            false,
            |_| panic!("sampled coverage"),
        );
        assert_eq!(rejected.count, Some(2));
        assert_eq!(rejected.rows.capacity(), 0);

        let numeric = FileTable::sample(
            &meta,
            FileTableRequest {
                path_byte_cost: 0,
                completed_bytes: false,
                ..request
            },
            |_| Priority::Normal,
            false,
            |_| panic!("sampled coverage"),
        );
        assert_eq!(numeric.cost, 10);
        assert_eq!(numeric.rows.len(), 2);
        assert!(numeric.rows.iter().all(|row| row.path.capacity() == 0));
    }
}
