use std::ops::Range;

use nt_core::Id32;

use crate::{FileEntry, Metainfo, merkle};

/// Borrowed BEP 52 metadata for a real (possibly empty) file.
#[derive(Clone, Copy, Debug)]
pub struct V2File<'a> {
    entry: &'a FileEntry,
    piece_length: u32,
    piece_count: u32,
    piece_layer: Option<&'a [Id32]>,
}

impl<'a> V2File<'a> {
    /// The corresponding entry in the torrent's file list.
    #[must_use]
    pub const fn entry(self) -> &'a FileEntry {
        self.entry
    }

    /// Nominal piece length.
    #[must_use]
    pub const fn piece_length(self) -> u32 {
        self.piece_length
    }

    /// Number of pieces occupied by this file, zero for an empty file.
    #[must_use]
    pub const fn piece_count(self) -> u32 {
        self.piece_count
    }

    /// Root of the file's Merkle tree, absent for an empty file.
    #[must_use]
    pub const fn pieces_root(self) -> Option<Id32> {
        self.entry.pieces_root
    }

    /// Parsed and authenticated piece hashes, if present for a multi-piece file.
    #[must_use]
    pub const fn piece_layer(self) -> Option<&'a [Id32]> {
        self.piece_layer
    }
}

impl Metainfo {
    /// BEP 52 payload metadata by index into [`Self::files`]. V1-only torrents, padding
    /// entries and symlinks have no v2 payload metadata.
    #[must_use]
    pub fn v2_file(&self, file_index: usize) -> Option<V2File<'_>> {
        self.info_hash.v2()?;
        merkle::blocks_per_piece(self.piece_length)?;
        let entry = self
            .files
            .get(file_index)
            .filter(|file| !file.pad && !file.is_symlink())?;
        let piece_count =
            u32::try_from(entry.length.div_ceil(u64::from(self.piece_length))).ok()?;
        Some(V2File {
            entry,
            piece_length: self.piece_length,
            piece_count,
            piece_layer: if piece_count > 1 {
                self.piece_layer(file_index)
            } else {
                None
            },
        })
    }

    /// Original bencoded path components of the v2 file, excluding its properties key.
    /// Indices refer to [`Self::files`], including for hybrid torrents.
    #[must_use]
    pub fn v2_file_tree_path(
        &self,
        file_index: usize,
    ) -> Option<impl ExactSizeIterator<Item = &[u8]> + '_> {
        self.files.get(file_index).filter(|file| !file.pad)?;
        let paths = self.v2_paths.as_deref()?;
        let position = paths
            .files
            .binary_search_by_key(&file_index, |file| file.index)
            .ok()?;
        Some(paths.path(position, self.raw_info()))
    }

    /// Finds an index into [`Self::files`] by exact v2 file tree path bytes.
    #[must_use]
    pub fn v2_file_index(&self, path: &[&[u8]]) -> Option<usize> {
        let paths = self.v2_paths.as_deref()?;
        let position = paths
            .by_path
            .binary_search_by(|&position| {
                paths
                    .path(position, self.raw_info())
                    .cmp(path.iter().copied())
            })
            .ok()?;
        let index = paths.files[paths.by_path[position]].index;
        self.files.get(index).filter(|file| !file.pad)?;
        Some(index)
    }
}

#[derive(Debug, Clone)]
struct FilePath {
    index: usize,
    components: Range<usize>,
}

/// Offsets into the retained info bytes, with a separate sort order for path lookups.
#[derive(Debug, Clone, Default)]
pub(crate) struct FileTreePaths {
    files: Vec<FilePath>,
    components: Vec<Range<usize>>,
    by_path: Vec<usize>,
}

impl FileTreePaths {
    pub(crate) fn push(&mut self, index: usize, path: &[Range<usize>]) {
        let start = self.components.len();
        self.components.extend_from_slice(path);
        self.files.push(FilePath {
            index,
            components: start..self.components.len(),
        });
    }

    pub(crate) fn set_file_indices(&mut self, indices: impl Iterator<Item = usize>) {
        for (file, index) in self.files.iter_mut().zip(indices) {
            file.index = index;
        }
    }

    pub(crate) fn index_paths(&mut self, raw: &[u8]) {
        let mut by_path: Vec<_> = (0..self.files.len()).collect();
        // The parser also accepts dictionaries with unsorted keys.
        by_path.sort_unstable_by(|&left, &right| self.path(left, raw).cmp(self.path(right, raw)));
        self.by_path = by_path;
    }

    fn path<'a>(
        &'a self,
        position: usize,
        raw: &'a [u8],
    ) -> impl ExactSizeIterator<Item = &'a [u8]> {
        self.components[self.files[position].components.clone()]
            .iter()
            .map(|range| &raw[range.clone()])
    }
}
