//! Pure mappings between BEP 52 pieces and physical file ranges.

use nt_core::PieceIndex;
use nt_metainfo::{Metainfo, V2File, merkle};

use crate::FileSlice;

/// A real piece in one file. The last piece can be short even in a hybrid torrent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FilePiece {
    /// Index into [`Metainfo::files`].
    pub file: usize,
    /// Zero-based piece index within the file.
    pub piece_in_file: u32,
    /// Piece index in torrent address space, shared between v1 and v2 for a hybrid torrent.
    pub piece: PieceIndex,
    /// Byte offset of the piece in the file.
    pub file_offset: u64,
    /// Number of real bytes in the piece.
    pub len: u32,
}

impl FilePiece {
    /// Maps a nonempty byte range within this piece to physical storage.
    #[must_use]
    pub fn slice(self, offset: u32, len: u32) -> Option<FileSlice> {
        if len == 0 || offset.checked_add(len)? > self.len {
            return None;
        }
        Some(FileSlice {
            file: self.file,
            file_offset: self.file_offset.checked_add(u64::from(offset))?,
            len,
            pad: false,
        })
    }
}

/// Borrowed storage geometry for the v2 view of a v2-only or hybrid torrent.
///
/// Gaps after short pieces have no physical ranges. In a hybrid torrent, file indices
/// still refer to the list with BEP 47 pad entries, which the v2 view skips.
#[derive(Debug, Clone, Copy)]
pub struct V2Layout<'a> {
    metainfo: &'a Metainfo,
}

impl<'a> V2Layout<'a> {
    /// Builds the v2 view of parsed metadata. Returns `None` for v1-only metadata.
    #[must_use]
    pub fn new(metainfo: &'a Metainfo) -> Option<Self> {
        metainfo.info_hash.v2()?;
        merkle::blocks_per_piece(metainfo.piece_length)?;
        Some(Self { metainfo })
    }

    /// Describes a piece by file index and its index within that file.
    #[must_use]
    pub fn file_piece(self, file: usize, piece_in_file: u32) -> Option<FilePiece> {
        let entry = self.metainfo.v2_file(file)?;
        if piece_in_file >= entry.piece_count() {
            return None;
        }
        Some(describe(file, entry, piece_in_file))
    }

    /// Iterates over a real file's pieces in order. Empty files yield an empty iterator.
    pub fn pieces(self, file: usize) -> Option<impl ExactSizeIterator<Item = FilePiece> + 'a> {
        let entry = self.metainfo.v2_file(file)?;
        Some((0..entry.piece_count()).map(move |index| describe(file, entry, index)))
    }

    /// Finds the real file piece for a torrent-wide v2 piece index.
    #[must_use]
    pub fn piece(self, piece: PieceIndex) -> Option<FilePiece> {
        if piece.0 >= self.metainfo.num_pieces() {
            return None;
        }
        let start = self.metainfo.piece_offset(piece);
        let file = self
            .metainfo
            .files
            .partition_point(|file| file.offset <= start)
            .checked_sub(1)?;
        let entry = self.metainfo.v2_file(file)?;
        let relative = start - entry.entry().offset;
        let piece_in_file = u32::try_from(relative / u64::from(entry.piece_length())).ok()?;
        self.file_piece(file, piece_in_file)
            .filter(|item| item.piece == piece)
    }

    /// Maps a nonempty torrent piece range to one physical file range.
    #[must_use]
    pub fn slice(self, piece: PieceIndex, offset: u32, len: u32) -> Option<FileSlice> {
        self.piece(piece)?.slice(offset, len)
    }

    /// Maps a nonempty physical file range to its piece and offset within that piece.
    /// A range that crosses a piece boundary or lies in padding has no such mapping.
    #[must_use]
    pub fn locate(self, slice: FileSlice) -> Option<(FilePiece, u32)> {
        if slice.pad {
            return None;
        }
        let piece_length = u64::from(self.metainfo.piece_length);
        let piece_in_file = u32::try_from(slice.file_offset / piece_length).ok()?;
        let offset = (slice.file_offset % piece_length) as u32;
        let piece = self.file_piece(slice.file, piece_in_file)?;
        (piece.slice(offset, slice.len)? == slice).then_some((piece, offset))
    }
}

// Parsed metadata aligns every nonempty v2 file and bounds its final global piece index.
fn describe(file: usize, entry: V2File<'_>, piece_in_file: u32) -> FilePiece {
    let piece_length = u64::from(entry.piece_length());
    let file_offset = u64::from(piece_in_file) * piece_length;
    FilePiece {
        file,
        piece_in_file,
        piece: PieceIndex((entry.entry().offset / piece_length) as u32 + piece_in_file),
        file_offset,
        len: (entry.entry().length - file_offset).min(piece_length) as u32,
    }
}

#[cfg(test)]
mod tests;
