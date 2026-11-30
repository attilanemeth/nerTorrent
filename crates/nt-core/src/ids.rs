use std::fmt;

use crate::Id20;

/// A peer id (20 bytes, BEP 20 style).
pub type PeerId = Id20;

/// Zero-based index of a piece within a torrent.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default, Debug)]
pub struct PieceIndex(pub u32);

impl PieceIndex {
    /// As a `usize` for indexing.
    #[must_use]
    pub const fn get(self) -> usize {
        self.0 as usize
    }
}

impl fmt::Display for PieceIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl From<u32> for PieceIndex {
    fn from(v: u32) -> Self {
        Self(v)
    }
}

/// A block within a piece: what a `request`, `piece` or `cancel` message refers to.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug)]
pub struct BlockRef {
    /// Piece the block belongs to.
    pub piece: PieceIndex,
    /// Byte offset within the piece.
    pub offset: u32,
    /// Length in bytes (normally [`crate::BLOCK_SIZE`], shorter for the last block).
    pub len: u32,
}

impl BlockRef {
    /// Block number within the piece, assuming [`crate::BLOCK_SIZE`] alignment.
    #[must_use]
    pub const fn block_index(&self) -> u32 {
        self.offset / crate::BLOCK_SIZE
    }
}
