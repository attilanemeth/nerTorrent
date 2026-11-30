//! BEP 52 download verification.
//!
//! Use [`FileVerifier`] to select the expected root and width for a file piece. For
//! block-at-a-time downloads, submit [`Piece::block_job`] to the existing pool as blocks
//! arrive, record the returned digests in a [`PieceVerifier`], then submit its completed
//! state with [`crate::HasherPool::try_submit_v2`]. A whole piece can use the same pool
//! through [`VerificationJob::piece`].

use bytes::Bytes;
use nt_core::{BLOCK_SIZE, Bitfield, Id32};
use nt_metainfo::{MAX_PIECE_LENGTH, V2File, merkle};

use crate::{HashAlgo, HashJob, HashOutput, sha256};

mod job;

pub use job::{V2QueueFull, VerificationJob};

/// Verification failure or invalid verification input.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum VerifyError {
    /// Piece length lies outside nertorrent's supported BEP 52 sizes.
    #[error("invalid v2 piece length {0}")]
    PieceLength(u32),
    /// An empty file has a root, or a nonempty file has none.
    #[error("v2 pieces root does not match file geometry")]
    PiecesRoot,
    /// A multi-piece file has no piece layer yet (e.g. a magnet).
    #[error("v2 piece layer is unavailable")]
    MissingPieceLayer,
    /// The layer has the wrong number of entries or fails authentication.
    #[error("invalid v2 piece layer")]
    PieceLayer,
    /// The file-relative piece index is out of range.
    #[error("v2 piece {0} is outside its file")]
    PieceIndex(u32),
    /// The block index is outside the piece's real data.
    #[error("v2 block {0} is outside its piece")]
    BlockIndex(u32),
    /// The file, piece or block payload has the wrong number of bytes.
    #[error("v2 payload has {actual} bytes, expected {expected}")]
    DataLength {
        /// Required length.
        expected: u64,
        /// Supplied length.
        actual: u64,
    },
    /// Verification was requested before all real blocks were recorded.
    #[error("v2 piece is missing {0} block hashes")]
    Incomplete(u32),
    /// Reference leaf hashes could not be authenticated to the expected piece root.
    #[error("invalid v2 leaf hashes")]
    LeafHashes,
    /// The real data does not match the expected Merkle root.
    #[error("v2 piece {piece_in_file} failed verification")]
    PieceMismatch {
        /// Zero-based index within the file.
        piece_in_file: u32,
        /// Zero-based block indices within the piece, in order. Absent when a
        /// multi-block piece failed and no reference leaves were supplied.
        blocks: Option<Vec<u32>>,
    },
}

/// Expected hashes and geometry for one file. The piece layer is borrowed without copying.
#[derive(Debug, Clone, Copy)]
pub struct FileVerifier<'a> {
    file_length: u64,
    piece_length: u32,
    piece_count: u32,
    blocks_per_piece: usize,
    pieces_root: Option<Id32>,
    piece_layer: Option<&'a [Id32]>,
}

impl<'a> FileVerifier<'a> {
    /// Creates a verifier and authenticates a supplied piece layer against the file root.
    /// For a file of at most one piece, pass no piece layer. For an empty file, pass no root.
    /// Run on a hashing thread if a layer needs authentication.
    pub fn new(
        file_length: u64,
        piece_length: u32,
        pieces_root: Option<Id32>,
        piece_layer: Option<&'a [Id32]>,
    ) -> Result<Self, VerifyError> {
        let verifier =
            Self::from_verified_layer(file_length, piece_length, pieces_root, piece_layer)?;
        if let (Some(layer), Some(root)) = (piece_layer, pieces_root)
            && !merkle::verify_piece_layer(layer, piece_length, file_length, &root)
        {
            return Err(VerifyError::PieceLayer);
        }
        Ok(verifier)
    }

    /// Creates a verifier from a layer already authenticated against this file's root,
    /// for example by BEP 52 proof verification in `nt-wire`. Checks geometry only.
    pub fn from_verified_layer(
        file_length: u64,
        piece_length: u32,
        pieces_root: Option<Id32>,
        piece_layer: Option<&'a [Id32]>,
    ) -> Result<Self, VerifyError> {
        let blocks_per_piece = merkle::blocks_per_piece(piece_length)
            .filter(|_| piece_length <= MAX_PIECE_LENGTH)
            .ok_or(VerifyError::PieceLength(piece_length))?;
        let piece_count = u32::try_from(file_length.div_ceil(u64::from(piece_length)))
            .map_err(|_| VerifyError::PieceLayer)?;
        if (file_length != 0) != pieces_root.is_some() {
            return Err(VerifyError::PiecesRoot);
        }
        match (piece_count, piece_layer) {
            (0 | 1, None) => {}
            (2.., None) => return Err(VerifyError::MissingPieceLayer),
            (2.., Some(layer)) if layer.len() == piece_count as usize => {}
            _ => return Err(VerifyError::PieceLayer),
        }
        Ok(Self {
            file_length,
            piece_length,
            piece_count,
            blocks_per_piece,
            pieces_root,
            piece_layer,
        })
    }

    /// Creates a verifier from metainfo that already authenticated its piece layer.
    pub fn from_metainfo(file: V2File<'a>) -> Result<Self, VerifyError> {
        Self::from_verified_layer(
            file.entry().length,
            file.piece_length(),
            file.pieces_root(),
            file.piece_layer(),
        )
    }

    /// Number of pieces occupied by the file.
    #[must_use]
    pub const fn piece_count(self) -> u32 {
        self.piece_count
    }

    /// Selects a piece by its zero-based index within the file.
    pub fn piece(self, piece_in_file: u32) -> Result<Piece, VerifyError> {
        if piece_in_file >= self.piece_count {
            return Err(VerifyError::PieceIndex(piece_in_file));
        }
        let piece_length = u64::from(self.piece_length);
        let remaining = self.file_length - u64::from(piece_in_file) * piece_length;
        let length = remaining.min(piece_length) as u32;
        let (width, expected_root) = match self.piece_layer {
            Some(layer) => (self.blocks_per_piece, layer[piece_in_file as usize]),
            None => (
                (length.div_ceil(BLOCK_SIZE) as usize).next_power_of_two(),
                self.pieces_root.ok_or(VerifyError::PiecesRoot)?,
            ),
        };
        Ok(Piece {
            piece_in_file,
            length,
            width,
            expected_root,
        })
    }

    /// Checks a complete in-memory file, returning the first failing piece.
    /// Run on a hashing thread. Use [`Piece::verify`] for per-block diagnostics.
    pub fn verify(self, data: &[u8]) -> Result<(), VerifyError> {
        check_length(self.file_length, data.len())?;
        for (index, piece) in (0..self.piece_count).zip(data.chunks(self.piece_length as usize)) {
            self.piece(index)?.verify(piece, None)?;
        }
        Ok(())
    }
}

/// Geometry and expected hash of one nonempty v2 file piece.
#[derive(Debug, Clone, Copy)]
pub struct Piece {
    piece_in_file: u32,
    length: u32,
    width: usize,
    expected_root: Id32,
}

impl Piece {
    pub(crate) const fn check_root(self) -> (usize, Id32) {
        (self.width, self.expected_root)
    }

    /// Piece index within the file.
    #[must_use]
    pub const fn index(self) -> u32 {
        self.piece_in_file
    }

    /// Length of the real piece data, in bytes.
    #[must_use]
    pub const fn length(self) -> u32 {
        self.length
    }

    /// Number of real blocks, including a short final block.
    #[must_use]
    pub const fn block_count(self) -> u32 {
        self.length.div_ceil(BLOCK_SIZE)
    }

    /// Length of the indexed block, or `None` for padding and out-of-range indices.
    #[must_use]
    pub fn block_length(self, block: u32) -> Option<u32> {
        (block < self.block_count()).then(|| (self.length - block * BLOCK_SIZE).min(BLOCK_SIZE))
    }

    /// Validates an incoming block and packages its bytes for SHA-256 on the hasher pool.
    /// The callback runs on a worker with the block index and digest. Keep it short.
    pub fn block_job(
        self,
        block: u32,
        data: Bytes,
        on_done: impl FnOnce(u32, HashOutput) + Send + 'static,
    ) -> Result<HashJob, VerifyError> {
        self.check_block(block, data.len())?;
        Ok(HashJob {
            data: vec![data],
            algo: HashAlgo::Sha256,
            on_done: Box::new(move |digest| on_done(block, digest)),
        })
    }

    /// Hashes one appropriately sized block. Run on a hashing thread.
    pub fn hash_block(self, block: u32, data: &[u8]) -> Result<Id32, VerifyError> {
        self.check_block(block, data.len())?;
        Ok(sha256(data))
    }

    fn check_block(self, block: u32, actual: usize) -> Result<(), VerifyError> {
        let expected = self
            .block_length(block)
            .ok_or(VerifyError::BlockIndex(block))?;
        check_length(u64::from(expected), actual)
    }

    /// Verifies a contiguous piece on a hashing thread. Supply reference leaves if
    /// available to localize corruption. Supply precisely the hashes of the real blocks
    /// in piece order. A failed piece authenticates those hashes before reporting indices.
    pub fn verify(self, data: &[u8], reference_leaves: Option<&[Id32]>) -> Result<(), VerifyError> {
        check_length(u64::from(self.length), data.len())?;
        let leaves: Vec<_> = data.chunks(BLOCK_SIZE as usize).map(sha256).collect();
        self.verify_leaves(&leaves, reference_leaves)
    }

    fn verify_leaves(
        self,
        leaves: &[Id32],
        reference_leaves: Option<&[Id32]>,
    ) -> Result<(), VerifyError> {
        if merkle::piece_hash(leaves, self.width) == Some(self.expected_root) {
            return Ok(());
        }
        let blocks = match reference_leaves {
            Some(reference) => {
                if reference.len() != leaves.len()
                    || merkle::piece_hash(reference, self.width) != Some(self.expected_root)
                {
                    return Err(VerifyError::LeafHashes);
                }
                Some(
                    leaves
                        .iter()
                        .zip(reference)
                        .enumerate()
                        .filter_map(|(index, (actual, expected))| {
                            (actual != expected).then_some(index as u32)
                        })
                        .collect(),
                )
            }
            None if leaves.len() == 1 => Some(vec![0]),
            None => None,
        };
        Err(VerifyError::PieceMismatch {
            piece_in_file: self.piece_in_file,
            blocks,
        })
    }
}

/// Actor-owned accumulation of a piece's leaf hashes, accepting blocks in any order.
/// It stores digests and a presence bitmap, without retaining block payloads.
#[derive(Debug)]
pub struct PieceVerifier {
    piece: Piece,
    leaves: Box<[Id32]>,
    received: Bitfield,
}

impl PieceVerifier {
    /// Starts an empty verifier for the given piece.
    #[must_use]
    pub fn new(piece: Piece) -> Self {
        let blocks = piece.block_count();
        Self {
            piece,
            leaves: vec![Id32::default(); blocks as usize].into_boxed_slice(),
            received: Bitfield::new(blocks),
        }
    }

    /// Records a leaf hash returned for this piece's block. Recording the same index
    /// again replaces the previous digest and allows retrying a corrupted block.
    pub fn record(&mut self, block: u32, hash: Id32) -> Result<(), VerifyError> {
        let slot = self
            .leaves
            .get_mut(block as usize)
            .ok_or(VerifyError::BlockIndex(block))?;
        *slot = hash;
        self.received.set(block);
        Ok(())
    }

    /// Whether all real block hashes have been recorded.
    #[must_use]
    pub const fn is_complete(&self) -> bool {
        self.received.is_full()
    }

    /// Folds recorded leaves and checks the root. Run on a hashing thread or use
    /// [`VerificationJob::incremental`]. Reference leaves enable block-level diagnosis.
    pub fn finish(&self, reference_leaves: Option<&[Id32]>) -> Result<(), VerifyError> {
        if !self.is_complete() {
            return Err(VerifyError::Incomplete(
                self.received.len() - self.received.count_ones(),
            ));
        }
        self.piece.verify_leaves(&self.leaves, reference_leaves)
    }
}

fn check_length(expected: u64, actual: usize) -> Result<(), VerifyError> {
    let actual = actual as u64;
    if expected == actual {
        return Ok(());
    }
    Err(VerifyError::DataLength { expected, actual })
}

#[cfg(test)]
mod tests;
