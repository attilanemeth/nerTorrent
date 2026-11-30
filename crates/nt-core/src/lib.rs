//! Core types: info hashes, piece indices, block refs, bitfields, constants.
//!
//! Shared vocabulary for every other crate. No I/O, no allocation on hot paths
//! beyond the bitfield's backing storage.

#![forbid(unsafe_code)]

mod bitfield;
mod hash;
mod ids;
pub mod net;

pub use bitfield::Bitfield;
pub use hash::{HexError, Id20, Id32, InfoHash, InfoHashV1, InfoHashV2, SwarmKind};
pub use ids::{BlockRef, PeerId, PieceIndex};

/// Size of a request block in bytes (16 KiB). Every reference engine uses this.
pub const BLOCK_SIZE: u32 = 16 * 1024;

/// Largest block size we accept from peers in a `request` (BEP 3 clients reject more than 16 KiB;
/// some send up to 128 KiB). Requests above this are a protocol violation.
pub const MAX_REQUEST_LEN: u32 = 128 * 1024;

/// Number of blocks in a piece of `piece_len` bytes.
#[must_use]
pub const fn blocks_in_piece(piece_len: u32) -> u32 {
    piece_len.div_ceil(BLOCK_SIZE)
}
