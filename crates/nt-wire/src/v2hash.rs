//! BEP 52 hash transfers for v2 and hybrid peers.
//!
//! Pass ids 21–23 and their payloads from [`crate::Message::Unknown`] to [`decode`].
//! [`encode`] appends complete length-prefixed frames.
//!
//! For a layerless v2 or hybrid magnet:
//!
//! 1. Authenticate the `ut_metadata` info bytes on the hasher pool and parse them with
//!    [`nt_metainfo::Metainfo::from_verified_info_bytes`].
//! 2. Create a [`PieceLayerFetcher`] with [`PieceLayerFetcher::from_metainfo`], register
//!    connections with their negotiated v2 capability, and poll
//!    [`PieceLayerFetcher::next_request`] as the peer send queues become available.
//! 3. Decode messages 22 and 23 and pass them to [`PieceLayerFetcher::on_hashes`] and
//!    [`PieceLayerFetcher::on_reject`]. Wrap each verification job with
//!    `nt_hash::v2::VerificationJob::piece_layer` and submit it through
//!    `nt_hash::HasherPool::try_submit_v2`. Retry a returned job with a bounded buffer or
//!    let its assignment expire. Pass worker results back to [`PieceLayerFetcher::on_verified`]
//!    on the torrent actor and tick [`PieceLayerFetcher::expire`] with caller time.
//! 4. Collect [`FetchEvent::LayerComplete`] by the file's pieces root, concatenating the
//!    32-byte hashes in order. Once [`PieceLayerFetcher::is_complete`] is true, write a
//!    bencoded metainfo dictionary with the exact original info dictionary under `info`
//!    and the root-keyed byte strings under `piece layers`. Include any previously installed
//!    layers if the original metadata was partial. Rebuild on a dedicated worker since
//!    the parser rehashes the info and layers. Keep magnet trackers and other outer data from
//!    the session when rebuilding. Single-piece files already have their hash in the info.
//!
//! ```
//! use std::collections::BTreeMap;
//! use nt_bencode::encode_bytes;
//! use nt_core::Id32;
//! use nt_metainfo::{Metainfo, MetainfoError, MetainfoLimits};
//!
//! fn rebuild(
//!     metadata: &Metainfo,
//!     layers: BTreeMap<Id32, Vec<[u8; 32]>>,
//!     limits: MetainfoLimits,
//! ) -> Result<Metainfo, MetainfoError> {
//!     let mut torrent = b"d4:info".to_vec();
//!     torrent.extend_from_slice(metadata.raw_info());
//!     torrent.extend_from_slice(b"12:piece layersd");
//!     for (root, hashes) in layers {
//!         encode_bytes(&mut torrent, root.as_bytes());
//!         encode_bytes(&mut torrent, hashes.as_flattened());
//!     }
//!     torrent.extend_from_slice(b"ee");
//!     Metainfo::from_bytes_with_limits(&torrent, limits)
//! }
//! ```
//!
//! The metainfo limits must include the encoded dictionary overhead as well as the hashes.
//!
//! To serve message 21, submit the stored layers with
//! `nt_hash::v2::VerificationJob::build_hash_tree` and install the returned [`HashTree`]
//! caches in a [`HashServer`]. Pass the request payload and the connection's
//! [`HashServePeer`] to [`HashServer::on_request`] and send the returned frame.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use nt_core::{BLOCK_SIZE, Id32};

mod fetcher;
mod merkle;
mod planner;
mod server;

pub use fetcher::{FetchConfig, FetchError, FetchEvent, PieceLayerFetcher};
pub use merkle::{HashTree, verify};
pub use planner::{
    DEFAULT_MAX_PIECE_LAYER_HASHES, PieceLayerPlanner, PlannerError, VerificationJob,
    VerificationResult,
};
pub use server::{HashServePeer, HashServer};

/// Message id for a hash request.
pub const HASH_REQUEST: u8 = 21;
/// Message id for a hashes response.
pub const HASHES: u8 = 22;
/// Message id for a hash reject.
pub const HASH_REJECT: u8 = 23;

/// Largest supported number of hashes in the requested base-layer range.
pub const MAX_REQUEST_HASHES: u32 = 512;
/// Largest possible file tree height with 16 KiB blocks and a u64 file length.
pub const MAX_TREE_DEPTH: u32 = u64::BITS - BLOCK_SIZE.trailing_zeros();
/// Largest encoded frame, including the length prefix, id and proof hashes.
pub const MAX_FRAME_LEN: usize = 5
    + HEADER_LEN
    + (MAX_REQUEST_HASHES + MAX_TREE_DEPTH - MAX_REQUEST_HASHES.ilog2()) as usize * Id32::LEN;

pub(crate) const HEADER_LEN: usize = Id32::LEN + 4 * 4;

/// Header shared by hash requests, responses and rejects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HashRequest {
    /// SHA-256 Merkle root of the file, from its v2 metainfo.
    pub pieces_root: Id32,
    /// Height of the requested layer above the 16 KiB leaves.
    pub base_layer: u32,
    /// File-relative index of the first hash in the base layer.
    pub index: u32,
    /// Number of consecutive base-layer hashes requested.
    pub length: u32,
    /// Number of requested proof layers above the base, including implied layers.
    pub proof_layers: u32,
}

impl HashRequest {
    /// Checks the request against a file tree's height (leaf layer at height zero).
    pub fn validate_for_tree(&self, tree_depth: u32) -> Result<(), HashError> {
        if tree_depth > MAX_TREE_DEPTH {
            return Err(HashError::InvalidTreeDepth(tree_depth));
        }
        if !(2..=MAX_REQUEST_HASHES).contains(&self.length) || !self.length.is_power_of_two() {
            return Err(HashError::InvalidLength(self.length));
        }
        if !self.index.is_multiple_of(self.length) {
            return Err(HashError::UnalignedIndex {
                index: self.index,
                length: self.length,
            });
        }
        let Some(depth) = tree_depth.checked_sub(self.base_layer).filter(|&d| d > 0) else {
            return Err(HashError::InvalidBaseLayer {
                base_layer: self.base_layer,
                tree_depth,
            });
        };
        let width = 1u64 << depth;
        if u64::from(self.index) + u64::from(self.length) > width {
            return Err(HashError::RangeOutsideTree {
                index: self.index,
                length: self.length,
                width,
            });
        }
        // The root layer itself has no sibling.
        if self.proof_layers >= depth {
            return Err(HashError::InvalidProofLayers {
                proof_layers: self.proof_layers,
                max: depth - 1,
            });
        }
        Ok(())
    }

    /// Number of uncle hashes carried on the wire for a valid request.
    #[must_use]
    pub const fn uncle_count(&self) -> u32 {
        // The first log2(length) - 1 layers are implied by the base hashes.
        self.proof_layers
            .saturating_sub(self.length.trailing_zeros().saturating_sub(1))
    }

    fn hashes_len(&self) -> usize {
        (self.length as usize + self.uncle_count() as usize) * Id32::LEN
    }
}

/// A response with base-layer hashes followed by uncle hashes, nearest first.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hashes {
    /// The exact header of the corresponding request.
    pub request: HashRequest,
    /// Consecutive 32-byte hashes. Decoding retains a view into the input frame.
    pub hashes: Bytes,
}

/// A BEP 52 peer message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HashMessage {
    /// Request a range of hashes and any proof layers.
    Request(HashRequest),
    /// Return the requested hashes and proof.
    Hashes(Hashes),
    /// Decline the corresponding request.
    Reject(HashRequest),
}

/// Failure to decode, encode, or authenticate a hash message.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum HashError {
    /// The id is outside the hash message family.
    #[error("unknown BEP 52 hash message id {0}")]
    UnknownId(u8),
    /// The fixed-size header is truncated.
    #[error("hash message header is {0} bytes, expected at least {HEADER_LEN}")]
    ShortHeader(usize),
    /// The number of hashes is outside the supported range or is not a power of two.
    #[error("hash request length {0} is not a power of two in 2..={MAX_REQUEST_HASHES}")]
    InvalidLength(u32),
    /// The range is not aligned to its own length.
    #[error("hash request index {index} is not aligned to length {length}")]
    UnalignedIndex {
        /// Starting index.
        index: u32,
        /// Requested count.
        length: u32,
    },
    /// The height cannot describe a file tree.
    #[error("invalid Merkle tree depth {0}")]
    InvalidTreeDepth(u32),
    /// The layer's number of real hashes cannot describe a file tree.
    #[error("invalid Merkle layer width {0}")]
    InvalidLayerWidth(u64),
    /// The base is at or above the root.
    #[error("base layer {base_layer} is outside tree depth {tree_depth}")]
    InvalidBaseLayer {
        /// Requested base layer.
        base_layer: u32,
        /// Maximum tree height for this validation.
        tree_depth: u32,
    },
    /// The range extends beyond the padded base layer.
    #[error("hash request at {index} with length {length} exceeds layer width {width}")]
    RangeOutsideTree {
        /// Starting index.
        index: u32,
        /// Requested count.
        length: u32,
        /// Number of hashes in the padded layer.
        width: u64,
    },
    /// The proof asks for an ancestor outside the tree.
    #[error("proof layers {proof_layers} exceed the maximum {max}")]
    InvalidProofLayers {
        /// Requested proof layers.
        proof_layers: u32,
        /// Maximum proof layers for this base.
        max: u32,
    },
    /// The bytes following the header do not match the message type or declared hash count.
    #[error("hash message has {actual} trailing bytes, expected {expected}")]
    BadPayloadLength {
        /// Required bytes following the header.
        expected: usize,
        /// Actual bytes following the header.
        actual: usize,
    },
    /// A proof that stops below the known root cannot authenticate this range by itself.
    #[error("hash proof does not reach the file root")]
    IncompleteProof,
    /// A hash for a wholly padded subtree has the wrong value.
    #[error("noncanonical hash for a padded subtree")]
    InvalidPadding,
    /// The header or the proof fails to match the trusted pieces root.
    #[error("hash response does not match the pieces root")]
    RootMismatch,
}

fn check_payload_len(actual: usize, expected: usize) -> Result<(), HashError> {
    if actual != expected {
        return Err(HashError::BadPayloadLength { expected, actual });
    }
    Ok(())
}

/// Decodes a hash message payload after the id byte. The hash list is kept zero-copy.
///
/// This checks bounds common to all file trees. Use [`HashRequest::validate_for_tree`]
/// when the file's tree depth is known, and correlate responses with their request.
pub fn decode(id: u8, mut payload: Bytes) -> Result<HashMessage, HashError> {
    if !matches!(id, HASH_REQUEST | HASHES | HASH_REJECT) {
        return Err(HashError::UnknownId(id));
    }
    let request = decode_header(&mut payload)?;
    let expected = if id == HASHES {
        request.hashes_len()
    } else {
        0
    };
    check_payload_len(payload.len(), expected)?;

    Ok(match id {
        HASH_REQUEST => HashMessage::Request(request),
        HASH_REJECT => HashMessage::Reject(request),
        _ => HashMessage::Hashes(Hashes {
            request,
            hashes: payload,
        }),
    })
}

fn decode_request(mut payload: Bytes) -> Result<HashRequest, HashError> {
    let request = decode_header(&mut payload)?;
    check_payload_len(payload.len(), 0)?;
    Ok(request)
}

fn decode_header(payload: &mut Bytes) -> Result<HashRequest, HashError> {
    if payload.len() < HEADER_LEN {
        return Err(HashError::ShortHeader(payload.len()));
    }

    let mut pieces_root = Id32::default();
    payload.copy_to_slice(&mut pieces_root.0);
    let request = HashRequest {
        pieces_root,
        base_layer: payload.get_u32(),
        index: payload.get_u32(),
        length: payload.get_u32(),
        proof_layers: payload.get_u32(),
    };
    request.validate_for_tree(MAX_TREE_DEPTH)?;
    Ok(request)
}

fn write_header(request: &HashRequest, id: u8, len: usize, out: &mut BytesMut) {
    out.put_u32((1 + HEADER_LEN + len) as u32);
    out.put_u8(id);
    out.put_slice(request.pieces_root.as_bytes());
    out.put_u32(request.base_layer);
    out.put_u32(request.index);
    out.put_u32(request.length);
    out.put_u32(request.proof_layers);
}

/// Appends a complete hash message frame to `out`. Validation errors leave `out` untouched.
pub fn encode(message: &HashMessage, out: &mut BytesMut) -> Result<(), HashError> {
    let (request, id) = match message {
        HashMessage::Request(request) => (request, HASH_REQUEST),
        HashMessage::Reject(request) => (request, HASH_REJECT),
        HashMessage::Hashes(response) => {
            encode_hashes_header(response, out)?;
            out.put_slice(&response.hashes);
            return Ok(());
        }
    };
    request.validate_for_tree(MAX_TREE_DEPTH)?;
    write_header(request, id, 0, out);
    Ok(())
}

/// Appends a hashes response's frame header for a vectored write with [`Hashes::hashes`].
pub fn encode_hashes_header(response: &Hashes, out: &mut BytesMut) -> Result<(), HashError> {
    response.request.validate_for_tree(MAX_TREE_DEPTH)?;
    check_payload_len(response.hashes.len(), response.request.hashes_len())?;
    write_header(&response.request, HASHES, response.hashes.len(), out);
    Ok(())
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod transfer_tests;
