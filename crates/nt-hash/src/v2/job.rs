use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use nt_core::{BLOCK_SIZE, Id20, Id32};
use nt_wire::v2hash::{self, HashError, HashTree};

use super::{Piece, PieceVerifier, VerifyError};
use crate::{BlockDigests, PieceCheck, PieceCheckResult, sha1_chunks, sha256};

type PieceWork = Box<dyn FnOnce(Piece, Bytes) + Send + 'static>;
type IncrementalWork = Box<dyn FnOnce(PieceVerifier) + Send + 'static>;
type PieceLayerCallback = Box<dyn FnOnce(v2hash::VerificationResult) + Send + 'static>;
type TreeCallback = Box<dyn FnOnce(Result<HashTree, HashError>) + Send + 'static>;
type HybridCallback = Box<dyn FnOnce(bool, bool) + Send + 'static>;

enum Input {
    Check(Bytes, Box<dyn FnOnce(Bytes) + Send + 'static>),
    Piece(Piece, Bytes, PieceWork),
    HybridPiece {
        piece: Piece,
        data: Vec<Bytes>,
        expected_v1: Id20,
        on_done: HybridCallback,
    },
    Incremental(PieceVerifier, IncrementalWork),
    PieceLayer(Box<v2hash::VerificationJob>, PieceLayerCallback),
    BuildTree(u32, Vec<Id32>, TreeCallback),
}

/// Owned verification work for [`crate::HasherPool::try_submit_v2`], including
/// sequential checks and v2 piece and hash-tree jobs.
pub struct VerificationJob {
    input: Input,
    queued_bytes: usize,
}

impl VerificationJob {
    /// Advances a sequential SHA-1 or Merkle check on a hasher thread. The input
    /// range is released before the callback runs. A completed check reports the observed
    /// piece digest, including when it does not match the expected digest.
    pub fn check_range(
        check: PieceCheck,
        data: Bytes,
        on_done: impl FnOnce(PieceCheckResult) + Send + 'static,
    ) -> Self {
        Self {
            queued_bytes: data.len(),
            input: Input::Check(data, Box::new(move |data| on_done(check.update(data)))),
        }
    }

    /// Checks the range and records its block fingerprints from the same buffer.
    /// The fingerprints must start at piece offset zero and advance in piece order.
    /// The range is released before the callback runs.
    pub fn check_range_with_digests(
        check: PieceCheck,
        data: Bytes,
        mut digests: BlockDigests,
        on_done: impl FnOnce(PieceCheckResult, BlockDigests) + Send + 'static,
    ) -> Self {
        Self {
            queued_bytes: data.len(),
            input: Input::Check(
                data,
                Box::new(move |data| {
                    if data.len() <= check.remaining() as usize {
                        digests.update(&data);
                    }
                    on_done(check.update(data), digests);
                }),
            ),
        }
    }

    /// Checks a contiguous piece without copying its bytes. The callback runs on a
    /// pool thread. See [`Piece::verify`] for the reference leaf format.
    #[must_use]
    pub fn piece(
        piece: Piece,
        data: Bytes,
        reference_leaves: Option<Arc<[Id32]>>,
        on_done: impl FnOnce(Result<(), VerifyError>) + Send + 'static,
    ) -> Self {
        let reference_bytes = reference_leaves.as_deref().map_or(0, size_of_val);
        let queued_bytes = data.len().saturating_add(reference_bytes);
        let work = Box::new(move |piece: Piece, data: Bytes| {
            let result = piece.verify(&data, reference_leaves.as_deref());
            drop(data);
            on_done(result);
        });
        Self {
            input: Input::Piece(piece, data, work),
            queued_bytes,
        }
    }

    /// Checks both hashes of a hybrid piece on the same pool thread. `data` is either a
    /// contiguous piece or piece-aligned blocks of up to 16 KiB. It includes zero-filled
    /// BEP 47 padding for SHA-1. The v2 Merkle check covers only the real file bytes at
    /// the start of the piece. The callback receives the v1 and v2 verdicts in that order.
    #[must_use]
    pub fn hybrid_piece(
        piece: Piece,
        data: Vec<Bytes>,
        expected_v1: Id20,
        on_done: impl FnOnce(bool, bool) + Send + 'static,
    ) -> Self {
        let queued_bytes = data
            .iter()
            .fold(0usize, |bytes, chunk| bytes.saturating_add(chunk.len()));
        Self {
            input: Input::HybridPiece {
                piece,
                data,
                expected_v1,
                on_done: Box::new(on_done),
            },
            queued_bytes,
        }
    }

    /// Folds recorded leaves on a pool thread. The callback gets the verifier back
    /// so a caller can replace just the corrupt blocks and retry.
    #[must_use]
    pub fn incremental(
        verifier: PieceVerifier,
        reference_leaves: Option<Arc<[Id32]>>,
        on_done: impl FnOnce(PieceVerifier, Result<(), VerifyError>) + Send + 'static,
    ) -> Self {
        let reference_bytes = reference_leaves.as_deref().map_or(0, size_of_val);
        let payload = size_of_val(verifier.leaves.as_ref()) + verifier.received.as_bytes().len();
        let work = Box::new(move |verifier: PieceVerifier| {
            let result = verifier.finish(reference_leaves.as_deref());
            on_done(verifier, result);
        });
        Self {
            input: Input::Incremental(verifier, work),
            queued_bytes: payload.saturating_add(reference_bytes),
        }
    }

    /// Authenticates a matched BEP 52 hashes response. Deliver the callback result to
    /// [`v2hash::PieceLayerFetcher::on_verified`] on the owning actor.
    #[must_use]
    pub fn piece_layer(
        job: v2hash::VerificationJob,
        on_done: impl FnOnce(v2hash::VerificationResult) + Send + 'static,
    ) -> Self {
        let queued_bytes = job.payload_len();
        Self {
            input: Input::PieceLayer(Box::new(job), Box::new(on_done)),
            queued_bytes,
        }
    }

    /// Precomputes the cache for serving one stored piece or leaf layer on the pool.
    /// For a piece layer, `base_layer` is `log2(piece_length / 16 KiB)`.
    #[must_use]
    pub fn build_hash_tree(
        base_layer: u32,
        layer: Vec<Id32>,
        on_done: impl FnOnce(Result<HashTree, HashError>) + Send + 'static,
    ) -> Self {
        let queued_bytes = layer.capacity().saturating_mul(Id32::LEN);
        Self {
            input: Input::BuildTree(base_layer, layer, Box::new(on_done)),
            queued_bytes,
        }
    }

    pub(crate) fn queued_bytes(&self) -> usize {
        self.queued_bytes
    }

    pub(crate) fn run(self) {
        match self.input {
            Input::Check(data, work) => work(data),
            Input::Piece(piece, data, work) => work(piece, data),
            Input::HybridPiece {
                piece,
                data,
                expected_v1,
                on_done,
            } => {
                let v1_ok = sha1_chunks(&data) == expected_v1;
                let v2_ok = verify_hybrid_merkle(piece, &data);
                drop(data);
                on_done(v1_ok, v2_ok);
            }
            Input::Incremental(verifier, work) => work(verifier),
            Input::PieceLayer(job, on_done) => on_done(job.verify()),
            Input::BuildTree(base_layer, layer, on_done) => {
                let result = HashTree::from_layer(base_layer, &layer);
                drop(layer);
                on_done(result);
            }
        }
    }
}

fn verify_hybrid_merkle(piece: Piece, data: &[Bytes]) -> bool {
    let mut chunks = data
        .iter()
        .flat_map(|chunk| chunk.chunks(BLOCK_SIZE as usize));
    let leaves: Option<Vec<_>> = (0..piece.block_count())
        .map(|block| {
            let real = piece.block_length(block)? as usize;
            Some(sha256(chunks.next()?.get(..real)?))
        })
        .collect();
    leaves.is_some_and(|leaves| piece.verify_leaves(&leaves, None).is_ok())
}

impl fmt::Debug for VerificationJob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VerificationJob")
            .field("queued_bytes", &self.queued_bytes())
            .finish_non_exhaustive()
    }
}

/// The pool could not accept the job. The caller can retry the returned job.
#[derive(Debug, thiserror::Error)]
#[error("hasher pool cannot queue v2 verification")]
pub struct V2QueueFull(pub VerificationJob);

#[cfg(test)]
mod properties;
