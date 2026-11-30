use bytes::Bytes;
use nt_core::{BLOCK_SIZE, Id20, Id32};
use nt_metainfo::merkle;
use sha1::{Digest, Sha1};
use sha2::Sha256;

use crate::v2::Piece;

/// Sequential verification state for a piece being read in bounded ranges. It keeps
/// digest state between reads and never keeps a reference to the piece payload.
#[derive(Debug)]
pub struct PieceCheck {
    remaining: u32,
    digest: Box<CheckDigest>,
}

#[derive(Debug)]
enum CheckDigest {
    V1 {
        digest: Sha1,
        expected: Id20,
    },
    V2(MerkleCheck),
    /// SHA-1 over the whole piece (padding included) and the v2 Merkle root over the
    /// first `real` bytes, both fed from the same ranges.
    Hybrid {
        digest: Sha1,
        expected: Id20,
        merkle: MerkleCheck,
        real: u32,
    },
}

/// The result of submitting a range of a [`PieceCheck`].
#[derive(Debug)]
pub enum PieceCheckResult {
    /// More bytes are needed to verify the piece.
    More(PieceCheck),
    /// All bytes were consumed, or the input was invalid.
    Done(bool),
    /// A hybrid piece passed exactly one of its SHA-1 and v2 Merkle checks.
    Inconsistent,
}

impl PieceCheck {
    /// Starts a SHA-1 check for a v1 piece, including any v1 padding bytes.
    pub fn v1(length: u32, expected: Id20) -> Self {
        Self {
            remaining: length,
            digest: Box::new(CheckDigest::V1 {
                digest: Sha1::new(),
                expected,
            }),
        }
    }

    /// Starts a Merkle check over the real bytes of a v2 piece.
    pub fn v2(piece: Piece) -> Self {
        Self {
            remaining: piece.length(),
            digest: Box::new(CheckDigest::V2(MerkleCheck::new(piece))),
        }
    }

    /// Starts a dual check for a hybrid piece: SHA-1 over all `length` bytes (BEP 47
    /// padding included) and the v2 Merkle root over the real file bytes at the start of
    /// the piece. Both digests are updated from every range, so the piece is read once.
    pub fn hybrid(length: u32, expected: Id20, piece: Piece) -> Self {
        Self {
            remaining: length,
            digest: Box::new(CheckDigest::Hybrid {
                digest: Sha1::new(),
                expected,
                real: piece.length(),
                merkle: MerkleCheck::new(piece),
            }),
        }
    }

    /// Number of real bytes still needed to check the piece.
    #[must_use]
    pub const fn remaining(&self) -> u32 {
        self.remaining
    }

    pub(crate) fn update(mut self, data: Bytes) -> PieceCheckResult {
        if data.is_empty() || data.len() > self.remaining as usize {
            return PieceCheckResult::Done(false);
        }
        self.remaining -= data.len() as u32;
        match self.digest.as_mut() {
            CheckDigest::V1 { digest, .. } => digest.update(&data),
            CheckDigest::V2(check) => check.update(&data),
            CheckDigest::Hybrid {
                digest,
                merkle,
                real,
                ..
            } => {
                digest.update(&data);
                let take = (*real as usize).min(data.len());
                merkle.update(&data[..take]);
                *real -= take as u32;
            }
        }
        if self.remaining != 0 {
            return PieceCheckResult::More(self);
        }
        let ok = match *self.digest {
            CheckDigest::V1 { digest, expected } => Id20(digest.finalize().into()) == expected,
            CheckDigest::V2(check) => check.finish(),
            CheckDigest::Hybrid {
                digest,
                expected,
                merkle,
                real,
            } => {
                let v1 = Id20(digest.finalize().into()) == expected;
                // Real bytes beyond the piece length mean a geometry mismatch: v2 fails.
                let v2 = real == 0 && merkle.finish();
                if v1 != v2 {
                    return PieceCheckResult::Inconsistent;
                }
                v1
            }
        };
        PieceCheckResult::Done(ok)
    }
}

#[derive(Debug)]
struct MerkleCheck {
    leaf: Sha256,
    leaf_bytes: usize,
    leaves: usize,
    // One root per set bit of `leaves`, in order of decreasing subtree width.
    stack: Vec<Id32>,
    width: usize,
    expected: Id32,
}

impl MerkleCheck {
    fn new(piece: Piece) -> Self {
        let (width, expected) = piece.check_root();
        Self {
            leaf: Sha256::new(),
            leaf_bytes: 0,
            leaves: 0,
            stack: Vec::with_capacity(width.ilog2() as usize + 1),
            width,
            expected,
        }
    }

    fn update(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            let take = (BLOCK_SIZE as usize - self.leaf_bytes).min(data.len());
            let (bytes, rest) = data.split_at(take);
            self.leaf.update(bytes);
            self.leaf_bytes += take;
            if self.leaf_bytes == BLOCK_SIZE as usize {
                self.finish_leaf();
            }
            data = rest;
        }
    }

    fn finish_leaf(&mut self) {
        let leaf = Id32(std::mem::take(&mut self.leaf).finalize().into());
        self.leaf_bytes = 0;
        self.push(leaf, 0);
    }

    fn push(&mut self, mut root: Id32, level: u32) {
        let width = 1 << level;
        let merges = (self.leaves >> level).trailing_ones() as usize;
        for left in self.stack.drain(self.stack.len() - merges..).rev() {
            root = merkle::hash_pair(&left, &root);
        }
        self.stack.push(root);
        self.leaves += width;
    }

    fn finish(mut self) -> bool {
        if self.leaf_bytes != 0 {
            self.finish_leaf();
        }
        while self.leaves < self.width {
            let level = self.leaves.trailing_zeros();
            self.push(merkle::zero_hash(level), level);
        }
        self.stack.as_slice() == [self.expected]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v2::FileVerifier;
    use proptest::prelude::*;

    /// `Some(ok)` for a consistent verdict, `None` for an inconsistent hybrid piece.
    fn run(mut check: PieceCheck, data: &[u8], chunk: usize) -> Option<bool> {
        for data in data.chunks(chunk) {
            match check.update(Bytes::copy_from_slice(data)) {
                PieceCheckResult::More(next) => check = next,
                PieceCheckResult::Done(ok) => return Some(ok),
                PieceCheckResult::Inconsistent => return None,
            }
        }
        panic!("piece check did not finish")
    }

    fn verify(check: PieceCheck, data: &[u8], chunk: usize) -> bool {
        run(check, data, chunk).expect("not a hybrid check")
    }

    proptest! {
        #[test]
        fn merkle_check_matches_contiguous_input(
            len in 1usize..(8 * BLOCK_SIZE as usize),
            chunk in 1usize..(3 * BLOCK_SIZE as usize),
            seed in any::<u8>(),
            corrupt in any::<bool>(),
        ) {
            let piece_len = 8 * BLOCK_SIZE;
            let mut data: Vec<_> = (0..len).map(|i| seed.wrapping_add(i as u8)).collect();
            let tail = merkle::piece_hash(&merkle::leaf_hashes(&data), 8).unwrap();
            // Verify the final piece of a multi-piece file: the tail is padded to
            // the full piece width even when it contains just one leaf.
            let layer = [Id32::default(), tail];
            let root = merkle::file_root_from_layer(&layer, piece_len);
            let piece = FileVerifier::new(u64::from(piece_len) + len as u64, piece_len, root, Some(&layer))
                .unwrap().piece(1).unwrap();
            if corrupt {
                data[len / 2] ^= 1;
            }
            prop_assert_eq!(verify(PieceCheck::v2(piece), &data, chunk), piece.verify(&data, None).is_ok());
        }

        #[test]
        fn hybrid_check_updates_both_digests_and_excludes_padding_from_merkle(
            real in 1usize..(4 * BLOCK_SIZE as usize),
            chunk in 1usize..(3 * BLOCK_SIZE as usize),
            seed in any::<u8>(),
            corrupt_real in any::<bool>(),
            wrong_v1 in any::<bool>(),
        ) {
            let piece_len = 4 * BLOCK_SIZE as usize;
            let mut data: Vec<_> = (0..real).map(|i| seed.wrapping_add(i as u8)).collect();
            // A file within one piece has its root over the leaves padded to a power of two.
            let leaves = merkle::leaf_hashes(&data);
            let root = merkle::piece_hash(&leaves, leaves.len().next_power_of_two()).unwrap();
            let piece = FileVerifier::from_verified_layer(real as u64, piece_len as u32, Some(root), None)
                .unwrap().piece(0).unwrap();
            data.resize(piece_len, 0); // BEP 47 padding, covered by SHA-1 only
            let mut v1 = crate::sha1(&data);
            if corrupt_real {
                data[real / 2] ^= 1;
                v1 = crate::sha1(&data); // SHA-1 matches the corrupt bytes; Merkle does not
            }
            if wrong_v1 {
                v1 = Id20([0xee; 20]);
            }
            let check = PieceCheck::hybrid(piece_len as u32, v1, piece);
            let expected = match (!wrong_v1, !corrupt_real) {
                (true, true) => Some(true),
                (false, false) => Some(false),
                _ => None,
            };
            prop_assert_eq!(run(check, &data, chunk), expected);
        }
    }
}
