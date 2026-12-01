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
    /// All bytes were consumed. The observed digest can fence a later read of the piece.
    Done {
        /// Whether the observed digest matched the expected hash or hashes.
        ok: bool,
        /// The digest or digests of the input ranges.
        digest: PieceDigest,
    },
    /// The supplied ranges do not match the piece geometry.
    InvalidInput,
    /// A hybrid piece passed exactly one of its SHA-1 and v2 Merkle checks.
    Inconsistent,
}

/// Digest of the bytes actually observed by a complete piece check.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PieceDigest {
    /// SHA-1 over the complete v1 piece, including padding.
    V1(Id20),
    /// Merkle root over the real v2 file bytes.
    V2(Id32),
    /// Both digests of a hybrid piece, in v1 then v2 order.
    Hybrid(Id20, Id32),
}

/// SHA-1 fingerprints for smart-ban comparisons, truncated to 64 bits per 16 KiB block.
/// A split inside a block keeps only the partial digest state across ranges.
#[derive(Debug)]
pub struct BlockDigests {
    digests: Vec<u64>,
    digest: Sha1,
    block_bytes: usize,
}

impl BlockDigests {
    /// Allocates room for the fingerprints of a piece of `length` bytes.
    #[must_use]
    pub fn new(length: u32) -> Self {
        Self {
            digests: Vec::with_capacity(length.div_ceil(BLOCK_SIZE) as usize),
            digest: Sha1::new(),
            block_bytes: 0,
        }
    }

    /// Feeds the next bytes of the piece, finishing each completed block.
    pub(crate) fn update(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            let take = (BLOCK_SIZE as usize - self.block_bytes).min(data.len());
            let (block, rest) = data.split_at(take);
            self.digest.update(block);
            self.block_bytes += take;
            if self.block_bytes == BLOCK_SIZE as usize {
                self.finish_block();
            }
            data = rest;
        }
    }

    fn finish_block(&mut self) {
        let out = std::mem::take(&mut self.digest).finalize();
        let mut prefix = [0; size_of::<u64>()];
        prefix.copy_from_slice(&out[..size_of::<u64>()]);
        self.digests.push(u64::from_be_bytes(prefix));
        self.block_bytes = 0;
    }

    /// Finishes the short final block and returns the digests in piece order.
    #[must_use]
    pub fn finish(mut self) -> Vec<u64> {
        if self.block_bytes != 0 {
            self.finish_block();
        }
        self.digests
    }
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
            return PieceCheckResult::InvalidInput;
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
        let (ok, digest) = match *self.digest {
            CheckDigest::V1 { digest, expected } => {
                let actual = Id20(digest.finalize().into());
                (actual == expected, PieceDigest::V1(actual))
            }
            CheckDigest::V2(check) => {
                let expected = check.expected;
                let Some(root) = check.finish() else {
                    return PieceCheckResult::InvalidInput;
                };
                (root == expected, PieceDigest::V2(root))
            }
            CheckDigest::Hybrid {
                digest,
                expected,
                merkle,
                real,
            } => {
                let actual = Id20(digest.finalize().into());
                let v1 = actual == expected;
                // Real bytes beyond the piece length mean a geometry mismatch: v2 fails.
                let expected_root = merkle.expected;
                let Some(root) = (real == 0).then(|| merkle.finish()).flatten() else {
                    return if v1 {
                        PieceCheckResult::Inconsistent
                    } else {
                        PieceCheckResult::InvalidInput
                    };
                };
                let v2 = root == expected_root;
                if v1 != v2 {
                    return PieceCheckResult::Inconsistent;
                }
                (v1, PieceDigest::Hybrid(actual, root))
            }
        };
        PieceCheckResult::Done { ok, digest }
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

    fn finish(mut self) -> Option<Id32> {
        if self.leaf_bytes != 0 {
            self.finish_leaf();
        }
        while self.leaves < self.width {
            let level = self.leaves.trailing_zeros();
            self.push(merkle::zero_hash(level), level);
        }
        match self.stack.as_slice() {
            [root] if self.leaves == self.width => Some(*root),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v2::FileVerifier;
    use proptest::prelude::*;

    /// `Some(ok)` for a consistent verdict, `None` for an inconsistent hybrid piece.
    fn run(mut check: PieceCheck, data: &[u8], chunk: usize) -> Option<bool> {
        let mut digests = BlockDigests::new(data.len() as u32);
        for range in data.chunks(chunk) {
            digests.update(range);
            let verdict = match check.update(Bytes::copy_from_slice(range)) {
                PieceCheckResult::More(next) => {
                    check = next;
                    continue;
                }
                PieceCheckResult::Done { ok, .. } => Some(ok),
                PieceCheckResult::InvalidInput => Some(false),
                PieceCheckResult::Inconsistent => None,
            };
            assert_eq!(digests.finish(), reference_digests(data));
            return verdict;
        }
        panic!("piece check did not finish")
    }

    fn reference_digests(data: &[u8]) -> Vec<u64> {
        data.chunks(BLOCK_SIZE as usize)
            .map(|block| {
                let id = crate::sha1(block);
                u64::from_be_bytes(id.0[..8].try_into().unwrap())
            })
            .collect()
    }

    #[test]
    fn block_fingerprints_join_fragments_and_finish_the_short_tail() {
        let data = vec![47; BLOCK_SIZE as usize + 11];
        let mut digests = BlockDigests::new(data.len() as u32);
        for range in data.chunks(1023) {
            digests.update(range);
        }
        assert_eq!(digests.digests.capacity(), 2);
        assert_eq!(digests.finish(), reference_digests(&data));
    }

    fn verify(check: PieceCheck, data: &[u8], chunk: usize) -> bool {
        run(check, data, chunk).expect("not a hybrid check")
    }

    #[test]
    fn failed_checks_return_observed_digests_including_both_hybrid_hashes() {
        let real = b"corrupt";
        let expected = crate::sha256(b"correct");
        let geometry = FileVerifier::new(real.len() as u64, BLOCK_SIZE, Some(expected), None)
            .unwrap()
            .piece(0)
            .unwrap();
        let v2 = crate::sha256(real);
        let mut padded = real.to_vec();
        padded.resize(BLOCK_SIZE as usize, 0);
        let v1 = crate::sha1(&padded);
        for (check, data, actual) in [
            (
                PieceCheck::v1(BLOCK_SIZE, Id20::default()),
                padded.as_slice(),
                PieceDigest::V1(v1),
            ),
            (
                PieceCheck::v2(geometry),
                real.as_slice(),
                PieceDigest::V2(v2),
            ),
            (
                PieceCheck::hybrid(BLOCK_SIZE, Id20::default(), geometry),
                padded.as_slice(),
                PieceDigest::Hybrid(v1, v2),
            ),
        ] {
            let PieceCheckResult::More(check) = check.update(Bytes::copy_from_slice(&data[..2]))
            else {
                panic!("partial check finished early");
            };
            let PieceCheckResult::Done { ok, digest } =
                check.update(Bytes::copy_from_slice(&data[2..]))
            else {
                panic!("complete check did not return a digest");
            };
            assert!(!ok);
            assert_eq!(digest, actual);
        }
    }

    proptest! {
        #[test]
        fn v1_check_and_fingerprints_match_whole_piece_with_padding(
            real in 1usize..(4 * BLOCK_SIZE as usize),
            pad in 0usize..(2 * BLOCK_SIZE as usize),
            chunk in 1usize..(3 * BLOCK_SIZE as usize),
            seed in any::<u8>(),
            corrupt in any::<bool>(),
        ) {
            let mut data: Vec<_> = (0..real).map(|i| seed.wrapping_add(i as u8)).collect();
            data.resize(real + pad, 0);
            let expected = crate::sha1(&data);
            if corrupt {
                data[real / 2] ^= 1;
            }
            prop_assert_eq!(
                verify(PieceCheck::v1(data.len() as u32, expected), &data, chunk),
                crate::sha1(&data) == expected
            );
        }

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
