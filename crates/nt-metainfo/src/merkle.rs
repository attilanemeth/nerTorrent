//! BEP 52 merkle trees: SHA-256 over 16 KiB leaves, padded with zero hashes to a power of two.
//!
//! A *level* is the height above the leaves: level 0 nodes are leaf hashes, a level-`n` node
//! covers `2^n` leaves. Padding at level `n` is the root of an all-zero-leaf tree of height `n`
//! ([`zero_hash`]), which is how BEP 52 pads piece layers.

use std::sync::LazyLock;

use nt_core::{BLOCK_SIZE, Id32};
use sha2::{Digest, Sha256};

/// Leaf size in bytes (16 KiB).
pub const LEAF_SIZE: usize = BLOCK_SIZE as usize;

fn from_digest(d: &[u8]) -> Id32 {
    Id32::from_slice(d).unwrap_or_default()
}

/// SHA-256 of `data` as an [`Id32`].
#[must_use]
pub fn sha256(data: &[u8]) -> Id32 {
    from_digest(Sha256::digest(data).as_slice())
}

/// Hash of two child nodes.
#[must_use]
pub fn hash_pair(left: &Id32, right: &Id32) -> Id32 {
    let mut h = Sha256::new();
    h.update(left.as_bytes());
    h.update(right.as_bytes());
    from_digest(h.finalize().as_slice())
}

static ZERO_HASHES: LazyLock<Vec<Id32>> = LazyLock::new(|| {
    let mut v = vec![Id32::default()];
    for i in 0..63 {
        let z = v[i];
        v.push(hash_pair(&z, &z));
    }
    v
});

/// Root of an all-zero tree of the given height (`level` 0 is 32 zero bytes). Levels above 63
/// are clamped, which never occurs for real torrents.
#[must_use]
pub fn zero_hash(level: u32) -> Id32 {
    ZERO_HASHES
        .get(level as usize)
        .or(ZERO_HASHES.last())
        .copied()
        .unwrap_or_default()
}

/// Hashes `data` in 16 KiB blocks (the last may be shorter; it is not zero-padded).
#[must_use]
pub fn leaf_hashes(data: &[u8]) -> Vec<Id32> {
    data.chunks(LEAF_SIZE).map(sha256).collect()
}

/// Reduces `nodes` (at `level`) to a root, treating the tree as `width` wide (a power of two
/// `>= nodes.len()`) and padding missing nodes with [`zero_hash`].
fn reduce(nodes: &[Id32], level: u32, width: usize) -> Id32 {
    if nodes.is_empty() {
        return zero_hash(level.saturating_add(width.ilog2()));
    }
    if width == 1 {
        return nodes[0];
    }
    let half = width / 2;
    let (left, right) = nodes.split_at(nodes.len().min(half));
    hash_pair(&reduce(left, level, half), &reduce(right, level, half))
}

/// Root of a tree over `nodes` (at `level`), padded with zero subtrees to the next power of two.
/// An empty input yields `zero_hash(level)`.
#[must_use]
pub fn merkle_root(nodes: &[Id32], level: u32) -> Id32 {
    reduce(nodes, level, nodes.len().max(1).next_power_of_two())
}

/// Root of a whole file's tree from its leaf hashes (file smaller than or equal to one piece:
/// this is the `pieces root`; larger files: the same value derived from the piece layer).
#[must_use]
pub fn file_root(leaves: &[Id32]) -> Id32 {
    merkle_root(leaves, 0)
}

/// Piece hash for a piece of `blocks_per_piece` leaves (power of two): the leaves padded with
/// zero leaves to full width. `None` if there are too many leaves or the width is not a power
/// of two.
#[must_use]
pub fn piece_hash(leaves: &[Id32], blocks_per_piece: usize) -> Option<Id32> {
    if !blocks_per_piece.is_power_of_two() || leaves.len() > blocks_per_piece {
        return None;
    }
    Some(reduce(leaves, 0, blocks_per_piece))
}

/// Number of 16 KiB leaves per piece; `None` unless `piece_length` is a power of two >= 16 KiB.
#[must_use]
pub fn blocks_per_piece(piece_length: u32) -> Option<usize> {
    if piece_length < BLOCK_SIZE || !piece_length.is_power_of_two() {
        return None;
    }
    Some((piece_length / BLOCK_SIZE) as usize)
}

/// Builds the piece layer of a file from its data: one hash per `piece_length` bytes (the last
/// piece zero-padded at the leaf level). Only meaningful for files larger than one piece.
#[must_use]
pub fn piece_layer_from_data(data: &[u8], piece_length: u32) -> Option<Vec<Id32>> {
    let bpp = blocks_per_piece(piece_length)?;
    data.chunks(piece_length as usize)
        .map(|c| piece_hash(&leaf_hashes(c), bpp))
        .collect()
}

/// Root of a file's tree from its piece layer.
#[must_use]
pub fn file_root_from_layer(layer: &[Id32], piece_length: u32) -> Option<Id32> {
    let bpp = blocks_per_piece(piece_length)?;
    Some(merkle_root(layer, bpp.trailing_zeros()))
}

/// Checks that `layer` is the correct piece layer for a file of `file_length` bytes with the
/// given `pieces_root`.
#[must_use]
pub fn verify_piece_layer(
    layer: &[Id32],
    piece_length: u32,
    file_length: u64,
    pieces_root: &Id32,
) -> bool {
    let Some(bpp) = blocks_per_piece(piece_length) else {
        return false;
    };
    if file_length <= u64::from(piece_length) {
        return false; // such files have no layer; the root is the piece hash
    }
    if layer.len() as u64 != file_length.div_ceil(u64::from(piece_length)) {
        return false;
    }
    merkle_root(layer, bpp.trailing_zeros()) == *pieces_root
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn leaves(n: usize) -> Vec<Id32> {
        (0..n).map(|i| sha256(&(i as u64).to_le_bytes())).collect()
    }

    #[test]
    fn single_leaf_is_its_own_root() {
        let l = leaves(1);
        assert_eq!(file_root(&l), l[0]);
    }

    #[test]
    fn three_leaves_pad_with_zero() {
        let l = leaves(3);
        let z = Id32::default();
        let expect = hash_pair(&hash_pair(&l[0], &l[1]), &hash_pair(&l[2], &z));
        assert_eq!(file_root(&l), expect);
    }

    #[test]
    fn zero_hash_levels() {
        let z0 = zero_hash(0);
        assert_eq!(z0, Id32::default());
        assert_eq!(zero_hash(1), hash_pair(&z0, &z0));
        assert_eq!(zero_hash(2), hash_pair(&zero_hash(1), &zero_hash(1)));
    }

    #[test]
    fn known_empty_file_data_root() {
        // A 16 KiB-aligned file of 2 blocks: root is the pair hash of the leaf hashes.
        let data = vec![7u8; LEAF_SIZE * 2];
        let l = leaf_hashes(&data);
        assert_eq!(l.len(), 2);
        assert_eq!(file_root(&l), hash_pair(&l[0], &l[1]));
    }

    #[test]
    fn layer_matches_file_root_small() {
        let pl = 2 * BLOCK_SIZE;
        let data: Vec<u8> = (0..(pl as usize * 3 + 100))
            .map(|i| (i % 251) as u8)
            .collect();
        let layer = piece_layer_from_data(&data, pl).unwrap();
        assert_eq!(layer.len(), 4);
        let root = file_root(&leaf_hashes(&data));
        assert_eq!(file_root_from_layer(&layer, pl), Some(root));
        assert!(verify_piece_layer(&layer, pl, data.len() as u64, &root));
        let mut bad = layer.clone();
        bad[0] = Id32([1; 32]);
        assert!(!verify_piece_layer(&bad, pl, data.len() as u64, &root));
        assert!(!verify_piece_layer(
            &layer[..3],
            pl,
            data.len() as u64,
            &root
        ));
    }

    #[test]
    fn bad_piece_lengths() {
        assert_eq!(blocks_per_piece(1000), None);
        assert_eq!(blocks_per_piece(3 * BLOCK_SIZE), None);
        assert_eq!(blocks_per_piece(BLOCK_SIZE), Some(1));
        assert_eq!(piece_hash(&leaves(3), 2), None);
        assert_eq!(piece_hash(&leaves(1), 3), None);
    }

    proptest! {
        #[test]
        fn layer_root_equals_leaf_root(
            data in proptest::collection::vec(any::<u8>(), 1..(LEAF_SIZE * 9)),
            shift in 0u32..3,
        ) {
            let pl = BLOCK_SIZE << shift;
            prop_assume!(data.len() as u64 > u64::from(pl));
            let layer = piece_layer_from_data(&data, pl).unwrap();
            let direct = file_root(&leaf_hashes(&data));
            prop_assert_eq!(file_root_from_layer(&layer, pl), Some(direct));
            prop_assert!(verify_piece_layer(&layer, pl, data.len() as u64, &direct));
        }

        #[test]
        fn padding_is_zero_leaves(n in 1usize..40) {
            let l = leaves(n);
            let w = n.next_power_of_two();
            let mut padded = l.clone();
            padded.resize(w, Id32::default());
            prop_assert_eq!(file_root(&l), file_root(&padded));
            prop_assert_eq!(piece_hash(&l, w), Some(file_root(&l)));
        }

        #[test]
        fn changing_any_leaf_changes_root(n in 1usize..33, idx in any::<usize>(), bit in 0u8..8) {
            let l = leaves(n);
            let mut m = l.clone();
            let i = idx % n;
            m[i].0[0] ^= 1 << bit;
            prop_assert_ne!(file_root(&l), file_root(&m));
        }

        #[test]
        fn order_matters(n in 2usize..20) {
            let l = leaves(n);
            let mut m = l.clone();
            m.swap(0, n - 1);
            prop_assert_ne!(file_root(&l), file_root(&m));
        }
    }
}
