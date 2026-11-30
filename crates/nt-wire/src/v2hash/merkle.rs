use bytes::{BufMut, BytesMut};
use nt_core::Id32;
use nt_metainfo::merkle::{hash_pair, zero_hash};

use super::{
    HASHES, HEADER_LEN, HashError, HashMessage, HashRequest, Hashes, MAX_TREE_DEPTH,
    check_payload_len, write_header,
};

pub(super) fn tree_depth(base_layer: u32, width: u64) -> Result<u32, HashError> {
    let layer_depth = width
        .checked_next_power_of_two()
        .filter(|_| width != 0)
        .ok_or(HashError::InvalidLayerWidth(width))?
        .ilog2();
    let depth = base_layer.saturating_add(layer_depth);
    if depth > MAX_TREE_DEPTH {
        return Err(HashError::InvalidTreeDepth(depth));
    }
    Ok(depth)
}

/// Verifies a range and its uncle hashes against a trusted file root.
///
/// Supply the number of real hashes in the requested base layer, derived from the file
/// length and base layer in the correlated request. The proof must reach the root and
/// carry canonical BEP 52 padding for any wholly padded nodes. Returns the requested
/// base-layer hashes in order, including any requested padding. Run on the hasher pool.
pub fn verify(
    response: &Hashes,
    pieces_root: Id32,
    layer_hash_count: u64,
) -> Result<Vec<[u8; Id32::LEN]>, HashError> {
    let request = response.request;
    if request.pieces_root != pieces_root {
        return Err(HashError::RootMismatch);
    }
    let depth = tree_depth(request.base_layer, layer_hash_count)?;
    request.validate_for_tree(depth)?;
    check_payload_len(response.hashes.len(), request.hashes_len())?;

    let range_depth = request.length.ilog2();
    let subtree_level = request.base_layer + range_depth;
    if subtree_level + request.uncle_count() != depth {
        return Err(HashError::IncompleteProof);
    }

    let hashes = response.hashes.as_chunks::<{ Id32::LEN }>().0;
    let (layer, uncles) = hashes.split_at(request.length as usize);
    let real = layer_hash_count.saturating_sub(u64::from(request.index));
    if real < u64::from(request.length) {
        let padding = zero_hash(request.base_layer);
        if layer[real as usize..]
            .iter()
            .any(|hash| hash != padding.as_bytes())
        {
            return Err(HashError::InvalidPadding);
        }
    }

    let mut root = subtree_root(layer);
    let mut position = request.index >> range_depth;
    for (level, hash) in (subtree_level..depth).zip(uncles) {
        let uncle = Id32(*hash);
        let uncle_start = u64::from(position ^ 1) << (level - request.base_layer);
        if uncle_start >= layer_hash_count && uncle != zero_hash(level) {
            return Err(HashError::InvalidPadding);
        }
        root = if position & 1 == 0 {
            hash_pair(&root, &uncle)
        } else {
            hash_pair(&uncle, &root)
        };
        position >>= 1;
    }
    if root != pieces_root {
        return Err(HashError::RootMismatch);
    }
    Ok(layer.to_vec())
}

// The caller supplies a nonempty, power-of-two slice of at most 512 hashes.
fn subtree_root(hashes: &[[u8; Id32::LEN]]) -> Id32 {
    if let [hash] = hashes {
        return Id32(*hash);
    }
    let (left, right) = hashes.split_at(hashes.len() / 2);
    hash_pair(&subtree_root(left), &subtree_root(right))
}

#[derive(Debug)]
struct Layer {
    hashes: Vec<Id32>,
    padding: Id32,
}

/// Cached Merkle layers for responding to hash requests for one file.
///
/// A tree built from leaf hashes serves leaf and piece requests. A tree built from
/// piece hashes serves the piece layer and higher layers.
#[derive(Debug)]
pub struct HashTree {
    base_layer: u32,
    depth: u32,
    pieces_root: Id32,
    layers: Vec<Layer>,
}

impl HashTree {
    /// Builds a cache from one complete layer of real hashes. For a piece layer, use
    /// the height given by `log2(piece_length / 16 KiB)`. For leaves, use zero.
    ///
    /// Run on the hasher pool. Padding is implicit and parents are computed once.
    pub fn from_layer(base_layer: u32, hashes: &[Id32]) -> Result<Self, HashError> {
        let depth = tree_depth(base_layer, hashes.len() as u64)?;
        let mut layers = Vec::with_capacity((depth - base_layer + 1) as usize);
        let mut current = hashes.to_vec();
        for level in base_layer..depth {
            let padding = zero_hash(level);
            let mut parents = Vec::with_capacity(current.len().div_ceil(2));
            let (pairs, tail) = current.as_chunks::<2>();
            parents.extend(pairs.iter().map(|[left, right]| hash_pair(left, right)));
            if let [last] = tail {
                parents.push(hash_pair(last, &padding));
            }
            layers.push(Layer {
                hashes: current,
                padding,
            });
            current = parents;
        }
        let [pieces_root] = current.as_slice() else {
            return Err(HashError::InvalidLayerWidth(hashes.len() as u64));
        };
        Ok(Self {
            base_layer,
            depth,
            pieces_root: *pieces_root,
            layers,
        })
    }

    /// Root of the stored tree.
    #[must_use]
    pub const fn pieces_root(&self) -> Id32 {
        self.pieces_root
    }

    /// Serves the requested range and proof from the cache. Unknown roots, unavailable
    /// layers and out-of-tree requests produce a reject with the original header.
    #[must_use]
    pub fn respond(&self, request: HashRequest) -> HashMessage {
        if !self.can_respond(request) {
            return HashMessage::Reject(request);
        }
        let mut hashes = BytesMut::with_capacity(request.hashes_len());
        self.write_hashes(request, &mut hashes);
        HashMessage::Hashes(Hashes {
            request,
            hashes: hashes.freeze(),
        })
    }

    fn can_respond(&self, request: HashRequest) -> bool {
        request.pieces_root == self.pieces_root
            && request.base_layer >= self.base_layer
            && request.validate_for_tree(self.depth).is_ok()
    }

    pub(super) fn encode_response(&self, request: HashRequest) -> Option<bytes::Bytes> {
        if !self.can_respond(request) {
            return None;
        }
        let mut out = BytesMut::with_capacity(5 + HEADER_LEN + request.hashes_len());
        write_header(&request, HASHES, request.hashes_len(), &mut out);
        self.write_hashes(request, &mut out);
        Some(out.freeze())
    }

    fn write_hashes(&self, request: HashRequest, hashes: &mut BytesMut) {
        let offset = (request.base_layer - self.base_layer) as usize;
        let base = &self.layers[offset];
        for index in u64::from(request.index)..u64::from(request.index) + u64::from(request.length)
        {
            let hash = base.hashes.get(index as usize).unwrap_or(&base.padding);
            hashes.put_slice(hash.as_bytes());
        }

        let range_depth = request.length.ilog2();
        let mut position = (request.index >> range_depth) as usize;
        let first_uncle_layer = offset + range_depth as usize;
        for layer in self.layers[first_uncle_layer..]
            .iter()
            .take(request.uncle_count() as usize)
        {
            let uncle = layer.hashes.get(position ^ 1).unwrap_or(&layer.padding);
            hashes.put_slice(uncle.as_bytes());
            position >>= 1;
        }
    }
}
