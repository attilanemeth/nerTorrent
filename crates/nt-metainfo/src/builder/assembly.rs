use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, HashMap};

use nt_core::{BLOCK_SIZE, Id20, Id32, PieceIndex};

use super::{BuildError, BuildPlan, BuiltTorrent, V2Piece, encoding};
use crate::merkle;

/// Collects piece or leaf hashes in any order before generating metainfo.
#[derive(Debug)]
pub struct TorrentAssembler<'a> {
    plan: &'a BuildPlan,
    v1: Vec<Option<Id20>>,
    v2: Vec<Vec<Option<Id32>>>,
    partial_leaves: HashMap<(usize, u32), BTreeMap<usize, Id32>>,
}

impl<'a> TorrentAssembler<'a> {
    pub(super) fn new(plan: &'a BuildPlan) -> Self {
        let v1 = if plan.format().has_v1() {
            vec![None; plan.piece_count() as usize]
        } else {
            Vec::new()
        };
        let v2 = if plan.format().has_v2() {
            plan.files()
                .map(|(_, file)| {
                    vec![None; file.length.div_ceil(u64::from(plan.piece_length())) as usize]
                })
                .collect()
        } else {
            Vec::new()
        };
        Self {
            plan,
            v1,
            v2,
            partial_leaves: HashMap::new(),
        }
    }

    /// Supplies the SHA-1 hash of the planned ranges (including any zero bytes).
    ///
    /// # Errors
    ///
    /// The index must be a v1 piece in the plan and must be supplied exactly once.
    pub fn set_v1_piece(&mut self, index: PieceIndex, hash: Id20) -> Result<(), BuildError> {
        let slot = self
            .v1
            .get_mut(index.0 as usize)
            .ok_or(BuildError::UnexpectedHash("v1 piece"))?;
        if slot.is_some() {
            return Err(BuildError::DuplicateHash("v1 piece"));
        }
        *slot = Some(hash);
        Ok(())
    }

    /// Supplies the SHA-256 Merkle result for a planned v2 piece. Use the planned leaf width,
    /// which is the file's own Merkle width when the file fits in a single piece.
    ///
    /// # Errors
    ///
    /// The file and piece must exist in the v2 plan and must not already have a hash or leaves.
    pub fn set_v2_piece(
        &mut self,
        file_index: usize,
        piece_in_file: u32,
        hash: Id32,
    ) -> Result<(), BuildError> {
        let piece = self.v2_slot(file_index, piece_in_file)?;
        if self
            .partial_leaves
            .contains_key(&(file_index, piece_in_file))
        {
            return Err(BuildError::DuplicateHash("v2 piece leaves"));
        }
        self.store_v2_piece(piece, hash);
        Ok(())
    }

    /// Supplies all actual leaf hashes of one v2 piece in leaf order, without padding.
    ///
    /// # Errors
    ///
    /// The piece and leaf count must fit the plan and the piece must have no prior hashes.
    pub fn set_v2_leaves(
        &mut self,
        file_index: usize,
        piece_in_file: u32,
        hashes: &[Id32],
    ) -> Result<(), BuildError> {
        let piece = self.v2_slot(file_index, piece_in_file)?;
        if self
            .partial_leaves
            .contains_key(&(file_index, piece_in_file))
        {
            return Err(BuildError::DuplicateHash("v2 piece leaves"));
        }
        if hashes.len() != piece.leaf_count() {
            return Err(BuildError::UnexpectedHash("v2 leaf count"));
        }
        let hash = fold_leaves(piece, hashes)?;
        self.store_v2_piece(piece, hash);
        Ok(())
    }

    /// Supplies one SHA-256 leaf hash by its index within the real file.
    ///
    /// # Errors
    ///
    /// The leaf must exist in the v2 plan and must not already be supplied as a leaf or as
    /// part of a complete result for its piece.
    pub fn set_v2_leaf(
        &mut self,
        file_index: usize,
        leaf_in_file: u64,
        hash: Id32,
    ) -> Result<(), BuildError> {
        let blocks_per_piece = u64::from(self.plan.piece_length() / BLOCK_SIZE);
        if blocks_per_piece == 0 {
            return Err(BuildError::UnexpectedHash("v2 leaf"));
        }
        let piece_in_file = u32::try_from(leaf_in_file / blocks_per_piece)
            .map_err(|_| BuildError::UnexpectedHash("v2 leaf"))?;
        let piece = self.v2_slot(file_index, piece_in_file)?;
        let index = (leaf_in_file % blocks_per_piece) as usize;
        let count = piece.leaf_count();
        if index >= count {
            return Err(BuildError::UnexpectedHash("v2 leaf"));
        }
        let key = (file_index, piece_in_file);
        let partial = self.partial_leaves.entry(key).or_default();
        match partial.entry(index) {
            Entry::Occupied(_) => return Err(BuildError::DuplicateHash("v2 leaf")),
            Entry::Vacant(slot) => {
                slot.insert(hash);
            }
        }
        if partial.len() == count {
            let hashes: Vec<_> = partial.values().copied().collect();
            let hash = fold_leaves(piece, &hashes)?;
            self.partial_leaves.remove(&key);
            self.store_v2_piece(piece, hash);
        }
        Ok(())
    }

    fn v2_slot(&self, file_index: usize, piece_in_file: u32) -> Result<V2Piece, BuildError> {
        let piece = self
            .plan
            .v2_piece(file_index, piece_in_file)
            .ok_or(BuildError::UnexpectedHash("v2 piece"))?;
        if self.v2[file_index][piece_in_file as usize].is_some() {
            return Err(BuildError::DuplicateHash("v2 piece"));
        }
        Ok(piece)
    }

    fn store_v2_piece(&mut self, piece: V2Piece, hash: Id32) {
        self.v2[piece.file_index][piece.piece_in_file as usize] = Some(hash);
    }

    /// Emits and re-parses the canonical torrent bytes and returns their info hashes.
    ///
    /// # Errors
    ///
    /// Returns an error if any required hash is missing or the encoded torrent fails validation.
    pub fn finish(self) -> Result<BuiltTorrent, BuildError> {
        let v1 = collect_hashes(self.v1, "v1 piece")?;
        let v2 = self
            .v2
            .into_iter()
            .map(|hashes| collect_hashes(hashes, "v2 piece or leaves"))
            .collect::<Result<_, _>>()?;
        encoding::finish(&self.plan.layout, v1, v2, &self.plan.options)
    }
}

fn collect_hashes<T>(hashes: Vec<Option<T>>, kind: &'static str) -> Result<Vec<T>, BuildError> {
    hashes
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .ok_or(BuildError::MissingHash(kind))
}

fn fold_leaves(piece: V2Piece, hashes: &[Id32]) -> Result<Id32, BuildError> {
    merkle::piece_hash(hashes, piece.leaf_width())
        .ok_or(BuildError::UnexpectedHash("v2 leaf width"))
}
