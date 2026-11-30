//! Restore received blocks and capture partial-piece checkpoints.

use std::fmt;

use nt_core::{Bitfield, PieceIndex, blocks_in_piece};

use crate::{BState, Block, PState, Picker};

#[cfg(test)]
mod tests;

/// A partial-piece bitmap could not be installed. The receiving picker is unchanged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RestoreError {
    /// The piece index is out of range.
    UnknownPiece,
    /// The piece is already verified.
    AlreadyHave,
    /// The piece is being retried with isolated peer attribution.
    InParole,
    /// All blocks have already arrived and the piece is awaiting a hash result.
    Hashing,
    /// The piece has no active deadline in the streaming scheduler.
    NoDeadline,
    /// The bitmap length does not match the piece geometry.
    WrongBlockCount { expected: u32, actual: u32 },
    /// An incoming bit overlaps a live request that would need a wire cancellation.
    OutstandingRequest,
    /// Applying the bitmap would complete the piece without a completion event.
    WouldComplete,
}

impl fmt::Display for RestoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownPiece => f.write_str("unknown piece"),
            Self::AlreadyHave => f.write_str("piece is already verified"),
            Self::InParole => f.write_str("piece is in parole"),
            Self::Hashing => f.write_str("piece is awaiting a hash result"),
            Self::NoDeadline => f.write_str("piece has no active deadline"),
            Self::WrongBlockCount { expected, actual } => {
                write!(f, "expected {expected} block bits, got {actual}")
            }
            Self::OutstandingRequest => f.write_str("restored block has an outstanding request"),
            Self::WouldComplete => f.write_str("restoring these blocks would complete the piece"),
        }
    }
}

impl std::error::Error for RestoreError {}

pub(super) fn validate_bitmap(blocks: &Bitfield, expected: u32) -> Result<(), RestoreError> {
    if blocks.len() != expected {
        return Err(RestoreError::WrongBlockCount {
            expected,
            actual: blocks.len(),
        });
    }
    if !blocks.none() && blocks.is_full() {
        return Err(RestoreError::WouldComplete);
    }
    Ok(())
}

/// Check the entire merge before touching live state or reservation accounting.
pub(super) fn count_new_blocks(
    blocks: &Bitfield,
    received: u32,
    mut state: impl FnMut(usize) -> BState,
) -> Result<u32, RestoreError> {
    let mut added = 0;
    for index in blocks.iter_ones() {
        match state(index as usize) {
            BState::None => added += 1,
            BState::Received => {}
            BState::Requested => return Err(RestoreError::OutstandingRequest),
        }
    }
    if received + added == blocks.len() {
        return Err(RestoreError::WouldComplete);
    }
    Ok(added)
}

impl Picker {
    /// Restore stored blocks as received, with unknown peer attribution. Configure piece
    /// geometry and verified pieces first, then apply the partial checkpoints before picking.
    /// An all-zero bitmap is a no-op. Applying the same partial bitmap again is idempotent.
    ///
    /// The caller must ensure that the corresponding data is available in storage. The last
    /// missing block still produces a completion event and the piece must pass its hash check.
    ///
    /// # Errors
    /// Rejects unknown, verified, hashing, or parole pieces, mismatched geometry, overlap
    /// with live requests, and any bitmap that would leave the piece fully received.
    pub fn restore_partial(
        &mut self,
        piece: PieceIndex,
        blocks: &Bitfield,
    ) -> Result<(), RestoreError> {
        let info = self
            .info
            .get(piece.get())
            .ok_or(RestoreError::UnknownPiece)?;
        if info.state == PState::Have {
            return Err(RestoreError::AlreadyHave);
        }
        if self.parole.contains_key(&piece) {
            return Err(RestoreError::InParole);
        }
        if info.state == PState::Hashing {
            return Err(RestoreError::Hashing);
        }
        validate_bitmap(blocks, blocks_in_piece(info.len))?;
        if blocks.none() {
            return Ok(());
        }

        let added = if let Some(part) = self.partial(info) {
            count_new_blocks(blocks, part.received, |index| part.blocks[index].state)?
        } else {
            blocks.count_ones()
        };
        if added == 0 {
            return Ok(());
        }

        self.ensure_partial(piece.0);
        let info = &self.info[piece.get()];
        let part = &mut self.partials[info.priority.index()][info.slot as usize];
        for index in blocks.iter_ones() {
            let block = &mut part.blocks[index as usize];
            if block.state == BState::None {
                *block = Block {
                    state: BState::Received,
                    ..Block::NONE
                };
            }
        }
        part.none_count -= added;
        part.received += added;
        if part.none_count == 0 {
            self.info[piece.get()].state = PState::Saturated;
            self.unlist(piece.0);
        }
        Ok(())
    }

    /// Snapshot the received blocks of an incomplete piece. Returns `None` when no data
    /// has arrived or the piece is already fully received. Only checkpoint blocks whose
    /// data is durable in storage. The bitmap carries no peer or parole attribution.
    #[must_use]
    pub fn partial_blocks(&self, piece: PieceIndex) -> Option<Bitfield> {
        let part = self.partial(self.info.get(piece.get())?)?;
        if part.received == 0 {
            return None;
        }
        let mut bits = Bitfield::new(part.blocks.len() as u32);
        for (index, block) in part.blocks.iter().enumerate() {
            if block.state == BState::Received {
                bits.set(index as u32);
            }
        }
        Some(bits)
    }
}
