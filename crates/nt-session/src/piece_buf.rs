//! In-memory piece assembly and its admission budget.
//!
//! Received blocks of a piece are kept in memory (still charged to the shared
//! [`nt_storage::StoreBuffer`]) until the piece is complete, hashed straight from the
//! blocks, and written to disk with one job only if the hash matches.
//!
//! # Deadlock freedom
//!
//! Pieces that are *incomplete* hold store-buffer permits until the network delivers their
//! missing blocks, so if they could take the whole budget, peers would wait for permits
//! that only more incoming blocks can free. [`PartialBudget`] therefore caps the bytes of
//! pieces that may sit incomplete in memory to at most half of the store buffer. A piece is
//! *admitted* when its first block arrives (its whole length is reserved, so an admitted
//! piece can always finish in memory); if the cap is reached the piece is written through
//! block by block instead (the M1 path: write on arrival, read back to hash). Everything
//! else that holds permits releases them through finite work that needs no further store
//! reservation. This includes write-through blocks, complete pieces being hashed or written,
//! and web-seed blocks whose remaining HTTP ranges use their existing reservations. At least
//! `capacity - cap` bytes are eventually freed, and peers never ask for more than that in
//! one reservation (see `chunk_limit`).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use nt_core::BLOCK_SIZE;
use nt_storage::Permit;

use crate::memory::{ByteCharge, Gauge, MemoryCounters};
use crate::smart_ban::PieceSenders;

/// Largest group of blocks a peer task reserves and hands to the actor at once.
const MAX_CHUNK_BYTES: usize = 256 * 1024;

/// Budget for the bytes of incomplete pieces held in memory (shared by all torrents).
#[derive(Debug)]
pub(crate) struct PartialBudget {
    cap: usize,
    used: AtomicUsize,
    pub(crate) memory: Arc<MemoryCounters>,
}

impl PartialBudget {
    /// Half the store buffer, but always leaving room for one block.
    pub(crate) fn for_store(capacity: usize, memory: Arc<MemoryCounters>) -> Self {
        Self {
            cap: (capacity / 2).min(capacity.saturating_sub(BLOCK_SIZE as usize)),
            used: AtomicUsize::new(0),
            memory,
        }
    }

    /// Reserves `bytes` for one piece, or `None` if the cap would be exceeded.
    pub(crate) fn try_admit(self: &Arc<Self>, bytes: usize) -> Option<Admission> {
        self.used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |u| {
                u.checked_add(bytes).filter(|n| *n <= self.cap)
            })
            .ok()?;
        Some(Admission {
            budget: Arc::clone(self),
            bytes,
        })
    }

    /// Largest number of bytes a peer may reserve from the store buffer in one request:
    /// the part of the budget that incomplete pieces can never occupy.
    pub(crate) fn chunk_limit(&self, capacity: usize) -> usize {
        capacity
            .saturating_sub(self.cap)
            .clamp(BLOCK_SIZE as usize, MAX_CHUNK_BYTES)
    }

    /// Store-buffer headroom that incomplete pieces can never occupy, so a read reserving
    /// at most this much is eventually admitted (its competitors release without needing
    /// network input). Both initial checks and spill read-back stay within this headroom.
    pub(crate) fn read_limit(&self, capacity: usize) -> usize {
        capacity.saturating_sub(self.cap).max(BLOCK_SIZE as usize)
    }

    #[cfg(test)]
    pub(crate) fn used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }
}

/// A reservation in a [`PartialBudget`]; returned on drop.
#[derive(Debug)]
pub(crate) struct Admission {
    budget: Arc<PartialBudget>,
    bytes: usize,
}

impl Drop for Admission {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

/// The blocks of one admitted piece, indexed by block number.
#[derive(Debug)]
pub(crate) struct PieceBuf {
    slots: Vec<Option<Bytes>>,
    received: usize,
    permit: Permit,
    admission: Admission,
    buffered: ByteCharge,
    /// Who sent each block (smart ban).
    pub(crate) senders: PieceSenders,
}

impl PieceBuf {
    pub(crate) fn new(piece_len: u32, admission: Admission) -> Self {
        Self {
            slots: vec![None; piece_len.div_ceil(BLOCK_SIZE) as usize],
            received: 0,
            permit: Permit::empty(),
            buffered: admission.budget.memory.charge(Gauge::PieceBuffer, 0),
            admission,
            senders: PieceSenders::default(),
        }
    }

    /// Stores a block (with its store-buffer share). Returns `false` and drops both if the
    /// slot does not exist or is already filled.
    pub(crate) fn insert(&mut self, offset: u32, data: Bytes, permit: Permit) -> bool {
        let Some(slot) = self.slots.get_mut((offset / BLOCK_SIZE) as usize) else {
            return false;
        };
        if slot.is_some() {
            return false;
        }
        self.buffered.add(data.len());
        *slot = Some(data);
        self.received += 1;
        self.permit.merge(permit);
        true
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.received == 0
    }

    pub(crate) fn is_complete(&self) -> bool {
        self.received == self.slots.len()
    }

    /// The blocks in order and the permit covering them. The admission is released here:
    /// a complete piece no longer waits for the network.
    pub(crate) fn into_parts(self) -> (Vec<Bytes>, Permit, PieceSenders, ByteCharge) {
        let Self {
            slots,
            permit,
            admission,
            senders,
            buffered,
            ..
        } = self;
        drop(admission);
        (
            slots.into_iter().flatten().collect(),
            permit,
            senders,
            buffered,
        )
    }

    #[cfg(test)]
    pub(crate) fn admitted_bytes(&self) -> usize {
        self.admission.bytes
    }
}

#[cfg(test)]
mod tests {
    use nt_storage::StoreBuffer;

    use super::*;

    #[test]
    fn admission_is_capped_and_returned() {
        let b = Arc::new(PartialBudget::for_store(256 * 1024, Arc::default()));
        let a = b.try_admit(100 * 1024).unwrap();
        assert!(b.try_admit(100 * 1024).is_none());
        let c = b.try_admit(28 * 1024).unwrap();
        assert_eq!(b.used(), 128 * 1024);
        drop(a);
        assert_eq!(b.used(), 28 * 1024);
        drop(c);
        assert_eq!(b.used(), 0);
    }

    #[test]
    fn tiny_store_admits_nothing_and_still_allows_a_block() {
        let b = Arc::new(PartialBudget::for_store(16 * 1024, Arc::default()));
        assert!(b.try_admit(1).is_none());
        assert!(b.chunk_limit(16 * 1024) >= BLOCK_SIZE as usize);
    }

    #[test]
    fn piece_assembles_and_releases() {
        let sb = StoreBuffer::new(1024 * 1024);
        let b = Arc::new(PartialBudget::for_store(1024 * 1024, Arc::default()));
        let plen = BLOCK_SIZE * 2 + 5;
        let mut p = PieceBuf::new(plen, b.try_admit(plen as usize).unwrap());
        assert_eq!(p.admitted_bytes(), plen as usize);
        assert!(p.insert(
            BLOCK_SIZE,
            Bytes::from(vec![1; BLOCK_SIZE as usize]),
            sb.try_reserve(BLOCK_SIZE as usize).unwrap()
        ));
        // Duplicate and out-of-range blocks are refused.
        assert!(!p.insert(BLOCK_SIZE, Bytes::new(), Permit::empty()));
        assert!(!p.insert(10 * BLOCK_SIZE, Bytes::new(), Permit::empty()));
        assert!(!p.is_complete());
        assert!(p.insert(
            0,
            Bytes::from(vec![0; BLOCK_SIZE as usize]),
            Permit::empty()
        ));
        assert!(p.insert(2 * BLOCK_SIZE, Bytes::from(vec![2; 5]), Permit::empty()));
        assert!(p.is_complete());
        let (blocks, permit, _, buffered) = p.into_parts();
        assert_eq!(b.memory.get(Gauge::PieceBuffer), u64::from(plen));
        drop(buffered);
        assert_eq!(b.memory.get(Gauge::PieceBuffer), 0);
        assert_eq!(b.used(), 0, "admission released when the piece completes");
        assert_eq!(blocks.iter().map(|x| x[0]).collect::<Vec<_>>(), [0, 1, 2]);
        assert_eq!(permit.bytes(), BLOCK_SIZE as usize);
        drop(permit);
        assert_eq!(sb.available(), sb.capacity());
    }
}
