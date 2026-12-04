//! Piece picker and block state (sans-IO).
//!
//! libtorrent-style design (ARCHITECTURE.md §5):
//!
//! * One flat vector `order` of piece indices, partitioned into priority **buckets**
//!   (`bucket = availability * 2 + (!partial)`), so partially downloaded pieces sort before
//!   untouched ones of the same rarity. Pieces are shuffled within a bucket. A back-index
//!   lets HAVE updates swap pieces across bucket boundaries without re-sorting.
//! * A sparse position index lets mixed-priority picks visit High, Normal, and Low in
//!   order while preserving the bucket order within each tier. Skip has no picking tier.
//! * Pieces that cannot yield a new block request (we have them, they await hashing, or every
//!   block is already requested/received) live in a trailing *removed* region and are not
//!   scanned.
//! * Whole-peer "have all" (fast extension) is a global `seeds` offset, so it is O(1) and does
//!   not change the relative order.
//!
//! No tokio, no clock, no global RNG: the only randomness is an internal xorshift seeded by
//! the caller.
//!
//! Usage contract: every connected peer is registered exactly once with
//! [`Picker::add_peer_bitfield`] (use an empty bitfield for "has nothing yet") or
//! [`Picker::peer_has_all`], later `peer_has` for HAVE messages, and unregistered with
//! [`Picker::remove_peer_bitfield`] (passing its *current* bitfield) or
//! [`Picker::peer_lost_all`].
//!
//! Use [`Picker::on_block_received_from`] and [`Picker::on_hash_result_with_attribution`]
//! together for source attribution. On disconnect use [`Picker::abort_peer_with_parole`]
//! and discard the stored blocks of any interrupted trials it reports.
//!
//! Use [`Picker::set_peer_speed`] to enable speed-based piece affinity for regular picks.
//! Requests within a piece always use ascending block order.
//!
//! TODO(post-M1): reverse picking for snubbed peers and 4 MiB extent affinity.

#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::sync::Arc;

use nt_core::{BLOCK_SIZE, Bitfield, BlockRef, PieceIndex};

mod affinity;
pub mod deadline;
mod endgame;
mod events;
mod layout;
mod parole;
mod priority;
#[cfg(test)]
mod priority_tests;
mod requests;
pub mod resume;
#[cfg(test)]
mod robustness_tests;
mod sequential;
#[cfg(test)]
mod sequential_tests;
#[cfg(test)]
mod short_piece_tests;
mod speculation;

pub use affinity::PeerSpeed;
pub use endgame::{BlockArrival, EndgameLimits};
pub use parole::HashOutcome;
pub use priority::Priority;

use endgame::Endgame;
use layout::PieceLayout;
use parole::{Parole, Sources};
use priority::PriorityIndex;
use requests::{BState, Block, Partial, block_ref};
use sequential::Sequential;

#[cfg(test)]
mod tests;

/// Opaque identifier of a peer, chosen by the caller. `u32::MAX` is reserved.
/// When using source attribution, keep identifiers unique across pending hashes and parole
/// investigations, including those that refer to disconnected peers.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug)]
pub struct PeerKey(pub u32);

const NO_PEER: u32 = u32::MAX;
const NO_SLOT: u32 = u32::MAX;
/// `PieceInfo::bucket` value for pieces in the removed region.
const REMOVED: u32 = u32::MAX;
/// Random-first mode lasts until we have this many pieces.
const RANDOM_FIRST_PIECES: u32 = 4;
/// Result of [`Picker::on_block_received`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum BlockOutcome {
    /// Unknown piece, bad geometry, duplicate, or piece already complete: drop the data.
    Ignored,
    /// Block stored in the piece's buffer; more blocks are needed.
    Accepted,
    /// That was the last block: hash the piece and call [`Picker::on_hash_result`].
    PieceComplete(PieceIndex),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum PState {
    /// Untouched, listed.
    Open,
    /// Has block state and still has unrequested blocks, listed.
    Partial,
    /// Has block state and every block is requested or received, not listed.
    Saturated,
    /// All blocks received, waiting for the hash result, not listed.
    Hashing,
    /// Verified, not listed.
    Have,
}

#[derive(Clone, Copy, Debug)]
struct PieceInfo {
    /// Number of registered peers (excluding `seeds`) that have the piece.
    raw: u32,
    /// Index into `order`.
    pos: u32,
    /// Bucket index, or [`REMOVED`].
    bucket: u32,
    state: PState,
    priority: Priority,
    /// Index into `partials` or [`NO_SLOT`].
    slot: u32,
    /// Fixed by the layout at construction, so random and rarest-first scans need no lookup.
    len: u32,
}

/// xorshift64* — tiny, deterministic, dependency-free.
#[derive(Clone, Debug)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed ^ 0x9E37_79B9_7F4A_7C15 | 1)
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    /// Uniform-ish value in `0..n` (`n > 0`).
    fn below(&mut self, n: u32) -> u32 {
        // Multiply-shift; negligible bias for our purposes.
        (((self.next_u64() >> 32) * u64::from(n)) >> 32) as u32
    }
}

/// The piece picker. See the crate docs.
#[derive(Clone, Debug)]
pub struct Picker {
    layout: PieceLayout,
    info: Vec<PieceInfo>,
    /// All pieces; `start[b]..start[b+1]` is bucket `b`; the last bucket is the removed region.
    order: Vec<u32>,
    /// Bucket boundaries; length is `live_buckets + 2`.
    start: Vec<u32>,
    partials: [Vec<Partial>; 4],
    we_have: Bitfield,
    skipped: Bitfield,
    remaining: u32,
    remaining_bytes: u64,
    /// Missing wanted bytes offered by non-have-all peers.
    offered_bytes: u64,
    priorities: Option<Box<PriorityIndex>>,
    seeds: u32,
    web_seeds: u32,
    peers: u32,
    hashing: u32,
    hash_failures: HashMap<u32, u32>,
    endgame: Endgame,
    hash_sources: HashMap<PieceIndex, Sources>,
    parole: HashMap<PieceIndex, Parole>,
    rng: Rng,
    scratch: Vec<u32>,
    picking: Option<Box<affinity::PickingOptions>>,
}

impl Picker {
    /// New picker with a fixed default seed (deterministic).
    #[must_use]
    pub fn new(num_pieces: u32, piece_length: u32, total_length: u64) -> Self {
        Self::with_seed(
            num_pieces,
            piece_length,
            total_length,
            0x6e65_7274_6f72_7265,
        )
    }

    /// New picker with an explicit RNG seed.
    #[must_use]
    pub fn with_seed(num_pieces: u32, piece_length: u32, total_length: u64, seed: u64) -> Self {
        Self::with_seed_and_endgame_limits(
            num_pieces,
            piece_length,
            total_length,
            seed,
            EndgameLimits::default(),
        )
    }

    /// New picker with an explicit RNG seed and endgame limits.
    #[must_use]
    pub fn with_seed_and_endgame_limits(
        num_pieces: u32,
        piece_length: u32,
        total_length: u64,
        seed: u64,
        limits: EndgameLimits,
    ) -> Self {
        let mut rng = Rng::new(seed);
        let mut order: Vec<u32> = (0..num_pieces).collect();
        // Fisher-Yates.
        for i in (1..order.len()).rev() {
            let j = rng.below(i as u32 + 1) as usize;
            order.swap(i, j);
        }
        let layout = PieceLayout::new(num_pieces, piece_length, total_length);
        let mut info = vec![
            PieceInfo {
                raw: 0,
                pos: 0,
                bucket: 1,
                state: PState::Open,
                priority: Priority::Normal,
                slot: NO_SLOT,
                len: piece_length,
            };
            num_pieces as usize
        ];
        for (i, &p) in order.iter().enumerate() {
            info[p as usize].pos = i as u32;
        }
        let mut remaining_bytes = 0;
        for (info, len) in info.iter_mut().zip(layout.piece_lengths()) {
            info.len = len;
            remaining_bytes += u64::from(len);
        }
        Self {
            layout,
            info,
            order,
            // Live buckets 0 (avail 0, partial) and 1 (avail 0, open); everything is in bucket 1.
            start: vec![0, 0, num_pieces, num_pieces],
            partials: Default::default(),
            we_have: Bitfield::new(num_pieces),
            skipped: Bitfield::new(num_pieces),
            remaining: num_pieces,
            remaining_bytes,
            offered_bytes: 0,
            priorities: None,
            seeds: 0,
            web_seeds: 0,
            peers: 0,
            hashing: 0,
            hash_failures: HashMap::new(),
            endgame: Endgame::new(limits),
            hash_sources: HashMap::new(),
            parole: HashMap::new(),
            rng,
            scratch: Vec::new(),
            picking: None,
        }
    }

    /// Configure piece lengths for a file-aligned torrent before recording any blocks or hashes.
    /// Entries must be in strictly increasing piece order, in range, and have lengths in
    /// `1..=piece_length`. An invalid list or a picker with block or hash state is unchanged.
    ///
    /// An unlisted piece uses the full piece length, except for the last piece, which uses the
    /// constructor's linear geometry. If the list includes every shortened piece, pass the
    /// nominal capacity (`num_pieces * piece_length`, in `u64`) to the constructor. To pass the
    /// sum of file sizes instead, include the last piece explicitly (even if full). An empty
    /// list restores linear geometry.
    #[must_use]
    pub fn with_short_pieces(mut self, short: Arc<[(u32, u32)]>) -> Self {
        if self.partial_count() == 0
            && self.hashing == 0
            && self.we_have.count_ones() == 0
            && self.hash_failures.is_empty()
            && self.layout.set_short_pieces(short)
        {
            self.remaining_bytes = 0;
            self.offered_bytes = 0;
            for (info, len) in self.info.iter_mut().zip(self.layout.piece_lengths()) {
                info.len = len;
                if info.priority != Priority::Skip {
                    self.remaining_bytes += u64::from(len);
                    if info.raw != 0 {
                        self.offered_bytes += u64::from(len);
                    }
                }
            }
            if let Some(index) = self.picking.as_mut().and_then(|p| p.sequential.as_mut()) {
                *index = Sequential::from_info(&self.info);
            }
        }
        self
    }

    // ---- queries -------------------------------------------------------------------------

    /// Number of pieces.
    #[must_use]
    pub fn num_pieces(&self) -> u32 {
        self.info.len() as u32
    }

    /// Total bytes across the pieces in the torrent's geometry.
    #[must_use]
    pub const fn total_length(&self) -> u64 {
        self.layout.total_length()
    }

    /// Pieces we have verified.
    #[must_use]
    pub const fn we_have(&self) -> &Bitfield {
        &self.we_have
    }

    /// True if we have verified `piece`.
    #[must_use]
    pub fn have(&self, piece: PieceIndex) -> bool {
        self.we_have.get(piece.0)
    }

    /// Encodes four pieces per byte, lowest index in the least significant bits.
    /// Codes are 0 missing, 1 verified, 2 requested or received (including hashing),
    /// and 3 skipped. Verified takes precedence over skipped, then downloading.
    /// The caller bounds the piece count before requesting this allocation.
    #[must_use]
    pub fn packed_piece_states(&self, streaming: Option<&deadline::DeadlineScheduler>) -> Vec<u8> {
        let mut packed = Vec::with_capacity(self.info.len().div_ceil(4));
        for pieces in self.info.chunks(4) {
            let mut byte = 0;
            for (index, piece) in pieces.iter().enumerate() {
                let state = match (piece.state, piece.priority) {
                    (PState::Have, _) => 1,
                    (_, Priority::Skip) => 3,
                    (PState::Open, _) => 0,
                    _ => 2,
                };
                byte |= state << (index * 2);
            }
            packed.push(byte);
        }
        // The streaming scheduler owns its requests separately. Only pieces
        // with outstanding streaming requests need a second look.
        if let Some(streaming) = streaming {
            for piece in streaming.requested_pieces() {
                let index = piece.0 as usize;
                let shift = (index % 4) * 2;
                if index < self.info.len()
                    && let Some(byte) = packed.get_mut(index / 4)
                    && *byte & (3 << shift) == 0
                {
                    *byte |= 2 << shift;
                }
            }
        }
        packed
    }

    /// True once every non-Skip piece is verified.
    #[must_use]
    pub const fn is_complete(&self) -> bool {
        self.remaining == 0
    }

    /// Number of non-Skip pieces, including verified ones.
    #[must_use]
    pub const fn wanted_count(&self) -> u32 {
        self.we_have.len() - self.skipped.count_ones()
    }

    /// Number of non-Skip pieces still awaiting verification.
    #[must_use]
    pub const fn remaining_count(&self) -> u32 {
        self.remaining
    }

    /// Bytes in non-Skip, unverified pieces offered by registered BitTorrent peers.
    /// Counts each piece once at its actual length, including short pieces. O(1).
    #[must_use]
    pub const fn available_missing_bytes(&self) -> u64 {
        if self.seeds != 0 {
            self.remaining_bytes
        } else {
            self.offered_bytes
        }
    }

    /// True if `peer_bitfield` has a non-Skip piece we lack.
    #[must_use]
    pub fn is_interesting(&self, peer_bitfield: &Bitfield) -> bool {
        if self.skipped.none() {
            return self.we_have.lacks_any_of(peer_bitfield);
        }
        self.we_have
            .as_bytes()
            .iter()
            .zip(self.skipped.as_bytes())
            .zip(peer_bitfield.as_bytes())
            .any(|((&have, &skip), &peer)| peer & !(have | skip) != 0)
    }

    /// Number of registered peers.
    #[must_use]
    pub const fn peer_count(&self) -> u32 {
        self.peers
    }

    /// Number of peers that have `piece` (including have-all peers).
    #[must_use]
    pub fn availability(&self, piece: PieceIndex) -> u32 {
        self.info
            .get(piece.get())
            .map_or(0, |i| i.raw + self.seeds + self.web_seeds)
    }

    /// Number of pieces with block state (partially downloaded or saturated).
    #[must_use]
    pub fn partial_count(&self) -> usize {
        self.partials.iter().map(Vec::len).sum()
    }

    /// How many times `piece` failed its hash check (for parole mode).
    #[must_use]
    pub fn hash_failures(&self, piece: PieceIndex) -> u32 {
        self.hash_failures.get(&piece.0).copied().unwrap_or(0)
    }

    /// Pieces fully received and awaiting a hash result.
    #[must_use]
    pub const fn hashing_count(&self) -> u32 {
        self.hashing
    }

    /// The first two peers currently holding a reservation for `block`.
    /// Use [`Self::block_requesters_all`] with a custom limit above two.
    #[must_use]
    pub fn block_requesters(&self, block: BlockRef) -> [Option<PeerKey>; 2] {
        self.block(block)
            .map_or([None; 2], |(part, index)| part.blocks[index].requesters())
    }

    /// All peers currently holding a reservation for `block`.
    pub fn block_requesters_all(&self, block: BlockRef) -> impl Iterator<Item = PeerKey> + '_ {
        self.block(block).into_iter().flat_map(|(part, index)| {
            part.blocks[index]
                .requesters()
                .into_iter()
                .flatten()
                .chain(part.overflow.get(&index).into_iter().flatten().copied())
        })
    }

    /// Number of outstanding duplicate reservations issued to this peer, including
    /// speculative requests made by [`Self::pick_with_speculation`].
    #[must_use]
    pub fn endgame_duplicates(&self, peer: PeerKey) -> usize {
        self.endgame.duplicates(peer)
    }

    /// Update the peer's snubbed status. Snubbed peers can still receive ordinary work.
    /// Existing reservations are kept. Disconnecting clears this status.
    pub fn set_peer_snubbed(&mut self, peer: PeerKey, snubbed: bool) {
        if peer.0 != NO_PEER {
            self.endgame.set_snubbed(peer, snubbed);
        }
    }

    /// True when every block that can still be requested has been requested at least once
    /// and some are still outstanding. Duplicate requests are subject to [`EndgameLimits`].
    #[must_use]
    pub fn is_endgame(&self) -> bool {
        !self.has_ordinary_work()
            && Priority::WANTED.iter().any(|priority| {
                self.partials[priority.index()]
                    .iter()
                    .any(|p| self.info[p.piece as usize].state == PState::Saturated)
            })
    }

    // ---- availability --------------------------------------------------------------------

    /// Registers a peer with its bitfield; counts its pieces as available.
    pub fn add_peer_bitfield(&mut self, bf: &Bitfield) {
        self.peers += 1;
        if bf.none() {
            return;
        }
        for i in bf.iter_ones() {
            self.inc(i);
        }
    }

    /// Unregisters a peer; `bf` must be its current bitfield (initial plus HAVEs).
    pub fn remove_peer_bitfield(&mut self, bf: &Bitfield) {
        self.peers = self.peers.saturating_sub(1);
        if bf.none() {
            return;
        }
        for i in bf.iter_ones() {
            self.dec(i);
        }
    }

    /// A registered peer announced one more piece (HAVE). O(1) with default priorities.
    pub fn peer_has(&mut self, piece: PieceIndex) {
        self.inc(piece.0);
    }

    /// A registered, non-have-all peer withdrew a piece it announced (BEP 54 `lt_donthave`);
    /// the caller clears the bit in the peer's bitfield. O(1) with default priorities.
    pub fn peer_lost(&mut self, piece: PieceIndex) {
        self.dec(piece.0);
    }

    /// Registers a peer that has every piece (fast extension `HaveAll`). O(1).
    pub fn peer_has_all(&mut self) {
        self.peers += 1;
        self.seeds += 1;
    }

    /// Unregisters a have-all peer. O(1).
    pub fn peer_lost_all(&mut self) {
        self.peers = self.peers.saturating_sub(1);
        self.seeds = self.seeds.saturating_sub(1);
    }

    /// Registers an HTTP seed with every piece for picking. O(1).
    pub fn add_web_seed(&mut self) {
        self.peers += 1;
        self.web_seeds += 1;
    }

    /// Unregisters an HTTP seed. O(1).
    pub fn remove_web_seed(&mut self) {
        self.peers = self.peers.saturating_sub(1);
        self.web_seeds = self.web_seeds.saturating_sub(1);
    }

    fn inc(&mut self, piece: u32) {
        let Some(i) = self.info.get_mut(piece as usize) else {
            return;
        };
        if i.raw == 0 && i.priority != Priority::Skip && i.state != PState::Have {
            self.offered_bytes += u64::from(i.len);
        }
        i.raw = i.raw.saturating_add(1);
        self.rebucket(piece);
    }

    fn dec(&mut self, piece: u32) {
        let Some(i) = self.info.get_mut(piece as usize) else {
            return;
        };
        if i.raw == 0 {
            return;
        }
        i.raw -= 1;
        if i.raw == 0 && i.priority != Priority::Skip && i.state != PState::Have {
            self.offered_bytes -= u64::from(i.len);
        }
        self.rebucket(piece);
    }

    // ---- bucket machinery ----------------------------------------------------------------

    /// Index of the removed bucket.
    fn nb(&self) -> u32 {
        self.start.len() as u32 - 2
    }

    /// One past the last listed element.
    fn list_end(&self) -> u32 {
        self.start[self.nb() as usize]
    }

    /// First index that can hold a piece some peer has.
    fn avail_start(&self) -> u32 {
        if self.seeds > 0 || self.web_seeds > 0 {
            0
        } else {
            self.start.get(2).copied().unwrap_or(0)
        }
    }

    fn want_bucket(&self, piece: u32) -> u32 {
        let i = &self.info[piece as usize];
        i.raw * 2 + u32::from(i.state != PState::Partial)
    }

    /// Moves a listed piece to the bucket matching its current availability/partial state.
    fn rebucket(&mut self, piece: u32) {
        if self.info[piece as usize].bucket == REMOVED {
            return;
        }
        let b = self.want_bucket(piece);
        self.move_to_bucket(piece, b);
    }

    /// Swap a piece in transit with a bucket boundary or with its random destination.
    /// Keep the displaced piece indexed immediately. The moving piece is indexed at its
    /// final position once, even when a move crosses many bucket boundaries.
    fn swap_moving<const MIXED: bool>(&mut self, pos: u32, dest: u32, indexed: &mut Priority) {
        if pos == dest {
            return;
        }
        let neighbour = self.order[dest as usize];
        self.order.swap(pos as usize, dest as usize);
        let info = &mut self.info[neighbour as usize];
        info.pos = pos;
        if MIXED {
            let other = info.priority;
            if *indexed != other {
                self.set_indexed_priority(pos, other);
            }
            *indexed = other;
        }
    }

    fn set_indexed_priority(&mut self, pos: u32, priority: Priority) {
        let n = self.num_pieces();
        if let Some(index) = &mut self.priorities {
            index.set(n, pos, priority);
        }
    }

    fn grow(&mut self, bucket: u32) {
        while self.nb() <= bucket {
            let at = self.nb() as usize;
            let live_end = self.start[at];
            self.start.insert(at, live_end);
        }
    }

    /// Moves `piece` into `target` (a live bucket or [`REMOVED`]) one bucket at a time.
    fn move_to_bucket(&mut self, piece: u32, target: u32) {
        if self.priorities.is_some() {
            self.move_to_bucket_impl::<true>(piece, target);
        } else {
            self.move_to_bucket_impl::<false>(piece, target);
        }
    }

    fn move_to_bucket_impl<const MIXED: bool>(&mut self, piece: u32, target: u32) {
        if target != REMOVED {
            self.grow(target);
        }
        let nb = self.nb();
        let tgt = if target == REMOVED { nb } else { target };
        let mut cur = match self.info[piece as usize].bucket {
            REMOVED => nb,
            b => b,
        };
        if cur == tgt {
            self.info[piece as usize].bucket = target;
            return;
        }
        let info = &self.info[piece as usize];
        let priority = if MIXED {
            info.priority
        } else {
            Priority::Normal
        };
        let mut indexed = priority;
        let mut pos = info.pos;
        while cur < tgt {
            // Step up: swap with the last element of `cur`, shrink `cur`, grow `cur + 1`.
            let last = self.start[cur as usize + 1] - 1;
            self.swap_moving::<MIXED>(pos, last, &mut indexed);
            pos = last;
            self.start[cur as usize + 1] = last;
            cur += 1;
        }
        while cur > tgt {
            // Step down: swap with the first element of `cur`.
            let first = self.start[cur as usize];
            self.swap_moving::<MIXED>(pos, first, &mut indexed);
            pos = first;
            self.start[cur as usize] = first + 1;
            cur -= 1;
        }
        if target != REMOVED {
            // Random position within the bucket.
            let (lo, hi) = (self.start[tgt as usize], self.start[tgt as usize + 1]);
            if hi - lo > 1 {
                let random = lo + self.rng.below(hi - lo);
                self.swap_moving::<MIXED>(pos, random, &mut indexed);
                pos = random;
            }
        }
        if MIXED && indexed != priority {
            self.set_indexed_priority(pos, priority);
        }
        let info = &mut self.info[piece as usize];
        info.pos = pos;
        info.bucket = target;
    }

    fn unlist(&mut self, piece: u32) {
        if self.info[piece as usize].bucket != REMOVED {
            if let Some(index) = self.picking.as_mut().and_then(|p| p.sequential.as_mut()) {
                index.set(piece, self.info[piece as usize], false);
            }
            self.move_to_bucket(piece, REMOVED);
        }
    }

    /// Return a piece with newly freed work to the picking order.
    fn relist(&mut self, piece: u32) {
        if let Some(index) = self.picking.as_mut().and_then(|p| p.sequential.as_mut()) {
            let info = self.info[piece as usize];
            if info.bucket == REMOVED {
                index.set(piece, info, true);
            }
        }
        let bucket = self.want_bucket(piece);
        self.move_to_bucket(piece, bucket);
    }

    // ---- piece/block geometry ------------------------------------------------------------

    fn piece_len(&self, piece: u32) -> u32 {
        self.layout.piece_len(piece)
    }

    fn block(&self, b: BlockRef) -> Option<(&Partial, usize)> {
        let info = self.info.get(b.piece.get())?;
        let part = self.partial(info)?;
        let index = Self::block_index(b, info.len)?;
        Some((part, index))
    }

    fn block_index(block: BlockRef, plen: u32) -> Option<usize> {
        (block.offset.is_multiple_of(BLOCK_SIZE)
            && block.offset < plen
            && block.len == BLOCK_SIZE.min(plen - block.offset))
        .then_some((block.offset / BLOCK_SIZE) as usize)
    }

    // ---- partial lifecycle ---------------------------------------------------------------

    /// Creates block state for an `Open` piece and re-buckets it as partial.
    fn ensure_partial(&mut self, piece: u32) {
        let info = &self.info[piece as usize];
        if info.state != PState::Open {
            return;
        }
        let n = nt_core::blocks_in_piece(info.len);
        let parts = &mut self.partials[info.priority.index()];
        let slot = parts.len() as u32;
        parts.push(Partial {
            piece,
            blocks: vec![Block::NONE; n as usize],
            overflow: HashMap::new(),
            none_count: n,
            received: 0,
        });
        let i = &mut self.info[piece as usize];
        i.slot = slot;
        i.state = PState::Partial;
        self.rebucket(piece);
    }

    fn partial(&self, info: &PieceInfo) -> Option<&Partial> {
        self.partials[info.priority.index()].get(info.slot as usize)
    }

    fn remove_partial(&mut self, piece: u32) -> Option<Partial> {
        let info = &mut self.info[piece as usize];
        if info.slot == NO_SLOT {
            return None;
        }
        let slot = std::mem::replace(&mut info.slot, NO_SLOT);
        let parts = &mut self.partials[info.priority.index()];
        let removed = parts.swap_remove(slot as usize);
        if let Some(moved) = parts.get(slot as usize) {
            self.info[moved.piece as usize].slot = slot;
        }
        Some(removed)
    }

    /// Re-establishes list membership after blocks of a Partial/Saturated piece were freed.
    fn after_free(&mut self, piece: u32) {
        let slot = self.info[piece as usize].slot;
        if slot == NO_SLOT {
            return;
        }
        let (none, total) = {
            let p = &self.partials[self.info[piece as usize].priority.index()][slot as usize];
            (p.none_count, p.blocks.len() as u32)
        };
        if none == total {
            // Nothing requested or received any more: back to an untouched piece.
            self.reopen(piece);
        } else if none > 0 && self.info[piece as usize].state == PState::Saturated {
            self.info[piece as usize].state = PState::Partial;
            self.relist(piece);
        }
    }

    fn reopen(&mut self, piece: u32) {
        let was_downloading = self.info[piece as usize].slot != NO_SLOT;
        self.remove_partial(piece);
        self.info[piece as usize].state = PState::Open;
        if let Some(trial) = self.parole.get_mut(&PieceIndex(piece)) {
            let owner = trial.owner.take();
            if was_downloading {
                trial.last_abandoned = owner;
            }
        }
        self.relist(piece);
    }

    fn allows_peer(&self, piece: u32, peer: PeerKey) -> bool {
        let piece = PieceIndex(piece);
        self.parole
            .get(&piece)
            .is_none_or(|trial| trial.allows(peer, self.availability(piece)))
    }

    // ---- picking -------------------------------------------------------------------------

    /// Unrequested blocks available in `piece`.
    fn unrequested<const MIXED: bool>(&self, piece: u32) -> usize {
        let i = &self.info[piece as usize];
        match i.state {
            PState::Open => nt_core::blocks_in_piece(i.len) as usize,
            PState::Partial => {
                let priority = if MIXED { i.priority } else { Priority::Normal };
                self.partials[priority.index()][i.slot as usize].none_count as usize
            }
            _ => 0,
        }
    }

    /// Requests up to `*remaining` unrequested blocks of `piece` for `peer`.
    fn take_blocks<const MIXED: bool, const SEQUENTIAL: bool>(
        &mut self,
        piece: u32,
        peer: u32,
        remaining: &mut usize,
        out: &mut Vec<BlockRef>,
    ) {
        if let Some(trial) = self.parole.get_mut(&PieceIndex(piece)) {
            trial.owner = Some(PeerKey(peer));
            trial.last_abandoned = None;
        }
        self.ensure_partial(piece);
        let plen = self.info[piece as usize].len;
        let slot = self.info[piece as usize].slot;
        if slot == NO_SLOT {
            return;
        }
        let priority = if MIXED {
            self.info[piece as usize].priority
        } else {
            Priority::Normal
        };
        let part = &mut self.partials[priority.index()][slot as usize];
        for (idx, b) in part.blocks.iter_mut().enumerate() {
            if *remaining == 0 {
                break;
            }
            if b.state == BState::None {
                *b = Block {
                    state: BState::Requested,
                    has_primary: true,
                    peers: [peer, NO_PEER],
                };
                part.none_count -= 1;
                *remaining -= 1;
                out.push(block_ref(PieceIndex(piece), plen, idx));
            }
        }
        if part.none_count == 0 {
            self.info[piece as usize].state = PState::Saturated;
            if SEQUENTIAL
                && let Some(index) = self.picking.as_mut().and_then(|p| p.sequential.as_mut())
            {
                index.set(piece, self.info[piece as usize], false);
            }
            self.move_to_bucket_impl::<MIXED>(piece, REMOVED);
        }
    }

    /// Appends up to `max_blocks` block requests for `peer` to `out`.
    ///
    /// `peer_bitfield` is the peer's current bitfield (the caller keeps it in sync with HAVEs).
    /// Higher priorities are exhausted before lower priorities. In sequential mode, open
    /// and partial pieces share ascending piece order within each priority. Otherwise,
    /// within a priority, finish partials first when they outnumber 1.5x the peers (or during
    /// random-first), then use random order for the first 4 completed pieces and rarest-first
    /// thereafter. A block is handed out to multiple peers only in endgame and subject to the
    /// configured [`EndgameLimits`]. The first eligible caller to pick a parole piece owns
    /// its retry until the piece is hashed or the attempt is abandoned. The abandoned owner
    /// can pick it again once another peer has taken a turn or no other registered peer has it.
    /// Speed hints can change the order within a non-sequential priority tier.
    pub fn pick(
        &mut self,
        peer: PeerKey,
        peer_bitfield: &Bitfield,
        max_blocks: usize,
        out: &mut Vec<BlockRef>,
    ) {
        if max_blocks == 0 || peer.0 == NO_PEER || self.is_complete() {
            return;
        }
        if self.picking.is_some() && self.pick_configured(peer, peer_bitfield, max_blocks, out) {
            return;
        }
        if self.priorities.is_some() {
            self.pick_mixed(peer, peer_bitfield, max_blocks, out);
            return;
        }
        if self.list_end() == self.avail_start() {
            self.pick_endgame::<false>(peer, peer_bitfield, max_blocks, out);
            return;
        }
        let mut remaining = max_blocks;
        let random_first = self.we_have.count_ones() + self.hashing < RANDOM_FIRST_PIECES;

        // Phase A: finish partial pieces first (strictly, when there are many of them).
        let strict = random_first
            || self.partials[Priority::Normal.index()].len() * 2 > self.peers as usize * 3;
        if strict {
            self.finish_partials::<false>(
                Priority::Normal,
                peer,
                peer_bitfield,
                &mut remaining,
                out,
            );
        }

        // Phase B: untouched / remaining listed pieces.
        if remaining > 0 {
            self.scratch.clear();
            let mut cap = 0usize;
            let end = self.list_end() as usize;
            let begin = self.avail_start() as usize;
            if begin < end {
                if random_first {
                    let n = end - begin;
                    let off = self.rng.below(n as u32) as usize;
                    for k in 0..n {
                        let pc = self.order[begin + (off + k) % n];
                        if peer_bitfield.get(pc) && self.allows_peer(pc, peer) {
                            let available = self.unrequested::<false>(pc);
                            if available == 0 {
                                continue;
                            }
                            cap += available;
                            self.scratch.push(pc);
                            if cap >= remaining {
                                break;
                            }
                        }
                    }
                } else {
                    for idx in begin..end {
                        let pc = self.order[idx];
                        if peer_bitfield.get(pc) && self.allows_peer(pc, peer) {
                            let available = self.unrequested::<false>(pc);
                            if available == 0 {
                                continue;
                            }
                            cap += available;
                            self.scratch.push(pc);
                            if cap >= remaining {
                                break;
                            }
                        }
                    }
                }
            }
            self.apply_scratch::<false, false>(peer.0, &mut remaining, out);
        }
    }

    fn apply_scratch<const MIXED: bool, const SEQUENTIAL: bool>(
        &mut self,
        peer: u32,
        remaining: &mut usize,
        out: &mut Vec<BlockRef>,
    ) {
        let mut scratch = std::mem::take(&mut self.scratch);
        for &pc in &scratch {
            if *remaining == 0 {
                break;
            }
            self.take_blocks::<MIXED, SEQUENTIAL>(pc, peer, remaining, out);
        }
        scratch.clear();
        self.scratch = scratch;
    }

    fn pick_endgame<const MIXED: bool>(
        &mut self,
        peer: PeerKey,
        bf: &Bitfield,
        max_blocks: usize,
        out: &mut Vec<BlockRef>,
    ) {
        let cap = self.endgame.limits().max_requesters_per_block.get();
        let budget = max_blocks.min(self.endgame.available(peer));
        if cap == 1 || budget == 0 {
            return;
        }
        let mut remaining = budget;
        let tiers = if MIXED {
            Priority::WANTED.as_slice()
        } else {
            &[Priority::Normal]
        };
        'pieces: for &priority in tiers {
            for part in &mut self.partials[priority.index()] {
                let pc = part.piece;
                if self.info[pc as usize].state != PState::Saturated
                    || !bf.get(pc)
                    || self.parole.contains_key(&PieceIndex(pc))
                {
                    continue;
                }
                let plen = self.info[pc as usize].len;
                if cap == 2 {
                    for (index, block) in part.blocks.iter_mut().enumerate() {
                        if block.reserve_inline_duplicate(peer) {
                            out.push(block_ref(PieceIndex(pc), plen, index));
                            remaining -= 1;
                            if remaining == 0 {
                                break 'pieces;
                            }
                        }
                    }
                } else {
                    for index in 0..part.blocks.len() {
                        if part.add_duplicate(index, peer, cap) {
                            out.push(block_ref(PieceIndex(pc), plen, index));
                            remaining -= 1;
                            if remaining == 0 {
                                break 'pieces;
                            }
                        }
                    }
                }
            }
        }
        self.endgame.add(peer, budget - remaining);
    }

    // ---- verification (tests, simulation) ------------------------------------------------

    /// Checks all internal invariants; `Err` describes the first violation.
    ///
    /// # Errors
    /// A description of the broken invariant.
    pub fn check_invariants(&self) -> Result<(), String> {
        let n = self.info.len() as u32;
        let nb = self.nb();
        if self.order.len() != n as usize {
            return Err("order length".into());
        }
        if self.start[0] != 0 || self.start[nb as usize + 1] != n {
            return Err("start sentinels".into());
        }
        if self.start.windows(2).any(|w| w[0] > w[1]) {
            return Err("start not monotone".into());
        }
        let live_end = self.list_end();
        let mut remaining = 0;
        let mut remaining_bytes = 0;
        let mut offered_bytes = 0;
        let mut hashing = 0;
        let mut partial_pieces = 0;
        let mut duplicates = HashMap::new();
        for (p, i) in self.info.iter().enumerate() {
            if i.len != self.piece_len(p as u32) {
                return Err(format!("piece length of {p}"));
            }
            if self.order[i.pos as usize] != p as u32 {
                return Err(format!("back-index of {p}"));
            }
            let listed = matches!(i.state, PState::Open | PState::Partial);
            if listed != (i.bucket != REMOVED) {
                return Err(format!("piece {p} listed={listed} bucket={}", i.bucket));
            }
            if listed {
                if i.bucket != self.want_bucket(p as u32) {
                    return Err(format!(
                        "piece {p} in bucket {} want {}",
                        i.bucket,
                        self.want_bucket(p as u32)
                    ));
                }
                let (lo, hi) = (
                    self.start[i.bucket as usize],
                    self.start[i.bucket as usize + 1],
                );
                if !(lo..hi).contains(&i.pos) {
                    return Err(format!(
                        "piece {p} pos {} outside bucket {}",
                        i.pos, i.bucket
                    ));
                }
            } else if i.pos < live_end {
                return Err(format!("removed piece {p} inside list"));
            }
            if (i.priority == Priority::Skip) != self.skipped.get(p as u32)
                || self
                    .priorities
                    .as_ref()
                    .map_or(Priority::Normal, |index| index.get(n, i.pos))
                    != i.priority
            {
                return Err(format!("priority of {p}"));
            }
            if i.priority != Priority::Skip && i.state != PState::Have {
                remaining += 1;
                remaining_bytes += u64::from(i.len);
                if i.raw != 0 {
                    offered_bytes += u64::from(i.len);
                }
            }
            if (i.state == PState::Have) != self.we_have.get(p as u32) {
                return Err(format!("have bit of {p}"));
            }
            if i.state == PState::Hashing {
                hashing += 1;
            }
            let has_slot = matches!(i.state, PState::Partial | PState::Saturated);
            if has_slot != (i.slot != NO_SLOT) {
                return Err(format!("slot of {p}"));
            }
            if has_slot {
                partial_pieces += 1;
                let part = &self.partials[i.priority.index()][i.slot as usize];
                if part.piece != p as u32 {
                    return Err(format!("slot owner of {p}"));
                }
                if part.blocks.len() != nt_core::blocks_in_piece(i.len) as usize {
                    return Err(format!("block count of {p}"));
                }
                let none = part
                    .blocks
                    .iter()
                    .filter(|b| b.state == BState::None)
                    .count() as u32;
                let rec = part
                    .blocks
                    .iter()
                    .filter(|b| b.state == BState::Received)
                    .count() as u32;
                if none != part.none_count
                    || rec != part.received
                    || rec as usize == part.blocks.len()
                {
                    return Err(format!("counters of {p}"));
                }
                if (i.state == PState::Saturated) != (none == 0) {
                    return Err(format!("saturation of {p}"));
                }
                if none == part.blocks.len() as u32 {
                    return Err(format!("empty partial {p}"));
                }
                let owner = self
                    .parole
                    .get(&PieceIndex(p as u32))
                    .and_then(|trial| trial.owner);
                for (index, block) in part.blocks.iter().enumerate() {
                    let extra = part.overflow.get(&index);
                    let inline = block.requesters();
                    let count = inline.iter().flatten().count() + extra.map_or(0, Vec::len);
                    let ok = match block.state {
                        BState::Requested => inline[0].is_some() && count > 0,
                        BState::None => *block == Block::NONE,
                        BState::Received => block.peers[1] == NO_PEER && !block.has_primary,
                    };
                    if !ok
                        || count > self.endgame.limits().max_requesters_per_block.get()
                        || (extra.is_some() && inline[1].is_none())
                        || (inline[0].is_some() && inline[0] == inline[1])
                    {
                        return Err(format!("block peers of {p}"));
                    }
                    if let Some(owner) = owner {
                        let consistent = match block.state {
                            BState::Requested => {
                                inline == [Some(owner), None] && block.has_primary && count == 1
                            }
                            BState::Received => block.source() == Some(owner),
                            BState::None => true,
                        };
                        if !consistent {
                            return Err(format!("parole owner of {p}"));
                        }
                    }
                    if let Some(extra) = extra {
                        for (pos, peer) in extra.iter().enumerate() {
                            if inline.contains(&Some(*peer)) || extra[..pos].contains(peer) {
                                return Err(format!("duplicate requester of {p}"));
                            }
                        }
                    }
                    for peer in block
                        .duplicates()
                        .chain(extra.into_iter().flatten().copied())
                    {
                        *duplicates.entry(peer).or_insert(0) += 1;
                    }
                }
            }
        }
        if partial_pieces != self.partial_count()
            || hashing != self.hashing
            || remaining != self.remaining
            || remaining_bytes != self.remaining_bytes
            || offered_bytes != self.offered_bytes
        {
            return Err("global counters".into());
        }
        if !self.endgame.matches(&duplicates) {
            return Err("endgame duplicate counters".into());
        }
        if let Some(speculation) = self.endgame.speculation()
            && !speculation.matches(self)
        {
            return Err("speculative reservation accounting".into());
        }
        if let Some(index) = self.picking.as_ref().and_then(|p| p.sequential.as_ref())
            && *index != Sequential::from_info(&self.info)
        {
            return Err("sequential index".into());
        }
        for (&piece, trial) in &self.parole {
            let info = &self.info[piece.get()];
            let has_owner = matches!(
                info.state,
                PState::Partial | PState::Saturated | PState::Hashing
            );
            if trial.owner.is_some() != has_owner
                || (trial.owner.is_some() && trial.last_abandoned.is_some())
                || info.state == PState::Have
                || trial.suspects.len() < 2
                || trial.suspects.len() > nt_core::blocks_in_piece(self.piece_len(piece.0)) as usize
            {
                return Err(format!("parole state of {}", piece.0));
            }
        }
        if self
            .hash_sources
            .keys()
            .any(|piece| self.info[piece.get()].state != PState::Hashing)
        {
            return Err("hash source without pending hash".into());
        }
        Ok(())
    }
}
