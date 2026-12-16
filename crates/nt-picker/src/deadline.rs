//! Sans-IO piece scheduling for streaming, based on [libtorrent's streaming model].
//!
//! The torrent actor owns this scheduler. Supply current peer estimates and ask for streaming
//! work before using the regular picker. The scheduler reads the regular picker's priorities
//! for each pull, so Skip suppresses new streaming reservations immediately. Pass the regular
//! picker a scratch candidate bitfield
//! filtered by [`DeadlineScheduler::exclude_deadline_pieces`]. Keep its availability accounting
//! based on the real peer bitfields. Its block-reception and hash APIs still receive all accepted
//! data, including streaming pieces.
//!
//! When putting a deadline on a partially downloaded piece (including one restored from a
//! checkpoint), install its [`crate::Picker::partial_blocks`] bitmap with
//! [`DeadlineScheduler::restore_partial`] after setting the deadline and before picking work.
//! For a piece already awaiting hashing, replay all its blocks with
//! [`DeadlineScheduler::on_block_received`] so the scheduler also waits for the hash.
//! Transfer its outstanding requests from the regular picker with
//! [`DeadlineScheduler::adopt_request`]. The regular picker exposes
//! [`crate::Picker::block_requesters_all`] and [`crate::Picker::abort_request`] for the transfer.
//! The deadline scheduler accepts up to two reservations per block. Cancel any additional
//! requests during a transfer. Keep parole pieces in the regular picker while
//! [`crate::Picker::parole_suspects`] returns a contributor list.
//! Seed already verified pieces with [`DeadlineScheduler::on_piece_hashed`]. Forward timeout,
//! disconnect and hash notifications to both pickers and send the cancellations returned by
//! the scheduler. Use monotonic caller-supplied times. Poll for misses on the actor's timer
//! and before applying hash results or changing existing deadlines.
//! Use [`DeadlineScheduler::pick_time_critical_with_actions`] for preemption. Poll eligible full
//! peers as well as peers with free slots, and dispatch CANCEL before the replacement request.
//!
//! [libtorrent's streaming model]: https://www.libtorrent.org/streaming.html

mod agenda;
mod byte_range;
mod peers;
mod preempt;
#[cfg(test)]
mod tests;

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::ops::Range;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nt_core::{BLOCK_SIZE, Bitfield, BlockRef, PieceIndex, blocks_in_piece};

use self::agenda::{Agenda, Deadline};
pub use self::byte_range::{ByteRangeDeadlines, DeadlineRangeError};
pub use self::peers::PeerEstimate;
use self::peers::{Peer, PeerPreference, Request};
use crate::Picker;
use crate::layout::PieceLayout;
use crate::resume::{RestoreError, count_new_blocks, validate_bitmap};
use crate::{BState, BlockOutcome, PeerKey};

fn playback_delay(bytes: u128, bytes_per_sec: u64) -> Duration {
    let nanos = bytes * 1_000_000_000 / u128::from(bytes_per_sec);
    Duration::new(
        (nanos / 1_000_000_000) as u64,
        (nanos % 1_000_000_000) as u32,
    )
}

/// A piece was still unverified after this deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MissedDeadline {
    pub piece: PieceIndex,
    pub deadline: Instant,
}

/// The result of receiving a block, and the peers whose requests the caller should cancel.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlockArrival {
    pub outcome: BlockOutcome,
    pub cancel: [Option<PeerKey>; 2],
    /// Dispatch time for a matching streaming request. Adopted requests have no sample.
    pub request_sent: Option<Instant>,
    /// Time the bytes queued on the wire at dispatch (this block included) take to arrive at
    /// the peer's current rate. Subtract it from `received - request_sent` to get the latency
    /// without the serialization delay the scheduler adds separately. Zero without a sample.
    pub request_queue_delay: Duration,
}

/// Wire actions for a streaming pull. Send the cancellation before issuing the requests.
/// A canceled block remains eligible for picking under its existing deadline.
#[must_use]
#[derive(Debug, Default, PartialEq, Eq)]
pub struct PickActions {
    pub requests: Vec<BlockRef>,
    pub cancel: Option<(PeerKey, BlockRef)>,
}

#[derive(Clone, Copy, Debug)]
enum Block {
    Missing([Option<Request>; 2]),
    Received,
}

impl Block {
    const EMPTY: Self = Self::Missing([None; 2]);

    fn requests(self) -> [Option<Request>; 2] {
        match self {
            Self::Missing(slots) => slots,
            Self::Received => [None; 2],
        }
    }

    fn remove(&mut self, peer: PeerKey) -> bool {
        let Self::Missing(slots) = self else {
            return false;
        };
        if slots[0].is_some_and(|r| r.peer == peer) {
            slots[0] = slots[1].take();
            true
        } else if slots[1].is_some_and(|r| r.peer == peer) {
            slots[1] = None;
            true
        } else {
            false
        }
    }
}

#[derive(Debug)]
struct Piece {
    len: u32,
    blocks: Vec<Block>,
    remaining: usize,
}

impl Piece {
    fn new(len: u32) -> Self {
        let remaining = blocks_in_piece(len) as usize;
        Self {
            len,
            remaining,
            blocks: vec![Block::EMPTY; remaining],
        }
    }

    fn block_mut(&mut self, block: BlockRef) -> Option<&mut Block> {
        if block.offset < self.len
            && block.offset.is_multiple_of(BLOCK_SIZE)
            && block.len == BLOCK_SIZE.min(self.len - block.offset)
        {
            self.blocks.get_mut(block.block_index() as usize)
        } else {
            None
        }
    }
}

fn block_ref(piece: PieceIndex, len: u32, index: usize) -> BlockRef {
    let offset = index as u32 * BLOCK_SIZE;
    BlockRef {
        piece,
        offset,
        len: BLOCK_SIZE.min(len - offset),
    }
}

/// Per-torrent scheduler. Storage is proportional to deadline pieces and their blocks, plus
/// registered peer bitfields, one verified bit per torrent piece and the shared short-piece list.
#[derive(Debug)]
pub struct DeadlineScheduler {
    layout: PieceLayout,
    verified: Bitfield,
    agenda: Agenda,
    pieces: HashMap<PieceIndex, Piece>,
    peers: HashMap<PeerKey, Peer>,
    frontier: BinaryHeap<Reverse<(Deadline, usize)>>,
    overdue: Vec<Deadline>,
    blocking_piece: Option<PieceIndex>,
}

impl DeadlineScheduler {
    /// Use the same torrent geometry as the regular picker.
    #[must_use]
    pub fn new(num_pieces: u32, piece_length: u32, total_length: u64) -> Self {
        Self {
            layout: PieceLayout::new(num_pieces, piece_length, total_length),
            verified: Bitfield::new(num_pieces),
            agenda: Agenda::default(),
            pieces: HashMap::new(),
            peers: HashMap::new(),
            frontier: BinaryHeap::new(),
            overdue: Vec::new(),
            blocking_piece: None,
        }
    }

    /// Use the same piece lengths as the regular picker before scheduling or verifying pieces.
    /// See [`crate::Picker::with_short_pieces`] for the list and constructor requirements.
    /// An invalid list or a scheduler with active deadlines or verified pieces is unchanged.
    #[must_use]
    pub fn with_short_pieces(mut self, short: Arc<[(u32, u32)]>) -> Self {
        if self.pieces.is_empty() && self.verified.count_ones() == 0 {
            self.layout.set_short_pieces(short);
        }
        self
    }

    /// Set or replace a deadline. Unknown, empty and already verified pieces are ignored.
    /// Replacing the timestamp keeps block state and starts a new deadline.
    pub fn set_deadline(&mut self, piece: PieceIndex, deadline: Instant) {
        if piece.0 >= self.verified.len() {
            return;
        }
        self.schedule_piece(piece, self.layout.piece_len(piece.0), deadline);
    }

    /// Consider this piece first on pulls that start with free slots, even if it is overdue.
    /// Set its deadline and transfer its block state first, as for any streaming piece.
    /// Passing `None` or an unscheduled piece clears the override, as does removing the
    /// deadline or verifying the piece. Its timestamp still governs miss reporting,
    /// duplicate requests, and full-pipeline preemption.
    pub fn set_blocking_piece(&mut self, piece: Option<PieceIndex>) {
        self.blocking_piece = piece.filter(|piece| self.pieces.contains_key(piece));
    }

    /// Import the regular picker's received-block bitmap for an active deadline.
    /// Call after setting the deadline and before picking streaming requests or transferring
    /// reservations. Apply it again if the deadline is removed and later recreated.
    ///
    /// # Errors
    /// Rejects unknown, verified, hashing, or unscheduled pieces, mismatched geometry,
    /// overlap with live requests, and any bitmap that would leave the piece fully received.
    pub fn restore_partial(
        &mut self,
        piece: PieceIndex,
        blocks: &Bitfield,
    ) -> Result<(), RestoreError> {
        if piece.0 >= self.verified.len() {
            return Err(RestoreError::UnknownPiece);
        }
        if self.verified.get(piece.0) {
            return Err(RestoreError::AlreadyHave);
        }
        let piece = self
            .pieces
            .get_mut(&piece)
            .ok_or(RestoreError::NoDeadline)?;
        if piece.remaining == 0 {
            return Err(RestoreError::Hashing);
        }
        let count = piece.blocks.len() as u32;
        validate_bitmap(blocks, count)?;
        if blocks.none() {
            return Ok(());
        }
        let received = count - piece.remaining as u32;
        let added = count_new_blocks(blocks, received, |index| match piece.blocks[index] {
            Block::Missing([None, None]) => BState::None,
            Block::Missing(_) => BState::Requested,
            Block::Received => BState::Received,
        })?;
        for index in blocks.iter_ones() {
            piece.blocks[index as usize] = Block::Received;
        }
        piece.remaining -= added as usize;
        Ok(())
    }

    fn schedule_piece(&mut self, piece: PieceIndex, len: u32, deadline: Instant) {
        if len == 0 || self.verified.get(piece.0) {
            return;
        }
        self.pieces.entry(piece).or_insert_with(|| Piece::new(len));
        self.agenda.set(piece, deadline);
        // Picking only reuses scratch. Clear here so reserve is relative to an empty buffer.
        if self.frontier.capacity() < self.agenda.len() {
            self.frontier.clear();
            self.frontier.reserve(self.agenda.len());
        }
        if self.overdue.capacity() < self.agenda.len() {
            self.overdue.clear();
            self.overdue.reserve(self.agenda.len());
        }
    }

    /// Schedule a half-open range of piece indices at a constant playback bitrate.
    /// `start` is when playback needs the first byte of the first piece. A zero bitrate is
    /// ignored. Count payload bytes, excluding gaps between file-aligned pieces. If a
    /// timestamp is outside the clock's range, stop before that piece.
    /// For a range expressed in torrent byte offsets, use [`Self::byte_range_deadlines`].
    pub fn set_piece_deadlines(&mut self, range: Range<u32>, start: Instant, bytes_per_sec: u64) {
        if bytes_per_sec == 0 {
            return;
        }
        let mut bytes = 0u128;
        for index in range.start..range.end.min(self.verified.len()) {
            let Some(deadline) = start.checked_add(playback_delay(bytes, bytes_per_sec)) else {
                break;
            };
            let len = self.layout.piece_len(index);
            self.schedule_piece(PieceIndex(index), len, deadline);
            bytes += u128::from(len);
        }
    }

    /// Return the piece to the regular picker and release its streaming requests. Send the
    /// returned cancellations before issuing more requests for the piece. For a completed
    /// piece there is no outstanding work to cancel.
    #[must_use = "send the returned wire cancellations"]
    pub fn clear_deadline(
        &mut self,
        piece: PieceIndex,
    ) -> impl Iterator<Item = (PeerKey, BlockRef)> + use<> {
        if self.blocking_piece == Some(piece) {
            self.blocking_piece = None;
        }
        self.agenda.remove(piece);
        let state = self.pieces.remove(&piece);
        if let Some(state) = &state {
            for (index, block) in state.blocks.iter().enumerate() {
                for request in block.requests().into_iter().flatten() {
                    if let Some(peer) = self.peers.get_mut(&request.peer) {
                        peer.release(block_ref(piece, state.len, index));
                    }
                }
            }
        }
        state.into_iter().flat_map(move |state| {
            let len = state.len;
            state
                .blocks
                .into_iter()
                .enumerate()
                .flat_map(move |(index, block)| {
                    block
                        .requests()
                        .into_iter()
                        .flatten()
                        .map(move |r| (r.peer, block_ref(piece, len, index)))
                })
        })
    }

    /// Remove streaming pieces from a scratch copy of a peer's availability before
    /// calling [`crate::Picker::pick`]. Restore the scratch bitfield before reusing it.
    pub fn exclude_deadline_pieces(&self, candidates: &mut Bitfield) {
        for piece in self.pieces.keys() {
            candidates.clear(piece.0);
        }
    }

    /// Pieces with outstanding streaming requests (a piece can occur more than once).
    pub(crate) fn requested_pieces(&self) -> impl Iterator<Item = PieceIndex> + '_ {
        self.peers
            .values()
            .flat_map(|peer| peer.queue.iter().map(|block| block.piece))
    }

    /// Register a peer. Returns false for a duplicate ID, the reserved ID, or the wrong
    /// bitfield length.
    pub fn add_peer(&mut self, peer: PeerKey, pieces: Bitfield, estimate: PeerEstimate) -> bool {
        if peer.0 == u32::MAX || pieces.len() != self.verified.len() {
            return false;
        }
        let std::collections::hash_map::Entry::Vacant(entry) = self.peers.entry(peer) else {
            return false;
        };
        entry.insert(Peer::new(pieces, estimate));
        true
    }

    /// Update the rate, RTT and available capacity of a registered peer.
    /// A reduced limit leaves existing requests in flight and blocks new reservations
    /// until the queue falls below the limit.
    pub fn update_peer(&mut self, peer: PeerKey, estimate: PeerEstimate) {
        if let Some(state) = self.peers.get_mut(&peer) {
            state.update(estimate);
        }
    }

    /// Replace a registered peer's RTT estimate. Unknown peers are ignored.
    pub fn set_peer_rtt(&mut self, peer: PeerKey, rtt: Duration) {
        if let Some(state) = self.peers.get_mut(&peer) {
            state.set_rtt(rtt);
        }
    }

    /// View a peer's outstanding streaming requests and their current deadlines.
    /// The iterator borrows the queue without allocating. Its order is unspecified.
    /// Unknown peers have an empty queue.
    pub fn peer_queue(&self, peer: PeerKey) -> impl Iterator<Item = (BlockRef, Instant)> + '_ {
        self.peers
            .get(&peer)
            .into_iter()
            .flat_map(|state| &state.queue)
            .map(|&block| (block, self.agenda.time(block.piece)))
    }

    /// Number of outstanding streaming requests for this peer. Unknown peers return zero.
    #[must_use]
    pub fn peer_queue_len(&self, peer: PeerKey) -> usize {
        self.peers.get(&peer).map_or(0, |state| state.queue.len())
    }

    /// Replace a registered peer's availability and release requests for pieces it lost.
    /// Unknown peers and bitfields with the wrong length are ignored.
    #[must_use = "send the returned wire cancellations"]
    pub fn set_peer_bitfield(
        &mut self,
        peer: PeerKey,
        pieces: &Bitfield,
    ) -> Vec<(PeerKey, BlockRef)> {
        let mut cancel = Vec::new();
        if let Some(state) = self.peers.get_mut(&peer)
            && pieces.len() == state.pieces.len()
            && *pieces != state.pieces
        {
            state.replace_pieces(pieces, |block| {
                Self::remove_request(&mut self.pieces, peer, block);
                cancel.push((peer, block));
            });
        }
        cancel
    }

    /// Update a registered peer's availability following a HAVE.
    pub fn peer_has(&mut self, peer: PeerKey, piece: PieceIndex) {
        if let Some(state) = self.peers.get_mut(&peer) {
            state.pieces.set(piece.0);
        }
    }

    /// Transfer a wire request already in flight for a newly scheduled piece. On success,
    /// relinquish the old picker's reservation and exclude this request from the estimate's
    /// non-streaming load. Include the slot in the peer's streaming limit before adopting.
    /// Pass the original dispatch time if available.
    pub fn adopt_request(&mut self, peer: PeerKey, block: BlockRef, sent: Instant) -> bool {
        self.reserve_request(peer, block, sent, false)
    }

    fn reserve_request(
        &mut self,
        peer: PeerKey,
        block: BlockRef,
        sent: Instant,
        sample_rtt: bool,
    ) -> bool {
        let Some(state) = self.peers.get_mut(&peer) else {
            return false;
        };
        if !state.pieces.get(block.piece.0) || !state.has_capacity() {
            return false;
        }
        let Some(Block::Missing(slots)) = self
            .pieces
            .get_mut(&block.piece)
            .and_then(|p| p.block_mut(block))
        else {
            return false;
        };
        if slots.iter().flatten().any(|r| r.peer == peer) {
            return false;
        }
        let Some(slot) = slots.iter_mut().find(|slot| slot.is_none()) else {
            return false;
        };
        let mut request = state.request(peer, block, sent);
        request.sample_rtt = sample_rtt;
        *slot = Some(request);
        true
    }

    /// Emit one miss in deadline order. Each timestamp is reported at most once while
    /// the piece remains scheduled. The deadline itself is inclusive.
    pub fn poll_missed_deadline(&mut self, now: Instant) -> Option<MissedDeadline> {
        let missed = self.agenda.report_miss(now)?;
        Some(MissedDeadline {
            piece: missed.piece,
            deadline: missed.at,
        })
    }

    /// Reserve up to `max` blocks for this peer. In each piece, a block goes to the
    /// eligible peer with the earliest predicted arrival (ties go to the lower peer key).
    /// Arrival delay is RTT plus (outstanding streaming bytes, other outstanding bytes
    /// and the new block's length) divided by the estimated payload rate.
    /// Promptly poll peers with available slots so each winner can claim its work.
    /// The optional blocking piece is considered first, followed by current deadlines in
    /// order, then overdue ones. A duplicate is issued only while an alternative peer can
    /// still meet the original deadline, with at most one extra request in flight per block
    /// and four per peer per rolling second.
    ///
    /// Pass the regular picker for this torrent. Skip suppresses new reservations while
    /// existing requests and their arrivals remain valid. Other priorities preserve deadline
    /// order, including when an earlier deadline belongs to a lower-priority piece.
    #[must_use]
    pub fn pick_time_critical(
        &mut self,
        picker: &Picker,
        peer: PeerKey,
        now: Instant,
        max: usize,
    ) -> Vec<BlockRef> {
        if max == 0
            || picker.wanted_count() == 0
            || !self.peers.get(&peer).is_some_and(Peer::has_slot)
        {
            return Vec::new();
        }
        self.pick_free::<false>(picker, peer, now, max)
    }

    /// Reserve streaming work with the option to replace one request in a full pipeline.
    /// Use this method for all peers when enabling preemption so free peers defer work
    /// they would miss when a full peer can meet its deadline.
    ///
    /// Preemption applies only if no free eligible peer can meet the deadline and the chosen
    /// full peer can meet it after dropping its latest-deadline request. That request must
    /// have a strictly later deadline. Equal victim deadlines use the highest block reference.
    /// The same arrival model as [`Self::pick_time_critical`] applies, with the canceled bytes
    /// subtracted and all other work counted ahead of the new block. Ties go to the lower peer key.
    /// A peer can replace one request per rolling second. Canceling first keeps the pipeline
    /// within its supplied limit. A pull that starts with free slots can only fill those slots.
    pub fn pick_time_critical_with_actions(
        &mut self,
        picker: &Picker,
        peer: PeerKey,
        now: Instant,
        max: usize,
    ) -> PickActions {
        if max == 0 || picker.wanted_count() == 0 {
            return PickActions::default();
        }
        let Some(state) = self.peers.get(&peer) else {
            return PickActions::default();
        };
        if state.has_slot() {
            PickActions {
                requests: self.pick_free::<true>(picker, peer, now, max),
                cancel: None,
            }
        } else if state.can_preempt(now) {
            self.pick_preempting(picker, peer, now)
        } else {
            PickActions::default()
        }
    }

    fn pick_free<const PREEMPT: bool>(
        &mut self,
        picker: &Picker,
        peer: PeerKey,
        now: Instant,
        max: usize,
    ) -> Vec<BlockRef> {
        if picker.skipped.none() {
            self.pick_with_priorities::<false, PREEMPT>(picker, peer, now, max)
        } else {
            self.pick_with_priorities::<true, PREEMPT>(picker, peer, now, max)
        }
    }

    fn pick_with_priorities<const HAS_SKIPS: bool, const PREEMPT: bool>(
        &mut self,
        picker: &Picker,
        peer: PeerKey,
        now: Instant,
        max: usize,
    ) -> Vec<BlockRef> {
        let mut pick = Pick::<PREEMPT> {
            peer,
            now,
            max,
            out: Vec::new(),
            preference: PeerPreference::new(peer),
            agenda: &self.agenda,
        };
        let blocking = self.blocking_piece;
        let skipped = &picker.skipped;
        if let Some(piece_index) = blocking
            && !(HAS_SKIPS && skipped.get(piece_index.0))
            && !picker.have(piece_index)
            && picker.parole_suspects(piece_index).is_none()
        {
            let piece = self
                .pieces
                .get_mut(&piece_index)
                .expect("blocking piece has block state");
            let deadline = self.agenda.time(piece_index);
            if pick.piece(&mut self.peers, piece, piece_index, deadline) {
                return pick.out;
            }
        }
        self.overdue.clear();
        let mut ordered = self.agenda.ordered(&mut self.frontier);
        let mut reported = None;
        for key in ordered.by_ref() {
            if key.reported {
                reported = Some(key);
                break;
            }
            if blocking == Some(key.piece) || (HAS_SKIPS && skipped.get(key.piece.0)) {
                continue;
            }
            if key.at < now {
                self.overdue.push(key);
                continue;
            }
            let piece = self
                .pieces
                .get_mut(&key.piece)
                .expect("agenda entry has block state");
            if pick.piece(&mut self.peers, piece, key.piece, key.at) {
                return pick.out;
            }
        }
        let mut overdue = self.overdue.iter().copied().peekable();
        let mut reported = reported.into_iter().chain(ordered).peekable();
        let late = std::iter::from_fn(|| match (overdue.peek(), reported.peek()) {
            (Some(a), Some(b)) if (a.at, a.piece) <= (b.at, b.piece) => overdue.next(),
            (_, Some(_)) => reported.next(),
            (_, None) => overdue.next(),
        });
        for key in late {
            if blocking == Some(key.piece) || (HAS_SKIPS && skipped.get(key.piece.0)) {
                continue;
            }
            let piece = self
                .pieces
                .get_mut(&key.piece)
                .expect("agenda entry has block state");
            if pick.piece(&mut self.peers, piece, key.piece, key.at) {
                break;
            }
        }
        pick.out
    }

    /// Register a geometrically valid block after storage has accepted it. Unrequested
    /// arrivals (including replies that crossed a cancellation) can fill a missing block.
    /// Send the returned cancellations to peers with redundant requests.
    pub fn on_block_received(&mut self, peer: PeerKey, block: BlockRef) -> BlockArrival {
        let ignored = BlockArrival {
            outcome: BlockOutcome::Ignored,
            cancel: [None; 2],
            request_sent: None,
            request_queue_delay: Duration::ZERO,
        };
        let Some(piece) = self.pieces.get_mut(&block.piece) else {
            return ignored;
        };
        let Some(state) = piece.block_mut(block) else {
            return ignored;
        };
        let Block::Missing(requests) = *state else {
            return ignored;
        };
        *state = Block::Received;
        piece.remaining -= 1;
        let sample = requests
            .iter()
            .flatten()
            .find(|r| r.peer == peer && r.sample_rtt)
            .copied();
        let request_sent = sample.map(|r| r.sent);
        let request_queue_delay = sample
            .and_then(|r| Some(r.queue_delay(self.peers.get(&peer)?)))
            .unwrap_or(Duration::ZERO);
        let cancel = requests.map(|request| {
            let request = request?;
            if let Some(state) = self.peers.get_mut(&request.peer) {
                state.release(block);
            }
            (request.peer != peer).then_some(request.peer)
        });
        let outcome = if piece.remaining == 0 {
            BlockOutcome::PieceComplete(block.piece)
        } else {
            BlockOutcome::Accepted
        };
        BlockArrival {
            outcome,
            cancel,
            request_sent,
            request_queue_delay,
        }
    }

    /// Free the reservation for one rejected, cancelled or expired wire request.
    pub fn on_request_timeout(&mut self, peer: PeerKey, block: BlockRef) {
        if Self::remove_request(&mut self.pieces, peer, block)
            && let Some(state) = self.peers.get_mut(&peer)
        {
            state.release(block);
        }
    }

    fn remove_request(
        pieces: &mut HashMap<PieceIndex, Piece>,
        peer: PeerKey,
        block: BlockRef,
    ) -> bool {
        pieces
            .get_mut(&block.piece)
            .and_then(|piece| piece.block_mut(block))
            .is_some_and(|state| state.remove(peer))
    }

    /// Unregister a peer and release all its reservations.
    pub fn on_peer_gone(&mut self, peer: PeerKey) {
        if let Some(state) = self.peers.remove(&peer) {
            for block in state.queue {
                Self::remove_request(&mut self.pieces, peer, block);
            }
        }
    }

    /// On a successful hash, retire the deadline and mark the piece verified. On failure,
    /// make the completed piece's blocks pickable again under the same deadline. Ignore
    /// results for a scheduled piece that is still awaiting blocks.
    pub fn on_piece_hashed(&mut self, piece: PieceIndex, ok: bool) {
        if self
            .pieces
            .get(&piece)
            .is_some_and(|state| state.remaining != 0)
        {
            return;
        }
        if ok {
            if self.blocking_piece == Some(piece) {
                self.blocking_piece = None;
            }
            self.verified.set(piece.0);
            self.agenda.remove(piece);
            self.pieces.remove(&piece);
        } else if let Some(state) = self.pieces.get_mut(&piece) {
            state.blocks.fill(Block::EMPTY);
            state.remaining = state.blocks.len();
        }
    }
}

struct Pick<'a, const PREEMPT: bool> {
    peer: PeerKey,
    now: Instant,
    max: usize,
    out: Vec<BlockRef>,
    preference: PeerPreference,
    agenda: &'a Agenda,
}

impl<const PREEMPT: bool> Pick<'_, PREEMPT> {
    /// Returns true when this pull has no remaining slots.
    fn piece(
        &mut self,
        peers: &mut HashMap<PeerKey, Peer>,
        piece: &mut Piece,
        piece_index: PieceIndex,
        deadline: Instant,
    ) -> bool {
        if piece.remaining == 0 {
            return false;
        }
        let requester = &peers[&self.peer];
        if !requester.pieces.get(piece_index.0) {
            return false;
        }
        let now = self.now;
        let time_left = || deadline.saturating_duration_since(now).as_secs_f64();
        let mut queue = requester.queue_delay();
        let mut wins = None;
        let mut first_duplicate = None;
        for (index, state) in piece.blocks.iter_mut().enumerate() {
            if let Block::Missing([slot @ None, None]) = state {
                let block = block_ref(piece_index, piece.len, index);
                if wins.is_none_or(|(len, _)| len != block.len) {
                    let delay = queue.new_request_delay(block.len);
                    let wins_slot = self.preference.wins(peers, block, delay, now);
                    let give_way = PREEMPT && wins_slot && {
                        let time_left = time_left();
                        time_left > 0.0
                            && delay > time_left
                            && preempt::can_rescue(
                                peers,
                                self.agenda,
                                block,
                                deadline,
                                now,
                                time_left,
                            )
                    };
                    wins = Some((block.len, wins_slot && !give_way));
                }
                if wins == Some((block.len, true)) {
                    if self.reserve(peers, block, slot) {
                        return true;
                    }
                    queue.add(block.len);
                    wins = None;
                }
            } else if first_duplicate.is_none()
                && matches!(state, Block::Missing([Some(first), None]) if first.peer != self.peer)
            {
                first_duplicate = Some(index);
            }
        }

        let Some(first_duplicate) = first_duplicate else {
            return false;
        };
        let time_left = time_left();
        if time_left == 0.0 || !peers[&self.peer].can_duplicate(now) {
            return false;
        }
        for (index, state) in piece.blocks.iter_mut().enumerate().skip(first_duplicate) {
            if let Block::Missing([Some(first), slot @ None]) = state {
                let block = block_ref(piece_index, piece.len, index);
                if first.peer == self.peer {
                    continue;
                }
                let delay = queue.new_request_delay(block.len);
                if delay <= time_left
                    && peers
                        .get(&first.peer)
                        .is_some_and(|p| first.remaining_delay(p, block.len, self.now) > time_left)
                    && self
                        .preference
                        .wins_duplicate(peers, block, delay, first.peer, now)
                {
                    let full = self.reserve(peers, block, slot);
                    let requester = peers
                        .get_mut(&self.peer)
                        .expect("registered requesting peer");
                    requester.record_duplicate(now);
                    if full || !requester.can_duplicate(now) {
                        // The budget only limits duplicates; later unrequested pieces can
                        // still use the remaining pipeline slots.
                        return full;
                    }
                    queue.add(block.len);
                }
            }
        }
        false
    }

    fn reserve(
        &mut self,
        peers: &mut HashMap<PeerKey, Peer>,
        block: BlockRef,
        slot: &mut Option<Request>,
    ) -> bool {
        let peer = peers
            .get_mut(&self.peer)
            .expect("registered requesting peer");
        *slot = Some(peer.request(self.peer, block, self.now));
        if self.out.is_empty() {
            // Reserve initial batch space only once a peer has won a block.
            self.out.reserve(self.max.min(16));
        }
        self.out.push(block);
        self.out.len() == self.max || !peer.has_slot()
    }
}
