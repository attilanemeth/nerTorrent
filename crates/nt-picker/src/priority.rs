use std::ops::Range;

use nt_core::{Bitfield, BlockRef, PieceIndex};

use crate::{PState, PeerKey, Picker, PieceInfo, RANDOM_FIRST_PIECES};

/// Selects whether a piece is wanted and how it ranks for regular requests.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum Priority {
    /// Excluded from new requests and completion accounting.
    Skip,
    /// Requested after Normal pieces.
    Low,
    /// The default priority.
    #[default]
    Normal,
    /// Requested before Normal pieces. Streaming deadlines retain their own order.
    High,
}

impl Priority {
    pub(super) const WANTED: [Self; 3] = [Self::High, Self::Normal, Self::Low];

    pub(super) const fn index(self) -> usize {
        self as usize
    }
}

/// An index over the existing availability order. Homogeneous ranges share one node.
/// Subtree counts let random-first sample uniformly within a priority.
#[derive(Clone, Debug)]
pub(super) enum PriorityIndex {
    Uniform(Priority),
    Split(Box<Branches>),
}

#[derive(Clone, Debug)]
pub(super) struct Branches {
    left: PriorityIndex,
    right: PriorityIndex,
    counts: [u32; 4],
}

impl PriorityIndex {
    fn counts(&self, len: u32) -> [u32; 4] {
        match self {
            Self::Uniform(priority) => {
                let mut counts = [0; 4];
                counts[priority.index()] = len;
                counts
            }
            Self::Split(branches) => branches.counts,
        }
    }

    fn count(&self, len: u32, priority: Priority) -> u32 {
        match self {
            Self::Uniform(current) => {
                if *current == priority {
                    len
                } else {
                    0
                }
            }
            Self::Split(branches) => branches.counts[priority.index()],
        }
    }

    /// Set a position and repair counts along its path. Coalesce uniform children.
    pub fn set(&mut self, len: u32, pos: u32, priority: Priority) {
        let middle = len / 2;
        if let Self::Uniform(old) = *self {
            if old == priority {
                return;
            }
            if len == 1 {
                *self = Self::Uniform(priority);
                return;
            }
            *self = Self::Split(Box::new(Branches {
                left: Self::Uniform(old),
                right: Self::Uniform(old),
                counts: [0; 4],
            }));
        }
        let Self::Split(branches) = self else {
            unreachable!("internal priority node");
        };
        if pos < middle {
            branches.left.set(middle, pos, priority);
        } else {
            branches.right.set(len - middle, pos - middle, priority);
        }
        if let Some(uniform) = branches.recount(len) {
            *self = Self::Uniform(uniform);
        }
    }

    fn build(order: &[u32], info: &[PieceInfo]) -> Self {
        match order {
            [] => Self::Uniform(Priority::Normal),
            [piece] => Self::Uniform(info[*piece as usize].priority),
            _ => {
                let (left, right) = order.split_at(order.len() / 2);
                let mut branches = Branches {
                    left: Self::build(left, info),
                    right: Self::build(right, info),
                    counts: [0; 4],
                };
                match branches.recount(order.len() as u32) {
                    Some(priority) => Self::Uniform(priority),
                    None => Self::Split(Box::new(branches)),
                }
            }
        }
    }

    pub fn get(&self, len: u32, pos: u32) -> Priority {
        let middle = len / 2;
        match self {
            Self::Uniform(priority) => *priority,
            Self::Split(branches) if pos < middle => branches.left.get(middle, pos),
            Self::Split(branches) => branches.right.get(len - middle, pos - middle),
        }
    }

    /// Number of positions with this priority before `end`.
    fn rank(&self, len: u32, end: u32, priority: Priority) -> u32 {
        let middle = len / 2;
        match self {
            Self::Uniform(_) => self.count(end, priority),
            Self::Split(_) if end == len => self.count(len, priority),
            Self::Split(branches) if end <= middle => branches.left.rank(middle, end, priority),
            Self::Split(branches) => {
                branches.left.count(middle, priority)
                    + branches.right.rank(len - middle, end - middle, priority)
            }
        }
    }

    fn select(&self, len: u32, rank: u32, priority: Priority) -> u32 {
        let middle = len / 2;
        match self {
            Self::Uniform(_) => rank,
            Self::Split(branches) => {
                let left = branches.left.count(middle, priority);
                if rank < left {
                    branches.left.select(middle, rank, priority)
                } else {
                    middle + branches.right.select(len - middle, rank - left, priority)
                }
            }
        }
    }

    pub(super) fn rotated_start(
        &self,
        len: u32,
        range: Range<u32>,
        priority: Priority,
        rng: &mut crate::Rng,
    ) -> Option<u32> {
        let first = self.rank(len, range.start, priority);
        let count = self.rank(len, range.end, priority) - first;
        (count != 0).then(|| self.select(len, first + rng.below(count), priority))
    }

    pub(super) fn positions(
        &self,
        len: u32,
        range: Range<u32>,
        priority: Priority,
    ) -> Positions<'_> {
        let mut positions = Positions {
            stack: [None; u32::BITS as usize + 1],
            depth: 0,
            run: 0..0,
            range,
            priority,
        };
        if !positions.range.is_empty() {
            positions.push(self, 0, len);
        }
        positions
    }
}

impl Branches {
    fn recount(&mut self, len: u32) -> Option<Priority> {
        if let (PriorityIndex::Uniform(left), PriorityIndex::Uniform(right)) =
            (&self.left, &self.right)
            && left == right
        {
            return Some(*left);
        }
        let middle = len / 2;
        let left = self.left.counts(middle);
        let right = self.right.counts(len - middle);
        self.counts = std::array::from_fn(|i| left[i] + right[i]);
        None
    }
}

/// Walk only subtrees containing the target priority and return uniform ranges directly.
/// Depth is bounded by the number of bits in a piece index.
pub(super) struct Positions<'a> {
    stack: [Option<(&'a PriorityIndex, u32, u32)>; u32::BITS as usize + 1],
    depth: usize,
    run: Range<u32>,
    range: Range<u32>,
    priority: Priority,
}

impl<'a> Positions<'a> {
    fn push(&mut self, node: &'a PriorityIndex, start: u32, len: u32) {
        if start < self.range.end
            && start + len > self.range.start
            && node.count(len, self.priority) != 0
        {
            self.stack[self.depth] = Some((node, start, len));
            self.depth += 1;
        }
    }
}

impl Iterator for Positions<'_> {
    type Item = u32;

    fn next(&mut self) -> Option<u32> {
        while self.run.is_empty() {
            self.depth = self.depth.checked_sub(1)?;
            let (node, start, len) = self.stack[self.depth]?;
            match node {
                PriorityIndex::Uniform(_) => {
                    self.run = start.max(self.range.start)..(start + len).min(self.range.end);
                }
                PriorityIndex::Split(branches) => {
                    let middle = len / 2;
                    self.push(&branches.right, start + middle, len - middle);
                    self.push(&branches.left, start, middle);
                }
            }
        }
        self.run.next()
    }
}

impl Picker {
    /// Read a piece's current priority. An out-of-range index returns `None`.
    #[must_use]
    pub fn priority(&self, piece: PieceIndex) -> Option<Priority> {
        self.info.get(piece.get()).map(|info| info.priority)
    }

    /// Set one piece's priority. Returns false for an out-of-range index.
    ///
    /// `Skip` immediately prevents new requests. Existing reservations and partial data
    /// are retained, so in-flight blocks can still be accepted and verified.
    pub fn set_priority(&mut self, piece: PieceIndex, priority: Priority) -> bool {
        let Some(&info) = self.info.get(piece.get()) else {
            return false;
        };
        if info.priority == priority {
            return true;
        }
        self.update_priority(piece, info, priority);

        let n = self.num_pieces();
        let index = self
            .priorities
            .get_or_insert_with(|| Box::new(PriorityIndex::Uniform(Priority::Normal)));
        index.set(n, info.pos, priority);
        if matches!(**index, PriorityIndex::Uniform(Priority::Normal)) {
            self.priorities = None;
        }

        true
    }

    fn update_priority(&mut self, piece: PieceIndex, info: PieceInfo, priority: Priority) {
        if let Some(partial) = self.remove_partial(piece.0) {
            let parts = &mut self.partials[priority.index()];
            self.info[piece.get()].slot = parts.len() as u32;
            parts.push(partial);
        }
        self.info[piece.get()].priority = priority;
        if let Some(index) = self.picking.as_mut().and_then(|p| p.sequential.as_mut())
            && info.bucket != crate::REMOVED
        {
            index.set(piece.0, info, false);
            index.set(piece.0, self.info[piece.get()], true);
        }

        if priority == Priority::Skip {
            self.skipped.set(piece.0);
            if info.state != PState::Have {
                self.remaining -= 1;
                self.remaining_bytes -= u64::from(info.len);
                if info.raw != 0 {
                    self.offered_bytes -= u64::from(info.len);
                }
            }
        } else if self.skipped.clear(piece.0) && info.state != PState::Have {
            self.remaining += 1;
            self.remaining_bytes += u64::from(info.len);
            if info.raw != 0 {
                self.offered_bytes += u64::from(info.len);
            }
        }
    }

    /// Apply priorities to a contiguous range starting at `first`, in piece order.
    /// Returns false and leaves all pieces unchanged if the range is out of bounds.
    /// A full-torrent update rebuilds the index in linear time.
    pub fn set_priorities(&mut self, first: PieceIndex, priorities: &[Priority]) -> bool {
        let Some(end) = first.get().checked_add(priorities.len()) else {
            return false;
        };
        if end > self.info.len() {
            return false;
        }
        if priorities.len() == self.info.len() {
            for (index, &priority) in priorities.iter().enumerate() {
                let info = self.info[index];
                if info.priority != priority {
                    self.update_priority(PieceIndex(index as u32), info, priority);
                }
            }
            let index = PriorityIndex::build(&self.order, &self.info);
            self.priorities = (!matches!(index, PriorityIndex::Uniform(Priority::Normal)))
                .then(|| Box::new(index));
        } else {
            for (index, &priority) in (first.get()..end).zip(priorities) {
                self.set_priority(PieceIndex(index as u32), priority);
            }
        }
        true
    }

    pub(super) fn has_ordinary_work(&self) -> bool {
        let begin = self.avail_start();
        let end = self.list_end();
        end > begin
            && (self.skipped.none() || {
                let n = self.num_pieces();
                self.priorities.as_ref().is_none_or(|index| {
                    end - begin
                        > index.rank(n, end, Priority::Skip) - index.rank(n, begin, Priority::Skip)
                })
            })
    }

    pub(super) fn pick_mixed(
        &mut self,
        peer: PeerKey,
        bitfield: &Bitfield,
        max: usize,
        out: &mut Vec<BlockRef>,
    ) {
        if !self.has_ordinary_work() {
            self.pick_endgame::<true>(peer, bitfield, max, out);
            return;
        }

        let mut remaining = max;
        let random = self.we_have.count_ones() + self.hashing < RANDOM_FIRST_PIECES;
        let active = self.partials[1..].iter().map(Vec::len).sum::<usize>();
        let strict = random || active * 2 > self.peers as usize * 3;
        let n = self.num_pieces();

        for priority in Priority::WANTED {
            if strict {
                self.finish_partials::<true>(priority, peer, bitfield, &mut remaining, out);
                if remaining == 0 {
                    break;
                }
            }

            let begin = self.avail_start();
            let end = self.list_end();
            let Some(index) = &self.priorities else {
                unreachable!("mixed picking has a priority index");
            };
            let start = if random {
                let Some(start) = index.rotated_start(n, begin..end, priority, &mut self.rng)
                else {
                    continue;
                };
                start
            } else {
                begin
            };
            let positions = index
                .positions(n, start..end, priority)
                .chain(index.positions(n, begin..start, priority));
            let mut scratch = std::mem::take(&mut self.scratch);
            let mut cap = 0;
            for pos in positions {
                let piece = self.order[pos as usize];
                if bitfield.get(piece) && self.allows_peer(piece, peer) {
                    let available = self.unrequested::<true>(piece);
                    if available == 0 {
                        continue;
                    }
                    cap += available;
                    scratch.push(piece);
                    if cap >= remaining {
                        break;
                    }
                }
            }
            self.scratch = scratch;
            if !self.scratch.is_empty() {
                self.apply_scratch::<true, false>(peer.0, &mut remaining, out);
            }
            if remaining == 0 {
                break;
            }
        }
    }

    pub(super) fn finish_partials<const MIXED: bool>(
        &mut self,
        priority: Priority,
        peer: PeerKey,
        bitfield: &Bitfield,
        remaining: &mut usize,
        out: &mut Vec<BlockRef>,
    ) {
        let parts = &self.partials[priority.index()];
        if parts.is_empty() {
            return;
        }
        let n = parts.len();
        let off = self.rng.below(n as u32) as usize;
        let mut cap = 0;
        for slot in (off..n).chain(0..off) {
            let part = &parts[slot];
            let piece = part.piece;
            if self.info[piece as usize].state == PState::Partial
                && bitfield.get(piece)
                && self.allows_peer(piece, peer)
            {
                cap += part.none_count as usize;
                self.scratch.push(piece);
                if cap >= *remaining {
                    break;
                }
            }
        }
        self.apply_scratch::<MIXED, false>(peer.0, remaining, out);
    }
}
