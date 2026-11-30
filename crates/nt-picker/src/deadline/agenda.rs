use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::time::Instant;

use nt_core::PieceIndex;

/// A reported deadline sorts after every pending deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Deadline {
    pub reported: bool,
    pub at: Instant,
    pub piece: PieceIndex,
}

/// Indexed min-heap. Each piece has one entry even if its deadline changes repeatedly.
#[derive(Debug, Default)]
pub(super) struct Agenda {
    heap: Vec<Deadline>,
    positions: HashMap<PieceIndex, usize>,
}

impl Agenda {
    pub fn len(&self) -> usize {
        self.heap.len()
    }

    pub fn time(&self, piece: PieceIndex) -> Instant {
        self.heap[self.positions[&piece]].at
    }

    pub fn set(&mut self, piece: PieceIndex, at: Instant) {
        if let Some(&index) = self.positions.get(&piece) {
            if self.heap[index].at != at {
                self.heap[index] = Deadline {
                    reported: false,
                    at,
                    piece,
                };
                self.repair(index);
            }
        } else {
            let index = self.len();
            self.positions.insert(piece, index);
            self.heap.push(Deadline {
                reported: false,
                at,
                piece,
            });
            self.sift_up(index);
        }
    }

    pub fn remove(&mut self, piece: PieceIndex) {
        if let Some(index) = self.positions.remove(&piece) {
            self.heap.swap_remove(index);
            if let Some(moved) = self.heap.get(index) {
                self.positions.insert(moved.piece, index);
                self.repair(index);
            }
        }
    }

    pub fn report_miss(&mut self, now: Instant) -> Option<Deadline> {
        let first = self.heap.first_mut()?;
        if first.reported || first.at >= now {
            return None;
        }
        first.reported = true;
        let missed = *first;
        self.sift_down(0);
        Some(missed)
    }

    fn swap(&mut self, first: usize, second: usize) {
        self.heap.swap(first, second);
        self.positions.insert(self.heap[first].piece, first);
        self.positions.insert(self.heap[second].piece, second);
    }

    fn repair(&mut self, index: usize) {
        if index > 0 && self.heap[index] < self.heap[(index - 1) / 2] {
            self.sift_up(index);
        } else {
            self.sift_down(index);
        }
    }

    fn sift_up(&mut self, mut index: usize) {
        while index > 0 {
            let parent = (index - 1) / 2;
            if self.heap[parent] <= self.heap[index] {
                break;
            }
            self.swap(parent, index);
            index = parent;
        }
    }

    fn sift_down(&mut self, mut index: usize) {
        loop {
            let left = index * 2 + 1;
            let right = left + 1;
            if left >= self.len() {
                break;
            }
            let child = if right < self.len() && self.heap[right] < self.heap[left] {
                right
            } else {
                left
            };
            if self.heap[index] <= self.heap[child] {
                break;
            }
            self.swap(index, child);
            index = child;
        }
    }

    /// Non-destructive traversal. The frontier only holds children of visited entries.
    pub fn ordered<'a>(
        &'a self,
        frontier: &'a mut BinaryHeap<Reverse<(Deadline, usize)>>,
    ) -> impl Iterator<Item = Deadline> + 'a {
        frontier.clear();
        if let Some(&first) = self.heap.first() {
            frontier.push(Reverse((first, 0)));
        }
        std::iter::from_fn(move || {
            let Reverse((deadline, index)) = frontier.pop()?;
            for child in [index * 2 + 1, index * 2 + 2] {
                if let Some(&key) = self.heap.get(child) {
                    frontier.push(Reverse((key, child)));
                }
            }
            Some(deadline)
        })
    }
}
