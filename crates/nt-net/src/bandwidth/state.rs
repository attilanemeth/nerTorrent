use std::collections::VecDeque;
use std::ops::{Index, IndexMut};

use super::{Limits, MAX_GRANT};

const NANOS_PER_SECOND: u128 = 1_000_000_000;
const TICKS_PER_SECOND: u64 = 1_000 / super::REFILL_INTERVAL.as_millis() as u64;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct Key {
    pub(super) index: usize,
    generation: u64,
}

impl Key {
    pub(super) const INVALID: Self = Self {
        index: usize::MAX,
        generation: 0,
    };
}

#[derive(Debug)]
struct Slot {
    generation: u64,
    occupied: bool,
    node: Node,
}

#[derive(Debug, Default)]
pub(super) struct Arena {
    slots: Vec<Slot>,
    free: Vec<usize>,
}

impl Arena {
    pub(super) fn insert(&mut self, node: Node) -> Key {
        if let Some(index) = self.free.pop() {
            self.slots[index].node = node;
            self.slots[index].occupied = true;
            return self.key(index);
        }
        let index = self.slots.len();
        self.slots.push(Slot {
            generation: 0,
            occupied: true,
            node,
        });
        self.key(index)
    }

    pub(super) fn remove(&mut self, index: usize) {
        let slot = &mut self.slots[index];
        slot.occupied = false;
        slot.node = Node::default();
        if let Some(next) = slot.generation.checked_add(1) {
            slot.generation = next;
            self.free.push(index);
        }
    }

    pub(super) fn key(&self, index: usize) -> Key {
        Key {
            index,
            generation: self.slots[index].generation,
        }
    }

    pub(super) fn resolve(&self, key: Key) -> Option<usize> {
        let slot = self.slots.get(key.index)?;
        (slot.occupied && slot.generation == key.generation).then_some(key.index)
    }
}

impl Index<usize> for Arena {
    type Output = Node;

    fn index(&self, index: usize) -> &Self::Output {
        &self.slots[index].node
    }
}

impl IndexMut<usize> for Arena {
    fn index_mut(&mut self, index: usize) -> &mut Self::Output {
        &mut self.slots[index].node
    }
}

#[derive(Debug, Default)]
pub(super) struct Node {
    pub(super) parent: usize,
    pub(super) member_index: usize,
    pub(super) weight: u16,
    pub(super) lanes: [Lane; 2],
    pub(super) group: Option<Group>,
    pub(super) download_share: DownloadShare,
}

#[derive(Debug, Default)]
pub(super) struct DownloadShare {
    pub(super) generation: u64,
    pub(super) remaining: u64,
    pub(super) rounding_credit: i64,
}

impl Node {
    pub(super) fn leaf(parent: usize, weight: u16, limits: Limits, now: u128) -> Self {
        Self {
            parent,
            member_index: 0,
            weight: weight.max(1),
            lanes: limits.rates().map(|rate| Lane {
                bucket: rate.map(|rate| Bucket::new(rate, tick_credit(rate), now, 0)),
                ..Lane::default()
            }),
            group: None,
            download_share: DownloadShare::default(),
        }
    }

    pub(super) fn group(parent: usize, weight: u16, limits: Limits, now: u128) -> Self {
        Self {
            group: Some(Group::default()),
            ..Self::leaf(parent, weight, limits, now)
        }
    }

    pub(super) fn group_mut(&mut self) -> &mut Group {
        self.group.as_mut().expect("only group nodes have children")
    }

    pub(super) fn queue(&self, dir: usize) -> &Queue {
        &self
            .group
            .as_ref()
            .expect("only group nodes have queues")
            .queues[dir]
    }

    pub(super) fn queue_mut(&mut self, dir: usize) -> &mut Queue {
        &mut self.group_mut().queues[dir]
    }

    pub(super) fn queued(&self, dir: usize) -> u64 {
        match &self.group {
            Some(group) => group.queues[dir].queued_bytes,
            None => u64::from(self.lanes[dir].wanted),
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct Group {
    pub(super) members: Vec<usize>,
    pub(super) queues: [Queue; 2],
}

#[derive(Debug, Default)]
pub(super) struct Queue {
    pub(super) active: VecDeque<usize>,
    pub(super) queued_bytes: u64,
}

#[derive(Debug, Default)]
pub(super) struct Lane {
    pub(super) bucket: Option<Bucket>,
    pub(super) wanted: u32,
    pub(super) active: bool,
    pub(super) deficit: u32,
    pub(super) receipt: Receipt,
}

impl Lane {
    pub(super) fn set_rate(&mut self, rate: Option<u64>, now: u128, revision: u64) {
        match (&mut self.bucket, rate) {
            (Some(bucket), Some(rate)) => {
                bucket.refresh(now);
                bucket.rate = rate;
                bucket.clamp();
            }
            (None, Some(rate)) => self.bucket = Some(Bucket::new(rate, 0, now, revision)),
            (_, None) => self.bucket = None,
        }
        self.deficit = 0;
    }

    pub(super) fn charge(&mut self, bytes: u32) {
        if let Some(bucket) = &mut self.bucket {
            bucket.tokens -= u64::from(bytes);
        }
    }

    pub(super) fn deactivate(&mut self) {
        self.active = false;
        self.deficit = 0;
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Receipt {
    pub(super) issued_at: u128,
    pub(super) remaining: u32,
    pub(super) revision: u64,
    pub(super) share_generation: u64,
    pub(super) share_bytes: u32,
}

#[derive(Debug)]
pub(super) struct Bucket {
    rate: u64,
    tokens: u64,
    debt: u64,
    fraction: u32,
    refreshed_at: u128,
    pub(super) enabled_at: u64,
}

impl Bucket {
    fn new(rate: u64, tokens: u64, now: u128, enabled_at: u64) -> Self {
        Self {
            rate,
            tokens,
            debt: 0,
            fraction: 0,
            refreshed_at: now,
            enabled_at,
        }
    }

    fn capacity(&self) -> u64 {
        if self.rate == 0 {
            return 0;
        }
        tick_credit(self.rate) + u64::from(MAX_GRANT)
    }

    fn clamp(&mut self) {
        let capacity = self.capacity();
        if self.tokens >= capacity {
            self.tokens = capacity;
            self.fraction = 0;
        }
    }

    fn refresh(&mut self, now: u128) {
        if self.refreshed_at == now {
            return;
        }
        let elapsed = now - self.refreshed_at;
        self.refreshed_at = now;
        let mut earned = elapsed
            .saturating_mul(u128::from(self.rate))
            .saturating_add(u128::from(self.fraction));
        if self.debt != 0 {
            let paid = (earned / NANOS_PER_SECOND).min(u128::from(self.debt));
            self.debt -= paid as u64;
            earned -= paid * NANOS_PER_SECOND;
        }
        let capacity = self.capacity();
        let room = capacity - self.tokens;
        if earned >= u128::from(room) * NANOS_PER_SECOND {
            self.tokens = capacity;
            self.fraction = 0;
        } else {
            self.tokens += (earned / NANOS_PER_SECOND) as u64;
            self.fraction = (earned % NANOS_PER_SECOND) as u32;
        }
    }

    pub(super) fn rate(&self) -> u64 {
        self.rate
    }

    pub(super) fn tokens(&self) -> u64 {
        self.tokens
    }

    pub(super) fn balance(&mut self, now: u128) -> u64 {
        self.refresh(now);
        self.tokens
    }

    pub(super) fn available(&mut self, wanted: u32, now: u128) -> u32 {
        u64::from(wanted).min(self.balance(now)) as u32
    }

    /// Restore reserved credit before using the rest to repay debt.
    pub(super) fn refund(&mut self, bytes: u32, reserved: u64, now: u128) -> u64 {
        self.refresh(now);
        let bytes = u64::from(bytes);
        let restored = reserved.min(bytes).min(self.capacity() - self.tokens);
        let paid = self.debt.min(bytes - restored);
        self.debt -= paid;
        self.tokens += bytes - paid;
        self.clamp();
        restored
    }

    pub(super) fn charge_extra(&mut self, bytes: u64, allowance: u64, now: u128) {
        self.refresh(now);
        let paid = self.tokens.min(bytes).min(allowance);
        self.tokens -= paid;
        self.debt = self.debt.saturating_add(bytes - paid);
    }
}

fn tick_credit(rate: u64) -> u64 {
    rate / TICKS_PER_SECOND
}

#[derive(Clone, Copy)]
pub(super) struct Budget {
    pub(super) bytes: u32,
    pub(super) rate: Option<u64>,
}

impl Budget {
    pub(super) const UNLIMITED: Self = Self {
        bytes: u32::MAX,
        rate: None,
    };

    pub(super) fn apply(&mut self, bucket: &mut Option<Bucket>, now: u128) {
        if let Some(bucket) = bucket {
            self.bytes = bucket.available(self.bytes, now);
            self.rate = Some(self.rate.map_or(bucket.rate, |rate| rate.min(bucket.rate)));
        }
    }

    pub(super) fn quantum(self) -> u32 {
        // Keep a turn from spanning many ticks on a slow link, while bounding
        // the quantum and its product with any u16 weight at high rates.
        self.rate.map_or(MAX_GRANT, |rate| {
            tick_credit(rate).clamp(1, u64::from(MAX_GRANT)) as u32
        })
    }
}

pub(super) struct Scheduled {
    pub(super) leaf: usize,
    pub(super) wanted: u32,
    pub(super) bytes: u32,
    pub(super) limited: bool,
}
