use std::collections::HashMap;
use std::time::{Duration, Instant};

use nt_core::{Bitfield, BlockRef};

use crate::PeerKey;

const PREEMPTION_INTERVAL: Duration = Duration::from_secs(1);
const DUPLICATES_PER_SECOND: usize = 4;

/// Estimated service and free capacity for one peer.
#[derive(Clone, Copy, Debug)]
pub struct PeerEstimate {
    /// Current payload download rate, in bytes per second. Zero makes the peer ineligible.
    pub bytes_per_sec: u64,
    /// Estimated request round-trip time.
    pub rtt: Duration,
    /// Bytes already outstanding for work outside this scheduler.
    pub other_queued_bytes: u64,
    /// Pipeline slots after accounting for other work, including slots our requests already use.
    /// Use zero for choked, snubbed or otherwise ineligible peers.
    pub request_limit: usize,
}

pub(super) struct QueueDelay {
    bytes: u64,
    seconds_per_byte: f64,
    rtt_secs: f64,
}

impl QueueDelay {
    pub fn new_request_delay(&self, len: u32) -> f64 {
        self.rtt_secs + self.bytes.saturating_add(u64::from(len)) as f64 * self.seconds_per_byte
    }

    pub fn add(&mut self, len: u32) {
        self.bytes = self.bytes.saturating_add(u64::from(len));
    }
}

#[derive(Debug)]
pub(super) struct Peer {
    pub pieces: Bitfield,
    request_limit: usize,
    seconds_per_byte: f64,
    rtt_secs: f64,
    other_queued_bytes: u64,
    queued_bytes: u64,
    pub queue: Vec<BlockRef>,
    pub last_preemption: Option<Instant>,
    duplicates: [Option<Instant>; DUPLICATES_PER_SECOND],
    next_duplicate: usize,
}

impl Peer {
    pub fn new(pieces: Bitfield, estimate: PeerEstimate) -> Self {
        let mut peer = Self {
            pieces,
            request_limit: 0,
            seconds_per_byte: 0.0,
            rtt_secs: 0.0,
            other_queued_bytes: 0,
            queued_bytes: 0,
            queue: Vec::new(),
            last_preemption: None,
            duplicates: [None; DUPLICATES_PER_SECOND],
            next_duplicate: 0,
        };
        peer.update(estimate);
        peer
    }

    pub fn update(&mut self, estimate: PeerEstimate) {
        self.request_limit = estimate.request_limit;
        self.other_queued_bytes = estimate.other_queued_bytes;
        self.seconds_per_byte = 1.0 / estimate.bytes_per_sec as f64;
        self.set_rtt(estimate.rtt);
    }

    pub fn set_rtt(&mut self, rtt: Duration) {
        self.rtt_secs = rtt.as_secs_f64();
    }

    pub fn has_capacity(&self) -> bool {
        self.queue.len() < self.request_limit
    }

    pub fn has_slot(&self) -> bool {
        self.has_capacity() && self.seconds_per_byte.is_finite()
    }

    pub fn can_preempt(&self, now: Instant) -> bool {
        self.queue.len() == self.request_limit
            && !self.queue.is_empty()
            && self.seconds_per_byte.is_finite()
            && self
                .last_preemption
                .is_none_or(|last| now.saturating_duration_since(last) >= PREEMPTION_INTERVAL)
    }

    pub fn can_duplicate(&self, now: Instant) -> bool {
        self.duplicates[self.next_duplicate]
            .is_none_or(|last| now.saturating_duration_since(last) >= Duration::from_secs(1))
    }

    pub fn record_duplicate(&mut self, now: Instant) {
        self.duplicates[self.next_duplicate] = Some(now);
        self.next_duplicate = (self.next_duplicate + 1) % DUPLICATES_PER_SECOND;
    }

    fn queue_bytes(&self) -> u64 {
        self.queued_bytes.saturating_add(self.other_queued_bytes)
    }

    fn delay_for(&self, bytes: u64) -> f64 {
        self.rtt_secs + bytes as f64 * self.seconds_per_byte
    }

    pub fn queue_delay(&self) -> QueueDelay {
        QueueDelay {
            bytes: self.queue_bytes(),
            seconds_per_byte: self.seconds_per_byte,
            rtt_secs: self.rtt_secs,
        }
    }

    pub fn new_request_delay(&self, len: u32) -> f64 {
        self.queue_delay().new_request_delay(len)
    }

    pub fn replacement_delay(&self, len: u32, canceled_len: u32) -> f64 {
        self.delay_for(
            (self.queued_bytes - u64::from(canceled_len))
                .saturating_add(self.other_queued_bytes)
                .saturating_add(u64::from(len)),
        )
    }

    pub fn request(&mut self, peer: PeerKey, block: BlockRef, now: Instant) -> Request {
        self.queue.push(block);
        self.queued_bytes += u64::from(block.len);
        Request {
            peer,
            sent: now,
            queue_bytes_at_send: self.queue_bytes(),
            sample_rtt: true,
        }
    }

    pub fn release(&mut self, block: BlockRef) {
        let index = self
            .queue
            .iter()
            .position(|queued| *queued == block)
            .expect("reservation belongs to the peer's queue");
        self.queue.swap_remove(index);
        self.queued_bytes -= u64::from(block.len);
    }

    pub fn replace_pieces(&mut self, pieces: &Bitfield, mut cancel: impl FnMut(BlockRef)) {
        self.queue.retain(|&block| {
            if pieces.get(block.piece.0) {
                return true;
            }
            self.queued_bytes -= u64::from(block.len);
            cancel(block);
            false
        });
        self.pieces.clone_from(pieces);
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Request {
    pub peer: PeerKey,
    pub sent: Instant,
    queue_bytes_at_send: u64,
    pub sample_rtt: bool,
}

impl Request {
    /// Serialization time of the bytes queued at dispatch (this request included) at the
    /// peer's current rate: the part of the observed delay that is queueing, not latency.
    /// Saturates for a rate that is unknown (infinite seconds per byte).
    pub fn queue_delay(self, peer: &Peer) -> Duration {
        let secs = self.queue_bytes_at_send as f64 * peer.seconds_per_byte;
        Duration::try_from_secs_f64(secs).unwrap_or(Duration::MAX)
    }

    pub fn remaining_delay(self, peer: &Peer, len: u32, now: Instant) -> f64 {
        if !peer.seconds_per_byte.is_finite() {
            return f64::INFINITY;
        }
        let elapsed = now.saturating_duration_since(self.sent).as_secs_f64();
        let predicted = peer.delay_for(self.queue_bytes_at_send) - elapsed;
        if predicted >= 0.0 {
            predicted.min(peer.delay_for(peer.queue_bytes()))
        } else {
            // The original ETA passed with no response. Allow one more transfer time.
            peer.delay_for(u64::from(len))
        }
    }
}

type Arrival = (f64, PeerKey);

#[derive(Clone, Copy)]
struct PeerRanking {
    block_len: u32,
    duplicates: bool,
    first_two: [Option<Arrival>; 2],
}

impl PeerRanking {
    fn new<const DUPLICATE: bool>(
        peers: &HashMap<PeerKey, Peer>,
        requester: PeerKey,
        block_len: u32,
        now: Instant,
    ) -> Self {
        let mut first_two = [None, None];
        for (&key, peer) in peers {
            if key == requester || !peer.has_slot() || (DUPLICATE && !peer.can_duplicate(now)) {
                continue;
            }
            let arrival = (peer.new_request_delay(block_len), key);
            if first_two[0].is_none_or(|first| arrival < first) {
                first_two = [Some(arrival), first_two[0]];
            } else if first_two[1].is_none_or(|second| arrival < second) {
                first_two[1] = Some(arrival);
            }
        }
        Self {
            block_len,
            duplicates: DUPLICATE,
            first_two,
        }
    }
}

/// Cache the two strongest competitors for each block length during a single pull.
/// Duplicate rankings filter out peers that exhausted their rolling allowance.
/// Only the requester's queue and allowance change during a pull. Two entries mean that
/// excluding the original peer of a duplicate usually still leaves a ranked candidate.
pub(super) struct PeerPreference {
    requester: PeerKey,
    // Common block lengths fit inline. Additional file-tail lengths use the direct comparison.
    ranks: [Option<PeerRanking>; 3],
}

impl PeerPreference {
    pub fn new(requester: PeerKey) -> Self {
        Self {
            requester,
            ranks: [None; 3],
        }
    }

    pub fn wins(
        &mut self,
        peers: &HashMap<PeerKey, Peer>,
        block: BlockRef,
        own_delay: f64,
        now: Instant,
    ) -> bool {
        self.no_better_slot::<false>(peers, block, (own_delay, self.requester), None, now)
    }

    pub fn wins_duplicate(
        &mut self,
        peers: &HashMap<PeerKey, Peer>,
        block: BlockRef,
        own_delay: f64,
        holder: PeerKey,
        now: Instant,
    ) -> bool {
        self.no_better_slot::<true>(peers, block, (own_delay, self.requester), Some(holder), now)
    }

    /// The reserved peer key sorts after every actual peer, so the cutoff is inclusive.
    pub fn no_timely_slot(
        &mut self,
        peers: &HashMap<PeerKey, Peer>,
        block: BlockRef,
        time_left: f64,
        holder: Option<PeerKey>,
        now: Instant,
    ) -> bool {
        let cutoff = (time_left, PeerKey(u32::MAX));
        match holder {
            Some(holder) => self.no_better_slot::<true>(peers, block, cutoff, Some(holder), now),
            None => self.no_better_slot::<false>(peers, block, cutoff, None, now),
        }
    }

    fn no_better_slot<const DUPLICATE: bool>(
        &mut self,
        peers: &HashMap<PeerKey, Peer>,
        block: BlockRef,
        cutoff: Arrival,
        except: Option<PeerKey>,
        now: Instant,
    ) -> bool {
        let rank = self.ranks.iter_mut().find(|entry| {
            entry.is_none_or(|entry| entry.block_len == block.len && entry.duplicates == DUPLICATE)
        });
        if let Some(rank) = rank {
            let rank = rank.get_or_insert_with(|| {
                PeerRanking::new::<DUPLICATE>(peers, self.requester, block.len, now)
            });
            for candidate in rank.first_two {
                let Some(arrival) = candidate else {
                    return true;
                };
                if cutoff <= arrival {
                    return true;
                }
                let key = arrival.1;
                if Some(key) != except && peers[&key].pieces.get(block.piece.0) {
                    return false;
                }
            }
        }

        // Rare pieces may be missing from both leading competitors.
        !peers.iter().any(|(&key, peer)| {
            key != self.requester
                && Some(key) != except
                && peer.has_slot()
                && (!DUPLICATE || peer.can_duplicate(now))
                && peer.pieces.get(block.piece.0)
                && (peer.new_request_delay(block.len), key) < cutoff
        })
    }
}
