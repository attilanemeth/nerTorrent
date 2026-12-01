use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Session-wide memory gauges sampled independently. Byte counts can overlap when
/// multiple owners share payloads or a store reservation covers a reported buffer.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SessionMemoryStats {
    /// Store budget unavailable for new reservations, including grants to async waiters.
    pub store_reserved_bytes: u64,
    /// Maximum store budget.
    pub store_limit_bytes: u64,
    /// Download payload retained by in-memory pieces for verification. Includes combined
    /// verify/write buffers through the write or the failed attempt's smart-ban hashing.
    pub piece_buffer_bytes: u64,
    /// Write-through payload queued for disk or held in exact-sized verification ranges,
    /// plus active spill attempts' block fingerprints.
    pub spill_buffer_bytes: u64,
    /// Logical input bytes in pending, queued and running session hash jobs, including
    /// verification on disk workers. Overlaps `piece_buffer_bytes` and `spill_buffer_bytes`.
    /// v2 per-block leaf hashing is excluded. The fold, read-back piece checks, layer and
    /// metadata hashing are counted.
    pub hash_job_bytes: u64,
    /// Sum of the read buffer capacities of established peer connections as last seen by
    /// each peer task. Sampled when a peer emits an event, flushes, or reserves read space,
    /// so a buffer that grew or shrank since then is not reflected yet.
    pub peer_read_capacity_bytes: u64,
    /// Framed peer writes pending acceptance by the transport. Published in steps of 4 KiB
    /// (or when it reaches 0), so it can lag the live size slightly.
    pub peer_write_pending_bytes: u64,
    /// ESTIMATE, not a measurement: (good + questionable DHT routing nodes) times a fixed
    /// per-node size (64 bytes).
    pub dht_table_bytes: u64,
    /// Payloads of PEX messages pending delivery between torrent and peer tasks.
    pub pex_queue_bytes: u64,
    /// Payload bytes retained in the shared upload read cache.
    pub upload_read_cache_bytes: u64,
    /// Backing storage for active and spare UDP mux receive slabs.
    pub udp_receive_slab_bytes: u64,
}

/// A gauge inside [`MemoryCounters`].
#[derive(Debug, Clone, Copy)]
pub(crate) enum Gauge {
    PieceBuffer,
    Spill,
    Hash,
    PeerRead,
    PeerWrite,
    Pex,
}

const GAUGES: usize = 6;

/// One counter alone on its cache line(s), so charging one gauge never invalidates the line
/// of another gauge or of the `Arc` reference counts.
#[derive(Debug, Default)]
#[repr(align(64))]
struct Padded(AtomicUsize);

/// All session gauges in one allocation. Charges hold one `Arc` to this and a [`Gauge`]
/// selector instead of an `Arc` per counter.
#[derive(Debug, Default)]
pub(crate) struct MemoryCounters {
    gauges: [Padded; GAUGES],
}

impl MemoryCounters {
    pub(crate) fn get(&self, gauge: Gauge) -> u64 {
        self.gauges[gauge as usize].0.load(Ordering::Relaxed) as u64
    }

    pub(crate) fn charge(self: &Arc<Self>, gauge: Gauge, bytes: usize) -> ByteCharge {
        let mut charge = ByteCharge {
            counters: Arc::clone(self),
            gauge,
            bytes: 0,
            published: 0,
        };
        charge.set(bytes);
        charge
    }
}

/// Smallest change of a coarse charge that is published to the shared gauge.
const COARSE_STEP: usize = 4096;

/// Keeps a byte charge with a buffer or job through queue retries and cancellation.
#[derive(Debug)]
pub(crate) struct ByteCharge {
    counters: Arc<MemoryCounters>,
    gauge: Gauge,
    /// The exact size this charge stands for.
    bytes: usize,
    /// The part of `bytes` already added to the shared gauge.
    published: usize,
}

impl ByteCharge {
    pub(crate) fn add(&mut self, bytes: usize) {
        self.set(self.bytes + bytes);
    }

    pub(crate) fn subtract(&mut self, bytes: usize) {
        debug_assert!(bytes <= self.bytes, "charge underflow");
        self.set(self.bytes.saturating_sub(bytes));
    }

    /// Sets the exact size and publishes it.
    pub(crate) fn set(&mut self, bytes: usize) {
        self.bytes = bytes;
        self.publish();
    }

    /// Sets the size but publishes only when it moved by at least [`COARSE_STEP`] since the
    /// last publication, or reached zero (so a drained buffer reads exactly 0). For gauges
    /// updated on every I/O event, where a shared atomic per update would be hot-path cost.
    pub(crate) fn set_coarse(&mut self, bytes: usize) {
        self.bytes = bytes;
        if bytes == 0 || bytes.abs_diff(self.published) >= COARSE_STEP {
            self.publish();
        }
    }

    fn publish(&mut self) {
        let previous = std::mem::replace(&mut self.published, self.bytes);
        let counter = &self.counters.gauges[self.gauge as usize].0;
        if self.bytes > previous {
            counter.fetch_add(self.bytes - previous, Ordering::Relaxed);
        } else if previous > self.bytes {
            counter.fetch_sub(previous - self.bytes, Ordering::Relaxed);
        }
    }
}

impl Drop for ByteCharge {
    fn drop(&mut self) {
        self.set(0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coarse_charges_publish_on_threshold_and_drain_exactly() {
        let m = Arc::new(MemoryCounters::default());
        let mut c = m.charge(Gauge::PeerRead, 0);
        c.set_coarse(100);
        assert_eq!(m.get(Gauge::PeerRead), 0);
        c.set_coarse(COARSE_STEP);
        assert_eq!(m.get(Gauge::PeerRead), COARSE_STEP as u64);
        c.set_coarse(COARSE_STEP + 10);
        assert_eq!(m.get(Gauge::PeerRead), COARSE_STEP as u64);
        c.set_coarse(0);
        assert_eq!(m.get(Gauge::PeerRead), 0);
        c.set_coarse(3 * COARSE_STEP);
        drop(c);
        assert_eq!(m.get(Gauge::PeerRead), 0);
    }

    #[test]
    fn gauges_are_independent_and_padded() {
        let m = Arc::new(MemoryCounters::default());
        let a = m.charge(Gauge::Hash, 7);
        let b = m.charge(Gauge::Pex, 9);
        assert_eq!((m.get(Gauge::Hash), m.get(Gauge::Pex)), (7, 9));
        drop(a);
        assert_eq!((m.get(Gauge::Hash), m.get(Gauge::Pex)), (0, 9));
        drop(b);
        assert!(align_of::<Padded>() >= 64 && size_of::<Padded>() >= 64);
    }
}
