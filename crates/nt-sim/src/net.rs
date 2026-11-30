use std::collections::HashMap;
use std::time::Duration;

use crate::{SimInstant, SimRng};

/// A simulated host.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug)]
pub struct NodeId(pub u32);

/// Properties of a directed link.
#[derive(Clone, Copy, Debug)]
pub struct LinkConfig {
    /// One-way base latency.
    pub latency: Duration,
    /// Uniform extra latency in `[0, jitter)`.
    pub jitter: Duration,
    /// Serialization rate in bytes per second (`0` = unlimited).
    pub bytes_per_sec: u64,
    /// Probability a packet is dropped.
    pub loss: f64,
}

impl Default for LinkConfig {
    fn default() -> Self {
        Self {
            latency: Duration::from_millis(20),
            jitter: Duration::ZERO,
            bytes_per_sec: 0,
            loss: 0.0,
        }
    }
}

/// When and where a packet arrives.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Delivery {
    /// Arrival time.
    pub at: SimInstant,
    /// Sender.
    pub from: NodeId,
    /// Receiver.
    pub to: NodeId,
}

/// A simulated network: computes delivery times for packets, modelling per-link
/// latency, jitter, a FIFO serialization queue (bandwidth) and random loss.
///
/// It doesn't own the payloads: callers schedule them in an [`crate::EventQueue`] at the
/// returned time. Packets on one link never reorder unless jitter is configured.
#[derive(Debug)]
pub struct SimNetwork {
    rng: SimRng,
    default_link: LinkConfig,
    links: HashMap<(NodeId, NodeId), LinkConfig>,
    /// Time each link's sender queue becomes free.
    busy_until: HashMap<(NodeId, NodeId), SimInstant>,
    /// Packets dropped so far.
    pub dropped: u64,
}

impl SimNetwork {
    /// Network where every link uses `default_link`.
    #[must_use]
    pub fn new(seed: u64, default_link: LinkConfig) -> Self {
        Self {
            rng: SimRng::new(seed),
            default_link,
            links: HashMap::new(),
            busy_until: HashMap::new(),
            dropped: 0,
        }
    }

    /// Overrides the link `from → to`.
    pub fn set_link(&mut self, from: NodeId, to: NodeId, cfg: LinkConfig) {
        self.links.insert((from, to), cfg);
    }

    /// Sends `len` bytes at `now`. Returns `None` if the packet is lost.
    pub fn send(
        &mut self,
        now: SimInstant,
        from: NodeId,
        to: NodeId,
        len: usize,
    ) -> Option<Delivery> {
        let cfg = self
            .links
            .get(&(from, to))
            .copied()
            .unwrap_or(self.default_link);
        let start = self
            .busy_until
            .get(&(from, to))
            .copied()
            .unwrap_or(SimInstant::ZERO)
            .max(now);
        let tx = if cfg.bytes_per_sec == 0 {
            Duration::ZERO
        } else {
            Duration::from_nanos(
                u64::try_from(len as u128 * 1_000_000_000 / u128::from(cfg.bytes_per_sec))
                    .unwrap_or(u64::MAX),
            )
        };
        let done = start + tx;
        self.busy_until.insert((from, to), done);
        if cfg.loss > 0.0 && self.rng.chance(cfg.loss) {
            self.dropped += 1;
            return None;
        }
        let jitter_ns = u64::try_from(cfg.jitter.as_nanos()).unwrap_or(u64::MAX);
        let jitter = Duration::from_nanos(self.rng.below(jitter_ns));
        Some(Delivery {
            at: done + cfg.latency + jitter,
            from,
            to,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EventQueue;

    #[test]
    fn bandwidth_serializes() {
        let link = LinkConfig {
            latency: Duration::from_millis(10),
            bytes_per_sec: 1_000_000,
            ..LinkConfig::default()
        };
        let mut net = SimNetwork::new(1, link);
        let (a, b) = (NodeId(0), NodeId(1));
        let d1 = net.send(SimInstant::ZERO, a, b, 100_000).unwrap();
        let d2 = net.send(SimInstant::ZERO, a, b, 100_000).unwrap();
        assert_eq!(d1.at.as_nanos(), 110_000_000);
        assert_eq!(d2.at.as_nanos(), 210_000_000);
    }

    #[test]
    fn loss_is_deterministic() {
        let link = LinkConfig {
            loss: 0.3,
            ..LinkConfig::default()
        };
        let run = || {
            let mut net = SimNetwork::new(99, link);
            let mut q = EventQueue::new();
            for i in 0..1000u32 {
                if let Some(d) = net.send(q.now(), NodeId(0), NodeId(1), 1000) {
                    q.schedule(d.at, i);
                }
            }
            (net.dropped, q.len())
        };
        let (dropped, delivered) = run();
        assert_eq!(run(), (dropped, delivered));
        assert_eq!(dropped as usize + delivered, 1000);
        assert!((200..400).contains(&dropped));
    }
}
