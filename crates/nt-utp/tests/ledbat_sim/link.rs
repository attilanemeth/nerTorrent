use std::collections::BTreeMap;
use std::time::Duration;

use bytes::Bytes;

pub(super) const RATE: u64 = 20_000_000;
pub(super) const BUFFER: Duration = Duration::from_millis(200);
const RETURN_RATE: u64 = 100_000_000;

#[derive(Debug)]
pub(super) enum Frame {
    Utp { to: usize, datagram: Bytes },
    TcpData { seq: u64, attempt: u64 },
    TcpAck { attempt: u64 },
    TcpLoss { seq: u64, attempt: u64 },
}

#[derive(Debug)]
pub(super) struct LinkConfig {
    pub rate: u64,
    pub buffer: Duration,
    pub rtt: Duration,
    pub loss_percent: u8,
    pub reorder_percent: u8,
    pub seed: u64,
}

impl Default for LinkConfig {
    fn default() -> Self {
        Self {
            rate: RATE,
            buffer: BUFFER,
            rtt: Duration::from_millis(50),
            loss_percent: 0,
            reorder_percent: 0,
            seed: 0x4a2b_5729,
        }
    }
}

#[derive(Debug)]
pub(super) struct Link {
    pub config: LinkConfig,
    forward_ready: Duration,
    reverse_ready: Duration,
    pending: BTreeMap<(Duration, u64), Frame>,
    serial: u64,
    loss_rng: u64,
    reorder_rng: u64,
    latest_data_arrival: Duration,
    pub random_drops: usize,
    pub tail_drops: usize,
    pub reordered: usize,
}

impl Link {
    pub fn new(config: LinkConfig) -> Self {
        Self {
            loss_rng: config.seed,
            reorder_rng: !config.seed,
            config,
            forward_ready: Duration::ZERO,
            reverse_ready: Duration::ZERO,
            latest_data_arrival: Duration::ZERO,
            pending: BTreeMap::new(),
            serial: 0,
            random_drops: 0,
            tail_drops: 0,
            reordered: 0,
        }
    }

    pub fn queue_delay(&self, now: Duration) -> Duration {
        self.forward_ready.saturating_sub(now)
    }

    pub fn forward(&mut self, now: Duration, size: usize, data: bool, frame: Frame) {
        let wait = self.queue_delay(now);
        let service = serialize(self.config.rate, size);
        let departure = now + wait + service;
        let tail_drop = wait + service > self.config.buffer;
        let mut dropped = tail_drop;
        if tail_drop {
            self.tail_drops += 1;
        } else {
            self.forward_ready = departure;
            // Independent erasure after serialization. Control packets are exempt.
            if data && selected(&mut self.loss_rng, self.config.loss_percent) {
                self.random_drops += 1;
                dropped = true;
            }
        }
        if dropped {
            if let Frame::TcpData { seq, attempt } = frame {
                self.schedule(departure + self.config.rtt, Frame::TcpLoss { seq, attempt });
            }
        } else {
            // Delay selected DATA after the bottleneck so following packets
            // can overtake it without changing FIFO service or the loss trace.
            let mut arrival = departure + self.config.rtt / 2;
            if data && self.config.reorder_percent != 0 {
                if selected(&mut self.reorder_rng, self.config.reorder_percent) {
                    arrival += Duration::from_micros(750);
                }
                self.reordered += usize::from(arrival < self.latest_data_arrival);
                self.latest_data_arrival = self.latest_data_arrival.max(arrival);
            }
            self.schedule(arrival, frame);
        }
    }

    pub fn reverse(&mut self, now: Duration, size: usize, frame: Frame) {
        self.reverse_ready = self.reverse_ready.max(now) + serialize(RETURN_RATE, size);
        self.schedule(self.reverse_ready + self.config.rtt / 2, frame);
    }

    fn schedule(&mut self, at: Duration, frame: Frame) {
        self.pending.insert((at, self.serial), frame);
        self.serial += 1;
    }

    pub fn next_arrival(&self) -> Option<Duration> {
        self.pending.first_key_value().map(|(&(at, _), _)| at)
    }

    pub fn pop_due(&mut self, now: Duration) -> Option<Frame> {
        self.pending
            .first_entry()
            .filter(|entry| entry.key().0 <= now)
            .map(|entry| entry.remove())
    }
}

fn selected(rng: &mut u64, percent: u8) -> bool {
    if percent == 0 {
        return false;
    }
    // SplitMix64 keeps impairment traces independent of dependency versions.
    *rng = rng.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut sample = *rng;
    sample = (sample ^ (sample >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    sample = (sample ^ (sample >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    (sample ^ (sample >> 31)) % 100 < u64::from(percent)
}

fn serialize(rate: u64, size: usize) -> Duration {
    Duration::from_nanos((size as u64 * 8 * 1_000_000_000).div_ceil(rate))
}
