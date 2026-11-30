use std::time::{Duration, Instant};

use super::Connection;

/// An ACK keeps the one-way sample from the packet's arrival. Using the ACK's
/// send time would add the receiver's hold time to the sender's LEDBAT estimate.
#[derive(Debug, Clone, Copy)]
pub(super) enum Ack {
    Idle,
    Delayed {
        deadline: Instant,
        sample: u32,
        packets: u8,
    },
    Ready {
        sample: u32,
    },
}

impl Ack {
    pub(super) fn ready(&mut self, sample: u32) {
        *self = Self::Ready { sample };
    }

    pub(super) fn on_data(&mut self, now: Instant, timeout: Duration, threshold: u8, sample: u32) {
        match *self {
            Self::Idle if threshold > 1 && !timeout.is_zero() => {
                if let Some(deadline) = now.checked_add(timeout) {
                    *self = Self::Delayed {
                        deadline,
                        sample,
                        packets: 1,
                    };
                } else {
                    self.ready(sample);
                }
            }
            Self::Delayed {
                deadline, packets, ..
            } if packets + 1 < threshold && now < deadline => {
                *self = Self::Delayed {
                    deadline,
                    sample,
                    packets: packets + 1,
                };
            }
            _ => self.ready(sample),
        }
    }

    pub(super) fn is_ready(self) -> bool {
        matches!(self, Self::Ready { .. })
    }

    pub(super) fn deadline(self) -> Option<Instant> {
        match self {
            Self::Delayed { deadline, .. } => Some(deadline),
            _ => None,
        }
    }

    pub(super) fn sample(self) -> Option<u32> {
        match self {
            Self::Delayed { sample, .. } | Self::Ready { sample } => Some(sample),
            Self::Idle => None,
        }
    }

    pub(super) fn expire(&mut self, now: Instant) -> bool {
        if let Self::Delayed {
            deadline, sample, ..
        } = *self
            && deadline <= now
        {
            self.ready(sample);
            return true;
        }
        false
    }
}

impl Connection {
    pub(super) fn receive_window_segment(&self) -> u32 {
        (self.max_payload_size() as u32).min(self.config.receive_buffer_bytes.max(1))
    }

    pub(super) fn should_update_window(&self) -> bool {
        if self.config.delayed_ack_timeout.is_zero() {
            return true;
        }
        let window = self.receive.window();
        let advertised = self.advertised_window;
        let segment = self.receive_window_segment();
        // Wake a blocked sender promptly. With more credit already advertised,
        // let normal ACKs carry small increases as the application reads.
        window > advertised
            && (advertised == 0
                || (advertised < segment && window >= segment)
                || window - advertised >= segment.max(self.config.receive_buffer_bytes / 4))
    }
}
