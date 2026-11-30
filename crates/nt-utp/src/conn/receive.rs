use std::collections::{HashMap, VecDeque};

use bytes::Bytes;

use crate::packet::{PacketType, seq_after, seq_distance};
use crate::pmtu::MAX_PAYLOAD_SIZE;

use super::send::SEQUENCE_WINDOW;

#[derive(Debug)]
struct Reordered {
    payload: Bytes,
    sackable: bool,
}

#[derive(Debug)]
pub(super) struct ReceiveBuffer {
    reorder: HashMap<u16, Reordered>,
    ready: VecDeque<Bytes>,
    limit: usize,
    bytes: usize,
    provisional_bytes: usize,
    pub(super) ack: u16,
    fin: Option<u16>,
}

impl ReceiveBuffer {
    pub(super) fn new(limit: u32, ack: u16) -> Self {
        Self {
            reorder: HashMap::new(),
            ready: VecDeque::new(),
            limit: limit as usize,
            bytes: 0,
            provisional_bytes: 0,
            ack,
            fin: None,
        }
    }

    pub(super) fn window(&self) -> u32 {
        (self.limit - self.bytes) as u32
    }

    pub(super) fn readable(&self) -> bool {
        !self.ready.is_empty()
    }

    pub(super) fn finished(&self) -> bool {
        self.fin == Some(self.ack)
    }

    pub(super) fn has_gap(&self) -> bool {
        !self.reorder.is_empty() || (self.fin.is_some() && !self.finished())
    }

    pub(super) fn read(&mut self) -> Option<Bytes> {
        let data = self.ready.pop_front()?;
        self.bytes -= data.len();
        Some(data)
    }

    pub(super) fn discard_reorder(&mut self) {
        self.bytes -= self
            .reorder
            .values()
            .map(|packet| packet.payload.len())
            .sum::<usize>();
        self.reorder.clear();
        self.provisional_bytes = 0;
    }

    pub(super) fn receive(
        &mut self,
        kind: PacketType,
        seq: u16,
        size: usize,
        payload: impl FnOnce() -> Bytes,
    ) {
        let distance = seq_distance(self.ack, seq);
        if !(1..=SEQUENCE_WINDOW).contains(&distance)
            || self.finished()
            || self.fin.is_some_and(|fin| seq_after(seq, fin))
        {
            return;
        }

        if kind == PacketType::Fin {
            if self.fin.is_some() || self.reorder.contains_key(&seq) {
                return;
            }
            self.fin = Some(seq);
        } else {
            if self.fin == Some(seq) || self.reorder.contains_key(&seq) {
                return;
            }
            let free = self.limit - self.bytes;
            if distance > 1 {
                if size > free {
                    return;
                }
                // A SACK commits us to keeping the packet. Use the remaining
                // space provisionally when the missing head could be larger.
                let sackable = size + MAX_PAYLOAD_SIZE <= free;
                if !sackable {
                    self.provisional_bytes += size;
                }
                self.bytes += size;
                self.reorder.insert(
                    seq,
                    Reordered {
                        payload: payload(),
                        sackable,
                    },
                );
                return;
            }
            if size > free {
                if size > free + self.provisional_bytes {
                    return;
                }
                self.reorder.retain(|_, packet| packet.sackable);
                self.bytes -= std::mem::take(&mut self.provisional_bytes);
            }
            self.bytes += size;
            self.ready.push_back(payload());
            self.ack = seq;
        }

        loop {
            let next = self.ack.wrapping_add(1);
            if self.fin == Some(next) {
                self.ack = next;
                self.discard_reorder();
                break;
            }
            let Some(packet) = self.reorder.remove(&next) else {
                break;
            };
            if !packet.sackable {
                self.provisional_bytes -= packet.payload.len();
            }
            self.ready.push_back(packet.payload);
            self.ack = next;
        }
    }

    pub(super) fn selective_ack(&self, mask: &mut [u8; 252]) -> usize {
        let mut length = 0;
        // FIN is acknowledged cumulatively so retransmission continues until
        // every preceding stream byte has arrived.
        for (&seq, packet) in &self.reorder {
            if !packet.sackable {
                continue;
            }
            let bit = usize::from(seq_distance(self.ack, seq)) - 2;
            mask[bit / 8] |= 1 << (bit % 8);
            length = length.max(bit / 8 + 1);
        }
        length.next_multiple_of(4)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_large_head_evicts_only_unacknowledged_reordered_data() {
        let limit = MAX_PAYLOAD_SIZE + 2;
        let mut buffer = ReceiveBuffer::new(limit as u32, 0);
        buffer.receive(PacketType::Data, 2, 2, || Bytes::from_static(b"ab"));
        buffer.receive(PacketType::Data, 3, 1, || Bytes::from_static(b"c"));
        assert_eq!(buffer.window() as usize, limit - 3);
        let mut mask = [0; 252];
        assert_eq!(buffer.selective_ack(&mut mask), 4);
        assert_eq!(mask[0], 1, "only space reserved for the head can be SACKed");

        let head = Bytes::from(vec![0; MAX_PAYLOAD_SIZE]);
        buffer.receive(PacketType::Data, 1, head.len(), || head.clone());
        assert_eq!(buffer.window(), 0);
        assert_eq!(buffer.ack, 2);
        assert_eq!(buffer.read(), Some(head));
        assert_eq!(buffer.read(), Some(Bytes::from_static(b"ab")));
        assert!(buffer.read().is_none());
        assert_eq!(buffer.window() as usize, limit);

        buffer.receive(PacketType::Data, 3, 1, || Bytes::from_static(b"c"));
        assert_eq!(buffer.ack, 3);
        assert_eq!(buffer.read(), Some(Bytes::from_static(b"c")));
    }
}
