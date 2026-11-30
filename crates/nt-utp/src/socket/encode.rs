use bytes::{Bytes, BytesMut};

use crate::packet::{HEADER_LEN, Header, SelectiveAck};

const SLAB_BYTES: usize = 64 * 1024;
// One active slab plus up to 1 MiB of slabs still referenced by callers.
const MAX_PARKED: usize = 16;

#[derive(Debug, Default)]
pub(super) struct Encoder {
    active: BytesMut,
    parked: Vec<BytesMut>,
    started: bool,
}

impl Encoder {
    pub(super) fn encode(
        &mut self,
        header: Header,
        sack: Option<SelectiveAck<'_>>,
        payload: &[u8],
        padding: usize,
    ) -> Bytes {
        let len =
            HEADER_LEN + sack.map_or(0, |mask| 2 + mask.as_bytes().len()) + payload.len() + padding;
        if !self.started {
            self.active = BytesMut::with_capacity(SLAB_BYTES);
            self.started = true;
        }
        if self.active.capacity() < len && !self.rotate() {
            return header.encode_padded_datagram(sack, payload, padding);
        }
        header.write_datagram(&mut self.active, sack, payload, padding);
        self.active.split().freeze()
    }

    fn rotate(&mut self) -> bool {
        // Reclaim requires exclusive ownership of the allocation. Every
        // datagram is a disjoint immutable prefix, possibly still queued.
        if self.active.try_reclaim(SLAB_BYTES) {
            return true;
        }
        let next = if let Some(index) = self
            .parked
            .iter_mut()
            .position(|slab| slab.try_reclaim(SLAB_BYTES))
        {
            self.parked.swap_remove(index)
        } else if self.parked.len() < MAX_PARKED {
            BytesMut::with_capacity(SLAB_BYTES)
        } else {
            return false;
        };
        self.parked.push(std::mem::replace(&mut self.active, next));
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::packet::{Packet, PacketType};
    use crate::pmtu::MAX_PAYLOAD_SIZE;

    #[test]
    fn held_datagrams_survive_pool_exhaustion_and_released_slabs_are_reused() {
        let mut encoder = Encoder::default();
        let header = Header {
            packet_type: PacketType::Data,
            connection_id: 1,
            timestamp_microseconds: 0,
            timestamp_difference_microseconds: 0,
            wnd_size: 0,
            seq_nr: 2,
            ack_nr: 3,
        };
        let per_slab = SLAB_BYTES / (MAX_PAYLOAD_SIZE + HEADER_LEN);
        let mut held = (0..(MAX_PARKED + 1) * per_slab)
            .map(|i| encoder.encode(header, None, &[i as u8; MAX_PAYLOAD_SIZE], 0))
            .collect::<Vec<_>>();
        assert_eq!(encoder.parked.len(), MAX_PARKED);
        let base = held[0].as_ptr();
        assert_eq!(
            held[1].as_ptr(),
            base.wrapping_add(MAX_PAYLOAD_SIZE + HEADER_LEN)
        );
        let fallback = encoder.encode(header, None, &[99; MAX_PAYLOAD_SIZE], 0);
        assert_eq!(encoder.parked.len(), MAX_PARKED);
        for (i, wire) in held.iter().enumerate() {
            assert_eq!(
                Packet::decode(wire).unwrap().payload,
                &[i as u8; MAX_PAYLOAD_SIZE]
            );
        }
        drop(held.drain(..per_slab));
        let reused = encoder.encode(header, None, &[80; MAX_PAYLOAD_SIZE], 0);
        assert_eq!(reused.as_ptr(), base);
        assert_eq!(
            Packet::decode(&reused).unwrap().payload,
            &[80; MAX_PAYLOAD_SIZE]
        );
        assert_eq!(
            Packet::decode(&fallback).unwrap().payload,
            &[99; MAX_PAYLOAD_SIZE]
        );
    }
}
