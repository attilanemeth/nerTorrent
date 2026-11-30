use std::collections::VecDeque;
use std::num::NonZeroU16;
use std::time::Instant;

use bytes::Bytes;

use crate::packet::{PacketType, SelectiveAck, seq_distance};
use crate::rtt::Rtt;

/// A 252-byte SACK can describe every possible position behind the first hole.
pub(super) const SEQUENCE_WINDOW: u16 = 252 * 8 + 1;
const LOSS_THRESHOLD: u8 = 3;

#[derive(Debug)]
pub(super) struct Sent {
    kind: PacketType,
    payload: Bytes,
    sent_at: Instant,
    pub(super) pending: bool,
    retransmitted: bool,
    fast_retransmitted: bool,
    probe_size: Option<NonZeroU16>,
    oversized_timeouts: u8,
}

#[derive(Debug, Default)]
pub(super) struct Acked {
    pub(super) bytes: usize,
    pub(super) progress: bool,
    pub(super) fin: bool,
    pub(super) loss: bool,
    pub(super) probe_acked: Option<NonZeroU16>,
    pub(super) probe_lost: Option<NonZeroU16>,
    latest_sent_at: Option<Instant>,
}

#[derive(Debug)]
pub(super) struct SendBuffer {
    queued: VecDeque<Bytes>,
    // Holes are packets already removed by SACK. Indices are relative to last_ack.
    sent: VecDeque<Option<Sent>>,
    pending: usize,
    pub(super) bytes: usize,
    /// Payload bytes of sent packets that are neither acknowledged nor marked for
    /// retransmission. A packet deemed lost leaves the pipe until it is sent again.
    pub(super) in_flight: usize,
    pub(super) probe_padding: usize,
    pub(super) last_ack: u16,
    pub(super) next_seq: u16,
    duplicates: u8,
}

impl SendBuffer {
    pub(super) fn new(seq: u16) -> Self {
        Self {
            queued: VecDeque::new(),
            sent: VecDeque::new(),
            pending: 0,
            bytes: 0,
            in_flight: 0,
            probe_padding: 0,
            last_ack: seq.wrapping_sub(1),
            next_seq: seq,
            duplicates: 0,
        }
    }

    pub(super) fn consume_syn(&mut self) {
        self.last_ack = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
    }

    pub(super) fn enqueue(&mut self, payload: Bytes) {
        self.bytes += payload.len();
        self.queued.push_back(payload);
    }

    pub(super) fn queued(&self) -> bool {
        !self.queued.is_empty()
    }

    pub(super) fn front_len(&self) -> usize {
        self.queued.front().map_or(0, Bytes::len)
    }

    pub(super) fn take_payload(&mut self, limit: usize, mss: usize) -> Option<Bytes> {
        let chunk = self.queued.front_mut()?;
        let size = chunk.len().min(mss);
        if limit == 0 || (self.in_flight > 0 && size > limit) {
            return None;
        }
        let data = chunk.split_to(size.min(limit));
        if chunk.is_empty() {
            self.queued.pop_front();
        }
        Some(data)
    }

    pub(super) fn has_sequence_space(&self) -> bool {
        self.sent.len() < usize::from(SEQUENCE_WINDOW)
    }

    pub(super) fn track(
        &mut self,
        kind: PacketType,
        payload: Bytes,
        now: Instant,
        probe_size: Option<usize>,
    ) {
        self.next_seq = self.next_seq.wrapping_add(1);
        self.in_flight += payload.len();
        if let Some(size) = probe_size {
            self.probe_padding = size - payload.len();
        }
        self.sent.push_back(Some(Sent {
            kind,
            payload,
            sent_at: now,
            pending: false,
            retransmitted: false,
            fast_retransmitted: false,
            probe_size: probe_size.and_then(|size| NonZeroU16::new(size as u16)),
            oversized_timeouts: 0,
        }));
    }

    pub(super) fn oldest(&self) -> Option<&Sent> {
        self.sent.iter().flatten().next()
    }

    pub(super) fn count_oversized_timeout(&mut self, floor: usize) -> Option<u8> {
        let packet = self.sent.iter_mut().flatten().next()?;
        if packet.payload.len() <= floor {
            return None;
        }
        packet.oversized_timeouts = packet.oversized_timeouts.saturating_add(1);
        Some(packet.oversized_timeouts)
    }

    pub(super) fn clear_probe(&mut self) {
        if self.probe_padding != 0 {
            for packet in self.sent.iter_mut().flatten() {
                if packet.probe_size.take().is_some() {
                    break;
                }
            }
            self.probe_padding = 0;
        }
    }

    pub(super) fn fits_payload_limit(&self, limit: usize) -> bool {
        self.sent
            .iter()
            .flatten()
            .all(|packet| packet.payload.len() <= limit)
    }

    pub(super) fn schedule_probe_timeout(&mut self) -> Option<usize> {
        let packet = self.sent.iter_mut().flatten().next()?;
        let was_pending = packet.pending;
        let size = retry_probe(packet)?;
        if !was_pending {
            self.pending += 1;
            self.in_flight -= packet.payload.len();
        }
        self.probe_padding = 0;
        Some(size)
    }

    pub(super) fn retry_probe_above(&mut self, ceiling: usize) -> bool {
        if self.probe_padding == 0 {
            return false;
        }
        for packet in self.sent.iter_mut().flatten() {
            if packet
                .probe_size
                .is_some_and(|size| usize::from(size.get()) > ceiling)
            {
                if !packet.pending {
                    self.pending += 1;
                    self.in_flight -= packet.payload.len();
                }
                retry_probe(packet);
                self.probe_padding = 0;
                return true;
            }
        }
        false
    }

    /// Marks every unacknowledged packet lost after a retransmission timeout.
    ///
    /// A timeout means the pipe drained: keeping later packets in flight would leave a
    /// one-MSS window with no credit, so each further hole would wait for its own timeout
    /// (one packet per RTO). As in TCP and libtorrent, all of them are resent under the
    /// collapsed congestion window instead.
    /// With `all` unset only the oldest packet is marked (a zero-window probe).
    ///
    /// Marked packets also count as fast-retransmitted, so a late or duplicate SACK
    /// cannot resend them a second time. A PMTU probe among them is resent without its
    /// padding, and its size is returned as lost: the unpadded copy must not confirm it.
    pub(super) fn schedule_timeout(&mut self, all: bool) -> Option<NonZeroU16> {
        let mut probe_lost = None;
        for packet in self.sent.iter_mut().flatten() {
            if !packet.pending {
                packet.pending = true;
                packet.fast_retransmitted = true;
                self.pending += 1;
                self.in_flight -= packet.payload.len();
                if let Some(size) = packet.probe_size.take() {
                    probe_lost = Some(size);
                    self.probe_padding = 0;
                }
            }
            if !all {
                break;
            }
        }
        probe_lost
    }

    pub(super) fn has_pending(&self) -> bool {
        self.pending != 0
    }

    /// Takes the next packet marked for retransmission. The oldest unacknowledged packet
    /// goes out at once; later ones only while they fit into `credit` (congestion and peer
    /// window) with the bytes in flight.
    pub(super) fn retransmit(
        &mut self,
        now: Instant,
        credit: usize,
    ) -> Option<(PacketType, u16, Bytes, bool)> {
        if self.pending == 0 {
            return None;
        }
        let mut oldest = true;
        for (index, slot) in self.sent.iter_mut().enumerate() {
            let Some(packet) = slot else {
                continue;
            };
            if packet.pending {
                let len = packet.payload.len();
                if !oldest && self.in_flight > 0 && self.in_flight + len > credit {
                    return None;
                }
                packet.sent_at = now;
                packet.pending = false;
                packet.retransmitted = true;
                self.pending -= 1;
                self.in_flight += len;
                let seq = self.last_ack.wrapping_add(1 + index as u16);
                return Some((packet.kind, seq, packet.payload.clone(), oldest));
            }
            oldest = false;
        }
        None
    }

    pub(super) fn valid_ack(&self, ack: u16) -> bool {
        self.ack_distance(ack) <= self.sent.len()
    }

    pub(super) fn acknowledge(
        &mut self,
        ack: u16,
        sack: Option<SelectiveAck<'_>>,
        duplicate: bool,
        now: Instant,
        rtt: &mut Rtt,
    ) -> Acked {
        let mut result = Acked::default();
        let distance = self.ack_distance(ack);
        if distance > self.sent.len() {
            return result;
        }

        if distance > 0 {
            self.last_ack = ack;
            self.duplicates = 0;
            result.progress = true;
            for packet in self.sent.drain(..distance).flatten() {
                if packet.pending {
                    self.pending -= 1;
                } else {
                    self.in_flight -= packet.payload.len();
                }
                record_ack(packet, &mut result);
            }
        } else if duplicate {
            self.duplicates = self.duplicates.saturating_add(1);
        }

        if let Some(sack) = sack {
            for seq in sack.sequences(ack) {
                let index = self.ack_distance(seq) - 1;
                if let Some(slot) = self.sent.get_mut(index)
                    && slot
                        .as_ref()
                        .is_some_and(|packet| packet.kind != PacketType::Fin)
                    && let Some(packet) = slot.take()
                {
                    if packet.pending {
                        self.pending -= 1;
                    } else {
                        self.in_flight -= packet.payload.len();
                    }
                    record_ack(packet, &mut result);
                }
            }

            // Count all SACKed packets above each hole, including ACKs from earlier masks.
            if let Some(highest) = self.sent.iter().rposition(Option::is_none) {
                let mut later_acked = 0;
                for slot in self.sent.range_mut(..=highest).rev() {
                    match slot {
                        None => later_acked += 1,
                        Some(packet) if later_acked >= usize::from(LOSS_THRESHOLD) => {
                            if schedule_fast(packet, &mut result) {
                                self.pending += 1;
                                self.in_flight -= packet.payload.len();
                            }
                        }
                        Some(_) => {}
                    }
                }
            }
        }

        if self.duplicates >= LOSS_THRESHOLD
            && let Some(Some(packet)) = self.sent.front_mut()
            && schedule_fast(packet, &mut result)
        {
            self.pending += 1;
            self.in_flight -= packet.payload.len();
        }

        if result.probe_acked.is_some() || result.probe_lost.is_some() {
            self.probe_padding = 0;
        }
        // Older packets may have waited for the newest one to trigger a
        // cumulative ACK. Apply one RTT sample from the freshest eligible send.
        if let Some(sent_at) = result.latest_sent_at {
            rtt.update(now.saturating_duration_since(sent_at));
        }
        self.bytes -= result.bytes;
        result
    }

    fn ack_distance(&self, ack: u16) -> usize {
        usize::from(seq_distance(self.last_ack, ack))
    }
}

fn record_ack(packet: Sent, result: &mut Acked) {
    if !packet.retransmitted {
        result.latest_sent_at = result.latest_sent_at.max(Some(packet.sent_at));
    }
    result.bytes += packet.payload.len();
    if packet.probe_size.is_some() {
        result.probe_acked = packet.probe_size;
    }
    result.fin |= packet.kind == PacketType::Fin;
    result.progress = true;
}

fn retry_probe(packet: &mut Sent) -> Option<usize> {
    let size = packet.probe_size.take()?;
    // Later ACKs can still report the original probe as missing while its
    // unpadded retry is in flight. A fresh timeout can still retry that DATA.
    packet.fast_retransmitted = true;
    packet.pending = true;
    Some(usize::from(size.get()))
}

fn schedule_fast(packet: &mut Sent, result: &mut Acked) -> bool {
    if packet.fast_retransmitted || packet.pending {
        return false;
    }
    packet.fast_retransmitted = true;
    packet.pending = true;
    if let Some(size) = packet.probe_size.take() {
        result.probe_lost = Some(size);
    } else {
        result.loss = true;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn sack_evidence_accumulates_across_reordered_masks() {
        let now = Instant::now();
        let mut send = SendBuffer::new(u16::MAX);
        let mut rtt = Rtt::default();
        for _ in 0..4 {
            let payload = Bytes::from_static(b"x");
            send.enqueue(payload.clone());
            assert!(send.take_payload(1, 1).is_some());
            send.track(PacketType::Data, payload, now, None);
        }

        for (mask, fast) in [(4, false), (2, false), (1, true)] {
            let bits = [mask, 0, 0, 0];
            let info = send.acknowledge(
                u16::MAX - 1,
                SelectiveAck::new(&bits).ok(),
                false,
                now + Duration::from_millis(20),
                &mut rtt,
            );
            assert_eq!(info.bytes, 1);
            assert_eq!(info.loss, fast);
        }
        // The lost packet leaves the pipe until it is resent.
        assert_eq!(send.in_flight, 0);
        assert_eq!(
            send.retransmit(now, usize::MAX)
                .map(|(kind, seq, _, _)| (kind, seq)),
            Some((PacketType::Data, u16::MAX))
        );
        assert_eq!(send.in_flight, 1);
        assert!(send.retransmit(now, usize::MAX).is_none());
    }

    #[test]
    fn a_full_sequence_window_handles_large_selective_acks()
    -> Result<(), crate::packet::PacketError> {
        let now = Instant::now();
        let first = u16::MAX - 4;
        let mut send = SendBuffer::new(first);
        let mut rtt = Rtt::default();
        send.enqueue(Bytes::from(vec![0; usize::from(SEQUENCE_WINDOW)]));
        while let Some(payload) = send.take_payload(1, 1) {
            assert!(send.has_sequence_space());
            send.track(PacketType::Data, payload, now, None);
        }
        assert!(!send.has_sequence_space());

        let mask = [0xff; 252];
        let ack_at = now + Duration::from_millis(20);
        let info = send.acknowledge(
            first.wrapping_sub(1),
            Some(SelectiveAck::new(&mask)?),
            false,
            ack_at,
            &mut rtt,
        );
        assert_eq!(info.bytes, usize::from(SEQUENCE_WINDOW) - 1);
        assert!(info.loss);
        assert_eq!(send.in_flight, 0);
        assert!(!send.has_sequence_space());
        assert_eq!(
            send.retransmit(ack_at, usize::MAX)
                .map(|(_, seq, _, _)| seq),
            Some(first)
        );
        assert_eq!(send.in_flight, 1);

        send.acknowledge(send.next_seq.wrapping_sub(1), None, false, ack_at, &mut rtt);
        assert!(send.has_sequence_space());
        assert_eq!(send.in_flight, 0);
        Ok(())
    }

    #[test]
    fn a_timeout_resend_is_not_fast_retransmitted_again_by_a_late_sack() {
        let now = Instant::now();
        let mut send = SendBuffer::new(1);
        let mut rtt = Rtt::default();
        for _ in 0..5 {
            send.enqueue(Bytes::from_static(b"x"));
            let payload = send.take_payload(1, 1).unwrap();
            send.track(PacketType::Data, payload, now, None);
        }
        assert_eq!(send.schedule_timeout(true), None);
        assert_eq!(send.in_flight, 0);
        for seq in 1..=5 {
            let resent = send.retransmit(now, usize::MAX).map(|(_, seq, _, _)| seq);
            assert_eq!(resent, Some(seq));
        }
        assert_eq!(send.in_flight, 5);
        // Packet 1 is acknowledged; 3-5 are SACKed (twice), so 2 sits under three SACKed
        // successors, but its timeout resend is still in flight.
        let bits = [0b111, 0, 0, 0];
        for _ in 0..2 {
            let info = send.acknowledge(1, SelectiveAck::new(&bits).ok(), false, now, &mut rtt);
            assert!(!info.loss);
        }
        assert!(send.retransmit(now, usize::MAX).is_none());
        assert_eq!(send.in_flight, 1);
    }

    #[test]
    fn cumulative_ack_samples_the_latest_packet_sent_once() {
        let now = Instant::now();
        let ms = Duration::from_millis;
        let mut send = SendBuffer::new(1);
        let mut rtt = Rtt::default();
        for at in [0, 4, 7] {
            send.enqueue(Bytes::from_static(b"abc"));
            let payload = send.take_payload(3, 3).unwrap();
            send.track(PacketType::Data, payload, now + ms(at), None);
        }
        send.sent[2].as_mut().unwrap().retransmitted = true;
        let acked = send.acknowledge(3, None, false, now + ms(10), &mut rtt);
        assert_eq!(acked.bytes, 9);
        assert_eq!(rtt.rtt(), Some(ms(6)));
    }
}
