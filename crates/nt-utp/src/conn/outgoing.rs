use std::time::{Duration, Instant};

use bytes::Bytes;

use crate::Time;
use crate::packet::{Header, MIN_PROBE_PADDING, PacketType, SelectiveAck};

use super::{Ack, CloseReason, Connection, State, Transmit, backoff_factor};

impl Connection {
    /// Produces one ready datagram, prioritizing acknowledgments and retransmissions.
    pub fn poll_transmit(&mut self, time: Time) -> Option<Transmit> {
        self.poll_output(time, Header::encode_padded_datagram)
            .map(|datagram| Transmit { datagram })
    }

    /// Encodes one ready datagram into a reusable buffer.
    ///
    /// On success this replaces the buffer contents. If no datagram is ready,
    /// the buffer is untouched. Reserve [crate::pmtu::MAX_PAYLOAD_SIZE] plus
    /// [crate::packet::HEADER_LEN] bytes once to avoid output allocations.
    /// DATA payloads are copied once into the contiguous UDP datagram.
    /// Keep the encoded bytes until the send completes.
    pub fn poll_transmit_into(&mut self, time: Time, datagram: &mut Vec<u8>) -> bool {
        self.poll_output(time, |header, sack, payload, padding| {
            datagram.clear();
            header.write_datagram(datagram, sack, payload, padding);
        })
        .is_some()
    }

    pub(crate) fn poll_output<T>(
        &mut self,
        time: Time,
        encode: impl FnOnce(Header, Option<SelectiveAck<'_>>, &[u8], usize) -> T,
    ) -> Option<T> {
        if self.reset_pending {
            self.reset_pending = false;
            let header = self.prepare_header(PacketType::Reset, self.send.next_seq, time);
            return Some(encode(header, None, &[], 0));
        }
        if self.syn_pending {
            if self.handshake_expired(time.now) {
                return None;
            }
            self.syn_pending = false;
            let kind = if self.state == State::SynSent {
                self.rto_at = time.now.checked_add(self.retry_delay());
                PacketType::Syn
            } else {
                self.rto_at = if self.handshake_sent_at.is_none() {
                    self.state_retry_delay
                        .and_then(|delay| time.now.checked_add(delay))
                } else {
                    self.state_retry_delay = None;
                    None
                };
                PacketType::State
            };
            self.handshake_sent_at = Some(time.now);
            let header = self.prepare_header(kind, self.send.next_seq, time);
            return Some(self.encode_state(header, encode));
        }
        if self.ack.is_ready() {
            let header = self.prepare_header(PacketType::State, self.send.next_seq, time);
            return Some(self.encode_state(header, encode));
        }
        if matches!(
            self.state,
            State::SynSent | State::SynRecv | State::Closed | State::Reset
        ) {
            return None;
        }
        let credit = self
            .cc
            .cwnd()
            .saturating_sub(self.send.probe_padding)
            .min(self.peer_window);
        if let Some((kind, seq, payload, oldest)) = self.send.retransmit(time.now, credit) {
            if oldest {
                self.arm_rto(time.now);
            }
            let header = self.prepare_header(kind, seq, time);
            return Some(encode(header, None, &payload, 0));
        }

        // Lost packets go out before new data, as congestion credit returns.
        if self.state == State::Connected
            && self.send.has_sequence_space()
            && !self.send.has_pending()
        {
            let mss = self.max_payload_size();
            let congestion_credit = self.cc.cwnd().saturating_sub(self.send.probe_padding);
            let available = congestion_credit
                .min(self.peer_window)
                .saturating_sub(self.send.in_flight);
            if let Some(search) = &mut self.pmtu
                && self.send.probe_padding == 0
                && self.send.front_len() >= mss
                && let Some(size) = search.candidate(mss, time.now)
                && size <= congestion_credit
            {
                // Strip all padding on retry, even if the path no longer
                // carries the previously confirmed size.
                let payload_size = search.floor().min(size - MIN_PROBE_PADDING);
                if self.peer_window >= payload_size {
                    // Once the candidate fits the window, accumulate credit across
                    // partial ACKs instead of continually refilling it with normal DATA.
                    if size > congestion_credit.saturating_sub(self.send.in_flight) {
                        return None;
                    }
                    if let Some(payload) = self.send.take_payload(available, payload_size) {
                        search.sent();
                        return Some(self.transmit_new(
                            PacketType::Data,
                            payload,
                            time,
                            Some(size),
                            encode,
                        ));
                    }
                }
            }
            if let Some(payload) = self
                .send
                .take_payload(available.max(usize::from(self.probe_pending)), mss)
            {
                self.probe_pending = false;
                return Some(self.transmit_new(PacketType::Data, payload, time, None, encode));
            }
            if self.closing && !self.send.queued() {
                self.state = State::FinSent;
                return Some(self.transmit_new(PacketType::Fin, Bytes::new(), time, None, encode));
            }
        }
        if self.keepalive_pending {
            self.keepalive_pending = false;
            // This STATE also confirms a stateful responder's handshake.
            self.outgoing_confirmation = None;
            let header =
                self.prepare_header(PacketType::State, self.send.next_seq.wrapping_sub(1), time);
            return Some(encode(header, None, &[], 0));
        }
        None
    }

    fn transmit_new<T>(
        &mut self,
        kind: PacketType,
        payload: Bytes,
        time: Time,
        probe_size: Option<usize>,
        encode: impl FnOnce(Header, Option<SelectiveAck<'_>>, &[u8], usize) -> T,
    ) -> T {
        let header = self.prepare_header(kind, self.send.next_seq, time);
        let padding = probe_size.map_or(0, |size| size - payload.len());
        let datagram = encode(header, None, &payload, padding);
        self.send.track(kind, payload, time.now, probe_size);
        if self.rto_at.is_none() {
            self.arm_rto(time.now);
        }
        datagram
    }

    fn encode_state<T>(
        &self,
        header: Header,
        encode: impl FnOnce(Header, Option<SelectiveAck<'_>>, &[u8], usize) -> T,
    ) -> T {
        if header.packet_type != PacketType::State || !self.receive.has_gap() {
            return encode(header, None, &[], 0);
        }
        let mut mask = [0; 252];
        let mut length = self.receive.selective_ack(&mut mask);
        if self.pmtu.is_some() {
            // The two-byte extension header and SACK mask share the DATA budget.
            let mask_budget = self.max_payload_size().saturating_sub(2) / 4 * 4;
            length = length.min(mask_budget);
        }
        encode(header, SelectiveAck::new(&mask[..length]).ok(), &[], 0)
    }

    fn prepare_header(&mut self, kind: PacketType, seq: u16, time: Time) -> Header {
        self.last_send = time.now;
        self.keepalive_pending = false;
        self.advertised_window = self.receive.window();
        // Each outgoing header carries the cumulative ACK. Only gap-free ACKs
        // can be delayed, so piggybacking one does not suppress a SACK.
        let delay_reply = std::mem::replace(&mut self.ack, Ack::Idle)
            .sample()
            .unwrap_or(self.delay_reply);
        let connection_id = if kind == PacketType::Syn {
            self.recv_id
        } else {
            self.send_id
        };
        Header {
            packet_type: kind,
            connection_id,
            seq_nr: seq,
            ack_nr: self.receive.ack,
            wnd_size: self.advertised_window,
            timestamp_microseconds: time.timestamp_microseconds,
            timestamp_difference_microseconds: delay_reply,
        }
    }

    pub(super) fn arm_rto(&mut self, now: Instant) {
        self.rto_at = self
            .send
            .oldest()
            .filter(|packet| !packet.pending)
            .and_then(|_| now.checked_add(self.retry_delay()));
    }

    fn retry_delay(&self) -> Duration {
        let factor = backoff_factor(u32::from(self.retries));
        if self.state == State::SynSent {
            return self.config.connect_timeout.saturating_mul(factor);
        }
        let rto = self.rtt.rto();
        rto.saturating_mul(factor)
            .min(rto.max(Duration::from_secs(60)))
    }

    fn keepalive_at(&self) -> Option<Instant> {
        if self.state != State::Connected
            || self.keepalive_pending
            || self.config.keepalive_interval.is_zero()
        {
            return None;
        }
        self.last_send.checked_add(self.config.keepalive_interval)
    }

    fn persist_at(&self) -> Option<Instant> {
        if self.state != State::Connected
            || self.peer_window != 0
            || self.probe_pending
            || !self.send.queued()
            || self.send.oldest().is_some()
        {
            return None;
        }
        self.last_send.checked_add(self.rtt.rto())
    }

    /// Returns the earliest deadline, if the connection needs a timer.
    ///
    /// A terminal connection with pending output returns an immediate
    /// deadline until the driver polls that output.
    pub fn poll_timeout(&self) -> Option<Instant> {
        if self.terminal() {
            return [
                self.close_until,
                self.handshake_deadline,
                (self.reset_pending || self.ack.is_ready())
                    .then(|| self.last_recv.max(self.last_send)),
            ]
            .into_iter()
            .flatten()
            .min();
        }
        [
            self.last_recv.checked_add(self.config.idle_timeout),
            self.rto_at,
            self.handshake_deadline,
            self.ack.deadline(),
            self.keepalive_at(),
            self.persist_at(),
        ]
        .into_iter()
        .flatten()
        .min()
    }

    /// Services all deadlines that have expired at the supplied time.
    pub fn handle_timeout(&mut self, now: Instant) {
        self.service_timeout(now);
    }

    pub(crate) fn service_timeout(&mut self, now: Instant) -> bool {
        if self.terminal() {
            let linger_expired = self.close_until.is_some_and(|deadline| deadline <= now);
            if linger_expired {
                self.close_until = None;
            }
            let handshake_expired = self.handshake_expired(now);
            if handshake_expired {
                self.handshake_deadline = None;
            }
            let output_due = !self.terminal_output_reported
                && (self.reset_pending || self.ack.is_ready())
                && self.last_recv.max(self.last_send) <= now;
            self.terminal_output_reported |= output_due;
            return linger_expired || handshake_expired || output_due;
        }
        if now.saturating_duration_since(self.last_recv) >= self.config.idle_timeout
            || self.handshake_expired(now)
        {
            self.handshake_deadline = None;
            self.stop(State::Closed, CloseReason::TimedOut);
            return true;
        }
        let retransmit_due = self.rto_at.is_some_and(|deadline| deadline <= now);
        if retransmit_due {
            self.rto_at = None;
            if self.state == State::SynRecv {
                self.syn_pending = true;
                return true;
            }
            if let Some(size) = self.send.schedule_probe_timeout() {
                let mss = self.max_payload_size();
                if let Some(search) = &mut self.pmtu {
                    search.lost(size, mss, now);
                }
            } else {
                let flow_blocked = self.peer_window == 0 && self.state == State::Connected;
                let retries_exhausted = self.retries >= self.config.max_retries && !flow_blocked;
                if self.observe_data_timeout(now, retries_exhausted) {
                    return true;
                }
                if retries_exhausted {
                    self.stop(State::Closed, CloseReason::TimedOut);
                    return true;
                }
                self.retries = self.retries.saturating_add(1);
                if self.state == State::SynSent {
                    self.syn_pending = true;
                } else {
                    // A closed peer window explains the silence: probe with the oldest
                    // packet only and keep the congestion state.
                    if !flow_blocked {
                        self.cc.on_timeout();
                    }
                    if let Some(size) = self.send.schedule_timeout(!flow_blocked) {
                        let mss = self.max_payload_size();
                        if let Some(search) = &mut self.pmtu {
                            search.lost(usize::from(size.get()), mss, now);
                        }
                    }
                }
            }
        }
        let ack_due = self.ack.expire(now);
        let persist_due = self.persist_at().is_some_and(|deadline| deadline <= now);
        let keepalive_due = self.keepalive_at().is_some_and(|deadline| deadline <= now);
        self.probe_pending |= persist_due;
        self.keepalive_pending |= keepalive_due;
        retransmit_due || ack_due || persist_due || keepalive_due
    }
}
