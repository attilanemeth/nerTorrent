use std::time::Instant;

use bytes::Bytes;

use crate::Time;
use crate::packet::{Datagram, Header, Packet, PacketError, PacketType, seq_after, seq_distance};

use super::send::SEQUENCE_WINDOW;
use super::{CloseReason, Connection, ResetReason, State};

impl Connection {
    /// Handles borrowed wire bytes, copying only accepted DATA.
    pub fn handle_packet(&mut self, datagram: &[u8], time: Time) -> Result<(), PacketError> {
        let datagram = Datagram::decode(datagram)?;
        self.handle_decoded(datagram, time, |wire| {
            Bytes::copy_from_slice(wire.as_packet().payload)
        });
        Ok(())
    }

    /// Handles owned wire bytes, retaining ordinary DATA as a zero-copy slice.
    pub fn handle_datagram(&mut self, datagram: Bytes, time: Time) -> Result<(), PacketError> {
        self.handle_owned(Datagram::decode(datagram)?, time);
        Ok(())
    }

    pub(crate) fn handle_owned(&mut self, datagram: Datagram<Bytes>, time: Time) {
        self.handle_decoded(datagram, time, Datagram::into_payload);
    }

    fn handle_decoded<D: AsRef<[u8]>>(
        &mut self,
        datagram: Datagram<D>,
        time: Time,
        payload: impl FnOnce(Datagram<D>) -> Bytes,
    ) {
        let packet = datagram.as_packet();
        let header = packet.header;
        if !self.matches_id(header) {
            return;
        }
        if self.terminal() {
            if self.close_until.is_some()
                && header.packet_type == PacketType::Fin
                && header.seq_nr == self.receive.ack
            {
                self.record_arrival(header, time);
                self.terminal_output_reported &= self.ack.is_ready();
                self.ack.ready(self.delay_reply);
            }
            return;
        }
        if header.packet_type == PacketType::Reset {
            self.reset_reason = Some(ResetReason::PeerReset);
            self.stop(State::Reset, CloseReason::PeerReset);
            return;
        }

        let confirming = match self.state {
            State::SynSent => {
                if header.packet_type == PacketType::State {
                    self.complete_outgoing_handshake(header, time);
                }
                return;
            }
            State::SynRecv => {
                if self.handshake_expired(time.now) {
                    return;
                }
                if header.packet_type == PacketType::Syn {
                    if header.seq_nr == self.receive.ack
                        && (self.handshake_sent_at.is_none()
                            || self.state_retry_delay.is_some()
                            || self.holepunch_response)
                    {
                        self.receive_header(header, time);
                        self.syn_pending = true;
                    }
                    return;
                }
                if self.handshake_sent_at.is_none()
                    || !self.send.valid_ack(header.ack_nr)
                    || !self.valid_sequence(header)
                {
                    return;
                }
                self.connected();
                true
            }
            _ => false,
        };
        if header.packet_type == PacketType::Syn || !self.valid_sequence(header) {
            return;
        }

        self.record_arrival(header, time);
        let current_ack = self.send.valid_ack(header.ack_nr);
        if current_ack && let Some((seq, ack)) = self.outgoing_confirmation {
            if header.packet_type == PacketType::State
                && packet.selective_ack.is_none()
                && (header.seq_nr, header.ack_nr) == (seq, ack)
            {
                // The responder may still be waiting for our original confirmation.
                self.ack.ready(self.delay_reply);
            } else {
                self.outgoing_confirmation = None;
            }
        }
        let fresh_window = current_ack && self.fresh_window(header.timestamp_microseconds);
        let duplicate = fresh_window
            && header.packet_type == PacketType::State
            && packet.selective_ack.is_none()
            && header.wnd_size as usize == self.peer_window
            && seq_after(header.seq_nr, self.receive.ack);
        if fresh_window {
            self.update_peer_window(header);
        }
        if current_ack {
            self.handle_ack(packet, time.now, duplicate);
        }

        if matches!(header.packet_type, PacketType::Data | PacketType::Fin) {
            let was_readable = self.receive.readable();
            let was_finished = self.receive.finished();
            let in_order =
                header.seq_nr == self.receive.ack.wrapping_add(1) && !self.receive.has_gap();
            self.receive.receive(
                header.packet_type,
                header.seq_nr,
                packet.payload.len(),
                || payload(datagram),
            );
            if confirming
                || header.packet_type == PacketType::Fin
                || !in_order
                || self.receive.ack != header.seq_nr
                || self.receive.window() < self.receive_window_segment()
            {
                self.ack.ready(self.delay_reply);
            } else {
                self.ack.on_data(
                    time.now,
                    self.config.delayed_ack_timeout,
                    self.config
                        .delayed_ack_packets
                        .map_or(2, std::num::NonZeroU8::get),
                    self.delay_reply,
                );
            }
            self.events.readable |= self.receive.readable() && !was_readable;
            if !was_finished && self.receive.finished() {
                self.events.read_closed = true;
                self.close();
            }
        } else if header.seq_nr == self.receive.ack {
            // A STATE probe uses the last consumed sequence. Reply with a normal STATE.
            self.ack.ready(self.delay_reply);
        }

        if self.fin_acked && self.receive.finished() {
            let ack = self.ack;
            self.stop(State::Closed, CloseReason::Finished);
            self.ack = ack;
            self.close_until = time.now.checked_add(self.config.close_linger);
        }
    }

    fn matches_id(&self, header: Header) -> bool {
        match header.packet_type {
            PacketType::Syn => self.state == State::SynRecv && header.connection_id == self.send_id,
            PacketType::Reset => {
                header.connection_id == self.recv_id || header.connection_id == self.send_id
            }
            _ => header.connection_id == self.recv_id,
        }
    }

    fn valid_sequence(&self, header: Header) -> bool {
        let ahead = seq_distance(self.receive.ack, header.seq_nr);
        let behind = seq_distance(header.seq_nr, self.receive.ack);
        ahead <= SEQUENCE_WINDOW + 1 || behind <= SEQUENCE_WINDOW
    }

    fn complete_outgoing_handshake(&mut self, header: Header, time: Time) {
        let Some(sent_at) = self.handshake_sent_at else {
            return;
        };
        if header.ack_nr != self.send.next_seq {
            return;
        }
        if self.retries == 0 {
            self.rtt.update(time.now.saturating_duration_since(sent_at));
        }
        self.send.consume_syn();
        // Implementations including libutp and libtorrent use the first DATA
        // sequence in the handshake STATE without consuming it.
        self.receive.ack = header.seq_nr.wrapping_sub(1);
        self.receive_header(header, time);
        if header.timestamp_difference_microseconds != 0 {
            self.cc
                .observe_delay(time.now, header.timestamp_difference_microseconds);
        }
        self.connected();
        self.outgoing_confirmation = Some((header.seq_nr, header.ack_nr));
        self.retries = 0;
        self.ack.ready(self.delay_reply);
    }

    fn connected(&mut self) {
        self.state = State::Connected;
        self.syn_pending = false;
        self.handshake_deadline = None;
        self.state_retry_delay = None;
        self.rto_at = None;
        self.events.connected = true;
        self.events.writable = !self.closing && self.send.bytes < self.config.send_buffer_bytes;
    }

    pub(super) fn receive_header(&mut self, header: Header, time: Time) {
        self.record_arrival(header, time);
        self.update_peer_window(header);
    }

    fn record_arrival(&mut self, header: Header, time: Time) {
        self.last_recv = time.now;
        self.delay_reply = time
            .timestamp_microseconds
            .wrapping_sub(header.timestamp_microseconds);
    }

    fn fresh_window(&self, stamp: u32) -> bool {
        self.window_stamp
            .is_none_or(|previous| (stamp.wrapping_sub(previous) as i32) >= 0)
    }

    fn update_peer_window(&mut self, header: Header) {
        self.peer_window = header.wnd_size as usize;
        self.window_stamp = Some(header.timestamp_microseconds);
        if self.peer_window > 0 {
            self.probe_pending = false;
        }
    }

    fn handle_ack(&mut self, packet: Packet<'_>, now: Instant, duplicate: bool) {
        let header = packet.header;
        let flight = self.send.in_flight + self.send.probe_padding;
        let cwnd = self.cc.cwnd();
        let info = self.send.acknowledge(
            header.ack_nr,
            packet.selective_ack,
            duplicate,
            now,
            &mut self.rtt,
        );
        if self
            .loss_until
            .is_some_and(|seq| !seq_after(seq, self.send.last_ack))
        {
            self.loss_until = None;
        }
        let congestion_loss = info.loss && self.loss_until.is_none();
        if congestion_loss {
            self.cc.on_loss();
            self.loss_until = Some(self.send.next_seq.wrapping_sub(1));
        }

        let delay = header.timestamp_difference_microseconds;
        if delay != 0 && info.progress {
            self.cc.observe_delay(now, delay);
        }
        if delay != 0 && info.bytes > 0 && !congestion_loss {
            let window_limited = self.peer_window.saturating_add(info.bytes) >= cwnd
                && (flight >= cwnd
                    || (self.send.queued()
                        && flight.saturating_add(self.config.max_payload_size) > cwnd));
            self.cc.on_ack(
                now,
                self.rtt.rtt().unwrap_or_else(|| self.rtt.rto()),
                info.bytes,
                window_limited,
            );
        }

        if info.progress {
            self.retries = 0;
        }
        if info.progress || info.probe_lost.is_some() {
            self.arm_rto(now);
        }
        let mss = self.max_payload_size();
        if let Some(search) = &mut self.pmtu {
            if let Some(size) = info.probe_lost {
                search.lost(usize::from(size.get()), mss, now);
            }
            if let Some(size) = info
                .probe_acked
                .and_then(|size| search.acked(usize::from(size.get()), now))
            {
                self.update_payload_size(size);
            }
        }
        self.fin_acked |= info.fin;
        if self.write_blocked && info.bytes > 0 && !self.closing {
            self.write_blocked = false;
            self.events.writable = true;
        }
    }
}
