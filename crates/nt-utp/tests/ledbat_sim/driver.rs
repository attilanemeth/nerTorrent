use std::time::{Duration, Instant};

use bytes::Bytes;

use super::link::{Frame, Link, LinkConfig};
use super::reno::Reno;
use super::{MSS, SEND_BUFFER};
use crate::conn::{CloseReason, Connection, Event};
use crate::packet::{Packet, PacketType};
use crate::{Config, Time};

const IP_UDP_OVERHEAD: usize = 48;
const PAYLOAD_BLOCK: usize = 64 * MSS;

#[derive(Debug)]
pub(super) struct Sim {
    origin: Instant,
    pub now: Duration,
    pub sender_jump: Duration,
    pub stamps: [u32; 2],
    pub tcp: Option<Reno>,
    pub link: Link,
    config: Config,
    peers: [Option<Connection>; 2],
    payload: Bytes,
    pub offered: usize,
    submitted: usize,
    pub received: usize,
    pub close_when_submitted: bool,
    closed: [bool; 2],
    next_data_seq: u16,
    prev_data_stamp: Option<u32>,
    pub seq_wraps: usize,
    pub retried_max_seq: bool,
    pub stamp_wraps: usize,
    pub saw_delay_below_half: bool,
    pub saw_delay_above_half: bool,
    pub retransmits: usize,
}

impl Sim {
    pub fn new(origin: Instant, link: LinkConfig, initial_seq: u16, config: Config) -> Self {
        let payload = Bytes::from(
            (0..PAYLOAD_BLOCK)
                .map(|i| (i.wrapping_mul(97) ^ (i >> 8) ^ (i >> 15)) as u8)
                .collect::<Vec<_>>(),
        );
        let sender = Connection::connect(config.clone(), 17, initial_seq, origin);
        Self {
            origin,
            now: Duration::ZERO,
            sender_jump: Duration::ZERO,
            stamps: [100_000, 500_000],
            tcp: None,
            link: Link::new(link),
            config,
            peers: [Some(sender), None],
            payload,
            offered: usize::MAX,
            submitted: 0,
            received: 0,
            close_when_submitted: false,
            closed: [false; 2],
            next_data_seq: initial_seq.wrapping_add(1),
            prev_data_stamp: None,
            seq_wraps: 0,
            retried_max_seq: false,
            stamp_wraps: 0,
            saw_delay_below_half: false,
            saw_delay_above_half: false,
            retransmits: 0,
        }
    }

    pub fn config() -> Config {
        Config {
            max_payload_size: MSS,
            send_buffer_bytes: SEND_BUFFER,
            ..Config::default()
        }
    }

    pub fn in_flight(&self) -> usize {
        self.sender().send.in_flight
    }

    pub fn stop_offering(&mut self) {
        self.offered = self.submitted;
    }

    pub fn cwnd(&self) -> usize {
        self.sender().cc.cwnd()
    }

    pub fn estimate(&self) -> Duration {
        self.sender().cc.queue_delay().expect("no LEDBAT samples")
    }

    pub fn completed(&self) -> bool {
        self.closed == [true; 2]
    }

    fn sender(&self) -> &Connection {
        self.peers[0].as_ref().expect("sender was initialized")
    }

    pub fn tcp_received(&self) -> usize {
        self.tcp.as_ref().map_or(0, Reno::delivered)
    }

    fn time(&self, side: usize) -> Time {
        let jump = if side == 0 {
            self.sender_jump
        } else {
            Duration::ZERO
        };
        Time {
            now: self.origin + self.now + jump,
            timestamp_microseconds: self.stamps[side].wrapping_add(self.now.as_micros() as u32),
        }
    }

    fn next_event(&self) -> Option<Duration> {
        self.link
            .next_arrival()
            .into_iter()
            .chain(self.peers.iter().enumerate().filter_map(|(side, peer)| {
                let deadline = peer.as_ref()?.poll_timeout()?;
                let time = self.time(side).now;
                Some(self.now + deadline.saturating_duration_since(time))
            }))
            .min()
    }

    fn step(&mut self) {
        while let Some(frame) = self.link.pop_due(self.now) {
            match frame {
                Frame::Utp { to, datagram } => self.deliver(to, datagram),
                Frame::TcpData { seq, attempt } => self
                    .tcp
                    .as_mut()
                    .expect("TCP data without sender")
                    .receive(self.now, seq, attempt, &mut self.link),
                Frame::TcpAck { attempt } => self
                    .tcp
                    .as_mut()
                    .expect("TCP ACK without sender")
                    .ack(attempt),
                Frame::TcpLoss { seq, attempt } => self
                    .tcp
                    .as_mut()
                    .expect("TCP loss without sender")
                    .loss(seq, attempt),
            }
        }

        for side in 0..self.peers.len() {
            let time = self.time(side);
            let Some(mut peer) = self.peers[side].take() else {
                continue;
            };
            if peer
                .poll_timeout()
                .is_some_and(|deadline| deadline <= time.now)
            {
                peer.handle_timeout(time.now);
            }
            if side == 0 {
                self.fill(&mut peer);
            } else {
                self.read(&mut peer);
            }
            while let Some(event) = peer.poll_event() {
                if let Event::Closed { reason } = event {
                    assert_eq!(
                        reason,
                        CloseReason::Finished,
                        "at {:?}, side {side}, received {}",
                        self.now,
                        self.received
                    );
                    self.closed[side] = true;
                }
            }
            while let Some(tx) = peer.poll_transmit(time) {
                self.transmit(side, tx.datagram);
            }
            self.peers[side] = Some(peer);
        }
        if let Some(tcp) = &mut self.tcp {
            tcp.transmit(self.now, &mut self.link);
        }
    }

    pub fn run_until(&mut self, end: Duration) {
        loop {
            self.step();
            if self.completed() || self.now == end {
                break;
            }
            let next = self.next_event().map_or(end, |next| end.min(next));
            assert!(
                next > self.now,
                "simulation cannot advance at {:?}",
                self.now
            );
            self.now = next;
        }
    }

    pub fn finish(&mut self, end: Duration) {
        self.close_when_submitted = true;
        self.run_until(end);
        assert!(self.completed(), "FIN not acknowledged by {end:?}");
        assert_eq!(self.received, self.offered);
    }

    fn fill(&mut self, peer: &mut Connection) {
        while self.submitted < self.offered {
            let offset = self.submitted % self.payload.len();
            let size = (self.payload.len() - offset).min(self.offered - self.submitted);
            let accepted = peer.write(self.payload.slice(offset..offset + size));
            self.submitted += accepted;
            if accepted < size {
                break;
            }
        }
        if self.close_when_submitted && self.submitted == self.offered {
            peer.close();
        }
    }

    fn read(&mut self, peer: &mut Connection) {
        while let Some(bytes) = peer.read() {
            assert!(self.received + bytes.len() <= self.offered);
            let offset = self.received % self.payload.len();
            assert_eq!(
                &bytes[..],
                &self.payload[offset..offset + bytes.len()],
                "corrupt stream at offset {}",
                self.received
            );
            self.received += bytes.len();
        }
    }

    fn deliver(&mut self, to: usize, datagram: Bytes) {
        let time = self.time(to);
        if let Some(peer) = &mut self.peers[to] {
            peer.handle_datagram(datagram, time)
                .expect("valid simulated uTP datagram");
        } else {
            let syn = Packet::decode(&datagram).expect("valid SYN");
            self.peers[to] = Some(
                Connection::accept(self.config.clone(), syn, 113, time).expect("SYN accepted"),
            );
        }
    }

    fn transmit(&mut self, side: usize, datagram: Bytes) {
        let header = Packet::decode(&datagram).expect("valid transmit").header;
        let size = datagram.len() + IP_UDP_OVERHEAD;
        let is_data = header.packet_type == PacketType::Data;
        if side == 0 && is_data {
            if header.seq_nr == self.next_data_seq {
                self.seq_wraps += usize::from(header.seq_nr == 0);
                self.next_data_seq = self.next_data_seq.wrapping_add(1);
            } else {
                self.retransmits += 1;
                self.retried_max_seq |= header.seq_nr == u16::MAX;
            }
            let stamp = header.timestamp_microseconds;
            self.stamp_wraps += usize::from(
                self.prev_data_stamp
                    .is_some_and(|previous| stamp < previous),
            );
            self.prev_data_stamp = Some(stamp);
        } else if side == 1 && header.packet_type == PacketType::State {
            let delay = header.timestamp_difference_microseconds;
            self.saw_delay_below_half |= delay != 0 && delay < 1 << 31;
            self.saw_delay_above_half |= delay >= 1 << 31;
        }
        let frame = Frame::Utp {
            to: 1 - side,
            datagram,
        };
        if side == 0 {
            self.link.forward(self.now, size, is_data, frame);
        } else {
            self.link.reverse(self.now, size, frame);
        }
    }
}
