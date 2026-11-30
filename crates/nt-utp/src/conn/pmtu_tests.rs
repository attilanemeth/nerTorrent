use std::collections::VecDeque;
use std::time::{Duration, Instant};

use bytes::Bytes;
use proptest::prelude::*;

use crate::packet::{HEADER_LEN, Packet};
use crate::pmtu::{MAX_PAYLOAD_SIZE, SAFE_PAYLOAD_SIZE};

use super::*;

const LEGACY_UDP_LIMIT: usize = 1500;
const STEP: Duration = Duration::from_millis(1);

struct Link {
    start: Instant,
    now: Instant,
    sender: Connection,
    receiver: Connection,
}

impl Link {
    fn new(config: PmtuConfig) -> Self {
        let sender_config = Config {
            initial_cwnd_mss: 16,
            max_retries: 0,
            ..Config::default()
        };
        Self::with_sender_config(config, sender_config)
    }

    fn with_sender_config(config: PmtuConfig, sender_config: Config) -> Self {
        let start = Instant::now();
        let mut sender = Connection::connect(sender_config, 1, u16::MAX, start);
        sender.set_pmtu_discovery(config);
        Self::connect(sender, start, start)
    }

    fn connect(mut sender: Connection, start: Instant, now: Instant) -> Self {
        let syn = sender.poll_transmit(Self::at(start, now)).unwrap();
        let now = now + STEP;
        let time = Self::at(start, now);
        let mut receiver = Connection::accept(
            Config::default(),
            Packet::decode(&syn.datagram).unwrap(),
            20,
            time,
        )
        .unwrap();
        let reply = receiver.poll_transmit(time).unwrap();
        let mut link = Self {
            start,
            now,
            sender,
            receiver,
        };
        let time = link.wait_for_arrival();
        link.sender.handle_datagram(reply.datagram, time).unwrap();
        let confirm = link.send();
        link.deliver(confirm);
        link
    }

    fn at(start: Instant, now: Instant) -> Time {
        Time {
            now,
            timestamp_microseconds: now.duration_since(start).as_micros() as u32 + 1,
        }
    }

    fn step(&mut self) -> Time {
        self.step_to(self.now + STEP)
    }

    fn time(&self) -> Time {
        Self::at(self.start, self.now)
    }

    fn next_timeout(&self) -> Option<Instant> {
        self.sender
            .poll_timeout()
            .into_iter()
            .chain(self.receiver.poll_timeout())
            .min()
    }

    // A scripted action or datagram arrival can advance the clock only as far
    // as the next timer on either endpoint.
    fn step_to(&mut self, until: Instant) -> Time {
        let deadline = self.next_timeout().filter(|&deadline| deadline <= until);
        self.now = deadline.unwrap_or(until).max(self.now);
        if deadline.is_some() {
            self.sender.handle_timeout(self.now);
            self.receiver.handle_timeout(self.now);
        }
        self.time()
    }

    fn wait_idle(&mut self, duration: Duration) {
        assert_eq!(self.sender.send.bytes, 0);
        assert_eq!(self.receiver.send.bytes, 0);
        let until = self.now + duration;
        while self.now < until {
            let time = self.step_to(until);
            loop {
                let forward = self.sender.poll_transmit(time);
                let reverse = self.receiver.poll_transmit(time);
                if forward.is_none() && reverse.is_none() {
                    break;
                }
                if let Some(tx) = forward {
                    self.receiver.handle_datagram(tx.datagram, time).unwrap();
                }
                if let Some(tx) = reverse {
                    self.sender.handle_datagram(tx.datagram, time).unwrap();
                }
            }
        }
    }

    fn send(&mut self) -> Bytes {
        let time = self.step();
        self.sender.poll_transmit(time).unwrap().datagram
    }

    fn deliver(&mut self, datagram: Bytes) {
        let time = self.wait_for_arrival();
        self.receiver.handle_datagram(datagram, time).unwrap();
    }

    fn ack(&mut self) {
        let ack = self.take_ack();
        let time = self.wait_for_arrival();
        self.sender.handle_datagram(ack, time).unwrap();
    }

    fn wait_for_arrival(&mut self) -> Time {
        let arrival = self.now + STEP;
        while self.now < arrival {
            self.step_waiting_for_ack(arrival);
        }
        self.time()
    }

    fn take_ack(&mut self) -> Bytes {
        assert!(self.receiver.ack.is_ready() || self.receiver.ack.deadline().is_some());
        loop {
            if let Some(ack) = self.receiver.poll_transmit(self.time()) {
                return ack.datagram;
            }
            self.step_waiting_for_ack(self.next_timeout().unwrap());
        }
    }

    fn step_waiting_for_ack(&mut self, until: Instant) {
        let sender_deadline = self.sender.poll_timeout();
        let time = self.step_to(until);
        if sender_deadline.is_some_and(|deadline| deadline <= time.now) {
            // Poll before the ACK can clear a queued retransmission. Match
            // DATA by sequence so an unpadded probe retry also fails here.
            let mut retransmissions = 0;
            loop {
                let next_seq = self.sender.send.next_seq;
                let Some(tx) = self.sender.poll_transmit(time) else {
                    break;
                };
                let header = Packet::decode(&tx.datagram).unwrap().header;
                retransmissions += usize::from(
                    header.packet_type == PacketType::Data && header.seq_nr != next_seq,
                );
                self.receiver.handle_datagram(tx.datagram, time).unwrap();
            }
            assert_eq!(retransmissions, 0, "DATA retransmitted before its ACK");
        }
    }

    fn expire_rto(&mut self) {
        let deadline = self.sender.rto_at.unwrap();
        // The loss tests inspect the sender before polling the retry.
        while self.step_to(deadline).now < deadline {}
    }
}

#[test]
fn discovery_reaches_the_ceiling_while_refilling_the_default_window() {
    let mut link = Link::with_sender_config(PmtuConfig::new(MAX_PAYLOAD_SIZE), Config::default());
    let input = Bytes::from((0..256 * 1024).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    assert_eq!(link.sender.write(input.clone()), input.len());
    assert!(link.sender.cc.cwnd() < MAX_PAYLOAD_SIZE);

    let mut flight = VecDeque::new();
    let mut received = 0;
    let mut probed = false;
    while received < input.len() {
        let time = link.step();
        while let Some(tx) = link.sender.poll_transmit(time) {
            if tx.datagram[1] != 0 {
                assert!(!flight.is_empty(), "probe waited for a drained pipeline");
                assert_eq!(tx.datagram.len(), HEADER_LEN + MAX_PAYLOAD_SIZE);
                probed = true;
            }
            assert!(
                link.sender.send.in_flight + link.sender.send.probe_padding
                    <= link.sender.cc.cwnd()
            );
            flight.push_back(tx.datagram);
        }
        assert!(!flight.is_empty(), "perfect link stalled");
        // ACK only part of the pipeline, as with delayed ACKs on a bulk stream.
        for _ in 0..flight.len().min(3) {
            link.deliver(flight.pop_front().unwrap());
            let part = link.receiver.read().unwrap();
            assert_eq!(part, input.slice(received..received + part.len()));
            received += part.len();
        }
        link.ack();
    }
    assert!(probed);
    assert_eq!(link.sender.max_payload_size(), MAX_PAYLOAD_SIZE);
}

#[test]
fn ack_confirms_larger_packets_and_the_send_buffer_is_reused() {
    let mut link = Link::new(PmtuConfig::new(MAX_PAYLOAD_SIZE));
    let data = Bytes::from(vec![7; 3 * MAX_PAYLOAD_SIZE]);
    assert_eq!(link.sender.max_payload_size(), SAFE_PAYLOAD_SIZE);
    assert_eq!(link.sender.write(data.clone()), data.len());

    let mut wire = Vec::with_capacity(MAX_PAYLOAD_SIZE + HEADER_LEN);
    let buffer = wire.as_ptr();
    let time = link.step();
    assert!(link.sender.poll_transmit_into(time, &mut wire));
    assert_eq!(wire.as_ptr(), buffer);
    assert_eq!(wire.len(), MAX_PAYLOAD_SIZE + HEADER_LEN);
    assert_ne!(wire[1], 0);
    assert_eq!(
        Packet::decode(&wire).unwrap().payload,
        &data[..SAFE_PAYLOAD_SIZE]
    );
    assert_eq!(link.sender.max_payload_size(), SAFE_PAYLOAD_SIZE);
    link.deliver(Bytes::copy_from_slice(&wire));
    assert_eq!(
        link.receiver.read().unwrap(),
        data.slice(..SAFE_PAYLOAD_SIZE)
    );
    link.ack();

    assert_eq!(link.sender.max_payload_size(), MAX_PAYLOAD_SIZE);
    let time = link.step();
    assert!(link.sender.poll_transmit_into(time, &mut wire));
    assert_eq!(wire.as_ptr(), buffer);
    assert_eq!(wire[1], 0);
    assert_eq!(
        Packet::decode(&wire).unwrap().payload.len(),
        MAX_PAYLOAD_SIZE
    );
    let time = link.step();
    assert!(!link.sender.poll_transmit_into(time, &mut wire));
    assert_eq!(wire.len(), MAX_PAYLOAD_SIZE + HEADER_LEN);
}

#[test]
fn a_delivered_probe_is_not_retransmitted_before_its_ack_with_a_short_rto() {
    let rto = Duration::from_millis(8);
    let keepalive = Duration::from_micros(6_500);
    let config = PmtuConfig::from_link_mtu(1500, 40).unwrap();
    let mut link = Link::with_sender_config(
        config,
        Config {
            min_timeout: rto,
            keepalive_interval: keepalive,
            ..Config::default()
        },
    );
    assert_eq!(
        link.sender.write(Bytes::from(vec![7; SAFE_PAYLOAD_SIZE])),
        SAFE_PAYLOAD_SIZE
    );
    let probe = link.send();
    assert_ne!(probe[1], 0);
    let sent = link.now;
    link.deliver(probe);
    let ack_at = link.receiver.poll_timeout().unwrap();
    assert_eq!(link.sender.poll_timeout(), Some(sent + keepalive));
    assert_eq!(link.sender.rto_at, Some(sent + rto));
    assert!(ack_at < sent + keepalive && sent + keepalive < ack_at + STEP);
    assert!(ack_at + STEP < sent + rto);

    link.ack();

    assert_eq!(
        link.sender.last_send,
        sent + keepalive,
        "sender keepalive was skipped while the ACK was in flight"
    );
    assert_eq!(link.now, ack_at + STEP);
    assert!(link.sender.rto_at.is_none());
    assert_eq!(link.sender.max_payload_size(), config.max_payload_size);
}

#[test]
fn probe_timeout_does_not_back_off_or_confirm_an_unpadded_retry() {
    for delivered in [false, true] {
        let mut link = Link::new(PmtuConfig::from_link_mtu(1500, 40).unwrap());
        link.sender.write(Bytes::from(vec![7; 8192]));
        let cwnd = link.sender.cc.cwnd();
        let probe = link.send();
        let original = Packet::decode(&probe).unwrap();
        assert_eq!(probe.len(), 1500 - 40 - 8);
        if delivered {
            link.deliver(probe.clone());
            let _lost_ack = link.take_ack();
        }

        link.expire_rto();
        assert_eq!(link.sender.state(), State::Connected);
        assert_eq!(link.sender.cc.cwnd(), cwnd);
        assert_eq!(link.sender.retries, 0);
        let retry = link.send();
        let fallback = Packet::decode(&retry).unwrap();
        assert_eq!(fallback.header.seq_nr, original.header.seq_nr);
        assert_eq!(fallback.payload, original.payload);
        assert_eq!(retry.len(), HEADER_LEN + SAFE_PAYLOAD_SIZE);
        link.deliver(retry);
        assert_eq!(link.receiver.read().unwrap().len(), SAFE_PAYLOAD_SIZE);
        assert!(link.receiver.read().is_none());
        link.ack();
        assert_eq!(link.sender.max_payload_size(), SAFE_PAYLOAD_SIZE);
        let smaller_probe = link.send();
        assert_ne!(smaller_probe[1], 0);
        assert!(smaller_probe.len() < probe.len());
    }
}

#[test]
fn message_size_feedback_retries_probe_data_before_the_original_timeout() {
    let config = PmtuConfig::from_link_mtu(1500, 40).unwrap();
    let mut link = Link::new(config);
    // Leave earlier DATA outstanding so the rejected probe is not the oldest packet.
    link.sender.write(Bytes::from_static(b"prefix"));
    let first = link.send();
    link.sender
        .write(Bytes::from(vec![7; 4 * SAFE_PAYLOAD_SIZE]));
    let probe = link.send();
    let original = Packet::decode(&probe).unwrap();
    assert_eq!(probe.len(), config.max_payload_size + HEADER_LEN);
    let original_rto = link.sender.rto_at.unwrap();

    assert!(link.sender.on_packet_too_large(probe.len(), link.now));
    assert_eq!(
        link.sender.pmtu.as_ref().unwrap().ceiling(),
        config.max_payload_size - 1
    );
    let retry = link.sender.poll_transmit(link.time()).unwrap().datagram;
    let packet = Packet::decode(&retry).unwrap();
    assert_eq!(packet.header.seq_nr, original.header.seq_nr);
    assert_eq!(packet.payload, original.payload);
    assert_eq!(retry.len(), HEADER_LEN + SAFE_PAYLOAD_SIZE);
    assert_eq!(link.sender.rto_at, Some(original_rto));

    let smaller = link.sender.poll_transmit(link.time()).unwrap().datagram;
    assert_ne!(smaller[1], 0);
    assert!((retry.len() + 1..probe.len()).contains(&smaller.len()));
    link.deliver(first);
    link.deliver(retry);
    link.ack();
    assert_eq!(link.sender.max_payload_size(), SAFE_PAYLOAD_SIZE);
    assert!(link.now < original_rto);
}

#[test]
fn repeated_message_size_feedback_at_confirmed_size_falls_back() {
    let config = PmtuConfig::from_link_mtu(1500, 40).unwrap();
    let mut link = Link::new(config);
    link.sender.write(Bytes::from(vec![7; SAFE_PAYLOAD_SIZE]));
    let probe = link.send();
    link.deliver(probe);
    link.ack();
    assert_eq!(link.sender.max_payload_size(), config.max_payload_size);

    let size = config.max_payload_size + HEADER_LEN;
    assert!(!link.sender.on_packet_too_large(size, link.now));
    assert_eq!(link.sender.max_payload_size(), config.max_payload_size);
    assert!(link.sender.on_packet_too_large(size, link.now));
    assert_eq!(link.sender.max_payload_size(), SAFE_PAYLOAD_SIZE);
    assert_eq!(link.sender.state(), State::Connected);
    assert_eq!(
        link.sender.pmtu.as_ref().unwrap().ceiling(),
        SAFE_PAYLOAD_SIZE
    );
    assert!(!link.sender.on_packet_too_large(size, link.now));
    assert_eq!(
        link.sender.pmtu.as_ref().unwrap().ceiling(),
        SAFE_PAYLOAD_SIZE
    );

    link.wait_idle(Duration::from_secs(60));
    link.sender.write(Bytes::from(vec![7; SAFE_PAYLOAD_SIZE]));
    assert!(
        link.send().len() < size,
        "reprobing respects the rejected size"
    );
}

#[test]
fn rejected_sequenced_data_resets_with_a_smaller_retry_ceiling() {
    let config = PmtuConfig::from_link_mtu(1500, 40).unwrap();
    let mut link = Link::new(config);
    link.sender
        .write(Bytes::from(vec![7; 3 * SAFE_PAYLOAD_SIZE]));
    let probe = link.send();
    link.deliver(probe);
    link.ack();
    let data = link.send();
    assert_eq!(data.len(), config.max_payload_size + HEADER_LEN);
    let rto = link.sender.rto_at.unwrap();
    assert!(!link.sender.on_packet_too_large(data.len(), link.now));
    assert!(link.sender.on_packet_too_large(data.len(), link.now));
    assert_eq!(link.sender.reset_reason(), Some(ResetReason::PmtuBlackHole));
    assert_eq!(
        link.sender.pmtu_retry_config(),
        Some(PmtuConfig::new(config.max_payload_size - 1))
    );
    assert_eq!(
        Packet::decode(&link.send()).unwrap().header.packet_type,
        PacketType::Reset
    );
    assert!(link.now < rto);
}

#[test]
fn a_probe_retries_at_the_floor_after_confirmed_capacity_disappears() {
    let mut link = Link::new(PmtuConfig::new(MAX_PAYLOAD_SIZE));
    link.sender
        .write(Bytes::from(vec![7; 2 * SAFE_PAYLOAD_SIZE]));
    let jumbo = link.send();
    assert!(jumbo.len() > LEGACY_UDP_LIMIT);
    link.expire_rto();
    let retry = link.send();
    link.deliver(retry);
    link.ack();

    let standard_probe = link.send();
    let standard_size = standard_probe.len() - HEADER_LEN;
    assert!(standard_size > SAFE_PAYLOAD_SIZE);
    link.deliver(standard_probe);
    link.ack();
    assert_eq!(link.sender.max_payload_size(), standard_size);

    link.wait_idle(Duration::from_secs(60));
    link.sender
        .write(Bytes::from(vec![7; 6 * SAFE_PAYLOAD_SIZE]));
    let probe = link.send();
    let original = Packet::decode(&probe).unwrap();
    assert!(probe.len() > standard_size + HEADER_LEN);
    link.expire_rto();
    let retry = link.send();
    let packet = Packet::decode(&retry).unwrap();
    assert_eq!(retry.len(), SAFE_PAYLOAD_SIZE + HEADER_LEN);
    assert_eq!(packet.header.seq_nr, original.header.seq_nr);
    assert_eq!(packet.payload, original.payload);
    link.deliver(retry);
    link.ack();
    assert_eq!(link.sender.max_payload_size(), standard_size);
    assert_eq!(link.sender.state(), State::Connected);
}

#[test]
fn selective_acks_resend_a_missing_probe_without_a_congestion_cut() {
    let mut link = Link::new(PmtuConfig::from_link_mtu(1500, 40).unwrap());
    link.sender.write(Bytes::from(vec![7; 8192]));
    let cwnd = link.sender.cc.cwnd();
    let dropped = link.send();
    for _ in 0..3 {
        let data = link.send();
        assert_eq!(data[1], 0);
        link.deliver(data);
    }
    assert!(link.receiver.read().is_none());
    link.ack();
    assert_eq!(link.sender.cc.cwnd(), cwnd);
    assert!(link.sender.rto_at.is_none());
    let retry = link.send();
    assert_eq!(retry[1], 0);
    let probe = Packet::decode(&dropped).unwrap();
    let fallback = Packet::decode(&retry).unwrap();
    assert_eq!(probe.header.seq_nr, fallback.header.seq_nr);
    assert_eq!(probe.payload, fallback.payload);
    link.deliver(retry);
    for _ in 0..4 {
        assert_eq!(link.receiver.read().unwrap().len(), SAFE_PAYLOAD_SIZE);
    }
    link.ack();
    assert_eq!(link.sender.max_payload_size(), SAFE_PAYLOAD_SIZE);
}

#[test]
fn delayed_selective_ack_leaves_the_unpadded_probe_retry_in_flight() {
    let mut link = Link::new(PmtuConfig::from_link_mtu(1500, 40).unwrap());
    let input = Bytes::from(vec![7; 4 * SAFE_PAYLOAD_SIZE]);
    assert_eq!(link.sender.write(input.clone()), input.len());
    let probe = link.send();
    for _ in 0..3 {
        let later = link.send();
        link.deliver(later);
    }
    let time = link.step();
    let delayed_sack = link.receiver.poll_transmit(time).unwrap().datagram;
    assert!(
        Packet::decode(&delayed_sack)
            .unwrap()
            .selective_ack
            .is_some()
    );

    let cwnd = link.sender.cc.cwnd();
    link.expire_rto();
    let retry = link.send();
    assert_eq!(retry[1], 0);
    assert_eq!(
        Packet::decode(&retry).unwrap().header.seq_nr,
        Packet::decode(&probe).unwrap().header.seq_nr
    );
    let time = link.step();
    link.sender.handle_datagram(delayed_sack, time).unwrap();
    assert!(link.sender.cc.cwnd() >= cwnd);
    assert_eq!(link.sender.retries, 0);
    assert!(link.sender.rto_at.is_some());
    assert!(link.sender.poll_transmit(time).is_none());
    link.deliver(retry);
    for chunk in input.chunks(SAFE_PAYLOAD_SIZE) {
        assert_eq!(link.receiver.read().unwrap().as_ref(), chunk);
    }
    link.ack();
    assert_eq!(link.sender.max_payload_size(), SAFE_PAYLOAD_SIZE);
}

#[test]
fn discovery_obeys_the_link_mtu_for_ipv4_and_ipv6() {
    for (link_mtu, ip_header_bytes) in [(1500, 20), (1492, 40), (1280, 40), (576, 60)] {
        let config = PmtuConfig::from_link_mtu(link_mtu, ip_header_bytes).unwrap();
        let udp_limit = link_mtu - ip_header_bytes - 8;
        let mut link = Link::with_sender_config(config, Config::default());
        let input = Bytes::from(vec![7; 16 * 1024]);
        assert_eq!(link.sender.write(input.clone()), input.len());
        let mut received = 0;
        let mut largest = 0;
        while received < input.len() {
            let datagram = link.send();
            assert!(datagram.len() <= udp_limit);
            largest = largest.max(datagram.len());
            link.deliver(datagram);
            received += link.receiver.read().unwrap().len();
            link.ack();
        }
        assert_eq!(received, input.len());
        assert_eq!(largest, udp_limit);
        assert_eq!(link.sender.max_payload_size(), udp_limit - HEADER_LEN);
    }
}

#[test]
fn a_link_mtu_that_cannot_carry_data_is_rejected() {
    let overhead = 40 + 8 + HEADER_LEN;
    assert_eq!(PmtuConfig::from_link_mtu(overhead - 1, 40), None);
    assert_eq!(PmtuConfig::from_link_mtu(overhead, 40), None);
    assert_eq!(
        PmtuConfig::from_link_mtu(overhead + 1, 40),
        Some(PmtuConfig::new(1))
    );
}

#[test]
fn smaller_link_ceiling_cannot_be_confirmed_by_an_old_probe_ack() {
    let mut link = Link::new(PmtuConfig::new(MAX_PAYLOAD_SIZE));
    link.sender
        .write(Bytes::from(vec![7; 8 * SAFE_PAYLOAD_SIZE]));
    let old_probe = link.send();
    assert_eq!(old_probe.len(), HEADER_LEN + MAX_PAYLOAD_SIZE);

    let config = PmtuConfig::from_link_mtu(1500, 40).unwrap();
    link.sender.set_pmtu_discovery(config);
    let data = link.send();
    assert_eq!(data[1], 0);
    link.deliver(old_probe);
    link.ack();
    assert_eq!(link.sender.max_payload_size(), SAFE_PAYLOAD_SIZE);

    let bounded_probe = link.send();
    assert_ne!(bounded_probe[1], 0);
    assert_eq!(bounded_probe.len() + 40 + 8, 1500);
    link.deliver(data);
    link.deliver(bounded_probe);
    link.ack();
    assert_eq!(link.sender.max_payload_size(), config.max_payload_size);
}

#[test]
fn shrinking_the_link_ceiling_aborts_a_stream_with_oversize_data_in_flight() {
    let mut link = Link::new(PmtuConfig::new(MAX_PAYLOAD_SIZE));
    link.sender
        .write(Bytes::from(vec![7; 3 * MAX_PAYLOAD_SIZE]));
    let large_probe = link.send();
    link.deliver(large_probe);
    link.ack();
    let large_data = link.send();
    assert_eq!(
        Packet::decode(&large_data).unwrap().payload.len(),
        MAX_PAYLOAD_SIZE
    );

    link.sender
        .set_pmtu_discovery(PmtuConfig::from_link_mtu(1500, 40).unwrap());
    assert_eq!(link.sender.state(), State::Reset);
    let reset = link.send();
    assert_eq!(reset.len(), HEADER_LEN);
    assert_eq!(
        Packet::decode(&reset).unwrap().header.packet_type,
        PacketType::Reset
    );
    let time = link.step();
    assert!(link.sender.poll_transmit(time).is_none());
}

#[test]
fn a_selective_ack_fits_a_link_mtu_barely_above_the_headers() {
    let mut link = Link::new(PmtuConfig::new(SAFE_PAYLOAD_SIZE));
    const LINK_MTU: usize = 40 + 8 + HEADER_LEN + 6;
    link.receiver
        .set_pmtu_discovery(PmtuConfig::from_link_mtu(LINK_MTU, 40).unwrap());
    for distance in [2, 34] {
        let seq = link.receiver.receive.ack.wrapping_add(distance);
        link.receiver
            .receive
            .receive(PacketType::Data, seq, 1, || Bytes::from_static(b"x"));
    }
    link.receiver.ack.ready(link.receiver.delay_reply);
    let time = link.step();
    let ack = link.receiver.poll_transmit(time).unwrap().datagram;
    assert_eq!(ack.len() + 40 + 8, LINK_MTU);
    assert_eq!(
        Packet::decode(&ack)
            .unwrap()
            .selective_ack
            .unwrap()
            .as_bytes(),
        &[1, 0, 0, 0]
    );
}

#[test]
fn interoperates_with_a_peer_on_a_1400_byte_ip_path() {
    const UDP_LIMIT: usize = 1400 - 40 - 8;
    let mut link = Link::new(PmtuConfig::new(MAX_PAYLOAD_SIZE));
    let input = Bytes::from((0..64 * 1024).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    assert_eq!(link.sender.write(input.clone()), input.len());
    let mut received = 0;
    let mut rejected = 0;
    while received < input.len() {
        let mut datagram = link.send();
        if datagram.len() > UDP_LIMIT {
            assert_ne!(datagram[1], 0);
            rejected += 1;
            link.expire_rto();
            datagram = link.send();
        }
        assert!(datagram.len() <= UDP_LIMIT);
        link.deliver(datagram);
        let part = link.receiver.read().unwrap();
        assert_eq!(part, input.slice(received..received + part.len()));
        received += part.len();
        link.ack();
    }
    assert!(rejected > 0);
    assert_eq!(link.sender.max_payload_size(), UDP_LIMIT - HEADER_LEN);
}

fn transfer_over_size_filter(link: &mut Link, input: &Bytes) -> (Duration, Duration, usize) {
    let started = link.now;
    let end = started + Duration::from_secs(10);
    let mut written = 0;
    let mut received = 0;
    let mut dropped = 0;
    let mut last_progress = started;
    let mut longest_gap = Duration::ZERO;
    let hop = Duration::from_millis(2);
    let mut to_receiver = VecDeque::new();
    let mut to_sender = VecDeque::new();
    while received < input.len() || link.sender.send.bytes != 0 {
        assert!(link.now < end, "transfer stalled at {received} bytes");
        assert_eq!(link.sender.state(), State::Connected);
        written += link.sender.write(input.slice(written..));
        let send = link.time();
        let arrival = send.now + hop;
        while let Some(tx) = link.sender.poll_transmit(send) {
            if tx.datagram.len() > LEGACY_UDP_LIMIT {
                assert_ne!(tx.datagram[1], 0, "unconfirmed oversized DATA");
                dropped += 1;
                continue;
            }
            to_receiver.push_back((arrival, tx.datagram));
        }
        while let Some(tx) = link.receiver.poll_transmit(send) {
            to_sender.push_back((arrival, tx.datagram));
        }

        let next_arrival = [to_receiver.front(), to_sender.front()]
            .into_iter()
            .flatten()
            .map(|&(arrival, _)| arrival)
            .min()
            .unwrap_or(end);
        let receive = link.step_to(next_arrival.min(end));
        let before = received;
        while let Some((_, datagram)) =
            to_receiver.pop_front_if(|(arrival, _)| *arrival <= receive.now)
        {
            link.receiver.handle_datagram(datagram, receive).unwrap();
            while let Some(chunk) = link.receiver.read() {
                assert_eq!(chunk, input.slice(received..received + chunk.len()));
                received += chunk.len();
            }
        }
        while let Some((_, datagram)) =
            to_sender.pop_front_if(|(arrival, _)| *arrival <= receive.now)
        {
            link.sender.handle_datagram(datagram, receive).unwrap();
        }
        if received != before {
            longest_gap = longest_gap.max(link.now - last_progress);
            last_progress = link.now;
        }
    }
    (link.now - started, longest_gap, dropped)
}

#[test]
fn loopback_jumbo_ceiling_makes_progress_on_a_1500_byte_datagram_filter() {
    let input = Bytes::from(
        (0..16 * 1024 * 1024)
            .map(|i| (i % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let mut baseline =
        Link::with_sender_config(PmtuConfig::new(SAFE_PAYLOAD_SIZE), Config::default());
    let mut jumbo = Link::with_sender_config(PmtuConfig::new(MAX_PAYLOAD_SIZE), Config::default());
    let (floor_time, _, _) = transfer_over_size_filter(&mut baseline, &input);
    let (elapsed, gap, dropped) = transfer_over_size_filter(&mut jumbo, &input);
    eprintln!(
        "16 MiB: baseline {floor_time:?}, filtered jumbo {elapsed:?}, max gap {gap:?}, dropped {dropped}"
    );
    assert_eq!(dropped, 1, "one jumbo probe before backing off");
    assert!(
        gap <= Duration::from_millis(20),
        "forward-progress gap: {gap:?}"
    );
    assert!(
        elapsed <= floor_time * 5 / 4,
        "floor {floor_time:?}, fallback {elapsed:?}"
    );
}

#[test]
fn confirmed_jumbo_black_hole_resumes_the_transfer_and_reprobes() {
    let start = Instant::now();
    let sender = Connection::connect(
        Config {
            initial_cwnd_mss: 16,
            max_payload_size: MAX_PAYLOAD_SIZE,
            ..Config::default()
        },
        1,
        u16::MAX,
        start,
    );
    let mut link = Link::connect(sender, start, start);
    let input = Bytes::from((0..256 * 1024).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    assert_eq!(link.sender.write(input.clone()), input.len());
    assert_eq!(link.sender.max_payload_size(), SAFE_PAYLOAD_SIZE);
    let probe = link.send();
    assert_ne!(probe[1], 0);
    assert_eq!(probe.len(), MAX_PAYLOAD_SIZE + HEADER_LEN);
    link.deliver(probe);
    let mut prefix = link.receiver.read().unwrap().to_vec();
    link.ack();
    assert_eq!(link.sender.max_payload_size(), MAX_PAYLOAD_SIZE);
    let jumbo = link.send();
    assert_eq!(jumbo[1], 0);
    assert_eq!(jumbo.len(), MAX_PAYLOAD_SIZE + HEADER_LEN);
    link.deliver(jumbo);
    prefix.extend_from_slice(&link.receiver.read().unwrap());
    link.ack();
    assert_eq!(prefix, input[..prefix.len()]);
    let last_progress = link.now;

    // The path now drops every datagram above its reduced limit.
    let stuck = link.send();
    let original = Packet::decode(&stuck).unwrap();
    assert!(stuck.len() > LEGACY_UDP_LIMIT);
    assert_eq!(stuck[1], 0);
    for expected_limit in [MAX_PAYLOAD_SIZE, SAFE_PAYLOAD_SIZE] {
        link.expire_rto();
        assert_eq!(link.sender.state(), State::Connected);
        assert_eq!(link.sender.pmtu_retry_config(), None);
        assert_eq!(link.sender.max_payload_size(), expected_limit);
        let retry = link.send();
        let packet = Packet::decode(&retry).unwrap();
        assert_eq!(packet.header.seq_nr, original.header.seq_nr);
        assert_eq!(packet.payload, original.payload);
        assert!(retry.len() > LEGACY_UDP_LIMIT);
    }
    link.expire_rto();
    assert_eq!(link.sender.state(), State::Reset);
    assert_eq!(link.sender.reset_reason(), Some(ResetReason::PmtuBlackHole));
    assert_eq!(link.sender.poll_event(), Some(Event::Connected));
    assert_eq!(
        link.sender.poll_event(),
        Some(Event::Closed {
            reason: CloseReason::Aborted
        })
    );
    let retry = link.sender.pmtu_retry_config().unwrap();
    assert_eq!(retry, PmtuConfig::new(MAX_PAYLOAD_SIZE));
    let reset = link.send();
    assert!(reset.len() <= LEGACY_UDP_LIMIT);
    assert_eq!(
        Packet::decode(&reset).unwrap().header.packet_type,
        PacketType::Reset
    );
    link.deliver(reset);
    assert_eq!(link.receiver.state(), State::Reset);
    assert!(link.receiver.read().is_none());
    assert!(link.sender.is_reapable());

    let mut replacement = Connection::connect(Config::default(), 11, 12, link.now);
    replacement.set_pmtu_discovery(retry);
    let mut resumed = Link::connect(replacement, start, link.now);
    assert_eq!(resumed.sender.max_payload_size(), SAFE_PAYLOAD_SIZE);
    let (_, gap, dropped) = transfer_over_size_filter(&mut resumed, &input.slice(prefix.len()..));
    assert_eq!(dropped, 1);
    assert!(gap <= Duration::from_millis(20), "replacement gap: {gap:?}");
    assert!(resumed.now - last_progress < Duration::from_secs(4));

    // A long-lived replacement can still confirm larger DATA after the path recovers.
    resumed.wait_idle(Duration::from_secs(60));
    let previous_limit = resumed.sender.max_payload_size();
    assert_eq!(resumed.sender.write(input.clone()), input.len());
    let mut received = 0;
    while received < input.len() {
        let data = resumed.send();
        resumed.deliver(data);
        let chunk = resumed.receiver.read().unwrap();
        assert_eq!(chunk, input.slice(received..received + chunk.len()));
        received += chunk.len();
        resumed.ack();
    }
    assert!(resumed.sender.max_payload_size() > previous_limit);
}

proptest! {
    #[test]
    fn mtu_backoff_preserves_packet_boundaries_if_the_original_or_its_ack_was_delayed(
        extra in 1..=4096_usize,
        queued in 0..4096_usize,
        delivered_before_timeout in any::<bool>(),
    ) {
        let large = SAFE_PAYLOAD_SIZE + extra;
        let mut link = Link::with_sender_config(
            PmtuConfig { initial_payload_size: large, max_payload_size: large },
            Config { initial_cwnd_mss: 16, ..Config::default() },
        );
        // Grow only after the padded probe is acknowledged.
        prop_assert_eq!(link.sender.max_payload_size(), SAFE_PAYLOAD_SIZE);
        prop_assert_eq!(link.sender.write(Bytes::from(vec![0; SAFE_PAYLOAD_SIZE])), SAFE_PAYLOAD_SIZE);
        let probe = link.send();
        prop_assert_eq!(probe.len(), large + HEADER_LEN);
        prop_assert_ne!(probe[1], 0);
        link.deliver(probe);
        let probed_bytes = link.receiver.read().unwrap().len();
        link.ack();
        prop_assert_eq!(link.sender.max_payload_size(), large);
        if probed_bytes < SAFE_PAYLOAD_SIZE {
            let tail = link.send();
            link.deliver(tail);
            prop_assert_eq!(link.receiver.read().unwrap().len(), SAFE_PAYLOAD_SIZE - probed_bytes);
            link.ack();
        }
        let input = Bytes::from((0..large + queued).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        prop_assert_eq!(link.sender.write(input.clone()), input.len());
        let original = link.send();
        let header = Packet::decode(&original).unwrap().header;
        if delivered_before_timeout {
            link.deliver(original.clone());
            let _lost_ack = link.take_ack();
        }
        for _ in 0..2 {
            link.expire_rto();
            let retry = link.send();
            let packet = Packet::decode(&retry).unwrap();
            prop_assert_eq!(packet.header.seq_nr, header.seq_nr);
            prop_assert_eq!(packet.payload, &input[..large]);
        }
        prop_assert_eq!(link.sender.max_payload_size(), SAFE_PAYLOAD_SIZE);
        if !delivered_before_timeout {
            link.deliver(original.clone());
        }
        link.deliver(original);
        prop_assert_eq!(link.receiver.read(), Some(input.slice(..large)));
        prop_assert!(link.receiver.read().is_none());
        link.ack();
        let mut offset = large;
        while offset < input.len() {
            let next = link.send();
            prop_assert!(next.len() <= SAFE_PAYLOAD_SIZE + HEADER_LEN);
            link.deliver(next);
            let chunk = link.receiver.read().unwrap();
            prop_assert_eq!(&chunk, &input.slice(offset..offset + chunk.len()));
            offset += chunk.len();
            link.ack();
        }
        prop_assert_eq!(link.sender.send.bytes, 0);
    }
}
