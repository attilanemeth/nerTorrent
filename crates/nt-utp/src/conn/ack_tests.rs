use bytes::Bytes;

use crate::packet::{Header, Packet, PacketType};
use crate::{Config, Time};
use std::num::NonZeroU8;
use std::time::{Duration, Instant};

use super::{Connection, State};

const MSS: usize = 100;

fn at(start: Instant, ms: u32) -> Time {
    Time {
        now: start + Duration::from_millis(u64::from(ms)),
        timestamp_microseconds: u32::MAX.wrapping_sub(2_000).wrapping_add(ms * 1000),
    }
}

fn take(peer: &mut Connection, time: Time) -> Bytes {
    peer.poll_transmit(time).unwrap().datagram
}

fn ack(peer: &mut Connection, time: Time) -> Header {
    let wire = take(peer, time);
    let header = Packet::decode(&wire).unwrap().header;
    assert_eq!(header.packet_type, PacketType::State);
    header
}

fn handshake(config: Config, start: Instant) -> (Connection, Connection) {
    let mut sender = Connection::connect(config.clone(), 19, u16::MAX - 1, start);
    let syn = take(&mut sender, at(start, 0));
    let mut receiver =
        Connection::accept(config, Packet::decode(&syn).unwrap(), 31, at(start, 1)).unwrap();
    let response = take(&mut receiver, at(start, 1));
    assert_eq!(
        Packet::decode(&response).unwrap().header.packet_type,
        PacketType::State
    );
    sender.handle_datagram(response, at(start, 2)).unwrap();
    (sender, receiver)
}

fn pair(config: Config, start: Instant) -> (Connection, Connection) {
    let (mut sender, mut receiver) = handshake(config, start);
    let confirmation = take(&mut sender, at(start, 2));
    assert_eq!(
        Packet::decode(&confirmation).unwrap().header.packet_type,
        PacketType::State
    );
    receiver
        .handle_datagram(confirmation, at(start, 3))
        .unwrap();
    (sender, receiver)
}

#[test]
fn second_data_acks_both_packets_with_the_latest_sample_and_byte_based_growth() {
    let start = Instant::now();
    let config = Config {
        max_payload_size: MSS,
        ..Config::default()
    };
    let (mut sender, mut receiver) = pair(config, start);
    assert_eq!(sender.write(Bytes::from(vec![0; 4 * MSS])), 4 * MSS);
    let first = take(&mut sender, at(start, 4));
    let second = take(&mut sender, at(start, 7));
    take(&mut sender, at(start, 7));
    take(&mut sender, at(start, 7));
    let initial_cwnd = sender.cc.cwnd();

    receiver.handle_datagram(first, at(start, 8)).unwrap();
    assert_eq!(receiver.read().unwrap().len(), MSS);
    assert!(receiver.poll_transmit(at(start, 8)).is_none());
    assert_eq!(receiver.poll_timeout(), Some(at(start, 13).now));

    receiver.handle_datagram(second, at(start, 9)).unwrap();
    let wire = take(&mut receiver, at(start, 9));
    let header = Packet::decode(&wire).unwrap().header;
    assert_eq!(header.packet_type, PacketType::State);
    assert_eq!(header.ack_nr, 0, "cumulative ACK crosses the sequence wrap");
    assert_eq!(header.timestamp_difference_microseconds, 2_000);
    assert!(receiver.poll_transmit(at(start, 9)).is_none());
    assert_ne!(receiver.poll_timeout(), Some(at(start, 13).now));

    sender.handle_datagram(wire, at(start, 10)).unwrap();
    assert_eq!(sender.send.in_flight, 2 * MSS);
    assert_eq!(sender.cc.cwnd(), initial_cwnd + 2 * MSS);
}

#[test]
fn configured_count_acks_four_packets_and_uses_the_latest_arrival_sample() {
    let start = Instant::now();
    let config = Config {
        max_payload_size: MSS,
        delayed_ack_packets: NonZeroU8::new(4),
        ..Config::default()
    };
    let (mut sender, mut receiver) = pair(config, start);
    let initial_cwnd = sender.cc.cwnd();
    sender.write(Bytes::from(vec![0; 4 * MSS]));
    for i in 0..4 {
        let data = take(&mut sender, at(start, 4));
        receiver.handle_datagram(data, at(start, 5 + i)).unwrap();
        if i < 3 {
            assert!(receiver.poll_transmit(at(start, 5 + i)).is_none());
            assert_eq!(receiver.poll_timeout(), Some(at(start, 10).now));
        }
    }
    let wire = take(&mut receiver, at(start, 9));
    let header = Packet::decode(&wire).unwrap().header;
    assert_eq!(header.ack_nr, 2);
    assert_eq!(header.timestamp_difference_microseconds, 4_000);
    assert!(receiver.poll_transmit(at(start, 9)).is_none());
    sender.handle_datagram(wire, at(start, 10)).unwrap();
    assert_eq!(sender.send.in_flight, 0);
    assert_eq!(sender.cc.cwnd(), initial_cwnd + 4 * MSS);
}

#[test]
fn multiple_packets_below_threshold_keep_the_first_deadline() {
    let start = Instant::now();
    let config = Config {
        delayed_ack_packets: NonZeroU8::new(8),
        ..Config::default()
    };
    let (mut sender, mut receiver) = pair(config, start);
    for (send, arrival) in [(4, 5), (5, 9)] {
        sender.write(Bytes::from_static(b"data"));
        receiver
            .handle_datagram(take(&mut sender, at(start, send)), at(start, arrival))
            .unwrap();
        assert!(receiver.poll_transmit(at(start, arrival)).is_none());
        assert_eq!(receiver.poll_timeout(), Some(at(start, 10).now));
    }
    receiver.handle_timeout(at(start, 10).now);
    let header = ack(&mut receiver, at(start, 10));
    assert_eq!(header.ack_nr, 0);
    assert_eq!(header.timestamp_difference_microseconds, 4_000);
    assert!(receiver.poll_transmit(at(start, 10)).is_none());
}

#[test]
fn timeout_retains_the_data_arrival_sample_even_if_state_arrives_in_between() {
    let start = Instant::now();
    let config = Config {
        delayed_ack_timeout: Duration::from_millis(8),
        ..Config::default()
    };
    let (mut sender, mut receiver) = pair(config, start);
    sender.write(Bytes::from_static(b"one"));
    let data = take(&mut sender, at(start, 4));
    let data_header = Packet::decode(&data).unwrap().header;
    receiver.handle_datagram(data, at(start, 6)).unwrap();
    let unrelated_state = Header {
        packet_type: PacketType::State,
        seq_nr: data_header.seq_nr.wrapping_add(1),
        timestamp_microseconds: at(start, 8).timestamp_microseconds,
        ..data_header
    };
    receiver
        .handle_datagram(unrelated_state.encode_datagram(None, &[]), at(start, 9))
        .unwrap();

    assert_eq!(receiver.poll_timeout(), Some(at(start, 14).now));
    receiver.handle_timeout(at(start, 13).now);
    assert!(receiver.poll_transmit(at(start, 13)).is_none());
    receiver.handle_timeout(at(start, 16).now);
    let header = ack(&mut receiver, at(start, 16));
    assert_eq!(header.ack_nr, data_header.seq_nr);
    assert_eq!(header.timestamp_difference_microseconds, 2_000);
    assert_eq!(
        header.timestamp_microseconds,
        at(start, 16).timestamp_microseconds
    );
    assert!(receiver.poll_timeout().unwrap() > at(start, 16).now);
    assert!(receiver.poll_transmit(at(start, 16)).is_none());
}

#[test]
fn disabling_delay_acks_the_first_data_immediately() {
    let start = Instant::now();
    let config = Config {
        delayed_ack_timeout: Duration::ZERO,
        ..Config::default()
    };
    let (mut sender, mut receiver) = pair(config, start);
    sender.write(Bytes::from_static(b"one"));
    receiver
        .handle_datagram(take(&mut sender, at(start, 4)), at(start, 5))
        .unwrap();
    assert_eq!(ack(&mut receiver, at(start, 5)).ack_nr, u16::MAX);
}

#[test]
fn gaps_sack_immediately_and_ack_the_head_that_repairs_them() {
    let start = Instant::now();
    let config = Config {
        max_payload_size: MSS,
        delayed_ack_packets: NonZeroU8::new(8),
        ..Config::default()
    };
    let (mut sender, mut receiver) = pair(config, start);
    sender.write(Bytes::from(vec![0; 3 * MSS]));
    let head = take(&mut sender, at(start, 4));
    let middle = take(&mut sender, at(start, 4));
    let tail = take(&mut sender, at(start, 4));

    receiver.handle_datagram(tail, at(start, 6)).unwrap();
    let wire = take(&mut receiver, at(start, 6));
    let packet = Packet::decode(&wire).unwrap();
    assert_eq!(packet.header.packet_type, PacketType::State);
    assert_eq!(packet.header.ack_nr, u16::MAX - 1);
    assert!(
        packet
            .selective_ack
            .unwrap()
            .sequences(packet.header.ack_nr)
            .eq([1])
    );

    receiver.handle_datagram(head, at(start, 7)).unwrap();
    assert_eq!(ack(&mut receiver, at(start, 7)).ack_nr, u16::MAX);
    receiver.handle_datagram(middle, at(start, 8)).unwrap();
    assert_eq!(ack(&mut receiver, at(start, 8)).ack_nr, 1);
}

#[test]
fn duplicate_data_flushes_a_pending_ack_and_is_not_delivered_again() {
    let start = Instant::now();
    let (mut sender, mut receiver) = pair(Config::default(), start);
    sender.write(Bytes::from_static(b"one"));
    let data = take(&mut sender, at(start, 4));
    receiver
        .handle_datagram(data.clone(), at(start, 5))
        .unwrap();
    assert!(receiver.poll_transmit(at(start, 5)).is_none());
    receiver.handle_datagram(data, at(start, 7)).unwrap();
    let header = ack(&mut receiver, at(start, 7));
    assert_eq!(header.ack_nr, u16::MAX);
    assert_eq!(header.timestamp_difference_microseconds, 3_000);
    assert_eq!(receiver.read().unwrap(), b"one"[..]);
    assert!(receiver.read().is_none());
    assert!(receiver.poll_timeout().unwrap() > at(start, 10).now);

    // Drop the ACK and let the sender retransmit with a fresh timestamp.
    let retry_at = sender.poll_timeout().unwrap();
    let retry_ms = retry_at.duration_since(start).as_millis() as u32;
    sender.handle_timeout(retry_at);
    let retry = take(&mut sender, at(start, retry_ms));
    let arrival = at(start, retry_ms + 1);
    receiver.handle_datagram(retry, arrival).unwrap();
    let header = ack(&mut receiver, arrival);
    assert_eq!(header.ack_nr, u16::MAX);
    assert_eq!(header.timestamp_difference_microseconds, 1_000);
    assert!(receiver.read().is_none());
}

#[test]
fn fin_flushes_a_pending_ack_immediately() {
    let start = Instant::now();
    let (mut sender, mut receiver) = pair(
        Config {
            delayed_ack_packets: NonZeroU8::new(8),
            ..Config::default()
        },
        start,
    );
    sender.write(Bytes::from_static(b"last"));
    let data = take(&mut sender, at(start, 4));
    sender.close();
    let fin = take(&mut sender, at(start, 5));
    receiver.handle_datagram(data, at(start, 6)).unwrap();
    assert!(receiver.poll_transmit(at(start, 6)).is_none());
    receiver.handle_datagram(fin, at(start, 7)).unwrap();
    let header = ack(&mut receiver, at(start, 7));
    assert_eq!(header.ack_nr, 0);
    assert!(receiver.receive.finished());
}

#[test]
fn closing_and_reopening_the_receive_window_are_immediate() {
    let start = Instant::now();
    let config = Config {
        receive_buffer_bytes: MSS as u32,
        max_payload_size: MSS,
        delayed_ack_packets: NonZeroU8::new(8),
        ..Config::default()
    };
    let (mut sender, mut receiver) = pair(config, start);
    assert_eq!(sender.write(Bytes::from(vec![0; MSS])), MSS);
    receiver
        .handle_datagram(take(&mut sender, at(start, 4)), at(start, 5))
        .unwrap();
    assert_eq!(ack(&mut receiver, at(start, 5)).wnd_size, 0);
    assert_eq!(receiver.read().unwrap().len(), MSS);
    assert_eq!(ack(&mut receiver, at(start, 6)).wnd_size, MSS as u32);
}

#[test]
fn positive_window_reopening_is_advertised_after_significant_credit_accumulates() {
    let start = Instant::now();
    let config = Config {
        receive_buffer_bytes: (8 * MSS) as u32,
        max_payload_size: MSS,
        ..Config::default()
    };
    let (mut sender, mut receiver) = pair(config, start);
    sender.write(Bytes::from(vec![0; 4 * MSS]));
    for _ in 0..4 {
        receiver
            .handle_datagram(take(&mut sender, at(start, 4)), at(start, 5))
            .unwrap();
    }
    assert_eq!(ack(&mut receiver, at(start, 5)).wnd_size, (4 * MSS) as u32);
    assert_eq!(receiver.read().unwrap().len(), MSS);
    assert!(receiver.poll_transmit(at(start, 6)).is_none());
    assert_eq!(receiver.read().unwrap().len(), MSS);
    assert_eq!(ack(&mut receiver, at(start, 6)).wnd_size, (6 * MSS) as u32);
}

#[test]
fn data_that_confirms_the_handshake_is_acked_immediately() {
    let start = Instant::now();
    let (mut sender, mut receiver) = handshake(Config::default(), start);
    // A peer may confirm the SYN-ACK with DATA instead of a separate STATE.
    let _confirmation = take(&mut sender, at(start, 2));
    assert_eq!(receiver.state(), State::SynRecv);
    sender.write(Bytes::from_static(b"first"));
    receiver
        .handle_datagram(take(&mut sender, at(start, 2)), at(start, 3))
        .unwrap();
    assert_eq!(receiver.state(), State::Connected);
    assert_eq!(ack(&mut receiver, at(start, 3)).ack_nr, u16::MAX);
}

#[test]
fn outgoing_data_piggybacks_the_ack_and_cancels_its_deadline() {
    let start = Instant::now();
    let (mut sender, mut receiver) = pair(Config::default(), start);
    sender.write(Bytes::from_static(b"in"));
    receiver
        .handle_datagram(take(&mut sender, at(start, 4)), at(start, 5))
        .unwrap();
    receiver.write(Bytes::from_static(b"out"));
    let reply = take(&mut receiver, at(start, 6));
    let packet = Packet::decode(&reply).unwrap();
    assert_eq!(packet.header.packet_type, PacketType::Data);
    assert_eq!(packet.header.ack_nr, u16::MAX);
    assert_eq!(packet.header.timestamp_difference_microseconds, 1_000);
    assert!(receiver.poll_timeout().unwrap() > at(start, 10).now);
}
