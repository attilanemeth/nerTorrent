use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bytes::Bytes;
use nt_utp::conn::{Connection, Event, State};
use nt_utp::packet::{HEADER_LEN, Packet, PacketType};
use nt_utp::socket::{ConnectionKey, Received, Socket};
use nt_utp::{Config, IncomingConfig, Time};
use proptest::prelude::*;

fn tick(start: Instant, ms: u32) -> Time {
    Time {
        now: start + Duration::from_millis(u64::from(ms)),
        timestamp_microseconds: ms * 1_000 + 1,
    }
}

fn initiate(time: Time, seq: u16) -> (Connection, Bytes) {
    let mut peer = Connection::connect(Config::default(), u16::MAX, seq, time.now);
    let syn = peer.poll_transmit(time).expect("initial SYN").datagram;
    (peer, syn)
}

fn accepted(result: Received) -> ConnectionKey {
    match result {
        Received::Accepted(key) => key,
        other => panic!("expected incoming connection, got {other:?}"),
    }
}

fn flood(many_ips: bool) {
    let start = Instant::now();
    let now = tick(start, 0);
    let mut socket = Socket::with_incoming_config(
        Config {
            max_incoming_connections: 1,
            ..Config::default()
        },
        IncomingConfig {
            max_half_open: 8,
            max_half_open_per_ip: 2,
            ..IncomingConfig::default()
        },
    );
    let (_, spoofed) = initiate(now, 5);
    let mut allocated = 0;
    for index in 1..=128 {
        let ip = [192, 0, 2, if many_ips { index as u8 } else { 1 }];
        let remote = SocketAddr::from((ip, 1000 + index));
        socket
            .handle_datagram(remote, spoofed.clone(), now, || {
                allocated += 1;
                index
            })
            .expect("valid spoofed SYN");
    }
    assert_eq!(allocated, if many_ips { 8 } else { 2 });

    // In the single-IP case even a legitimate peer sharing the source IP can
    // confirm the overflow challenge without consuming another half-open slot.
    let legit = SocketAddr::from(([192, 0, 2, if many_ips { 200 } else { 1 }], 6881));
    let (mut peer, syn) = initiate(now, u16::MAX);
    assert_eq!(
        socket
            .handle_datagram(legit, syn, now, || unreachable!())
            .expect("valid legitimate SYN"),
        Received::Ignored
    );
    let mut reply = Vec::new();
    while let Some(key) = socket.poll_transmit_into(now, &mut reply) {
        if key.remote == legit {
            assert!(socket.connection(key).is_none());
            break;
        }
    }
    assert_eq!(
        Packet::decode(&reply)
            .expect("overflow STATE")
            .header
            .ack_nr,
        u16::MAX
    );
    peer.handle_datagram(Bytes::from(reply), now)
        .expect("valid STATE");
    let _lost_confirmation = peer.poll_transmit(now).expect("handshake confirmation");
    peer.write(Bytes::from_static(b"first DATA confirms the challenge"));
    let data = peer.poll_transmit(now).expect("first DATA").datagram;
    let key = accepted(
        socket
            .handle_datagram(legit, data, now, || unreachable!())
            .expect("valid DATA confirmation"),
    );
    let conn = socket.connection_mut(key).expect("promoted connection");
    assert_eq!(conn.state(), State::Connected);
    assert_eq!(conn.poll_event(), Some(Event::Connected));
    assert_eq!(
        conn.read(),
        Some(Bytes::from_static(b"first DATA confirms the challenge"))
    );

    // Expiring the spoofed entries releases their source and global slots
    // while leaving the promoted connection registered.
    let expired = tick(start, 3000);
    assert_eq!(
        socket.handle_timeout_with_changes(expired.now).len(),
        allocated as usize
    );
    assert!(socket.connection(key).is_some());
    assert!(socket.remove(key).is_some());
    assert!(matches!(
        socket.handle_datagram(legit, spoofed, expired, || 42),
        Ok(Received::Accepted(_))
    ));
}

#[test]
fn many_sources_cannot_take_the_established_slot() {
    flood(true);
}

#[test]
fn one_source_cannot_take_the_half_open_pool() {
    flood(false);
}

fn handshake(socket: &mut Socket, addr: SocketAddr, now: Time) -> Option<ConnectionKey> {
    let (mut peer, syn) = initiate(now, 7);
    socket
        .handle_datagram(addr, syn, now, || 42)
        .expect("valid SYN");
    let reply = std::iter::from_fn(|| socket.poll_transmit(now)).find(|tx| tx.remote == addr)?;
    peer.handle_datagram(reply.datagram, now)
        .expect("valid STATE");
    let confirm = peer
        .poll_transmit(now)
        .expect("handshake confirmation")
        .datagram;
    match socket
        .handle_datagram(addr, confirm, now, || unreachable!())
        .expect("valid confirmation")
    {
        Received::Routed(key) | Received::Accepted(key)
            if socket
                .connection(key)
                .is_some_and(|conn| conn.state() == State::Connected) =>
        {
            Some(key)
        }
        _ => None,
    }
}

#[test]
fn incoming_host_limits_cover_confirmation_and_handoff() {
    let now = tick(Instant::now(), 0);
    let address = |suffix, port| SocketAddr::from(([0x2001, 0xdb8, 0, 1, 0, 0, 0, suffix], port));
    let other = "[2001:db8:0:2::1]:6881".parse().unwrap();
    for max_half_open in [0, 64] {
        let mut socket = Socket::with_incoming_config(
            Config {
                max_pending_incoming_per_ip: 1,
                max_incoming_per_ip: 2,
                ..Config::default()
            },
            IncomingConfig {
                max_half_open,
                ..IncomingConfig::default()
            },
        );
        let first = handshake(&mut socket, address(1, 6881), now).unwrap();
        assert!(handshake(&mut socket, address(1, 6882), now).is_none());
        socket.mark_handed_off(first);
        let second = handshake(&mut socket, address(2, 6881), now).unwrap();
        socket.mark_handed_off(second);
        socket.connection_mut(first).unwrap().close();
        assert!(handshake(&mut socket, address(3, 6881), now).is_none());
        assert!(handshake(&mut socket, other, now).is_some());

        assert!(socket.remove(first).is_some());
        assert!(handshake(&mut socket, address(3, 6881), now).is_some());
    }
}

#[test]
fn an_unrelated_syn_ack_survives_a_saturated_challenge_queue() {
    for send_first_challenge in [false, true] {
        let now = tick(Instant::now(), 0);
        let mut socket = Socket::with_incoming_config(
            Config::default(),
            IncomingConfig {
                max_half_open: 2,
                max_half_open_per_ip: 1,
                ..IncomingConfig::default()
            },
        );
        let attacker = |port| SocketAddr::from(([192, 0, 2, 1], port));
        let (_, flood_syn) = initiate(now, 5);
        accepted(
            socket
                .handle_datagram(attacker(1), flood_syn.clone(), now, || 10)
                .unwrap(),
        );
        assert_eq!(
            socket.handle_datagram(attacker(2), flood_syn.clone(), now, || unreachable!()),
            Ok(Received::Ignored)
        );
        if send_first_challenge {
            assert_eq!(socket.poll_transmit(now).unwrap().remote, attacker(1));
            assert_eq!(socket.poll_transmit(now).unwrap().remote, attacker(2));
        }

        let legit = ([192, 0, 2, 2], 6881).into();
        let (mut peer, syn) = initiate(now, 7);
        let key = accepted(socket.handle_datagram(legit, syn, now, || 42).unwrap());
        for port in 3..=128 {
            assert_eq!(
                socket.handle_datagram(attacker(port), flood_syn.clone(), now, || unreachable!()),
                Ok(Received::Ignored)
            );
        }

        let reply = std::iter::from_fn(|| socket.poll_transmit(now))
            .find(|tx| tx.remote == legit)
            .expect("stateful SYN-ACK survived the flood");
        assert_eq!(Packet::decode(&reply.datagram).unwrap().header.seq_nr, 42);
        peer.handle_datagram(reply.datagram, now).unwrap();
        let confirm = peer.poll_transmit(now).unwrap().datagram;
        assert_eq!(
            socket.handle_datagram(legit, confirm, now, || unreachable!()),
            Ok(Received::Routed(key))
        );
        assert_eq!(socket.connection(key).unwrap().state(), State::Connected);
    }
}

#[test]
fn opening_a_half_open_slot_does_not_invalidate_an_outstanding_challenge() {
    let start = Instant::now();
    let now = tick(start, 0);
    let spoofed = ([192, 0, 2, 1], 6881).into();
    let legit = ([192, 0, 2, 2], 6881).into();
    let (mut peer, syn) = initiate(now, 7);
    let mut socket = Socket::with_incoming_config(
        Config::default(),
        IncomingConfig {
            max_half_open: 1,
            ..IncomingConfig::default()
        },
    );
    let spoofed = accepted(
        socket
            .handle_datagram(spoofed, syn.clone(), now, || 12)
            .unwrap(),
    );
    assert_eq!(
        socket.handle_datagram(legit, syn.clone(), now, || unreachable!()),
        Ok(Received::Ignored)
    );
    assert!(socket.remove(spoofed).is_some());
    let challenge = socket.poll_transmit(now).unwrap();
    assert_eq!(challenge.remote, legit);
    let duplicate_time = tick(start, 10);
    assert_eq!(
        socket.handle_datagram(legit, syn, duplicate_time, || unreachable!()),
        Ok(Received::Ignored)
    );
    peer.handle_datagram(challenge.datagram, duplicate_time)
        .unwrap();
    let confirm = peer.poll_transmit(duplicate_time).unwrap();
    let registered = accepted(
        socket
            .handle_datagram(legit, confirm.datagram, duplicate_time, || unreachable!())
            .unwrap(),
    );
    assert_eq!(
        socket.connection(registered).map(Connection::state),
        Some(State::Connected)
    );
}

#[test]
fn state_retransmits_on_a_timer_then_expires_without_reset() {
    let start = Instant::now();
    let timeout = Duration::from_secs(2);
    let mut socket = Socket::with_incoming_config(
        Config::default(),
        IncomingConfig {
            syn_recv_timeout: timeout,
            ..IncomingConfig::default()
        },
    );
    let now = tick(start, 0);
    let remote = ([192, 0, 2, 1], 6881).into();
    let (_, syn) = initiate(now, 7);
    let key = accepted(
        socket
            .handle_datagram(remote, syn.clone(), now, || 12)
            .unwrap(),
    );
    let first = socket.poll_transmit(now).unwrap();
    let retry = tick(start, 1000);
    assert_eq!(socket.poll_timeout(), Some(retry.now));
    socket.handle_timeout(retry.now);
    let second = socket.poll_transmit(retry).unwrap();
    assert_eq!(first.datagram.len(), HEADER_LEN);
    assert_eq!(second.datagram.len(), HEADER_LEN);
    let header = Packet::decode(&second.datagram).unwrap().header;
    assert_eq!(header.packet_type, PacketType::State);
    assert_eq!(header.seq_nr, 12);
    assert_eq!(header.ack_nr, 7);
    assert_eq!(socket.poll_timeout(), Some(start + timeout));
    assert_eq!(socket.handle_timeout_with_changes(start + timeout), &[key]);
    assert!(socket.poll_transmit(tick(start, 2000)).is_none());
    assert!(socket.connection(key).is_none());
}

#[test]
fn a_retransmitted_state_recovers_a_lost_confirmation() {
    let start = Instant::now();
    let now = tick(start, 0);
    let remote = ([192, 0, 2, 1], 6881).into();
    let (mut peer, syn) = initiate(now, 7);
    let mut socket = Socket::new(Config::default());
    let key = accepted(socket.handle_datagram(remote, syn, now, || 12).unwrap());
    peer.handle_datagram(socket.poll_transmit(now).unwrap().datagram, now)
        .unwrap();
    let _lost_confirmation = peer.poll_transmit(now).unwrap();
    let retry = tick(start, 1500);
    socket.handle_timeout(retry.now);
    peer.handle_datagram(socket.poll_transmit(retry).unwrap().datagram, retry)
        .unwrap();
    let confirmation = peer.poll_transmit(retry).unwrap().datagram;
    assert_eq!(
        socket.handle_datagram(remote, confirmation, retry, || unreachable!()),
        Ok(Received::Routed(key))
    );
    assert_eq!(
        socket.connection(key).map(Connection::state),
        Some(State::Connected)
    );
}

proptest! {
    #[test]
    fn duplicates_cannot_reset_the_expiry_or_reflection_budget(
        times in prop::collection::vec((0..3000_u32, any::<bool>()), 0..100),
        sequence in any::<u16>(),
        max_retries in any::<u8>(),
    ) {
        let start = Instant::now();
        let mut socket = Socket::with_incoming_config(Config::default(), IncomingConfig {
            state_retransmits: max_retries,
            ..IncomingConfig::default()
        });
        let now = tick(start, 0);
        let remote = ([192, 0, 2, 1], 6881).into();
        let (_, syn) = initiate(now, sequence);
        let key = accepted(socket.handle_datagram(remote, syn.clone(), now, || 0).unwrap());
        let mut sent = usize::from(socket.poll_transmit(now).is_some());
        let mut times = times;
        times.sort_unstable();
        for (ms, duplicate) in times {
            let now = tick(start, ms);
            socket.handle_timeout(now.now);
            if duplicate {
                prop_assert_eq!(socket.handle_datagram(remote, syn.clone(), now, || unreachable!()), Ok(Received::Routed(key)));
            }
            while let Some(tx) = socket.poll_transmit(now) {
                prop_assert_eq!(tx.datagram.len(), HEADER_LEN);
                sent += 1;
                prop_assert!(sent <= 1 + usize::from(max_retries != 0));
            }
        }
        let expiry = tick(start, 3000);
        prop_assert!(socket.poll_transmit(expiry).is_none());
        prop_assert_eq!(socket.handle_timeout_with_changes(expiry.now), &[key]);
        prop_assert!(socket.connection(key).is_none());
        prop_assert!(socket.poll_timeout().is_none());
    }
}
