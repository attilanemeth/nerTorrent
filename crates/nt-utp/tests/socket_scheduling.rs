use std::net::{Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant};

use bytes::Bytes;
use nt_utp::conn::{CloseReason, Connection, Event, State};
use nt_utp::packet::{Packet, PacketType};
use nt_utp::pmtu::{MAX_PAYLOAD_SIZE, PmtuConfig};
use nt_utp::socket::{ConnectionKey, Received, Socket};
use nt_utp::{Config, IncomingConfig, Time};
use proptest::prelude::*;

fn remote(port: u16) -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, port))
}

fn time(now: Instant, timestamp_microseconds: u32) -> Time {
    Time {
        now,
        timestamp_microseconds,
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn fires_only_live_deadlines_at_their_due_time(
        registrations in prop::collection::vec((1..65_u64, 0..4_u8), 256..=2000),
    ) {
        let start = Instant::now();
        let limit = Duration::from_secs(1);
        let mut socket = Socket::new(Config { idle_timeout: limit, ..Config::default() });
        let mut live = Vec::new();
        let mut removed = Vec::new();

        for (index, (offset, action)) in registrations.into_iter().enumerate() {
            let addr = remote(index as u16 + 1);
            let registered = start + Duration::from_millis(offset);
            let key = socket.connect(addr, 10, 11, registered).expect("unique endpoint");
            if action < 2 {
                let connection = socket.remove(key).expect("registered connection");
                removed.push((key, connection, action == 1));
                if action == 1 {
                    let replacement = registered + Duration::from_millis(67);
                    prop_assert_eq!(socket.connect(addr, 10, 12, replacement), Ok(key));
                    live.push((replacement + limit, key));
                }
            } else {
                live.push((registered + limit, key));
            }
        }
        live.sort_unstable_by_key(|&(deadline, key)| (deadline, key.remote, key.recv_id));

        for due in live.chunk_by(|a, b| a.0 == b.0) {
            let deadline = due[0].0;
            prop_assert_eq!(socket.poll_timeout(), Some(deadline));
            prop_assert!(socket.handle_timeout_with_changes(deadline - Duration::from_micros(1)).is_empty());
            for &(_, key) in due {
                prop_assert_eq!(socket.connection(key).map(Connection::state), Some(State::SynSent));
            }
            let expected: Vec<_> = due.iter().map(|&(_, key)| key).collect();
            prop_assert_eq!(socket.handle_timeout_with_changes(deadline), &expected);
            prop_assert!(socket.handle_timeout_with_changes(deadline).is_empty());
            for &(_, key) in due {
                let connection = socket.connection_mut(key).expect("live connection");
                prop_assert_eq!(connection.state(), State::Closed);
                prop_assert_eq!(connection.poll_event(), Some(Event::Closed {
                    reason: CloseReason::TimedOut,
                }));
                prop_assert_eq!(connection.poll_event(), None);
            }
        }
        prop_assert_eq!(socket.poll_timeout(), None);
        prop_assert!(socket.poll_transmit(time(start + 2 * limit, 2_000_000)).is_none());
        for (key, mut connection, replaced) in removed {
            if !replaced {
                prop_assert!(socket.connection(key).is_none());
            }
            prop_assert_eq!(connection.state(), State::SynSent);
            prop_assert_eq!(connection.poll_event(), None);
        }
    }
}

fn establish(socket: &mut Socket, addr: SocketAddr, now: Instant) -> ConnectionKey {
    let tick = time(now, 0);
    let key = socket.connect(addr, 10, 11, now).expect("unique endpoint");
    let syn = socket.poll_transmit(tick).expect("SYN");
    assert_eq!(syn.remote, addr);
    let packet = Packet::decode(&syn.datagram).expect("valid SYN");
    let mut peer = Connection::accept(Config::default(), packet, 21, tick).expect("accept SYN");
    let response = peer.poll_transmit(tick).expect("handshake response");
    assert_eq!(
        socket
            .handle_datagram(addr, response.datagram, tick, || 0)
            .expect("route response"),
        Received::Routed(key)
    );
    let confirm = socket.poll_transmit(tick).expect("handshake confirmation");
    assert_eq!(confirm.remote, addr);
    peer.handle_datagram(confirm.datagram, tick)
        .expect("handle confirmation");
    assert_eq!(peer.state(), State::Connected);
    key
}

#[test]
fn message_size_feedback_only_routes_to_the_reported_endpoint() {
    let now = Instant::now();
    let tick = time(now, 0);
    let mut socket = Socket::new(Config::default());
    socket.set_pmtu_discovery(PmtuConfig::from_link_mtu(1500, 40).unwrap());
    let key = establish(&mut socket, remote(1), now);
    socket
        .connection_mut(key)
        .unwrap()
        .write(Bytes::from_static(&[7; 4096]));
    let probe = socket.poll_transmit(tick).unwrap();
    assert_ne!(probe.datagram[1], 0);

    assert!(
        socket
            .on_packet_too_large(remote(2), probe.datagram.len(), now)
            .is_empty()
    );
    let next = socket.poll_transmit(tick).unwrap();
    let first = Packet::decode(&probe.datagram).unwrap();
    assert_eq!(
        Packet::decode(&next.datagram).unwrap().header.seq_nr,
        first.header.seq_nr.wrapping_add(1)
    );

    assert_eq!(
        socket.on_packet_too_large(key.remote, probe.datagram.len(), now),
        &[key]
    );
    let retry = socket.poll_transmit(tick).unwrap();
    let retry_packet = Packet::decode(&retry.datagram).unwrap();
    assert_eq!(retry_packet.header.seq_nr, first.header.seq_nr);
    assert_eq!(retry_packet.payload, first.payload);
    assert!(retry.datagram.len() < probe.datagram.len());
}

#[test]
fn loopback_first_probe_fits_the_platform_mtu() {
    let now = Instant::now();
    for (addr, ip_header, override_config) in [
        (remote(1), 20, false),
        ("[::ffff:127.0.0.1]:1".parse().unwrap(), 20, false),
        ("[::1]:1".parse().unwrap(), 40, true),
    ] {
        let mut socket = Socket::new(Config {
            initial_cwnd_mss: 16,
            ..Config::default()
        });
        socket.set_pmtu_discovery(PmtuConfig::new(MAX_PAYLOAD_SIZE));
        let key = establish(&mut socket, addr, now);
        // The session can install its own PMTU settings after registration.
        let conn = socket.connection_mut(key).unwrap();
        if override_config {
            conn.set_pmtu_discovery(PmtuConfig::new(MAX_PAYLOAD_SIZE));
        }
        assert_eq!(
            conn.write(Bytes::from_static(&[7; MAX_PAYLOAD_SIZE])),
            MAX_PAYLOAD_SIZE
        );
        let tx = socket.poll_transmit(time(now, 0)).expect("probe");
        let ceiling = if cfg!(target_os = "macos") {
            16 * 1024 - ip_header - 8
        } else {
            MAX_PAYLOAD_SIZE + nt_utp::packet::HEADER_LEN
        };
        assert_eq!(tx.datagram.len(), ceiling);
        assert_ne!(tx.datagram[1], 0);
        let packet = Packet::decode(&tx.datagram).unwrap();
        assert_eq!(packet.payload.len(), nt_utp::pmtu::SAFE_PAYLOAD_SIZE);
    }
}

#[test]
fn delayed_ack_wakes_a_parked_socket_connection_at_its_deadline() {
    let start = Instant::now();
    let addr = remote(1);
    let config = Config::default();
    let mut socket = Socket::new(config.clone());
    let mut peer = Connection::connect(config.clone(), 10, 11, start);
    let at = |micros| time(start + Duration::from_micros(u64::from(micros)), micros);
    let syn = peer.poll_transmit(at(0)).unwrap().datagram;
    let Received::Accepted(key) = socket.handle_datagram(addr, syn, at(10), || 20).unwrap() else {
        panic!("expected accepted SYN");
    };
    let response = socket.poll_transmit(at(10)).unwrap().datagram;
    peer.handle_datagram(response, at(20)).unwrap();
    let confirmation = peer.poll_transmit(at(20)).unwrap().datagram;
    socket
        .handle_datagram(addr, confirmation, at(30), || 0)
        .unwrap();
    peer.write(Bytes::from_static(b"one"));
    let data = peer.poll_transmit(at(40)).unwrap().datagram;
    socket.handle_datagram(addr, data, at(50), || 0).unwrap();

    assert_eq!(
        socket.connection_mut(key).unwrap().read().unwrap(),
        b"one"[..]
    );
    assert!(socket.poll_transmit(at(50)).is_none());
    let deadline = at(50 + config.delayed_ack_timeout.as_micros() as u32);
    assert_eq!(socket.poll_timeout(), Some(deadline.now));
    assert!(
        socket
            .handle_timeout_with_changes(deadline.now - Duration::from_micros(1))
            .is_empty()
    );
    assert_eq!(socket.handle_timeout_with_changes(deadline.now), &[key]);
    let ack = socket.poll_transmit(deadline).unwrap();
    assert_eq!(ack.remote, addr);
    assert_eq!(Packet::decode(&ack.datagram).unwrap().header.ack_nr, 12);
    assert!(socket.poll_transmit(deadline).is_none());
}

#[test]
fn active_peers_take_turns_and_a_newly_ready_peer_joins_the_rotation() {
    let now = Instant::now();
    let tick = time(now, 0);
    let mut socket = Socket::new(Config::default());
    let peers: Vec<_> = (1..=128)
        .map(|port| establish(&mut socket, remote(port), now))
        .collect();
    let [first, second, newcomer] = [peers[37], peers[92], peers[101]];
    let chunk = Bytes::from_static(b"one");
    for key in [first, second] {
        let connection = socket.connection_mut(key).expect("registered peer");
        for _ in 0..3 {
            assert_eq!(connection.write(chunk.clone()), chunk.len());
        }
    }
    for key in [first, second] {
        let tx = socket.poll_transmit(tick).expect("ready DATA");
        assert_eq!(tx.remote, key.remote);
        assert_eq!(
            Packet::decode(&tx.datagram).expect("valid DATA").payload,
            chunk
        );
    }
    assert_eq!(
        socket
            .connection_mut(newcomer)
            .expect("newcomer")
            .write(chunk),
        3
    );
    // All three peers must get a turn before any gets another one.
    for key in [first, second, newcomer] {
        assert_eq!(
            socket.poll_transmit(tick).expect("ready DATA").remote,
            key.remote
        );
    }
    for key in [first, second] {
        assert_eq!(
            socket.poll_transmit(tick).expect("last DATA").remote,
            key.remote
        );
    }
    assert!(socket.poll_transmit(tick).is_none());
}

#[test]
fn direct_mutation_changes_deadline_and_enqueues_reset() {
    let now = Instant::now();
    let tick = time(now, 0);
    let mut socket = Socket::new(Config::default());
    let key = socket
        .connect(remote(1), 10, 11, now)
        .expect("register peer");
    let connection = socket.connection_mut(key).expect("registered peer");
    assert!(connection.poll_transmit(tick).is_some());
    assert_eq!(
        socket.poll_timeout(),
        Some(now + Config::default().connect_timeout)
    );
    assert!(socket.poll_transmit(tick).is_none());

    let connection = socket.connection_mut(key).expect("registered peer");
    connection.abort();
    assert_eq!(
        connection.poll_event(),
        Some(Event::Closed {
            reason: CloseReason::Aborted
        })
    );
    assert!(!connection.is_reapable());
    assert!(connection.has_pending_terminal_output());
    assert_eq!(socket.poll_timeout(), Some(now));
    assert_eq!(socket.handle_timeout_with_changes(now), &[key]);
    assert!(socket.handle_timeout_with_changes(now).is_empty());
    let mut reset = Vec::with_capacity(nt_utp::packet::HEADER_LEN);
    assert_eq!(socket.poll_transmit_into(tick, &mut reset), Some(key));
    assert_eq!(
        Packet::decode(&reset)
            .expect("valid RESET")
            .header
            .packet_type,
        PacketType::Reset
    );
    assert_eq!(socket.poll_timeout(), None);
    assert!(
        !socket
            .connection(key)
            .expect("registered peer")
            .has_pending_terminal_output()
    );
    assert!(
        socket
            .connection(key)
            .expect("registered peer")
            .is_reapable()
    );
    assert!(socket.poll_transmit(tick).is_none());
}

#[test]
fn removing_a_borrowed_connection_clears_its_schedule_and_id_pair() {
    let now = Instant::now();
    let config = Config::default();
    let mut socket = Socket::new(config.clone());
    let address = remote(1);
    let key = socket.connect(address, 10, 11, now).expect("register peer");
    let connection = socket.connection_mut(key).expect("registered peer");
    *connection = Connection::connect(config, 20, 21, now);

    assert!(socket.remove(key).is_some());
    assert_eq!(socket.poll_timeout(), None);
    assert!(socket.poll_transmit(time(now, 0)).is_none());

    let new = socket.connect(address, 11, 31, now).expect("alias is free");
    let syn = socket.poll_transmit(time(now, 0)).expect("new SYN");
    let packet = Packet::decode(&syn.datagram).expect("valid SYN");
    assert_eq!(packet.header.connection_id, new.recv_id);
    assert_eq!(packet.header.seq_nr, 31);
}

#[test]
fn a_due_connection_becomes_ready_and_rearms_from_its_retransmit_time() {
    let start = Instant::now();
    let config = Config::default();
    let retry = config.connect_timeout;
    let mut socket = Socket::new(config);
    let first = socket
        .connect(remote(1), 10, 11, start)
        .expect("first peer");
    let syn = socket.poll_transmit(time(start, 0)).expect("first SYN");
    let later = start + Duration::from_secs(1);
    let second = socket
        .connect(remote(2), 10, 21, later)
        .expect("second peer");
    assert_eq!(
        socket
            .poll_transmit(time(later, 1_000_000))
            .expect("second SYN")
            .remote,
        second.remote
    );
    assert_eq!(socket.poll_timeout(), Some(start + retry));

    let due = start + retry;
    socket.handle_timeout(due);
    assert_eq!(socket.poll_timeout(), Some(later + retry));
    let tick = time(due, 3_000_000);
    let repeated = socket.poll_transmit(tick).expect("retransmit first SYN");
    assert_eq!(repeated.remote, first.remote);
    let original = Packet::decode(&syn.datagram).expect("original SYN");
    let retried = Packet::decode(&repeated.datagram).expect("retried SYN");
    assert_eq!(retried.header.packet_type, PacketType::Syn);
    assert_eq!(retried.header.seq_nr, original.header.seq_nr);
    assert!(socket.poll_transmit(tick).is_none());

    assert!(socket.remove(second).is_some());
    assert_eq!(socket.poll_timeout(), Some(due + 2 * retry));
}

#[test]
fn incoming_syn_registers_both_output_and_a_handshake_deadline() {
    let now = Instant::now();
    let tick = time(now, 0);
    let config = Config {
        max_incoming_connections: 1,
        idle_timeout: Duration::from_secs(1),
        ..Config::default()
    };
    let mut initiator = Connection::connect(config.clone(), 10, 11, now);
    let syn = initiator.poll_transmit(tick).expect("SYN").datagram;
    let mut socket = Socket::with_incoming_config(
        config.clone(),
        IncomingConfig {
            state_retransmits: 0,
            ..IncomingConfig::default()
        },
    );
    let address = remote(1);
    let received = socket.handle_datagram(address, syn.clone(), tick, || 21);
    let Ok(Received::Accepted(key)) = received else {
        panic!("expected an incoming connection, got {received:?}");
    };
    assert_eq!(socket.poll_timeout(), Some(now + config.idle_timeout));
    let response = socket.poll_transmit(tick).expect("handshake response");
    assert_eq!(response.remote, address);
    assert!(socket.poll_transmit(tick).is_none());
    let expiry = now + config.idle_timeout;
    assert_eq!(socket.handle_timeout_with_changes(expiry), &[key]);
    assert!(socket.connection(key).is_none());
    assert!(socket.poll_timeout().is_none());
    let after = time(expiry, 1_000_000);
    assert!(socket.poll_transmit(after).is_none());
    assert!(matches!(
        socket.handle_datagram(remote(2), syn, after, || 22),
        Ok(Received::Accepted(_))
    ));
}

#[test]
fn handle_timeout_terminates_when_a_deadline_does_not_advance() {
    // An unanswered SYN keeps its retransmission deadline until the SYN is
    // actually transmitted again; servicing timers without draining output
    // must still return.
    let config = nt_utp::Config::default();
    let mut socket = nt_utp::socket::Socket::new(config);
    let start = std::time::Instant::now();
    let remote: std::net::SocketAddr = ([127, 0, 0, 1], 6881).into();
    socket.connect(remote, 10, 1, start).expect("connect");
    let later = start + std::time::Duration::from_secs(600);
    for _ in 0..3 {
        socket.handle_timeout(later);
    }
}
