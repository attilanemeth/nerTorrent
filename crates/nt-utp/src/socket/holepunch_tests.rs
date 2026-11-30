use std::time::Duration;

use proptest::prelude::*;

use super::*;
use crate::conn::{CloseReason, Event};
use crate::packet::Packet;

struct Pair {
    sockets: [Socket; 2],
    addresses: [SocketAddr; 2],
    start: Instant,
}

impl Pair {
    fn new(reverse_addresses: bool) -> Self {
        let mut addresses = [10101, 10202].map(|port| SocketAddr::from(([192, 0, 2, 1], port)));
        if reverse_addresses {
            addresses.reverse();
        }
        Self {
            sockets: std::array::from_fn(|_| {
                Socket::with_incoming_config(
                    Config {
                        connect_timeout: Duration::from_millis(10),
                        max_retries: 3,
                        keepalive_interval: Duration::ZERO,
                        ..Config::default()
                    },
                    IncomingConfig {
                        syn_recv_timeout: Duration::from_millis(45),
                        ..IncomingConfig::default()
                    },
                )
            }),
            addresses,
            start: Instant::now(),
        }
    }

    fn time(&self, millis: u64) -> Time {
        Time {
            now: self.start + Duration::from_millis(millis),
            timestamp_microseconds: millis as u32 * 1000,
        }
    }

    fn connect(&mut self, side: usize, (id, seq): (u16, u16), millis: u64) -> ConnectionKey {
        let time = self.time(millis);
        self.sockets[side]
            .connect_holepunch(self.addresses[1 - side], id, seq, time.now)
            .unwrap()
    }

    fn transmit(&mut self, side: usize, millis: u64) -> Option<Transmit> {
        let time = self.time(millis);
        self.sockets[side].poll_transmit(time)
    }

    fn deliver(&mut self, from: usize, tx: Transmit, millis: u64) -> Received {
        assert_eq!(tx.remote, self.addresses[1 - from]);
        let time = self.time(millis);
        self.sockets[1 - from]
            .handle_datagram(self.addresses[from], tx.datagram, time, || 500)
            .unwrap()
    }

    fn exchange(&mut self, millis: u64) {
        for _ in 0..16 {
            let txs = [self.transmit(0, millis), self.transmit(1, millis)];
            if txs.iter().all(Option::is_none) {
                return;
            }
            for (side, tx) in txs.into_iter().enumerate() {
                if let Some(tx) = tx {
                    let header = header(&tx);
                    assert_ne!(header.packet_type, PacketType::Reset);
                    assert!(matches!(
                        self.deliver(side, tx, millis),
                        Received::Routed(_)
                    ));
                }
            }
        }
        panic!("packets did not quiesce");
    }

    fn timeout(&mut self, millis: u64) {
        let time = self.time(millis);
        for socket in &mut self.sockets {
            socket.handle_timeout(time.now);
        }
    }

    fn assert_established(&self, keys: [ConnectionKey; 2], winner: usize, id: u16) {
        for (side, key) in keys.into_iter().enumerate() {
            let socket = &self.sockets[side];
            assert_eq!(socket.connections.len(), 1);
            assert_eq!(socket.half_open, 0);
            assert_eq!(socket.incoming, 0);
            let conn = socket.connection(key).unwrap();
            assert_eq!(conn.state(), State::Connected);
            let pair = (id, id.wrapping_add(1));
            assert_eq!(
                (conn.recv_id(), conn.send_id()),
                if side == winner {
                    pair
                } else {
                    (pair.1, pair.0)
                }
            );
        }
    }
}

fn header(tx: &Transmit) -> Header {
    Packet::decode(&tx.datagram).unwrap().header
}

#[test]
fn crossed_syns_choose_the_same_ids_and_carry_data_both_ways() {
    for proposals in [
        [(5, 3), (65_000, 9)],
        [(65_000, 3), (5, 9)],
        [(6, 3), (5, 9)],
        [(0, 3), (u16::MAX, 9)],
        [(u16::MAX, 3), (u16::MAX, 9)],
        [(u16::MAX, 9), (u16::MAX, 3)],
    ] {
        for reverse in [false, true] {
            let mut pair = Pair::new(reverse);
            let keys = [
                pair.connect(0, proposals[0], 0),
                pair.connect(1, proposals[1], 0),
            ];
            let winner = usize::from(proposals[0] > proposals[1]);
            let syns = [pair.transmit(0, 0).unwrap(), pair.transmit(1, 0).unwrap()];
            for (side, syn) in syns.into_iter().enumerate() {
                assert_eq!(header(&syn).packet_type, PacketType::Syn);
                let expected = if side == winner {
                    Received::Routed(keys[1 - side])
                } else {
                    Received::Ignored
                };
                assert_eq!(pair.deliver(side, syn, 1), expected);
            }
            let payloads = [
                Bytes::from_static(b"one way"),
                Bytes::from_static(b"the other way"),
            ];
            for (side, payload) in payloads.iter().enumerate() {
                let conn = pair.sockets[side].connection_mut(keys[side]).unwrap();
                assert_eq!(conn.write(payload.clone()), payload.len());
            }
            pair.exchange(2);
            pair.assert_established(keys, winner, proposals[winner].0);
            for (side, key) in keys.into_iter().enumerate() {
                let conn = pair.sockets[side].connection_mut(key).unwrap();
                assert_eq!(conn.poll_event(), Some(Event::Connected));
                assert_eq!(conn.read().as_ref(), Some(&payloads[1 - side]));
            }
            pair.timeout(20);
            pair.exchange(20);
        }
    }
}

#[test]
fn losing_syn_can_be_missing_or_arrive_after_the_handshake() {
    for deliver_loser in [false, true] {
        let mut pair = Pair::new(false);
        let keys = [pair.connect(0, (100, 1), 0), pair.connect(1, (200, 2), 0)];
        let winner_syn = pair.transmit(0, 0).unwrap();
        let loser_syn = pair.transmit(1, 0).unwrap();
        assert_eq!(pair.deliver(0, winner_syn, 1), Received::Routed(keys[1]));
        pair.exchange(2);
        if deliver_loser {
            assert_eq!(pair.deliver(1, loser_syn, 3), Received::Ignored);
            assert!(pair.transmit(0, 3).is_none());
        }
        pair.assert_established(keys, 0, 100);
    }
}

#[test]
fn losing_peer_adopts_a_retry_of_the_winning_syn() {
    let mut pair = Pair::new(false);
    let keys = [pair.connect(0, (100, 1), 0), pair.connect(1, (200, 2), 0)];
    let dropped = pair.transmit(0, 0).unwrap();
    let loser_syn = pair.transmit(1, 0).unwrap();
    assert_eq!(pair.deliver(1, loser_syn, 1), Received::Ignored);

    pair.timeout(10);
    let retry = pair.transmit(0, 10).unwrap();
    assert_eq!(header(&retry).seq_nr, header(&dropped).seq_nr);
    assert_eq!(pair.deliver(0, retry, 11), Received::Routed(keys[1]));
    pair.exchange(11);
    pair.assert_established(keys, 0, 100);
}

#[test]
fn retransmits_are_idempotent_before_and_after_confirmation() {
    let mut pair = Pair::new(false);
    let keys = [pair.connect(0, (100, 1), 0), pair.connect(1, (200, 2), 0)];
    let winner_syn = pair.transmit(0, 0).unwrap();
    let loser_syn = pair.transmit(1, 0).unwrap();
    assert_eq!(
        pair.deliver(0, winner_syn.clone(), 1),
        Received::Routed(keys[1])
    );
    let first = header(&pair.transmit(1, 1).unwrap());
    for millis in [2, 3] {
        assert_eq!(
            pair.deliver(0, winner_syn.clone(), millis),
            Received::Routed(keys[1])
        );
        let repeated = header(&pair.transmit(1, millis).unwrap());
        assert_eq!(first.packet_type, repeated.packet_type);
        assert_eq!(
            (first.connection_id, first.seq_nr, first.ack_nr),
            (repeated.connection_id, repeated.seq_nr, repeated.ack_nr)
        );
    }
    assert_eq!(
        pair.deliver(0, winner_syn.clone(), 4),
        Received::Routed(keys[1])
    );
    pair.exchange(4);
    for (from, syn) in [winner_syn, loser_syn].into_iter().enumerate() {
        assert_eq!(pair.deliver(from, syn, 5), Received::Ignored);
        assert!(pair.transmit(1 - from, 5).is_none());
    }
    pair.assert_established(keys, 0, 100);
}

#[test]
fn an_incoming_syn_wins_over_an_unsent_local_syn() {
    let mut pair = Pair::new(false);
    let keys = [pair.connect(0, (200, 1), 0), pair.connect(1, (100, 2), 0)];
    let queued = Bytes::from_static(b"queued before the merge");
    assert_eq!(
        pair.sockets[1]
            .connection_mut(keys[1])
            .unwrap()
            .write(queued.clone()),
        queued.len()
    );
    let syn = pair.transmit(0, 0).unwrap();
    assert_eq!(pair.deliver(0, syn, 1), Received::Routed(keys[1]));
    let state = pair.transmit(1, 2).unwrap();
    assert_eq!(header(&state).packet_type, PacketType::State);
    pair.deliver(1, state, 3);
    pair.exchange(4);
    pair.assert_established(keys, 0, 200);
    assert_eq!(
        pair.sockets[0].connection_mut(keys[0]).unwrap().read(),
        Some(queued)
    );
}

#[test]
fn connect_claims_an_early_incoming_syn_even_after_confirmation() {
    for confirm_first in [false, true] {
        let mut pair = Pair::new(false);
        let init = pair.connect(0, (200, 1), 0);
        let syn = pair.transmit(0, 0).unwrap();
        let Received::Accepted(early) = pair.deliver(0, syn, 1) else {
            panic!("expected early incoming connection");
        };
        if confirm_first {
            pair.exchange(2);
            assert_eq!(pair.sockets[1].incoming, 1);
        } else {
            assert_eq!(pair.sockets[1].half_open, 1);
        }
        let claimed = pair.connect(1, (100, 2), 3);
        assert_eq!(claimed, early);
        pair.exchange(4);
        pair.assert_established([init, claimed], 0, 200);
    }
}

#[test]
fn a_merge_cannot_steal_a_wire_id_from_a_normal_connection() {
    let mut pair = Pair::new(false);
    let first = pair.connect(0, (9, 1), 0);
    let second = pair.connect(1, (40, 2), 0);
    let normal = pair.sockets[1]
        .connect(pair.addresses[0], 10, 3, pair.start)
        .unwrap();
    assert_eq!(header(&pair.transmit(1, 0).unwrap()).connection_id, 40);
    let syn = pair.transmit(0, 0).unwrap();
    assert_eq!(pair.deliver(0, syn, 1), Received::Ignored);
    for key in [first, second, normal] {
        let socket = &pair.sockets[usize::from(key != first)];
        assert_eq!(socket.connection(key).unwrap().recv_id(), key.recv_id);
    }
}

#[test]
fn removing_a_merged_connection_releases_the_stable_key_and_wire_ids() {
    let mut pair = Pair::new(false);
    pair.connect(0, (5, 1), 0);
    let loser = pair.connect(1, (23, 2), 0);
    pair.transmit(1, 0).unwrap();
    let syn = pair.transmit(0, 0).unwrap();
    assert_eq!(pair.deliver(0, syn, 1), Received::Routed(loser));
    let socket = &mut pair.sockets[1];
    let removed = socket.remove(loser).unwrap();
    assert_eq!((removed.recv_id(), removed.send_id()), (6, 5));
    assert!(socket.recv_routes.is_empty());
    assert!(socket.aliases.is_empty());
    assert!(socket.holepunch.is_empty());
    assert!(socket.poll_timeout().is_none());
    assert_eq!(pair.connect(1, (23, 2), 2), loser);
}

#[test]
fn a_stale_responder_alias_does_not_route_a_syn_to_another_connection() {
    let mut pair = Pair::new(false);
    pair.connect(0, (5, 1), 0);
    pair.sockets[0]
        .connect(pair.addresses[1], 23, 2, pair.start)
        .unwrap();
    let first_syn = pair.transmit(0, 0).unwrap();
    let second_syn = pair.transmit(0, 0).unwrap();
    let Received::Accepted(first) = pair.deliver(0, first_syn, 1) else {
        panic!("expected first incoming connection");
    };
    let Received::Accepted(second) = pair.deliver(0, second_syn.clone(), 1) else {
        panic!("expected separate incoming connection");
    };
    assert_eq!(pair.connect(1, (40, 3), 2), first);
    assert_eq!(
        pair.deliver(0, second_syn.clone(), 2),
        Received::Routed(second)
    );
    let alias = ConnectionKey {
        recv_id: header(&second_syn).connection_id,
        ..second
    };
    assert!(pair.sockets[1].connections.remove(&second).is_some());
    assert_eq!(pair.sockets[1].aliases.get(&alias), Some(&second));

    assert_eq!(pair.deliver(0, second_syn, 3), Received::Ignored);
    assert!(!pair.sockets[1].aliases.contains_key(&alias));
    assert_eq!(pair.sockets[1].holepunch.get(&first.remote), Some(&first));
}

#[test]
fn datagrams_for_a_missing_merged_connection_clear_stale_routes() {
    let mut pair = Pair::new(false);
    pair.connect(0, (5, 1), 0);
    let merged = pair.connect(1, (23, 2), 0);
    let syn = pair.transmit(0, 0).unwrap();
    assert_eq!(pair.deliver(0, syn.clone(), 1), Received::Routed(merged));
    let mut state = header(&syn);
    state.packet_type = PacketType::State;
    state.connection_id = state.connection_id.wrapping_add(1);
    let ack = Transmit {
        remote: syn.remote,
        datagram: state.encode_datagram(None, &[]),
    };
    let socket = &mut pair.sockets[1];
    assert!(socket.connection_mut(merged).is_some());
    assert!(socket.connections.remove(&merged).is_some());
    assert_eq!(socket.recv_routes.values().next(), Some(&merged));
    assert_eq!(socket.holepunch.get(&merged.remote), Some(&merged));

    assert_eq!(pair.deliver(0, syn, 2), Received::Ignored);
    assert!(pair.sockets[1].aliases.is_empty());
    assert!(pair.sockets[1].holepunch.is_empty());
    assert_eq!(pair.deliver(0, ack, 3), Received::Ignored);
    assert!(pair.sockets[1].recv_routes.is_empty());
    assert!(pair.transmit(1, 3).is_none());
}

#[test]
fn connecting_with_a_stale_holepunch_registration_returns_id_in_use() {
    let mut pair = Pair::new(false);
    let key = pair.connect(1, (23, 2), 0);
    let socket = &mut pair.sockets[1];
    assert!(socket.connections.remove(&key).is_some());
    assert_eq!(
        socket.connect_holepunch(key.remote, 40, 3, pair.start),
        Err(ConnectError::IdInUse)
    );
    assert!(socket.holepunch.is_empty());
}

#[test]
fn a_peer_that_accepts_a_separate_syn_can_use_either_winning_direction() {
    for ours in [100, 300] {
        let mut pair = Pair::new(false);
        let key = pair.connect(0, (ours, 70), 0);
        let peer_out = pair.sockets[1]
            .connect(pair.addresses[0], 200, 80, pair.start)
            .unwrap();
        let our_syn = pair.transmit(0, 0).unwrap();
        let peer_syn = pair.transmit(1, 0).unwrap();
        // Model libtorrent dispatching the unfamiliar SYN to a separate stream.
        let Received::Accepted(peer_in) = pair.deliver(0, our_syn, 1) else {
            panic!("ordinary socket should accept a separate incoming SYN");
        };
        let matched = pair.deliver(1, peer_syn, 1);
        let peer_key = if ours < 200 {
            assert_eq!(matched, Received::Ignored);
            peer_in
        } else {
            assert_eq!(matched, Received::Routed(key));
            peer_out
        };
        pair.exchange(2);
        let conn = pair.sockets[0].connection(key).unwrap();
        let peer = pair.sockets[1].connection(peer_key).unwrap();
        assert_eq!(pair.sockets[0].connections.len(), 1);
        assert_eq!(
            (conn.state(), peer.state()),
            (State::Connected, State::Connected)
        );
        assert_eq!(
            (conn.recv_id(), conn.send_id()),
            (peer.send_id(), peer.recv_id())
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn reordered_and_dropped_syns_merge_or_time_out(
        id in any::<u16>(),
        other in any::<u16>(),
        seq in any::<u16>(),
        other_seq in any::<u16>(),
        id_relation in 0..4_u8,
        same_seq in any::<bool>(),
        reverse in any::<bool>(),
        schedules in prop::array::uniform2(prop::array::uniform4(prop::option::of((0..24_u64, any::<u8>())))),
    ) {
        let other_id = match id_relation {
            0 => id,
            1 => id.wrapping_add(1),
            2 => id.wrapping_sub(1),
            _ => other,
        };
        let proposals = [(id, seq), (other_id, if same_seq { seq } else { other_seq })];
        let mut pair = Pair::new(reverse);
        let keys = [pair.connect(0, proposals[0], 0), pair.connect(1, proposals[1], 0)];
        let mut sent = [0; 2];
        let mut in_flight = Vec::new();
        for millis in 0..=210 {
            pair.timeout(millis);
            for side in 0..2 {
                while let Some(tx) = pair.transmit(side, millis) {
                    let pkt = header(&tx);
                    prop_assert_ne!(pkt.packet_type, PacketType::Reset);
                    if pkt.packet_type == PacketType::Syn {
                        if let Some((delay, priority)) = schedules[side][sent[side]] {
                            in_flight.push((millis + delay, priority, side, tx));
                        }
                        sent[side] += 1;
                    } else {
                        prop_assert_eq!(pair.deliver(side, tx, millis), Received::Routed(keys[1 - side]));
                    }
                }
            }
            in_flight.sort_by_key(|&(due, priority, ..)| (due, priority));
            let count = in_flight.partition_point(|&(due, ..)| due <= millis);
            for (_, _, side, packet) in in_flight.drain(..count) {
                let result = pair.deliver(side, packet, millis);
                prop_assert!(result == Received::Ignored || result == Received::Routed(keys[1 - side]));
            }
            prop_assert!(pair.sockets.iter().all(|socket| socket.connections.len() == 1));
        }
        let states = [0, 1].map(|side| pair.sockets[side].connection(keys[side]).unwrap().state());
        let winner = usize::from(proposals[0] > proposals[1]);
        let must_connect = proposals[0] != proposals[1] && schedules[winner].iter().any(Option::is_some);
        match states {
            [State::Connected, State::Connected] => {
                prop_assert!(must_connect);
                pair.assert_established(keys, winner, proposals[winner].0);
            }
            [State::Closed, State::Closed] => {
                prop_assert!(!must_connect);
                for (socket, key) in pair.sockets.iter_mut().zip(keys) {
                    let conn = socket.connection_mut(key).unwrap();
                    prop_assert_eq!(conn.poll_event(), Some(Event::Closed { reason: CloseReason::TimedOut }));
                    prop_assert!(conn.is_reapable());
                    socket.remove(key);
                    prop_assert!(socket.poll_timeout().is_none());
                }
            }
            _ => prop_assert!(false, "handshakes diverged: {states:?}"),
        }
    }
}
