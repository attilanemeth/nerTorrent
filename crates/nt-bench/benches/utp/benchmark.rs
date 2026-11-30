//! Run with `cargo bench -p nt-bench --bench utp`.
//!
//! Both ends of the perfect link run on the benchmark thread. The transfer
//! counts delivered application bytes once and excludes handshake setup.
//! Bulk cases report DATA and ACK datagrams per delivered MiB.

use std::hint::black_box;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant};

use bytes::Bytes;
use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use nt_utp::conn::{Connection, State};
use nt_utp::packet::{HEADER_LEN, Header, Packet, PacketType, SelectiveAck};
use nt_utp::pmtu::{MAX_PAYLOAD_SIZE, PmtuConfig};
use nt_utp::socket::Socket;
use nt_utp::{Config, Time};

const IDLE_CONNECTIONS: u16 = 2000;
const MIB: usize = 1024 * 1024;
const TRANSFER_BYTES: usize = 16 * MIB;

fn packet_codec(c: &mut Criterion) {
    let payload = [0xa7; 1332];
    let header = Header {
        packet_type: PacketType::Data,
        connection_id: 42,
        timestamp_microseconds: 30_000,
        timestamp_difference_microseconds: 1000,
        wnd_size: 64 * 1024,
        seq_nr: 15,
        ack_nr: u16::MAX,
    };
    let bits = [0b1010_1010; 32];
    let sack = SelectiveAck::new(&bits).expect("valid SACK fixture");
    let mut group = c.benchmark_group("utp_packet");
    for (name, selective_ack) in [("data", None), ("data_with_sack", Some(sack))] {
        let packet = Packet {
            header,
            selective_ack,
            payload: &payload,
        };
        let wire = packet.encode().expect("valid packet fixture");
        group.throughput(Throughput::Bytes(wire.len() as u64));
        group.bench_function(format!("{name}/encode"), |b| {
            b.iter(|| black_box(packet).encode().expect("encode DATA"));
        });
        group.bench_function(format!("{name}/decode"), |b| {
            b.iter(|| Packet::decode(black_box(&wire)).expect("decode DATA"));
        });
    }
    group.finish();
}

fn at(start: Instant, microseconds: u32) -> Time {
    Time {
        now: start + Duration::from_micros(u64::from(microseconds)),
        timestamp_microseconds: microseconds,
    }
}

fn accept(config: Config, syn: &Bytes, time: Time) -> Connection {
    let packet = Packet::decode(syn).expect("decode SYN");
    Connection::accept(config, packet, 21, time).expect("accept SYN")
}

fn pair(start: Instant, config: Config, pmtu: Option<PmtuConfig>) -> (Connection, Connection) {
    let mut sender = Connection::connect(config.clone(), 10, 11, start);
    if let Some(pmtu) = pmtu {
        sender.set_pmtu_discovery(pmtu);
    }
    let syn = sender.poll_transmit(at(start, 0)).expect("send SYN");
    let mut receiver = accept(config, &syn.datagram, at(start, 1000));
    let reply = receiver
        .poll_transmit(at(start, 1000))
        .expect("reply to SYN");
    sender
        .handle_datagram(reply.datagram, at(start, 2000))
        .expect("receive SYN reply");
    let confirmation = sender
        .poll_transmit(at(start, 2000))
        .expect("confirm handshake");
    receiver
        .handle_datagram(confirmation.datagram, at(start, 3000))
        .expect("receive handshake confirmation");
    assert_eq!(receiver.state(), State::Connected);
    (sender, receiver)
}

fn transfer(
    (sender, receiver): &mut (Connection, Connection),
    payload: &Bytes,
    start: Instant,
    mut deliver_data: impl FnMut(&mut Connection, &mut Connection, Time, Time) -> bool,
) -> (usize, usize) {
    let mut written = 0;
    let mut delivered = 0;
    let mut data_datagrams = 0;
    let mut ack_datagrams = 0;
    let mut tick = 4000;
    while delivered < payload.len() {
        if written < payload.len() {
            written += sender.write(payload.slice(written..));
        }

        let previous = delivered;
        let send = at(start, tick);
        let receive = at(start, tick + 1000);
        while deliver_data(sender, receiver, send, receive) {
            data_datagrams += 1;
            while let Some(chunk) = receiver.read() {
                delivered += black_box(chunk).len();
            }
        }
        assert!(delivered > previous, "perfect link stalled");
        tick += 2000;
        let ack = receiver.poll_transmit(receive).expect("acknowledge DATA");
        ack_datagrams += 1;
        sender
            .handle_datagram(ack.datagram, at(start, tick))
            .expect("receive DATA acknowledgment");
    }
    assert_eq!(delivered, payload.len());
    (data_datagrams, ack_datagrams)
}

fn bulk_transfer(c: &mut Criterion) {
    let payload = Bytes::from(vec![0xa7; TRANSFER_BYTES]);
    let start = Instant::now();
    let mut group = c.benchmark_group("utp_connection");
    group.throughput(Throughput::Bytes(TRANSFER_BYTES as u64));
    let allocated = |sender: &mut Connection, receiver: &mut Connection, send, receive| {
        let Some(data) = sender.poll_transmit(send) else {
            return false;
        };
        receiver
            .handle_datagram(data.datagram, receive)
            .expect("receive DATA");
        true
    };
    for (name, mss) in [
        ("perfect_link", 1332),
        ("perfect_link_8192", 8 * 1024),
        ("perfect_link_16384", 16 * 1024),
    ] {
        let make_pair = || {
            pair(
                start,
                Config {
                    max_payload_size: mss,
                    delayed_ack_timeout: std::time::Duration::ZERO,
                    ..Config::default()
                },
                None,
            )
        };
        let (data, ack) = transfer(&mut make_pair(), &payload, start, allocated);
        report_datagrams(&format!("{mss} B payload"), data, ack);
        group.bench_function(name, |b| {
            b.iter_batched_ref(
                make_pair,
                |connections| {
                    transfer(connections, &payload, start, allocated);
                },
                BatchSize::LargeInput,
            );
        });
    }

    let mut datagram = Vec::with_capacity(HEADER_LEN + MAX_PAYLOAD_SIZE);
    let make_pair = || {
        pair(
            start,
            immediate_acks(),
            Some(PmtuConfig::new(MAX_PAYLOAD_SIZE)),
        )
    };
    let mut reusable = |sender: &mut Connection, receiver: &mut Connection, send, receive| {
        if !sender.poll_transmit_into(send, &mut datagram) {
            return false;
        }
        // Borrow the sender's scratch buffer to simulate UDP receive ownership.
        // The receiving peer copies accepted DATA into its own read queue.
        receiver
            .handle_packet(&datagram, receive)
            .expect("receive DATA");
        true
    };
    let mut connections = make_pair();
    let (data, ack) = transfer(&mut connections, &payload, start, &mut reusable);
    assert_eq!(connections.0.max_payload_size(), MAX_PAYLOAD_SIZE);
    report_datagrams("automatic PMTU, reusable DATA buffer", data, ack);
    group.bench_function("automatic_pmtu_reusable", |b| {
        b.iter_batched_ref(
            make_pair,
            |connections| {
                transfer(connections, &payload, start, &mut reusable);
            },
            BatchSize::LargeInput,
        );
    });
    group.finish();
}

fn report_datagrams(case: &str, data: usize, ack: usize) {
    let mib = TRANSFER_BYTES as f64 / MIB as f64;
    eprintln!(
        "uTP {case}: {:.2} datagrams/MiB ({:.2} DATA + {:.2} ACK)",
        (data + ack) as f64 / mib,
        data as f64 / mib,
        ack as f64 / mib,
    );
}

fn idle_connections(c: &mut Criterion) {
    let start = Instant::now();
    let config = immediate_acks();
    let mut socket = Socket::new(config.clone());
    for port in 1..=IDLE_CONNECTIONS {
        let remote = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
        let key = socket.connect(remote, 10, 11, start).expect("connect peer");
        let syn = socket.poll_transmit(at(start, 0)).expect("send SYN");
        let mut peer = accept(config.clone(), &syn.datagram, at(start, 1000));
        let reply = peer.poll_transmit(at(start, 1000)).expect("reply to SYN");
        socket
            .handle_datagram(remote, reply.datagram, at(start, 2000), || 0)
            .expect("receive SYN reply");
        assert_eq!(
            socket.connection(key).map(Connection::state),
            Some(State::Connected)
        );
        let confirmation = socket
            .poll_transmit(at(start, 2000))
            .expect("confirm handshake");
        peer.handle_datagram(confirmation.datagram, at(start, 3000))
            .expect("receive handshake confirmation");
        assert_eq!(peer.state(), State::Connected);
    }

    // Repeat a tick before the first keepalive to measure idle polling separately
    // from work done on timer expiration or datagram transmission.
    let tick = at(start, 1_000_000);
    assert!(socket.poll_timeout().is_some_and(|when| when > tick.now));
    assert!(socket.poll_transmit(tick).is_none());
    c.bench_function("utp_socket/idle_2000_tick", |b| {
        b.iter(|| {
            black_box(black_box(&socket).poll_timeout());
            socket.handle_timeout(black_box(tick.now));
            black_box(socket.poll_transmit(black_box(tick)));
        });
    });
}

criterion_group!(benches, packet_codec, bulk_transfer, idle_connections);
criterion_main!(benches);

/// This driver loop answers every packet synchronously and never advances time for the
/// delayed-ACK timer, so it keeps the immediate-ACK behaviour it was written for; the
/// `utp_delayed_ack` bench covers delayed ACKs.
fn immediate_acks() -> Config {
    Config {
        delayed_ack_timeout: std::time::Duration::ZERO,
        ..Config::default()
    }
}
