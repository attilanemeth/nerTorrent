//! Run with `cargo bench -j 4 -p nt-bench --bench utp_delayed_ack`.
//! Both connections run on a virtual in-order link. Counts exclude handshake
//! traffic. The sender window fits the transfer to isolate ACK processing.

#![forbid(unsafe_code)]

use std::hint::black_box;
use std::time::{Duration, Instant};

use bytes::Bytes;
use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use nt_utp::conn::Connection;
use nt_utp::packet::Packet;
use nt_utp::{Config, Time};

const PACKETS: u32 = 4096;
const MSS: usize = 1200;
const TRANSFER_BYTES: usize = PACKETS as usize * MSS;

fn at(start: Instant, micros: u32) -> Time {
    Time {
        now: start + Duration::from_micros(u64::from(micros)),
        timestamp_microseconds: micros,
    }
}

fn prepare(start: Instant, delay: Duration, payload: &Bytes) -> (Connection, Connection) {
    let config = Config {
        delayed_ack_timeout: delay,
        max_payload_size: MSS,
        initial_cwnd_mss: PACKETS as usize,
        send_buffer_bytes: TRANSFER_BYTES,
        ..Config::default()
    };
    let mut sender = Connection::connect(config.clone(), 17, 100, start);
    let syn = sender.poll_transmit(at(start, 0)).expect("send SYN");
    let mut receiver = Connection::accept(
        config,
        Packet::decode(&syn.datagram).expect("decode SYN"),
        100,
        at(start, 10),
    )
    .expect("accept SYN");
    let reply = receiver
        .poll_transmit(at(start, 10))
        .expect("send handshake response");
    sender
        .handle_datagram(reply.datagram, at(start, 20))
        .expect("receive handshake response");
    let confirm = sender
        .poll_transmit(at(start, 20))
        .expect("send handshake confirmation");
    receiver
        .handle_datagram(confirm.datagram, at(start, 30))
        .expect("receive handshake confirmation");
    assert_eq!(sender.write(payload.clone()), TRANSFER_BYTES);
    (sender, receiver)
}

fn transfer(start: Instant, sender: &mut Connection, receiver: &mut Connection) -> u32 {
    let mut acks = 0;
    let mut delivered = 0;
    for index in 0..PACKETS {
        let sent = 100 * (index + 1);
        let data = sender.poll_transmit(at(start, sent)).expect("send DATA");
        let arrival = at(start, sent + 10);
        receiver
            .handle_datagram(data.datagram, arrival)
            .expect("receive DATA");
        delivered += receiver.read().expect("read DATA").len();
        if let Some(ack) = receiver.poll_transmit(arrival) {
            acks += 1;
            sender
                .handle_datagram(ack.datagram, at(start, sent + 20))
                .expect("receive ACK");
        }
    }
    assert_eq!(delivered, TRANSFER_BYTES);
    acks
}

fn delayed_ack(c: &mut Criterion) {
    let start = Instant::now();
    let payload = Bytes::from(vec![0xa7; TRANSFER_BYTES]);
    let mut group = c.benchmark_group("utp_ack_datagrams");
    group.throughput(Throughput::Bytes(TRANSFER_BYTES as u64));
    for (name, delay, expected) in [
        ("immediate", Duration::ZERO, PACKETS),
        (
            "delayed",
            Config::default().delayed_ack_timeout,
            PACKETS / 2,
        ),
    ] {
        let (mut sender, mut receiver) = prepare(start, delay, &payload);
        let acks = transfer(start, &mut sender, &mut receiver);
        assert_eq!(acks, expected);
        assert_eq!(
            sender.write(payload.clone()),
            TRANSFER_BYTES,
            "all DATA acknowledged"
        );
        eprintln!("{name}: {acks} ACK datagrams per {PACKETS} DATA packets");
        group.bench_function(name, |b| {
            b.iter_batched_ref(
                || prepare(start, delay, &payload),
                |(sender, receiver)| black_box(transfer(start, sender, receiver)),
                BatchSize::SmallInput,
            );
        });
    }
    group.finish();
}

criterion_group!(benches, delayed_ack);
criterion_main!(benches);
