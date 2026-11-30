//! End-to-end IPv4 loopback throughput for 1200-byte UDP payloads.
//!
//! Run with `cargo bench -p nt-bench --bench udp`. The direct Tokio baseline
//! uses the same packet size and burst length. Both paths count a packet
//! only after it reaches the receiving application.
//!
//! The `udp_mux_receive` group sends bursts of uTP-shaped datagrams from a
//! Tokio socket to the mux. Criterion reports delivered datagrams/s and the
//! mux counter reports receive backend calls per delivered datagram, including
//! empty reads on the macOS recvmsg path. Compare revisions with Criterion's
//! `--save-baseline` and `--baseline` options using the same traffic.

use std::hint::black_box;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use bytes::Bytes;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use nt_net::udp::{Class, Config, UdpMux};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::UdpSocket;
use tokio::runtime::{Builder, Runtime};
use tokio::time::timeout;

const PACKET_SIZE: usize = 1200;
const BURST: usize = 64;
// Bound the burst to 128 KiB of payload at 8 KiB per datagram.
const RECEIVE_BURST: usize = 16;

fn direct_receiver(bind: SocketAddr) -> UdpSocket {
    let socket =
        Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP)).expect("direct UDP receiver");
    // The timed receiver starts after the burst. Leave room for both the
    // payloads and the kernel's per-datagram bookkeeping.
    socket
        .set_recv_buffer_size(512 * 1024)
        .expect("configure direct UDP receive buffer");
    assert!(
        socket.recv_buffer_size().expect("direct UDP buffer size") >= 256 * 1024,
        "direct UDP receive buffer is too small for a {BURST}-datagram burst"
    );
    socket.bind(&bind.into()).expect("bind direct UDP receiver");
    socket.set_nonblocking(true).expect("nonblocking receiver");
    UdpSocket::from_std(socket.into()).expect("register direct UDP receiver")
}

fn udp(c: &mut Criterion) {
    let runtime = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("Tokio runtime");
    let bind = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let mut packet = [0; PACKET_SIZE];
    packet[0] = b'd';
    let packet = Bytes::copy_from_slice(&packet);
    let mut group = c.benchmark_group("udp_loopback_1200_bytes");
    group.throughput(Throughput::Elements(BURST as u64));

    let mut direct = None;
    group.bench_function("direct_tokio", |b| {
        let (direct_tx, direct_rx) = direct.get_or_insert_with(|| {
            runtime.block_on(async {
                (
                    UdpSocket::bind(bind).await.expect("direct UDP sender"),
                    direct_receiver(bind),
                )
            })
        });
        let direct_dest = direct_rx.local_addr().expect("direct UDP address");
        let mut buffer = [0; PACKET_SIZE];
        b.iter(|| {
            runtime.block_on(async {
                for _ in 0..BURST {
                    direct_tx
                        .send_to(&packet, direct_dest)
                        .await
                        .expect("send UDP datagram");
                }
                timeout(Duration::from_secs(3), async {
                    for _ in 0..BURST {
                        let (len, _) = direct_rx
                            .recv_from(&mut buffer)
                            .await
                            .expect("receive UDP datagram");
                        assert_eq!(len, PACKET_SIZE);
                        black_box(&buffer);
                    }
                })
                .await
                .expect("all direct UDP datagrams delivered");
            });
        });
    });

    let mut muxes = None;
    group.bench_function("mux_to_mux", |b| {
        let (sender, mux_dest, receivers, _, _) = muxes.get_or_insert_with(|| {
            let ((tx, _), (rx, receivers)) = runtime.block_on(async {
                (
                    UdpMux::bind(bind, Config::default()).expect("mux sender"),
                    UdpMux::bind(bind, Config::default()).expect("mux receiver"),
                )
            });
            let mux_dest = rx.local_addr();
            let sender = tx.sender();
            (
                sender,
                mux_dest,
                receivers,
                runtime.spawn(tx.run()),
                runtime.spawn(rx.run()),
            )
        });
        b.iter(|| {
            runtime.block_on(async {
                for _ in 0..BURST {
                    sender
                        .try_send(Class::Dht, *mux_dest, packet.clone())
                        .expect("enqueue UDP datagram");
                }
                timeout(Duration::from_secs(3), async {
                    for _ in 0..BURST {
                        let datagram = receivers.dht.recv().await.expect("receive mux datagram");
                        assert_eq!(datagram.payload.len(), PACKET_SIZE);
                        black_box(datagram);
                    }
                })
                .await
                .expect("all mux datagrams delivered");
            });
        });
    });
    if let Some((_, _, _, send_task, receive_task)) = muxes {
        send_task.abort();
        receive_task.abort();
    }
    group.finish();
    mux_receive(c, &runtime, bind);
}

fn mux_receive(c: &mut Criterion, runtime: &Runtime, bind: SocketAddr) {
    let mut group = c.benchmark_group("udp_mux_receive");
    group.throughput(Throughput::Elements(RECEIVE_BURST as u64));

    for size in [1332, 8 * 1024] {
        let mut fixture = None;
        let mut packet = vec![0; size];
        packet[0] = 0x01; // uTP DATA, version 1.
        let mut delivered = 0;
        group.bench_function(BenchmarkId::from_parameter(size), |b| {
            let (sender, dest, receiver, _, _) = fixture.get_or_insert_with(|| {
                let (sender, (mux, receivers)) = runtime.block_on(async {
                    (
                        UdpSocket::bind(bind).await.expect("loopback UDP sender"),
                        UdpMux::bind(bind, Config::default()).expect("loopback UDP mux"),
                    )
                });
                let dest = mux.local_addr();
                let stats = mux.stats();
                (sender, dest, receivers.utp, stats, runtime.spawn(mux.run()))
            });
            b.iter(|| {
                runtime.block_on(async {
                    for _ in 0..RECEIVE_BURST {
                        sender.send_to(&packet, *dest).await.expect("send datagram");
                    }
                    timeout(Duration::from_secs(3), async {
                        for _ in 0..RECEIVE_BURST {
                            let datagram = receiver.recv().await.expect("receive datagram");
                            assert_eq!(datagram.payload.len(), size);
                            black_box(datagram);
                        }
                    })
                    .await
                    .expect("all uTP datagrams delivered");
                });
                delivered += RECEIVE_BURST as u64;
            });
        });
        if let Some((_, _, _, stats, receive_task)) = fixture {
            receive_task.abort();
            let _ = runtime.block_on(receive_task);
            if delivered != 0 {
                let calls = stats.snapshot().receive_io_calls();
                eprintln!(
                    "udp_mux_receive/{size}: {:.3} receive calls/datagram ({calls} calls, {delivered} datagrams)",
                    calls as f64 / delivered as f64
                );
            }
        }
    }
    group.finish();
}

criterion_group!(benches, udp);
criterion_main!(benches);
