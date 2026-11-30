//! Two uTP socket owners exchanging data through the production UDP mux on IPv4 loopback.
//! Run with `cargo bench -p nt-bench --features udp-bench-counters --bench utp_loopback`.
//! The benchmark drives the sans-IO socket using the session's loopback and Ethernet
//! PMTU settings, input/output batch limits and single deadline per socket.
//! Measurements include handshake and FIN exchange, excluding socket setup and teardown.

use std::future::poll_fn;
use std::hint::black_box;
use std::net::{Ipv4Addr, SocketAddr};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use nt_bench::proc::CpuTimes;
use nt_net::udp::{self, Class, Datagram, Receiver, Stats, TrySendError, UdpMux, UdpSender};
use nt_utp::conn::{CloseReason, Event, State};
use nt_utp::packet::PacketType;
use nt_utp::pmtu::{MAX_PAYLOAD_SIZE, PmtuConfig};
use nt_utp::socket::{ConnectionKey, Received, Socket, Transmit};
use nt_utp::{Config, Time};
use tokio::runtime::{Builder, Runtime};
use tokio::time::{sleep, timeout};

const MIB: usize = 1024 * 1024;
const TRANSFER_MIB: usize = 64;
const TRANSFER_BYTES: usize = TRANSFER_MIB * MIB;
static WRITE_CHUNK: [u8; 32 * 1024] = [0xa7; 32 * 1024];
const INPUT_BATCH: usize = 128;
const OUTPUT_BATCH: usize = 32;
const MIN_TIMER_GAP: Duration = Duration::from_micros(500);
const TRANSFER_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Default)]
struct DriverCounts {
    timers: u64,
    data: u64,
    state: u64,
    encoded: u64,
}

struct Endpoint {
    socket: Socket,
    send: UdpSender,
    recv: Receiver,
    key: Option<ConnectionKey>,
    source: bool,
    closing: bool,
    bytes: usize,
    counts: DriverCounts,
    started: Instant,
}

impl Endpoint {
    fn new(mux: &UdpMux, recv: Receiver, pmtu: PmtuConfig, source: bool) -> Self {
        let mut socket = Socket::new(Config {
            send_buffer_bytes: 512 * 1024,
            receive_buffer_bytes: 512 * 1024,
            ..Config::default()
        });
        socket.set_pmtu_discovery(pmtu);
        Self {
            socket,
            send: mux.sender(),
            recv,
            key: None,
            source,
            closing: false,
            bytes: 0,
            counts: DriverCounts::default(),
            started: Instant::now(),
        }
    }

    fn time(&self) -> Time {
        let now = Instant::now();
        Time {
            now,
            timestamp_microseconds: now.duration_since(self.started).as_micros() as u32,
        }
    }

    fn input(&mut self, datagram: Datagram) {
        let received = self
            .socket
            .handle_datagram(datagram.source, datagram.payload, self.time(), || 100)
            .expect("valid loopback uTP packet");
        if let Received::Accepted(key) = received {
            assert!(self.key.replace(key).is_none());
        }
    }

    fn service(&mut self) -> bool {
        let Some(key) = self.key else {
            return false;
        };
        let conn = self.socket.connection_mut(key).expect("one connection");
        assert_ne!(conn.state(), State::Reset, "loopback connection reset");
        if self.source {
            if !self.closing && conn.state() == State::Connected {
                while self.bytes < TRANSFER_BYTES {
                    let len = (TRANSFER_BYTES - self.bytes).min(WRITE_CHUNK.len());
                    let accepted = conn.write(Bytes::from_static(&WRITE_CHUNK[..len]));
                    self.bytes += accepted;
                    if accepted < len {
                        break;
                    }
                }
                if self.bytes == TRANSFER_BYTES {
                    conn.close();
                    self.closing = true;
                }
            }
        } else {
            // Receiving FIN in order also queues the local FIN.
            while let Some(chunk) = conn.read() {
                self.bytes += black_box(chunk).len();
            }
            assert!(self.bytes <= TRANSFER_BYTES);
        }
        while let Some(event) = conn.poll_event() {
            if let Event::Closed { reason } = event {
                assert_eq!(reason, CloseReason::Finished);
            }
        }
        conn.state() == State::Closed
    }

    fn transmit(&mut self) -> (Option<Transmit>, bool) {
        let time = self.time();
        for _ in 0..OUTPUT_BATCH {
            let Some(out) = self.socket.poll_transmit(time) else {
                return (None, false);
            };
            self.counts.encoded += 1;
            match out.datagram[0] >> 4 {
                kind if kind == PacketType::Data as u8 => self.counts.data += 1,
                kind if kind == PacketType::State as u8 => self.counts.state += 1,
                _ => {}
            }
            match self.send.try_send(Class::Utp, out.remote, out.datagram) {
                Ok(()) => {}
                Err(TrySendError::Full(datagram)) => {
                    return (Some(Transmit { datagram, ..out }), false);
                }
                Err(err) => panic!("loopback send: {err:?}"),
            }
        }
        (None, true)
    }

    async fn run(mut self) -> DriverCounts {
        let timer = sleep(TRANSFER_TIMEOUT);
        tokio::pin!(timer);
        let mut armed = None;
        let mut last_timeout = self.started;
        let (mut out, mut more) = self.transmit();
        loop {
            let want = self
                .socket
                .poll_timeout()
                .map(|due| due.max(last_timeout + MIN_TIMER_GAP));
            if want != armed {
                armed = want;
                if let Some(due) = want {
                    timer.as_mut().reset(due.into());
                }
            }
            tokio::select! {
                datagram = self.recv.recv() => {
                    self.input(datagram.expect("running UDP mux"));
                    for _ in 0..INPUT_BATCH {
                        let Ok(datagram) = self.recv.try_recv() else { break };
                        self.input(datagram);
                    }
                }
                () = send_pending(&self.send, out.as_ref()), if out.is_some() => {
                    out = None;
                }
                () = std::future::ready(()), if more => {}
                () = &mut timer, if armed.is_some() => {
                    armed = None;
                    last_timeout = Instant::now();
                    self.socket.handle_timeout(last_timeout);
                    self.counts.timers += 1;
                }
            }
            let closed = self.service();
            if out.is_none() {
                (out, more) = self.transmit();
                if closed && out.is_none() && !more {
                    assert_eq!(self.bytes, TRANSFER_BYTES);
                    return self.counts;
                }
            }
            tokio::task::consume_budget().await;
        }
    }
}

async fn send_pending(send: &UdpSender, out: Option<&Transmit>) {
    if let Some(out) = out {
        send.send(Class::Utp, out.remote, out.datagram.clone())
            .await
            .expect("queue loopback datagram");
    }
}

fn cpu_times() -> Option<CpuTimes> {
    #[cfg(unix)]
    {
        use nix::sys::resource::{UsageWho, getrusage};
        use nix::sys::time::TimeValLike;

        let usage = getrusage(UsageWho::RUSAGE_SELF).ok()?;
        let duration = |micros| u64::try_from(micros).ok().map(Duration::from_micros);
        Some(CpuTimes {
            user: duration(usage.user_time().num_microseconds())?,
            sys: duration(usage.system_time().num_microseconds())?,
        })
    }
    #[cfg(not(unix))]
    None
}

async fn count_polls<F: Future>(task: F, polls: Option<Arc<AtomicU64>>) -> F::Output {
    let Some(polls) = polls else {
        return task.await;
    };
    let mut task = pin!(task);
    poll_fn(|cx| {
        polls.fetch_add(1, Ordering::Relaxed);
        task.as_mut().poll(cx)
    })
    .await
}

async fn transfer(pmtu: PmtuConfig, report: bool) -> Duration {
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let (a, a_rx) = UdpMux::bind(addr, udp::Config::default()).expect("bind UDP mux on 127.0.0.1");
    let (b, b_rx) = UdpMux::bind(addr, udp::Config::default()).expect("bind UDP mux on 127.0.0.1");
    let mut source = Endpoint::new(&a, a_rx.utp, pmtu, true);
    let sink = Endpoint::new(&b, b_rx.utp, pmtu, false);
    let stats = [a.stats(), b.stats()];
    source.key = Some(
        source
            .socket
            .connect(b.local_addr(), 42, 10, Instant::now())
            .expect("open uTP connection"),
    );
    let mux_polls = report.then(Arc::<AtomicU64>::default);
    let driver_polls = report.then(Arc::<AtomicU64>::default);
    let a_mux = tokio::spawn(count_polls(a.run(), mux_polls.clone()));
    let b_mux = tokio::spawn(count_polls(b.run(), mux_polls.clone()));
    let cpu_start = report.then(cpu_times).flatten();
    let start = Instant::now();
    let a = tokio::spawn(count_polls(source.run(), driver_polls.clone()));
    let b = tokio::spawn(count_polls(sink.run(), driver_polls.clone()));
    let (a, b) = timeout(TRANSFER_TIMEOUT, async { tokio::join!(a, b) })
        .await
        .expect("loopback transfer deadline");
    let elapsed = start.elapsed();
    let cpu = cpu_start.and_then(|start| cpu_times().map(|end| end.since(start)));

    a_mux.abort();
    b_mux.abort();
    for task in [a_mux, b_mux] {
        if let Ok(result) = task.await {
            result.expect("UDP mux");
        }
    }
    let drivers = [a.expect("source driver"), b.expect("sink driver")];
    if let (Some(mux_polls), Some(driver_polls)) = (mux_polls, driver_polls) {
        report_transfer(elapsed, &stats, &drivers, cpu);
        eprintln!(
            "task polls/MiB {:.2} mux, {:.2} uTP driver",
            mux_polls.load(Ordering::Relaxed) as f64 / TRANSFER_MIB as f64,
            driver_polls.load(Ordering::Relaxed) as f64 / TRANSFER_MIB as f64,
        );
    }
    elapsed
}

fn report_transfer(
    elapsed: Duration,
    stats: &[Stats],
    drivers: &[DriverCounts],
    cpu: Option<CpuTimes>,
) {
    let per_mib = |total: u64| total as f64 / TRANSFER_MIB as f64;
    let mut send = 0;
    let mut recv = 0;
    let mut receive_allocs = 0;
    let mut dropped = 0;
    for stats in stats {
        let counts = stats.bench_counts();
        send += counts.send_io_calls;
        recv += counts.receive_io_calls;
        receive_allocs += counts.receive_payload_allocations;
        dropped += stats.snapshot().class(Class::Utp).receive_dropped;
    }
    let sum = |field: fn(&DriverCounts) -> u64| drivers.iter().map(field).sum::<u64>();
    let encoded = sum(|count| count.encoded);
    let allocations = receive_allocs + encoded;
    eprintln!(
        "{:.1} MiB/s; UDP calls/MiB {:.2} (send {:.2}, recv {:.2}); timer expirations/MiB {:.2}; DATA/MiB {:.2}; STATE/MiB {:.2}; mux drops/MiB {:.2}; tracked payload allocations/MiB {:.2} ({:.2}/encoded datagram)",
        TRANSFER_MIB as f64 / elapsed.as_secs_f64(),
        per_mib(send + recv),
        per_mib(send),
        per_mib(recv),
        per_mib(sum(|count| count.timers)),
        per_mib(sum(|count| count.data)),
        per_mib(sum(|count| count.state)),
        per_mib(dropped),
        per_mib(allocations),
        allocations as f64 / encoded as f64,
    );
    if let Some(cpu) = cpu {
        eprintln!(
            "process getrusage user {:.3} ms/MiB, system {:.3} ms/MiB",
            cpu.user.as_secs_f64() * 1000.0 / TRANSFER_MIB as f64,
            cpu.sys.as_secs_f64() * 1000.0 / TRANSFER_MIB as f64
        );
    }
}

fn loopback(c: &mut Criterion) {
    let runtime: Runtime = Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("loopback runtime");
    let mut group = c.benchmark_group("utp_loopback");
    group
        .sample_size(10)
        .throughput(Throughput::Bytes(TRANSFER_BYTES as u64));
    for (name, pmtu) in [
        ("jumbo", PmtuConfig::new(MAX_PAYLOAD_SIZE)),
        (
            "mtu1500",
            PmtuConfig::from_link_mtu(1500, 20).expect("valid IPv4 MTU"),
        ),
    ] {
        let mut reported = false;
        group.bench_function(name, |b| {
            if !reported {
                eprintln!("utp_loopback/{name} ({TRANSFER_MIB} MiB)");
                runtime.block_on(transfer(pmtu, true));
                reported = true;
            }
            b.iter_custom(|iterations| {
                (0..iterations)
                    .map(|_| runtime.block_on(transfer(pmtu, false)))
                    .sum()
            });
        });
    }
    group.finish();
}

criterion_group!(benches, loopback);
criterion_main!(benches);
