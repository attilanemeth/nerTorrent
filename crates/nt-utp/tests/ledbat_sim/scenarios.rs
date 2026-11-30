//! Deterministic end-to-end protocol simulations. Registered as a unit-test
//! module to read congestion windows and delay estimates without adding API.

#![forbid(unsafe_code)]

mod delayed_ack;
mod driver;
mod edges;
mod link;
mod reno;

use std::time::{Duration, Instant};

use driver::Sim;
use link::{BUFFER, LinkConfig, RATE};
use reno::Reno;

const MSS: usize = 1200;
const SEND_BUFFER: usize = 832 * MSS;
const MS: fn(u64) -> Duration = Duration::from_millis;
const SEC: fn(u64) -> Duration = Duration::from_secs;

fn mbps(bytes: usize, elapsed: Duration) -> f64 {
    bytes as f64 * 8.0 / elapsed.as_secs_f64() / 1_000_000.0
}

fn millis(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

fn percentile<T: Copy + Ord>(samples: &mut [T], percent: usize) -> T {
    samples.sort_unstable();
    samples[(samples.len() - 1) * percent / 100]
}

#[derive(Debug, Default)]
struct Traffic {
    utp: usize,
    tcp: usize,
}

impl Traffic {
    fn measure(sim: &Sim) -> Self {
        Self {
            utp: sim.received,
            tcp: sim.tcp_received(),
        }
    }

    fn since(&self, earlier: &Self) -> Self {
        Self {
            utp: self.utp - earlier.utp,
            tcp: self.tcp - earlier.tcp,
        }
    }

    fn utp_share(&self) -> f64 {
        self.utp as f64 / (self.utp + self.tcp) as f64
    }
}

fn coexistence(alone: u64, competing: u64) {
    let mut sim = Sim::new(Instant::now(), LinkConfig::default(), 100, Sim::config());
    let mut previous = Traffic::default();
    let mut intervals = Vec::new();
    let mut queue = Vec::new();
    let mut solo_window = Vec::new();
    let mut shared_window = Vec::new();
    let mut contested = Traffic::default();
    let mut yield_run = 0;
    let mut yield_time = None;
    println!(
        "| Virtual second | Queue p50 ms | Queue p95 ms | uTP Mb/s | TCP-like Mb/s | uTP share |"
    );
    println!("| ---: | ---: | ---: | ---: | ---: | ---: |");
    for second in 0..alone + competing {
        if second == alone {
            sim.tcp = Some(Reno::new());
        }
        for tick in 1..=100 {
            sim.run_until(SEC(second) + MS(10 * tick));
            queue.push(sim.link.queue_delay(sim.now));
        }
        let total = Traffic::measure(&sim);
        let interval = total.since(&previous);
        previous = total;
        let p50 = percentile(&mut queue, 50);
        let p95 = percentile(&mut queue, 95);
        println!(
            "| {second}–{} | {:.1} | {:.1} | {:.2} | {:.2} | {:.1}% |",
            second + 1,
            millis(p50),
            millis(p95),
            mbps(interval.utp, SEC(1)),
            mbps(interval.tcp, SEC(1)),
            100.0 * interval.utp_share()
        );
        if (alone - 5..alone).contains(&second) {
            solo_window.extend_from_slice(&queue);
        } else if second >= alone {
            if interval.utp_share() <= 0.25 {
                yield_run += 1;
                if yield_run == 3 {
                    yield_time.get_or_insert(second + 1 - alone);
                }
            } else {
                yield_run = 0;
            }
            if second >= alone + 10 {
                shared_window.extend_from_slice(&queue);
                contested.utp += interval.utp;
                contested.tcp += interval.tcp;
            }
        }
        intervals.push(interval);
        queue.clear();
    }

    let solo_p10 = percentile(&mut solo_window, 10);
    let solo_p90 = percentile(&mut solo_window, 90);
    let solo_bytes = intervals[(alone - 5) as usize..alone as usize]
        .iter()
        .map(|row| row.utp)
        .sum();
    let shared_p10 = percentile(&mut shared_window, 10);
    let shared_p90 = percentile(&mut shared_window, 90);
    let shared = SEC(competing - 10);
    let last_five =
        intervals[intervals.len() - 5..]
            .iter()
            .fold(Traffic::default(), |mut sum, row| {
                sum.utp += row.utp;
                sum.tcp += row.tcp;
                sum
            });
    println!(
        "\n| Phase | Queue p10–p90 ms | uTP Mb/s | TCP-like Mb/s | uTP share | Yield confirmed s |"
    );
    println!("| --- | ---: | ---: | ---: | ---: | ---: |");
    println!(
        "| Solo, last 5 s | {:.1}–{:.1} | {:.2} | 0 | 100% | — |",
        millis(solo_p10),
        millis(solo_p90),
        mbps(solo_bytes, SEC(5))
    );
    println!(
        "| Shared, after first 10 s | {:.1}–{:.1} | {:.2} | {:.2} | {:.1}% | {} |",
        millis(shared_p10),
        millis(shared_p90),
        mbps(contested.utp, shared),
        mbps(contested.tcp, shared),
        100.0 * contested.utp_share(),
        yield_time.map_or_else(|| "—".into(), |s| s.to_string())
    );
    println!(
        "| Shared, last 5 s | — | {:.2} | {:.2} | {:.1}% | — |",
        mbps(last_five.utp, SEC(5)),
        mbps(last_five.tcp, SEC(5)),
        100.0 * last_five.utp_share()
    );
    assert!((MS(80)..=MS(120)).contains(&solo_p10));
    assert!((MS(80)..=MS(120)).contains(&solo_p90));
    assert!(mbps(solo_bytes, SEC(5)) >= 17.0);
    assert!(contested.utp_share() <= 0.25);
    assert!(last_five.utp_share() <= 0.10);
    assert!(mbps(contested.tcp + contested.utp, shared) >= 17.0);
    assert!(yield_time.is_some_and(|seconds| seconds <= 35));
}

#[test]
fn yields_to_reno_on_the_shared_fifo() {
    coexistence(25, 40);
}

#[test]
#[ignore = "longer coexistence trace"]
fn yields_to_reno_on_the_shared_fifo_long() {
    coexistence(35, 180);
}

#[derive(Debug, Default)]
struct Windows {
    samples: Vec<usize>,
    floor_run: usize,
    longest_floor_run: usize,
}

impl Windows {
    fn sample(&mut self, cwnd: usize) {
        self.samples.push(cwnd);
        self.floor_run = if cwnd == MSS { self.floor_run + 1 } else { 0 };
        self.longest_floor_run = self.longest_floor_run.max(self.floor_run);
    }
}

fn loss_matrix(seconds: u64, seed: u64) {
    let warmup = SEC(5);
    let stop = warmup + SEC(seconds);
    let period = MS(20);
    let origin = Instant::now();
    println!(
        "| DATA loss | RTT ms | uTP Mb/s | Random/tail drops | DATA retries | cwnd min/p50/max MSS | Longest 1 MSS s |"
    );
    println!("| ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    for (loss, segments_per_rtt) in [(0, 0), (1, 8), (3, 5), (5, 3)] {
        for rtt in [50, 150, 300] {
            let link = LinkConfig {
                loss_percent: loss,
                rtt: MS(rtt),
                seed,
                ..LinkConfig::default()
            };
            let mut sim = Sim::new(origin, link, 100, Sim::config());
            sim.run_until(warmup);
            let initial = (
                sim.received,
                sim.retransmits,
                sim.link.random_drops,
                sim.link.tail_drops,
            );
            let mut windows = Windows::default();
            while sim.now < stop {
                sim.run_until(sim.now + period);
                windows.sample(sim.cwnd());
            }

            let rate = mbps(sim.received - initial.0, SEC(seconds));
            let retries = sim.retransmits - initial.1;
            let random = sim.link.random_drops - initial.2;
            let tail = sim.link.tail_drops - initial.3;
            let p50 = percentile(&mut windows.samples, 50);
            let lo = windows.samples[0];
            let hi = windows.samples[windows.samples.len() - 1];
            let floor_run = period * windows.longest_floor_run as u32;
            println!(
                "| {loss}% | {rtt} | {rate:.3} | {random}/{tail} | {retries} | {:.1}/{:.1}/{:.1} | {:.2} |",
                lo as f64 / MSS as f64,
                p50 as f64 / MSS as f64,
                hi as f64 / MSS as f64,
                floor_run.as_secs_f64()
            );

            // Scale lossy floors with base RTT and the expected AIMD window
            // (roughly 1/sqrt(loss)). Leave headroom for isolated timeouts.
            let floor = if loss == 0 {
                17.0
            } else {
                mbps(segments_per_rtt * MSS, MS(rtt))
            };
            let physical_window = (RATE / 8) as f64 * (MS(rtt) + BUFFER).as_secs_f64();
            assert!(
                rate >= floor,
                "{loss}%/{rtt} ms: {rate:.3} Mb/s below {floor:.3}"
            );
            assert!(lo >= MSS && p50 >= 2 * MSS && hi <= SEND_BUFFER);
            assert!(
                hi as f64 <= physical_window * 1.25,
                "cwnd grew beyond the pipe and FIFO"
            );
            assert!(floor_run <= SEC(3), "{loss}%/{rtt} ms: stuck at one MSS");
            if loss == 0 {
                assert_eq!(random, 0);
                assert_eq!(tail, 0);
                assert_eq!(retries, 0);
            } else {
                assert!(random > 0 && retries > 0);
            }
            sim.stop_offering();
            sim.finish(stop + SEC(30));
        }
    }
}

#[test]
fn loss_and_rtt_matrix() {
    loss_matrix(20, 0x4a2b_5729);
}

#[test]
#[ignore = "larger loss sample and a second deterministic loss trace"]
fn loss_and_rtt_matrix_long() {
    loss_matrix(120, 0x873c_32b5);
}
