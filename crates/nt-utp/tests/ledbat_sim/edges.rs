use std::time::{Duration, Instant};

use super::driver::Sim;
use super::link::{BUFFER, LinkConfig};
use super::{MS, MSS, SEC, millis};

fn edge_row(label: &str, sim: &Sim, detail: &str) {
    println!(
        "| {label} | {} | {:.3} | {} | {detail} |",
        sim.received,
        sim.now.as_secs_f64(),
        sim.retransmits
    );
}

#[test]
fn clock_and_sequence_edges() {
    println!(
        "| Case | Delivered bytes | Virtual completion s | DATA retries | Delay / wrap checks |"
    );
    println!("| --- | ---: | ---: | ---: | --- |");

    let origin = Instant::now();
    let mut sim = Sim::new(origin, LinkConfig::default(), 100, Sim::config());
    sim.stamps = [u32::MAX - 500_000, u32::MAX - 530_000];
    sim.offered = 2048 * MSS;
    sim.close_when_submitted = true;
    let mut reference = Sim::new(origin, LinkConfig::default(), 100, Sim::config());
    reference.offered = sim.offered;
    reference.close_when_submitted = true;
    let mut peak = Duration::ZERO;
    for tick in 6..=500 {
        let at = MS(10 * tick);
        sim.run_until(at);
        reference.run_until(at);
        assert_eq!(sim.received, reference.received, "at {at:?}");
        assert_eq!(sim.cwnd(), reference.cwnd(), "at {at:?}");
        assert_eq!(sim.estimate(), reference.estimate(), "at {at:?}");
        peak = peak.max(sim.estimate());
        if sim.completed() {
            break;
        }
    }
    assert!(sim.completed() && reference.completed());
    assert_eq!(sim.received, sim.offered);
    assert_eq!(
        sim.stamp_wraps, 1,
        "DATA must be on both sides of the timestamp wrap"
    );
    assert!(
        sim.saw_delay_above_half && sim.saw_delay_below_half,
        "echoed delay must cross zero"
    );
    assert!((MS(70)..=BUFFER).contains(&peak));
    assert_eq!(reference.stamp_wraps, 0);
    assert_eq!(sim.now, reference.now);
    assert_eq!(sim.retransmits, reference.retransmits);
    assert_eq!(sim.link.tail_drops, sim.retransmits);
    edge_row(
        "32-bit wire timestamp and delay wrap",
        &sim,
        &format!("1 timestamp wrap, peak estimate {:.1} ms", millis(peak)),
    );

    let link = LinkConfig {
        loss_percent: 3,
        // The fourth initial DATA (seq 65535) is erased and successors
        // cross the seam before it is repaired.
        seed: 0x4a2b_5733,
        ..LinkConfig::default()
    };
    let mut sim = Sim::new(origin, link, u16::MAX - 4, Sim::config());
    sim.offered = 512 * MSS;
    sim.finish(SEC(10));
    assert_eq!(sim.seq_wraps, 1);
    assert!(sim.retried_max_seq);
    assert!(sim.estimate() <= MS(10));
    edge_row(
        "16-bit DATA sequence wrap",
        &sim,
        &format!(
            "1 sequence wrap, packet 65535 retried, final estimate {:.1} ms",
            millis(sim.estimate())
        ),
    );

    history_rollover(origin);

    let mut sim = Sim::new(origin, LinkConfig::default(), 100, Sim::config());
    sim.offered = 2048 * MSS;
    sim.run_until(MS(300));
    assert!(sim.in_flight() > 0 && sim.received < sim.offered);
    sim.sender_jump = SEC(2);
    sim.finish(SEC(10));
    assert!(sim.retransmits > 0, "the jump must cross a live RTO");
    assert!(sim.estimate() <= MS(10));
    edge_row(
        "Forward jump of caller Instant by 2 s",
        &sim,
        &format!("Live RTO, final estimate {:.1} ms", millis(sim.estimate())),
    );
}

fn history_rollover(origin: Instant) {
    let config = crate::Config {
        idle_timeout: SEC(1800),
        keepalive_interval: Duration::ZERO,
        ..Sim::config()
    };
    let mut sim = Sim::new(origin, LinkConfig::default(), 100, config);
    sim.offered = MSS;
    sim.run_until(SEC(1));
    assert_eq!(sim.received, MSS);
    assert!(sim.estimate() <= MS(1));

    let mut estimates = Vec::new();
    for (at, rtt, delay) in [
        (119, 210, 80),
        (121, 250, 100),
        (1561, 290, 20),
        (1681, 290, 0),
    ] {
        sim.run_until(SEC(at));
        sim.link.config.rtt = MS(rtt);
        sim.offered += MSS;
        sim.run_until(SEC(at + 1));
        assert_eq!(sim.received, sim.offered);
        let estimate = sim.estimate();
        assert!(
            estimate.abs_diff(MS(delay)) <= MS(1),
            "at {at}s: expected {delay} ms, got {estimate:?}"
        );
        estimates.push(format!("{:.1}", millis(estimate)));
    }
    sim.finish(SEC(1690));
    assert_eq!(sim.retransmits, 0);
    edge_row(
        "120 s LEDBAT history rollover",
        &sim,
        &format!("{} ms at 119/121/1561/1681 s", estimates.join(" / ")),
    );
}
