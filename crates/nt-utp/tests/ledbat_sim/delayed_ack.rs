use std::num::NonZeroU8;
use std::time::{Duration, Instant};

use proptest::prelude::*;
use proptest::test_runner::RngSeed;

use super::{MS, MSS, SEC, Sim, link::LinkConfig, mbps};

proptest! {
    #![proptest_config(ProptestConfig {
        rng_seed: RngSeed::Fixed(20_261_125),
        ..ProptestConfig::with_cases(32)
    })]

    #[test]
    fn delayed_ack_preserves_stream_and_performance_on_a_lossy_reordering_link(
        seed in any::<u64>(),
        rtt_ms in 50..=100_u64,
        reorder_percent in 1..=3_u8,
        packets in 6_144..=8_192_usize,
    ) {
        let origin = Instant::now();
        let run = |delay, threshold| {
            let link = LinkConfig {
                rtt: MS(rtt_ms),
                loss_percent: 1,
                reorder_percent,
                seed,
                ..LinkConfig::default()
            };
            let config = crate::Config {
                delayed_ack_timeout: delay,
                delayed_ack_packets: threshold,
                ..Sim::config()
            };
            let mut sim = Sim::new(origin, link, u16::MAX - 64, config);
            sim.offered = packets * MSS;
            sim.close_when_submitted = true;
            let mut cwnd_total = 0;
            let mut samples = 0;
            // Measure through 90% delivery to include loss recovery without
            // letting a single FIN or application-limited tail dominate.
            while sim.received < sim.offered * 9 / 10 && sim.now < SEC(90) {
                sim.run_until(sim.now + MS(25));
                cwnd_total += sim.cwnd();
                samples += 1;
            }
            assert!(sim.received >= sim.offered * 9 / 10);
            let rate = mbps(sim.received, sim.now);
            // Sim checks every delivered byte against the offered source and
            // requires both peers to finish their FIN exchanges.
            sim.finish(SEC(120));
            assert!(sim.link.random_drops > 0 && sim.link.reordered > 0);
            (rate, cwnd_total as f64 / samples as f64)
        };

        let (baseline_rate, baseline_cwnd) = run(Duration::ZERO, None);
        for packets in [2, 4] {
            let (delayed_rate, delayed_cwnd) =
                run(Sim::config().delayed_ack_timeout, NonZeroU8::new(packets));
            let rate_ratio = delayed_rate / baseline_rate;
            let cwnd_ratio = delayed_cwnd / baseline_cwnd;
            prop_assert!((0.80..=1.20).contains(&rate_ratio), "N={packets}: goodput ratio {rate_ratio:.3}");
            prop_assert!((0.70..=1.30).contains(&cwnd_ratio), "N={packets}: mean cwnd ratio {cwnd_ratio:.3}");
        }
    }
}
