//! Swarm scenarios over the simulated network. See the crate docs for how to add one.

use std::time::Duration;

use nt_sim::{NodeLink, Pipeline, Report, Role, Scenario};
use proptest::prelude::*;

const MIB: u64 = 1024 * 1024;

fn link(up: u64, one_way_ms: u64) -> NodeLink {
    NodeLink {
        up_bytes_per_sec: up,
        latency: Duration::from_millis(one_way_ms),
        jitter: Duration::ZERO,
        loss: 0.0,
    }
}

fn check(report: &Report, sc: &Scenario) {
    assert!(!report.hit_limit, "hit a run limit: {report:#?}");
    assert!(
        report.picker_errors.is_empty(),
        "{:?}",
        report.picker_errors
    );
    assert!(
        report.all_complete(sc.piece_count()),
        "not all leechers completed: {report:#?}"
    );
}

fn secs(ns: u64) -> f64 {
    ns as f64 / 1e9
}

#[test]
fn one_seeder_one_leecher_is_bandwidth_bound() {
    // 16 MiB over a 10 MiB/s uplink with 20 ms RTT (5 ms each side, both directions).
    let sc = Scenario::new(1)
        .pieces(64, 256 * 1024)
        .seeders(1, link(10 * MIB, 5))
        .leechers(1, link(10 * MIB, 5));
    let r = sc.run();
    check(&r, &sc);
    let t = r.last_completion_ns().unwrap();
    let ideal = sc.total_len() as f64 / (10 * MIB) as f64;
    println!(
        "1x1: done in {:.3}s virtual, ideal {ideal:.3}s, events {}",
        secs(t),
        r.events
    );
    assert!(secs(t) >= ideal, "faster than the link allows");
    assert!(secs(t) < ideal * 1.5, "too slow: {:.3}s", secs(t));
    assert_eq!(r.total_wasted(), 0);
}

#[test]
fn swarm_of_twenty_shares_pieces() {
    let sc = Scenario::new(2)
        .pieces(48, 64 * 1024)
        .seeders(1, link(4 * MIB, 5))
        .leechers(20, link(2 * MIB, 5));
    let r = sc.run();
    check(&r, &sc);
    let seeder_sent = r.nodes[0].block_bytes_sent;
    let downloaded = r.total_downloaded();
    let leecher_sent = r.uploaded_by(|role| role == Role::Leecher);
    println!(
        "1x20: last done {:.3}s, seeder sent {} B, leechers downloaded {downloaded} B, leecher->leecher {leecher_sent} B",
        secs(r.last_completion_ns().unwrap()),
        seeder_sent
    );
    assert!(
        seeder_sent < downloaded,
        "no peer-to-peer exchange happened"
    );
    // The seeder should have had to send little more than a few copies of the content.
    assert!(
        seeder_sent < sc.total_len() * 6,
        "seeder carried too much: {seeder_sent}"
    );
    assert!(
        leecher_sent > downloaded / 2,
        "leechers uploaded too little"
    );
}

#[test]
fn rarest_first_spreads_pieces() {
    // With a slow seeder, rarest-first must make leechers fetch *different* pieces from
    // the seeder: the seeder should upload each piece about once, not the same piece to
    // many peers.
    let sc = Scenario::new(3)
        .pieces(64, 64 * 1024)
        .seeders(1, link(MIB, 5))
        .leechers(8, link(4 * MIB, 5));
    let r = sc.run();
    check(&r, &sc);
    let seeder_sent = r.nodes[0].block_bytes_sent;
    println!(
        "rarest-first: seeder sent {seeder_sent} B for {} B of content",
        sc.total_len()
    );
    assert!(
        seeder_sent < sc.total_len() * 5 / 2,
        "seeder uploaded {seeder_sent} B (>2.5x content): availability not spreading"
    );
}

#[test]
fn lossy_jittery_network_completes_deterministically() {
    let lossy = NodeLink {
        up_bytes_per_sec: 4 * MIB,
        latency: Duration::from_millis(10),
        jitter: Duration::from_millis(15),
        loss: 0.025, // ~5 % per path
    };
    let sc = Scenario::new(4)
        .pieces(32, 64 * 1024)
        .seeders(1, lossy)
        .leechers(4, lossy);
    let a = sc.run();
    check(&a, &sc);
    assert!(a.packets_dropped > 0);
    let retx: u64 = a.nodes.iter().map(|n| n.retransmits).sum();
    println!(
        "lossy: done {:.3}s, dropped {}, retransmits {retx}, events {}",
        secs(a.last_completion_ns().unwrap()),
        a.packets_dropped,
        a.events
    );
    assert!(retx > 0);
    let b = sc.run();
    assert_eq!(a, b, "same seed must give an identical report");
}

#[test]
fn corrupt_peer_is_detected_and_pieces_refetched() {
    for seed in [5, 6, 7] {
        let sc = Scenario::new(seed)
            .pieces(32, 64 * 1024)
            .seeders(1, link(2 * MIB, 5))
            .corrupt_peer(40, link(4 * MIB, 5))
            .leechers(5, link(2 * MIB, 5));
        let r = sc.run();
        // `check` also proves all data is correct: a leecher only counts a piece once it
        // matches the checksum of the true content.
        check(&r, &sc);
        let failures: u32 = r.leechers().map(|n| n.hash_failures).sum();
        println!(
            "corrupt seed {seed}: hash failures {failures}, banned {:?}, last done {:.3}s",
            r.leechers().map(|n| n.banned.clone()).collect::<Vec<_>>(),
            secs(r.last_completion_ns().unwrap())
        );
        assert!(failures > 0, "corruption was never exercised");
        assert!(
            r.leechers().any(|n| n.banned.contains(&1)),
            "the corrupt peer (node 1) was never banned"
        );
        assert!(
            r.leechers().all(|n| !n.banned.contains(&0)),
            "honest seeder banned"
        );
    }
}

#[test]
fn endgame_duplicates_stay_small() {
    // 8 MiB per leecher: endgame duplicates are a fixed-size tail, so they only mean
    // something relative to a torrent much larger than the pipeline depth.
    let sc = Scenario::new(8)
        .pieces(128, 64 * 1024)
        .last_piece_trim(5000)
        .seeders(3, link(2 * MIB, 5))
        .leechers(4, link(2 * MIB, 5));
    let r = sc.run();
    check(&r, &sc);
    let wasted = r.total_wasted();
    let total = r.total_downloaded();
    println!(
        "endgame: wasted {wasted} B of {total} B ({:.2}%)",
        wasted as f64 * 100.0 / total as f64
    );
    assert!(wasted * 100 < total * 10, "wasted {wasted} of {total}");
}

#[test]
fn late_joiners_and_disk_delay() {
    let sc = Scenario::new(9)
        .pieces(32, 64 * 1024)
        .disk_delay(Duration::from_millis(5))
        .pipeline(Pipeline::Fixed(16))
        .seeders(1, link(2 * MIB, 5))
        .leechers(2, link(2 * MIB, 5))
        .leecher_at(link(2 * MIB, 5), Duration::from_secs(2))
        .leecher_at(link(2 * MIB, 5), Duration::from_secs(4));
    let r = sc.run();
    check(&r, &sc);
    for n in r.leechers() {
        assert!(n.completed_at_ns.is_some());
    }
    let late = r.nodes[4].completed_at_ns.unwrap();
    assert!(late > 4_000_000_000);
}

#[test]
fn determinism_same_seed_same_report_different_seed_differs() {
    let make = |seed| {
        Scenario::new(seed)
            .pieces(24, 64 * 1024)
            .seeders(1, link(2 * MIB, 5))
            .leechers(5, link(2 * MIB, 5))
    };
    let a = make(11).run();
    let b = make(11).run();
    let c = make(12).run();
    assert_eq!(a, b);
    assert_ne!(
        a.nodes
            .iter()
            .map(|n| n.completed_at_ns)
            .collect::<Vec<_>>(),
        c.nodes
            .iter()
            .map(|n| n.completed_at_ns)
            .collect::<Vec<_>>(),
        "different seeds gave identical timings"
    );
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 24,
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn random_small_scenarios_complete(
        seed in any::<u64>(),
        seeders in 1usize..=2,
        leechers in 1usize..=5,
        pieces in 1u32..=64,
        trim in 0u32..16_384,
        loss_permille in 0u32..=50, // per node: up to ~10 % per path
    ) {
        let l = NodeLink {
            up_bytes_per_sec: 4 * MIB,
            latency: Duration::from_millis(3),
            jitter: Duration::from_millis(4),
            loss: f64::from(loss_permille) / 1000.0,
        };
        let sc = Scenario::new(seed)
            .pieces(pieces, 16 * 1024)
            .last_piece_trim(trim)
            .seeders(seeders, l)
            .leechers(leechers, l);
        let r = sc.run();
        prop_assert!(!r.hit_limit);
        prop_assert!(r.picker_errors.is_empty());
        prop_assert!(r.all_complete(pieces));
    }
}
