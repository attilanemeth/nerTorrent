#![forbid(unsafe_code)]

use std::time::Duration;

use nt_sim::many_torrents::{BUDGET, BanReason, PIECES, Profile, QueueUsage, Report, TICK, run};

const WINDOW: Duration = Duration::from_secs(2);
const WINDOW_TICKS: usize = (WINDOW.as_millis() / TICK.as_millis()) as usize;
// The shared schedulers offer ten grants per torrent in two seconds under saturation.
// Require three verified pieces even across the seven-tick disk stall and churn.
const MIN_PIECES: u32 = 3;
// Allow an eight-piece gap: four inbound frames, two disk jobs, one failed checksum
// and one grant of scheduling phase. Compare torrents with a full window of demand.
const MAX_SPREAD: u32 = 8;

fn check_queue(queue: QueueUsage) {
    assert!(
        queue.peak_bytes <= queue.limit_bytes,
        "queue over budget: {queue:?}"
    );
}

fn check(report: &Report, torrent_count: usize, peers: usize, expected_bans: &[Option<BanReason>]) {
    assert_eq!(report.torrents.len(), torrent_count);
    assert!(report.elapsed <= BUDGET);
    check_queue(report.clock_queue);
    assert!(report.clock_queue.peak_bytes > 0);

    println!("torrent | done (s virtual) | max receive B | max disk B | max upload B | bans");
    for (id, t) in report.torrents.iter().enumerate() {
        let done = t.completed_at.map_or(f64::INFINITY, |d| d.as_secs_f64());
        println!(
            "{id:7} | {done:16.2} | {:13} | {:10} | {:12} | {} {:?}",
            t.receive_queue.peak_bytes,
            t.disk_queue.peak_bytes,
            t.upload_queue.peak_bytes,
            t.bans.len(),
            t.bans.first().map(|ban| ban.reason),
        );
    }
    for (id, torrent) in report.torrents.iter().enumerate() {
        assert!(
            torrent.completed_at.is_some_and(|t| t <= BUDGET),
            "torrent {id} did not finish"
        );
        assert_eq!(torrent.verified_pieces.last(), Some(&PIECES));
        assert_eq!(torrent.invariants, Ok(()), "torrent {id}");
        assert_eq!(torrent.peak_peers, peers);
        assert_eq!(torrent.slow_peers, peers / 10);
        assert!(
            torrent.leecher_blocks > 0 && torrent.uploads_serviced > 0,
            "torrent {id}"
        );
        assert!(
            torrent.disconnects > 0 && torrent.reconnects > 0,
            "torrent {id}"
        );
        match (torrent.bans.as_slice(), expected_bans[id]) {
            ([], None) => {}
            ([ban], Some(reason)) => {
                assert_eq!((ban.peer, ban.reason), (0, reason), "torrent {id}");
                assert!(ban.at <= WINDOW, "torrent {id}: late ban {ban:?}");
                if reason == BanReason::FrameTimeout {
                    assert_eq!(ban.at, Duration::from_secs(1), "torrent {id}");
                }
            }
            (bans, expected) => panic!("torrent {id}: got {bans:?}, expected {expected:?}"),
        }
        for queue in [
            torrent.receive_queue,
            torrent.disk_queue,
            torrent.upload_queue,
        ] {
            assert!(queue.peak_bytes > 0, "torrent {id}: idle queue {queue:?}");
            check_queue(queue);
        }
    }
    assert!(report.torrents.iter().any(|t| t.slow_blocks > 0));
    assert!(report.torrents.iter().any(|t| t.aborted_by_churn > 0));
    assert!(
        report
            .torrents
            .iter()
            .any(|t| t.disk_backpressure_ticks > 0)
    );

    let mut min_progress = u32::MAX;
    let mut max_spread = 0;
    let mut compared_windows = 0;
    let sample_count = report.torrents[0].verified_pieces.len();
    assert!(sample_count > WINDOW_TICKS);
    for start in 0..sample_count - WINDOW_TICKS {
        let mut min = u32::MAX;
        let mut max = 0;
        let mut comparable = 0;
        for (id, torrent) in report.torrents.iter().enumerate() {
            let before = torrent.verified_pieces[start];
            let after = torrent.verified_pieces[start + WINDOW_TICKS];
            let remaining = PIECES - before;
            let progress = after - before;
            assert!(
                progress >= MIN_PIECES.min(remaining),
                "torrent {id} verified {progress} of {remaining} remaining pieces in window {start}"
            );
            if remaining >= MIN_PIECES {
                min_progress = min_progress.min(progress);
            }
            if remaining >= WINDOW_TICKS as u32 / 2 {
                min = min.min(progress);
                max = max.max(progress);
                comparable += 1;
            }
        }
        if comparable >= 2 {
            let spread = max - min;
            assert!(
                spread <= MAX_SPREAD,
                "{spread} pieces apart in window {start}"
            );
            max_spread = max_spread.max(spread);
            compared_windows += 1;
        }
    }
    assert!(compared_windows > 0);
    println!(
        "Elapsed {:.2} s virtual, minimum {min_progress} pieces per active window, maximum spread {max_spread} pieces",
        report.elapsed.as_secs_f64()
    );
}

#[test]
fn many_torrents_smoke() {
    use BanReason::{CorruptPiece, FrameTimeout, InvalidMessage, RequestFlood};

    for (seed, expected) in [
        (
            0,
            [Some(CorruptPiece), Some(InvalidMessage), Some(RequestFlood)],
        ),
        (
            3,
            [Some(FrameTimeout), Some(CorruptPiece), Some(InvalidMessage)],
        ),
    ] {
        let report = run(Profile::Smoke, seed);
        check(&report, 3, 20, &expected);
        assert_eq!(report, run(Profile::Smoke, seed));
    }
}

#[test]
#[ignore = "50 torrents and 10,000 simulated peers; run in release mode"]
fn many_torrents() {
    use BanReason::{CorruptPiece, FrameTimeout, InvalidMessage, RequestFlood};

    let reasons = [CorruptPiece, InvalidMessage, RequestFlood, FrameTimeout];
    let expected: Vec<_> = (0..50)
        .map(|id: usize| {
            id.is_multiple_of(5)
                .then(|| reasons[id / 5 % reasons.len()])
        })
        .collect();
    check(&run(Profile::Stress, 0), 50, 200, &expected);
}
