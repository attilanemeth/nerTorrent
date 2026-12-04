use proptest::prelude::*;

use super::*;

const UP: Direction = Direction::Upload;
const DOWN: Direction = Direction::Download;

fn upload(rate: u64) -> Limits {
    Limits::new(Some(rate), None)
}

fn both(rate: u64) -> Limits {
    Limits::new(Some(rate), Some(rate))
}

fn manager(global: Limits) -> Bandwidth {
    Bandwidth::new(Config {
        global,
        ..Config::default()
    })
}

fn peer(bw: &mut Bandwidth, torrent: TorrentId, weight: u16) -> PeerId {
    bw.add_peer(torrent, weight).expect("registered torrent")
}

#[test]
fn each_level_caps_the_path_and_directions_are_independent() {
    let start = Instant::now();
    for (global, torrent, peer_rate) in [
        (10_000, 50_000, 90_000),
        (90_000, 10_000, 50_000),
        (50_000, 90_000, 10_000),
    ] {
        let mut bw = manager(Limits::UNLIMITED);
        let id = bw.add_torrent(Limits::UNLIMITED);
        let peer = peer(&mut bw, id, 1);
        bw.refill(start);
        bw.set_limits(LimitTarget::Global, upload(global));
        bw.set_limits(LimitTarget::Torrent(id), upload(torrent));
        bw.set_limits(LimitTarget::Peer(peer), upload(peer_rate));
        let now = start + REFILL_INTERVAL;
        assert_eq!(
            bw.request(peer, UP, BLOCK_GRANT, now),
            Grant::Granted(1_000)
        );
        assert_eq!(bw.request(peer, UP, BLOCK_GRANT, now), Grant::Queued);
        assert_eq!(bw.poll_grant(), None);
        assert_eq!(
            bw.request(peer, DOWN, u32::MAX, now),
            Grant::Granted(MAX_GRANT)
        );
        assert_eq!(bw.request(peer, UP, 1, now), Grant::Queued);
        assert_eq!(bw.stats().upload.queued_bytes, u64::from(BLOCK_GRANT));
        bw.refill(now + REFILL_INTERVAL);
        assert_eq!(bw.poll_grant(), Some((peer.into(), UP, 1_000)));
        assert_eq!(bw.stats().upload.queued_bytes, 0);
        assert_eq!(bw.stats().download.granted_bytes, u64::from(MAX_GRANT));
    }
}

fn saturated_shares(weights: [u16; 2], across_torrents: bool, rate: u64) -> [u64; 2] {
    let start = Instant::now();
    let mut bw = manager(upload(0));
    let peers = if across_torrents {
        weights.map(|weight| {
            let torrent = bw.add_torrent_with_weight(Limits::UNLIMITED, weight);
            peer(&mut bw, torrent, 1)
        })
    } else {
        let torrent = bw.add_torrent(Limits::UNLIMITED);
        weights.map(|weight| peer(&mut bw, torrent, weight))
    };
    let wanted = [BLOCK_GRANT, MAX_GRANT];
    let mut totals = [0; 2];
    for (peer, bytes) in peers.into_iter().zip(wanted) {
        assert_eq!(bw.request(peer, UP, bytes, start), Grant::Queued);
    }
    bw.set_limits(LimitTarget::Global, upload(rate));

    for tick in 1..=100 {
        let now = start + REFILL_INTERVAL * tick;
        bw.refill(now);
        while let Some((consumer, UP, bytes)) = bw.poll_grant() {
            let i = usize::from(consumer == peers[1].into());
            totals[i] += u64::from(bytes);
            assert_eq!(bw.request(consumer, UP, wanted[i], now), Grant::Queued);
        }
    }
    assert_eq!(totals.iter().sum::<u64>(), rate * 10);
    totals
}

#[test]
fn deficit_round_robin_is_weighted_at_both_levels() {
    for across_torrents in [false, true] {
        for rate in [1_000, 1_000_000] {
            for weight in [1, 3] {
                let [first, second] = saturated_shares([1, weight], across_torrents, rate);
                let expected = first * u64::from(weight);
                assert!(
                    second.abs_diff(expected) * 100 <= expected * 5,
                    "across_torrents={across_torrents}, rate={rate}, weight={weight}, shares={first}:{second}"
                );
            }
        }
    }
}

#[test]
fn idle_and_capped_children_leave_shared_capacity_for_siblings() {
    let start = Instant::now();
    let mut bw = manager(upload(100_000));
    let slow = bw.add_torrent_with_weight(upload(0), 9);
    let fast = bw.add_torrent(Limits::UNLIMITED);
    let _idle = bw.add_torrent_with_weight(Limits::UNLIMITED, 20);
    let slow_peer = peer(&mut bw, slow, 1);
    let fast_peer = peer(&mut bw, fast, 1);
    let capped_peer = peer(&mut bw, fast, 9);
    bw.set_limits(LimitTarget::Peer(capped_peer), upload(0));
    for peer in [slow_peer, capped_peer, fast_peer] {
        assert_eq!(bw.request(peer, UP, BLOCK_GRANT, start), Grant::Queued);
    }
    assert_eq!(bw.poll_grant(), Some((fast_peer.into(), UP, 10_000)));
    assert_eq!(bw.poll_grant(), None);
    let now = start + REFILL_INTERVAL;
    assert_eq!(bw.request(fast_peer, UP, BLOCK_GRANT, now), Grant::Queued);
    assert_eq!(bw.poll_grant(), Some((fast_peer.into(), UP, 10_000)));
    assert_eq!(bw.stats().upload.queued_bytes, 2 * u64::from(BLOCK_GRANT));
}

#[test]
fn unlimited_paths_bypass_unrelated_queued_requests() {
    let now = Instant::now();
    let mut bw = manager(Limits::UNLIMITED);
    let torrent = bw.add_torrent(Limits::UNLIMITED);
    let stopped = peer(&mut bw, torrent, 1);
    let open = peer(&mut bw, torrent, 1);
    bw.set_limits(LimitTarget::Peer(stopped), upload(0));
    assert_eq!(bw.request(stopped, UP, BLOCK_GRANT, now), Grant::Queued);
    assert_eq!(bw.poll_grant(), None);
    assert_eq!(
        bw.request(open, UP, BLOCK_GRANT, now),
        Grant::Granted(BLOCK_GRANT)
    );
    assert_eq!(bw.release(open, UP, BLOCK_GRANT), 0);
    assert_eq!(bw.stats().upload.queued_bytes, u64::from(BLOCK_GRANT));
}

#[test]
fn download_overage_survives_lane_drop_and_pause_at_both_scopes() {
    let start = Instant::now();
    let rate = Limits::new(None, Some(10_000));
    for per_torrent in [false, true] {
        let mut bw = manager(if per_torrent { Limits::UNLIMITED } else { rate });
        let torrent = bw.add_torrent(if per_torrent { rate } else { Limits::UNLIMITED });
        let target = if per_torrent {
            LimitTarget::Torrent(torrent)
        } else {
            LimitTarget::Global
        };
        let web = peer(&mut bw, torrent, 1);
        assert_eq!(
            bw.request(web, DOWN, BLOCK_GRANT, start),
            Grant::Granted(1000)
        );
        bw.charge_download_overage(web, 1500, start);
        assert!(bw.remove_peer(web));

        assert!(bw.set_limits(target, Limits::new(None, Some(0))));
        let reader = peer(&mut bw, torrent, 1);
        assert_eq!(bw.request(reader, DOWN, BLOCK_GRANT, start), Grant::Queued);
        let resume = start + REFILL_INTERVAL * 2;
        bw.refill(resume);
        assert_eq!(bw.poll_grant(), None);
        assert!(bw.set_limits(target, rate));

        bw.refill(resume + REFILL_INTERVAL);
        assert_eq!(bw.poll_grant(), None);
        bw.refill(resume + 2 * REFILL_INTERVAL);
        assert_eq!(bw.poll_grant(), Some((reader.into(), DOWN, 500)));
    }
}

#[test]
fn runtime_limit_changes_stop_resume_and_wake_queued_peers() {
    let start = Instant::now();
    let mut bw = manager(upload(5_000));
    let t = bw.add_torrent(Limits::UNLIMITED);
    let peer = peer(&mut bw, t, 1);
    assert_eq!(
        bw.request(peer, UP, BLOCK_GRANT, start),
        Grant::Granted(500)
    );
    assert_eq!(bw.request(peer, UP, BLOCK_GRANT, start), Grant::Queued);
    assert_eq!(bw.poll_grant(), None);
    bw.set_limits(LimitTarget::Global, upload(0));
    let now = start + Duration::from_secs(1);
    bw.refill(now);
    assert_eq!(bw.poll_grant(), None);
    bw.set_limits(LimitTarget::Global, upload(10_000));
    assert_eq!(bw.poll_grant(), None);
    bw.refill(now + REFILL_INTERVAL);
    assert_eq!(bw.poll_grant(), Some((peer.into(), UP, 1_000)));
    assert_eq!(bw.request(peer, UP, BLOCK_GRANT, now), Grant::Queued);
    assert_eq!(bw.poll_grant(), None);
    bw.set_limits(LimitTarget::Global, Limits::UNLIMITED);
    assert_eq!(bw.poll_grant(), Some((peer.into(), UP, BLOCK_GRANT)));
}

#[test]
fn limit_decrease_clamps_idle_credit_to_the_new_burst() {
    let start = Instant::now();
    let mut bw = manager(upload(10_000_000));
    let t = bw.add_torrent(Limits::UNLIMITED);
    let peer = peer(&mut bw, t, 1);
    bw.refill(start);
    let now = start + Duration::from_secs(10);
    bw.refill(now);
    bw.set_limits(LimitTarget::Global, upload(10_000));
    assert_eq!(
        bw.request(peer, UP, MAX_GRANT, now),
        Grant::Granted(MAX_GRANT)
    );
    assert_eq!(bw.request(peer, UP, MAX_GRANT, now), Grant::Granted(1_000));
    assert_eq!(bw.request(peer, UP, MAX_GRANT, now), Grant::Queued);
    assert_eq!(bw.poll_grant(), None);
}

#[test]
fn queued_removals_and_slot_reuse_never_deliver_stale_grants() {
    let now = Instant::now();
    let mut bw = manager(both(0));
    let torrent = bw.add_torrent(Limits::UNLIMITED);
    let other = bw.add_torrent(Limits::UNLIMITED);
    let removed = peer(&mut bw, torrent, 1);
    let survivor = peer(&mut bw, other, 1);
    let removed_with_torrent = peer(&mut bw, torrent, 1);
    for p in [removed, survivor, removed_with_torrent] {
        assert_eq!(bw.request(p, UP, BLOCK_GRANT, now), Grant::Queued);
        assert_eq!(bw.request(p, DOWN, BLOCK_GRANT, now), Grant::Queued);
    }
    assert!(bw.remove_peer(removed));
    assert!(bw.remove_torrent(torrent));
    assert!(!bw.remove_peer(removed_with_torrent));
    assert!(!bw.set_limits(LimitTarget::Torrent(torrent), Limits::UNLIMITED));

    let replacement = bw.add_torrent(Limits::UNLIMITED);
    assert_ne!(replacement, torrent);
    assert_eq!(bw.add_peer(torrent, 1), None);
    let replacement = peer(&mut bw, replacement, 1);
    assert_ne!(replacement, removed);
    assert_ne!(replacement, removed_with_torrent);
    assert_eq!(bw.request(removed, UP, BLOCK_GRANT, now), Grant::Granted(0));
    assert_eq!(bw.stats().upload.queued_bytes, u64::from(BLOCK_GRANT));
    bw.set_limits(LimitTarget::Global, Limits::UNLIMITED);
    assert_eq!(bw.poll_grant(), Some((survivor.into(), UP, BLOCK_GRANT)));
    assert_eq!(bw.poll_grant(), Some((survivor.into(), DOWN, BLOCK_GRANT)));
    assert_eq!(bw.poll_grant(), None);
    assert_eq!(bw.stats().download.queued_bytes, 0);
}

#[test]
fn refunds_restore_all_charged_levels_and_wake_other_consumers() {
    let start = Instant::now();
    let mut bw = manager(Limits::UNLIMITED);
    let t = bw.add_torrent(Limits::UNLIMITED);
    let a = peer(&mut bw, t, 1);
    let b = peer(&mut bw, t, 1);
    bw.refill(start);
    bw.set_limits(LimitTarget::Global, upload(10_000));
    bw.set_limits(LimitTarget::Torrent(t), upload(10_000));
    bw.set_limits(LimitTarget::Peer(a), upload(10_000));
    let now = start + REFILL_INTERVAL;
    assert_eq!(bw.request(a, UP, BLOCK_GRANT, now), Grant::Granted(1_000));
    assert_eq!(bw.request(b, UP, 400, now), Grant::Queued);
    assert_eq!(bw.poll_grant(), None);
    assert_eq!(bw.release(a, DOWN, 1_000), 0);
    assert_eq!(bw.release(a, UP, 1_100), 1_000);
    assert_eq!(bw.release(a, UP, 1_100), 0);
    assert_eq!(bw.poll_grant(), Some((b.into(), UP, 400)));
    assert_eq!(bw.request(a, UP, BLOCK_GRANT, now), Grant::Granted(600));
    assert_eq!(bw.stats().upload.released_bytes, 1_000);
}

#[test]
fn refund_does_not_credit_new_or_reenabled_buckets() {
    let now = Instant::now();
    let mut bw = manager(upload(10_000));
    let t = bw.add_torrent(Limits::UNLIMITED);
    let peer = peer(&mut bw, t, 1);
    assert_eq!(bw.request(peer, UP, 1_000, now), Grant::Granted(1_000));
    bw.set_limits(LimitTarget::Global, Limits::UNLIMITED);
    bw.set_limits(LimitTarget::Global, upload(10_000));
    bw.set_limits(LimitTarget::Peer(peer), upload(10_000));
    bw.release(peer, UP, 1_000);
    assert_eq!(bw.request(peer, UP, BLOCK_GRANT, now), Grant::Queued);
    assert_eq!(bw.poll_grant(), None);
    bw.refill(now + REFILL_INTERVAL);
    assert_eq!(bw.poll_grant(), Some((peer.into(), UP, 1_000)));
}

#[test]
fn class_limits_are_independent_and_share_the_root() {
    let start = Instant::now();
    let mut bw = Bandwidth::new(Config {
        global: upload(10_000),
        dht: upload(3_000),
        tracker: upload(2_000),
    });
    let t = bw.add_torrent(Limits::UNLIMITED);
    let peer = peer(&mut bw, t, 1);
    assert_eq!(
        bw.request(TrafficClass::Dht, UP, 500, start),
        Grant::Granted(300)
    );
    assert_eq!(
        bw.request(TrafficClass::Tracker, UP, 500, start),
        Grant::Granted(200)
    );
    assert_eq!(bw.request(peer, UP, 500, start), Grant::Granted(500));
    assert_eq!(bw.request(TrafficClass::Dht, UP, 300, start), Grant::Queued);
    assert_eq!(
        bw.request(TrafficClass::Tracker, UP, 200, start),
        Grant::Queued
    );
    assert_eq!(bw.poll_grant(), None);
    bw.refill(start + REFILL_INTERVAL);
    assert_eq!(bw.poll_grant(), Some((TrafficClass::Dht.into(), UP, 300)));
    assert_eq!(
        bw.poll_grant(),
        Some((TrafficClass::Tracker.into(), UP, 200))
    );
    assert_eq!(bw.poll_grant(), None);
    assert_eq!(bw.release(TrafficClass::Dht, UP, 300), 300);
}

#[test]
fn refill_retains_fractional_credit_and_ignores_earlier_times() {
    let start = Instant::now();
    let mut bw = manager(upload(3));
    let t = bw.add_torrent(Limits::UNLIMITED);
    let peer = peer(&mut bw, t, 1);
    assert_eq!(bw.request(peer, UP, BLOCK_GRANT, start), Grant::Queued);
    for tick in 1..=3 {
        bw.refill(start + REFILL_INTERVAL * tick);
        assert_eq!(bw.poll_grant(), None);
    }
    bw.refill(start);
    bw.refill(start + Duration::from_millis(399));
    assert_eq!(bw.poll_grant(), None);
    bw.refill(start + REFILL_INTERVAL * 4);
    assert_eq!(bw.poll_grant(), Some((peer.into(), UP, 1)));
}

#[test]
fn maximum_rate_and_delayed_ticks_do_not_overflow() {
    let start = Instant::now();
    let mut bw = manager(upload(u64::MAX));
    let t = bw.add_torrent(upload(u64::MAX));
    let peer = peer(&mut bw, t, u16::MAX);
    bw.refill(start);
    let now = start + Duration::from_secs(100_000_000_000);
    assert_eq!(
        bw.request(peer, UP, u32::MAX, now),
        Grant::Granted(MAX_GRANT)
    );
    assert_eq!(bw.release(peer, UP, u32::MAX), MAX_GRANT);
}

proptest! {
    #[test]
    fn grants_never_exceed_rate_times_elapsed_plus_burst(
        rates in prop::array::uniform9(prop_oneof![0..=4_000_000u64, 0..=10u64]),
        ops in prop::collection::vec((0..6usize, any::<bool>(), 0..=2 * MAX_GRANT, 0..=250u64), 1..180),
    ) {
        let start = Instant::now();
        let mut bw = Bandwidth::new(Config {
            global: both(rates[0]),
            dht: both(rates[7]),
            tracker: both(rates[8]),
        });
        let torrents = [bw.add_torrent(both(rates[1])), bw.add_torrent(both(rates[2]))];
        let peers = std::array::from_fn::<_, 4, _>(|i| {
            let peer = peer(&mut bw, torrents[i / 2], (i + 1) as u16);
            bw.set_limits(LimitTarget::Peer(peer), both(rates[i + 3]));
            peer
        });
        let consumers = [
            peers[0].into(), peers[1].into(), peers[2].into(), peers[3].into(),
            TrafficClass::Dht.into(), TrafficClass::Tracker.into(),
        ];
        let mut elapsed = 0;
        let mut granted = [[0u64; 9]; 2];
        let mut record = |consumer, dir: Direction, bytes, elapsed| {
            let i = consumers.iter().position(|&item| item == consumer).expect("registered consumer");
            let totals = &mut granted[dir.index()];
            let bytes = u64::from(bytes);
            totals[0] += bytes;
            if i < 4 {
                totals[1 + i / 2] += bytes;
            }
            totals[3 + i] += bytes;
            for (&total, rate) in totals.iter().zip(rates) {
                let burst = if rate == 0 { 0 } else { rate / 10 + u64::from(MAX_GRANT) };
                prop_assert!(total <= rate * elapsed / 1_000 + burst);
            }
            Ok(())
        };
        bw.refill(start);
        for (i, upload, wanted, millis) in ops {
            elapsed += millis;
            let now = start + Duration::from_millis(elapsed);
            let dir = if upload { UP } else { DOWN };
            if let Grant::Granted(bytes) = bw.request(consumers[i], dir, wanted, now) {
                record(consumers[i], dir, bytes, elapsed)?;
            }
            bw.refill(now);
            while let Some((consumer, dir, bytes)) = bw.poll_grant() {
                record(consumer, dir, bytes, elapsed)?;
            }
        }
    }
}

#[test]
fn consumer_limits_reject_overflow_and_reuse_removed_capacity() {
    let mut bw = Bandwidth::new_with_consumer_limits(
        Config::default(),
        ConsumerLimits {
            torrents: 2,
            peers: 3,
            peers_per_torrent: 2,
        },
    );
    let first = bw.try_add_torrent(Limits::UNLIMITED).unwrap();
    let second = bw.try_add_torrent(Limits::UNLIMITED).unwrap();
    assert!(bw.try_add_torrent(Limits::UNLIMITED).is_none());
    let rejected = bw.add_torrent(Limits::UNLIMITED);
    assert!(!bw.remove_torrent(rejected));
    assert!(bw.add_peer(rejected, 1).is_none());
    let first_peer = peer(&mut bw, first, 1);
    peer(&mut bw, first, 1);
    assert!(bw.add_peer(first, 1).is_none());
    peer(&mut bw, second, 1);
    assert!(bw.add_peer(second, 1).is_none());
    assert!(bw.remove_peer(first_peer));
    assert!(!bw.remove_peer(first_peer));
    peer(&mut bw, second, 1);
    assert!(bw.remove_torrent(second));
    let third = bw.add_torrent(Limits::UNLIMITED);
    peer(&mut bw, third, 1);
    peer(&mut bw, first, 1);
    assert!(bw.add_peer(third, 1).is_none());
}
