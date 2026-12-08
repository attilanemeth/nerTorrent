use proptest::prelude::*;

use super::*;

const UP: Direction = Direction::Upload;
const DOWN: Direction = Direction::Download;

fn upload(rate: u64) -> Limits {
    Limits::new(Some(rate), None)
}

fn download(rate: u64) -> Limits {
    Limits::new(None, Some(rate))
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
fn download_shares_survive_draining_the_queue() {
    let (mut bw, now, _, [a, b]) = contended_download_refill();
    assert_eq!(bw.stats().download.queued_bytes, 0);

    let remainder = 48 * 1024;
    assert_eq!(
        bw.request(a, DOWN, remainder, now),
        Grant::Granted(remainder)
    );
    assert_eq!(bw.request(a, DOWN, BLOCK_GRANT, now), Grant::Queued);
    assert_eq!(
        bw.request(b, DOWN, remainder, now),
        Grant::Granted(remainder)
    );
    assert_eq!(bw.stats().download.granted_bytes, 128 * 1024);
    assert_eq!(bw.poll_grant(), None);

    // B stays idle. A's pending request and subsequent direct grants can use the full tick.
    let next = now + REFILL_INTERVAL;
    bw.refill(next);
    assert_eq!(bw.poll_grant(), Some((a.into(), DOWN, BLOCK_GRANT)));
    for bytes in [MAX_GRANT, remainder] {
        assert_eq!(bw.request(a, DOWN, bytes, next), Grant::Granted(bytes));
    }
    assert_eq!(bw.stats().download.granted_bytes, 256 * 1024);
}

#[test]
fn download_shares_follow_torrent_weights_and_redistribute_capped_credit() {
    for (b_limits, expected_a, expected_b) in [
        (Limits::UNLIMITED, 64 * 1024, 192 * 1024),
        (download(32 * 1024 * 10), 224 * 1024, 32 * 1024),
    ] {
        let start = Instant::now();
        let mut bw = manager(download(0));
        let a = bw.add_torrent(Limits::UNLIMITED);
        let b = bw.add_torrent_with_weight(Limits::UNLIMITED, 3);
        bw.set_limits(LimitTarget::Torrent(b), b_limits);
        let [a1, a2, b] = [a, a, b].map(|torrent| peer(&mut bw, torrent, 1));
        for peer in [a1, a2, b] {
            assert_eq!(bw.request(peer, DOWN, BLOCK_GRANT, start), Grant::Queued);
        }
        bw.set_limits(LimitTarget::Global, download(256 * 1024 * 10));
        let now = start + REFILL_INTERVAL;
        // A request can advance the refill clock before the ticker reaches it.
        assert_eq!(bw.request(a1, DOWN, BLOCK_GRANT, now), Grant::Queued);
        let mut totals = [0; 2];
        while let Some((consumer, DOWN, bytes)) = bw.poll_grant() {
            totals[usize::from(consumer == b.into())] += bytes;
        }
        assert_eq!(bw.stats().download.queued_bytes, 0);
        for (i, peer) in [a2, b].into_iter().enumerate() {
            while let Grant::Granted(bytes) = bw.request(peer, DOWN, MAX_GRANT, now) {
                totals[i] += bytes;
            }
        }
        assert_eq!(totals, [expected_a, expected_b]);
    }
}

#[test]
fn download_shares_carry_fractional_credit_between_ticks() {
    // Cover odd whole-byte refills with spare credit after the handoff, and
    // refills with fewer whole bytes than torrents (including zero-byte ticks).
    for (rate, expected) in [(54, [135, 405]), (4, [10, 30])] {
        let start = Instant::now();
        let mut bw = manager(download(0));
        let a = bw.add_torrent(Limits::UNLIMITED);
        let b = bw.add_torrent_with_weight(Limits::UNLIMITED, 3);
        let peers = [a, b].map(|torrent| peer(&mut bw, torrent, 1));
        for peer in peers {
            assert_eq!(bw.request(peer, DOWN, 1, start), Grant::Queued);
        }
        bw.set_limits(LimitTarget::Global, download(rate));
        let mut totals = [0; 2];
        for tick in 1..=100 {
            let now = start + REFILL_INTERVAL * tick;
            bw.refill(now);
            while let Some((consumer, DOWN, bytes)) = bw.poll_grant() {
                totals[usize::from(consumer == peers[1].into())] += bytes;
            }
            for (peer, total) in peers.into_iter().zip(&mut totals) {
                while let Grant::Granted(bytes) = bw.request(peer, DOWN, 1, now) {
                    *total += bytes;
                }
            }
        }
        assert_eq!(totals, expected, "global cap {rate} B/s");
    }
}

fn contended_download_refill() -> (Bandwidth, Instant, [TorrentId; 2], [PeerId; 2]) {
    download_pair(128 * 1024, Limits::UNLIMITED)
}

fn download_pair(
    tick_bytes: u32,
    first_limits: Limits,
) -> (Bandwidth, Instant, [TorrentId; 2], [PeerId; 2]) {
    let start = Instant::now();
    let mut bw = manager(download(0));
    let torrents = [first_limits, Limits::UNLIMITED].map(|limits| bw.add_torrent(limits));
    let peers = torrents.map(|torrent| peer(&mut bw, torrent, 1));
    for peer in peers {
        assert_eq!(bw.request(peer, DOWN, BLOCK_GRANT, start), Grant::Queued);
    }
    bw.set_limits(LimitTarget::Global, download(u64::from(tick_bytes) * 10));
    let now = start + REFILL_INTERVAL;
    bw.refill(now);
    for peer in peers {
        assert_eq!(
            bw.poll_grant(),
            Some((peer.into(), DOWN, (tick_bytes / 2).min(BLOCK_GRANT)))
        );
    }
    (bw, now, torrents, peers)
}

#[test]
fn a_short_download_can_reuse_its_refund_while_another_torrent_owes_overage() {
    let (mut bw, now, [a_torrent, _], [a, b]) = download_pair(BLOCK_GRANT, Limits::UNLIMITED);
    bw.charge_download_overage(a, 16 * 1024, now);
    assert!(bw.has_download_share_debt(a_torrent));
    assert_eq!(bw.release(b, DOWN, 4 * 1024), 4 * 1024);
    assert_eq!(bw.request(a, DOWN, BLOCK_GRANT, now), Grant::Queued);
    assert_eq!(
        bw.request(b, DOWN, BLOCK_GRANT, now),
        Grant::Granted(4 * 1024)
    );

    bw.refill(now + REFILL_INTERVAL);
    assert_eq!(bw.poll_grant(), None);
}

#[test]
fn late_web_seed_overage_preserves_queued_credit_and_reduces_later_shares() {
    for refill_before_chunk in [false, true] {
        let (mut bw, now, [a_torrent, _], [web, b]) = download_pair(BLOCK_GRANT, Limits::UNLIMITED);
        assert_eq!(bw.request(b, DOWN, BLOCK_GRANT, now), Grant::Queued);
        let next = now + REFILL_INTERVAL;
        if refill_before_chunk {
            bw.refill(next);
        }
        bw.charge_download_overage(web, 16 * 1024, next);
        assert_eq!(bw.poll_grant(), Some((b.into(), DOWN, BLOCK_GRANT)));
        assert!(bw.has_download_share_debt(a_torrent));

        for peer in [web, b] {
            assert_eq!(bw.request(peer, DOWN, BLOCK_GRANT, next), Grant::Queued);
        }
        bw.refill(next + REFILL_INTERVAL);
        assert_eq!(bw.poll_grant(), None);
        bw.refill(next + 2 * REFILL_INTERVAL);
        assert_eq!(bw.poll_grant(), Some((b.into(), DOWN, BLOCK_GRANT)));
        assert_eq!(bw.poll_grant(), None);
    }
}

#[test]
fn late_web_seed_overage_from_an_uncontended_grant_preserves_queued_credit() {
    let start = Instant::now();
    let mut bw = manager(download(u64::from(BLOCK_GRANT) * 10));
    let a_torrent = bw.add_torrent(Limits::UNLIMITED);
    let b_torrent = bw.add_torrent(Limits::UNLIMITED);
    let web = peer(&mut bw, a_torrent, 1);
    let b = peer(&mut bw, b_torrent, 1);
    assert_eq!(
        bw.request(web, DOWN, BLOCK_GRANT, start),
        Grant::Granted(BLOCK_GRANT)
    );
    assert_eq!(bw.request(b, DOWN, BLOCK_GRANT, start), Grant::Queued);

    let next = start + REFILL_INTERVAL;
    bw.charge_download_overage(web, u64::from(BLOCK_GRANT), next);
    assert_eq!(bw.poll_grant(), Some((b.into(), DOWN, BLOCK_GRANT)));
    assert!(bw.has_download_share_debt(a_torrent));

    for peer in [web, b] {
        assert_eq!(bw.request(peer, DOWN, BLOCK_GRANT, next), Grant::Queued);
    }
    bw.refill(next + REFILL_INTERVAL);
    assert_eq!(bw.poll_grant(), None);
    bw.refill(next + 2 * REFILL_INTERVAL);
    assert_eq!(bw.poll_grant(), Some((b.into(), DOWN, BLOCK_GRANT)));
    assert_eq!(bw.poll_grant(), None);
}

#[test]
fn increasing_a_positive_torrent_limit_preserves_its_download_share() {
    let rate = 128 * 1024 * 10;
    let (mut bw, now, [a_torrent, _], [a, b]) = download_pair(128 * 1024, download(rate));
    assert!(bw.set_limits(LimitTarget::Torrent(a_torrent), download(2 * rate)));
    assert_eq!(
        bw.request(b, DOWN, MAX_GRANT, now),
        Grant::Granted(48 * 1024)
    );
    assert_eq!(
        bw.request(a, DOWN, MAX_GRANT, now),
        Grant::Granted(48 * 1024)
    );
}

#[test]
fn pausing_a_peer_releases_only_the_share_its_torrent_cannot_use() {
    let (mut bw, now, [a_torrent, _], [a, b]) = contended_download_refill();
    let sibling = peer(&mut bw, a_torrent, 1);
    assert!(bw.set_limits(LimitTarget::Peer(sibling), download(32 * 1024 * 10)));
    let next = now + REFILL_INTERVAL;
    // Queue A and B with their current shares already spent. The sibling can
    // use 32 KiB at the next refill even though it has no queued request.
    for peer in [a, b] {
        assert_eq!(
            bw.request(peer, DOWN, MAX_GRANT, now),
            Grant::Granted(48 * 1024)
        );
        assert_eq!(bw.request(peer, DOWN, BLOCK_GRANT, now), Grant::Queued);
    }
    bw.refill(next);
    for peer in [a, b] {
        assert_eq!(bw.poll_grant(), Some((peer.into(), DOWN, BLOCK_GRANT)));
    }
    assert!(bw.set_limits(LimitTarget::Peer(a), download(0)));
    assert_eq!(
        bw.request(b, DOWN, MAX_GRANT, next),
        Grant::Granted(MAX_GRANT)
    );
    assert_eq!(bw.request(b, DOWN, MAX_GRANT, next), Grant::Queued);
    assert_eq!(
        bw.request(sibling, DOWN, MAX_GRANT, next),
        Grant::Granted(32 * 1024)
    );
    // Refunding A's old grant after the limit change cannot restore an
    // allowance when neither peer in A can spend it.
    assert_eq!(bw.release(a, DOWN, BLOCK_GRANT), BLOCK_GRANT);
    assert_eq!(bw.poll_grant(), Some((b.into(), DOWN, BLOCK_GRANT)));
}

#[test]
fn removing_the_only_download_capable_peer_releases_its_torrents_share() {
    let (mut bw, now, [a_torrent, _], [a, b]) = contended_download_refill();
    let paused = peer(&mut bw, a_torrent, 1);
    assert!(bw.set_limits(LimitTarget::Peer(paused), download(0)));
    assert_eq!(bw.request(paused, DOWN, BLOCK_GRANT, now), Grant::Queued);
    assert_eq!(
        bw.request(b, DOWN, MAX_GRANT, now),
        Grant::Granted(48 * 1024)
    );
    assert_eq!(bw.request(b, DOWN, MAX_GRANT, now), Grant::Queued);
    assert_eq!(bw.poll_grant(), None);

    assert!(bw.remove_peer(a));
    assert_eq!(bw.poll_grant(), Some((b.into(), DOWN, 48 * 1024)));
    assert_eq!(bw.poll_grant(), None);
    assert_eq!(bw.stats().download.queued_bytes, u64::from(BLOCK_GRANT));
}

#[test]
fn download_shares_account_for_refunds_and_overage() {
    let (mut bw, now, _, [a, b]) = contended_download_refill();
    assert_eq!(bw.release(a, DOWN, 8 * 1024), 8 * 1024);
    bw.charge_download_overage(a, 4 * 1024, now);
    assert_eq!(
        bw.request(a, DOWN, MAX_GRANT, now),
        Grant::Granted(52 * 1024)
    );
    assert_eq!(bw.request(a, DOWN, BLOCK_GRANT, now), Grant::Queued);
    assert_eq!(
        bw.request(b, DOWN, MAX_GRANT, now),
        Grant::Granted(48 * 1024)
    );
    assert_eq!(bw.poll_grant(), None);
    let stats = bw.stats().download;
    assert_eq!(
        stats.granted_bytes - stats.released_bytes + 4 * 1024,
        128 * 1024
    );
}

#[test]
fn download_shares_are_released_when_a_torrent_is_removed_or_paused() {
    for remove in [false, true] {
        let (mut bw, now, [_, b], [a, old_peer]) = contended_download_refill();
        let newcomer = bw.add_torrent(Limits::UNLIMITED);
        let newcomer = peer(&mut bw, newcomer, 1);
        assert_eq!(bw.request(newcomer, DOWN, MAX_GRANT, now), Grant::Queued);
        assert_eq!(bw.poll_grant(), None);
        if remove {
            assert!(bw.remove_torrent(b));
        } else {
            assert!(bw.set_limits(LimitTarget::Torrent(b), download(0)));
        }
        assert_eq!(bw.poll_grant(), Some((newcomer.into(), DOWN, 48 * 1024)));
        // The newcomer spent only the credit released by B.
        assert_eq!(
            bw.request(a, DOWN, MAX_GRANT, now),
            Grant::Granted(48 * 1024)
        );
        assert_eq!(
            bw.request(old_peer, DOWN, BLOCK_GRANT, now),
            if remove {
                Grant::Granted(0)
            } else {
                Grant::Queued
            }
        );
    }
}

#[test]
fn an_existing_download_can_spend_a_removed_torrents_share() {
    let (mut bw, now, [_, b], [a, _]) = contended_download_refill();
    assert_eq!(
        bw.request(a, DOWN, 48 * 1024, now),
        Grant::Granted(48 * 1024)
    );
    assert_eq!(bw.request(a, DOWN, MAX_GRANT, now), Grant::Queued);
    assert_eq!(bw.poll_grant(), None);

    assert!(bw.remove_torrent(b));
    assert_eq!(bw.poll_grant(), Some((a.into(), DOWN, 48 * 1024)));
    assert_eq!(bw.stats().download.granted_bytes, 128 * 1024);
}

#[test]
fn refunding_a_mixed_grant_restores_free_and_reserved_credit() {
    let (mut bw, now, [_, b], [a, _]) = contended_download_refill();
    assert!(bw.remove_torrent(b));
    assert_eq!(
        bw.request(a, DOWN, MAX_GRANT, now),
        Grant::Granted(MAX_GRANT)
    );
    assert_eq!(bw.release(a, DOWN, 24 * 1024), 24 * 1024);

    let newcomer = bw.add_torrent(Limits::UNLIMITED);
    let newcomer = peer(&mut bw, newcomer, 1);
    assert_eq!(
        bw.request(newcomer, DOWN, MAX_GRANT, now),
        Grant::Granted(48 * 1024)
    );
    assert_eq!(
        bw.request(a, DOWN, BLOCK_GRANT, now),
        Grant::Granted(8 * 1024)
    );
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
