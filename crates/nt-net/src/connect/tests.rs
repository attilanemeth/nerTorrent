use std::net::{AddrParseError, Ipv4Addr, SocketAddrV4, SocketAddrV6};
use std::num::{NonZeroU32, NonZeroUsize};

use proptest::prelude::*;

use super::*;

const TRACKER: Source = Source::Tracker;
const EMPTY: PeerFlags = PeerFlags::from_bits(0);
const DOWNLOAD: TorrentPriority = TorrentPriority::Downloading;
const SEED: TorrentPriority = TorrentPriority::Seeding;

fn addr(last: u8) -> SocketAddr {
    (Ipv4Addr::new(192, 0, 2, last), 6881).into()
}

fn add(scheduler: &mut ConnectScheduler, id: TorrentId, peers: &[SocketAddr], now: Instant) {
    assert_eq!(
        scheduler.add_candidates(id, peers.iter().map(|&addr| (addr, TRACKER, EMPTY)), now),
        peers.len(),
    );
}

fn poll(scheduler: &mut ConnectScheduler, now: Instant) -> ConnectRequest {
    scheduler.poll_connect(now).expect("eligible peer")
}

fn config() -> Config {
    Config {
        attempt_burst: 32,
        ..Config::default()
    }
}

#[test]
fn bep40_ipv4_spec_vectors() {
    let local = SocketAddr::from(([123, 213, 32, 10], 6881));
    for (peer, expected) in [
        ([98, 76, 54, 32], 0xec2d_7224),
        ([123, 213, 32, 234], 0x9956_8189),
        ([123, 213, 70, 234], 0x0ce9_bcea),
    ] {
        let peer = SocketAddr::from((peer, 6881));
        assert_eq!(bep40_priority(local, peer), Some(expected));
        assert_eq!(bep40_priority(peer, local), Some(expected));
    }
    let mapped = SocketAddr::from((Ipv4Addr::new(98, 76, 54, 32).to_ipv6_mapped(), 6881));
    assert_eq!(bep40_priority(local, mapped), Some(0xec2d_7224));
}

#[test]
fn bep40_ipv6_masks_and_ports() -> Result<(), AddrParseError> {
    // CRC32-C values computed independently over the explicitly masked byte pairs.
    for (local, peer, expected) in [
        (
            "[2001:db8:1234:fff:abcd::a]:6881",
            "[2001:db8:ffff:abab:abcd::b]:6881",
            0x1199_1aa4,
        ),
        (
            "[2001:db8:1234:12fe:abcd::a]:6881",
            "[2001:db8:1234:34ef:abcd::b]:6881",
            0x3b0d_d4bd,
        ),
        (
            "[2001:db8:1234:12fe:abcd::a]:6881",
            "[2001:db8:1234:12ef:abcd::b]:6881",
            0xc7e0_f77e,
        ),
        ("[2001:db8::10]:6881", "[2001:db8::fe]:6881", 0x5676_0c10),
        ("[2001:db8::10]:6881", "[2001:db8::10]:1", 0x79e9_f077),
        ("192.0.2.1:6881", "192.0.2.1:1", 0x79e9_f077),
    ] {
        let (local, peer) = (local.parse()?, peer.parse()?);
        assert_eq!(bep40_priority(local, peer), Some(expected));
        assert_eq!(bep40_priority(peer, local), Some(expected));
    }
    assert_eq!(bep40_priority("[2001:db8::10]:1".parse()?, addr(1)), None);
    Ok(())
}

#[test]
fn ranks_canonical_priority_before_failures_and_sources() {
    let now = Instant::now();
    let mut scheduler = ConnectScheduler::new(config());
    let high = SocketAddr::from(([98, 76, 54, 32], 6881));
    let low = SocketAddr::from(([123, 213, 32, 234], 6881));
    scheduler.add_torrent(1, 2, DOWNLOAD);
    scheduler.add_candidates(
        1,
        [(low, Source::Incoming, EMPTY), (high, TRACKER, EMPTY)],
        now,
    );

    // The external address can be learned after peers have been discovered.
    scheduler.set_external_addresses(ExternalAddresses {
        ipv4: Some(SocketAddrV4::new(Ipv4Addr::new(123, 213, 32, 10), 6881)),
        ipv6: None,
    });
    let first = poll(&mut scheduler, now);
    assert_eq!(first.addr, high);
    scheduler.on_failed(first.connection, FailureReason::Transport, now);

    let second = poll(&mut scheduler, now + Duration::from_secs(30));
    assert_eq!(second.addr, high);
    assert_eq!(
        poll(&mut scheduler, now + Duration::from_secs(30)).addr,
        low
    );
}

#[test]
fn fewer_failures_win_a_hash_tie_then_source_rank() {
    let now = Instant::now();
    let mut scheduler = ConnectScheduler::new(config());
    scheduler.add_torrent(1, 2, DOWNLOAD);
    scheduler.add_candidates(
        1,
        [
            (addr(1), Source::Incoming, EMPTY),
            (addr(2), TRACKER, EMPTY),
        ],
        now,
    );
    let first = poll(&mut scheduler, now);
    assert_eq!(first.addr, addr(1));
    scheduler.on_failed(first.connection, FailureReason::Handshake, now);
    assert_eq!(
        poll(&mut scheduler, now + Duration::from_secs(30)).addr,
        addr(2)
    );
}

#[test]
fn pool_evicts_the_worst_ready_candidate_with_custom_source_order() {
    let now = Instant::now();
    let mut scheduler = ConnectScheduler::new(Config {
        candidate_limit: 2,
        source_ranks: SourceRanks {
            tracker: 3,
            pex: 2,
            dht: 1,
            incoming: 0,
        },
        ..config()
    });
    scheduler.add_torrent(1, 2, DOWNLOAD);
    assert_eq!(
        scheduler.add_candidates(
            1,
            [
                (addr(1), Source::Incoming, EMPTY),
                (addr(2), Source::Pex, EMPTY),
                (addr(3), TRACKER, EMPTY),
                (addr(4), Source::Dht, EMPTY),
            ],
            now,
        ),
        3,
    );
    assert_eq!(scheduler.stats().candidates, 2);
    assert_eq!(poll(&mut scheduler, now).addr, addr(3));
    assert_eq!(poll(&mut scheduler, now).addr, addr(2));
}

#[test]
fn a_better_discovery_replaces_a_cooling_candidate_at_capacity() {
    let now = Instant::now();
    let mut scheduler = ConnectScheduler::new(Config {
        candidate_limit: 1,
        ..config()
    });
    assert!(scheduler.add_torrent(1, 1, DOWNLOAD));
    add(&mut scheduler, 1, &[addr(1)], now);
    let first = poll(&mut scheduler, now);
    assert!(scheduler.on_failed(first.connection, FailureReason::Transport, now));
    assert_eq!(
        scheduler.next_deadline(),
        Some(now + Duration::from_secs(30))
    );

    assert_eq!(
        scheduler.add_candidates(1, [(addr(2), Source::Incoming, EMPTY)], now),
        1
    );
    assert_eq!(scheduler.stats().candidates, 1);
    let next = poll(&mut scheduler, now);
    assert_eq!(next.addr, addr(2));
    assert!(scheduler.ban(1, next.addr));
    assert!(scheduler.on_closed(next.connection));
    assert_eq!(scheduler.next_deadline(), None);
    assert!(
        scheduler
            .poll_connect(now + Duration::from_secs(30))
            .is_none()
    );
}

#[test]
fn rediscovery_merges_sources_and_all_pex_flags_by_endpoint() {
    let now = Instant::now();
    let mut scheduler = ConnectScheduler::new(config());
    scheduler.add_torrent(1, 2, DOWNLOAD);
    let mapped = SocketAddr::from((Ipv4Addr::new(192, 0, 2, 1).to_ipv6_mapped(), 6881));
    scheduler.add_candidates(
        1,
        [
            (addr(1), TRACKER, EMPTY),
            (mapped, Source::Dht, EMPTY),
            (addr(1), Source::Pex, PeerFlags::UTP),
            (addr(1), Source::Pex, PeerFlags::PREFERS_ENCRYPTION),
            (addr(1), Source::Pex, PeerFlags::HOLEPUNCH),
        ],
        now,
    );
    assert_eq!(scheduler.stats().candidates, 1);
    let request = poll(&mut scheduler, now);
    assert_eq!(request.addr, addr(1));
    assert_eq!(request.transport_hint, TransportHint::Utp);
    assert!(request.encryption_hint);
    assert!(request.flags.contains(PeerFlags::HOLEPUNCH));
    assert!(request.sources.contains(Source::Tracker));
    assert!(request.sources.contains(Source::Dht));
    assert!(request.sources.contains(Source::Pex));
    assert!(scheduler.poll_connect(now).is_none());
}

#[test]
fn rejects_unusable_endpoints_and_own_endpoint() {
    let now = Instant::now();
    let mut scheduler = ConnectScheduler::new(Config {
        external_addresses: ExternalAddresses {
            ipv4: Some(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 6881)),
            ipv6: None,
        },
        ..config()
    });
    scheduler.add_torrent(1, 2, DOWNLOAD);
    let usable = SocketAddr::from(([192, 0, 2, 1], 6882));
    assert_eq!(
        scheduler.add_candidates(
            1,
            [
                addr(1),
                SocketAddr::from(([0, 0, 0, 0], 6881)),
                SocketAddr::from(([255, 255, 255, 255], 6881)),
                SocketAddr::from(([239, 0, 0, 1], 6881)),
                SocketAddr::from(([192, 0, 2, 1], 0)),
                usable,
            ]
            .map(|addr| (addr, TRACKER, EMPTY)),
            now,
        ),
        1,
    );
    assert_eq!(poll(&mut scheduler, now).addr, usable);
}

#[test]
fn mapped_external_endpoint_blocks_self_dials_and_ranks_ipv4_peers() {
    let now = Instant::now();
    let ip = Ipv4Addr::new(123, 213, 32, 10);
    let own = SocketAddr::from((ip, 6881));
    let mapped = SocketAddrV6::new(ip.to_ipv6_mapped(), 6881, 0, 0);
    let addresses = ExternalAddresses {
        ipv4: None,
        ipv6: Some(mapped),
    };
    let high = SocketAddr::from(([98, 76, 54, 32], 6881));
    let low = SocketAddr::from(([123, 213, 32, 234], 6881));

    for install_on_creation in [true, false] {
        let mut scheduler = ConnectScheduler::new(Config {
            external_addresses: if install_on_creation {
                addresses
            } else {
                ExternalAddresses::default()
            },
            ..config()
        });
        assert!(scheduler.add_torrent(1, 3, DOWNLOAD));
        assert_eq!(
            scheduler.add_candidates(
                1,
                [(low, Source::Incoming, EMPTY), (high, TRACKER, EMPTY)],
                now,
            ),
            2
        );
        if !install_on_creation {
            add(&mut scheduler, 1, &[own], now);
            scheduler.set_external_addresses(addresses);
        }
        assert_eq!(
            scheduler.add_candidates(
                1,
                [(own, TRACKER, EMPTY), (mapped.into(), TRACKER, EMPTY)],
                now
            ),
            0
        );
        assert!(scheduler.admit_incoming(1, own).is_none());
        assert!(scheduler.admit_incoming(1, mapped.into()).is_none());
        assert_eq!(poll(&mut scheduler, now).addr, high);
        assert_eq!(poll(&mut scheduler, now).addr, low);
        assert!(scheduler.poll_connect(now).is_none());
    }
}

#[test]
fn equally_needy_torrents_rotate_when_each_dial_closes_before_the_next_poll() {
    let now = Instant::now();
    let mut scheduler = ConnectScheduler::new(Config {
        global_limit: 1,
        ..config()
    });
    for id in [1, 2] {
        assert!(scheduler.add_torrent(id, 1, DOWNLOAD));
        add(&mut scheduler, id, &[addr(id as u8)], now);
    }

    for id in [1, 2, 1, 2, 1, 2] {
        let request = poll(&mut scheduler, now);
        assert_eq!(request.torrent, id);
        assert!(scheduler.on_connected(request.connection));
        assert!(scheduler.on_closed(request.connection));
    }
}

#[test]
fn downloads_first_and_lowest_ratio_counts_half_open_reservations() {
    let now = Instant::now();
    let mut scheduler = ConnectScheduler::new(config());
    scheduler.add_torrent(1, 2, DOWNLOAD);
    scheduler.add_torrent(2, 4, DOWNLOAD);
    scheduler.add_torrent(3, 6, SEED);
    add(&mut scheduler, 1, &[addr(1), addr(2)], now);
    add(
        &mut scheduler,
        2,
        &[addr(3), addr(4), addr(5), addr(6)],
        now,
    );
    add(&mut scheduler, 3, &[addr(7)], now);

    // With half-open occupancy (1/2, 1/4), torrent 2 is needier. At (1/2, 2/4),
    // torrent 1 has waited longer. The seed uses remaining capacity after both targets.
    for torrent in [1, 2, 2, 1, 2, 2, 3] {
        assert_eq!(poll(&mut scheduler, now).torrent, torrent);
    }
    assert!(scheduler.poll_connect(now).is_none());
    assert_eq!(scheduler.next_deadline(), None);
}

#[test]
fn backoff_doubles_caps_and_survives_rediscovery() {
    let mut now = Instant::now();
    let mut scheduler = ConnectScheduler::new(Config {
        failures_before_ban: NonZeroU32::MAX,
        candidate_limit: 1,
        ..config()
    });
    scheduler.add_torrent(1, 1, DOWNLOAD);
    add(&mut scheduler, 1, &[addr(2)], now);
    for seconds in [30, 60, 120, 240, 480, 960, 1920, 3600, 3600] {
        let request = poll(&mut scheduler, now);
        assert_eq!(request.addr, addr(2));
        assert!(scheduler.on_failed(request.connection, FailureReason::Timeout, now));
        add(&mut scheduler, 1, &[addr(2)], now);
        let deadline = now + Duration::from_secs(seconds);
        assert_eq!(scheduler.next_deadline(), Some(deadline));
        assert!(
            scheduler
                .poll_connect(deadline - Duration::from_nanos(1))
                .is_none()
        );
        now = deadline;
    }
    assert_eq!(scheduler.stats().failures.timeout, 9);
}

#[test]
fn automatic_and_explicit_bans_block_rediscovery() {
    let start = Instant::now();
    let mut scheduler = ConnectScheduler::new(config());
    scheduler.add_torrent(1, 1, DOWNLOAD);
    add(&mut scheduler, 1, &[addr(1)], start);
    for secs in [0, 30, 90] {
        let now = start + Duration::from_secs(secs);
        let request = poll(&mut scheduler, now);
        scheduler.on_failed(request.connection, FailureReason::Timeout, now);
    }

    let now = start + Duration::from_secs(3600);
    assert!(scheduler.ban(1, addr(2)));
    assert_eq!(
        scheduler.add_candidates(
            1,
            [(addr(1), TRACKER, EMPTY), (addr(2), Source::Pex, EMPTY)],
            now
        ),
        0,
    );
    assert!(scheduler.admit_incoming(1, addr(1)).is_none());
    assert!(scheduler.poll_connect(now).is_none());
    assert_eq!(scheduler.next_deadline(), None);
    assert_eq!(scheduler.stats().banned, 2);
    assert!(scheduler.unban(1, addr(2)));
    add(&mut scheduler, 1, &[addr(2)], now);
    assert_eq!(poll(&mut scheduler, now).addr, addr(2));
}

#[test]
fn ban_history_is_bounded() {
    let mut scheduler = ConnectScheduler::new(Config {
        ban_limit: NonZeroUsize::MIN,
        ..config()
    });
    scheduler.add_torrent(1, 1, DOWNLOAD);
    assert!(scheduler.ban(1, addr(1)));
    assert!(scheduler.ban(1, addr(2)));
    assert_eq!(scheduler.stats().banned, 1);
    assert!(!scheduler.unban(1, addr(1)));
    assert!(scheduler.unban(1, addr(2)));
}

#[test]
fn success_resets_the_consecutive_failure_count() {
    let start = Instant::now();
    let mut scheduler = ConnectScheduler::new(config());
    scheduler.add_torrent(1, 1, DOWNLOAD);
    add(&mut scheduler, 1, &[addr(1)], start);
    let failed = poll(&mut scheduler, start);
    assert!(scheduler.on_failed(failed.connection, FailureReason::Transport, start));
    let now = start + Duration::from_secs(30);
    let success = poll(&mut scheduler, now);
    assert!(scheduler.on_connected(success.connection));
    assert!(scheduler.on_connected(success.connection));
    assert_eq!(scheduler.stats().connected, 1);
    assert!(scheduler.on_closed(success.connection));
    let failed_again = poll(&mut scheduler, now);
    assert!(scheduler.on_failed(failed_again.connection, FailureReason::Transport, now));
    assert_eq!(
        scheduler.next_deadline(),
        Some(now + Duration::from_secs(30))
    );
}

#[test]
fn removing_a_torrent_keeps_endpoints_reserved_and_ignores_stale_events() {
    let now = Instant::now();
    let mut scheduler = ConnectScheduler::new(config());
    scheduler.add_torrent(1, 1, DOWNLOAD);
    scheduler.add_torrent(2, 1, SEED);
    add(&mut scheduler, 1, &[addr(1)], now);
    add(&mut scheduler, 2, &[addr(1)], now);
    let first = poll(&mut scheduler, now);
    assert_eq!(scheduler.remove_torrent(1), [first.connection]);
    assert!(scheduler.add_torrent(1, 1, DOWNLOAD));
    assert!(!scheduler.on_connected(first.connection));
    assert!(scheduler.poll_connect(now).is_none());
    assert_eq!(scheduler.next_deadline(), None);
    assert_eq!(scheduler.stats().half_open, 1);
    assert!(scheduler.on_closed(first.connection));

    let second = poll(&mut scheduler, now);
    assert_eq!(second.torrent, 2);
    assert_ne!(second.connection, first.connection);
    assert!(!scheduler.on_failed(first.connection, FailureReason::Timeout, now));
    assert!(!scheduler.on_closed(first.connection));
    assert!(scheduler.on_connected(second.connection));
    assert_eq!(scheduler.stats().connected, 1);
}

#[test]
fn incoming_can_overrun_soft_target_but_shares_the_hard_budget() {
    let now = Instant::now();
    let mut scheduler = ConnectScheduler::new(Config {
        global_limit: 2,
        ..config()
    });
    scheduler.add_torrent(1, 1, DOWNLOAD);
    scheduler.add_torrent(2, 1, SEED);
    add(&mut scheduler, 1, &[addr(3)], now);
    add(&mut scheduler, 2, &[addr(4)], now);

    let first = scheduler.admit_incoming(1, addr(1)).expect("incoming");
    assert!(scheduler.admit_incoming(2, addr(1)).is_none());
    let second = scheduler
        .admit_incoming(1, addr(2))
        .expect("incoming beyond target");
    assert!(scheduler.poll_connect(now).is_none());
    assert_eq!(scheduler.next_deadline(), None);
    assert!(scheduler.admit_incoming(2, addr(4)).is_none());

    assert!(scheduler.on_closed(second));
    assert_eq!(poll(&mut scheduler, now).torrent, 2);
    assert_eq!(
        scheduler.torrent_stats(1).map(|stats| stats.connected),
        Some(1)
    );
    assert!(scheduler.on_closed(first));
}

#[test]
fn deadline_respects_rate_and_half_open_capacity() {
    let start = Instant::now();
    let mut scheduler = ConnectScheduler::new(Config {
        half_open_limit: 1,
        ..Config::default()
    });
    scheduler.add_torrent(1, 2, DOWNLOAD);
    add(&mut scheduler, 1, &[addr(1), addr(2)], start);
    assert_eq!(scheduler.next_deadline(), Some(start));
    let first = poll(&mut scheduler, start);
    assert_eq!(scheduler.next_deadline(), None);
    assert!(scheduler.on_connected(first.connection));

    let next_token = start + Duration::from_nanos(33_333_334);
    assert_eq!(scheduler.next_deadline(), Some(next_token));
    assert!(
        scheduler
            .poll_connect(next_token - Duration::from_nanos(1))
            .is_none()
    );
    assert!(scheduler.poll_connect(start).is_none());
    assert_eq!(poll(&mut scheduler, next_token).addr, addr(2));
}

#[test]
fn incoming_candidates_require_a_dialable_endpoint_discovery() {
    let now = Instant::now();
    let mut scheduler = ConnectScheduler::new(Config::default());
    scheduler.add_torrent(1, 1, DOWNLOAD);
    let connection = scheduler.admit_incoming(1, addr(1)).expect("incoming");
    assert_eq!(scheduler.next_deadline(), None);
    assert!(scheduler.on_closed(connection));
    assert_eq!(scheduler.next_deadline(), None);
    assert!(scheduler.poll_connect(now).is_none());

    scheduler.add_candidates(1, [(addr(1), Source::Incoming, EMPTY)], now);
    assert_eq!(scheduler.next_deadline(), Some(now));
    assert!(poll(&mut scheduler, now).sources.contains(Source::Incoming));
}

#[test]
fn no_timer_for_a_retry_blocked_by_another_torrent() {
    let now = Instant::now();
    let mut scheduler = ConnectScheduler::new(config());
    scheduler.add_torrent(1, 1, DOWNLOAD);
    scheduler.add_torrent(2, 1, SEED);
    add(&mut scheduler, 1, &[addr(1)], now);
    add(&mut scheduler, 2, &[addr(1)], now);

    let first = poll(&mut scheduler, now);
    assert!(scheduler.on_failed(first.connection, FailureReason::Timeout, now));
    let second = poll(&mut scheduler, now);
    assert_eq!(second.torrent, 2);
    assert_eq!(scheduler.torrents[&1].pool.next_retry(), None);
    assert_eq!(scheduler.next_deadline(), None);

    assert!(scheduler.set_torrent_target(2, 0));
    assert!(scheduler.on_closed(second.connection));
    assert_eq!(
        scheduler.next_deadline(),
        Some(now + Duration::from_secs(30))
    );
}

#[test]
fn shared_endpoint_reservations_hide_existing_and_new_candidates_until_release() {
    let now = Instant::now();
    let mut scheduler = ConnectScheduler::new(config());
    let peers = [addr(1), addr(2), addr(3)];
    assert!(scheduler.add_torrent(0, 1, SEED));
    assert!(scheduler.add_torrent(1, 1, DOWNLOAD));
    assert!(scheduler.add_torrent(2, 1, DOWNLOAD));
    add(&mut scheduler, 1, &peers, now);

    let reservations = peers.map(|addr| scheduler.admit_incoming(0, addr).expect("reserved"));
    add(&mut scheduler, 2, &peers, now);
    assert!(scheduler.poll_connect(now).is_none());
    assert_eq!(scheduler.next_deadline(), None);
    for id in [1, 2] {
        let pool = &scheduler.torrents[&id].pool;
        assert_eq!(pool.len(), peers.len());
        assert_eq!(pool.best_ready(), None);
    }

    assert_eq!(scheduler.remove_torrent(0), reservations);
    assert_eq!(scheduler.next_deadline(), None);
    assert!(scheduler.on_closed(reservations[2]));
    assert_eq!(scheduler.next_deadline(), Some(now));
    let request = poll(&mut scheduler, now);
    assert_eq!(request.addr, peers[2]);
    assert!(scheduler.poll_connect(now).is_none());
    assert_eq!(scheduler.next_deadline(), None);
}

proptest! {
    #[test]
    fn rate_slots_and_unique_addresses_hold_through_mixed_outcomes(
        half_open_limit in 1usize..12,
        global_limit in 1usize..20,
        rate in 1u32..140,
        burst in 1u32..15,
        operations in prop::collection::vec((0u64..200_000_000, 0u8..4, any::<usize>()), 2..100),
    ) {
        let mut scheduler = ConnectScheduler::new(Config {
            half_open_limit,
            global_limit,
            attempts_per_second: rate,
            attempt_burst: burst,
            ..Config::default()
        });
        let start = Instant::now();
        for id in 0..4 {
            scheduler.add_torrent(id, 15, DOWNLOAD);
            let peers: Vec<_> = (1..=20).map(addr).collect();
            add(&mut scheduler, id, &peers, start);
        }

        let mut ticks = 0u64;
        let mut live: Vec<(ConnectRequest, bool)> = Vec::new();
        let mut issued_at = Vec::new();
        for (elapsed, action, which) in operations {
            ticks += elapsed;
            let now = start + Duration::from_nanos(ticks);
            if !live.is_empty() {
                let index = which % live.len();
                let (request, connected) = live[index];
                match action {
                    0 => {
                        prop_assert!(scheduler.on_closed(request.connection));
                        live.swap_remove(index);
                    }
                    1 if !connected => {
                        prop_assert!(scheduler.on_failed(request.connection, FailureReason::Timeout, now));
                        live.swap_remove(index);
                    }
                    2 if !connected => {
                        prop_assert!(scheduler.on_connected(request.connection));
                        live[index].1 = true;
                    }
                    _ => {}
                }
            }

            while let Some(request) = scheduler.poll_connect(now) {
                prop_assert!(!live.iter().any(|(existing, _)| existing.addr == request.addr));
                live.push((request, false));
                issued_at.push(ticks);
                let half_open = live.iter().filter(|(_, connected)| !connected).count();
                prop_assert!(half_open <= half_open_limit);
                prop_assert!(live.len() <= global_limit);
                prop_assert_eq!(scheduler.stats().half_open, half_open);

                // Every interval can spend a full burst plus tokens earned within it.
                for (index, &earliest) in issued_at.iter().enumerate() {
                    let max = u64::from(burst) + (ticks - earliest) * u64::from(rate) / 1_000_000_000;
                    prop_assert!((issued_at.len() - index) as u64 <= max);
                }
            }

            prop_assert_eq!(scheduler.stats().half_open, live.iter().filter(|(_, connected)| !connected).count());
            prop_assert_eq!(scheduler.stats().connected + scheduler.stats().half_open, live.len());
        }
    }
}

#[test]
fn global_pool_limits_bound_memberships_bans_and_batch_work() {
    let limit = PoolLimits {
        torrents: 2,
        candidates: 2,
        bans: 2,
        observations_per_batch: 2,
    };
    let now = Instant::now();
    let mut scheduler = ConnectScheduler::new_with_pool_limits(config(), limit);
    assert!(scheduler.add_torrent(1, 100, DOWNLOAD));
    assert!(scheduler.add_torrent(2, 100, DOWNLOAD));
    assert!(!scheduler.add_torrent(3, 100, DOWNLOAD));

    add(&mut scheduler, 1, &[addr(1)], now);
    let observations = [addr(0), addr(1), addr(2)].map(|ip| (ip, TRACKER, EMPTY));
    assert_eq!(scheduler.add_candidates(1, observations, now), 2);
    // Each retained membership is charged, even for a duplicate endpoint across torrents.
    assert_eq!(scheduler.stats().candidates, 2);
    let _reserved = scheduler.admit_incoming(1, addr(1)).unwrap();
    assert_eq!(
        scheduler.add_candidates(2, [(addr(1), TRACKER, EMPTY)], now),
        0
    );

    assert!(scheduler.ban(1, addr(1)));
    assert_eq!(scheduler.stats().candidates, 1);
    add(&mut scheduler, 2, &[addr(1)], now);
    assert!(scheduler.ban(2, addr(9)));
    assert!(!scheduler.ban(2, addr(10)));
    assert_eq!(scheduler.stats().banned, 2);
    assert!(scheduler.unban(2, addr(9)));
    assert!(scheduler.ban(2, addr(10)));
    scheduler.remove_torrent(1);
    assert_eq!(scheduler.stats().candidates, 1);
    assert_eq!(scheduler.stats().banned, 1);
    assert!(scheduler.add_torrent(3, 100, DOWNLOAD));
    add(&mut scheduler, 3, &[addr(1)], now);
    assert_eq!(scheduler.stats().candidates, 2);
}

#[test]
fn empty_torrent_can_dial_when_global_candidate_pool_is_full() {
    let now = Instant::now();
    let mut scheduler = ConnectScheduler::new_with_pool_limits(
        config(),
        PoolLimits {
            candidates: 2,
            ..PoolLimits::default()
        },
    );
    assert!(scheduler.add_torrent(1, 2, DOWNLOAD));
    add(&mut scheduler, 1, &[addr(1), addr(2)], now);
    let first = poll(&mut scheduler, now);
    assert!(scheduler.on_connected(first.connection));

    assert!(scheduler.add_torrent(2, 1, DOWNLOAD));
    add(&mut scheduler, 2, &[addr(3)], now);
    assert_eq!(scheduler.stats().candidates, 2);
    assert_eq!(scheduler.torrent_stats(1).unwrap().candidates, 1);
    assert_eq!(scheduler.candidates_by_endpoint.torrents(first.addr), &[1]);
    let second = poll(&mut scheduler, now);
    assert_eq!((second.torrent, second.addr), (2, addr(3)));

    // Both stored candidates now back live reservations. Reclamation must leave
    // the connection itself and its lifecycle intact.
    assert!(scheduler.add_torrent(3, 1, DOWNLOAD));
    add(&mut scheduler, 3, &[addr(4)], now);
    assert_eq!(scheduler.stats().candidates, 2);
    let third = poll(&mut scheduler, now);
    assert_eq!((third.torrent, third.addr), (3, addr(4)));
    assert!(scheduler.on_connected(second.connection));
    assert!(scheduler.on_closed(second.connection));
    assert!(scheduler.on_closed(first.connection));
}

#[test]
fn exhausted_ban_budget_still_backs_off_failed_candidates() {
    let now = Instant::now();
    let config = Config {
        failures_before_ban: NonZeroU32::MIN,
        ..config()
    };
    let limits = PoolLimits {
        bans: 0,
        ..PoolLimits::default()
    };
    let mut scheduler = ConnectScheduler::new_with_pool_limits(config, limits);
    assert!(scheduler.add_torrent(1, 1, DOWNLOAD));
    add(&mut scheduler, 1, &[addr(1)], now);
    let request = poll(&mut scheduler, now);
    assert!(scheduler.on_failed(request.connection, FailureReason::Timeout, now));
    assert!(scheduler.poll_connect(now).is_none());
    assert_eq!(
        scheduler.next_deadline(),
        Some(now + Duration::from_secs(30))
    );
}
