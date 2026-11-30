#![allow(clippy::unwrap_used)]

mod regressions;

use std::net::Ipv4Addr;

use proptest::prelude::*;

use super::*;
use crate::{
    Config, NodeId,
    krpc::{self, Body, Message, Query, Response},
};

const LOCAL: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 6881);
const REMOTE: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)), 6881);
const REMOTE_ID: NodeId = NodeId([2; 20]);

fn hash(n: u16) -> InfoHash {
    let mut bytes = [0xff; 20];
    bytes[..2].copy_from_slice(&n.to_be_bytes());
    NodeId(bytes)
}

fn ping(transaction: &[u8]) -> Vec<u8> {
    krpc::encode(&Message::new(
        transaction,
        Body::Query {
            id: REMOTE_ID,
            method: Query::Ping,
        },
    ))
}

fn driver(now: Instant, config: DriverConfig) -> DhtDriver {
    DhtDriver::new(
        Dht::new(LOCAL.ip(), [8; 32], now, Config::default()),
        config,
    )
}

fn with_route(now: Instant, config: DriverConfig) -> DhtDriver {
    let mut dht = Dht::new(LOCAL.ip(), [8; 32], now, Config::default());
    dht.handle_incoming(REMOTE, &ping(b"seed"), now).unwrap();
    assert!(dht.poll_transmit(now).is_some());
    DhtDriver::new(dht, config)
}

fn response(driver: &mut DhtDriver, now: Instant, request: &[u8], token: Option<&[u8]>) {
    let packet = krpc::decode(request).unwrap();
    let mut response = Response::new(REMOTE_ID);
    response.token = token;
    response.nodes = Some(Vec::new());
    let mut message = Message::new(packet.transaction, Body::Response(response));
    message.observed_addr = Some(LOCAL);
    driver.handle(&krpc::encode(&message), REMOTE, now).unwrap();
}

fn done(out: &[Out]) -> Vec<(InfoHash, usize)> {
    out.iter()
        .filter_map(|event| match event {
            Out::LookupDone {
                info_hash,
                peers_found,
            } => Some((*info_hash, *peers_found)),
            _ => None,
        })
        .collect()
}

fn sends(out: &[Out]) -> impl Iterator<Item = (SocketAddr, &[u8])> {
    out.iter().filter_map(|event| match event {
        Out::Send { to, bytes } => Some((*to, bytes.as_slice())),
        _ => None,
    })
}

#[test]
fn same_endpoint_hint_from_two_matched_reporters_confirms_without_rekeying() {
    let now = Instant::now();
    let mut driver = driver(now, DriverConfig::default());
    let original_id = driver.id();
    let external = SocketAddr::from(([84, 124, 73, 14], 6881));
    let ip_only = SocketAddr::new(external.ip(), 0);

    for (reporter, hint, expected_raw, expected_vote) in [
        (
            ([44, 1, 0, 1], 6881),
            external,
            vec![Out::ExternalAddress(external)],
            None,
        ),
        (([44, 1, 0, 1], 6882), external, Vec::new(), None),
        (
            ([44, 2, 0, 1], 6881),
            external,
            Vec::new(),
            Some(external.ip()),
        ),
        (
            ([44, 3, 0, 1], 6881),
            ip_only,
            vec![Out::ExternalAddress(ip_only)],
            None,
        ),
    ] {
        let reporter = SocketAddr::from(reporter);
        assert!(driver.ping(reporter, now));
        let requests = driver.poll(now);
        let (to, bytes) = sends(&requests).next().unwrap();
        assert_eq!(to, reporter);
        let mut response = Message::new(
            krpc::decode(bytes).unwrap().transaction,
            Body::Response(Response::new(NodeId::for_ip(reporter.ip(), [2; 20]))),
        );
        response.observed_addr = Some(hint);
        let packet = krpc::encode(&response);

        let mismatched_source = SocketAddr::new([44, 4, 0, 1].into(), reporter.port());
        driver.handle(&packet, mismatched_source, now).unwrap();
        assert_eq!(
            driver.poll_with_external_address_vote(now),
            (Vec::new(), None)
        );

        driver.handle(&packet, reporter, now).unwrap();
        assert_eq!(
            driver.poll_with_external_address_vote(now),
            (expected_raw, expected_vote)
        );
    }
    assert_eq!(driver.id(), original_id);
    assert_eq!(
        driver.poll_with_external_address_vote(now),
        (Vec::new(), None)
    );
    assert!(driver.set_external_ip(external.ip(), now));
    assert_eq!(driver.id(), NodeId::for_ip(external.ip(), original_id.0));
}

#[test]
fn starts_immediately_and_uses_seeded_periodic_jitter() {
    let now = Instant::now();
    let config = DriverConfig {
        jitter_seed: 42,
        upload_bytes_per_second: 1_000_000,
        ..DriverConfig::default()
    };
    let mut one = with_route(now, config.clone());
    let mut two = with_route(now, config);
    let mut periods = BTreeSet::new();
    for n in 0..100 {
        let key = hash(n);
        for driver in [&mut one, &mut two] {
            assert!(driver.track(key, None, now));
            assert_eq!(driver.next_deadline(), Some(now));
            let query = driver.poll(now);
            response(driver, now, sends(&query).next().unwrap().1, None);
            assert_eq!(done(&driver.poll(now)), [(key, 0)]);
        }
        let a = one.torrents[&key].periodic.unwrap();
        let b = two.torrents[&key].periodic.unwrap();
        assert_eq!(a, b);
        assert!((810..=990).contains(&(a - now).as_secs()));
        periods.insert(a);
    }
    assert!(periods.len() > 50);
    let first = one.scheduled.first().unwrap().at;
    assert!(done(&one.poll(first - Duration::from_millis(1))).is_empty());
    let query = one.poll(first);
    for (_, bytes) in sends(&query) {
        response(&mut one, first, bytes, None);
    }
    assert!(!done(&one.poll(first)).is_empty());
}

#[test]
fn refreshes_at_most_once_a_minute_without_rescheduling_announces() {
    let now = Instant::now();
    let key = hash(0);
    let mut driver = with_route(now, DriverConfig::default());
    assert!(driver.track(key, Some(51413), now));
    let initial = driver.poll(now);
    assert_eq!(driver.active[&key].mode, LookupMode::Announce(51413));
    assert!(sends(&initial).next().is_some());
    let periodic = driver.torrents[&key].periodic;

    assert!(driver.refresh(key, now + Duration::from_secs(1)));
    assert!(!driver.refresh(key, now + Duration::from_secs(2)));
    for (_, bytes) in sends(&initial) {
        response(&mut driver, now + Duration::from_secs(2), bytes, None);
    }
    assert_eq!(
        done(&driver.poll(now + Duration::from_secs(59))),
        [(key, 0)]
    );
    let refreshed = driver.poll(now + Duration::from_secs(60));
    assert_eq!(driver.active[&key].mode, LookupMode::GetPeers);
    assert_eq!(
        driver.torrents[&key].last_start,
        Some(now + Duration::from_secs(60))
    );
    assert!(sends(&refreshed).next().is_some());
    assert_eq!(driver.torrents[&key].periodic, periodic);
    assert!(driver.refresh(key, now + Duration::from_secs(61)));
    assert_eq!(
        driver.torrents[&key].refresh,
        Some(now + Duration::from_secs(120))
    );
}

#[test]
fn admits_a_thousand_hashes_in_fifo_order_with_eight_slots() {
    let now = Instant::now();
    let config = DriverConfig {
        upload_bytes_per_second: 1_000_000,
        ..DriverConfig::default()
    };
    let mut driver = with_route(now, config);
    for n in (0..1000).rev() {
        assert!(driver.track(hash(n), None, now));
    }
    let mut started = Vec::new();
    let mut finished = Vec::new();
    for _ in 0..126 {
        let out = driver.poll(now);
        assert!(driver.active.len() <= 8);
        finished.extend(done(&out).into_iter().map(|(key, _)| key));
        for (to, bytes) in sends(&out) {
            assert_eq!(to, REMOTE);
            let Body::Query {
                method: Query::GetPeers { info_hash, .. },
                ..
            } = krpc::decode(bytes).unwrap().body
            else {
                panic!("expected get_peers");
            };
            started.push(info_hash);
            response(&mut driver, now, bytes, None);
        }
    }
    let expected: Vec<_> = (0..1000).rev().map(hash).collect();
    assert_eq!(started.len(), expected.len());
    assert_eq!(finished.len(), expected.len());
    assert_eq!(started, expected);
    assert_eq!(finished, expected);
    assert!(driver.active.is_empty());
}

#[test]
fn untrack_cancels_pending_and_drains_the_old_generation_before_retracking() {
    let now = Instant::now();
    let key = hash(1);
    let never_started = hash(2);
    let mut driver = with_route(now, DriverConfig::default());
    assert!(driver.track(never_started, None, now));
    assert!(driver.untrack(never_started));
    assert!(!driver.untrack(never_started));

    assert!(driver.track(key, Some(51413), now));
    let first = driver.poll(now);
    let (_, first_query) = sends(&first).next().unwrap();
    assert!(driver.untrack(key));
    assert!(driver.track(key, None, now));
    assert!(driver.poll(now).is_empty());
    response(&mut driver, now, first_query, Some(b"token"));
    let cancelling = driver.poll(now);
    assert!(done(&cancelling).is_empty());
    assert_eq!(sends(&cancelling).count(), 0);
    let now = now + Duration::from_secs(5);
    let second = driver.poll(now);
    let (_, second_query) = sends(&second).next().unwrap();
    response(&mut driver, now, second_query, None);
    assert_eq!(done(&driver.poll(now)), [(key, 0)]);
}

#[test]
fn untrack_disposes_of_a_request_waiting_for_send_budget() {
    let now = Instant::now();
    let key = hash(1);
    let mut driver = with_route(
        now,
        DriverConfig {
            upload_bytes_per_second: 110,
            ..DriverConfig::default()
        },
    );
    driver.handle(&ping(b"fill"), REMOTE, now).unwrap();
    assert_eq!(sends(&driver.poll(now)).count(), 1);
    assert!(driver.track(key, None, now));
    assert!(driver.poll(now).is_empty());
    assert!(driver.active.contains_key(&key));

    assert!(driver.untrack(key));
    assert!(driver.poll(now + Duration::from_secs(1)).is_empty());
    // Without a cancellation API the node owns the unsent transaction's timeout.
    assert!(driver.active.contains_key(&key));
    assert!(driver.poll(now + Duration::from_secs(6)).is_empty());
    assert!(driver.active.is_empty());
}

#[test]
fn uses_implied_port_and_suppresses_writes_after_the_port_is_disabled() {
    let now = Instant::now();
    let config = DriverConfig {
        implied_port: true,
        ..DriverConfig::default()
    };
    for disable in [false, true] {
        let mut driver = with_route(now, config.clone());
        let key = hash(3);
        assert!(driver.track(key, Some(51413), now));
        let out = driver.poll(now);
        let (_, bytes) = sends(&out).next().unwrap();
        response(&mut driver, now, bytes, Some(b"token"));
        if disable {
            assert!(driver.set_port(key, None));
        }
        let out = driver.poll(now);
        assert_eq!(
            out.iter()
                .filter(|o| **o == Out::ExternalAddress(LOCAL))
                .count(),
            1
        );
        if disable {
            assert_eq!(sends(&out).count(), 0);
            assert!(done(&out).is_empty());
            let timeout = now + Duration::from_secs(5);
            assert_eq!(done(&driver.poll(timeout)), [(key, 0)]);
        } else {
            let (_, bytes) = sends(&out).next().unwrap();
            assert!(matches!(
                krpc::decode(bytes).unwrap().body,
                Body::Query {
                    method: Query::AnnouncePeer {
                        implied_port: Some(true),
                        port: Some(51413),
                        token: b"token",
                        ..
                    },
                    ..
                }
            ));
            response(&mut driver, now, bytes, None);
            assert_eq!(
                driver.poll(now),
                [Out::LookupDone {
                    info_hash: key,
                    peers_found: 0
                }]
            );
        }
    }
}

#[test]
fn startup_looks_for_peers_and_retries_bootstrap_with_exponential_backoff() {
    let now = Instant::now();
    let mut driver = driver(
        now,
        DriverConfig {
            bootstrap_nodes: vec![REMOTE],
            ..DriverConfig::default()
        },
    );
    let key = hash(7);
    assert!(driver.track(key, None, now));
    let startup = driver.poll(now);
    assert_eq!(sends(&startup).count(), 2);
    assert!(sends(&startup).all(|(to, _)| to == REMOTE));
    assert!(done(&startup).is_empty());
    let failure = now + Duration::from_secs(2);
    assert!(done(&driver.poll(failure)).is_empty());
    assert_eq!(driver.torrents[&key].periodic, Some(failure));
    assert!(driver.lookup_blocked);
    assert_eq!(
        driver.dht.discovery_deadline(failure),
        Some(now + Duration::from_secs(3))
    );
    assert!(driver.poll(failure).is_empty());
    assert_eq!(sends(&driver.poll(now + Duration::from_secs(3))).count(), 2);
    let failure = now + Duration::from_secs(5);
    assert!(driver.poll(failure).is_empty());
    assert_eq!(
        driver.dht.discovery_deadline(failure),
        Some(now + Duration::from_secs(7))
    );
    assert!(driver.poll(now + Duration::from_secs(6)).is_empty());
    assert_eq!(sends(&driver.poll(now + Duration::from_secs(7))).count(), 2);
}

#[test]
fn rebootstrap_resumes_when_a_previously_healthy_table_loses_its_contact() {
    let now = Instant::now();
    let mut driver = driver(
        now,
        DriverConfig {
            bootstrap_nodes: vec![REMOTE],
            bootstrap_min_nodes: 1,
            ..DriverConfig::default()
        },
    );
    for _ in 0..2 {
        let out = driver.poll(now);
        assert_eq!(sends(&out).count(), 1);
        response(&mut driver, now, sends(&out).next().unwrap().1, None);
    }
    driver.poll(now);
    let healthy = now + Duration::from_secs(1);
    assert!(driver.poll(healthy).is_empty());

    // Two unanswered get_peers requests mark the previously healthy node bad.
    for n in 0..2 {
        assert!(driver.track(hash(n), None, healthy));
    }
    assert_eq!(sends(&driver.poll(healthy)).count(), 2);
    let timeout = healthy + Duration::from_secs(5);
    let out = driver.poll(timeout);
    let (_, bytes) = sends(&out).next().unwrap();
    assert!(matches!(
        krpc::decode(bytes).unwrap().body,
        Body::Query {
            method: Query::Ping,
            ..
        }
    ));
}

#[test]
fn pulsed_input_cannot_spend_two_bursts_in_the_same_second() {
    let now = Instant::now();
    let mut driver = driver(
        now,
        DriverConfig {
            upload_bytes_per_second: 120,
            max_queued_bytes: 240,
            ..DriverConfig::default()
        },
    );
    let received = ping(b"budget");
    for host in 20..40 {
        let from = ([10, 0, 0, host], 6881).into();
        driver.handle(&received, from, now).unwrap();
    }
    let initial = driver.poll(now);
    let initial_bytes: usize = sends(&initial).map(|(_, bytes)| bytes.len()).sum();
    assert!((1..=120).contains(&initial_bytes));
    assert_eq!(driver.next_deadline(), Some(now + Duration::from_secs(1)));
    let almost = now + Duration::from_millis(999);
    driver.handle(&received, REMOTE, almost).unwrap();
    assert!(driver.poll(almost).is_empty());
    let next = driver.poll(now + Duration::from_secs(1));
    assert!(sends(&next).next().is_some());
    assert!(sends(&next).map(|(_, bytes)| bytes.len()).sum::<usize>() <= 120);
    let mut replies = sends(&initial).count() + sends(&next).count();
    for elapsed in 2..=21 {
        let out = driver.poll(now + Duration::from_secs(elapsed));
        replies += sends(&out).count();
    }
    assert_eq!(replies, 21);
}

#[test]
fn tracking_capacity_is_reusable_and_zero_concurrency_pauses_lookups() {
    let now = Instant::now();
    let mut driver = driver(
        now,
        DriverConfig {
            max_concurrent_lookups: 0,
            max_tracked_hashes: 1,
            ..DriverConfig::default()
        },
    );
    assert!(driver.track(hash(0), None, now));
    assert!(!driver.track(hash(1), None, now));
    assert!(driver.track(hash(0), Some(1), now));
    assert!(driver.poll(now).is_empty());
    assert_eq!(driver.next_deadline(), Some(now + MAINTENANCE_INTERVAL));
    assert!(driver.untrack(hash(0)));
    assert!(driver.track(hash(1), None, now));
}

proptest! {
    #[test]
    fn active_and_scheduled_work_stay_within_capacity(
        limit in 0usize..40,
        operations in prop::collection::vec((0u8..4, 0u16..50, 0u64..7000), 1..180),
    ) {
        let mut now = Instant::now();
        let config = DriverConfig { max_concurrent_lookups: limit, ..DriverConfig::default() };
        let mut driver = with_route(now, config);
        for (action, n, advance_ms) in operations {
            now += Duration::from_millis(advance_ms);
            let key = hash(n);
            match action {
                0 | 1 => { driver.track(key, None, now); }
                2 => { driver.untrack(key); }
                _ => { driver.refresh(key, now); }
            }
            driver.poll(now);
            prop_assert!(driver.active.len() <= limit);
            prop_assert!(driver.scheduled.len() <= driver.torrents.len());
            for entry in &driver.scheduled {
                prop_assert!(!driver.active.contains_key(&entry.hash));
                prop_assert_eq!(driver.torrents[&entry.hash].scheduled, Some(*entry));
            }
        }
    }

    #[test]
    fn emitted_datagrams_fit_every_rolling_second(
        rate in 64usize..1024,
        batches in prop::collection::vec((0u64..1100, 0u8..28), 1..80),
    ) {
        let mut now = Instant::now();
        let mut driver = driver(now, DriverConfig {
            upload_bytes_per_second: rate,
            max_queued_bytes: 1024,
            ..DriverConfig::default()
        });
        let mut history = Vec::new();
        let packet = ping(b"budget");
        for (milliseconds, count) in batches {
            now += Duration::from_millis(milliseconds);
            for host in 20..(20 + count) {
                let from = ([10, 0, 0, host], 6881).into();
                if let Err(error) = driver.handle(&packet, from, now) {
                    prop_assert_eq!(error, IncomingError::Backpressure);
                    break;
                }
            }
            let emitted: usize = sends(&driver.poll(now)).map(|(_, bytes)| bytes.len()).sum();
            history.push((now, emitted));
            let bytes_in_window: usize = history.iter().rev()
                .take_while(|(at, _)| now - *at < Duration::from_secs(1))
                .map(|(_, bytes)| bytes)
                .sum();
            prop_assert!(bytes_in_window <= rate);
        }
    }
}
