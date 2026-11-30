#![allow(clippy::unwrap_used)]

use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::{Duration, Instant},
};

use nt_dht::{
    Config, Dht, Event, NodeId, Outgoing,
    driver::{DhtDriver, DriverConfig, Out},
    krpc::{self, Body, Message, NodeContact, Query, Response},
    lookup::{LookupConfig, LookupKind},
    routing::{NodeCounts, STALE_AFTER},
};

const LOCAL: IpAddr = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
const HASH: NodeId = NodeId([60; 20]);
const REMOTE_ID: NodeId = NodeId([2; 20]);

fn address(host: u8) -> SocketAddr {
    ([10, 0, 0, host], 6881).into()
}

fn node(now: Instant) -> Dht {
    Dht::new(LOCAL, [41; 32], now, Config::default())
}

fn decode_query(bytes: &[u8]) -> Query<'_> {
    let Body::Query { method, .. } = krpc::decode(bytes).unwrap().body else {
        panic!("expected a query");
    };
    method
}

fn reply(to: &[u8], response: Response<'_>) -> Vec<u8> {
    let request = krpc::decode(to).unwrap();
    krpc::encode(&Message::new(request.transaction, Body::Response(response)))
}

fn sends(out: &[Out]) -> impl Iterator<Item = (SocketAddr, &[u8])> {
    out.iter().filter_map(|event| match event {
        Out::Send { to, bytes } => Some((*to, bytes.as_slice())),
        _ => None,
    })
}

fn node_sends(node: &mut Dht, now: Instant) -> Vec<Outgoing> {
    std::iter::from_fn(|| node.poll_transmit(now)).collect()
}

#[test]
fn runtime_contact_is_verified_before_export_and_reusable_on_restart() {
    let now = Instant::now();
    let addr = address(2);
    let mapped =
        std::net::SocketAddrV6::new(Ipv4Addr::new(10, 0, 0, 2).to_ipv6_mapped(), 6881, 0, 0).into();
    let mut dht = node(now);

    assert!(dht.add_node(mapped, Some(REMOTE_ID), now));
    assert!(!dht.ping(addr, now));
    assert!(!dht.ping("[::1]:6881".parse().unwrap(), now));
    assert!(!dht.ping(([10, 0, 0, 2], 0).into(), now));
    assert!(!dht.add_node(address(3), Some(dht.id()), now));
    assert!(dht.good_nodes(now).is_empty());

    let probe = dht.poll_transmit(now).unwrap();
    assert_eq!(probe.to, addr);
    assert_eq!(decode_query(&probe.bytes), Query::Ping);
    let wrong = reply(&probe.bytes, Response::new(NodeId([3; 20])));
    let matching = reply(&probe.bytes, Response::new(REMOTE_ID));
    dht.handle_incoming(addr, &wrong, now).unwrap();
    dht.handle_incoming(address(3), &matching, now).unwrap();
    assert_eq!(dht.node_counts(now), NodeCounts::default());
    dht.handle_incoming(addr, &matching, now).unwrap();

    let saved = dht.good_nodes(now);
    assert_eq!(saved, [(REMOTE_ID, addr)]);
    assert_eq!(
        dht.node_counts(now),
        NodeCounts {
            good: 1,
            questionable: 0
        }
    );
    let stale = now + STALE_AFTER;
    assert_eq!(
        dht.node_counts(stale),
        NodeCounts {
            good: 0,
            questionable: 1
        }
    );
    assert!(dht.good_nodes(stale).is_empty());

    let mut restarted = DhtDriver::new(node(stale), DriverConfig::default());
    for (id, addr) in saved {
        assert!(restarted.add_node(addr, Some(id), stale));
    }
    assert_eq!(restarted.next_deadline(), Some(stale));
    let out = restarted.poll(stale);
    let (to, bytes) = sends(&out).next().unwrap();
    assert_eq!(decode_query(bytes), Query::Ping);
    restarted
        .handle(&reply(bytes, Response::new(REMOTE_ID)), to, stale)
        .unwrap();
    assert_eq!(restarted.good_nodes(stale), [(REMOTE_ID, addr)]);
    assert_eq!(restarted.node_counts(stale).good, 1);
    assert!(restarted.ping(address(3), stale));
    assert!(!restarted.ping(address(3), stale));
    assert_eq!(sends(&restarted.poll(stale)).next().unwrap().0, address(3));
}

#[test]
fn runtime_probes_bound_admission_rate_and_in_flight_work() {
    let now = Instant::now();
    let mut dht = node(now);
    let endpoints = (1..=270).map(|n| ([10, 2, (n / 256) as u8, n as u8], 6881).into());
    assert_eq!(endpoints.filter(|&addr| dht.ping(addr, now)).count(), 256);
    assert_eq!(node_sends(&mut dht, now).len(), 8);
    assert!(node_sends(&mut dht, now + Duration::from_millis(999)).is_empty());
    assert_eq!(node_sends(&mut dht, now + Duration::from_secs(1)).len(), 8);
    assert!(node_sends(&mut dht, now + Duration::from_secs(2)).is_empty());

    let expired = now + Duration::from_secs(5);
    dht.tick(expired);
    assert_eq!(node_sends(&mut dht, expired).len(), 8);
    assert_eq!(dht.node_counts(expired), NodeCounts::default());
}

#[test]
fn bare_node_starts_lookup_while_a_runtime_probe_is_in_flight() {
    let now = Instant::now();
    let mut dht = node(now);
    assert!(dht.ping(address(2), now));
    dht.start_get_peers(HASH, now).unwrap();
    assert!(dht.poll_event().is_none());
    let ping = dht.poll_transmit(now).unwrap();
    assert_eq!(decode_query(&ping.bytes), Query::Ping);

    let later = now + Duration::from_millis(150);
    dht.handle_incoming(
        ping.to,
        &reply(&ping.bytes, Response::new(REMOTE_ID)),
        later,
    )
    .unwrap();
    let lookup = dht.poll_transmit(later).unwrap();
    assert_eq!(lookup.to, ping.to);
    assert!(
        matches!(decode_query(&lookup.bytes), Query::GetPeers { info_hash, .. } if info_hash == HASH)
    );
}

#[test]
fn resumed_lookup_waits_for_a_second_saved_contact_when_the_first_has_no_peers() {
    let now = Instant::now();
    let saved = [(address(2), REMOTE_ID), (address(3), NodeId([3; 20]))];
    let peer = ([10, 0, 0, 9], 51413).into();

    for second_responds in [true, false] {
        let mut driver = DhtDriver::new(node(now), DriverConfig::default());
        for (addr, id) in saved {
            assert!(driver.add_node(addr, Some(id), now));
        }
        assert!(driver.track(HASH, None, now));
        let probes = driver.poll(now);
        let [(first, first_ping), (second, second_ping)] =
            sends(&probes).collect::<Vec<_>>().try_into().unwrap();
        assert_eq!([first, second], saved.map(|(addr, _)| addr));
        for ping in [first_ping, second_ping] {
            assert_eq!(decode_query(ping), Query::Ping);
        }

        let first_at = now + Duration::from_millis(50);
        driver
            .handle(
                &reply(first_ping, Response::new(saved[0].1)),
                first,
                first_at,
            )
            .unwrap();
        let lookup = driver.poll(first_at);
        let (to, get) = sends(&lookup).next().unwrap();
        assert_eq!(to, first);
        assert!(
            matches!(decode_query(get), Query::GetPeers { info_hash, .. } if info_hash == HASH)
        );
        let mut empty = Response::new(saved[0].1);
        empty.nodes = Some(Vec::new());
        driver.handle(&reply(get, empty), first, first_at).unwrap();
        assert!(driver.poll(first_at).is_empty());

        if second_responds {
            let second_at = now + Duration::from_millis(300);
            driver
                .handle(
                    &reply(second_ping, Response::new(saved[1].1)),
                    second,
                    second_at,
                )
                .unwrap();
            let lookup = driver.poll(second_at);
            let (to, get) = sends(&lookup).next().unwrap();
            assert_eq!(to, second);
            assert!(
                matches!(decode_query(get), Query::GetPeers { info_hash, .. } if info_hash == HASH)
            );
            let mut found = Response::new(saved[1].1);
            found.values = Some(vec![peer]);
            driver
                .handle(&reply(get, found), second, second_at)
                .unwrap();
            assert_eq!(
                driver.poll(second_at),
                [
                    Out::Peers {
                        info_hash: HASH,
                        peers: vec![peer]
                    },
                    Out::LookupDone {
                        info_hash: HASH,
                        peers_found: 1
                    },
                ]
            );
        } else {
            let timeout = now + Config::default().lookup.timeout;
            assert_eq!(
                driver.poll(timeout),
                [Out::LookupDone {
                    info_hash: HASH,
                    peers_found: 0
                }]
            );
        }
    }
}

#[test]
fn bare_node_automatically_retries_and_accepts_new_routers_at_runtime() {
    let now = Instant::now();
    let mut dht = node(now);
    dht.set_bootstrap_nodes([address(2), address(2), "[::1]:6881".parse().unwrap()], now);
    dht.tick(now);
    let startup = node_sends(&mut dht, now);
    assert_eq!(startup.len(), 1);
    assert_eq!(startup[0].to, address(2));

    let timeout = now + Duration::from_secs(2);
    dht.tick(timeout);
    assert!(node_sends(&mut dht, timeout).is_empty());
    let retry = timeout + Duration::from_secs(1);
    dht.tick(retry);
    assert_eq!(dht.poll_transmit(retry).unwrap().to, address(2));

    let timeout = retry + Duration::from_secs(2);
    dht.tick(timeout);
    assert!(node_sends(&mut dht, timeout).is_empty());
    let waiting = timeout + Duration::from_secs(1);
    dht.tick(waiting);
    assert!(node_sends(&mut dht, waiting).is_empty());

    dht.set_bootstrap_nodes([address(3)], waiting);
    dht.tick(waiting);
    let replacement = dht.poll_transmit(waiting).unwrap();
    assert_eq!(replacement.to, address(3));
    dht.set_bootstrap_nodes([], waiting);
    let later = waiting + Duration::from_secs(30);
    dht.tick(later);
    assert!(node_sends(&mut dht, later).is_empty());
}

#[test]
fn repeated_router_changes_leave_capacity_for_tracked_hashes() {
    let now = Instant::now();
    let mut driver = DhtDriver::new(node(now), DriverConfig::default());
    driver.set_bootstrap_nodes([address(2)], now);
    let initial = driver.poll(now);
    let (to, ping) = sends(&initial).next().unwrap();
    assert_eq!(to, address(2));
    assert_eq!(decode_query(ping), Query::Ping);

    let changed = now + Duration::from_millis(100);
    for host in [3, 4].into_iter().cycle().take(40) {
        driver.set_bootstrap_nodes([address(host)], changed);
        driver.poll(changed);
    }
    let latest = address(5);
    driver.set_bootstrap_nodes([latest], changed);
    let during = driver.poll(changed);
    assert!(sends(&during).next().is_none());
    assert!(driver.next_deadline().unwrap() > changed);
    assert!(driver.track(HASH, None, changed));
    let lookup = driver.poll(changed);
    assert!(sends(&lookup).any(|(to, bytes)| {
        to == latest
            && matches!(decode_query(bytes), Query::GetPeers { info_hash, .. } if info_hash == HASH)
    }));

    let timeout = now + Duration::from_secs(2);
    let next = driver.poll(timeout);
    let destinations: Vec<_> = sends(&next)
        .filter_map(|(to, bytes)| (decode_query(bytes) == Query::Ping).then_some(to))
        .collect();
    assert_eq!(destinations, [latest]);
}

#[test]
fn bootstrap_starts_below_the_good_node_threshold() {
    let now = Instant::now();
    let mut dht = node(now);
    assert!(dht.ping(address(2), now));
    let probe = dht.poll_transmit(now).unwrap();
    dht.handle_incoming(
        probe.to,
        &reply(&probe.bytes, Response::new(REMOTE_ID)),
        now,
    )
    .unwrap();

    dht.set_bootstrap_min_nodes(1);
    dht.set_bootstrap_nodes([address(3)], now);
    dht.tick(now);
    assert!(node_sends(&mut dht, now).is_empty());

    dht.set_bootstrap_min_nodes(2);
    dht.tick(now);
    let bootstrap = node_sends(&mut dht, now);
    assert!(bootstrap.iter().any(|out| out.to == address(3)));
    assert_eq!(dht.node_counts(now).good, 1);
}

#[test]
fn default_startup_issues_eight_parallel_peer_queries() {
    let now = Instant::now();
    let mut driver = DhtDriver::new(node(now), DriverConfig::default());
    driver.set_bootstrap_nodes((2..=11).map(address), now);
    assert!(driver.track(HASH, None, now));

    let out = driver.poll(now);
    assert_eq!(
        sends(&out)
            .filter(|(_, bytes)| matches!(decode_query(bytes), Query::GetPeers { .. }))
            .count(),
        8
    );
    assert_eq!(driver.next_deadline(), Some(now + Duration::from_secs(1)));
    assert!(driver.poll(now + Duration::from_secs(1)).is_empty());
    assert!(sends(&driver.poll(now + Duration::from_secs(2))).any(|(to, _)| to == address(11)));
}

#[test]
fn bootstrap_supplies_referrals_to_active_peer_lookups_before_it_finishes() {
    let now = Instant::now();
    let router = address(2);
    let silent_router = address(3);
    let referral = NodeContact {
        id: HASH,
        addr: address(4),
    };
    let mut dht = node(now);
    dht.set_bootstrap_nodes([router, silent_router], now);
    dht.start_get_peers(HASH, now).unwrap();
    dht.tick(now);
    let startup = node_sends(&mut dht, now);
    assert_eq!(startup.len(), 4);
    assert!(
        startup.iter().any(|out| out.to == silent_router
            && matches!(decode_query(&out.bytes), Query::GetPeers { .. }))
    );
    let ping = startup
        .iter()
        .find(|out| out.to == router && decode_query(&out.bytes) == Query::Ping)
        .unwrap();
    let next = now + Duration::from_millis(100);
    dht.handle_incoming(router, &reply(&ping.bytes, Response::new(REMOTE_ID)), next)
        .unwrap();
    let find = dht.poll_transmit(next).unwrap();
    assert_eq!(find.to, router);
    assert!(matches!(decode_query(&find.bytes), Query::FindNode { .. }));

    let mut response = Response::new(REMOTE_ID);
    response.nodes = Some(vec![referral]);
    let next = next + Duration::from_millis(100);
    dht.handle_incoming(router, &reply(&find.bytes, response), next)
        .unwrap();
    assert!(
        node_sends(&mut dht, next)
            .iter()
            .any(|out| out.to == referral.addr
                && matches!(decode_query(&out.bytes), Query::GetPeers { .. }))
    );
    assert!(dht.poll_event().is_none());
}

#[test]
fn startup_fanout_branching_and_timeout_are_configurable() {
    let now = Instant::now();
    let routers = [address(2), address(3), address(4)];
    let mut driver = DhtDriver::new(node(now), DriverConfig::default());
    driver.set_bootstrap_nodes(routers, now);
    assert_eq!(driver.next_deadline(), Some(now));
    let timeout = Duration::from_millis(250);
    driver.set_startup_lookup_config(LookupConfig {
        alpha: 2,
        branching: 1,
        timeout,
    });
    assert!(driver.track(HASH, None, now));

    let out = driver.poll(now);
    assert_eq!(sends(&out).count(), 4);
    assert!(sends(&out).all(|(to, _)| to != routers[2]));
    assert_eq!(driver.next_deadline(), Some(now + timeout));

    let (_, get) = sends(&out)
        .find(|(to, bytes)| {
            *to == routers[0] && matches!(decode_query(bytes), Query::GetPeers { .. })
        })
        .unwrap();
    let referrals = [
        NodeContact {
            id: NodeId([61; 20]),
            addr: address(20),
        },
        NodeContact {
            id: HASH,
            addr: address(21),
        },
    ];
    let mut found = Response::new(REMOTE_ID);
    found.nodes = Some(referrals.to_vec());
    let answered = now + Duration::from_millis(50);
    driver
        .handle(&reply(get, found), routers[0], answered)
        .unwrap();
    let out = driver.poll(answered);
    assert_eq!(
        sends(&out).map(|(to, _)| to).collect::<Vec<_>>(),
        [referrals[1].addr]
    );

    let mut no_more = Response::new(HASH);
    no_more.nodes = Some(Vec::new());
    let answered = now + Duration::from_millis(100);
    let (_, get) = sends(&out).next().unwrap();
    driver
        .handle(&reply(get, no_more), referrals[1].addr, answered)
        .unwrap();
    let out = driver.poll(answered);
    assert_eq!(
        sends(&out).map(|(to, _)| to).collect::<Vec<_>>(),
        [routers[2]]
    );

    let out = driver.poll(now + timeout);
    assert!(sends(&out).any(|(to, _)| to == routers[2]));
    assert!(sends(&out).all(|(to, _)| to != referrals[0].addr));
}

#[test]
fn rekey_keeps_bootstrap_and_tracked_lookup_and_delivers_disjoint_peer_batches() {
    let now = Instant::now();
    let routers = [address(2), address(3)];
    let mut driver = DhtDriver::new(
        node(now),
        DriverConfig {
            bootstrap_nodes: routers.to_vec(),
            bootstrap_min_nodes: 2,
            ..DriverConfig::default()
        },
    );
    let original = driver.id();
    assert!(driver.track(HASH, None, now));
    let first = driver.poll(now);
    let get = |router| {
        sends(&first)
            .find_map(|(to, bytes)| {
                (to == router && matches!(decode_query(bytes), Query::GetPeers { .. }))
                    .then_some(bytes)
            })
            .unwrap()
    };
    let peer_a = ([10, 30, 0, 1], 51413).into();
    let peer_b = ([10, 30, 0, 2], 51413).into();

    let mut found = Response::new(REMOTE_ID);
    found.values = Some(vec![peer_a, peer_a]);
    driver
        .handle(&reply(get(routers[0]), found), routers[0], now)
        .unwrap();
    let saved = driver.good_nodes(now);
    assert_eq!(saved, [(REMOTE_ID, routers[0])]);

    let external = IpAddr::from([84, 124, 73, 14]);
    assert!(!driver.set_external_ip("2001:db8::1".parse().unwrap(), now));
    assert!(driver.set_external_ip(external, now));
    assert_eq!(driver.id(), NodeId::for_ip(external, original.0));
    assert_ne!(driver.id(), original);
    assert_eq!(driver.good_nodes(now), saved);
    assert!(!driver.set_external_ip(external, now));
    let early = driver.poll(now);
    assert_eq!(
        early,
        [Out::Peers {
            info_hash: HASH,
            peers: vec![peer_a]
        }]
    );

    let remote_b = NodeId([3; 20]);
    let mut found = Response::new(remote_b);
    found.values = Some(vec![peer_a, peer_b]);
    driver
        .handle(&reply(get(routers[1]), found), routers[1], now)
        .unwrap();
    let final_batch = driver.poll(now);
    assert_eq!(
        final_batch,
        [
            Out::Peers {
                info_hash: HASH,
                peers: vec![peer_b]
            },
            Out::LookupDone {
                info_hash: HASH,
                peers_found: 2
            },
        ]
    );

    for (to, bytes) in sends(&first).filter(|(_, bytes)| decode_query(bytes) == Query::Ping) {
        let id = if to == routers[0] {
            REMOTE_ID
        } else {
            remote_b
        };
        driver
            .handle(&reply(bytes, Response::new(id)), to, now)
            .unwrap();
    }
    let discovery = driver.poll(now);
    assert_eq!(sends(&discovery).count(), 2);
    for (to, bytes) in sends(&discovery) {
        let Body::Query { id, method } = krpc::decode(bytes).unwrap().body else {
            panic!("expected query");
        };
        assert_eq!(id, driver.id());
        // The existing traversal keeps its original target.
        assert!(matches!(method, Query::FindNode { target, .. } if target == original));
        let mut response = Response::new(if to == routers[0] {
            REMOTE_ID
        } else {
            remote_b
        });
        response.nodes = Some(Vec::new());
        driver.handle(&reply(bytes, response), to, now).unwrap();
    }
    assert!(driver.poll(now + Duration::from_secs(3)).is_empty());
    assert_eq!(driver.node_counts(now).good, 2);
    assert!(driver.untrack(HASH));
}

#[test]
fn explicit_bootstrap_seeds_a_parallel_bare_lookup() {
    let now = Instant::now();
    let router = address(2);
    let mut dht = node(now);
    dht.bootstrap([router], now).unwrap();
    dht.start_get_peers(HASH, now).unwrap();
    let out = node_sends(&mut dht, now);
    let get = out
        .iter()
        .find(|out| matches!(decode_query(&out.bytes), Query::GetPeers { .. }))
        .unwrap();
    let peer = ([10, 1, 0, 7], 51413).into();
    let mut response = Response::new(REMOTE_ID);
    response.values = Some(vec![peer]);
    dht.handle_incoming(router, &reply(&get.bytes, response), now)
        .unwrap();
    assert_eq!(
        dht.poll_event(),
        Some(Event::PeersFound {
            info_hash: HASH,
            peers: vec![peer]
        })
    );
    assert!(matches!(
        dht.poll_event(),
        Some(Event::LookupDone {
            target: HASH,
            kind: LookupKind::GetPeers,
            ..
        })
    ));
}
