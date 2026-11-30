#[path = "dual_stack/merged.rs"]
mod merged;
#[path = "dual_stack/mutable.rs"]
mod mutable;
#[path = "dual_stack/scrape.rs"]
mod scrape;

use std::{
    net::{Ipv6Addr, SocketAddr},
    time::{Duration, Instant},
};

use nt_dht::{
    Config, Dht, DhtLimits, NodeId, QueryRates,
    driver::{AddressFamily, DhtDriver, DriverConfig, DualStackDhtDriver, DualStackOut, Out},
    krpc::{self, Body, ErrorResponse, Message, NodeContact, Query, Response, Want},
};

const HASH: NodeId = NodeId([99; 20]);
const BOTH: Want = Want {
    ipv4: true,
    ipv6: true,
};
const V4: AddressFamily = AddressFamily::V4;
const V6: AddressFamily = AddressFamily::V6;

fn endpoints(host: u8) -> [SocketAddr; 2] {
    [
        ([10, 0, 0, host], 6881).into(),
        (
            Ipv6Addr::new(0xfd00, 0, 0, u16::from(host), 0, 0, 0, 1),
            6881,
        )
            .into(),
    ]
}

fn driver(host: u8, now: Instant) -> DualStackDhtDriver {
    configured_driver(host, [now; 2], [8_000; 2], [QueryRates::default(); 2])
}

fn configured_driver(
    host: u8,
    [start_v4, start_v6]: [Instant; 2],
    [upload_v4, upload_v6]: [usize; 2],
    [rates_v4, rates_v6]: [QueryRates; 2],
) -> DualStackDhtDriver {
    let [ipv4, ipv6] = endpoints(host);
    let make = |addr: SocketAddr, seed, now, upload_bytes_per_second, query_rates| {
        DhtDriver::new(
            Dht::new_with_limits(
                addr.ip(),
                [seed; 32],
                now,
                Config::default(),
                DhtLimits {
                    query_rates,
                    ..DhtLimits::default()
                },
            ),
            DriverConfig {
                bootstrap_min_nodes: 1,
                upload_bytes_per_second,
                ..DriverConfig::default()
            },
        )
    };
    DualStackDhtDriver::new(
        make(ipv4, host, start_v4, upload_v4, rates_v4),
        make(ipv6, host + 128, start_v6, upload_v6, rates_v6),
    )
    .expect("correct families")
}

fn query(id: NodeId, method: Query<'_>) -> Vec<u8> {
    krpc::encode(&Message::new(b"query", Body::Query { id, method }))
}

fn ask(
    driver: &mut DualStackDhtDriver,
    source: SocketAddr,
    method: Query<'_>,
    now: Instant,
) -> Vec<u8> {
    let id = NodeId::for_ip(source.ip(), [40; 20]);
    driver
        .handle(&query(id, method), source, now)
        .expect("query");
    driver
        .poll(now)
        .into_iter()
        .find_map(|out| match out {
            DualStackOut::Family(family, Out::Send { to, bytes }) if to == source => {
                assert_eq!(family, source.ip().into());
                Some(bytes)
            }
            _ => None,
        })
        .expect("reply to requester")
}

fn response(bytes: &[u8]) -> Response<'_> {
    let Body::Response(reply) = krpc::decode(bytes).expect("valid reply").body else {
        panic!("expected response");
    };
    reply
}

#[test]
fn replies_use_requested_tables_and_keep_announces_bound_to_the_source_ip() {
    let now = Instant::now();
    let mut hub = driver(1, now);
    let contacts = endpoints(2).map(|addr| NodeContact {
        id: NodeId::for_ip(addr.ip(), [2; 20]),
        addr,
    });
    for contact in contacts {
        assert!(hub.add_node(contact.addr, Some(contact.id), now));
    }
    for out in hub.poll(now) {
        let DualStackOut::Family(_, Out::Send { to, bytes }) = out else {
            continue;
        };
        let request = krpc::decode(&bytes).expect("probe");
        let contact = contacts
            .iter()
            .find(|contact| contact.addr == to)
            .expect("known target");
        let reply = Message::new(
            request.transaction,
            Body::Response(Response::new(contact.id)),
        );
        hub.handle(&krpc::encode(&reply), to, now)
            .expect("probe reply");
    }

    let [ipv4, ipv6] = endpoints(3);
    let get = |want| Query::GetPeers {
        info_hash: HASH,
        want,
    };
    let announce = |token| Query::AnnouncePeer {
        info_hash: HASH,
        port: Some(6882),
        implied_port: None,
        token,
    };
    let reply = ask(&mut hub, ipv4, get(None), now);
    let token = response(&reply).token.expect("IPv4 token");
    let wrong_family = ask(&mut hub, ipv6, announce(token), now);
    assert!(matches!(
        krpc::decode(&wrong_family).expect("error").body,
        Body::Error(ErrorResponse { code: 203, .. })
    ));
    response(&ask(&mut hub, ipv4, announce(token), now));

    let reply = ask(&mut hub, ipv6, get(None), now);
    let token = response(&reply).token.expect("IPv6 token");
    let wrong_ip = ask(&mut hub, endpoints(4)[1], announce(token), now);
    assert!(matches!(
        krpc::decode(&wrong_ip).expect("error").body,
        Body::Error(ErrorResponse { code: 203, .. })
    ));
    response(&ask(
        &mut hub,
        SocketAddr::new(ipv6.ip(), 7000),
        announce(token),
        now,
    ));

    let later = now + Duration::from_secs(1);
    for source in [ipv4, ipv6] {
        for want in [
            None,
            Some(Want {
                ipv4: true,
                ipv6: false,
            }),
            Some(Want {
                ipv4: false,
                ipv6: true,
            }),
            Some(BOTH),
        ] {
            for method in [get(want), Query::FindNode { target: HASH, want }] {
                let get_peers = matches!(method, Query::GetPeers { .. });
                let bytes = ask(&mut hub, source, method, later);
                let reply = response(&bytes);
                assert_eq!(
                    reply.nodes.as_deref(),
                    want.map_or(source.is_ipv4(), |w| w.ipv4)
                        .then_some(&contacts[..1])
                );
                assert_eq!(
                    reply.nodes6.as_deref(),
                    want.map_or(source.is_ipv6(), |w| w.ipv6)
                        .then_some(&contacts[1..])
                );
                let expected: Vec<_> = [source, if source.is_ipv4() { ipv6 } else { ipv4 }]
                    .into_iter()
                    .take(if want == Some(BOTH) { 2 } else { 1 })
                    .map(|addr| SocketAddr::new(addr.ip(), 6882))
                    .collect();
                assert_eq!(
                    reply.values.as_deref(),
                    get_peers.then_some(expected.as_slice())
                );
            }
        }
    }

    let sample = ask(&mut hub, ipv4, get(Some(BOTH)), later);
    // Replace the five-byte transaction and its one-digit length with a
    // three-digit length that puts the untrimmed reply one byte over budget.
    let tx = vec![0xab; 1024 - sample.len() + 5 - 2 + 1];
    let id = NodeId::for_ip(ipv4.ip(), [40; 20]);
    let query = Message::new(
        &tx,
        Body::Query {
            id,
            method: get(Some(BOTH)),
        },
    );
    hub.handle(&krpc::encode(&query), ipv4, later)
        .expect("long transaction");
    let bytes = hub
        .poll(later)
        .into_iter()
        .find_map(|out| match out {
            DualStackOut::Family(_, Out::Send { to, bytes }) if to == ipv4 => Some(bytes),
            _ => None,
        })
        .expect("bounded peer reply");
    assert!(bytes.len() <= 1024);
    assert_eq!(krpc::decode(&bytes).expect("reply").transaction, tx);
    let reply = response(&bytes);
    assert!(reply.token.is_some());
    assert_eq!(reply.contacts().collect::<Vec<_>>(), contacts);
    assert_eq!(
        reply.values.as_deref(),
        Some([SocketAddr::new(ipv4.ip(), 6882)].as_slice())
    );
}

#[test]
fn ipv6_only_lookup_bootstraps_via_ipv4_referrals_in_a_simulated_network() {
    let now = Instant::now();
    let mut nodes = [driver(1, now), driver(2, now), driver(3, now)];
    let [hub, seed, seeker] = [endpoints(1), endpoints(2), endpoints(3)];
    let endpoints = [hub, seed, seeker];
    let mut announced = [false; 2];
    let mut lookup_started = false;
    let mut discovered = false;
    let mut requested_both = false;
    let mut done = false;
    for (index, family) in [V4, V6].into_iter().enumerate() {
        let seed_id = nodes[1].driver(family).id();
        assert!(nodes[0].add_node(seed[index], Some(seed_id), now));
        nodes[1].set_bootstrap_nodes(family, [hub[index]], now);
        assert!(nodes[1].track(family, HASH, Some(6882), now));
    }
    for tick in 0..200 {
        let time = now + Duration::from_millis(tick * 25);
        if !lookup_started && announced == [true; 2] {
            nodes[2].set_bootstrap_nodes(V4, [hub[0]], time);
            assert!(nodes[2].track(V6, HASH, None, time));
            lookup_started = true;
        }
        let events = step_network(&mut nodes, &endpoints, time, |index, family, bytes| {
            if index == 2 {
                match krpc::decode(bytes).expect("datagram").body {
                    Body::Query {
                        method: Query::FindNode { want, .. },
                        ..
                    } if family == V4 => requested_both |= want == Some(BOTH),
                    Body::Query {
                        method: Query::GetPeers { want, .. },
                        ..
                    } => assert_eq!((family, want), (V6, None)),
                    _ => {}
                }
            }
            true
        });
        for (index, event) in events {
            let DualStackOut::Family(family, out) = event else {
                continue;
            };
            match out {
                Out::LookupDone {
                    info_hash: HASH, ..
                } if index == 1 => {
                    announced[usize::from(family == V6)] = true;
                }
                Out::Peers {
                    info_hash: HASH,
                    peers,
                } if index == 2 => {
                    assert_eq!(family, V6);
                    assert_eq!(peers, [SocketAddr::new(seed[1].ip(), 6882)]);
                    discovered = true;
                }
                Out::LookupDone {
                    info_hash: HASH,
                    peers_found,
                } if index == 2 => {
                    assert_eq!((family, peers_found), (V6, 1));
                    done = true;
                }
                _ => {}
            }
        }
        if done {
            break;
        }
    }
    assert!(requested_both && discovered && done);
    for family in [V4, V6] {
        assert!(
            !nodes[2]
                .driver(family)
                .good_nodes(now + Duration::from_secs(5))
                .is_empty()
        );
        for node in &nodes {
            assert!(
                node.driver(family)
                    .routing()
                    .buckets()
                    .flatten()
                    .all(|entry| AddressFamily::from(entry.contact().addr.ip()) == family)
            );
        }
    }
}

fn step_network(
    nodes: &mut [DualStackDhtDriver],
    addresses: &[[SocketAddr; 2]],
    now: Instant,
    mut deliver: impl FnMut(usize, AddressFamily, &[u8]) -> bool,
) -> Vec<(usize, DualStackOut)> {
    let mut events = Vec::new();
    for sender in 0..nodes.len() {
        for event in nodes[sender].poll(now) {
            if let DualStackOut::Family(family, Out::Send { to, bytes }) = event {
                let slot = usize::from(family == V6);
                assert_eq!(family, to.ip().into());
                if !deliver(sender, family, &bytes) {
                    continue;
                }
                let receiver = addresses
                    .iter()
                    .position(|addrs| addrs[slot] == to)
                    .expect("simulated destination");
                nodes[receiver]
                    .handle(&bytes, addresses[sender][slot], now)
                    .expect("simulated delivery");
            } else {
                events.push((sender, event));
            }
        }
    }
    events
}
