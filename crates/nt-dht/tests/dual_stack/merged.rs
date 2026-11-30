use super::*;
use nt_dht::{
    IncomingError, StartError,
    token::{ROTATION_INTERVAL, TokenManager},
};

#[test]
fn merged_announce_stores_in_both_families_and_lookup_deduplicates_replicas() {
    let now = Instant::now();
    let mut nodes = [
        driver(1, now),
        driver(2, now),
        driver(3, now),
        driver(4, now),
    ];
    let addresses = [endpoints(1), endpoints(2), endpoints(3), endpoints(4)];

    for (slot, family) in [V4, V6].into_iter().enumerate() {
        for hub in 0..2 {
            let id = nodes[hub].driver(family).id();
            for node in &mut nodes[2..] {
                assert!(node.add_node(addresses[hub][slot], Some(id), now));
            }
        }
    }
    for _ in 0..3 {
        step_network(&mut nodes, &addresses, now, |_, _, _| true);
    }
    for node in &nodes[2..] {
        for family in [V4, V6] {
            assert_eq!(node.driver(family).good_nodes(now).len(), 2);
        }
    }

    let mut completions = Vec::new();
    nodes[2]
        .start_announce(HASH, 6882, now)
        .expect("merged announce");
    for step in 0..12 {
        completions.extend(
            step_network(
                &mut nodes,
                &addresses,
                now + Duration::from_millis(step * 10),
                |_, _, _| true,
            )
            .into_iter()
            .filter(|(_, event)| matches!(event, DualStackOut::LookupDone { .. })),
        );
    }
    assert_eq!(
        completions,
        [(
            2,
            DualStackOut::LookupDone {
                info_hash: HASH,
                peers_found: 0
            }
        )],
    );

    let later = now + Duration::from_secs(1);
    let expected = addresses[2].map(|addr| SocketAddr::new(addr.ip(), 6882));
    for hub in &mut nodes[..2] {
        for (slot, source) in addresses[3].into_iter().enumerate() {
            let reply = ask(
                hub,
                source,
                Query::GetPeers {
                    info_hash: HASH,
                    want: None,
                },
                later,
            );
            assert_eq!(
                response(&reply).values.as_deref(),
                Some(&expected[slot..=slot])
            );
        }
    }

    nodes[3]
        .start_get_peers(HASH, later)
        .expect("merged lookup");
    assert_eq!(nodes[3].start_get_peers(HASH, later), Err(StartError::Busy));
    let mut peers = [Vec::new(), Vec::new()];
    let mut completions = Vec::new();
    let mut delayed: Vec<(SocketAddr, Vec<u8>)> = Vec::new();
    for step in 0..12 {
        let at = later + Duration::from_millis(step * 10);
        if step == 4 {
            assert_eq!(peers, [vec![expected[0]], Vec::new()]);
            assert!(completions.is_empty());
            assert_eq!(delayed.len(), 2);
            for (source, bytes) in delayed.drain(..) {
                let mut reply = krpc::decode(&bytes).expect("IPv6 reply");
                if let Body::Response(response) = &mut reply.body
                    && let SocketAddr::V4(peer) = expected[0]
                {
                    // A mixed reply can repeat the IPv4 peer in mapped form.
                    response
                        .values
                        .as_mut()
                        .expect("announced IPv6 peer")
                        .push((peer.ip().to_ipv6_mapped(), peer.port()).into());
                }
                nodes[3]
                    .handle(&krpc::encode(&reply), source, at)
                    .expect("delayed IPv6 reply");
            }
        }
        for (sender, event) in step_network(&mut nodes, &addresses, at, |sender, family, bytes| {
            if step < 4 && sender < 2 && family == V6 {
                delayed.push((addresses[sender][1], bytes.to_vec()));
                return false;
            }
            true
        }) {
            match event {
                DualStackOut::Peers {
                    family,
                    info_hash: HASH,
                    peers: found,
                } if sender == 3 => {
                    assert!(completions.is_empty());
                    peers[usize::from(family == V6)].extend(found);
                }
                DualStackOut::LookupDone {
                    info_hash: HASH,
                    peers_found,
                } if sender == 3 => {
                    completions.push(peers_found);
                }
                DualStackOut::Family(
                    _,
                    Out::LookupDone {
                        info_hash: HASH, ..
                    },
                ) => {
                    panic!("merged lookup leaked a family completion");
                }
                _ => {}
            }
        }
    }
    assert_eq!(peers, expected.map(|peer| vec![peer]));
    assert_eq!(completions, [2]);
}

#[test]
fn merged_lookup_finishes_without_waiting_for_an_unusable_family() {
    let now = Instant::now();
    let addresses = [endpoints(1), endpoints(2)];
    let mut nodes = [driver(1, now), driver(2, now)];
    nodes[0].start_get_peers(HASH, now).expect("empty lookup");
    assert_eq!(nodes[0].next_deadline(), Some(now));
    assert_eq!(
        nodes[0].poll(now),
        [DualStackOut::LookupDone {
            info_hash: HASH,
            peers_found: 0
        }],
    );
    assert!(nodes[0].poll(now).is_empty());

    let id = nodes[1].driver(V4).id();
    assert!(nodes[0].add_node(addresses[1][0], Some(id), now));
    for _ in 0..3 {
        step_network(&mut nodes, &addresses, now, |_, family, _| family == V4);
    }
    nodes[0].set_bootstrap_nodes(V6, [addresses[1][1]], now);
    nodes[0].start_get_peers(HASH, now).expect("IPv4 lookup");
    let events: Vec<_> = (0..6)
        .flat_map(|step| {
            step_network(
                &mut nodes,
                &addresses,
                now + Duration::from_millis(step),
                |_, family, _| family == V4,
            )
        })
        .filter(|(_, event)| matches!(event, DualStackOut::LookupDone { .. }))
        .collect();
    assert_eq!(
        events,
        [(
            0,
            DualStackOut::LookupDone {
                info_hash: HASH,
                peers_found: 0
            }
        )]
    );
}

#[test]
fn a_busy_family_leaves_the_other_lookup_unstarted() {
    let now = Instant::now();
    let addresses = [endpoints(1), endpoints(2)];
    let mut nodes = [driver(1, now), driver(2, now)];
    for (slot, family) in [V4, V6].into_iter().enumerate() {
        let id = nodes[1].driver(family).id();
        assert!(nodes[0].add_node(addresses[1][slot], Some(id), now));
    }
    for _ in 0..3 {
        step_network(&mut nodes, &addresses, now, |_, _, _| true);
    }
    for family in [V4, V6] {
        assert_eq!(nodes[0].driver(family).good_nodes(now).len(), 1);
    }

    assert!(nodes[0].track(V6, HASH, None, now));
    assert!(matches!(
        nodes[0].poll(now).as_slice(),
        [DualStackOut::Family(V6, Out::Send { .. })]
    ));
    assert_eq!(nodes[0].start_get_peers(HASH, now), Err(StartError::Busy));
    assert_eq!(nodes[0].start_scrape(HASH, now), Err(StartError::Busy));
    assert!(nodes[0].poll(now).is_empty());
}

#[test]
fn shared_write_tokens_rotate_before_replies_on_the_ipv4_schedule() {
    let now = Instant::now();
    let start_v6 = now + Duration::from_secs(60);
    let mut hub = configured_driver(1, [now, start_v6], [8_000; 2], [QueryRates::default(); 2]);
    let mut expected = TokenManager::new([1; 32], now);
    let mut original = Vec::new();
    let get = Query::GetPeers {
        info_hash: HASH,
        want: None,
    };
    for source in endpoints(2) {
        let bytes = ask(&mut hub, source, get.clone(), start_v6);
        let token = response(&bytes).token.expect("initial token");
        assert_eq!(token, expected.issue(source.ip()));
        original.push(token.to_vec());
    }

    for generation in 1..=2 {
        let at = now + ROTATION_INTERVAL * generation;
        expected.rotate(at);
        // IPv6 is the first query immediately after each rotation boundary.
        for (slot, source) in endpoints(2).into_iter().enumerate().rev() {
            let bytes = ask(&mut hub, source, get.clone(), at);
            let token = response(&bytes).token.expect("rotated token");
            assert_eq!(token, expected.issue(source.ip()));
            assert_ne!(token, original[slot]);

            let announce = Query::AnnouncePeer {
                info_hash: HASH,
                port: Some(6882),
                implied_port: None,
                token: &original[slot],
            };
            let bytes = ask(&mut hub, source, announce, at);
            let packet = krpc::decode(&bytes).expect("announce reply");
            if generation == 1 {
                assert!(matches!(packet.body, Body::Response(_)));
            } else {
                assert!(matches!(
                    packet.body,
                    Body::Error(ErrorResponse { code: 203, .. })
                ));
            }
        }
    }
}

#[test]
fn upload_credit_is_shared_by_probes_and_replies_across_families() {
    let now = Instant::now();
    let mut hub = configured_driver(1, [now; 2], [100, 200], [QueryRates::default(); 2]);
    let [v4, v6] = endpoints(2);
    assert!(hub.add_node(v4, None, now));
    let packet = query(NodeId::for_ip(v6.ip(), [2; 20]), Query::Ping);
    hub.handle(&packet, v6, now).expect("IPv6 ping");

    let only_send = |out: Vec<DualStackOut>, family, dest| {
        let sends: Vec<_> = out
            .into_iter()
            .filter_map(|event| match event {
                DualStackOut::Family(family, Out::Send { to, bytes }) => {
                    Some((family, to, bytes.len()))
                }
                _ => None,
            })
            .collect();
        assert_eq!(sends.len(), 1);
        assert_eq!((sends[0].0, sends[0].1), (family, dest));
        assert!(sends[0].2 <= 100);
    };
    only_send(hub.poll(now), V4, v4);
    assert_eq!(hub.next_deadline(), Some(now + Duration::from_secs(1)));
    assert!(hub.poll(now + Duration::from_millis(999)).is_empty());

    let next = now + Duration::from_secs(1);
    hub.handle(&packet, v6, next).expect("second IPv6 ping");
    assert!(hub.add_node(endpoints(3)[0], None, next));
    only_send(hub.poll(next), V6, v6);
    only_send(hub.poll(next + Duration::from_secs(1)), V4, endpoints(3)[0]);
}

#[test]
fn global_query_admission_uses_one_burst_across_families() {
    let now = Instant::now();
    let rates = QueryRates {
        total_per_second: 2,
        total_burst: 2,
        ..QueryRates::default()
    };
    let mut hub = configured_driver(1, [now; 2], [8_000; 2], [QueryRates::default(), rates]);
    let [v4, v6] = endpoints(2);
    for source in [v4, v6] {
        response(&ask(&mut hub, source, Query::Ping, now));
    }
    for source in [v4, v6] {
        let id = NodeId::for_ip(source.ip(), [2; 20]);
        hub.handle(&query(id, Query::Ping), source, now)
            .expect("over-limit query");
    }
    assert!(hub.poll(now).is_empty());
    response(&ask(
        &mut hub,
        v4,
        Query::Ping,
        now + Duration::from_millis(500),
    ));
}

#[test]
fn reply_backpressure_counts_bytes_queued_by_both_families() {
    let now = Instant::now();
    let rates = QueryRates {
        per_source_burst: 100,
        total_burst: 100,
        ..QueryRates::default()
    };
    let mut hub = configured_driver(1, [now; 2], [200_000; 2], [rates; 2]);
    let [v4, v6] = endpoints(2);
    let ping = |source: SocketAddr| {
        krpc::encode(&Message::new(
            &[b'x'; 850],
            Body::Query {
                id: NodeId::for_ip(source.ip(), [2; 20]),
                method: Query::Ping,
            },
        ))
    };
    let requests = [ping(v4), ping(v6)];
    let accepted = (0..80)
        .find(|index| {
            let slot = index % 2;
            match hub.handle(&requests[slot], [v4, v6][slot], now) {
                Ok(()) => false,
                Err(IncomingError::Backpressure) => true,
                Err(error) => panic!("unexpected query error: {error}"),
            }
        })
        .expect("both families fill the shared queue");
    assert!(accepted >= 64);
    assert_eq!(hub.poll(now).len(), accepted);
    let slot = accepted % 2;
    hub.handle(&requests[slot], [v4, v6][slot], now)
        .expect("room after draining");
    assert_eq!(hub.poll(now).len(), 1);
}
