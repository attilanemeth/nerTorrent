use super::*;
use crate::routing::NodeState;

#[test]
fn rekey_updates_a_lookup_already_queued_for_send_budget() {
    let now = Instant::now();
    let key = hash(1);
    let mut driver = with_route(
        now,
        DriverConfig {
            upload_bytes_per_second: 140,
            ..DriverConfig::default()
        },
    );
    driver.handle(&ping(b"fill"), REMOTE, now).unwrap();
    assert_eq!(sends(&driver.poll(now)).count(), 1);
    assert!(driver.track(key, None, now));
    assert!(driver.poll(now).is_empty());
    assert_eq!(
        driver.dht.request_deadline(),
        Some(now + Config::default().lookup.timeout)
    );

    let old_id = driver.id();
    let ip = [198, 51, 100, 7].into();
    assert!(driver.set_external_ip(ip, now + Duration::from_millis(50)));
    let new_id = driver.id();
    assert_ne!(new_id, old_id);
    assert!(new_id.is_valid_for_ip(ip));

    let refill = now + Duration::from_secs(1);
    let out = driver.poll(refill);
    let (to, bytes) = sends(&out).next().unwrap();
    assert_eq!(to, REMOTE);
    assert!(matches!(
        krpc::decode(bytes).unwrap().body,
        Body::Query { id, method: Query::GetPeers { info_hash, .. } }
            if id == new_id && info_hash == key
    ));
    response(&mut driver, refill, bytes, None);
    assert_eq!(done(&driver.poll(refill)), [(key, 0)]);
}

#[test]
fn rekey_updates_replies_waiting_in_both_send_queues() {
    let now = Instant::now();
    let mut driver = driver(
        now,
        DriverConfig {
            upload_bytes_per_second: 140,
            ..DriverConfig::default()
        },
    );
    driver.handle(&ping(b"fill"), REMOTE, now).unwrap();
    assert_eq!(sends(&driver.poll(now)).count(), 1);

    let blocked = b"waiting for the upload budget".as_slice();
    let queued = b"queued".as_slice();
    for tx in [blocked, queued] {
        driver.handle(&ping(tx), REMOTE, now).unwrap();
    }
    assert!(driver.poll(now).is_empty());
    assert!(driver.set_external_ip([198, 51, 100, 7].into(), now));

    for (seconds, tx) in [(1, blocked), (2, queued)] {
        let out = driver.poll(now + Duration::from_secs(seconds));
        let [(to, bytes)] = sends(&out).collect::<Vec<_>>().try_into().unwrap();
        let reply = krpc::decode(bytes).unwrap();
        assert_eq!(to, REMOTE);
        assert_eq!(reply.transaction, tx);
        assert_eq!(reply.observed_addr, Some(REMOTE));
        assert!(matches!(reply.body, Body::Response(response) if response.id == driver.id()));
    }
}

#[test]
fn staggered_request_timeouts_do_not_sweep_the_peer_store() {
    let now = Instant::now();
    let config = Config {
        peers_total: 1,
        peer_ttl: Duration::from_millis(250),
        lookup: LookupConfig {
            timeout: Duration::from_millis(300),
            ..LookupConfig::default()
        },
        ..Config::default()
    };
    let mut driver = DhtDriver::new(
        Dht::new(LOCAL.ip(), [8; 32], now, config),
        DriverConfig::default(),
    );
    let query = |tx, method| {
        krpc::encode(&Message::new(
            tx,
            Body::Query {
                id: REMOTE_ID,
                method,
            },
        ))
    };
    let get = query(
        b"get",
        Query::GetPeers {
            info_hash: hash(1),
            want: None,
        },
    );
    driver.handle(&get, REMOTE, now).unwrap();
    let initial = driver.poll(now);
    let packet = krpc::decode(sends(&initial).next().unwrap().1).unwrap();
    let Body::Response(reply) = packet.body else {
        panic!("expected get_peers response");
    };
    let token = reply.token;
    let announce = |info_hash| {
        query(
            b"ann",
            Query::AnnouncePeer {
                info_hash,
                port: Some(51413),
                implied_port: None,
                token: token.unwrap(),
            },
        )
    };
    driver.handle(&announce(hash(1)), REMOTE, now).unwrap();
    let stored = driver.poll(now);
    assert!(matches!(
        krpc::decode(sends(&stored).next().unwrap().1).unwrap().body,
        Body::Response(_)
    ));

    let first = hash(2);
    let second = hash(3);
    assert!(driver.track(first, None, now));
    assert_eq!(sends(&driver.poll(now)).count(), 1);
    let later = now + Duration::from_millis(100);
    assert!(driver.track(second, None, later));
    assert_eq!(sends(&driver.poll(later)).count(), 1);
    let maintenance = now + MAINTENANCE_INTERVAL;
    for (started, key) in [(now, first), (later, second)] {
        let timeout = started + config.lookup.timeout;
        assert_eq!(driver.next_deadline(), Some(timeout));
        assert_eq!(done(&driver.poll(timeout)), [(key, 0)]);
        driver.handle(&announce(hash(4)), REMOTE, timeout).unwrap();
        let out = driver.poll(timeout);
        assert!(matches!(
            krpc::decode(sends(&out).next().unwrap().1).unwrap().body,
            Body::Error(error) if error.code == 202
        ));
        assert_eq!(driver.maintenance_at, Some(maintenance));
    }

    assert_eq!(driver.next_deadline(), Some(maintenance));
    driver.poll(maintenance);
    driver
        .handle(&announce(hash(4)), REMOTE, maintenance)
        .unwrap();
    let out = driver.poll(maintenance);
    assert!(matches!(
        krpc::decode(sends(&out).next().unwrap().1).unwrap().body,
        Body::Response(_)
    ));
}

#[test]
fn a_successful_bootstrap_retry_releases_the_original_lookup() {
    let now = Instant::now();
    let mut driver = driver(
        now,
        DriverConfig {
            bootstrap_nodes: vec![REMOTE],
            bootstrap_min_nodes: 1,
            ..DriverConfig::default()
        },
    );
    let key = hash(7);
    assert!(driver.track(key, None, now));
    assert_eq!(sends(&driver.poll(now)).count(), 2);

    let failed_at = now + Duration::from_secs(2);
    let failed = driver.poll(failed_at);
    assert!(done(&failed).is_empty());
    assert_eq!(driver.torrents[&key].periodic, Some(failed_at));

    let retry_at = failed_at + Duration::from_secs(1);
    let retry = driver.poll(retry_at);
    assert!(sends(&retry).any(|(_, bytes)| matches!(
        krpc::decode(bytes).unwrap().body,
        Body::Query {
            method: Query::GetPeers { info_hash, .. },
            ..
        } if info_hash == key
    )));
    for (_, bytes) in sends(&retry) {
        response(&mut driver, retry_at, bytes, None);
    }
    let ready = driver.poll(retry_at);
    for (_, bytes) in sends(&ready) {
        response(&mut driver, retry_at, bytes, None);
    }
    assert_eq!(done(&driver.poll(retry_at)), [(key, 0)]);
}

#[test]
fn a_refresh_waiting_past_the_periodic_deadline_delivers_peers_before_announcing() {
    let now = Instant::now();
    let key = hash(0);
    let blocker = hash(1);
    let mut driver = with_route(
        now,
        DriverConfig {
            max_concurrent_lookups: 1,
            ..DriverConfig::default()
        },
    );
    assert!(driver.track(key, Some(51413), now));
    let initial = driver.poll(now);
    response(&mut driver, now, sends(&initial).next().unwrap().1, None);
    assert_eq!(done(&driver.poll(now)), [(key, 0)]);

    let periodic = driver.torrents[&key].periodic.unwrap();
    let before = periodic - Duration::from_secs(1);
    assert!(driver.track(blocker, None, before));
    let blocking = driver.poll(before);
    assert!(driver.refresh(key, before));
    assert!(done(&driver.poll(periodic)).is_empty());
    for (_, bytes) in sends(&blocking) {
        response(&mut driver, periodic, bytes, None);
    }

    let peer = ([10, 0, 0, 77], 51413).into();
    let give_peers = |driver: &mut DhtDriver, out: &[Out]| {
        let message = sends(out)
            .map(|(_, bytes)| krpc::decode(bytes).unwrap())
            .find(|message| {
                matches!(
                    message.body,
                    Body::Query {
                        method: Query::GetPeers { info_hash, .. },
                        ..
                    } if info_hash == key
                )
            })
            .unwrap();
        let mut reply = Response::new(REMOTE_ID);
        reply.token = Some(b"token");
        reply.values = Some(vec![peer]);
        let reply = krpc::encode(&Message::new(message.transaction, Body::Response(reply)));
        driver.handle(&reply, REMOTE, periodic).unwrap();
    };

    let refresh = driver.poll(periodic);
    assert_eq!(done(&refresh), [(blocker, 0)]);
    give_peers(&mut driver, &refresh);

    let announce_lookup = driver.poll(periodic);
    assert_eq!(
        announce_lookup
            .iter()
            .find(|event| matches!(event, Out::Peers { .. })),
        Some(&Out::Peers {
            info_hash: key,
            peers: vec![peer],
        })
    );
    assert!(done(&announce_lookup).is_empty());
    give_peers(&mut driver, &announce_lookup);

    let announce = driver.poll(periodic);
    let (_, bytes) = sends(&announce).next().unwrap();
    assert!(matches!(
        krpc::decode(bytes).unwrap().body,
        Body::Query {
            method: Query::AnnouncePeer {
                info_hash,
                port: Some(51413),
                ..
            },
            ..
        } if info_hash == key
    ));
    response(&mut driver, periodic, bytes, None);
    assert_eq!(done(&driver.poll(periodic)), [(key, 1)]);
}

#[test]
fn routing_probe_survives_send_pressure_with_a_replacement_waiting() {
    let now = Instant::now();
    let mut node = Dht::with_id(
        NodeId::default(),
        LOCAL.ip(),
        [8; 32],
        now,
        Config::default(),
    );
    let seeds = (128..=136).map(|host| ([10, 0, 0, host], 6881).into());
    node.bootstrap(seeds, now).unwrap();
    let probed: SocketAddr = ([10, 0, 0, 128], 6881).into();
    let mut at = now;
    while let Some(outgoing) = node.poll_transmit(at) {
        let message = krpc::decode(&outgoing.bytes).unwrap();
        let host = match outgoing.to.ip() {
            std::net::IpAddr::V4(ip) => ip.octets()[3],
            std::net::IpAddr::V6(_) => unreachable!(),
        };
        let mut reply = Response::new(NodeId([host; 20]));
        reply.nodes = Some(Vec::new());
        let bytes = krpc::encode(&Message::new(message.transaction, Body::Response(reply)));
        node.handle_incoming(outgoing.to, &bytes, at).unwrap();
        if outgoing.to == probed
            && matches!(
                message.body,
                Body::Query {
                    method: Query::FindNode { .. },
                    ..
                }
            )
        {
            at = now + Duration::from_secs(4);
        }
    }
    while node.poll_event().is_some() {}

    let stale = now + crate::routing::STALE_AFTER;
    assert_eq!(
        node.routing().probe_candidates(stale).next().unwrap().addr,
        probed
    );
    let mut driver = DhtDriver::new(
        node,
        DriverConfig {
            upload_bytes_per_second: 100,
            max_queued_bytes: 0,
            ..DriverConfig::default()
        },
    );
    let before = stale - Duration::from_millis(100);
    driver.handle(&ping(b"fill"), REMOTE, before).unwrap();
    assert_eq!(sends(&driver.poll(before)).count(), 1);
    assert!(driver.poll(stale).is_empty());
    assert!(driver.poll(stale + Duration::from_millis(1)).is_empty());

    let refill = before + Duration::from_secs(1);
    let out = driver.poll(refill);
    let (to, bytes) = sends(&out).next().unwrap();
    assert_eq!(to, probed);
    let probe = krpc::decode(bytes).unwrap();
    assert!(matches!(
        probe.body,
        Body::Query {
            method: Query::Ping,
            ..
        }
    ));
    let pong = krpc::encode(&Message::new(
        probe.transaction,
        Body::Response(Response::new(NodeId([128; 20]))),
    ));
    driver.handle(&pong, probed, refill).unwrap();
    assert!(
        driver.dht.routing().buckets().flatten().any(|entry| {
            entry.contact().addr == probed && entry.state(refill) == NodeState::Good
        })
    );
}
