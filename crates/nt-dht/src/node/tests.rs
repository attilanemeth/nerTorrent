use super::*;
use std::net::{Ipv4Addr, Ipv6Addr};

use crate::krpc::{ErrorResponse, Want};

use super::query::{MAX_DATAGRAM, MAX_REPLY_BYTES, MAX_REPLY_OVERHEAD};

mod extensions;
mod scrape;

const LOCAL: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);
const REMOTE: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2)), 6881);
const REMOTE_ID: NodeId = NodeId([2; 20]);
const HASH: InfoHash = NodeId([3; 20]);

fn query(method: Query<'_>) -> Vec<u8> {
    krpc::encode(&Message::new(
        b"\x00\xff",
        Body::Query {
            id: REMOTE_ID,
            method,
        },
    ))
}

fn response(out: &Outgoing) -> Result<Response<'_>, Box<dyn std::error::Error>> {
    let message = krpc::decode(&out.bytes)?;
    match message.body {
        Body::Response(reply) => Ok(reply),
        _ => Err("expected KRPC response".into()),
    }
}

#[test]
fn discovery_replies_filter_nodes_values_and_scrape_by_requester_scope()
-> Result<(), Box<dyn std::error::Error>> {
    let now = Instant::now();
    let mut dht = Dht::with_id(NodeId::default(), LOCAL, [17; 32], now, Config::default());
    let public = ([192, 0, 2, 1], 6881).into();
    let private = ([10, 0, 0, 1], 6881).into();
    let link_local = ([169, 254, 0, 1], 6881).into();
    let loopback = ([127, 0, 0, 1], 6881).into();
    for (i, addr) in [private, link_local, loopback, public]
        .into_iter()
        .enumerate()
    {
        dht.routing.heard_response(
            NodeContact {
                id: NodeId([i as u8 + 16; 20]),
                addr,
            },
            now,
        );
        assert!(dht.peers.insert(HASH, addr, false, now));
    }
    let request = query(Query::GetPeersWithFlags {
        info_hash: HASH,
        want: None,
        scrape: Some(true),
        noseed: None,
    });
    for (src, scoped_peer) in [
        (([192, 0, 2, 2], 6881).into(), None),
        (([10, 0, 0, 2], 6881).into(), Some(private)),
        (([169, 254, 0, 2], 6881).into(), Some(link_local)),
        (REMOTE, Some(loopback)),
    ] {
        dht.handle_incoming(src, &request, now)?;
        let out = dht.poll_transmit(now).ok_or("missing get_peers reply")?;
        let reply = response(&out)?;
        let mut expected = scoped_peer.into_iter().chain([public]).collect::<Vec<_>>();
        expected.sort_unstable();
        let mut nodes = reply
            .nodes
            .ok_or("missing nodes")?
            .into_iter()
            .map(|node| node.addr)
            .collect::<Vec<_>>();
        nodes.sort_unstable();
        assert_eq!(nodes, expected);
        let mut values = reply.values.ok_or("missing peer values")?;
        values.sort_unstable();
        assert_eq!(values, expected);
        let mut bloom = crate::scrape::BloomFilter::default();
        for peer in expected {
            bloom.insert(peer.ip());
        }
        assert_eq!(reply.bf_peers, Some(bloom.bytes()));
    }
    Ok(())
}

#[test]
fn token_binds_ip_and_implied_port_uses_source_port() -> Result<(), Box<dyn std::error::Error>> {
    let now = Instant::now();
    let mut dht = Dht::new(LOCAL, [17; 32], now, Config::default());
    let get = query(Query::GetPeers {
        info_hash: HASH,
        want: None,
    });
    dht.handle_incoming(REMOTE, &get, now)?;
    let out = dht.poll_transmit(now).ok_or("missing get_peers response")?;
    let token = response(&out)?.token.ok_or("missing token")?;

    let announced = SocketAddr::new(REMOTE.ip(), REMOTE.port() + 1);
    let other_ip = SocketAddr::new(Ipv4Addr::new(127, 0, 0, 3).into(), announced.port());
    let announce = query(Query::AnnouncePeer {
        info_hash: HASH,
        port: Some(1),
        implied_port: Some(true),
        token,
    });
    dht.handle_incoming(other_ip, &announce, now)?;
    let out = dht.poll_transmit(now).ok_or("missing error")?;
    assert!(matches!(
        krpc::decode(&out.bytes)?.body,
        Body::Error(ErrorResponse { code: 203, .. })
    ));

    dht.handle_incoming(announced, &announce, now)?;
    let out = dht
        .poll_transmit(now)
        .ok_or("missing announce acknowledgement")?;
    assert_eq!(response(&out)?.id, dht.id());
    dht.handle_incoming(other_ip, &get, now)?;
    let out = dht.poll_transmit(now).ok_or("missing peer response")?;
    assert_eq!(response(&out)?.values, Some(vec![announced]));

    let mut local_search = Dht::new(LOCAL, [18; 32], now, Config::default());
    assert!(local_search.peers.insert(HASH, announced, false, now));
    local_search.start_get_peers(HASH, now)?;
    assert_eq!(
        local_search.poll_event(),
        Some(Event::PeersFound {
            info_hash: HASH,
            peers: vec![announced]
        })
    );

    let expired = now + dht.config.peer_ttl;
    dht.tick(expired);
    dht.handle_incoming(other_ip, &get, expired)?;
    let out = dht.poll_transmit(expired).ok_or("missing response")?;
    assert_eq!(response(&out)?.values, None);
    Ok(())
}

#[test]
fn announce_emits_unique_peers_before_the_write_completes() -> Result<(), Box<dyn std::error::Error>>
{
    let now = Instant::now();
    let mut dht = Dht::new(LOCAL, [17; 32], now, Config::default());
    for _ in 0..MAX_EVENT_SLOTS - 2 {
        dht.start_find_node(HASH, now)?;
    }
    dht.routing.heard_response(
        NodeContact {
            id: REMOTE_ID,
            addr: REMOTE,
        },
        now,
    );
    let local_peer = ([127, 0, 0, 3], 6881).into();
    let remote_peer = ([127, 0, 0, 4], 6881).into();
    assert!(dht.peers.insert(HASH, local_peer, false, now));
    dht.start_announce(HASH, 6881, now)?;
    assert_eq!(dht.reserved_event_slots(), MAX_EVENT_SLOTS);

    let get = dht.poll_transmit(now).ok_or("missing get_peers")?;
    let get = krpc::decode(&get.bytes)?;
    assert!(matches!(
        get.body,
        Body::Query {
            method: Query::GetPeers {
                info_hash: HASH,
                ..
            },
            ..
        }
    ));
    let reply = Response {
        token: Some(b"token"),
        values: Some(vec![remote_peer, remote_peer]),
        ..Response::new(REMOTE_ID)
    };
    let reply = Message::new(get.transaction, Body::Response(reply));
    dht.handle_incoming(REMOTE, &krpc::encode(&reply), now)?;
    assert_eq!(dht.reserved_event_slots(), MAX_EVENT_SLOTS);
    let Some(OperationEvent::Public(event)) = dht.events.back() else {
        panic!("missing queued peer event");
    };
    assert_eq!(
        event,
        &Event::PeersFound {
            info_hash: HASH,
            peers: vec![local_peer, remote_peer],
        }
    );

    let announce = dht.poll_transmit(now).ok_or("missing announce_peer")?;
    let announce = krpc::decode(&announce.bytes)?;
    assert!(matches!(
        announce.body,
        Body::Query {
            method: Query::AnnouncePeer {
                info_hash: HASH,
                token: b"token",
                ..
            },
            ..
        }
    ));
    let ack = Message::new(
        announce.transaction,
        Body::Response(Response::new(REMOTE_ID)),
    );
    dht.handle_incoming(REMOTE, &krpc::encode(&ack), now)?;
    assert_eq!(dht.events.len(), MAX_EVENT_SLOTS);
    for _ in 0..MAX_EVENT_SLOTS - 2 {
        assert!(matches!(dht.poll_event(), Some(Event::LookupDone { .. })));
    }
    assert_eq!(
        dht.poll_event(),
        Some(Event::PeersFound {
            info_hash: HASH,
            peers: vec![local_peer, remote_peer],
        })
    );
    assert_eq!(
        dht.poll_event(),
        Some(Event::AnnounceDone {
            info_hash: HASH,
            acknowledged: 1
        })
    );
    assert!(dht.poll_event().is_none());
    Ok(())
}

#[test]
fn matches_transactions_by_endpoint_and_expected_id_and_rejects_late_replies()
-> Result<(), Box<dyn std::error::Error>> {
    let now = Instant::now();
    let mut dht = Dht::new(LOCAL, [17; 32], now, Config::default());
    let contact = NodeContact {
        id: REMOTE_ID,
        addr: REMOTE,
    };
    dht.routing.heard_response(contact, now);
    dht.start_get_peers(HASH, now)?;
    let out = dht.poll_transmit(now).ok_or("missing request")?;
    let tx = krpc::decode(&out.bytes)?.transaction;
    let mut matching = Response::new(REMOTE_ID);
    matching.nodes = Some(vec![]);
    let mut wrong_id = matching.clone();
    wrong_id.id = HASH;
    let wrong = krpc::encode(&Message::new(tx, Body::Response(wrong_id)));
    let correct = krpc::encode(&Message::new(tx, Body::Response(matching)));
    dht.handle_incoming(REMOTE, &wrong, now)?;
    dht.handle_incoming(SocketAddr::new(LOCAL, 6882), &correct, now)?;
    assert_eq!(dht.transactions.len(), 1);
    assert!(dht.poll_event().is_none());

    let deadline = now + dht.config.lookup.timeout;
    dht.handle_incoming(REMOTE, &correct, deadline)?;
    assert!(dht.transactions.is_empty());
    assert_eq!(
        dht.poll_event(),
        Some(Event::LookupDone {
            target: HASH,
            kind: LookupKind::GetPeers,
            nodes: vec![]
        })
    );
    let state = dht
        .routing
        .buckets()
        .flatten()
        .next()
        .map(|entry| entry.state(deadline));
    assert_eq!(state, Some(crate::routing::NodeState::Questionable));
    Ok(())
}

#[test]
fn read_only_and_extension_error_behaviour() -> Result<(), Box<dyn std::error::Error>> {
    let now = Instant::now();
    let mut dht = Dht::new(LOCAL, [17; 32], now, Config::default());
    let mut ping = Message::new(
        b"tx",
        Body::Query {
            id: REMOTE_ID,
            method: Query::Ping,
        },
    );
    ping.read_only = Some(true);
    dht.handle_incoming(REMOTE, &krpc::encode(&ping), now)?;
    assert!(dht.routing.closest(HASH, K, now).is_empty());
    let out = dht.poll_transmit(now).ok_or("missing ping reply")?;
    let message = krpc::decode(&out.bytes)?;
    assert_eq!(message.observed_addr, Some(REMOTE));

    let extension = b"d1:ad2:id20:abcdefghij0123456789e1:q6:future1:t2:tx1:y1:qe";
    dht.handle_incoming(REMOTE, extension, now)?;
    let out = dht
        .poll_transmit(now)
        .ok_or("missing unknown-method reply")?;
    assert!(matches!(
        krpc::decode(&out.bytes)?.body,
        Body::Error(ErrorResponse { code: 204, .. })
    ));

    let config = Config {
        read_only: true,
        ..Config::default()
    };
    let mut read_only = Dht::new(LOCAL, [18; 32], now, config);
    read_only.handle_incoming(REMOTE, &krpc::encode(&ping), now)?;
    assert!(read_only.poll_transmit(now).is_none());
    read_only.bootstrap([REMOTE], now)?;
    let out = read_only
        .poll_transmit(now)
        .ok_or("missing read-only request")?;
    assert_eq!(krpc::decode(&out.bytes)?.read_only, Some(true));
    Ok(())
}

#[test]
fn reply_queue_applies_backpressure_without_accepting_extra_packets()
-> Result<(), Box<dyn std::error::Error>> {
    let now = Instant::now();
    let limits = DhtLimits {
        query_rates: QueryRates {
            // Isolate the queue limit from query admission for this test.
            total_burst: MAX_REPLY_BYTES as u32,
            ..QueryRates::default()
        },
        ..DhtLimits::default()
    };
    let mut dht = Dht::new_with_limits(LOCAL, [17; 32], now, Config::default(), limits);
    let ping = query(Query::Ping);
    let mut blocked = None;
    for index in 0..MAX_REPLY_BYTES {
        let [_, _, high, low] = (index as u32).to_be_bytes();
        let source = ([10, 0, high, low], 6881).into();
        match dht.handle_incoming(source, &ping, now) {
            Ok(()) => {}
            Err(IncomingError::Backpressure) => {
                blocked = Some(source);
                break;
            }
            Err(error) => return Err(error.into()),
        }
    }
    let blocked = blocked.ok_or("reply queue never applied backpressure")?;
    assert!(dht.reply_bytes <= MAX_REPLY_BYTES);
    assert!(dht.poll_transmit(now).is_some());
    dht.handle_incoming(blocked, &ping, now)?;
    Ok(())
}

#[test]
fn ipv6_node_responds_with_nodes6_and_respects_receive_family()
-> Result<(), Box<dyn std::error::Error>> {
    let now = Instant::now();
    let mut dht = Dht::new(Ipv6Addr::LOCALHOST.into(), [17; 32], now, Config::default());
    let remote = (Ipv6Addr::LOCALHOST, 6882).into();
    let contact = NodeContact {
        id: REMOTE_ID,
        addr: (Ipv6Addr::LOCALHOST, 6883).into(),
    };
    dht.routing.heard_response(contact, now);
    let find = query(Query::FindNode {
        target: HASH,
        want: None,
    });
    dht.handle_incoming(REMOTE, &find, now)?;
    assert!(dht.poll_transmit(now).is_none());
    dht.handle_incoming(remote, &find, now)?;
    let out = dht.poll_transmit(now).ok_or("missing IPv6 reply")?;
    let response = response(&out)?;
    assert_eq!(response.nodes, None);
    assert_eq!(response.nodes6, Some(vec![contact]));
    Ok(())
}

#[test]
fn echoes_long_binary_transaction_ids_with_a_bounded_reply()
-> Result<(), Box<dyn std::error::Error>> {
    let now = Instant::now();
    let config = Config {
        version: Some(*b"NT01"),
        ..Config::default()
    };
    let mut dht = Dht::new(Ipv6Addr::LOCALHOST.into(), [17; 32], now, config);
    let remote = (Ipv6Addr::LOCALHOST, 6882).into();
    let contact = NodeContact {
        id: REMOTE_ID,
        addr: (Ipv6Addr::LOCALHOST, 6883).into(),
    };
    dht.routing.heard_response(contact, now);
    let tx: Vec<_> = (0..MAX_DATAGRAM - MAX_REPLY_OVERHEAD)
        .map(|i| i as u8)
        .collect();
    let method = Query::GetPeers {
        info_hash: HASH,
        want: Some(Want {
            ipv4: true,
            ipv6: true,
        }),
    };
    let message = Message::new(
        &tx,
        Body::Query {
            id: REMOTE_ID,
            method,
        },
    );
    dht.handle_incoming(remote, &krpc::encode(&message), now)?;
    let out = dht.poll_transmit(now).ok_or("missing response")?;
    assert!(out.bytes.len() <= MAX_DATAGRAM);
    let reply = krpc::decode(&out.bytes)?;
    assert_eq!(reply.transaction, tx);
    assert!(matches!(
        reply.body,
        Body::Response(Response { token: Some(_), .. })
    ));
    Ok(())
}

#[test]
fn tick_runs_due_refreshes_and_times_out_sent_requests() -> Result<(), Box<dyn std::error::Error>> {
    let start = Instant::now();
    let mut dht = Dht::new(LOCAL, [17; 32], start, Config::default());
    let contact = NodeContact {
        id: REMOTE_ID,
        addr: REMOTE,
    };
    dht.routing.heard_response(contact, start);
    let now = start + crate::routing::STALE_AFTER;
    dht.tick(now);
    let out = dht.poll_transmit(now).ok_or("missing refresh request")?;
    assert_eq!(out.to, REMOTE);
    assert!(matches!(
        krpc::decode(&out.bytes)?.body,
        Body::Query {
            method: Query::FindNode { .. },
            ..
        }
    ));
    assert_eq!(dht.transactions.len(), 1);
    dht.tick(now + dht.config.lookup.timeout);
    assert!(dht.transactions.is_empty());
    assert!(dht.operations.is_empty());
    assert!(dht.poll_event().is_none());
    Ok(())
}

#[test]
fn malformed_query_with_transaction_receives_protocol_error()
-> Result<(), Box<dyn std::error::Error>> {
    let now = Instant::now();
    let mut dht = Dht::new(LOCAL, [17; 32], now, Config::default());
    let bytes = b"d1:ade1:q4:ping1:t2:tx1:y1:qe";
    assert_eq!(
        dht.handle_incoming(REMOTE, bytes, now),
        Err(IncomingError::Decode(DecodeError::Field("id")))
    );
    let out = dht.poll_transmit(now).ok_or("missing protocol error")?;
    let message = krpc::decode(&out.bytes)?;
    assert_eq!(message.transaction, b"tx");
    assert!(matches!(
        message.body,
        Body::Error(ErrorResponse { code: 203, .. })
    ));
    Ok(())
}

#[test]
fn pending_transaction_and_probe_budgets_reuse_capacity() {
    let now = Instant::now();
    let limits = DhtLimits {
        pending_transactions: 2,
        queued_probes: 2,
        ..DhtLimits::default()
    };
    let mut node = Dht::with_id_and_limits(
        NodeId([1; 20]),
        LOCAL,
        [1; 32],
        now,
        Config::default(),
        limits,
    );
    let a = ([192, 0, 2, 1], 6881).into();
    let b = ([192, 0, 2, 2], 6881).into();
    let c = ([192, 0, 2, 3], 6881).into();
    assert!(node.ping(a, now));
    assert!(node.ping(b, now));
    assert!(!node.ping(c, now));
    assert_eq!(node.poll_transmit(now).unwrap().to, a);
    assert!(node.ping(c, now));
    assert_eq!(node.poll_transmit(now).unwrap().to, b);
    assert!(node.poll_transmit(now).is_none());
    let deadline = now + Config::default().lookup.timeout;
    node.tick(deadline);
    assert_eq!(node.poll_transmit(deadline).unwrap().to, c);
}

#[test]
fn incoming_and_outgoing_sample_lists_respect_their_budgets() {
    let now = Instant::now();
    let limits = DhtLimits {
        received_samples: 2,
        reply_samples: 2,
        ..DhtLimits::default()
    };
    let mut node = Dht::with_id_and_limits(
        NodeId([1; 20]),
        LOCAL,
        [1; 32],
        now,
        Config::default(),
        limits,
    );
    for count in 1..=3 {
        let hash = NodeId([count; 20]);
        assert!(node.peers.insert(hash, REMOTE, false, now));
        node.handle_incoming(
            REMOTE,
            &query(Query::SampleInfohashes { target: hash }),
            now,
        )
        .unwrap();
        let out = node.poll_transmit(now).unwrap();
        let sample = response(&out).unwrap().sample.unwrap();
        assert_eq!(sample.num, usize::from(count));
        assert_eq!(sample.samples.len(), usize::from(count).min(2));
    }

    assert!(node.add_node(REMOTE, Some(REMOTE_ID), now));
    let ping = node.poll_transmit(now).unwrap();
    let ping = krpc::decode(&ping.bytes).unwrap();
    let reply = Message::new(ping.transaction, Body::Response(Response::new(REMOTE_ID)));
    node.handle_incoming(REMOTE, &krpc::encode(&reply), now)
        .unwrap();
    for count in [1, 2, 3] {
        node.start_sample_infohashes(REMOTE_ID, now).unwrap();
        let out = node.poll_transmit(now).unwrap();
        let out = krpc::decode(&out.bytes).unwrap();
        let mut reply = Response::new(REMOTE_ID);
        reply.sample = Some(Sample {
            interval: 0,
            num: count,
            samples: vec![HASH; count],
        });
        let packet = krpc::encode(&Message::new(out.transaction, Body::Response(reply)));
        let result = node.handle_incoming(REMOTE, &packet, now);
        if count <= 2 {
            assert!(result.is_ok());
            assert!(
                matches!(node.poll_event(), Some(Event::SamplesFound { sample, .. }) if sample.samples.len() == count)
            );
            while node.poll_event().is_some() {}
        } else {
            assert_eq!(result, Err(DecodeError::Field("samples").into()));
        }
    }
}
