use std::{
    net::{IpAddr, Ipv6Addr, SocketAddr},
    time::{Duration, Instant},
};

use nt_dht::{
    Config, Dht, Event, IncomingError, NodeId,
    krpc::{self, Body, DecodeError, ErrorResponse, Message, Query, Response, Want},
    node::REPLY_BURST,
};

const ID: NodeId = NodeId([9; 20]);
const REMOTE: NodeId = NodeId([7; 20]);
const TARGET: NodeId = NodeId([6; 20]);
const IP: IpAddr = IpAddr::V4(std::net::Ipv4Addr::new(192, 0, 2, 1));

fn node(now: Instant) -> Dht {
    Dht::with_id(ID, IP, [42; 32], now, Config::default())
}

fn query(id: NodeId, tx: &[u8], method: Query<'_>) -> Vec<u8> {
    krpc::encode(&Message::new(tx, Body::Query { id, method }))
}

fn next_address_hint(node: &mut Dht) -> Option<Event> {
    std::iter::from_fn(|| node.poll_event())
        .find(|event| matches!(event, Event::ExternalAddress { .. }))
}

#[test]
fn limit_is_per_ip_and_refills_using_caller_time() {
    let now = Instant::now();
    let mut node = node(now);
    let ping = query(REMOTE, b"abc", Query::Ping);
    let source: SocketAddr = ([192, 0, 2, 2], 6881).into();
    let mapped: SocketAddr = (std::net::Ipv4Addr::new(192, 0, 2, 2).to_ipv6_mapped(), 6882).into();
    for i in 0..REPLY_BURST {
        let src = SocketAddr::new(source.ip(), 7000 + i as u16);
        node.handle_incoming(src, &ping, now).expect("ping");
        assert_eq!(node.poll_transmit(now).expect("reply").to, src);
    }

    node.handle_incoming(mapped, &ping, now).expect("throttled");
    assert!(node.poll_transmit(now).is_none());

    let other = ([192, 0, 2, 3], 6881).into();
    node.handle_incoming(other, &ping, now).expect("other IP");
    assert_eq!(node.poll_transmit(now).expect("reply").to, other);

    let now = now + Duration::from_millis(124);
    node.handle_incoming(source, &ping, now).expect("throttled");
    assert!(node.poll_transmit(now).is_none());
    let now = now + Duration::from_millis(1);
    node.handle_incoming(source, &ping, now).expect("refilled");
    assert!(node.poll_transmit(now).is_some());
    node.handle_incoming(source, &ping, now).expect("throttled");
    assert!(node.poll_transmit(now).is_none());
}

#[test]
fn self_queries_are_silent_and_malformed_query_errors_are_limited() {
    let now = Instant::now();
    let mut node = node(now);
    let source = ([192, 0, 2, 2], 6881).into();
    let own = query(ID, b"self", Query::Ping);
    for _ in 0..REPLY_BURST {
        node.handle_incoming(source, &own, now).expect("self-query");
        assert!(node.poll_transmit(now).is_none());
    }

    let malformed = b"d1:ad2:idi0ee1:q4:ping1:t1:x1:y1:qe";
    for _ in 0..REPLY_BURST {
        assert!(matches!(
            node.handle_incoming(source, malformed, now),
            Err(IncomingError::Decode(_))
        ));
        let datagram = node.poll_transmit(now).expect("bounded error");
        assert!(matches!(
            krpc::decode(&datagram.bytes).expect("wire error").body,
            Body::Error(ErrorResponse { code: 203, .. })
        ));
    }
    node.handle_incoming(source, malformed, now)
        .expect("throttled");
    assert!(node.poll_transmit(now).is_none());
}

#[test]
fn oversized_echo_is_rejected_and_long_transaction_reply_stays_bounded() {
    let now = Instant::now();
    let mut node = node(now);
    let source = ([192, 0, 2, 2], 6881).into();
    let method = Query::GetPeers {
        info_hash: TARGET,
        want: Some(Want {
            ipv4: true,
            ipv6: true,
        }),
    };
    let tx = [0x80; 896];
    node.handle_incoming(source, &query(REMOTE, &tx, method.clone()), now)
        .expect("get_peers");
    let datagram = node.poll_transmit(now).expect("bounded reply");
    assert!(datagram.bytes.len() <= 1024);
    let reply = krpc::decode(&datagram.bytes).expect("get_peers reply");
    assert_eq!(reply.transaction, tx);

    let tx = [0x80; 897];
    assert_eq!(
        node.handle_incoming(source, &query(REMOTE, &tx, method), now),
        Err(IncomingError::ReplyTooLarge)
    );
    assert!(node.poll_transmit(now).is_none());
}

#[test]
fn want_controls_reply_keys_and_default_follows_socket_family() {
    let now = Instant::now();
    for (ip, source) in [
        (IP, SocketAddr::from(([192, 0, 2, 2], 6881))),
        (
            Ipv6Addr::LOCALHOST.into(),
            SocketAddr::from((Ipv6Addr::LOCALHOST, 6881)),
        ),
    ] {
        let mut node = Dht::with_id(ID, ip, [42; 32], now, Config::default());
        for want in [
            None,
            Some(Want::default()),
            Some(Want {
                ipv4: true,
                ipv6: false,
            }),
            Some(Want {
                ipv4: false,
                ipv6: true,
            }),
            Some(Want {
                ipv4: true,
                ipv6: true,
            }),
        ] {
            for method in [
                Query::FindNode {
                    target: TARGET,
                    want,
                },
                Query::GetPeers {
                    info_hash: TARGET,
                    want,
                },
            ] {
                node.handle_incoming(source, &query(REMOTE, b"want", method), now)
                    .expect("request");
                let datagram = node.poll_transmit(now).expect("reply");
                let message = krpc::decode(&datagram.bytes).expect("wire reply");
                let Body::Response(reply) = message.body else {
                    panic!("expected response")
                };
                assert_eq!(
                    reply.nodes.is_some(),
                    want.map_or(ip.is_ipv4(), |want| want.ipv4)
                );
                assert_eq!(
                    reply.nodes6.is_some(),
                    want.map_or(ip.is_ipv6(), |want| want.ipv6)
                );
            }
        }
    }
}

#[test]
fn rejects_unsolicited_wrong_source_and_replayed_observations() {
    let now = Instant::now();
    let mut node = node(now);
    let source = ([192, 0, 2, 2], 6881).into();
    let observed = ([198, 51, 100, 2], 51001).into();
    node.bootstrap([source], now).expect("bootstrap");
    let request = node.poll_transmit(now).expect("bootstrap query");
    let outgoing = krpc::decode(&request.bytes).expect("wire query");
    assert_eq!(outgoing.transaction.len(), 4);
    let random_response = |tx: &[u8]| {
        let mut packet = Message::new(tx, Body::Response(Response::new(REMOTE)));
        packet.observed_addr = Some(observed);
        krpc::encode(&packet)
    };
    for i in 0..512u16 {
        let mut tx = [0; 4];
        tx[..2].copy_from_slice(&i.to_be_bytes());
        if tx == outgoing.transaction {
            continue;
        }
        node.handle_incoming(source, &random_response(&tx), now)
            .expect("unsolicited");
    }
    let mut self_reply = Message::new(outgoing.transaction, Body::Response(Response::new(ID)));
    self_reply.observed_addr = Some(observed);
    node.handle_incoming(source, &krpc::encode(&self_reply), now)
        .expect("ignore own ID");
    let reply = random_response(outgoing.transaction);
    node.handle_incoming(([192, 0, 2, 2], 6882).into(), &reply, now)
        .expect("wrong source");
    assert!(node.poll_event().is_none());
    assert_eq!(node.observed_addr(), None);
    assert_eq!(node.routing().buckets().flatten().count(), 0);

    node.handle_incoming(source, &reply, now)
        .expect("matched reply");
    assert_eq!(node.observed_addr(), Some(observed));
    assert_eq!(
        next_address_hint(&mut node),
        Some(Event::ExternalAddress {
            reporter: source,
            address: observed
        })
    );
    assert_eq!(node.routing().buckets().flatten().count(), 1);

    node.handle_incoming(source, &reply, now).expect("replay");
    assert!(node.poll_event().is_none());
}

#[test]
fn fresh_responders_can_report_the_same_address() {
    let now = Instant::now();
    let mut node = node(now);
    let sources = [2, 3].map(|host| SocketAddr::from(([192, 0, 2, host], 6881)));
    let reported = ([198, 51, 100, 2], 51001).into();
    node.bootstrap(sources, now).expect("bootstrap");
    let outgoing = sources.map(|_| node.poll_transmit(now).expect("bootstrap query"));
    for (index, request) in outgoing.iter().enumerate() {
        let query = krpc::decode(&request.bytes).expect("wire query");
        let mut reply = Message::new(
            query.transaction,
            Body::Response(Response::new(NodeId([index as u8 + 1; 20]))),
        );
        reply.observed_addr = Some(reported);
        node.handle_incoming(request.to, &krpc::encode(&reply), now)
            .expect("reply");
    }
    for request in outgoing {
        assert_eq!(
            next_address_hint(&mut node),
            Some(Event::ExternalAddress {
                reporter: request.to,
                address: reported,
            })
        );
    }
}

#[test]
fn only_matched_reply_payloads_reach_the_decoder() {
    let now = Instant::now();
    let mut node = node(now);
    let source = ([192, 0, 2, 2], 6881).into();
    node.bootstrap([source], now).expect("bootstrap");
    let request = node.poll_transmit(now).expect("bootstrap query");
    let request = krpc::decode(&request.bytes).expect("wire query");
    let mut unknown: [u8; 4] = request.transaction.try_into().expect("short transaction");
    unknown[0] ^= 1;

    for suffix in [
        b"1:ri0ee".as_slice(),                         // wrong reply type
        b"1:rlld1:xi1e",                               // truncated nested payload
        b"1:t4:dupe1:rd2:id20:ABCDEFGHIJKLMNOPQRSTee", // duplicate transaction key
    ] {
        let malformed = |tx: &[u8]| [&b"d1:y1:r1:t4:"[..], tx, suffix].concat();
        node.handle_incoming(source, &malformed(&unknown), now)
            .expect("drop unsolicited reply before decoding its payload");
        let matched = malformed(request.transaction);
        let expected = krpc::decode(&matched).expect_err("malformed reply");
        assert_eq!(
            node.handle_incoming(source, &matched, now),
            Err(IncomingError::Decode(expected))
        );
    }

    let mut oversized = [&b"d1:t4:"[..], &unknown, b"1:y1:r"].concat();
    oversized.resize(krpc::MAX_INPUT_SIZE + 1, b'e');
    assert_eq!(
        node.handle_incoming(source, &oversized, now),
        Err(IncomingError::Decode(DecodeError::Oversized))
    );
}

#[test]
fn fresh_bep42_error_report_is_emitted_once() {
    let now = Instant::now();
    let source = ([192, 0, 2, 2], 6881).into();
    let observed = ([198, 51, 100, 2], 0).into();
    for elapsed in [Duration::ZERO, Config::default().lookup.timeout] {
        let mut node = node(now);
        node.bootstrap([source], now).expect("bootstrap");
        let request = node.poll_transmit(now).expect("bootstrap query");
        let query = krpc::decode(&request.bytes).expect("wire query");
        let reply = Message::new(
            query.transaction,
            Body::Error(ErrorResponse {
                code: 203,
                message: b"Invalid node ID",
            }),
        );
        let reply = krpc::encode(&reply);
        let reply = [&b"d2:ip4:\xc6\x33\x64\x02"[..], &reply[1..]].concat();
        let received = now + elapsed;
        node.handle_incoming(source, &reply, received)
            .expect("error response");
        let event = next_address_hint(&mut node);
        if elapsed.is_zero() {
            assert_eq!(
                event,
                Some(Event::ExternalAddress {
                    reporter: source,
                    address: observed,
                })
            );
        } else {
            assert!(!matches!(event, Some(Event::ExternalAddress { .. })));
        }
        node.handle_incoming(source, &reply, received)
            .expect("replay");
        assert!(
            std::iter::from_fn(|| node.poll_event())
                .all(|event| { !matches!(event, Event::ExternalAddress { .. }) })
        );
    }
}

#[test]
fn backpressure_preserves_the_source_reply_budget_for_retry() {
    let now = Instant::now();
    let mut node = node(now);
    let source = ([192, 0, 2, 1], 6881).into();
    let ping = query(REMOTE, &[0x80; 896], Query::Ping);
    for _ in 1..REPLY_BURST {
        node.handle_incoming(source, &ping, now).expect("ping");
        assert!(node.poll_transmit(now).is_some());
    }
    let mut full = false;
    for host in 2..=100 {
        let other = ([192, 0, 2, host], 6881).into();
        if node.handle_incoming(other, &ping, now) == Err(IncomingError::Backpressure) {
            full = true;
            break;
        }
    }
    assert!(full);
    assert_eq!(
        node.handle_incoming(source, &ping, now),
        Err(IncomingError::Backpressure)
    );
    while node.poll_transmit(now).is_some() {}
    node.handle_incoming(source, &ping, now).expect("retry");
    assert_eq!(node.poll_transmit(now).expect("retry reply").to, source);
}

#[test]
fn backpressured_new_sources_do_not_fill_the_limiter() {
    let now = Instant::now();
    let mut node = node(now);
    let ping = query(REMOTE, &[0x80; 896], Query::Ping);
    let full = (1..=100).any(|host| {
        let source = ([192, 0, 2, host], 6881).into();
        match node.handle_incoming(source, &ping, now) {
            Err(IncomingError::Backpressure) => true,
            result => {
                result.expect("fill the reply queue");
                false
            }
        }
    });
    assert!(full);

    for index in 0..4096u16 {
        let [high, low] = index.to_be_bytes();
        let source = ([192, 168, high, low], 6881).into();
        match node.handle_incoming(source, &ping, now) {
            Ok(()) | Err(IncomingError::Backpressure) => {}
            Err(error) => panic!("unexpected ingress error: {error}"),
        }
    }

    while node.poll_transmit(now).is_some() {}
    let fresh = ([192, 0, 2, 200], 6881).into();
    node.handle_incoming(fresh, &ping, now)
        .expect("fresh query");
    assert_eq!(node.poll_transmit(now).expect("fresh reply").to, fresh);
}

#[test]
fn full_observation_queue_preserves_every_reporter_for_retry() {
    const CAPACITY: usize = 16;
    let now = Instant::now();
    let reported = ([198, 51, 100, 2], 51001).into();
    let last_reported = ([198, 51, 100, 3], 51002).into();
    for last_is_error in [false, true] {
        let mut node = node(now);
        for host in 2..=CAPACITY as u8 + 2 {
            let source = ([192, 0, 2, host], 6881).into();
            node.bootstrap([source], now).expect("bootstrap");
        }
        let requests: Vec<_> = (0..=CAPACITY)
            .map(|_| node.poll_transmit(now).expect("bootstrap query"))
            .collect();
        for (index, request) in requests[..CAPACITY].iter().enumerate() {
            let outgoing = krpc::decode(&request.bytes).expect("wire query");
            let response = Response::new(NodeId([index as u8 + 20; 20]));
            let mut reply = Message::new(outgoing.transaction, Body::Response(response));
            reply.observed_addr = Some(reported);
            node.handle_incoming(request.to, &krpc::encode(&reply), now)
                .expect("accept observation");
        }
        let request = &requests[CAPACITY];
        let outgoing = krpc::decode(&request.bytes).expect("wire query");
        let body = if last_is_error {
            Body::Error(ErrorResponse {
                code: 203,
                message: b"Invalid node ID",
            })
        } else {
            Body::Response(Response::new(REMOTE))
        };
        let mut reply = Message::new(outgoing.transaction, body);
        reply.observed_addr = Some(last_reported);
        let last_reply = krpc::encode(&reply);
        let last = request.to;
        assert_eq!(
            node.handle_incoming(last, &last_reply, now),
            Err(IncomingError::Backpressure)
        );
        assert_eq!(node.observed_addr(), Some(reported));
        assert_eq!(
            next_address_hint(&mut node),
            Some(Event::ExternalAddress {
                reporter: requests[0].to,
                address: reported,
            })
        );

        node.handle_incoming(last, &last_reply, now).expect("retry");
        assert_eq!(node.observed_addr(), Some(last_reported));
        node.handle_incoming(last, &last_reply, now)
            .expect("replay");
        let expected: Vec<_> = requests[1..]
            .iter()
            .map(|request| Event::ExternalAddress {
                reporter: request.to,
                address: if request.to == last {
                    last_reported
                } else {
                    reported
                },
            })
            .collect();
        assert_eq!(
            std::iter::from_fn(|| next_address_hint(&mut node)).collect::<Vec<_>>(),
            expected
        );
    }
}
