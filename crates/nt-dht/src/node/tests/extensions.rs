use std::borrow::Cow;

use super::*;
use crate::{
    MutableItem,
    item::tests::signed_item,
    krpc::{ItemResponse, MutableFields, MutablePut},
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn exchange(
    dht: &mut Dht,
    method: Query<'_>,
    now: Instant,
) -> Result<Outgoing, Box<dyn std::error::Error>> {
    dht.handle_incoming(REMOTE, &query(method), now)?;
    Ok(dht.poll_transmit(now).ok_or("missing reply")?)
}

fn token(
    dht: &mut Dht,
    target: NodeId,
    now: Instant,
) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let reply = exchange(dht, Query::Get { target, seq: None }, now)?;
    Ok(response(&reply)?.token.ok_or("missing token")?.to_vec())
}

fn error_code(out: &Outgoing) -> Result<i64, Box<dyn std::error::Error>> {
    match krpc::decode(&out.bytes)?.body {
        Body::Error(error) => Ok(error.code),
        _ => Err("expected KRPC error".into()),
    }
}

#[test]
fn maximum_size_bep44_items_use_short_transactions_and_bounded_replies() -> TestResult {
    use super::super::query::{MAX_ITEM_REPLY_DATAGRAM, MAX_PUT_DATAGRAM};

    let now = Instant::now();
    let ip = Ipv6Addr::LOCALHOST.into();
    let source = SocketAddr::new(ip, 6881);
    let destination = SocketAddr::new(ip, 6882);
    let config = Config {
        version: Some(*b"NT01"),
        ..Config::default()
    };
    let mut publisher = Dht::new(ip, [71; 32], now, config);
    let mut receiver = Dht::new(ip, [72; 32], now, config);
    publisher.routing.heard_response(
        NodeContact {
            id: receiver.id(),
            addr: destination,
        },
        now,
    );
    let value = [&b"996:"[..], &[b'x'; 996]].concat();
    for salt in [b"".as_slice(), &[0x55; 64]] {
        let item = signed_item(i64::MAX, salt, &value)?;
        let target = item.target();
        publisher.start_put_item(item.clone(), now)?;
        let get = publisher.poll_transmit(now).ok_or("missing get")?;
        receiver.handle_incoming(source, &get.bytes, now)?;
        let reply = receiver.poll_transmit(now).ok_or("missing token reply")?;
        publisher.handle_incoming(destination, &reply.bytes, now)?;

        let put = publisher.poll_transmit(now).ok_or("missing put")?;
        let message = krpc::decode(&put.bytes)?;
        assert_eq!(message.transaction.len(), 4);
        assert_eq!(put.bytes.len() <= MAX_ITEM_REPLY_DATAGRAM, salt.is_empty());
        assert!(put.bytes.len() <= MAX_PUT_DATAGRAM);
        receiver.handle_incoming(source, &put.bytes, now)?;
        let reply = receiver.poll_transmit(now).ok_or("missing put reply")?;
        publisher.handle_incoming(destination, &reply.bytes, now)?;
        assert!(matches!(
            publisher.poll_event(),
            Some(Event::PutItemDone { target: written, acknowledged: 1, .. }) if written == target
        ));

        receiver.handle_incoming(source, &get.bytes, now)?;
        let reply = receiver.poll_transmit(now).ok_or("missing item reply")?;
        assert!(reply.bytes.len() <= MAX_ITEM_REPLY_DATAGRAM);
        assert_eq!(response(&reply)?.item, Some(items::wire_item(&item, None)));
    }
    Ok(())
}

#[test]
fn ipv6_bep44_get_drops_empty_nodes_to_fit_a_maximum_mutable_value() -> TestResult {
    use super::super::query::MAX_ITEM_REPLY_DATAGRAM;

    let now = Instant::now();
    let ip = Ipv6Addr::LOCALHOST.into();
    let source = SocketAddr::new(ip, 6881);
    let config = Config {
        version: Some(*b"NT01"),
        ..Config::default()
    };
    let mut dht = Dht::new(ip, [72; 32], now, config);
    let value = [&b"996:"[..], &[b'x'; 996]].concat();
    let item = signed_item(i64::MAX, b"", &value)?;
    let target = item.target();
    dht.items
        .put(target, item.clone(), None, now)
        .expect("store mutable fixture");

    for (tx_len, expected_len) in [(12, 1223), (21, MAX_ITEM_REPLY_DATAGRAM)] {
        let tx = vec![0x80; tx_len];
        let get = Message::new(
            &tx,
            Body::Query {
                id: REMOTE_ID,
                method: Query::Get { target, seq: None },
            },
        );
        dht.handle_incoming(source, &krpc::encode(&get), now)?;
        let out = dht.poll_transmit(now).ok_or("missing get reply")?;
        let reply = response(&out)?;
        assert_eq!(out.bytes.len(), expected_len);
        assert_eq!(krpc::decode(&out.bytes)?.transaction, tx);
        assert_eq!(reply.nodes6, None);
        let token = dht.tokens.issue_item(ip, target);
        assert_eq!(reply.token, Some(token.as_slice()));
        assert_eq!(reply.item, Some(items::wire_item(&item, None)));
    }
    Ok(())
}

#[test]
fn item_requests_enforce_tokens_signature_limits_and_cas() -> TestResult {
    let now = Instant::now();
    let mut dht = Dht::new(LOCAL, [71; 32], now, Config::default());
    let current = signed_item(3, b"salt", b"3:new")?;
    let target = current.target();
    let write_token = token(&mut dht, target, now)?;
    let wrong_token = token(&mut dht, HASH, now)?;
    let rejected = exchange(
        &mut dht,
        items::put_query(&current, None, &wrong_token),
        now,
    )?;
    assert_eq!(error_code(&rejected)?, 203);

    let Item::Mutable(data) = &current else {
        return Err("expected mutable fixture".into());
    };
    let invalid_signature = Query::Put {
        value: Cow::Borrowed(&data.value),
        token: &write_token,
        mutable: Some(MutablePut {
            signed: MutableFields {
                key: &data.key,
                seq: data.seq,
                signature: &[0; 64],
            },
            salt: Some(&data.salt),
            cas: None,
        }),
    };
    let rejected = exchange(&mut dht, invalid_signature, now)?;
    assert_eq!(error_code(&rejected)?, 206);

    let out = exchange(
        &mut dht,
        items::put_query(&current, None, &write_token),
        now,
    )?;
    assert_eq!(response(&out)?.id, dht.id());
    for (item, cas, code) in [
        (signed_item(4, b"salt", b"3:cas")?, Some(2), 301),
        (signed_item(2, b"salt", b"3:old")?, None, 302),
    ] {
        let rejected = exchange(&mut dht, items::put_query(&item, cas, &write_token), now)?;
        assert_eq!(error_code(&rejected)?, code);
    }

    let get = |seq| Query::Get { target, seq };
    let out = exchange(&mut dht, get(Some(3)), now)?;
    assert_eq!(response(&out)?.item, Some(ItemResponse::Sequence(3)));
    let out = exchange(&mut dht, get(Some(2)), now)?;
    assert_eq!(response(&out)?.item, Some(items::wire_item(&current, None)));

    let expired = now + dht.config.item_ttl;
    let out = exchange(&mut dht, get(None), expired)?;
    assert_eq!(response(&out)?.item, None);

    let cases = [
        (Item::Immutable([&b"997:"[..], &[0; 997]].concat()), 205),
        (
            Item::Mutable(MutableItem {
                salt: vec![1; 65],
                ..data.clone()
            }),
            207,
        ),
        (Item::Immutable(b"d1:zi1e1:ai0ee".to_vec()), 203),
    ];
    for (item, code) in cases {
        let token = token(&mut dht, item.target(), expired)?;
        let out = exchange(&mut dht, items::put_query(&item, None, &token), expired)?;
        assert_eq!(error_code(&out)?, code);
    }
    Ok(())
}

#[test]
fn selects_the_highest_verified_sequence_and_ignores_tampered_values() -> TestResult {
    let now = Instant::now();
    let mut dht = Dht::new(LOCAL, [14; 32], now, Config::default());
    let older = signed_item(3, b"", b"i1e")?;
    let newer = signed_item(4, b"", b"i2e")?;
    let mut tampered = signed_item(5, b"", b"i3e")?;
    if let Item::Mutable(data) = &mut tampered {
        data.value = b"i4e".to_vec();
    }
    let target = newer.target();
    let remotes: Vec<_> = (2..5)
        .map(|i| NodeContact {
            id: NodeId([i; 20]),
            addr: ([127, 0, 0, i], 6881).into(),
        })
        .collect();
    for &contact in &remotes {
        dht.routing.heard_response(contact, now);
    }
    dht.start_get_item(target, Some(2), now)?;
    let payloads = [&newer, &tampered, &older];
    for _ in &remotes {
        let out = dht.poll_transmit(now).ok_or("missing get")?;
        let msg = krpc::decode(&out.bytes)?;
        assert!(matches!(
            msg.body,
            Body::Query {
                method: Query::Get { seq: Some(2), .. },
                ..
            }
        ));
        let index = remotes
            .iter()
            .position(|contact| contact.addr == out.to)
            .ok_or("unexpected destination")?;
        let reply = Response {
            item: Some(items::wire_item(payloads[index], None)),
            token: Some(b"token"),
            ..Response::new(remotes[index].id)
        };
        dht.handle_incoming(
            out.to,
            &krpc::encode(&Message::new(msg.transaction, Body::Response(reply))),
            now,
        )?;
    }
    assert_eq!(
        dht.poll_event(),
        Some(Event::GetItemDone {
            target,
            item: Some(newer),
            responses: 2
        })
    );
    Ok(())
}

#[test]
fn samples_only_live_distinct_infohashes() -> TestResult {
    let now = Instant::now();
    let mut dht = Dht::new(LOCAL, [41; 32], now, Config::default());
    let method = Query::SampleInfohashes { target: HASH };
    let out = exchange(&mut dht, method.clone(), now)?;
    assert_eq!(
        response(&out)?.sample,
        Some(Sample {
            interval: 0,
            num: 0,
            samples: vec![]
        })
    );

    let later = now + dht.config.peer_ttl;
    assert!(dht.peers.insert(HASH, REMOTE, false, now));
    for i in 10..70 {
        assert!(
            dht.peers
                .insert(NodeId([i; 20]), ([127, 0, i, 2], 6881).into(), false, later)
        );
        assert!(
            dht.peers
                .insert(NodeId([i; 20]), ([127, 0, i, 3], 6881).into(), false, later)
        );
    }
    let out = exchange(&mut dht, method, later)?;
    assert!(out.bytes.len() <= MAX_DATAGRAM);
    let sample = response(&out)?.sample.ok_or("missing infohashes")?;
    assert_eq!(sample.num, 60);
    assert_eq!(sample.samples.len(), 20);
    let unique = sample
        .samples
        .into_iter()
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(unique.len(), 20);
    assert!(!unique.contains(&HASH));
    Ok(())
}

#[test]
fn sampling_pauses_until_an_event_slot_is_available() -> TestResult {
    let now = Instant::now();
    let mut dht = Dht::new(LOCAL, [35; 32], now, Config::default());
    for _ in 0..MAX_EVENT_SLOTS - 1 {
        dht.start_find_node(HASH, now)?;
    }
    let contact = NodeContact {
        id: REMOTE_ID,
        addr: REMOTE,
    };
    dht.routing.heard_response(contact, now);
    dht.start_sample_infohashes(HASH, now)?;
    assert!(dht.poll_transmit(now).is_none());
    assert!(dht.poll_event().is_some());
    let out = dht.poll_transmit(now).ok_or("missing sample request")?;
    let request = krpc::decode(&out.bytes)?;
    assert!(matches!(
        request.body,
        Body::Query {
            method: Query::SampleInfohashes { target: HASH },
            ..
        }
    ));
    let sample = Sample {
        interval: 60,
        num: 1,
        samples: vec![HASH],
    };
    let reply = Response {
        sample: Some(sample.clone()),
        ..Response::new(REMOTE_ID)
    };
    dht.handle_incoming(
        REMOTE,
        &krpc::encode(&Message::new(request.transaction, Body::Response(reply))),
        now,
    )?;
    assert_eq!(dht.events.len(), MAX_EVENT_SLOTS);
    let mut events = std::iter::from_fn(|| dht.poll_event());
    assert_eq!(
        events.nth(MAX_EVENT_SLOTS - 2),
        Some(Event::SamplesFound {
            target: HASH,
            node: contact,
            sample
        })
    );
    assert_eq!(
        events.next(),
        Some(Event::LookupDone {
            target: HASH,
            kind: LookupKind::SampleInfohashes,
            nodes: vec![contact]
        })
    );
    Ok(())
}
