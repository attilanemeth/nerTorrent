#![no_main]

use std::{
    borrow::Cow,
    net::{Ipv6Addr, SocketAddr},
    time::Instant,
};

use libfuzzer_sys::fuzz_target;
use nt_bencode::encode_bytes;
use nt_dht::{
    Config, Dht, NodeId,
    bep46::{decode_ih, encode_ih},
    item::{immutable_target, mutable_target},
    krpc::{
        self, BLOOM_BYTES, Body, ItemResponse, Message, MutableFields, MutablePut, Query, Response,
        Want,
    },
};

fuzz_target!(|data: &[u8]| {
    if let Ok(info_hash) = decode_ih(data) {
        assert_eq!(encode_ih(info_hash), data);
    }
    let decoded = krpc::decode(data);
    if let Ok(message) = &decoded {
        let _ = krpc::decode(&krpc::encode(message));
    }
    let now = Instant::now();
    let flags = data.first().copied().unwrap_or_default();
    let source = if flags & 0x80 == 0 {
        SocketAddr::from(([127, 0, 0, 2], 6881))
    } else {
        SocketAddr::from((Ipv6Addr::LOCALHOST, 6881))
    };
    let mut node = Dht::new(source.ip(), [42; 32], now, Config::default());
    let _ = node.handle_incoming(source, data, now);
    let _ = node.poll_transmit(now);

    if let Ok(mut message) = decoded
        && matches!(message.body, Body::Response(_) | Body::Error(_))
        && node.bootstrap([source], now).is_ok()
        && let Some(request) = node.poll_transmit(now)
        && let Ok(request) = krpc::decode(&request.bytes)
    {
        message.transaction = request.transaction;
        let _ = node.handle_incoming(source, &krpc::encode(&message), now);
    }

    let Some((&flags, data)) = data.split_first() else {
        return;
    };
    let (nodes, value) = data.split_at(data.len().min(usize::from(flags & 0x7f)));
    let mut response = b"d1:rd2:id20:abcdefghijklmnopqrst6:nodes6".to_vec();
    encode_bytes(&mut response, nodes);
    response.extend_from_slice(b"6:valuesl");
    encode_bytes(&mut response, &value[..value.len().min(38)]);
    response.extend_from_slice(b"ee1:t2:v61:y1:re");
    if let Ok(reply) = krpc::decode(&response) {
        assert_eq!(krpc::decode(&krpc::encode(&reply)), Ok(reply));
    }

    exercise_scrape_queries(&mut node, source, now, flags);
    exercise_resolve(source, now, flags, data);
    exercise_scrape_reply(source, now, flags, data);

    let (mutable, data) = if flags & 1 != 0
        && let Some((key, rest)) = data.split_first_chunk::<32>()
        && let Some((signature, rest)) = rest.split_first_chunk::<64>()
    {
        let (salt, value) = rest.split_at(rest.len().min(usize::from(flags >> 1)));
        (
            Some(MutablePut {
                signed: MutableFields {
                    key,
                    signature,
                    seq: i64::from(flags),
                },
                salt: Some(salt),
                cas: Some(i64::from(flags >> 2)),
            }),
            value,
        )
    } else {
        (None, data)
    };
    let data = &data[..data.len().min(1024)];
    let value = if flags & 2 != 0 {
        let mut encoded = format!("{}:", data.len()).into_bytes();
        encoded.extend_from_slice(data);
        Cow::Owned(encoded)
    } else {
        Cow::Borrowed(data)
    };
    let target = mutable.map_or_else(
        || immutable_target(&value),
        |item| mutable_target(item.signed.key, item.salt.unwrap_or_default()),
    );
    let id = NodeId([5; 20]);
    let tx = b"item";
    let get = Message::new(
        tx,
        Body::Query {
            id,
            method: Query::Get { target, seq: None },
        },
    );
    if node
        .handle_incoming(source, &krpc::encode(&get), now)
        .is_ok()
        && let Some(out) = node.poll_transmit(now)
        && let Ok(message) = krpc::decode(&out.bytes)
        && let Body::Response(reply) = message.body
        && let Some(token) = reply.token
    {
        let method = Query::Put {
            value,
            token,
            mutable,
        };
        let put = Message::new(tx, Body::Query { id, method });
        let _ = node.handle_incoming(source, &krpc::encode(&put), now);
        let _ = node.poll_transmit(now);
    }
});

/// Feeds arbitrary signed items, values and sequences into a BEP 46 resolve.
fn exercise_resolve(source: SocketAddr, now: Instant, flags: u8, data: &[u8]) {
    let mut node = Dht::new(source.ip(), [43; 32], now, Config::default());
    if node.bootstrap([source], now).is_err() {
        return;
    }
    let (key, rest) = data.split_first_chunk::<32>().unwrap_or((&[7; 32], data));
    let (signature, rest) = rest.split_first_chunk::<64>().unwrap_or((&[9; 64], rest));
    let (salt, value) = rest.split_at(rest.len().min(usize::from(flags & 0x7f)));
    if node.resolve_mutable(key, salt, now).is_err() {
        return;
    }
    let mut remaining = 8;
    while remaining > 0
        && let Some(out) = node.poll_transmit(now)
    {
        remaining -= 1;
        let Ok(request) = krpc::decode(&out.bytes) else {
            continue;
        };
        let mut reply = Response::new(NodeId([5; 20]));
        reply.item = Some(ItemResponse::Mutable {
            value: Cow::Borrowed(&value[..value.len().min(1100)]),
            signed: MutableFields {
                key,
                signature,
                seq: i64::from(flags) - 1,
            },
        });
        let response = krpc::encode(&Message::new(request.transaction, Body::Response(reply)));
        let _ = node.handle_incoming(out.to, &response, now);
    }
    while let Some(update) = node.poll_mutable_event() {
        let _ = encode_ih(update.info_hash);
    }
}

fn exercise_scrape_queries(node: &mut Dht, source: SocketAddr, now: Instant, flags: u8) {
    let id = NodeId([5; 20]);
    let info_hash = NodeId([6; 20]);
    let query = |method| krpc::encode(&Message::new(b"scrape", Body::Query { id, method }));
    let get = query(Query::GetPeersWithFlags {
        info_hash,
        want: (flags & 4 != 0).then_some(Want {
            ipv4: flags & 8 != 0,
            ipv6: flags & 16 != 0,
        }),
        scrape: Some(flags & 32 == 0),
        noseed: Some(flags & 64 == 0),
    });
    if node.handle_incoming(source, &get, now).is_ok()
        && let Some(out) = node.poll_transmit(now)
        && let Ok(message) = krpc::decode(&out.bytes)
        && let Body::Response(reply) = message.body
        && let Some(token) = reply.token
    {
        let announce = if flags & 1 == 0 {
            Query::AnnounceSeed {
                info_hash,
                port: None,
                implied_port: Some(true),
                token,
            }
        } else {
            Query::AnnouncePeer {
                info_hash,
                port: None,
                implied_port: Some(true),
                token,
            }
        };
        let _ = node.handle_incoming(source, &query(announce), now);
        let _ = node.poll_transmit(now);
        let _ = node.handle_incoming(source, &get, now);
        if let Some(out) = node.poll_transmit(now)
            && let Ok(reply) = krpc::decode(&out.bytes)
        {
            assert_eq!(krpc::decode(&krpc::encode(&reply)), Ok(reply));
        }
    }
}

fn exercise_scrape_reply(source: SocketAddr, now: Instant, flags: u8, data: &[u8]) {
    let mut client = Dht::new(source.ip(), [43; 32], now, Config::default());
    client.set_bootstrap_nodes([source], now);
    let Ok(_) = client.scrape(NodeId([6; 20]), now) else {
        return;
    };
    let Some(request) = client.poll_transmit(now) else {
        return;
    };
    let Ok(message) = krpc::decode(&request.bytes) else {
        return;
    };

    let mut wire = b"d1:rd".to_vec();
    let sizes = [BLOOM_BYTES, BLOOM_BYTES - 1, BLOOM_BYTES + 1, 0];
    let split = data.len().min(BLOOM_BYTES + 1);
    for (key, selector, input) in [
        (b"4:BFpe", flags, &data[..split]),
        (b"4:BFsd", flags >> 2, &data[split..]),
    ] {
        let mut filter = [0; BLOOM_BYTES + 1];
        let len = input.len().min(filter.len());
        filter[..len].copy_from_slice(&input[..len]);
        wire.extend_from_slice(key);
        encode_bytes(&mut wire, &filter[..sizes[usize::from(selector & 3)]]);
    }
    wire.extend_from_slice(b"2:id20:abcdefghijklmnopqrste1:t");
    encode_bytes(&mut wire, message.transaction);
    wire.extend_from_slice(b"1:y1:re");
    if let Ok(reply) = krpc::decode(&wire) {
        assert_eq!(krpc::decode(&krpc::encode(&reply)), Ok(reply));
    }
    let _ = client.handle_incoming(source, &wire, now);
    let _ = client.poll_event();
}
