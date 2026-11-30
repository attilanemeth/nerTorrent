//! Runs KRPC codec, routing and sans-IO DHT ingress benchmarks.

#![forbid(unsafe_code)]

use std::{
    borrow::Cow,
    collections::BTreeSet,
    hint::black_box,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::{Duration, Instant},
};

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use nt_dht::{
    Config, Dht, DhtLimits, NodeId,
    krpc::{
        self, Body, ErrorResponse, ItemResponse, Message, MutableFields, NodeContact, Query,
        Response, Sample, Want,
    },
    lookup::TransactionId,
    routing::{K, RoutingTable},
};

const ID: NodeId = NodeId([9; 20]);
const REMOTE: NodeId = NodeId([7; 20]);
const TARGET: NodeId = NodeId([42; 20]);
const IP: IpAddr = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));
const TX: &[u8] = b"\x00\x03";
const TOKEN: &[u8] = b"opaque-token-123";
const WANT: Want = Want {
    ipv4: true,
    ipv6: true,
};

fn query(method: Query<'static>) -> Body<'static> {
    Body::Query { id: REMOTE, method }
}

fn messages() -> Vec<(&'static str, Message<'static>)> {
    let mut cases = vec![
        ("ping", query(Query::Ping)),
        (
            "find_node",
            query(Query::FindNode {
                target: TARGET,
                want: Some(WANT),
            }),
        ),
        (
            "get_peers",
            query(Query::GetPeers {
                info_hash: TARGET,
                want: Some(WANT),
            }),
        ),
        (
            "announce_peer",
            query(Query::AnnouncePeer {
                info_hash: TARGET,
                port: Some(6881),
                implied_port: Some(true),
                token: TOKEN,
            }),
        ),
        (
            "get",
            query(Query::Get {
                target: TARGET,
                seq: Some(42),
            }),
        ),
        (
            "put",
            query(Query::Put {
                value: Cow::Borrowed(b"4:data"),
                token: TOKEN,
                mutable: None,
            }),
        ),
        (
            "sample_infohashes",
            query(Query::SampleInfohashes { target: TARGET }),
        ),
        ("id_reply", Body::Response(Response::new(ID))),
        (
            "error",
            Body::Error(ErrorResponse {
                code: 203,
                message: b"Invalid query",
            }),
        ),
    ];
    let mut response = Response::new(ID);
    response.nodes = Some(
        (1..=8)
            .map(|i| NodeContact {
                id: NodeId([i; 20]),
                addr: ([192, 0, 2, i], 6881).into(),
            })
            .collect(),
    );
    response.nodes6 = Some(vec![NodeContact {
        id: NodeId([0xf1; 20]),
        addr: SocketAddr::from((std::net::Ipv6Addr::LOCALHOST, 6881)),
    }]);
    cases.push(("find_node_reply", Body::Response(response.clone())));
    response.token = Some(TOKEN);
    response.values = Some((10..=25).map(|i| ([192, 0, 2, i], 51413).into()).collect());
    cases.push(("get_peers_reply", Body::Response(response.clone())));
    response.values = None;
    response.item = Some(ItemResponse::Mutable {
        value: Cow::Borrowed(b"4:data"),
        signed: MutableFields {
            key: &[8; 32],
            signature: &[6; 64],
            seq: 42,
        },
    });
    cases.push(("get_reply", Body::Response(response.clone())));
    response.item = None;
    response.token = None;
    response.sample = Some(Sample {
        interval: 300,
        num: 64,
        samples: (1..=20).map(|i| NodeId([i; 20])).collect(),
    });
    cases.push(("sample_reply", Body::Response(response)));
    cases
        .into_iter()
        .map(|(name, body)| {
            let mut message = Message::new(TX, body);
            message.version = Some(b"NB\x00\x01");
            if matches!(message.body, Body::Response(_)) {
                message.observed_addr = Some(([198, 51, 100, 2], 6881).into());
            }
            (name, message)
        })
        .collect()
}

fn codec(c: &mut Criterion) {
    let mut group = c.benchmark_group("dht_krpc");
    group.throughput(Throughput::Elements(1));
    for (name, message) in messages() {
        let wire = krpc::encode(&message);
        assert_eq!(krpc::decode(&wire), Ok(message.clone()));
        group.bench_function(BenchmarkId::new("decode", name), |b| {
            b.iter(|| krpc::decode(black_box(&wire)).expect("benchmark packet"));
        });
        group.bench_function(BenchmarkId::new("encode", name), |b| {
            b.iter(|| krpc::encode(black_box(&message)));
        });
    }
    group.finish();
}

fn contact(index: u16) -> NodeContact {
    let mut id = [0; 20];
    // Populate split buckets across the ID space, including unlikely deep buckets.
    let prefix = usize::from(index % 125);
    id[prefix / 8] = 0x80 >> (prefix % 8);
    id[18..].copy_from_slice(&index.to_be_bytes());
    let [high, low] = index.to_be_bytes();
    NodeContact {
        id: NodeId(id),
        addr: ([10, 0, high, low], 6881).into(),
    }
}

fn routing(c: &mut Criterion) {
    const CONTACTS: u16 = 2000;
    let now = Instant::now();
    let contacts: Vec<_> = (0..CONTACTS).map(contact).collect();
    let build = |contacts: &[NodeContact]| {
        let mut table = RoutingTable::new(NodeId::default(), false, now);
        for &contact in contacts {
            table.heard_response(contact, now);
        }
        table
    };
    let table = build(&contacts);
    let live = table.buckets().flatten().count();
    eprintln!("DHT routing fixture: {CONTACTS} insertions, {live} live contacts");
    let target = contact(58).id;

    let mut group = c.benchmark_group("dht_routing_2000");
    group.throughput(Throughput::Elements(u64::from(CONTACTS)));
    group.bench_function("insert", |b| b.iter(|| build(black_box(&contacts))));
    group.throughput(Throughput::Elements(1));
    group.bench_function("closest8", |b| {
        b.iter(|| table.closest(black_box(target), K, now))
    });
    group.finish();
}

fn ingress(c: &mut Criterion) {
    let source: SocketAddr = ([192, 0, 2, 2], 6881).into();
    let wire = krpc::encode(&Message::new(
        TX,
        query(Query::GetPeers {
            info_hash: TARGET,
            want: Some(WANT),
        }),
    ));
    let mut group = c.benchmark_group("dht_get_peers");
    group.throughput(Throughput::Elements(1));
    let mut now = Instant::now();
    let step = Duration::from_millis(125);
    let mut node = Dht::with_id(ID, IP, [22; 32], now, Config::default());
    group.bench_function("core", |b| {
        b.iter(|| {
            now += step;
            node.handle_incoming(source, black_box(&wire), now)
                .expect("get_peers");
            black_box(node.poll_transmit(now).expect("reply"));
        });
    });
    group.finish();
}

fn sample_infohashes(c: &mut Criterion) {
    const HASHES: u16 = 4096;
    let start = Instant::now();
    let source = ([192, 0, 2, 2], 6881).into();
    let wire = krpc::encode(&Message::new(
        TX,
        query(Query::SampleInfohashes { target: TARGET }),
    ));
    let mut group = c.benchmark_group("dht_sample_infohashes_4096");
    for count in [0, 20] {
        let limits = DhtLimits {
            reply_samples: count,
            // Hold peer ages constant while allowing every iteration through admission.
            query_rates: nt_dht::QueryRates {
                sources: usize::from(HASHES) + 1,
                per_source_burst: u32::MAX,
                total_burst: u32::MAX,
                ..nt_dht::QueryRates::default()
            },
            ..DhtLimits::default()
        };
        let mut node = Dht::with_id_and_limits(ID, IP, [22; 32], start, Config::default(), limits);
        let get = krpc::encode(&Message::new(
            TX,
            query(Query::GetPeers {
                info_hash: TARGET,
                want: None,
            }),
        ));
        for index in 0..HASHES {
            let mut hash = TARGET;
            let [high, low] = index.to_be_bytes();
            hash.0[..2].copy_from_slice(&[high, low]);
            let announcer = ([10, 0, high, low], 6881).into();
            node.handle_incoming(announcer, &get, start)
                .expect("get peers token");
            let reply = node.poll_transmit(start).expect("token reply");
            let Body::Response(reply) = krpc::decode(&reply.bytes).expect("decode reply").body
            else {
                panic!("expected response");
            };
            let token = reply.token.expect("get peers token");
            let announce = krpc::encode(&Message::new(
                TX,
                Body::Query {
                    id: REMOTE,
                    method: Query::AnnouncePeer {
                        info_hash: hash,
                        implied_port: Some(true),
                        port: None,
                        token,
                    },
                },
            ));
            node.handle_incoming(announcer, &announce, start)
                .expect("announce peer");
            let reply = node.poll_transmit(start).expect("announce reply");
            assert!(matches!(
                krpc::decode(&reply.bytes).expect("decode reply").body,
                Body::Response(_)
            ));
        }
        node.handle_incoming(source, &wire, start)
            .expect("sample infohashes");
        let reply = node.poll_transmit(start).expect("sample reply");
        let Body::Response(reply) = krpc::decode(&reply.bytes).expect("decode reply").body else {
            panic!("expected response");
        };
        let sample = reply.sample.expect("sample infohashes");
        assert_eq!(sample.num, usize::from(HASHES));
        assert_eq!(sample.samples.len(), count);
        group.bench_function(BenchmarkId::from_parameter(count), |b| {
            b.iter(|| {
                node.handle_incoming(source, black_box(&wire), start)
                    .expect("sample infohashes");
                black_box(node.poll_transmit(start).expect("sample reply"));
            });
        });
    }
    group.finish();
}

fn unsolicited(c: &mut Criterion) {
    let now = Instant::now();
    let seeds = [2, 3, 4, 5, 6].map(|host| SocketAddr::from(([192, 0, 2, host], 6881)));
    let mut config = Config::default();
    config.lookup.alpha = 4;
    let mut group = c.benchmark_group("dht_unsolicited_reply");
    for operations in [0, 32] {
        let mut node = Dht::with_id(ID, IP, [22; 32], now, config);
        for _ in 0..operations {
            node.bootstrap(seeds, now).expect("bootstrap");
        }
        let pending: BTreeSet<TransactionId> = std::iter::from_fn(|| node.poll_transmit(now))
            .map(|out| {
                krpc::decode(&out.bytes)
                    .expect("bootstrap query")
                    .transaction
                    .try_into()
                    .expect("outgoing transaction ID")
            })
            .collect();
        assert_eq!(pending.len(), if operations == 0 { 0 } else { 128 });
        let tx = (0..u32::MAX)
            .map(u32::to_be_bytes)
            .find(|tx| !pending.contains(tx))
            .expect("unused transaction");
        for (payload, entries) in [("minimal", 0), ("nested", 350)] {
            // Place the transaction and message kind before the payload, as
            // peers using unsorted dictionaries can do.
            let mut wire = [&b"d1:t4:"[..], &tx, b"1:y1:r1:rd2:id20:", &REMOTE.0, b"e"].concat();
            if entries > 0 {
                wire.extend_from_slice(b"1:zl");
                for _ in 0..entries {
                    wire.extend_from_slice(b"ld1:xi1eee");
                }
                wire.push(b'e');
            }
            wire.push(b'e');
            krpc::decode(&wire).expect("valid reply");
            group.bench_with_input(
                BenchmarkId::new(payload, pending.len()),
                &wire,
                |b, wire| {
                    b.iter(|| {
                        node.handle_incoming(seeds[0], black_box(wire), now)
                            .expect("drop unsolicited reply");
                    });
                },
            );
        }
    }
    group.finish();
}

criterion_group!(
    benches,
    codec,
    routing,
    ingress,
    sample_infohashes,
    unsolicited
);
criterion_main!(benches);
