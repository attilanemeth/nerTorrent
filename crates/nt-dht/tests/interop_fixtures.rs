//! Hand-written representative datagrams, with synthetic IDs, addresses and versions.
//!
//! # Wire format sources
//!
//! - BEP 5, 32, 33, 42, 43 and 51 (https://www.bittorrent.org/beps/bep_0000.html)
//! - libtorrent's KRPC processing (also used by qBittorrent):
//!   https://github.com/arvidn/libtorrent/blob/RC_2_0/src/kademlia/node.cpp
//!   https://github.com/arvidn/libtorrent/blob/RC_2_0/src/kademlia/dht_storage.cpp
//! - The libdht framing used by Transmission:
//!   https://github.com/jech/dht/blob/master/dht.c
//! - BiglyBT/Vuze's Mainline plugin and its BEPs:
//!   https://github.com/the8472/mldht#features
//!   https://github.com/BiglySoftware/BiglyBT-plugin-mlDHT/blob/master/pom.xml
//!
//! The uTorrent case uses the public BEP 5 form and a synthetic UT version.

use std::time::Instant;

use nt_dht::{
    Config, Dht,
    krpc::{self, Body, DecodeError, Query, Want},
};
use proptest::prelude::*;

const LIBTORRENT: &[u8] = b"d1:rd2:id20:ABCDEFGHIJKLMNOPQRST1:n4:t\xffst5:nodes0:5:token4:abcd\
    6:valuesl6:\xc0\x00\x02\x01\x1a\xe1ee2:ip6:\xc6\x33\x64\x02\xca\xfe1:t2:\x00\xff1:v4:LT\x02\x01\
    1:y1:r1:xd5:extrali1e4:spameee";
const TRANSMISSION: &[u8] = b"d1:ad2:id20:ABCDEFGHIJKLMNOPQRST6:target20:12345678901234567890\
    4:wantl2:n42:n6ee1:q9:find_node1:t4:fn\x00\xfe1:v4:TR\x00\x011:y1:qe";
const UTORRENT: &[u8] = b"d1:ad2:id20:ABCDEFGHIJKLMNOPQRST12:implied_porti1e\
    9:info_hash20:123456789012345678904:porti0e5:token4:\x00\xffxy\
    e1:q13:announce_peer1:t2:\x00\x801:v4:UT\x01\x001:y1:qe";
const QBITTORRENT: &[u8] = b"d1:ad2:id20:ABCDEFGHIJKLMNOPQRST9:info_hash20:12345678901234567890\
    6:noseedi1e6:scrapei1e4:wantl2:n62:n7ee1:q9:get_peers2:roi1e1:t2:\x00\x121:v4:LT\x02\x01\
    1:y1:qe";
const BIGLYBT: &[u8] = b"d1:rd2:id20:ABCDEFGHIJKLMNOPQRST6:nodes638:\
    abcdefghijklmnopqrst\x20\x01\x0d\xb8\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01\x1a\xe1\
    6:valuesl18:\x20\x01\x0d\xb8\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x02\xc8\xd5\
    6:\xc0\x00\x02\x03\xc8\xd5ee1:t6:\x00\xffABCD1:y1:re";
const CRAWLER: &[u8] = b"d1:ad2:id20:ABCDEFGHIJKLMNOPQRST6:target20:12345678901234567890e\
    1:q17:sample_infohashes1:t12:sample\x00\xff12341:y1:qe";
const CRAWLER_REPLY: &[u8] = b"d1:rd2:id20:ABCDEFGHIJKLMNOPQRST8:intervali300e\
    5:nodes0:3:numi1e7:samples20:12345678901234567890e1:t12:sample\x00\xff12341:y1:re";
const ANNOUNCE_EXTENSIONS: &[u8] = b"d1:ad2:id20:ABCDEFGHIJKLMNOPQRST12:implied_porti1e\
    9:info_hash20:123456789012345678901:n4:name4:port4:none4:seed1:15:token4:abcd\
    e1:q13:announce_peer1:t0:1:y1:qe";
// BEP 33 specifies an integer seed flag.
const SEED_ANNOUNCE: &[u8] = b"d1:ad2:id20:ABCDEFGHIJKLMNOPQRST\
    9:info_hash20:123456789012345678904:porti6881e4:seedi1e5:token4:abcd\
    e1:q13:announce_peer1:t4:seed1:y1:qe";
const OPAQUE_ERROR: &[u8] = b"d1:eli203e3:\xff\xfe\x00e1:t1:\xff1:y1:ee";
const WRONG_OPTIONAL_TYPES: &[u8] =
    b"d1:ad2:id20:ABCDEFGHIJKLMNOPQRST9:info_hash20:12345678901234567890\
    6:noseed1:16:scrape4:true4:wantl2:n42:n6ee2:ipi0e1:q9:get_peers2:ro1:11:t3:abc1:vi1e1:y1:qe";
const IPV6_IP_ONLY: &[u8] =
    b"d2:ip16:\x20\x01\x0d\xb8\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x09\
    1:rd2:id20:ABCDEFGHIJKLMNOPQRSTe1:t0:1:y1:re";

#[test]
fn libtorrent_external_endpoint_and_binary_version() {
    let message = krpc::decode(LIBTORRENT).expect("libtorrent response");
    assert_eq!(message.transaction, b"\x00\xff");
    assert_eq!(message.version, Some(b"LT\x02\x01".as_slice()));
    assert_eq!(
        message.observed_addr,
        Some(([198, 51, 100, 2], 51966).into())
    );
    let Body::Response(reply) = message.body else {
        panic!("expected response")
    };
    assert_eq!(reply.token, Some(b"abcd".as_slice()));
    assert_eq!(reply.values, Some(vec![([192, 0, 2, 1], 6881).into()]));
}

#[test]
fn transmission_requests_both_address_families() {
    let message = krpc::decode(TRANSMISSION).expect("Transmission request");
    assert_eq!(message.transaction, b"fn\x00\xfe");
    assert!(matches!(
        message.body,
        Body::Query {
            method: Query::FindNode {
                want: Some(Want {
                    ipv4: true,
                    ipv6: true
                }),
                ..
            },
            ..
        }
    ));
}

#[test]
fn utorrent_uses_implied_port_with_explicit_zero() {
    let message = krpc::decode(UTORRENT).expect("uTorrent request");
    assert!(matches!(
        message.body,
        Body::Query {
            method: Query::AnnouncePeer {
                port: Some(0),
                implied_port: Some(true),
                ..
            },
            ..
        }
    ));
}

#[test]
fn qbittorrent_scrape_without_local_peers_returns_referrals() {
    let message = krpc::decode(QBITTORRENT).expect("qBittorrent request");
    assert_eq!(message.read_only, Some(true));
    assert!(matches!(
        message.body,
        Body::Query {
            method: Query::GetPeersWithFlags {
                want: Some(Want {
                    ipv4: false,
                    ipv6: true
                }),
                scrape: Some(true),
                noseed: Some(true),
                ..
            },
            ..
        }
    ));

    let now = Instant::now();
    let source = ([192, 0, 2, 2], 6881).into();
    let mut node = Dht::new([192, 0, 2, 1].into(), [99; 32], now, Config::default());
    node.handle_incoming(source, QBITTORRENT, now)
        .expect("scrape request");
    let reply = node.poll_transmit(now).expect("ordinary get_peers reply");
    let reply = krpc::decode(&reply.bytes).expect("reply");
    let Body::Response(reply) = reply.body else {
        panic!("expected response")
    };
    assert!(reply.nodes.is_none());
    assert_eq!(reply.nodes6, Some(Vec::new()));
    assert!(reply.token.is_some());
    assert_eq!((reply.bf_seeds, reply.bf_peers), (None, None));
    assert_eq!(node.routing().buckets().flatten().count(), 0);
}

#[test]
fn biglybt_ipv6_nodes_and_hybrid_values() {
    let message = krpc::decode(BIGLYBT).expect("mlDHT response");
    assert_eq!(message.transaction, b"\x00\xffABCD");
    let Body::Response(reply) = message.body else {
        panic!("expected response")
    };
    assert_eq!(
        reply.nodes6.expect("nodes6")[0].addr.to_string(),
        "[2001:db8::1]:6881"
    );
    let values = reply.values.expect("values");
    assert_eq!(values[0].to_string(), "[2001:db8::2]:51413");
    assert_eq!(values[1], ([192, 0, 2, 3], 51413).into());
}

#[test]
fn crawler_samples_infohashes_and_uses_long_binary_transaction() {
    let request = krpc::decode(CRAWLER).expect("sample query");
    assert_eq!(request.transaction, b"sample\x00\xff1234");
    assert!(matches!(
        request.body,
        Body::Query {
            method: Query::SampleInfohashes { .. },
            ..
        }
    ));
    let response = krpc::decode(CRAWLER_REPLY).expect("sample reply");
    assert_eq!(response.transaction, request.transaction);
    let Body::Response(reply) = response.body else {
        panic!("expected response")
    };
    let sample = reply.sample.expect("sample");
    assert_eq!(sample.interval, 300);
    assert_eq!(sample.num, 1);
    assert_eq!(sample.samples[0].0, *b"12345678901234567890");
}

#[test]
fn opaque_error_text_and_short_transaction() {
    let message = krpc::decode(OPAQUE_ERROR).expect("error");
    assert_eq!(message.transaction, b"\xff");
    let Body::Error(error) = message.body else {
        panic!("expected error")
    };
    assert_eq!(error.code, 203);
    assert_eq!(error.message, b"\xff\xfe\x00");
}

#[test]
fn ignores_wrong_optional_types_but_rejects_invalid_required_types() {
    let message = krpc::decode(WRONG_OPTIONAL_TYPES).expect("get_peers with ill-typed extensions");
    assert_eq!(message.version, None);
    assert_eq!(message.read_only, None);
    assert_eq!(message.observed_addr, None);
    assert!(matches!(
        message.body,
        Body::Query {
            method: Query::GetPeers {
                want: Some(Want {
                    ipv4: true,
                    ipv6: true
                }),
                ..
            },
            ..
        }
    ));

    let message = krpc::decode(ANNOUNCE_EXTENSIONS).expect("announce with ignored port");
    assert!(message.transaction.is_empty());
    assert!(matches!(
        message.body,
        Body::Query {
            method: Query::AnnouncePeer {
                port: None,
                implied_port: Some(true),
                ..
            },
            ..
        }
    ));

    let bad_port = b"d1:ad2:id20:ABCDEFGHIJKLMNOPQRST9:info_hash20:123456789012345678904:porti0e5:token4:abcde1:q13:announce_peer1:t0:1:y1:qe";
    assert_eq!(krpc::decode(bad_port), Err(DecodeError::Field("port")));
    let bad_transaction = b"d1:ad2:id20:ABCDEFGHIJKLMNOPQRSTe1:q4:ping1:ti0e1:y1:qe";
    assert_eq!(krpc::decode(bad_transaction), Err(DecodeError::Field("t")));
    let duplicate = b"d1:vi1e1:vi2e1:ad2:id20:ABCDEFGHIJKLMNOPQRSTe1:q4:ping1:t0:1:y1:qe";
    assert!(matches!(
        krpc::decode(duplicate),
        Err(DecodeError::Bencode(_))
    ));
}

#[test]
fn accepts_ip_only_feedback() {
    let message = krpc::decode(IPV6_IP_ONLY).expect("IP-only observation");
    assert_eq!(
        message.observed_addr.expect("observed address").to_string(),
        "[2001:db8::9]:0"
    );
}

#[test]
fn accepts_bep33_integer_seed_flag() {
    let message = krpc::decode(SEED_ANNOUNCE).expect("BEP 33 seed announce");
    assert_eq!(message.transaction, b"seed");
    assert!(matches!(
        message.body,
        Body::Query {
            method: Query::AnnounceSeed {
                port: Some(6881),
                token: b"abcd",
                ..
            },
            ..
        }
    ));
}

proptest! {
    #[test]
    fn arbitrary_datagrams_do_not_panic(bytes in prop::collection::vec(any::<u8>(), 0..=8192)) {
        let _ = krpc::decode(&bytes);
    }

    #[test]
    fn a_mutated_valid_envelope_never_panics(
        cuts in prop::collection::vec((any::<usize>(), any::<u8>()), 0..8),
    ) {
        for fixture in [LIBTORRENT, TRANSMISSION, UTORRENT, QBITTORRENT, BIGLYBT, CRAWLER, ANNOUNCE_EXTENSIONS, SEED_ANNOUNCE, OPAQUE_ERROR] {
            let mut bytes = fixture.to_vec();
            for &(offset, value) in &cuts {
                bytes[offset % fixture.len()] = value;
            }
            if let Ok(message) = krpc::decode(&bytes) {
                let encoded = krpc::encode(&message);
                prop_assert_eq!(krpc::decode(&encoded), Ok(message));
            }
        }
    }
}
