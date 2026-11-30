use super::*;
use proptest::prelude::*;
use std::net::{Ipv4Addr, Ipv6Addr};

const TX: &[u8] = b"\x00\xff\x02";
const ID: NodeId = NodeId(*b"abcdefghij0123456789");
const HASH: NodeId = NodeId(*b"0123456789abcdefghij");

#[test]
fn round_trips_queries_responses_and_errors() -> Result<(), DecodeError> {
    let v4 = ([10, 1, 2, 3], 6881).into();
    let v6 = (Ipv6Addr::LOCALHOST, 6882).into();
    for method in [
        Query::Ping,
        Query::FindNode {
            target: HASH,
            want: Some(Want {
                ipv4: true,
                ipv6: true,
            }),
        },
        Query::GetPeers {
            info_hash: HASH,
            want: None,
        },
        Query::AnnouncePeer {
            info_hash: HASH,
            port: Some(6881),
            implied_port: Some(false),
            token: b"\xfftoken",
        },
        Query::AnnouncePeer {
            info_hash: HASH,
            port: None,
            implied_port: Some(true),
            token: b"",
        },
        Query::Unknown {
            name: b"future_method",
            arguments: b"d2:id20:abcdefghij01234567896:target20:0123456789abcdefghije",
        },
    ] {
        let mut message = Message::new(TX, Body::Query { id: ID, method });
        message.version = Some(b"NT\x00\x01");
        message.read_only = Some(true);
        assert_eq!(decode(&encode(&message))?, message);
    }
    let response = Body::Response(Response {
        id: ID,
        nodes: Some(vec![NodeContact { id: HASH, addr: v4 }]),
        nodes6: Some(vec![NodeContact { id: ID, addr: v6 }]),
        values: Some(vec![v4, v6]),
        token: Some(b"token"),
        ..Response::new(ID)
    });
    for body in [
        response,
        Body::Error(ErrorResponse {
            code: 203,
            message: b"Bad token",
        }),
    ] {
        let mut message = Message::new(TX, body);
        message.observed_addr = Some(v6);
        assert_eq!(decode(&encode(&message))?, message);
    }
    Ok(())
}

#[test]
fn parses_hand_written_interoperable_packets() -> Result<(), DecodeError> {
    let ping = b"d1:t2:aa1:y1:q1:q4:ping1:ad2:id20:abcdefghij0123456789e1:v4:UT\x01\x00e";
    assert_eq!(
        decode(ping)?,
        Message {
            transaction: b"aa",
            version: Some(b"UT\x01\x00"),
            read_only: None,
            observed_addr: None,
            body: Body::Query {
                id: ID,
                method: Query::Ping
            },
        }
    );
    let reply = b"d1:rd2:id20:abcdefghij01234567895:nodes0:5:token3:abc6:valuesl6:\x01\x02\x03\x04\x1a\xe1ee1:t2:\x00\xff1:y1:re";
    let message = decode(reply)?;
    assert_eq!(message.transaction, b"\x00\xff");
    assert_eq!(
        message.body,
        Body::Response(Response {
            id: ID,
            nodes: Some(vec![]),
            nodes6: None,
            values: Some(vec![([1, 2, 3, 4], 6881).into()]),
            token: Some(b"abc"),
            ..Response::new(ID)
        })
    );
    let error = b"d1:eli204e14:Method unknowne1:t2:nn1:y1:ee";
    assert_eq!(
        decode(error)?.body,
        Body::Error(ErrorResponse {
            code: 204,
            message: b"Method unknown"
        })
    );
    Ok(())
}

#[test]
fn bep33_query_flags_round_trip_and_only_one_enables_them() -> Result<(), DecodeError> {
    let query = |method| Message::new(TX, Body::Query { id: ID, method });
    let get = query(Query::GetPeersWithFlags {
        info_hash: HASH,
        want: Some(Want {
            ipv4: true,
            ipv6: true,
        }),
        scrape: Some(true),
        noseed: Some(true),
    });
    assert_eq!(decode(&encode(&get))?, get);
    assert_eq!(
        decode(b"d1:ad2:id20:abcdefghij01234567899:info_hash20:0123456789abcdefghij6:noseedi-1e6:scrapei2ee1:q9:get_peers1:t3:\x00\xff\x021:y1:qe")?,
        query(Query::GetPeersWithFlags {
            info_hash: HASH,
            want: None,
            scrape: Some(false),
            noseed: Some(false),
        })
    );

    let seed = query(Query::AnnounceSeed {
        info_hash: HASH,
        port: None,
        implied_port: Some(true),
        token: b"token",
    });
    let mut bytes = encode(&seed);
    assert_eq!(decode(&bytes)?, seed);
    let seed_arg = bytes
        .windows(8)
        .position(|word| word == b"4:seedi1")
        .unwrap();
    bytes[seed_arg + 7] = b'2';
    assert_eq!(
        decode(&bytes)?,
        query(Query::AnnouncePeer {
            info_hash: HASH,
            port: None,
            implied_port: Some(true),
            token: b"token",
        })
    );
    Ok(())
}

#[test]
fn bep33_filters_round_trip_and_require_exact_byte_strings() -> Result<(), DecodeError> {
    let seeds = [0x55; BLOOM_BYTES];
    let peers = [0xaa; BLOOM_BYTES];
    for (bf_seeds, bf_peers) in [
        (Some(&seeds), Some(&peers)),
        (Some(&seeds), None),
        (None, Some(&peers)),
    ] {
        let message = Message::new(
            TX,
            Body::Response(Response {
                bf_seeds,
                bf_peers,
                ..Response::new(ID)
            }),
        );
        assert_eq!(decode(&encode(&message))?, message);
    }

    for key in ["BFpe", "BFsd"] {
        let invalid_lengths = [0, BLOOM_BYTES - 1, BLOOM_BYTES + 1].map(|len| {
            let mut value = Vec::new();
            encode_bytes(&mut value, &vec![0; len]);
            value
        });
        for value in invalid_lengths
            .iter()
            .map(Vec::as_slice)
            .chain([b"i1e".as_slice()])
        {
            let mut wire = format!("d1:rd4:{key}").into_bytes();
            wire.extend_from_slice(value);
            wire.extend_from_slice(b"2:id20:abcdefghij0123456789e1:t2:aa1:y1:re");
            assert_eq!(decode(&wire), Err(DecodeError::Field(key)));
        }
    }
    Ok(())
}

#[test]
fn round_trips_item_and_sample_messages() -> Result<(), DecodeError> {
    let signed = MutableFields {
        key: &[4; 32],
        seq: i64::MAX,
        signature: &[5; 64],
    };
    let mutable = MutablePut {
        signed,
        salt: Some(b"\x00salt"),
        cas: Some(0),
    };
    let v4 = NodeContact {
        id: HASH,
        addr: ([1, 2, 3, 4], 53).into(),
    };
    let v6 = NodeContact {
        id: HASH,
        addr: (Ipv6Addr::LOCALHOST, 53).into(),
    };
    for method in [
        Query::Get {
            target: HASH,
            seq: None,
        },
        Query::Get {
            target: HASH,
            seq: Some(i64::MAX),
        },
        Query::Put {
            value: Cow::Borrowed(b"i-5e"),
            token: b"t",
            mutable: None,
        },
        Query::Put {
            value: Cow::Borrowed(b"d1:al1:xi2eee"),
            token: b"t",
            mutable: Some(mutable),
        },
        Query::Put {
            value: Cow::Borrowed(b"3:foo"),
            token: b"t",
            mutable: Some(MutablePut {
                salt: None,
                cas: None,
                ..mutable
            }),
        },
        Query::SampleInfohashes { target: HASH },
    ] {
        let msg = Message::new(TX, Body::Query { id: ID, method });
        assert_round_trip(&msg)?;
    }

    for item in [
        None,
        Some(ItemResponse::Immutable(Cow::Borrowed(b"0:"))),
        Some(ItemResponse::Mutable {
            value: Cow::Borrowed(b"le"),
            signed,
        }),
        Some(ItemResponse::Sequence(99)),
    ] {
        let msg = Message::new(
            TX,
            Body::Response(Response {
                item,
                token: Some(b"token"),
                nodes: Some(vec![v4]),
                nodes6: Some(vec![v6]),
                ..Response::new(ID)
            }),
        );
        assert_round_trip(&msg)?;
    }
    assert_round_trip(&Message::new(TX, Body::Response(Response::new(ID))))?;
    for samples in [vec![], vec![ID, HASH]] {
        let msg = Message::new(
            TX,
            Body::Response(Response {
                sample: Some(Sample {
                    interval: 21600,
                    num: samples.len() + 10,
                    samples,
                }),
                nodes: Some(vec![v4]),
                nodes6: Some(vec![v6]),
                ..Response::new(ID)
            }),
        );
        assert_round_trip(&msg)?;
    }
    for code in [205, 206, 207, 301, 302] {
        assert_round_trip(&Message::new(
            TX,
            Body::Error(ErrorResponse {
                code,
                message: b"error",
            }),
        ))?;
    }
    Ok(())
}

fn assert_round_trip(msg: &Message<'_>) -> Result<(), DecodeError> {
    let wire = encode(msg);
    assert_eq!(&decode(&wire)?, msg);
    let parsed = nt_bencode::decode(&wire)?;
    let dict = required(parsed.as_dict(), "message")?;
    assert!(dict.is_sorted());
    for key in [b"a", b"r"] {
        if let Some(fields) = dict.get_dict(key) {
            assert!(fields.is_sorted());
        }
    }
    Ok(())
}

#[test]
fn rejects_partial_mutable_fields_and_malformed_samples() {
    for (args, expected) in [
        (
            b"3:seqi1e5:token1:t1:vi0e".as_slice(),
            "put mutable arguments",
        ),
        (b"1:k0:5:token1:t1:vi0e", "k"),
        (b"5:token1:t", "v"),
    ] {
        let wire = [
            &b"d1:ad2:id20:abcdefghij0123456789"[..],
            args,
            b"e1:q3:put1:t1:x1:y1:qe",
        ]
        .concat();
        assert_eq!(decode(&wire), Err(DecodeError::Field(expected)));
    }
    let short_signature =
        b"d1:ad2:id20:abcdefghij01234567893:sig1:x5:token1:t1:vi0ee1:q3:put1:t1:x1:y1:qe";
    assert_eq!(decode(short_signature), Err(DecodeError::SignatureLength));
    for (args, expected) in [
        (
            b"8:intervali21601e3:numi0e7:samples0:".as_slice(),
            "interval",
        ),
        (b"8:intervali0e3:numi-1e7:samples0:", "num"),
        (b"8:intervali0e3:numi1e7:samples1:a", "samples"),
        (
            b"8:intervali0e3:numi0e7:samples20:abcdefghij0123456789",
            "samples",
        ),
        (b"8:intervali0e3:numi0e", "samples"),
    ] {
        let wire = [
            &b"d1:rd2:id20:abcdefghij0123456789"[..],
            args,
            b"e1:t1:x1:y1:re",
        ]
        .concat();
        assert_eq!(decode(&wire), Err(DecodeError::Field(expected)));
    }
}

#[test]
fn rejects_wrong_types_bad_lengths_and_invalid_ports() {
    for (bad, error) in [
        (&b"le"[..], DecodeError::Envelope),
        (b"d1:ti1e1:y1:qe", DecodeError::Field("t")),
        (b"d1:rd2:id1:xe1:t1:a1:y1:re", DecodeError::Field("id")),
        (b"d1:rd2:id20:abcdefghij01234567896:nodes61:xe1:t1:a1:y1:re", DecodeError::CompactNode),
        (b"d1:rd2:id20:abcdefghij01234567896:valuesl2:xyee1:t1:a1:y1:re", DecodeError::CompactPeer),
        (b"d1:ad2:id20:abcdefghij01234567896:target20:0123456789abcdefghij4:want2:n6e1:q9:find_node1:t1:x1:y1:qe",
         DecodeError::Field("want")),
        (b"d1:ad2:id20:abcdefghij01234567899:info_hash20:0123456789abcdefghij4:wantl2:n4i6e2:n6ee1:q9:get_peers1:t1:x1:y1:qe",
         DecodeError::Field("want")),
        (b"d1:eli204ee1:t1:a1:y1:ee", DecodeError::Field("e")),
        (b"d1:ad2:id20:abcdefghij01234567899:info_hash20:0123456789abcdefghij4:porti65536e5:token0:e1:q13:announce_peer1:t1:a1:y1:qe",
         DecodeError::Field("port")),
    ] {
        assert_eq!(decode(bad), Err(error));
    }
    assert_eq!(
        decode(&[0; MAX_INPUT_SIZE + 1]),
        Err(DecodeError::Oversized)
    );
}

proptest! {
    #[test]
    fn compact_contacts_round_trip(id: [u8; 20], ipv4: [u8; 4], ipv6: [u8; 16], port: u16) {
        let a = (Ipv4Addr::from(ipv4), port).into();
        let b = (Ipv6Addr::from(ipv6), port).into();
        for (addr, width) in [(a, 26), (b, 38)] {
            let contact = NodeContact { id: NodeId(id), addr };
            let mut bytes = Vec::new();
            contact.encode(&mut bytes);
            prop_assert_eq!(bytes.len(), width);
            prop_assert_eq!(NodeContact::decode(&bytes), Ok(contact));
            prop_assert_eq!(decode_peer(&bytes[20..]), Ok(addr));
        }
    }

    #[test]
    fn arbitrary_input_never_panics(input in proptest::collection::vec(any::<u8>(), 0..4500)) {
        let _ = decode(&input);
        let wrapped = [
            &b"d1:ad2:id20:abcdefghij01234567895:token0:1:v"[..],
            &input,
            b"e1:q3:put1:t1:x1:y1:qe",
        ].concat();
        if let Ok(msg) = decode(&wrapped) {
            let encoded = encode(&msg);
            prop_assert_eq!(decode(&encoded), Ok(msg));
        }
    }

    #[test]
    fn ipv6_replies_round_trip(records in prop::collection::vec((any::<[u8; 20]>(), any::<[u8; 16]>(), any::<u16>()), 0..48)) {
        let nodes: Vec<_> = records.into_iter().map(|(id, ip, port)| NodeContact {
            id: NodeId(id),
            addr: SocketAddr::from((Ipv6Addr::from(ip), port)),
        }).collect();
        let mut reply = Response::new(ID);
        reply.values = Some(nodes.iter().map(|contact| contact.addr).collect());
        reply.nodes6 = Some(nodes);
        let message = Message::new(TX, Body::Response(reply));
        let encoded = encode(&message);
        prop_assert_eq!(decode(&encoded), Ok(message));
    }

    #[test]
    fn arbitrary_compact_fields_are_checked(
        nodes in prop::collection::vec(any::<u8>(), 0..=152),
        peer in prop::collection::vec(any::<u8>(), 0..=38),
    ) {
        let mut packet = b"d1:rd2:id20:abcdefghij01234567896:nodes6".to_vec();
        encode_bytes(&mut packet, &nodes);
        packet.extend_from_slice(b"6:valuesl");
        encode_bytes(&mut packet, &peer);
        packet.extend_from_slice(b"ee1:t1:x1:y1:re");
        let result = decode(&packet);
        prop_assert_eq!(result.is_ok(), nodes.len().is_multiple_of(38) && matches!(peer.len(), 6 | 18));
    }
}
