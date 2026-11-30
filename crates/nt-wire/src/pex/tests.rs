use std::collections::HashSet;
use std::net::SocketAddrV6;

use proptest::prelude::*;

use super::*;

fn v4(port: u16) -> SocketAddr {
    SocketAddr::from(([1, 2, 3, 4], port))
}

fn v6(port: u16) -> SocketAddr {
    SocketAddr::from((Ipv6Addr::LOCALHOST, port))
}

fn peer(addr: SocketAddr, flags: u8) -> PexPeer {
    PexPeer {
        addr,
        flags: PeerFlags::from_bits(flags),
    }
}

#[test]
fn compact_message_vector_and_flags() {
    let raw = b"d5:added6:\x01\x02\x03\x04\x1a\xe17:added.f1:\x1f\
6:added618:\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01\x1a\xe2\
8:added6.f1:\x84\
7:dropped6:\x01\x02\x03\x04\x1a\xe3\
8:dropped618:\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01\x1a\xe4e";
    let message = PexMessage::decode(raw).unwrap();

    assert_eq!(message.added, [peer(v4(6881), 0x1f), peer(v6(6882), 0x84)]);
    assert_eq!(message.dropped, [v4(6883), v6(6884)]);
    for (flag, bit) in [
        (PeerFlags::PREFERS_ENCRYPTION, 0x01),
        (PeerFlags::SEED, 0x02),
        (PeerFlags::UTP, 0x04),
        (PeerFlags::HOLEPUNCH, 0x08),
        (PeerFlags::REACHABLE, 0x10),
    ] {
        assert_eq!(flag.bits(), bit);
        assert!(message.added[0].flags.contains(flag));
    }
    assert!(message.added[1].flags.contains(PeerFlags::UTP));
    assert!(!message.added[1].flags.contains(PeerFlags::REACHABLE));
    assert_eq!(message.encode(), raw);
}

#[test]
fn pex_payload_and_contact_budgets() {
    for len in [MAX_PAYLOAD_LEN - 1, MAX_PAYLOAD_LEN, MAX_PAYLOAD_LEN + 1] {
        let mut payload = b"d5:added0:1:x".to_vec();
        let padding = vec![0; len - payload.len() - 6];
        encode_bytes(&mut payload, &padding);
        payload.push(b'e');
        assert_eq!(payload.len(), len);
        assert_eq!(PexMessage::decode(&payload).is_ok(), len <= MAX_PAYLOAD_LEN);
    }
    for count in [MAX_CONTACTS - 1, MAX_CONTACTS, MAX_CONTACTS + 1] {
        let mut payload = vec![b'd'];
        for (key, width) in [
            (b"added".as_slice(), 6),
            (b"added6", 18),
            (b"dropped", 6),
            (b"dropped6", 18),
        ] {
            let half = if width == 6 {
                count / 2
            } else {
                count.div_ceil(2)
            };
            encode_bytes(&mut payload, key);
            encode_bytes(&mut payload, &vec![0; width * half]);
        }
        payload.push(b'e');
        let parsed = PexMessage::decode(&payload).unwrap();
        assert_eq!(parsed.added.len(), count.min(MAX_CONTACTS));
        assert_eq!(parsed.dropped.len(), count.min(MAX_CONTACTS));
    }
}

#[test]
fn tolerates_unknown_keys_missing_flags_and_empty_lists() {
    let message = PexMessage::decode(b"d1:xi9e5:added6:\x01\x02\x03\x04\x1a\xe1e").unwrap();
    assert_eq!(message.added, [peer(v4(6881), 0)]);
    assert!(message.dropped.is_empty());
    let empty = PexMessage::default();
    assert_eq!(empty.encode(), b"d5:added0:e");
    assert_eq!(PexMessage::decode(&empty.encode()), Ok(empty));
}

#[test]
fn rejects_malformed_contacts_or_flags() {
    for (raw, key) in [
        (b"d5:added5:abcdee".as_slice(), "added"),
        (b"d6:added61:ae", "added6"),
        (b"d7:dropped1:ae", "dropped"),
        (b"d8:dropped6i0ee", "dropped6"),
        (b"d5:added6:abcdef7:added.f0:e", "added.f"),
        (b"d6:added60:8:added6.f1:ae", "added6.f"),
        (b"d5:added0:7:added.fi0ee", "added.f"),
    ] {
        assert_eq!(PexMessage::decode(raw), Err(PexError::InvalidField(key)));
    }
    assert_eq!(PexMessage::decode(b"de"), Err(PexError::MissingContacts));
    assert_eq!(PexMessage::decode(b"le"), Err(PexError::NotDictionary));
    assert!(PexMessage::decode(b"d5:added0:ex").is_err());
}

#[test]
fn caps_are_combined_across_address_families() {
    let added: Vec<_> = (1..=30)
        .map(|port| peer(v4(port), 1))
        .chain((1..=30).map(|port| peer(v6(port), 2)))
        .collect();
    let dropped: Vec<_> = (31..=60).map(v4).chain((31..=60).map(v6)).collect();
    let message = PexMessage { added, dropped };
    let expected = PexMessage {
        added: message.added[..MAX_CONTACTS].to_vec(),
        dropped: message.dropped[..MAX_CONTACTS].to_vec(),
    };

    // Build oversized lists independently of the production encoder.
    let mut out = vec![b'd'];
    for (key, bytes) in [
        (
            b"added".as_slice(),
            (1..=30).flat_map(|port| [1, 2, 3, 4, 0, port]).collect(),
        ),
        (b"added.f", vec![1; 30]),
        (
            b"added6",
            (1..=30)
                .flat_map(|port| [Ipv6Addr::LOCALHOST.octets().as_slice(), &[0, port]].concat())
                .collect(),
        ),
        (b"added6.f", vec![2; 30]),
        (
            b"dropped",
            (31..=60).flat_map(|port| [1, 2, 3, 4, 0, port]).collect(),
        ),
        (
            b"dropped6",
            (31..=60)
                .flat_map(|port| [Ipv6Addr::LOCALHOST.octets().as_slice(), &[0, port]].concat())
                .collect(),
        ),
    ] {
        encode_bytes(&mut out, key);
        encode_bytes(&mut out, &bytes);
    }
    out.push(b'e');
    assert_eq!(PexMessage::decode(&out), Ok(expected.clone()));
    assert_eq!(PexMessage::decode(&message.encode()), Ok(expected));
}

#[test]
fn encoder_elides_duplicates_and_conflicts() {
    let addr = v6(1);
    let scoped = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 1, 2, 3).into();
    let message = PexMessage {
        added: vec![peer(scoped, 1), peer(addr, 2)],
        dropped: vec![addr, scoped, v4(1), v4(1)],
    };
    assert_eq!(
        PexMessage::decode(&message.encode()).unwrap(),
        PexMessage {
            added: vec![peer(addr, 1)],
            dropped: vec![v4(1)],
        }
    );
}

#[test]
fn diffs_skip_remote_and_respect_send_interval() {
    let remote = peer(v4(1), 0);
    let first = peer(v4(2), 1);
    let second = peer(v6(1), 2);
    let now = Instant::now();
    let mut state = PexState::new(remote.addr);

    assert_eq!(state.next_message([remote], now), None);
    assert_eq!(
        state.next_message([remote, first], now),
        Some(PexMessage {
            added: vec![first],
            dropped: vec![]
        })
    );
    assert_eq!(
        state.next_message([remote, second], now + Duration::from_secs(59)),
        None
    );
    let next = now + MIN_SEND_INTERVAL;
    assert_eq!(
        state.next_message([remote, second, second], next),
        Some(PexMessage {
            added: vec![second],
            dropped: vec![first.addr]
        })
    );
    let next = next + MIN_SEND_INTERVAL;
    assert_eq!(state.next_message([remote, second], next), None);
    assert_eq!(
        state.next_message([remote], next),
        Some(PexMessage {
            added: vec![],
            dropped: vec![second.addr]
        })
    );
}

#[test]
fn unsent_additions_and_drops_carry_forward() {
    let now = Instant::now();
    let mut state = PexState::new(v4(0));
    let peers: Vec<_> = (1..=75).map(|port| peer(v4(port), 0)).collect();
    let first = state.next_message(peers.iter().copied(), now).unwrap();
    let second = state
        .next_message(peers.iter().copied(), now + MIN_SEND_INTERVAL)
        .unwrap();
    assert_eq!(first.added.len(), 50);
    assert_eq!(second.added.len(), 25);
    assert!(first.dropped.is_empty() && second.dropped.is_empty());
    assert_eq!(
        first
            .added
            .iter()
            .chain(&second.added)
            .map(|peer| peer.addr)
            .collect::<HashSet<_>>(),
        peers.iter().map(|peer| peer.addr).collect()
    );
    let third = state.next_message([], now + MIN_SEND_INTERVAL * 2).unwrap();
    let fourth = state.next_message([], now + MIN_SEND_INTERVAL * 3).unwrap();
    assert!(third.added.is_empty() && fourth.added.is_empty());
    assert_eq!(third.dropped.len(), 50);
    assert_eq!(fourth.dropped.len(), 25);
    assert_eq!(
        third
            .dropped
            .into_iter()
            .chain(fourth.dropped)
            .collect::<HashSet<_>>(),
        peers.iter().map(|peer| peer.addr).collect()
    );
    assert_eq!(state.next_message([], now + MIN_SEND_INTERVAL * 4), None);
}

#[test]
fn scheduler_candidates_are_filtered_and_bounded() {
    let remote = v4(1);
    let state = PexState::new(remote);
    let message = PexMessage {
        added: vec![
            peer(remote, 1),
            peer(v4(2), 2),
            peer(v4(3), 3),
            peer(v6(1), 4),
        ],
        dropped: vec![v6(2)],
    };
    assert_eq!(
        state.on_message(&message.encode()).unwrap(),
        [peer(v4(2), 2), peer(v6(1), 4)]
    );
    let big = PexMessage {
        added: (1..=60)
            .map(|octet| peer(SocketAddr::from(([3, 4, 5, octet], 6881)), 1))
            .collect(),
        dropped: vec![],
    };
    assert_eq!(state.on_message(&big.encode()).unwrap().len(), MAX_CONTACTS);
}

fn address() -> impl Strategy<Value = SocketAddr> {
    prop_oneof![
        (any::<u32>(), any::<u16>())
            .prop_map(|(ip, port)| SocketAddr::from((Ipv4Addr::from(ip), port))),
        (any::<u128>(), any::<u16>())
            .prop_map(|(ip, port)| SocketAddr::from((Ipv6Addr::from(ip), port))),
    ]
}

proptest! {
    #[test]
    fn decode_never_panics(raw in proptest::collection::vec(any::<u8>(), 0..2048)) {
        let _ = PexMessage::decode(&raw);
    }

    #[test]
    fn round_trip(
        added in proptest::collection::vec((address(), any::<u8>()), 0..=MAX_CONTACTS),
        dropped in proptest::collection::vec(address(), 0..=MAX_CONTACTS),
    ) {
        let mut added_addrs = HashSet::new();
        let mut dropped_addrs = HashSet::new();
        let mut message = PexMessage {
            added: added.into_iter().filter(|(addr, _)| added_addrs.insert(*addr))
                .map(|(addr, flags)| peer(addr, flags)).collect(),
            dropped: dropped.into_iter()
                .filter(|addr| !added_addrs.contains(addr) && dropped_addrs.insert(*addr)).collect(),
        };
        message.added.sort_by_key(|peer| peer.addr.is_ipv6());
        message.dropped.sort_by_key(SocketAddr::is_ipv6);
        prop_assert_eq!(PexMessage::decode(&message.encode()), Ok(message));
    }
}
