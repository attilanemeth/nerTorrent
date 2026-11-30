#![allow(clippy::unwrap_used)]

use std::net::SocketAddrV6;
use std::time::{Duration, Instant};

use proptest::prelude::*;

use super::*;

const V4: [u8; 12] = [0, 0, 192, 0, 2, 10, 0x1a, 0xe1, 0, 0, 0, 0];
const V6: [u8; 24] = [
    0, 1, 0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xca, 0xfe, 0x1a, 0xe1, 0, 0, 0, 0,
];
const ERROR_CODES: [ErrorCode; 4] = [
    ErrorCode::NoSuchPeer,
    ErrorCode::NotConnected,
    ErrorCode::NoSupport,
    ErrorCode::NoSelf,
];

fn ipv4() -> SocketAddr {
    ([192, 0, 2, 10], 6881).into()
}

fn ipv6() -> SocketAddr {
    ([0x2001, 0xdb8, 0, 0, 0, 0, 0, 0xcafe], 6881).into()
}

#[test]
fn exact_wire_vectors() {
    for (wire, addr) in [(V4.as_slice(), ipv4()), (V6.as_slice(), ipv6())] {
        let mut cases = vec![
            (0, 0, HolepunchMessage::Rendezvous(addr)),
            (1, 0, HolepunchMessage::Connect(addr)),
        ];
        for (code, wire_code) in ERROR_CODES.into_iter().zip(1..=4) {
            cases.push((2, wire_code, HolepunchMessage::Error { target: addr, code }));
        }
        for (kind, wire_code, message) in cases {
            let mut expected = wire.to_vec();
            expected[0] = kind;
            expected[wire.len() - 1] = wire_code;
            assert_eq!(HolepunchMessage::decode(&expected), Ok(message));

            let mut output = BytesMut::from(&b"prefix"[..]);
            message.encode(&mut output);
            assert_eq!(&output[..6], b"prefix");
            assert_eq!(&output[6..], expected);
        }
    }
}

#[test]
fn rejects_missing_and_trailing_bytes() {
    for wire in [V4.as_slice(), V6.as_slice()] {
        for kind in 0..=2 {
            let mut payload = wire.to_vec();
            payload[0] = kind;
            payload[wire.len() - 1] = u8::from(kind == 2);
            for len in 0..wire.len() {
                if kind != 2 && len == wire.len() - 4 {
                    // libtorrent-style payload without the error code.
                    assert!(HolepunchMessage::decode(&payload[..len]).is_ok());
                    continue;
                }
                let expected = if len < 2 {
                    DecodeError::MissingHeader
                } else {
                    DecodeError::InvalidLength {
                        expected: wire.len(),
                        actual: len,
                    }
                };
                assert_eq!(HolepunchMessage::decode(&payload[..len]), Err(expected));
            }
            payload.push(0);
            assert_eq!(
                HolepunchMessage::decode(&payload),
                Err(DecodeError::InvalidLength {
                    expected: wire.len(),
                    actual: wire.len() + 1,
                })
            );
        }
    }
}

#[test]
fn rejects_unknown_discriminators_and_bad_codes() {
    let mut payload = V4;
    payload[0] = 255;
    assert_eq!(
        HolepunchMessage::decode(&payload),
        Err(DecodeError::UnknownMessageType(255))
    );
    payload[0] = 0;
    payload[1] = 2;
    assert_eq!(
        HolepunchMessage::decode(&payload),
        Err(DecodeError::UnknownAddressType(2))
    );
    // A nonzero code on rendezvous / connect is ignored, as libtorrent does.
    for (kind, code) in [(0, 1_u32), (1, 4)] {
        payload = V4;
        payload[0] = kind;
        payload[8..].copy_from_slice(&code.to_be_bytes());
        assert!(HolepunchMessage::decode(&payload).is_ok());
    }
    for (kind, code) in [(2, 0_u32), (2, 5), (2, 0x01020304)] {
        payload = V4;
        payload[0] = kind;
        payload[8..].copy_from_slice(&code.to_be_bytes());
        assert_eq!(
            HolepunchMessage::decode(&payload),
            Err(DecodeError::InvalidErrorCode(code))
        );
    }
}

#[test]
fn relay_decision_table() {
    let initiator = ipv4();
    let target = ipv6();
    let supported = TargetStatus::Connected {
        supports_holepunch: true,
    };
    for (target, status, code) in [
        (target, TargetStatus::Invalid, ErrorCode::NoSuchPeer),
        (target, TargetStatus::Disconnected, ErrorCode::NotConnected),
        (
            target,
            TargetStatus::Connected {
                supports_holepunch: false,
            },
            ErrorCode::NoSupport,
        ),
        (target, TargetStatus::SelfEndpoint, ErrorCode::NoSelf),
        (initiator, supported, ErrorCode::NoSelf),
    ] {
        assert_eq!(
            relay_rendezvous(initiator, target, status),
            RelayDecision::Reply(HolepunchMessage::Error { target, code })
        );
    }
    assert_eq!(
        relay_rendezvous(initiator, target, supported),
        RelayDecision::ConnectBoth {
            to_initiator: HolepunchMessage::Connect(target),
            to_target: HolepunchMessage::Connect(initiator),
        }
    );
}

const CONFIG: HolepunchConfig = HolepunchConfig {
    max_pending: 2,
    max_tracked: 3,
    response_timeout: Duration::from_secs(5),
    failure_backoff: Duration::from_secs(20),
};
const RELAY: u32 = 1;
const OTHER_RELAY: u32 = 2;

#[test]
fn connects_only_for_a_matching_live_request() {
    let now = Instant::now();
    let mut state = Holepunch::new();
    let target = ipv6();
    let connect = HolepunchMessage::Connect(target);
    assert_eq!(state.on_message(RELAY, connect, now), None);
    assert_eq!(
        state.start(target, RELAY, now),
        Ok(Action::Send {
            relay: RELAY,
            message: HolepunchMessage::Rendezvous(target),
        })
    );
    assert_eq!(
        state.start(target, OTHER_RELAY, now),
        Err(StartError::AlreadyPending)
    );
    assert_eq!(state.on_message(OTHER_RELAY, connect, now), None);
    assert_eq!(
        state.on_message(RELAY, HolepunchMessage::Connect(ipv4()), now),
        None
    );
    assert_eq!(
        state.on_message(RELAY, HolepunchMessage::Rendezvous(target), now),
        None
    );
    assert_eq!(
        state.on_message(RELAY, connect, now),
        Some(Action::ConnectUtp(target))
    );
    assert_eq!(state.on_message(RELAY, connect, now), None);
    assert!(state.start(target, OTHER_RELAY, now).is_ok());
}

#[test]
fn matches_ipv6_requests_without_local_scope_or_flow() {
    let now = Instant::now();
    let mut state = Holepunch::new();
    let target = ipv6();
    let SocketAddr::V6(v6) = target else {
        unreachable!();
    };
    let local = SocketAddrV6::new(*v6.ip(), v6.port(), 42, 8).into();
    assert_eq!(
        state.start(local, RELAY, now),
        Ok(Action::Send {
            relay: RELAY,
            message: HolepunchMessage::Rendezvous(target),
        })
    );
    assert_eq!(
        state.on_message(RELAY, HolepunchMessage::Connect(target), now),
        Some(Action::ConnectUtp(target))
    );
}

#[test]
fn relay_errors_are_reported_and_backoff_applies_across_relays() {
    let now = Instant::now();
    let target = ipv4();
    for code in ERROR_CODES {
        let mut state = Holepunch::with_config(CONFIG).unwrap();
        state.start(target, RELAY, now).unwrap();
        let error = HolepunchMessage::Error { target, code };
        assert_eq!(state.on_message(OTHER_RELAY, error, now), None);
        assert_eq!(
            state.on_message(RELAY, error, now),
            Some(Action::Failed {
                target,
                reason: Failure::Relay(code),
            })
        );
        assert_eq!(state.on_message(RELAY, error, now), None);
        let last_blocked = now + CONFIG.failure_backoff - Duration::from_millis(1);
        assert_eq!(
            state.start(target, OTHER_RELAY, last_blocked),
            Err(StartError::Backoff)
        );
        assert!(
            state
                .start(target, OTHER_RELAY, now + CONFIG.failure_backoff)
                .is_ok()
        );
    }
}

#[test]
fn timeouts_and_late_replies_fail_once() {
    let now = Instant::now();
    let deadline = now + CONFIG.response_timeout;
    let mut state = Holepunch::with_config(CONFIG).unwrap();
    let target = ipv4();
    let other = ipv6();
    state.start(target, RELAY, now).unwrap();
    state.start(other, RELAY, now).unwrap();
    assert!(state.tick(deadline - Duration::from_millis(1)).is_empty());
    assert_eq!(
        state.on_message(RELAY, HolepunchMessage::Connect(other), deadline),
        Some(Action::Failed {
            target: other,
            reason: Failure::TimedOut,
        })
    );
    assert_eq!(
        state.tick(deadline),
        [Action::Failed {
            target,
            reason: Failure::TimedOut,
        }]
    );
    assert_eq!(
        state.on_message(RELAY, HolepunchMessage::Connect(target), deadline),
        None
    );
    assert!(state.tick(deadline).is_empty());
    assert_eq!(
        state.start(target, RELAY, deadline),
        Err(StartError::Backoff)
    );
    assert!(
        state
            .start(target, RELAY, deadline + CONFIG.failure_backoff)
            .is_ok()
    );
}

#[test]
fn bounds_pending_and_backoff_without_forgetting_failures() {
    let now = Instant::now();
    let mut state = Holepunch::with_config(CONFIG).unwrap();
    let (a, b, c, d) = (
        ipv4(),
        ipv6(),
        ([192, 0, 2, 11], 6881).into(),
        ([192, 0, 2, 12], 6881).into(),
    );
    state.start(a, RELAY, now).unwrap();
    state.start(b, RELAY, now).unwrap();
    assert_eq!(state.start(c, RELAY, now), Err(StartError::AtCapacity));

    let deadline = now + CONFIG.response_timeout;
    assert_eq!(state.tick(deadline).len(), 2);
    state.start(c, RELAY, deadline).unwrap();
    assert_eq!(state.start(d, RELAY, deadline), Err(StartError::AtCapacity));

    let second_deadline = deadline + CONFIG.response_timeout;
    assert_eq!(state.tick(second_deadline).len(), 1);
    for target in [a, b, c] {
        assert_eq!(
            state.start(target, RELAY, second_deadline),
            Err(StartError::Backoff)
        );
    }
    assert_eq!(
        state.start(d, RELAY, second_deadline),
        Err(StartError::AtCapacity)
    );
    assert!(
        state
            .start(d, RELAY, deadline + CONFIG.failure_backoff)
            .is_ok()
    );
}

#[test]
fn rejects_invalid_config() {
    for config in [
        HolepunchConfig {
            max_pending: 0,
            ..CONFIG
        },
        HolepunchConfig {
            max_tracked: 1,
            ..CONFIG
        },
        HolepunchConfig {
            response_timeout: Duration::ZERO,
            ..CONFIG
        },
        HolepunchConfig {
            failure_backoff: Duration::ZERO,
            ..CONFIG
        },
    ] {
        assert!(Holepunch::<u32>::with_config(config).is_none());
    }
}

pub(super) fn wire_addr_strategy() -> impl Strategy<Value = SocketAddr> {
    prop_oneof![
        any::<([u8; 4], u16)>().prop_map(SocketAddr::from),
        any::<([u8; 16], u16)>().prop_map(SocketAddr::from),
    ]
}

proptest! {
    #[test]
    fn arbitrary_payload_never_panics(payload in proptest::collection::vec(any::<u8>(), 0..128)) {
        if let Ok(decoded) = HolepunchMessage::decode(&payload) {
            let mut output = BytesMut::new();
            decoded.encode(&mut output);
            prop_assert_eq!(HolepunchMessage::decode(&output), Ok(decoded));
        }
    }

    #[test]
    fn generated_messages_round_trip(
        addr in wire_addr_strategy(),
        code in proptest::sample::select(ERROR_CODES.as_slice()),
    ) {
        for message in [
            HolepunchMessage::Rendezvous(addr),
            HolepunchMessage::Connect(addr),
            HolepunchMessage::Error { target: addr, code },
        ] {
            let mut output = BytesMut::new();
            message.encode(&mut output);
            prop_assert_eq!(HolepunchMessage::decode(&output), Ok(message));
        }
    }
}
