use std::net::Ipv4Addr;
use std::time::{Duration, Instant};

use proptest::prelude::*;

use super::tests::wire_addr_strategy;
use super::*;

const A: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1)), 6881);
const B: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 2)), 6881);
const C: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 3)), 6881);
const SUPPORTED: TargetStatus = TargetStatus::Connected {
    supports_holepunch: true,
};
const RELAY_CONFIG: RelayConfig = RelayConfig {
    max_initiators: 2,
    max_requests_per_window: 2,
    window: Duration::from_secs(60),
};
const TARGET_CONFIG: TargetConfig = TargetConfig {
    max_pending: 1,
    max_tracked: 2,
    dedupe_window: Duration::from_secs(10),
};

#[test]
fn relay_reports_every_bep_error_and_echoes_the_requested_endpoint() {
    let mut relay = Relay::default();
    let now = Instant::now();
    let invalid = SocketAddr::new(B.ip(), 0);
    let mapped_a = (Ipv4Addr::new(192, 0, 2, 1).to_ipv6_mapped(), A.port()).into();
    for (target, status, code) in [
        (B, TargetStatus::Invalid, ErrorCode::NoSuchPeer),
        (invalid, SUPPORTED, ErrorCode::NoSuchPeer),
        (B, TargetStatus::Disconnected, ErrorCode::NotConnected),
        (
            B,
            TargetStatus::Connected {
                supports_holepunch: false,
            },
            ErrorCode::NoSupport,
        ),
        (B, TargetStatus::SelfEndpoint, ErrorCode::NoSelf),
        (A, SUPPORTED, ErrorCode::NoSelf),
        (mapped_a, SUPPORTED, ErrorCode::NoSelf),
    ] {
        assert_eq!(
            relay.on_message(
                1,
                A,
                HolepunchMessage::Rendezvous(target),
                status,
                true,
                now
            ),
            Some(RelayDecision::Reply(HolepunchMessage::Error {
                target,
                code
            })),
        );
    }
    assert_eq!(
        relay.on_message(
            1,
            invalid,
            HolepunchMessage::Rendezvous(A),
            SUPPORTED,
            true,
            now
        ),
        Some(RelayDecision::Reply(HolepunchMessage::Error {
            target: A,
            code: ErrorCode::NoSuchPeer,
        })),
    );
}

#[test]
fn relay_rate_limits_errors_per_peer_and_expires_windows_independently() {
    let now = Instant::now();
    let deadline = now + RELAY_CONFIG.window;
    let almost = deadline - Duration::from_millis(1);
    let mut relay = Relay::with_config(RELAY_CONFIG).unwrap();
    assert_eq!(
        relay.on_message(3, A, HolepunchMessage::Connect(B), SUPPORTED, true, now),
        None,
    );
    assert_eq!(relay.tracked_initiators(), 0);
    let mut request = |peer, initiator, status, time| {
        relay.on_message(
            peer,
            initiator,
            HolepunchMessage::Rendezvous(B),
            status,
            true,
            time,
        )
    };
    for _ in 0..RELAY_CONFIG.max_requests_per_window {
        assert!(request(1, A, TargetStatus::Disconnected, now).is_some());
    }
    // The caller's peer key remains the same if the observed endpoint changes.
    assert_eq!(request(1, C, SUPPORTED, almost), None);
    for _ in 0..RELAY_CONFIG.max_requests_per_window {
        assert!(request(2, C, SUPPORTED, almost).is_some());
    }
    assert_eq!(request(3, C, SUPPORTED, almost), None);
    assert!(request(1, A, SUPPORTED, deadline).is_some());
    assert_eq!(request(2, C, SUPPORTED, deadline), None);
    assert_eq!(request(3, C, SUPPORTED, deadline), None);
    assert!(request(3, C, SUPPORTED, almost + RELAY_CONFIG.window).is_some());
    assert_eq!(relay.tracked_initiators(), RELAY_CONFIG.max_initiators);
}

#[test]
fn endpoints_reject_unusable_addresses_and_allow_caller_family_policy() {
    let v6 = ([0x2001, 0xdb8, 0, 0, 0, 0, 0, 1], 6881).into();
    for endpoint in [
        (Ipv4Addr::LOCALHOST, 0).into(),
        (Ipv4Addr::UNSPECIFIED, 6881).into(),
        (Ipv4Addr::BROADCAST, 6881).into(),
        ([224, 0, 0, 1], 6881).into(),
        ([0_u16; 8], 6881).into(),
        ([0xff02, 0, 0, 0, 0, 0, 0, 1], 6881).into(),
        (Ipv4Addr::BROADCAST.to_ipv6_mapped(), 6881).into(),
        (Ipv4Addr::UNSPECIFIED.to_ipv6_mapped(), 6881).into(),
        (Ipv4Addr::new(224, 0, 0, 1).to_ipv6_mapped(), 6881).into(),
    ] {
        assert!(!is_valid_endpoint(endpoint, None), "{endpoint}");
        assert_eq!(
            Target::default().on_message(
                HolepunchMessage::Connect(endpoint),
                false,
                None,
                Instant::now(),
            ),
            None,
        );
    }
    assert!(is_valid_endpoint(([10, 0, 0, 1], 1).into(), Some(A.ip())));
    assert!(is_valid_endpoint(v6, None));
    assert!(!is_valid_endpoint(v6, Some(A.ip())));

    let now = Instant::now();
    let mut relay = Relay::default();
    let rendezvous = HolepunchMessage::Rendezvous(v6);
    assert_eq!(
        relay.on_message(1, A, rendezvous, SUPPORTED, true, now),
        Some(RelayDecision::Reply(HolepunchMessage::Error {
            target: v6,
            code: ErrorCode::NoSuchPeer,
        })),
    );
    assert_eq!(
        relay.on_message(1, A, rendezvous, SUPPORTED, false, now),
        Some(RelayDecision::ConnectBoth {
            to_initiator: HolepunchMessage::Connect(v6),
            to_target: HolepunchMessage::Connect(A),
        }),
    );
    let mut target = Target::default();
    let connect = HolepunchMessage::Connect(v6);
    assert_eq!(target.on_message(connect, false, Some(A.ip()), now), None);
    assert_eq!(
        target.on_message(connect, false, Some(v6.ip()), now),
        Some(TargetAction::ConnectUtp(v6)),
    );
}

#[test]
fn target_dedupes_aliases_and_ignores_already_connected_peers() {
    let now = Instant::now();
    let deadline = now + TARGET_CONFIG.dedupe_window;
    let mut target = Target::with_config(TargetConfig {
        max_pending: 2,
        ..TARGET_CONFIG
    })
    .unwrap();
    let connect = HolepunchMessage::Connect(A);
    let mapped = (Ipv4Addr::new(192, 0, 2, 1).to_ipv6_mapped(), A.port()).into();
    assert_eq!(target.on_message(connect, true, None, now), None);
    assert_eq!(target.tracked_count(), 0);
    assert_eq!(
        target.on_message(connect, false, None, now),
        Some(TargetAction::ConnectUtp(A))
    );
    target.finish(mapped, now);
    assert_eq!(
        target.on_message(
            HolepunchMessage::Connect(mapped),
            false,
            Some(A.ip()),
            deadline - Duration::from_millis(1)
        ),
        None,
    );
    assert_eq!(
        target.on_message(connect, false, None, deadline),
        Some(TargetAction::ConnectUtp(A)),
    );
    assert_eq!(
        target.on_message(connect, false, None, deadline + TARGET_CONFIG.dedupe_window),
        None,
    );
    assert_eq!(target.pending_count(), 1);
}

#[test]
fn target_caps_pending_attempts_and_dedupe_history() {
    let now = Instant::now();
    let mut target = Target::with_config(TARGET_CONFIG).unwrap();
    let a = HolepunchMessage::Connect(A);
    let b = HolepunchMessage::Connect(B);
    let c = HolepunchMessage::Connect(C);
    let deadline = now + TARGET_CONFIG.dedupe_window;
    assert!(target.on_message(a, false, None, now).is_some());
    assert_eq!(target.on_message(b, false, None, now), None);
    assert_eq!(target.on_message(a, false, None, deadline), None);
    assert_eq!(target.on_message(b, false, None, deadline), None);
    assert_eq!(target.pending_count(), 1);
    target.finish(A, deadline);
    assert_eq!(target.pending_count(), 0);
    assert!(target.on_message(b, false, None, deadline).is_some());
    target.finish(B, deadline);
    assert!(target.on_message(a, false, None, deadline).is_some());
    target.finish(A, deadline);
    assert_eq!(target.on_message(c, false, None, deadline), None);
    assert_eq!(target.tracked_count(), 2);
    assert_eq!(
        target.on_message(c, false, None, deadline + TARGET_CONFIG.dedupe_window),
        Some(TargetAction::ConnectUtp(C)),
    );
    assert_eq!(target.tracked_count(), 1);
}

#[test]
fn rendezvous_gives_both_peers_immediate_utp_actions() {
    let now = Instant::now();
    let mut initiator = Holepunch::default();
    let mut relay = Relay::default();
    let mut target = Target::default();
    let Action::Send {
        relay: relay_key,
        message,
    } = initiator.start(B, 1, now).unwrap()
    else {
        panic!("initiator did not send a rendezvous");
    };
    let Some(RelayDecision::ConnectBoth {
        to_initiator,
        to_target,
    }) = relay.on_message(2, A, message, SUPPORTED, true, now)
    else {
        panic!("relay did not send two connects");
    };
    assert_eq!(to_initiator, HolepunchMessage::Connect(B));
    assert_eq!(to_target, HolepunchMessage::Connect(A));
    assert_eq!(
        initiator.on_message(relay_key, to_initiator, now),
        Some(Action::ConnectUtp(B))
    );
    assert_eq!(initiator.on_message(relay_key, to_initiator, now), None);
    assert_eq!(
        target.on_message(to_target, false, None, now),
        Some(TargetAction::ConnectUtp(A))
    );
    assert_eq!(target.on_message(to_target, false, None, now), None);
}

proptest! {
    #[test]
    fn arbitrary_role_sequences_keep_state_bounded(
        endpoints in proptest::collection::vec(wire_addr_strategy(), 4),
        events in proptest::collection::vec((any::<u8>(), 0..4_usize, 0..4_u8, 0..2000_u64), 0..256),
    ) {
        let mut relay = Relay::with_config(RELAY_CONFIG).unwrap();
        let mut target = Target::with_config(TARGET_CONFIG).unwrap();
        let mut now = Instant::now();
        for (flags, endpoint, peer, millis) in events {
            now += Duration::from_millis(millis);
            let endpoint = endpoints[endpoint];
            let message = match flags & 3 {
                0 => HolepunchMessage::Rendezvous(endpoint),
                1 | 2 => HolepunchMessage::Connect(endpoint),
                _ => HolepunchMessage::Error { target: endpoint, code: ErrorCode::NoSupport },
            };
            let status = match (flags >> 2) & 3 {
                0 => TargetStatus::Invalid,
                1 => TargetStatus::SelfEndpoint,
                2 => TargetStatus::Disconnected,
                _ => TargetStatus::Connected { supports_holepunch: flags & 16 != 0 },
            };
            let strict = flags & 32 != 0;
            let connected = flags & 64 != 0;
            let decision = relay.on_message(peer, A, message, status, strict, now);
            let pending_before = target.pending_count();
            let action = target.on_message(message, connected, strict.then_some(A.ip()), now);
            if !matches!(message, HolepunchMessage::Rendezvous(_)) {
                prop_assert_eq!(decision, None);
            }
            if connected || !matches!(message, HolepunchMessage::Connect(_)) {
                prop_assert_eq!(action, None);
            }
            prop_assert_eq!(target.pending_count(), pending_before + usize::from(action.is_some()));
            if flags & 128 != 0 {
                target.finish(endpoint, now);
            }
            prop_assert!(relay.tracked_initiators() <= RELAY_CONFIG.max_initiators);
            prop_assert!(target.pending_count() <= TARGET_CONFIG.max_pending);
            prop_assert!(target.pending_count() <= target.tracked_count());
            prop_assert!(target.tracked_count() <= TARGET_CONFIG.max_tracked);
        }
    }
}
