use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::{Duration, Instant};

use nt_portmap::Protocol::{Tcp, Udp};
use nt_portmap::mapper::{Action, Event, Failure, Mapper, Mapping, RequestId, Via};
use nt_portmap::{natpmp, pcp, upnp};

const GATEWAY: SocketAddr = SocketAddr::V4(SocketAddrV4::new(
    Ipv4Addr::new(192, 168, 1, 1),
    natpmp::PORT,
));
const CLIENT: IpAddr = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10));
const WAN: IpAddr = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 2));
const OPTIONS: Mapping = Mapping {
    proto: Tcp,
    internal_port: 6881,
    external_port: 6882,
    lifetime: 120,
    nonce: [42; 12],
};
const SSDP_SOURCE: SocketAddr =
    SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 168, 1, 1), 1900));
const SSDP: &[u8] = b"HTTP/1.1 200 OK\r\nLocation: http://192.168.1.1:5000/router/igd.xml\r\n\
    ST: urn:schemas-upnp-org:device:InternetGatewayDevice:1\r\n\
    USN: uuid:router::urn:schemas-upnp-org:device:InternetGatewayDevice:1\r\n\r\n";
const WANIP: &[u8] = include_bytes!("fixtures/wanip-v1.xml");

struct Clock(Instant);

impl Clock {
    fn new() -> Self {
        Self(Instant::now())
    }

    fn elapsed(&self, millis: u64) -> Instant {
        self.0 + Duration::from_millis(millis)
    }
}

fn actions(mapper: &mut Mapper) -> Vec<Action> {
    std::iter::from_fn(|| mapper.poll_action()).collect()
}

fn events(mapper: &mut Mapper) -> Vec<Event> {
    std::iter::from_fn(|| mapper.poll_event()).collect()
}

fn mapped(proto: nt_portmap::Protocol, port: u16, via: Via) -> Event {
    Event::Mapped {
        proto,
        internal_port: 6881,
        external_addr: SocketAddr::new(WAN, port),
        via,
    }
}

fn udp(dest: SocketAddr, bytes: impl Into<Vec<u8>>) -> Action {
    Action::SendUdp {
        dest,
        bytes: bytes.into(),
    }
}

fn http(mapper: &mut Mapper, expected: &str) -> (RequestId, String) {
    let (id, url, peer, bytes) = actions(mapper)
        .into_iter()
        .find_map(|action| match action {
            Action::HttpRequest {
                request_id,
                url,
                peer,
                bytes,
            } => Some((request_id, url, peer, bytes)),
            _ => None,
        })
        .expect("expected a pending HTTP request");
    let bytes = String::from_utf8(bytes).expect("HTTP request must be UTF-8");
    assert!(bytes.contains(expected), "{bytes}");
    assert_eq!(peer, SSDP_SOURCE.ip());
    assert_eq!(url.host_str(), Some("192.168.1.1"));
    (id, bytes)
}

fn soap_http(body: &str, status: u16) -> Vec<u8> {
    let body = format!(
        r#"<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"><s:Body>{body}</s:Body></s:Envelope>"#
    );
    format!(
        "HTTP/1.1 {status} Response\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

fn address_reply(ip: IpAddr) -> Vec<u8> {
    soap_http(
        &format!(
            r#"<u:GetExternalIPAddressResponse xmlns:u="urn:schemas-upnp-org:service:WANIPConnection:1">
        <NewExternalIPAddress>{ip}</NewExternalIPAddress></u:GetExternalIPAddressResponse>"#,
        ),
        200,
    )
}

fn add_success() -> Vec<u8> {
    soap_http(
        r#"<u:AddPortMappingResponse xmlns:u="urn:schemas-upnp-org:service:WANIPConnection:1"/>"#,
        200,
    )
}

fn nat_address(last: u8) -> [u8; 12] {
    [0, 128, 0, 0, 0, 0, 0, 12, 203, 0, 113, last]
}

#[test]
fn natpmp_success_half_lease_renewal_external_address_change_and_shutdown() {
    let time = Clock::new();
    let mut mapper = Mapper::new(GATEWAY, CLIENT, [OPTIONS], time.0).unwrap();

    let initial = actions(&mut mapper);
    assert!(initial.contains(&udp(GATEWAY, [0, 0])));
    assert!(initial.iter().any(|action| matches!(action, Action::SendUdp { dest, bytes } if *dest == GATEWAY && bytes.starts_with(&[2, 1]))));
    assert_eq!(initial.iter().filter(|action| matches!(action, Action::SendUdp { dest, .. } if *dest == upnp::SSDP_DEST.into())).count(), 5);

    mapper.handle_udp(GATEWAY, &nat_address(2), time.0);
    mapper.handle_udp(GATEWAY, &[0, 0, 0, 1, 0, 0, 0, 12], time.0);
    assert_eq!(
        actions(&mut mapper),
        [udp(
            GATEWAY,
            [0, 2, 0, 0, 0x1a, 0xe1, 0x1a, 0xe2, 0, 0, 0, 120]
        )]
    );

    let reply = [
        0, 130, 0, 0, 0, 0, 0, 12, 0x1a, 0xe1, 0x23, 0x28, 0, 0, 0, 3,
    ];
    mapper.handle_udp(SSDP_SOURCE, &reply, time.0);
    assert!(!events(&mut mapper).contains(&mapped(Tcp, 9000, Via::NatPmp)));
    mapper.handle_udp(GATEWAY, &reply, time.0);
    assert!(events(&mut mapper).contains(&mapped(Tcp, 9000, Via::NatPmp)));

    assert_eq!(mapper.poll_timeout(), Some(time.elapsed(1500)));
    mapper.handle_timeout(time.elapsed(1499));
    assert!(actions(&mut mapper).is_empty());
    mapper.handle_timeout(time.elapsed(1500));
    assert_eq!(
        actions(&mut mapper),
        [udp(
            GATEWAY,
            [0, 2, 0, 0, 0x1a, 0xe1, 0x23, 0x28, 0, 0, 0, 120]
        )]
    );
    mapper.handle_udp(GATEWAY, &reply, time.elapsed(1500));
    assert!(events(&mut mapper).is_empty());

    let current = Ipv4Addr::new(203, 0, 113, 3).into();
    mapper.handle_udp(GATEWAY, &nat_address(3), time.elapsed(1501));
    assert!(events(&mut mapper).contains(&Event::ExternalIpChanged {
        via: Via::NatPmp,
        mapping: None,
        previous: Some(WAN),
        current,
    }));

    mapper.shutdown();
    mapper.shutdown();
    assert_eq!(
        actions(&mut mapper),
        [udp(GATEWAY, [0, 2, 0, 0, 0x1a, 0xe1, 0, 0, 0, 0, 0, 0])]
    );
    assert_eq!(mapper.poll_timeout(), None);
}

fn discover_upnp(mapper: &mut Mapper, time: &Clock) {
    assert!(!actions(mapper).is_empty());
    mapper.handle_udp(SSDP_SOURCE, SSDP, time.0);
    let (description, _) = http(mapper, "GET /router/igd.xml HTTP/1.1");
    mapper.handle_http_body(description, 200, WANIP, time.0);
    let (address, _) = http(mapper, "#GetExternalIPAddress");
    mapper.handle_http_response(address, &address_reply(WAN), time.0);
    assert!(actions(mapper).is_empty());
    mapper.handle_timeout(time.elapsed(2000));
}

#[test]
fn upnp_fallback_permanent_lease_and_shutdown() {
    let time = Clock::new();
    let mut mapper = Mapper::new(GATEWAY, CLIENT, [OPTIONS], time.0).unwrap();
    discover_upnp(&mut mapper, &time);

    let (add, _) = http(&mut mapper, "<NewLeaseDuration>120</NewLeaseDuration>");
    let only_permanent = soap_http(
        r#"<s:Fault><faultcode>s:Client</faultcode><faultstring>UPnPError</faultstring><detail><UPnPError xmlns="urn:schemas-upnp-org:control-1-0"><errorCode>725</errorCode></UPnPError></detail></s:Fault>"#,
        500,
    );
    mapper.handle_http_response(add, &only_permanent, time.elapsed(2000));
    let (permanent, _) = http(&mut mapper, "<NewLeaseDuration>0</NewLeaseDuration>");
    assert_ne!(add, permanent);
    mapper.handle_http_response(add, &add_success(), time.elapsed(2000));
    assert!(!events(&mut mapper).contains(&mapped(Tcp, OPTIONS.external_port, Via::Upnp)));
    mapper.handle_http_response(permanent, &add_success(), time.elapsed(2000));
    assert!(events(&mut mapper).contains(&mapped(Tcp, OPTIONS.external_port, Via::Upnp)));

    mapper.handle_timeout(time.elapsed(62_000));
    let (refresh, _) = http(&mut mapper, "#GetExternalIPAddress");
    let changed = Ipv4Addr::new(203, 0, 113, 3).into();
    mapper.handle_http_response(refresh, &address_reply(changed), time.elapsed(62_000));
    assert!(events(&mut mapper).contains(&Event::ExternalIpChanged {
        via: Via::Upnp,
        mapping: None,
        previous: Some(WAN),
        current: changed,
    }));

    mapper.shutdown();
    let (_, delete) = http(&mut mapper, "#DeletePortMapping");
    assert!(delete.contains("<NewExternalPort>6882</NewExternalPort>"));
    assert_eq!(mapper.poll_timeout(), None);
}

#[test]
fn shutdown_waits_for_an_in_flight_upnp_add() {
    let time = Clock::new();
    let mut mapper = Mapper::new(GATEWAY, CLIENT, [OPTIONS], time.0).unwrap();
    discover_upnp(&mut mapper, &time);
    let (add, _) = http(&mut mapper, "#AddPortMapping");
    mapper.shutdown();
    assert!(actions(&mut mapper).is_empty());
    mapper.handle_http_response(add, &add_success(), time.elapsed(2001));
    http(&mut mapper, "#DeletePortMapping");
    assert!(actions(&mut mapper).is_empty());
    assert!(events(&mut mapper).is_empty());
}

#[test]
fn upnp_discovery_rejects_address_switches_and_keeps_searching() {
    let time = Clock::new();
    let mut mapper = Mapper::new(GATEWAY, CLIENT, [OPTIONS], time.0).unwrap();
    actions(&mut mapper);
    let wrong_peer = "192.168.1.99:1900".parse().unwrap();
    mapper.handle_udp(wrong_peer, SSDP, time.0);
    assert!(actions(&mut mapper).is_empty());
    mapper.handle_udp(SSDP_SOURCE, SSDP, time.0);
    let (id, _) = http(&mut mapper, "GET /router/igd.xml");
    let bad_base = String::from_utf8(WANIP.to_vec()).unwrap().replace(
        "../upnp/control/WANIPConn1?side=wan&amp;id=1",
        "http://192.168.1.42/upnp",
    );
    mapper.handle_http_body(id, 200, bad_base.as_bytes(), time.0);
    assert!(actions(&mut mapper).is_empty());
    let correct = String::from_utf8(SSDP.to_vec())
        .unwrap()
        .replace(":5000/", ":49000/");
    mapper.handle_udp(SSDP_SOURCE, correct.as_bytes(), time.0);
    let (id, _) = http(&mut mapper, "GET /router/igd.xml");
    mapper.handle_http_body(id, 200, WANIP, time.0);
    http(&mut mapper, "#GetExternalIPAddress");
}

#[test]
fn pcp_only_gateway_ignores_nat_probe_error_and_correlates_multiple_mappings() {
    let time = Clock::new();
    let udp_mapping = Mapping {
        proto: Udp,
        nonce: [43; 12],
        ..OPTIONS
    };
    let mut mapper = Mapper::new(GATEWAY, CLIENT, [OPTIONS, udp_mapping], time.0).unwrap();
    let outgoing = actions(&mut mapper);
    // A PCP-only server may reply to the NAT-PMP address request with an opcode-zero error.
    let mut unsupported_nat = [0; 24];
    unsupported_nat[..4].copy_from_slice(&[2, 128, 0, 1]);
    mapper.handle_udp(GATEWAY, &unsupported_nat, time.0);
    let mut replies = outgoing.into_iter().filter_map(|action| match action {
        Action::SendUdp {
            dest: GATEWAY,
            mut bytes,
        } if bytes[0] == 2 => {
            bytes[1] = 129;
            bytes[8..24].fill(0);
            bytes[44..60]
                .copy_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 255, 255, 203, 0, 113, 2]);
            Some(bytes)
        }
        _ => None,
    });
    let mut wrong_nonce = replies.next().unwrap();
    let good_nonce = wrong_nonce[24];
    wrong_nonce[24] = 0;
    mapper.handle_udp(GATEWAY, &wrong_nonce, time.0);
    assert!(events(&mut mapper).is_empty());

    wrong_nonce[24] = good_nonce;
    mapper.handle_udp(GATEWAY, &wrong_nonce, time.0);
    mapper.handle_udp(GATEWAY, &replies.next().unwrap(), time.0);
    let mapped_events = events(&mut mapper);
    assert!(mapped_events.contains(&mapped(Tcp, 6882, Via::Pcp)));
    assert!(mapped_events.contains(&mapped(Udp, 6882, Via::Pcp)));

    mapper.shutdown();
    let deletes = actions(&mut mapper);
    assert_eq!(deletes.len(), 2);
    for (action, mapping) in deletes.into_iter().zip([OPTIONS, udp_mapping]) {
        assert_eq!(
            action,
            udp(
                GATEWAY,
                pcp::MapRequest {
                    client_addr: CLIENT,
                    nonce: mapping.nonce,
                    proto: mapping.proto,
                    internal_port: mapping.internal_port,
                    external_port: mapping.external_port,
                    external_addr: Some(WAN),
                    lifetime: 0,
                }
                .to_bytes()
            )
        );
    }
}

#[test]
fn unanswered_natpmp_uses_nine_attempts_with_doubling_intervals() {
    let time = Clock::new();
    let mut mapper = Mapper::new(GATEWAY, CLIENT, [OPTIONS], time.0).unwrap();
    actions(&mut mapper);
    mapper.handle_udp(GATEWAY, &nat_address(2), time.0);
    mapper.handle_udp(GATEWAY, &[0, 0, 0, 1, 0, 0, 0, 12], time.0);
    let mut elapsed = 0;
    let request = udp(GATEWAY, [0, 2, 0, 0, 0x1a, 0xe1, 0x1a, 0xe2, 0, 0, 0, 120]);
    for attempt in 0..9 {
        mapper.handle_timeout(time.elapsed(elapsed));
        assert_eq!(
            actions(&mut mapper)
                .into_iter()
                .filter(|action| *action == request)
                .count(),
            1
        );
        elapsed += 250 << attempt;
        assert!(
            !events(&mut mapper)
                .iter()
                .any(|event| matches!(event, Event::Failed { .. }))
        );
    }
    assert_eq!(elapsed, 127_750);
    mapper.handle_timeout(time.elapsed(elapsed));
    assert!(actions(&mut mapper).is_empty());
    assert_eq!(
        events(&mut mapper),
        [Event::Failed {
            proto: Tcp,
            internal_port: 6881,
            reason: Failure::Timeout(Via::NatPmp),
        }]
    );
    assert_eq!(mapper.poll_timeout(), None);
}

#[test]
fn natpmp_serializes_multiple_mappings_and_recreates_them_after_a_gateway_reset() {
    let time = Clock::new();
    let udp_mapping = Mapping {
        proto: Udp,
        nonce: [43; 12],
        ..OPTIONS
    };
    let mut mapper = Mapper::new(GATEWAY, CLIENT, [OPTIONS, udp_mapping], time.0).unwrap();
    actions(&mut mapper);
    mapper.handle_udp(GATEWAY, &nat_address(2), time.0);
    mapper.handle_udp(GATEWAY, &[0, 0, 0, 1, 0, 0, 0, 12], time.0);
    let tcp_request = udp(GATEWAY, [0, 2, 0, 0, 0x1a, 0xe1, 0x1a, 0xe2, 0, 0, 0, 120]);
    let udp_request = udp(GATEWAY, [0, 1, 0, 0, 0x1a, 0xe1, 0x1a, 0xe2, 0, 0, 0, 120]);
    assert_eq!(
        actions(&mut mapper).as_slice(),
        std::slice::from_ref(&tcp_request)
    );
    let mut reply = [
        0, 130, 0, 0, 0, 0, 0, 12, 0x1a, 0xe1, 0x1a, 0xe2, 0, 0, 0, 120,
    ];
    mapper.handle_udp(GATEWAY, &reply, time.0);
    assert_eq!(
        actions(&mut mapper).as_slice(),
        std::slice::from_ref(&udp_request)
    );
    reply[1] = 129;
    mapper.handle_udp(GATEWAY, &reply, time.0);
    assert!(actions(&mut mapper).is_empty());
    assert!(events(&mut mapper).contains(&mapped(Udp, 6882, Via::NatPmp)));

    let reset = [0, 128, 0, 0, 0, 0, 0, 0, 203, 0, 113, 2];
    mapper.handle_udp(GATEWAY, &reset, time.elapsed(500));
    assert_eq!(actions(&mut mapper), [tcp_request]);
    reply[1] = 130;
    reply[7] = 0;
    mapper.handle_udp(GATEWAY, &reply, time.elapsed(500));
    assert_eq!(actions(&mut mapper), [udp_request]);
}

#[test]
fn natpmp_recreates_a_live_lease_after_a_reset_during_cooldown() {
    let time = Clock::new();
    let mut mapper = Mapper::new(GATEWAY, CLIENT, [OPTIONS], time.0).unwrap();
    actions(&mut mapper);
    let mut address = nat_address(2);
    mapper.handle_udp(GATEWAY, &address, time.0);
    mapper.handle_udp(GATEWAY, &[0, 0, 0, 1, 0, 0, 0, 12], time.0);
    let request = udp(GATEWAY, [0, 2, 0, 0, 0x1a, 0xe1, 0x1a, 0xe2, 0, 0, 0, 120]);
    assert_eq!(actions(&mut mapper), std::slice::from_ref(&request));

    let mut reply = [
        0, 130, 0, 0, 0, 0, 0, 12, 0x1a, 0xe1, 0x1a, 0xe2, 0, 0, 0, 120,
    ];
    mapper.handle_udp(GATEWAY, &reply, time.0);
    assert!(events(&mut mapper).contains(&mapped(Tcp, 6882, Via::NatPmp)));

    // A drop of more than two seconds identifies the first reset.
    address[7] = 9;
    mapper.handle_udp(GATEWAY, &address, time.elapsed(500));
    assert_eq!(actions(&mut mapper), std::slice::from_ref(&request));
    reply[7] = 9;
    mapper.handle_udp(GATEWAY, &reply, time.elapsed(500));

    address[7] = 1;
    mapper.handle_udp(GATEWAY, &address, time.elapsed(1000));
    assert!(actions(&mut mapper).is_empty());
    mapper.handle_timeout(time.elapsed(5499));
    assert!(actions(&mut mapper).into_iter().all(|action| {
        matches!(action, Action::SendUdp { dest, .. } if dest == upnp::SSDP_DEST.into())
    }));
    assert_eq!(mapper.poll_timeout(), Some(time.elapsed(5500)));

    mapper.handle_timeout(time.elapsed(5500));
    assert_eq!(actions(&mut mapper), [request]);
    reply[7] = 5;
    mapper.handle_udp(GATEWAY, &reply, time.elapsed(5500));
    assert!(actions(&mut mapper).is_empty());
    mapper.handle_timeout(time.elapsed(10_500));
    assert!(actions(&mut mapper).into_iter().all(|action| {
        matches!(action, Action::SendUdp { dest, .. } if dest == upnp::SSDP_DEST.into())
    }));
}

#[test]
fn shutdown_awaits_a_pending_renewal_until_its_request_deadline() {
    let time = Clock::new();
    let short = Mapping {
        lifetime: 2,
        ..OPTIONS
    };
    let mut mapper = Mapper::new(GATEWAY, CLIENT, [short], time.0).unwrap();
    discover_upnp(&mut mapper, &time);
    let (add, _) = http(&mut mapper, "<NewLeaseDuration>2</NewLeaseDuration>");
    mapper.handle_http_response(add, &add_success(), time.elapsed(2000));
    mapper.handle_timeout(time.elapsed(3000));
    http(&mut mapper, "#AddPortMapping");
    mapper.shutdown();

    assert_eq!(mapper.poll_timeout(), Some(time.elapsed(8000)));
    mapper.handle_timeout(time.elapsed(8000));
    http(&mut mapper, "#DeletePortMapping");
    assert_eq!(mapper.poll_timeout(), None);
}

/// Advances to `now`, answers the IGD's periodic address queries, and returns the pending
/// `AddPortMapping` request, if one went out.
fn renewal_at(mapper: &mut Mapper, now: Instant) -> Option<RequestId> {
    mapper.handle_timeout(now);
    let mut add = None;
    loop {
        let pending = actions(mapper);
        if pending.is_empty() {
            return add;
        }
        for action in pending {
            if let Action::HttpRequest {
                request_id, bytes, ..
            } = action
            {
                let text = String::from_utf8(bytes).expect("utf-8 request");
                if text.contains("#GetExternalIPAddress") {
                    mapper.handle_http_response(request_id, &address_reply(WAN), now);
                } else if text.contains("#AddPortMapping") {
                    assert!(add.replace(request_id).is_none(), "two renewals at once");
                }
            }
        }
    }
}

#[test]
fn a_failed_upnp_renewal_is_retried_before_the_lease_expires() {
    let time = Clock::new();
    let long = Mapping {
        lifetime: 3600,
        ..OPTIONS
    };
    let mut mapper = Mapper::new(GATEWAY, CLIENT, [long], time.0).unwrap();
    discover_upnp(&mut mapper, &time);
    let (add, _) = http(&mut mapper, "<NewLeaseDuration>3600</NewLeaseDuration>");
    mapper.handle_http_response(add, &add_success(), time.elapsed(2000));
    assert!(events(&mut mapper).contains(&mapped(Tcp, OPTIONS.external_port, Via::Upnp)));

    // Half the lease later the renewal goes out and the router does not answer.
    let renew_at = 2000 + 1_800_000;
    assert_eq!(renewal_at(&mut mapper, time.elapsed(renew_at - 1)), None);
    let renewal = renewal_at(&mut mapper, time.elapsed(renew_at)).expect("renewal");
    mapper.handle_http_failure(renewal, time.elapsed(renew_at));
    // The lease is still valid: no failure is reported, and a retry follows a minute later.
    assert!(events(&mut mapper).is_empty());
    assert_eq!(
        renewal_at(&mut mapper, time.elapsed(renew_at + 59_999)),
        None
    );
    let retry = renewal_at(&mut mapper, time.elapsed(renew_at + 60_000)).expect("retry");
    mapper.handle_http_response(retry, &add_success(), time.elapsed(renew_at + 60_000));
    assert!(events(&mut mapper).is_empty());

    // The renewed lease is maintained from the successful retry on.
    let next = renew_at + 60_000 + 1_800_000;
    assert_eq!(renewal_at(&mut mapper, time.elapsed(next - 1)), None);
    assert!(renewal_at(&mut mapper, time.elapsed(next)).is_some());
}

#[test]
fn renewal_retries_stay_inside_a_short_lease() {
    let time = Clock::new();
    let short = Mapping {
        lifetime: 60,
        ..OPTIONS
    };
    let mut mapper = Mapper::new(GATEWAY, CLIENT, [short], time.0).unwrap();
    discover_upnp(&mut mapper, &time);
    let (add, _) = http(&mut mapper, "<NewLeaseDuration>60</NewLeaseDuration>");
    mapper.handle_http_response(add, &add_success(), time.elapsed(2000));
    events(&mut mapper);

    let renewal = renewal_at(&mut mapper, time.elapsed(32_000)).expect("renewal");
    mapper.handle_http_failure(renewal, time.elapsed(32_000));
    // 30 s left on the lease: the retry comes after half of that, not after a minute.
    assert_eq!(renewal_at(&mut mapper, time.elapsed(46_999)), None);
    let retry = renewal_at(&mut mapper, time.elapsed(47_000)).expect("retry");
    mapper.handle_http_failure(retry, time.elapsed(47_000));
    assert!(events(&mut mapper).is_empty());
    let last = renewal_at(&mut mapper, time.elapsed(54_500)).expect("last retry");
    mapper.handle_http_failure(last, time.elapsed(54_500));

    // Once the lease runs out the failure is reported.
    renewal_at(&mut mapper, time.elapsed(62_000));
    assert!(events(&mut mapper).iter().any(|event| matches!(
        event,
        Event::Failed {
            proto: Tcp,
            internal_port: 6881,
            ..
        }
    )));
}

#[test]
fn mapping_count_accepts_the_default_limit_and_rejects_one_more() {
    use nt_portmap::mapper::{ConfigError, MAX_MAPPINGS};

    let now = Clock::new().0;
    for count in [MAX_MAPPINGS - 1, MAX_MAPPINGS, MAX_MAPPINGS + 1] {
        let mappings = (0..count).map(|index| Mapping {
            internal_port: 7000 + index as u16,
            external_port: 0,
            nonce: [index as u8; 12],
            ..OPTIONS
        });
        let result = Mapper::new(GATEWAY, CLIENT, mappings, now);
        if count <= MAX_MAPPINGS {
            assert!(result.is_ok());
        } else {
            assert_eq!(result.unwrap_err(), ConfigError::TooManyMappings);
        }
    }
}
