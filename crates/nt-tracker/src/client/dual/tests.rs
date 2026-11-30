use std::time::Duration;

use nt_core::Id20;
use tokio::net::UdpSocket;
use tokio::sync::Barrier;

use super::super::tests::{LAN_POLICY, fake_http, req, test_cfg};
use super::*;
use crate::ClientLimits;
use crate::dns::Resolver;
use crate::http::{build_announce_url_with_ips, parse_announce_response};
use crate::udp::{
    UdpRequest, decode_request, encode_announce_response_v4, encode_connect_response,
};

const V4_PEER: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::new(8, 8, 4, 4), 6881);
const V6_PEER: SocketAddrV6 = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6882, 0, 0);

#[tokio::test]
async fn http_dual_encodes_ips_and_splits_compact_peers() {
    let mut body = b"d8:intervali600e5:peers6:".to_vec();
    body.extend_from_slice(&V4_PEER.ip().octets());
    body.extend_from_slice(&V4_PEER.port().to_be_bytes());
    body.extend_from_slice(b"6:peers618:");
    body.extend_from_slice(&V6_PEER.ip().octets());
    body.extend_from_slice(&V6_PEER.port().to_be_bytes());
    body.push(b'e');
    let (port, head) = fake_http("200 OK", body).await;
    let url = format!("http://127.0.0.1:{port}/announce?pk=a%23b#ignored");
    let client = TrackerClient::new_with_policy(test_cfg(), LAN_POLICY).unwrap();
    let result = client
        .announce_dual(
            &url,
            &req(),
            DualAnnounceOptions {
                http_ipv4: Some(Ipv4Addr::new(8, 8, 8, 8)),
                http_ipv6: Some("2606:4700::1111".parse().unwrap()),
                ..DualAnnounceOptions::default()
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        result,
        DualAnnounce::Http {
            source: HttpTrackerSource::NonPublic,
            ..
        }
    ));
    assert_eq!(result.interval(), Some(600));
    assert!(result.peers_v4().eq([SocketAddr::V4(V4_PEER)]));
    assert!(result.peers_v6().eq([SocketAddr::V6(V6_PEER)]));
    let head = head.await.unwrap();
    let line = head.lines().next().unwrap();
    assert!(line.starts_with("GET /announce?pk=a%23b&info_hash=%AB"));
    assert!(line.ends_with("&ipv4=8.8.8.8&ipv6=2606%3A4700%3A%3A1111 HTTP/1.1"));
}

#[test]
fn http_dual_ips_are_independent_and_dictionary_peers_are_split() {
    let ip4 = Ipv4Addr::new(8, 8, 8, 8);
    let ip6 = "2606:4700::1111".parse().unwrap();
    for (http_ipv4, http_ipv6) in [
        (Some(ip4), Some(ip6)),
        (Some(ip4), None),
        (None, Some(ip6)),
        (None, None),
    ] {
        let url = build_announce_url_with_ips(
            "https://tracker.example/announce?pk=a%23b#ignored",
            &req(),
            http_ipv4,
            http_ipv6,
        );
        assert!(url.starts_with("https://tracker.example/announce?pk=a%23b&info_hash=%AB"));
        assert!(!url.contains('#'));
        assert_eq!(url.contains("&ipv4=8.8.8.8"), http_ipv4.is_some());
        assert_eq!(
            url.contains("&ipv6=2606%3A4700%3A%3A1111"),
            http_ipv6.is_some()
        );
    }
    let body = b"d5:peersld2:ip3:::14:porti6882eed2:ip7:8.8.4.44:porti6881eeee";
    let result = DualAnnounce::Http {
        response: parse_announce_response(body).unwrap(),
        source: HttpTrackerSource::NonPublic,
    };
    assert!(result.peers_v4().eq([SocketAddr::V4(V4_PEER)]));
    assert!(result.peers_v6().eq([SocketAddr::V6(V6_PEER)]));
}

async fn udp_pair(same_port: bool) -> Option<(UdpSocket, UdpSocket)> {
    let ipv6 = match UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).await {
        Ok(socket) => socket,
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::AddrNotAvailable | std::io::ErrorKind::Unsupported
            ) =>
        {
            eprintln!("IPv6 loopback unavailable, skipping: {error}");
            return None;
        }
        Err(error) => panic!("could not bind IPv6 loopback: {error}"),
    };
    let port = if same_port {
        ipv6.local_addr().unwrap().port()
    } else {
        0
    };
    let ipv4 = UdpSocket::bind((Ipv4Addr::LOCALHOST, port)).await.unwrap();
    Some((ipv4, ipv6))
}

async fn serve_udp(socket: &UdpSocket, interval: u32) {
    let mut buf = [0; 256];
    let (len, source) = socket.recv_from(&mut buf).await.unwrap();
    let UdpRequest::Connect { transaction_id } = decode_request(&buf[..len]).unwrap() else {
        panic!("expected a connect request");
    };
    socket
        .send_to(&encode_connect_response(transaction_id, 42), source)
        .await
        .unwrap();

    let (len, announcer) = socket.recv_from(&mut buf).await.unwrap();
    assert_eq!(announcer, source);
    let UdpRequest::Announce {
        connection_id: 42,
        transaction_id,
        info_hash,
        port: 6881,
        event: 2,
    } = decode_request(&buf[..len]).unwrap()
    else {
        panic!("expected an announce request with the requested torrent and event");
    };
    assert_eq!(info_hash, Id20([0xAB; 20]));
    assert_eq!(&buf[98..len], b"\x02\x09/announce");
    assert_eq!(&buf[88..92], &0xdead_beef_u32.to_be_bytes());
    let reply = match socket.local_addr().unwrap() {
        SocketAddr::V4(_) => {
            assert_eq!(&buf[84..88], &[8, 8, 8, 8]);
            encode_announce_response_v4(transaction_id, interval, 2, 3, &[V4_PEER])
        }
        SocketAddr::V6(_) => {
            assert_eq!(&buf[84..88], &[0; 4]);
            let mut reply = encode_announce_response_v4(transaction_id, interval, 2, 3, &[]);
            reply.extend_from_slice(&V6_PEER.ip().octets());
            reply.extend_from_slice(&V6_PEER.port().to_be_bytes());
            reply
        }
    };
    socket.send_to(&reply, source).await.unwrap();
}

async fn udp_dual(
    v4: &UdpSocket,
    v6: &UdpSocket,
    use_dns: bool,
    v4_interval: u32,
    v6_interval: u32,
) -> DualAnnounce {
    let SocketAddr::V4(ipv4) = v4.local_addr().unwrap() else {
        unreachable!()
    };
    let SocketAddr::V6(ipv6) = v6.local_addr().unwrap() else {
        unreachable!()
    };
    let client = TrackerClient::new_with_limits(
        test_cfg(),
        ClientLimits {
            dns_lookups: usize::from(use_dns),
            ..ClientLimits::default()
        },
    )
    .unwrap();
    let host = if use_dns {
        "localhost"
    } else {
        "tracker.invalid"
    };
    let url = format!("udp://{host}:{}/announce", ipv4.port());
    let options = DualAnnounceOptions {
        udp_endpoints: (!use_dns).then_some(UdpAnnounceEndpoints {
            ipv4: Some(ipv4),
            ipv6: Some(ipv6),
        }),
        ..DualAnnounceOptions::default()
    };
    let mut request = req();
    request.ip = Some(Ipv4Addr::new(8, 8, 8, 8).into());
    request.key = 0xdead_beef;
    let (result, (), ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            client.announce_dual(&url, &request, options),
            serve_udp(v4, v4_interval),
            serve_udp(v6, v6_interval),
        )
    })
    .await
    .unwrap();
    result.unwrap()
}

#[tokio::test]
async fn udp_dual_explicit_endpoints_merge_at_the_shortest_interval_without_dns() {
    let Some((v4, v6)) = udp_pair(false).await else {
        return;
    };
    let result = udp_dual(&v4, &v6, false, 900, 300).await;
    assert_eq!(result.interval(), Some(300));
    assert!(result.peers_v4().eq([SocketAddr::V4(V4_PEER)]));
    assert!(result.peers_v6().eq([SocketAddr::V6(V6_PEER)]));
    let DualAnnounce::Udp {
        ipv4: Ok(Some(ipv4)),
        ipv6: Ok(Some(ipv6)),
    } = result
    else {
        panic!("expected both UDP announces to succeed");
    };
    assert_eq!(ipv4.interval, 900);
    assert_eq!(ipv6.interval, 300);
    assert_eq!(ipv6.complete, Some(3));
}

#[tokio::test]
async fn udp_dual_lookup_announces_to_both_localhost_families() {
    let Some((v4, v6)) = udp_pair(true).await else {
        return;
    };
    let addresses = Resolver::new(1)
        .lookup("localhost".into(), 0)
        .await
        .unwrap();
    if !(addresses.iter().any(SocketAddr::is_ipv4) && addresses.iter().any(SocketAddr::is_ipv6)) {
        eprintln!("localhost has no dual-stack DNS entry, skipping");
        return;
    }
    let result = udp_dual(&v4, &v6, true, 200, 400).await;
    assert_eq!(result.interval(), Some(200));
    assert!(result.peers_v4().eq([SocketAddr::V4(V4_PEER)]));
    assert!(result.peers_v6().eq([SocketAddr::V6(V6_PEER)]));
}

#[tokio::test]
async fn udp_dual_mock_exchanges_run_concurrently_and_merge_at_the_shortest_interval() {
    let result = mock_udp_exchanges(Ok(900), Ok(300)).await;
    assert_eq!(result.interval(), Some(300));
    assert!(result.peers_v4().eq([SocketAddr::V4(V4_PEER)]));
    assert!(result.peers_v6().eq([SocketAddr::V6(V6_PEER)]));
}

#[tokio::test]
async fn udp_dual_keeps_success_when_one_family_fails() {
    let result = mock_udp_exchanges(Err("v4 rejected"), Ok(500)).await;
    assert_eq!(result.interval(), Some(500));
    assert!(result.peers_v4().next().is_none());
    assert!(result.peers_v6().eq([SocketAddr::V6(V6_PEER)]));
    let DualAnnounce::Udp { ipv4, ipv6 } = result else {
        panic!("expected UDP outcomes")
    };
    assert_eq!(ipv4, Err(TrackerError::Failure("v4 rejected".into())));
    assert!(matches!(ipv6, Ok(Some(_))));

    let result = mock_udp_exchanges(Ok(600), Err("v6 rejected")).await;
    assert_eq!(result.interval(), Some(600));
    assert!(result.peers_v4().eq([SocketAddr::V4(V4_PEER)]));
    assert!(result.peers_v6().next().is_none());
    let DualAnnounce::Udp { ipv4, ipv6 } = result else {
        panic!("expected UDP outcomes");
    };
    assert!(matches!(ipv4, Ok(Some(_))));
    assert_eq!(ipv6, Err(TrackerError::Failure("v6 rejected".into())));
}

#[tokio::test]
async fn udp_dual_preserves_both_failures_without_an_interval() {
    let result = mock_udp_exchanges(Err("v4 rejected"), Err("v6 rejected")).await;
    assert_eq!(result.interval(), None);
    assert!(result.peers_v4().next().is_none());
    assert!(result.peers_v6().next().is_none());
    let DualAnnounce::Udp { ipv4, ipv6 } = result else {
        panic!("expected UDP outcomes")
    };
    assert_eq!(ipv4, Err(TrackerError::Failure("v4 rejected".into())));
    assert_eq!(ipv6, Err(TrackerError::Failure("v6 rejected".into())));
}

async fn mock_udp_exchanges(v4: Result<u32, &str>, v6: Result<u32, &str>) -> DualAnnounce {
    let ipv4 = SocketAddr::from((Ipv4Addr::LOCALHOST, 8000));
    let ipv6 = SocketAddr::from((Ipv6Addr::LOCALHOST, 8001));
    let both_started = Barrier::new(2);
    let exchange = async |addr| {
        let (result, peer) = if addr == ipv4 {
            (v4, SocketAddr::V4(V4_PEER))
        } else {
            assert_eq!(addr, ipv6);
            (v6, SocketAddr::V6(V6_PEER))
        };
        both_started.wait().await;
        let interval = result.map_err(|msg| TrackerError::Failure(msg.into()))?;
        Ok(AnnounceResponse {
            interval,
            peers: vec![peer],
            ..AnnounceResponse::default()
        })
    };
    tokio::time::timeout(
        Duration::from_secs(5),
        announce_udp_dual(Some(ipv4), Some(ipv6), exchange),
    )
    .await
    .expect("both mock exchanges must start before either can finish")
}

#[test]
fn udp_dns_selects_first_permitted_address_in_each_family() {
    let addresses = [
        "[::ffff:8.8.8.8]:80".parse().unwrap(),
        "127.0.0.1:80".parse().unwrap(),
        "8.8.4.4:80".parse().unwrap(),
        "[2606:4700::1111]:80".parse().unwrap(),
        "1.1.1.1:80".parse().unwrap(),
    ];
    assert_eq!(
        select_endpoint(&addresses, false, false),
        Some(addresses[2])
    );
    assert_eq!(select_endpoint(&addresses, true, false), Some(addresses[3]));
    assert_eq!(select_endpoint(&addresses, false, true), Some(addresses[1]));
    assert_eq!(
        select_endpoint(&addresses[1..2], false, false),
        Some(addresses[1])
    );
    assert_eq!(select_endpoint(&addresses[1..2], true, false), None);
}

#[tokio::test]
async fn udp_dual_checks_supplied_destinations_and_distinguishes_absence() {
    let client = TrackerClient::new(test_cfg()).unwrap();
    let result = client
        .announce_dual(
            "udp://tracker.invalid:80/announce?passkey=secret",
            &req(),
            DualAnnounceOptions {
                udp_endpoints: Some(UdpAnnounceEndpoints {
                    ipv4: Some(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 80)),
                    ipv6: None,
                }),
                ..DualAnnounceOptions::default()
            },
        )
        .await
        .unwrap();
    let DualAnnounce::Udp { ipv4, ipv6 } = result else {
        panic!("expected UDP outcomes")
    };
    assert_eq!(
        ipv4,
        Err(TrackerError::Network(
            "no permitted UDP tracker address for udp://tracker.invalid:80".into()
        ))
    );
    assert_eq!(ipv6, Ok(None));
}
