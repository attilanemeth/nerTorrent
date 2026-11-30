//! Driver tests against fake gateways on 127.0.0.1: a NAT-PMP gateway (UDP) and a UPnP IGD
//! (SSDP responder over UDP plus a tiny HTTP/SOAP server).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, UdpSocket};

use super::*;
use crate::{Session, SessionConfig};

const WAN: [u8; 4] = [203, 0, 113, 2];

/// A router-side port that differs from the internal one.
fn external_for(internal: u16) -> u16 {
    if internal > 1000 {
        internal - 1
    } else {
        internal + 1
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct NatReq {
    udp: bool,
    internal: u16,
    external: u16,
    lifetime: u32,
}

/// NAT-PMP only: PCP gets an unsupported-version reply so the mapper falls back quickly.
struct FakeNatPmp {
    addr: SocketAddr,
    log: Arc<Mutex<Vec<NatReq>>>,
    /// While set, mapping requests get "not authorized / refused".
    refuse: Arc<AtomicBool>,
}

impl FakeNatPmp {
    async fn start(grant: Option<u32>) -> Self {
        let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = sock.local_addr().unwrap();
        let log = Arc::new(Mutex::new(Vec::new()));
        let log2 = Arc::clone(&log);
        let refuse = Arc::new(AtomicBool::new(false));
        let refuse2 = Arc::clone(&refuse);
        let started = Instant::now();
        tokio::spawn(async move {
            let mut buf = [0u8; 64];
            loop {
                let Ok((n, src)) = sock.recv_from(&mut buf).await else {
                    return;
                };
                let epoch = (started.elapsed().as_secs() as u32).to_be_bytes();
                let req = &buf[..n];
                let reply: Vec<u8> = match req {
                    [2, ..] => [&[0u8, 0, 0, 1][..], &epoch].concat(),
                    [0, 0] => [&[0u8, 128, 0, 0][..], &epoch, &WAN].concat(),
                    [0, op @ (1 | 2), _, _, i0, i1, _, _, l0, l1, l2, l3] => {
                        let internal = u16::from_be_bytes([*i0, *i1]);
                        let requested = u32::from_be_bytes([*l0, *l1, *l2, *l3]);
                        let external = u16::from_be_bytes([req[6], req[7]]);
                        log2.lock().unwrap().push(NatReq {
                            udp: *op == 1,
                            internal,
                            external,
                            lifetime: requested,
                        });
                        if requested != 0 && refuse2.load(Ordering::Relaxed) {
                            let refused = [
                                &[0u8, 128 + op, 0, 2][..],
                                &epoch,
                                &internal.to_be_bytes(),
                                &[0; 6],
                            ]
                            .concat();
                            let _ = sock.send_to(&refused, src).await;
                            continue;
                        }
                        let (ext, life) = if requested == 0 {
                            (0, 0)
                        } else {
                            (
                                external_for(internal),
                                grant.map_or(requested, |g| g.min(requested)),
                            )
                        };
                        [
                            &[0u8, 128 + op, 0, 0][..],
                            &epoch,
                            &internal.to_be_bytes(),
                            &ext.to_be_bytes(),
                            &life.to_be_bytes(),
                        ]
                        .concat()
                    }
                    _ => continue,
                };
                let _ = sock.send_to(&reply, src).await;
            }
        });
        Self { addr, log, refuse }
    }

    fn requests(&self) -> Vec<NatReq> {
        self.log.lock().unwrap().clone()
    }
}

const IGD_XML: &str = r#"<?xml version="1.0"?>
<root xmlns="urn:schemas-upnp-org:device-1-0"><device>
<deviceType>urn:schemas-upnp-org:device:InternetGatewayDevice:1</deviceType>
<deviceList><device><deviceType>urn:schemas-upnp-org:device:WANDevice:1</deviceType>
<deviceList><device><deviceType>urn:schemas-upnp-org:device:WANConnectionDevice:1</deviceType>
<serviceList><service>
<serviceType>urn:schemas-upnp-org:service:WANIPConnection:1</serviceType>
<serviceId>urn:upnp-org:serviceId:WANIPConn1</serviceId>
<controlURL>/ctl</controlURL>
</service></serviceList></device></deviceList></device></deviceList>
</device></root>"#;

#[derive(Debug, Clone, PartialEq, Eq)]
enum IgdReq {
    Add { external: u16, internal: u16 },
    Delete { external: u16 },
}

struct FakeIgd {
    ssdp: SocketAddr,
    log: Arc<Mutex<Vec<IgdReq>>>,
}

fn tag(text: &str, name: &str) -> Option<u16> {
    let open = format!("<{name}>");
    let start = text.find(&open)? + open.len();
    let end = text[start..].find('<')? + start;
    text[start..end].parse().ok()
}

fn http_reply(status: &str, body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/xml\r\nContent-Length: {}\r\nConnection: Keep-Alive\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

fn soap(body: &str) -> String {
    format!(
        r#"<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"><s:Body>{body}</s:Body></s:Envelope>"#
    )
}

impl FakeIgd {
    async fn start() -> Self {
        let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_port = http.local_addr().unwrap().port();
        let ssdp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let ssdp_addr = ssdp.local_addr().unwrap();
        let log = Arc::new(Mutex::new(Vec::new()));
        // SSDP: answer every M-SEARCH with its own ST; Location uses the stand-in gateway IP.
        tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            loop {
                let Ok((n, src)) = ssdp.recv_from(&mut buf).await else {
                    return;
                };
                let text = String::from_utf8_lossy(&buf[..n]).into_owned();
                let Some(st) = text
                    .lines()
                    .find_map(|l| l.strip_prefix("ST:"))
                    .map(str::trim)
                else {
                    continue;
                };
                let reply = format!(
                    "HTTP/1.1 200 OK\r\nCACHE-CONTROL: max-age=120\r\nLOCATION: http://{VIRTUAL_GATEWAY}:{http_port}/igd.xml\r\nST: {st}\r\nUSN: uuid:fake::{st}\r\n\r\n"
                );
                let _ = ssdp.send_to(reply.as_bytes(), src).await;
            }
        });
        let log2 = Arc::clone(&log);
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = http.accept().await else {
                    return;
                };
                let log = Arc::clone(&log2);
                tokio::spawn(async move {
                    let mut data = Vec::new();
                    let mut chunk = [0u8; 2048];
                    let (head_end, body_len) = loop {
                        let Ok(n) = stream.read(&mut chunk).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        data.extend_from_slice(&chunk[..n]);
                        let text = String::from_utf8_lossy(&data).into_owned();
                        if let Some(end) = text.find("\r\n\r\n") {
                            let len = text
                                .lines()
                                .find_map(|l| l.strip_prefix("Content-Length:"))
                                .and_then(|v| v.trim().parse::<usize>().ok())
                                .unwrap_or(0);
                            break (end + 4, len);
                        }
                    };
                    while data.len() < head_end + body_len {
                        let Ok(n) = stream.read(&mut chunk).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        data.extend_from_slice(&chunk[..n]);
                    }
                    let text = String::from_utf8_lossy(&data).into_owned();
                    let reply = if text.starts_with("GET /igd.xml") {
                        http_reply("200 OK", IGD_XML)
                    } else if text.contains("#GetExternalIPAddress") {
                        http_reply(
                            "200 OK",
                            &soap(
                                r#"<u:GetExternalIPAddressResponse xmlns:u="urn:schemas-upnp-org:service:WANIPConnection:1"><NewExternalIPAddress>203.0.113.2</NewExternalIPAddress></u:GetExternalIPAddressResponse>"#,
                            ),
                        )
                    } else if text.contains("#AddPortMapping") {
                        let external = tag(&text, "NewExternalPort").unwrap_or(0);
                        let internal = tag(&text, "NewInternalPort").unwrap_or(0);
                        log.lock().unwrap().push(IgdReq::Add { external, internal });
                        http_reply(
                            "200 OK",
                            &soap(
                                r#"<u:AddPortMappingResponse xmlns:u="urn:schemas-upnp-org:service:WANIPConnection:1"/>"#,
                            ),
                        )
                    } else if text.contains("#DeletePortMapping") {
                        let external = tag(&text, "NewExternalPort").unwrap_or(0);
                        log.lock().unwrap().push(IgdReq::Delete { external });
                        http_reply(
                            "200 OK",
                            &soap(
                                r#"<u:DeletePortMappingResponse xmlns:u="urn:schemas-upnp-org:service:WANIPConnection:1"/>"#,
                            ),
                        )
                    } else {
                        http_reply("404 Not Found", "")
                    };
                    // Like real routers: ignore our `Connection: close` and keep the socket open.
                    let _ = stream.write_all(&reply).await;
                    let mut sink = [0u8; 64];
                    while stream.read(&mut sink).await.is_ok_and(|n| n > 0) {}
                });
            }
        });
        Self {
            ssdp: ssdp_addr,
            log,
        }
    }

    fn requests(&self) -> Vec<IgdReq> {
        self.log.lock().unwrap().clone()
    }
}

fn cfg(gateway: PortmapGateway, lease: u32) -> SessionConfig {
    SessionConfig {
        listen_addr: Some(SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0))),
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: true,
        portmap_gateway: Some(gateway),
        portmap_lease_secs: lease,
        ..SessionConfig::default()
    }
}

async fn wait_for<F: Fn() -> bool>(what: &str, limit: Duration, f: F) {
    let end = Instant::now() + limit;
    while !f() {
        assert!(Instant::now() < end, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_mapped(session: &Session) -> PortmapState {
    let mut rx = session.portmap_state().expect("portmap enabled");
    tokio::time::timeout(Duration::from_secs(15), rx.wait_for(|s| s.tcp.is_some()))
        .await
        .expect("mapping did not arrive")
        .unwrap()
        .to_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn natpmp_maps_renews_updates_announce_port_and_deletes() {
    let gw = FakeNatPmp::start(Some(2)).await;
    let mut c = cfg(
        PortmapGateway {
            addr: gw.addr,
            ssdp: None,
        },
        60,
    );
    c.portmap_udp = true;
    let session = Session::new(c).await.unwrap();
    let port = session.local_addr().unwrap().port();
    // Loopback answers so fast that the mapping may already be in place; either is valid.
    let early = session.announce_port();
    assert!(early == port || early == external_for(port), "{early}");

    let state = wait_mapped(&session).await;
    let tcp = state.tcp.unwrap();
    assert_eq!(tcp.via, PortmapVia::NatPmp);
    assert_eq!(tcp.external.port(), external_for(port));
    assert_eq!(tcp.external.ip(), IpAddr::from(WAN));
    // The tracker announce port follows the router's external port.
    // The announce port is published on its own watch channel after the event is
    // processed: wait for it instead of reading it once.
    wait_for("announce port update", Duration::from_secs(3), || {
        session.announce_port() == tcp.external.port()
    })
    .await;
    let mut rx = session.portmap_state().unwrap();
    tokio::time::timeout(Duration::from_secs(10), rx.wait_for(|s| s.udp.is_some()))
        .await
        .expect("udp mapping")
        .unwrap();

    // Requested with the right ports; granted 2 s, so renewals follow within seconds.
    let first = gw.requests();
    assert!(first.contains(&NatReq {
        udp: false,
        internal: port,
        external: port,
        lifetime: 60,
    }));
    assert!(first.iter().any(|r| r.udp && r.internal == port));
    wait_for("renewal", Duration::from_secs(6), || {
        gw.requests()
            .iter()
            .filter(|r| !r.udp && r.internal == port && r.lifetime != 0)
            .count()
            >= 2
    })
    .await;

    session.shutdown().await;
    // Deletions are UDP datagrams: shutdown returns once they are sent, so let the fake see them.
    for udp in [false, true] {
        wait_for("delete", Duration::from_secs(3), || {
            gw.requests()
                .iter()
                .any(|r| r.udp == udp && r.internal == port && r.lifetime == 0)
        })
        .await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_mapping_is_tried_again_until_it_works() {
    let gw = FakeNatPmp::start(None).await;
    gw.refuse.store(true, Ordering::Relaxed);
    let session = Session::new(cfg(
        PortmapGateway {
            addr: gw.addr,
            ssdp: None,
        },
        60,
    ))
    .await
    .unwrap();
    let port = session.local_addr().unwrap().port();
    let mut rx = session.portmap_state().unwrap();
    // Every protocol fails: the first attempt ends without a rule.
    tokio::time::timeout(
        Duration::from_secs(20),
        rx.wait_for(|s| !s.searching && s.tcp.is_none()),
    )
    .await
    .expect("first attempt did not fail")
    .unwrap();
    assert_eq!(session.announce_port(), port);

    // The router starts granting: a later attempt makes the rule without a restart.
    gw.refuse.store(false, Ordering::Relaxed);
    let tcp = wait_mapped(&session).await.tcp.unwrap();
    assert_eq!(tcp.via, PortmapVia::NatPmp);
    assert_eq!(tcp.external.port(), external_for(port));
    wait_for("announce port update", Duration::from_secs(3), || {
        session.announce_port() == tcp.external.port()
    })
    .await;
    let attempts = gw
        .requests()
        .iter()
        .filter(|r| !r.udp && r.internal == port && r.lifetime != 0)
        .count();
    assert!(attempts >= 2, "{attempts}");
    session.shutdown().await;
}

#[test]
fn only_a_wall_clock_jump_counts_as_sleep() {
    let minute = Duration::from_secs(60);
    assert!(!slept(Some(minute), minute));
    assert!(!slept(Some(minute + SLEEP_GAP), minute));
    assert!(slept(Some(minute * 90), minute));
    // A wall clock set backwards (or barely moving) is not a sleep.
    assert!(!slept(None, minute));
    assert!(!slept(Some(Duration::ZERO), minute));
}

#[tokio::test(flavor = "multi_thread")]
async fn upnp_maps_and_deletes_on_shutdown() {
    let igd = FakeIgd::start().await;
    // Nothing answers NAT-PMP/PCP here: bind a socket that stays silent.
    let silent = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let session = Session::new(cfg(
        PortmapGateway {
            addr: silent.local_addr().unwrap(),
            ssdp: Some(igd.ssdp),
        },
        3600,
    ))
    .await
    .unwrap();
    let port = session.local_addr().unwrap().port();
    let state = wait_mapped(&session).await;
    let tcp = state.tcp.unwrap();
    assert_eq!(tcp.via, PortmapVia::Upnp);
    assert_eq!(tcp.external.port(), port);
    assert_eq!(tcp.external.ip(), IpAddr::from(WAN));
    assert_eq!(session.announce_port(), port);
    assert!(igd.requests().contains(&IgdReq::Add {
        external: port,
        internal: port
    }));

    session.shutdown().await;
    assert!(
        igd.requests().contains(&IgdReq::Delete { external: port }),
        "{:?}",
        igd.requests()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn silent_gateway_is_quiet_and_never_blocks() {
    let silent = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let started = Instant::now();
    let session = Session::new(cfg(
        PortmapGateway {
            addr: silent.local_addr().unwrap(),
            ssdp: None,
        },
        3600,
    ))
    .await
    .unwrap();
    assert!(started.elapsed() < Duration::from_secs(2));
    let port = session.local_addr().unwrap().port();
    tokio::time::sleep(Duration::from_millis(600)).await;
    let state = *session.portmap_state().unwrap().borrow();
    assert!(state.searching);
    assert!(state.tcp.is_none());
    assert_eq!(session.announce_port(), port);
    let t = Instant::now();
    session.shutdown().await;
    assert!(t.elapsed() < Duration::from_secs(4));
}

#[tokio::test(flavor = "multi_thread")]
async fn explicit_announce_port_wins_and_loopback_skips_portmap() {
    let gw = FakeNatPmp::start(None).await;
    let mut c = cfg(
        PortmapGateway {
            addr: gw.addr,
            ssdp: None,
        },
        60,
    );
    c.announce_port = Some(4242);
    let session = Session::new(c).await.unwrap();
    wait_mapped(&session).await;
    assert_eq!(session.announce_port(), 4242);
    session.shutdown().await;

    let mut c = SessionConfig {
        listen_addr: Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))),
        enable_trackers: false,
        enable_dht: false,
        ..SessionConfig::default()
    };
    c.portmap_gateway = Some(PortmapGateway {
        addr: gw.addr,
        ssdp: None,
    });
    assert!(Session::new(c).await.unwrap().portmap_state().is_none());
}

#[test]
fn response_framing() {
    assert!(!response_complete(
        b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nab"
    ));
    assert!(response_complete(
        b"HTTP/1.1 200 OK\r\nCONTENT-LENGTH: 3\r\nConnection: Keep-Alive\r\n\r\nabc"
    ));
    assert!(!response_complete(b"HTTP/1.1 200 OK\r\n\r\nabc"));
    assert!(!response_complete(b"HTTP/1.1 200 OK\r\nContent-Len"));
    let chunked = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\n\r\n";
    assert!(response_complete(chunked));
    assert!(!response_complete(&chunked[..chunked.len() - 3]));
}

#[test]
fn only_local_hosts_may_answer() {
    let tr = Translate::identity(Ipv4Addr::new(203, 0, 113, 1).into());
    assert!(tr.accepts("203.0.113.1:5351".parse().unwrap()));
    assert!(tr.accepts("192.168.1.50:1900".parse().unwrap()));
    assert!(tr.accepts("10.0.0.2:1900".parse().unwrap()));
    assert!(tr.accepts("169.254.1.1:1900".parse().unwrap()));
    assert!(!tr.accepts("8.8.8.8:1900".parse().unwrap()));
    assert!(!tr.accepts("[2001:db8::1]:1900".parse().unwrap()));
}

#[test]
fn framing_is_incremental_and_bounded() {
    let chunked = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n2;x=y\r\nde\r\n0\r\n\r\n";
    // Feeding one byte at a time agrees with whole-buffer framing.
    let mut f = Framer::default();
    let mut done = None;
    for n in 1..=chunked.len() {
        if let Some(end) = f.complete_len(&chunked[..n]) {
            done = Some(end);
            break;
        }
    }
    assert_eq!(done, Some(chunked.len()));
    // Extra bytes after the response are cut off.
    let mut f = Framer::default();
    let cl = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nabEXTRA";
    assert_eq!(f.complete_len(cl), Some(cl.len() - 5));
    // Hostile sizes never overflow or wait forever.
    for evil in [
        &b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nffffffffffffffffffff\r\n"[..],
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nffffffffffffffff\r\nx",
        b"HTTP/1.1 200 OK\r\nContent-Length: 18446744073709551615\r\n\r\n",
        b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nContent-Length: 1\r\n\r\nx",
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Length: 1\r\n\r\nx",
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n",
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0000000000000000000000000000000000000000",
    ] {
        let mut f = Framer::default();
        let r = f.complete_len(evil);
        // Either rejected promptly (whole buffer) or still waiting within the size cap.
        assert!(r.is_none_or(|n| n <= evil.len()), "{evil:?}");
    }
}

proptest::proptest! {
    #[test]
    fn framing_never_panics_and_stays_in_bounds(
        head in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..200),
        split in 0usize..300,
        tail in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..200),
        use_chunked in proptest::prelude::any::<bool>(),
    ) {
        let mut data = if use_chunked {
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec()
        } else {
            b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\n\r\n".to_vec()
        };
        data.extend_from_slice(&head);
        data.extend_from_slice(&tail);
        let split = split.min(data.len());
        let mut f = Framer::default();
        // Arbitrary slicing: prefix, then everything.
        for end in [split, data.len()] {
            if let Some(n) = f.complete_len(&data[..end]) {
                proptest::prop_assert!(n <= end);
                break;
            }
        }
        // Pure garbage too.
        let mut g = Framer::default();
        if let Some(n) = g.complete_len(&head) {
            proptest::prop_assert!(n <= head.len());
        }
    }
}

#[test]
fn translation_hides_loopback_from_the_mapper() {
    let tr = Translate {
        mapper_ip: VIRTUAL_GATEWAY.into(),
        real_ip: Ipv4Addr::LOCALHOST.into(),
        ssdp_real: Some("127.0.0.1:4000".parse().unwrap()),
        ssdp_blocked: false,
    };
    let gw = SocketAddr::new(VIRTUAL_GATEWAY.into(), 5351);
    assert_eq!(tr.to_real(gw), Some("127.0.0.1:5351".parse().unwrap()));
    assert_eq!(
        tr.to_real(upnp::SSDP_DEST.into()),
        Some("127.0.0.1:4000".parse().unwrap())
    );
    assert_eq!(tr.to_real("8.8.8.8:53".parse().unwrap()), None);
    assert_eq!(
        tr.to_mapper("127.0.0.1:4000".parse().unwrap()),
        SocketAddr::new(VIRTUAL_GATEWAY.into(), 1900)
    );
    let blocked = Translate {
        ssdp_blocked: true,
        ssdp_real: None,
        ..tr
    };
    assert_eq!(blocked.to_real(upnp::SSDP_DEST.into()), None);
}
