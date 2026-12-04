use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio_rustls::{
    TlsAcceptor,
    rustls::{ServerConfig, pki_types::PrivatePkcs8KeyDer},
};

use super::limit_tests::receive_http_request;
use super::tests::{LAN_POLICY, req, test_cfg};
use super::*;
use crate::udp_client::UdpTrackerError;

#[test]
fn http_rejects_system_proxy_configuration_before_sending_requests() {
    let cfg = ClientConfig {
        system_proxy: true,
        ..test_cfg()
    };
    let expected = TrackerError::Network(
        "system proxies are unsupported for tracker destination validation".into(),
    );
    assert_eq!(TrackerClient::new(cfg.clone()).unwrap_err(), expected);
    assert_eq!(
        HttpTracker::new("https://tracker.example/announce", &cfg).unwrap_err(),
        expected
    );
}

#[tokio::test]
async fn http_with_client_preserves_private_ca_trust() {
    // The test server builds its rustls config before any client exists. When the workspace
    // also compiles rustls's ring backend (the desktop updater does), rustls cannot choose a
    // provider by itself, and nextest runs this test alone in its process.
    nt_net::http_client::ensure_crypto_provider();
    let mut ca = rcgen::CertificateParams::default();
    ca.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca.distinguished_name
        .push(rcgen::DnType::CommonName, "nertorrent tracker test CA");
    ca.key_usages.push(rcgen::KeyUsagePurpose::KeyCertSign);
    let ca = rcgen::CertifiedIssuer::self_signed(ca, rcgen::KeyPair::generate().unwrap()).unwrap();
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec!["127.0.0.1".into()])
        .unwrap()
        .signed_by(&key, &ca)
        .unwrap();
    let tls = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.der().clone()],
            PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        )
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("https://{}/announce", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let acceptor = TlsAcceptor::from(Arc::new(tls));
        let (stream, _) = listener.accept().await.unwrap();
        assert!(acceptor.accept(stream).await.is_err());
        let (stream, _) = listener.accept().await.unwrap();
        let mut stream = acceptor.accept(stream).await.unwrap();
        receive_http_request(&mut stream).await;
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 16\r\n\r\nd8:intervali42ee")
            .await
            .unwrap();
        stream.shutdown().await.unwrap();
    });
    let default_tracker = HttpTracker::new(&url, &test_cfg()).unwrap();
    assert!(matches!(
        default_tracker.announce(&req()).await,
        Err(TrackerError::Network(_))
    ));
    let root = reqwest::Certificate::from_der(ca.der().as_ref()).unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .tls_certs_only([root])
        .build()
        .unwrap();
    let tracker = HttpTracker::with_client(client, &url, 1024);
    let (response, source) = tracker.announce_with_source(&req()).await.unwrap();
    assert_eq!(response.interval, 42);
    assert_eq!(source, HttpTrackerSource::Unknown);
    server.await.unwrap();
}

#[tokio::test]
async fn http_blocks_local_literals_and_dns_answers_before_connecting() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let client = TrackerClient::new(test_cfg()).unwrap();
    for (host, path) in [
        ("127.0.0.1", "/custom"),
        ("127.1", "/announce?"),
        ("[::ffff:127.0.0.1]", "/announce?passkey=opaque"),
        ("localhost", "/announce?passkey=opaque"),
    ] {
        let url = format!("http://{host}:{port}{path}");
        assert!(matches!(
            client.announce(&url, &req()).await,
            Err(TrackerError::Network(_))
        ));
    }
    let url = format!("http://127.0.0.1:{port}/announce");
    assert!(matches!(
        client.scrape(&url, &[Id20([1; 20])]).await,
        Err(TrackerError::Network(_))
    ));
    let client = nt_net::http_client::build(reqwest::Client::builder).unwrap();
    let legacy = HttpTracker::with_client(client, &format!("{url}?key=opaque"), 1024);
    assert!(matches!(
        legacy.announce(&req()).await,
        Err(TrackerError::Network(_))
    ));
    assert_no_connection(&listener).await;
}

#[tokio::test]
async fn http_checks_redirect_dns_and_drops_referer() {
    for (path, allowed) in [("/announce", true), ("/announce?passkey=opaque", false)] {
        let source = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/announce#fragment", source.local_addr().unwrap());
        let location = format!(
            "http://localhost:{}{path}",
            target.local_addr().unwrap().port()
        );
        let server = tokio::spawn(async move {
            let (mut stream, _) = source.accept().await.unwrap();
            receive_http_request(&mut stream).await;
            let response =
                format!("HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\n\r\n");
            stream.write_all(response.as_bytes()).await.unwrap();
        });
        let tracker = HttpTracker::new(&url, &test_cfg()).unwrap();
        if allowed {
            let server = tokio::spawn(async move {
                use tokio::io::AsyncBufReadExt;

                let (stream, _) = target.accept().await.unwrap();
                let mut stream = tokio::io::BufReader::new(stream);
                loop {
                    let mut header = String::new();
                    stream.read_line(&mut header).await.unwrap();
                    assert!(!header.to_ascii_lowercase().starts_with("referer:"));
                    if header == "\r\n" {
                        break;
                    }
                    assert!(!header.is_empty());
                }
                stream
                    .get_mut()
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nde")
                    .await
                    .unwrap();
            });
            let (_, source) = tracker.announce_with_source(&req()).await.unwrap();
            assert_eq!(source, HttpTrackerSource::NonPublic);
            server.await.unwrap();
        } else {
            assert!(matches!(
                tracker.announce(&req()).await,
                Err(TrackerError::Network(_))
            ));
            assert_no_connection(&target).await;
        }
        server.await.unwrap();
    }
}

async fn assert_no_connection(listener: &TcpListener) {
    assert!(
        tokio::time::timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn udp_resolution_for_standalone_and_mux_enforces_the_same_policy() {
    let client = TrackerClient::new(test_cfg()).unwrap();
    for host in ["127.0.0.1", "[::1]", "[::ffff:127.0.0.1]", "localhost"] {
        let url = format!("udp://{host}:6969/announce?key=opaque");
        assert!(matches!(
            client.resolve_udp_endpoint(&url, None).await,
            Err(TrackerError::Network(_))
        ));
        assert!(matches!(
            UdpTracker::new(&url).unwrap().announce(&req()).await,
            Err(TrackerError::Network(_))
        ));
    }
    let url = "udp://localhost:6969/announce#fragment";
    assert_eq!(
        client.resolve_udp_endpoint(url, Some(false)).await.unwrap(),
        Some(([127, 0, 0, 1], 6969).into())
    );
    let url = "udp://[::1]:6969/announce";
    assert_eq!(
        client.resolve_udp_endpoint(url, Some(false)).await.unwrap(),
        None
    );
    let opted_in = TrackerClient::new_with_policy(test_cfg(), LAN_POLICY).unwrap();
    let url = "udp://127.0.0.1:6969/custom?key=opaque";
    assert_eq!(
        opted_in
            .resolve_udp_endpoint(url, Some(false))
            .await
            .unwrap(),
        Some(([127, 0, 0, 1], 6969).into())
    );
}

#[tokio::test]
async fn transport_errors_and_tracker_debug_hide_credentials_and_passkeys() {
    let raw =
        "http://account:password@127.0.0.1:6969/path-key/announce?key=query-key#secret-fragment";
    let tracker = HttpTracker::new_with_policy(raw, &test_cfg(), LAN_POLICY).unwrap();
    // Reqwest rejects a URL with the wrong scheme before opening a socket and attaches it to
    // the error. Use the same conversion as the transport's request and body reads.
    let error = nt_net::http_client::build(|| reqwest::Client::builder().https_only(true))
        .unwrap()
        .get(raw)
        .send()
        .await
        .unwrap_err();
    assert!(error.url().unwrap().as_str().contains("path-key"));
    let error = http_err(error);
    assert!(matches!(error, TrackerError::Network(_)));

    let failure = TrackerError::Failure(raw.into());
    let udp_failure = UdpTrackerError::TrackerFailure(raw.into());
    for formatted in [
        format!("{tracker:?}"),
        format!("{error}"),
        format!("{error:?}"),
        format!("{failure}"),
        format!("{failure:?}"),
        format!("{udp_failure}"),
        format!("{udp_failure:?}"),
    ] {
        for secret in [
            "account",
            "password",
            "path-key",
            "query-key",
            "secret-fragment",
            "info_hash",
        ] {
            assert!(!formatted.contains(secret));
        }
    }
    assert_eq!(
        tracker_log_origin(raw),
        Some("http://127.0.0.1:6969".into())
    );
    assert_eq!(
        tracker_log_origin("https://example.com/announce"),
        Some("https://example.com:443".into())
    );
    assert_eq!(
        tracker_log_origin("udp://[::1]:6969/announce"),
        Some("udp://[::1]:6969".into())
    );
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn http_tracker_uses_bound_source_and_refuses_other_family() {
    let address = std::net::Ipv4Addr::LOCALHOST;
    let binding =
        Binding::resolve(&nt_net::binding::NetworkInterface::Address(address.into())).unwrap();
    let client = TrackerClient::new_with_binding(test_cfg(), LAN_POLICY, binding).unwrap();
    let request = req();
    assert!(matches!(
        client.announce("http://[::1]:1/announce", &request).await,
        Err(TrackerError::NoAddressForFamily)
    ));

    let listener = TcpListener::bind((address, 0)).await.unwrap();
    let url = format!(
        "http://localhost:{}/announce",
        listener.local_addr().unwrap().port()
    );
    let server = async {
        let (mut socket, peer) = listener.accept().await.unwrap();
        assert_eq!(peer.ip(), address);
        receive_http_request(&mut socket).await;
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 16\r\n\r\nd8:intervali42ee")
            .await
            .unwrap();
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        let (result, ()) = tokio::join!(client.announce(&url, &request), server);
        assert_eq!(result.unwrap().interval, 42);
    })
    .await
    .unwrap();
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn bound_announce_and_scrape_close_redirected_connects_and_bodies() {
    use tokio::io::AsyncReadExt as _;

    for scrape in [false, true] {
        for hold_tls in [false, true] {
            tokio::time::timeout(Duration::from_secs(5), async {
                let address = Ipv4Addr::LOCALHOST;
                let binding = Binding::resolve(&nt_net::binding::NetworkInterface::Address(
                    address.into(),
                )).unwrap();
                let cancel = CancellationToken::new();
                let client = TrackerClient::new_with_binding_generation(
                    test_cfg(), LAN_POLICY, binding, cancel.clone(),
                )
                .unwrap();
                let listener = TcpListener::bind((address, 0)).await.unwrap();
                let endpoint = listener.local_addr().unwrap();
                let tracker = client.http_tracker(&format!(
                    "http://u%2B:p%3A@{endpoint}/announce?passkey=fixture"
                ));
                let server = async {
                    let (mut first, source) = listener.accept().await.unwrap();
                    assert_eq!(source.ip(), address);
                    let mut request = Vec::new();
                    while !request.ends_with(b"\r\n\r\n") {
                        request.push(first.read_u8().await.unwrap());
                    }
                    let request = String::from_utf8(request).unwrap().to_ascii_lowercase();
                    let path = if scrape { "/scrape?" } else { "/announce?" };
                    assert!(request.starts_with(&format!("get {path}passkey=fixture&")));
                    assert!(request.contains("\r\nauthorization: basic dss6cdo=\r\n"));
                    assert!(request.contains(&format!("\r\nuser-agent: {}\r\n", test_cfg().user_agent)));
                    let scheme = if hold_tls { "https" } else { "http" };
                    first.write_all(format!(
                        "HTTP/1.1 302 Found\r\nLocation: {scheme}://localhost:{}/held\r\nContent-Length: 0\r\n\r\n",
                        endpoint.port()
                    ).as_bytes()).await.unwrap();
                    assert_eq!(first.read(&mut [0]).await.unwrap(), 0);

                    let (mut pending, source) = listener.accept().await.unwrap();
                    assert_eq!(source.ip(), address);
                    if hold_tls {
                        assert_eq!(pending.read_u8().await.unwrap(), 22); // ClientHello
                    } else {
                        receive_http_request(&mut pending).await;
                        pending.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 16\r\n\r\nd").await.unwrap();
                        tokio::task::yield_now().await;
                    }
                    cancel.cancel();
                    let mut rest = Vec::new();
                    if let Err(error) = pending.read_to_end(&mut rest).await {
                        assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
                    }
                };
                let request = async {
                    let req = req();
                    let result = if scrape {
                        tracker.scrape(&[req.info_hash]).await.map(|_| ())
                    } else {
                        tracker.announce_with_source_over(&req, false).await.map(|_| ())
                    };
                    assert_eq!(result, Err(TrackerError::NetworkClosed));
                };
                tokio::join!(server, request);
            }).await.unwrap();
        }
    }
}
