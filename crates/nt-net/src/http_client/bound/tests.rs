use std::{
    net::Ipv4Addr,
    sync::{
        Mutex,
        atomic::{AtomicU32, AtomicUsize, Ordering},
    },
    time::Duration,
};

use reqwest::dns::{Name, Resolving};
use tokio::{
    io::{
        AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader, DuplexStream,
        duplex,
    },
    sync::oneshot,
    time::timeout,
};

use super::*;
use crate::binding::NetworkInterface;

const LIMIT: Duration = Duration::from_secs(5);

struct TestResolver<F>(F);

impl<F: Fn(Name) -> Resolving + Send + Sync> Resolve for TestResolver<F> {
    fn resolve(&self, name: Name) -> Resolving {
        (self.0)(name)
    }
}

fn literal_only(_: Name) -> Resolving {
    panic!("an IP literal must not query DNS");
}

fn client(cancel: CancellationToken) -> BoundClient {
    BoundClient::new(
        Binding::resolve(&NetworkInterface::Address(Ipv4Addr::LOCALHOST.into()))
            .expect("loopback binding"),
        cancel,
    )
}

#[test]
fn bound_https_uses_offline_platform_verification() {
    let client = client(CancellationToken::new());
    // rustls exposes the installed certificate verifier through ClientConfig's Debug.
    let config = format!("{:?}", client.tls);
    assert!(config.contains("verifier: OfflinePlatformVerifier"));
    assert_eq!(client.tls.alpn_protocols, [b"http/1.1"]);
}

async fn read_head(stream: DuplexStream) -> BufReader<DuplexStream> {
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    loop {
        line.clear();
        assert_ne!(reader.read_line(&mut line).await.expect("request line"), 0);
        if line == "\r\n" {
            return reader;
        }
    }
}

#[tokio::test]
async fn replacement_is_refused_after_dns_and_for_literal_and_redirect_hops() {
    timeout(LIMIT, async {
        let client = client(CancellationToken::new());
        let address: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        let initial = Url::parse(&format!("http://{address}/initial")).unwrap();
        let (transport, server) = duplex(1024);
        let first = async {
            let mut reader = read_head(server).await;
            reader.get_mut().write_all(
                format!("HTTP/1.1 302 Found\r\nLocation: http://{address}/target\r\nContent-Length: 0\r\n\r\n").as_bytes(),
            ).await.unwrap();
        };
        let (response, ()) = tokio::join!(
            client.send_on(
                Either::Right(transport),
                address,
                request(&initial, HeaderMap::new()).unwrap(),
            ),
            first,
        );
        let response = response.unwrap();
        assert_eq!(response.peer, address);
        let target = initial
            .join(response.head.headers()[header::LOCATION].to_str().unwrap())
            .unwrap();
        drop(response);

        let saved = nix::net::if_::if_nametoindex(client.binding().name()).unwrap();
        let observed_index = AtomicU32::new(saved);
        let attempts = AtomicUsize::new(0);
        let binding = client.binding();
        let observed_index = &observed_index;
        let attempts = &attempts;
        let dial = move |remote| async move {
            let _socket = binding.test_indexed_tcp_socket(remote, || {
                Ok(observed_index.load(Ordering::Relaxed))
            })?;
            attempts.fetch_add(1, Ordering::Relaxed);
            Err(io::Error::from(io::ErrorKind::ConnectionRefused))
        };

        let (resolved, dns_ready) = oneshot::channel();
        let (release, continue_dns) = oneshot::channel();
        let gate = Mutex::new(Some((resolved, continue_dns)));
        let resolver = TestResolver(|name: Name| {
            assert_eq!(name.as_str(), "seed.test");
            let (resolved, continue_dns) = gate.lock().unwrap().take().unwrap();
            Box::pin(async move {
                let addresses = Box::new(std::iter::once(address)) as Addrs;
                resolved.send(()).unwrap();
                continue_dns.await.unwrap();
                Ok(addresses)
            }) as Resolving
        });
        let named = Url::parse(&format!("http://seed.test:{}/range", address.port())).unwrap();
        let replace = async {
            dns_ready.await.unwrap();
            // The name and source address in the old binding remain the same.
            observed_index.store(saved.wrapping_add(1), Ordering::Relaxed);
            release.send(()).unwrap();
        };
        let (result, ()) = tokio::join!(
            client.get_with_dial(&named, HeaderMap::new(), &resolver, None, dial),
            replace,
        );
        assert!(matches!(result, Err(BoundError::Connect(error))
            if error.kind() == io::ErrorKind::AddrNotAvailable));
        for url in [&initial, &target] {
            let result = client
                .get_with_dial(url, HeaderMap::new(), &TestResolver(literal_only), Some(false), dial)
                .await;
            assert!(matches!(result, Err(BoundError::Connect(error))
                if error.kind() == io::ErrorKind::AddrNotAvailable));
        }
        assert!(!client.cancellation().is_cancelled());
        assert_eq!(attempts.load(Ordering::Relaxed), 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelling_pending_dns_drops_the_lookup() {
    timeout(LIMIT, async {
        let cancel = CancellationToken::new();
        let client = client(cancel.clone());
        let (entered, pending) = oneshot::channel();
        let (release, blocked) = oneshot::channel::<()>();
        let gate = Mutex::new(Some((entered, blocked)));
        let resolver = TestResolver(|_: Name| {
            let (entered, blocked) = gate.lock().unwrap().take().unwrap();
            Box::pin(async move {
                entered.send(()).unwrap();
                blocked.await.unwrap();
                Err(io::Error::other("retired lookup resumed").into())
            }) as Resolving
        });
        let named = Url::parse("http://seed.test/range").unwrap();
        let (result, ()) = tokio::join!(
            client.get(&named, HeaderMap::new(), &resolver, None),
            async {
                pending.await.unwrap();
                cancel.cancel();
            }
        );
        assert!(matches!(result, Err(BoundError::Closed)));
        assert!(release.send(()).is_err());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelling_during_tls_drops_the_socket() {
    timeout(LIMIT, async {
        let cancel = CancellationToken::new();
        let client = client(cancel.clone());
        let (transport, mut socket) = duplex(4096);
        let name = ServerName::try_from("tracker.invalid").unwrap();
        let server = async {
            assert_eq!(socket.read_u8().await.unwrap(), 22); // TLS handshake record
            cancel.cancel();
            // The TLS peer never replies, and must still see the client's EOF.
            let mut rest = Vec::new();
            socket.read_to_end(&mut rest).await.unwrap();
        };
        let (result, ()) = tokio::join!(
            client.while_open(client.handshake_tls(name, transport)),
            server
        );
        assert!(matches!(result, Err(BoundError::Closed)));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelling_a_held_body_closes_its_socket() {
    timeout(LIMIT, async {
        let cancel = CancellationToken::new();
        let client = client(cancel.clone());
        let address = "127.0.0.1:8080".parse().unwrap();
        let url = Url::parse("http://127.0.0.1:8080/range").unwrap();
        let (transport, socket) = duplex(1024);
        let (received, awaiting_body) = oneshot::channel();
        let server = async {
            let mut reader = read_head(socket).await;
            reader
                .get_mut()
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nx")
                .await
                .unwrap();
            awaiting_body.await.unwrap();
            cancel.cancel();
            assert_eq!(reader.read(&mut [0]).await.unwrap(), 0);
        };
        let fetch = async {
            let mut response = client
                .send_on(
                    Either::Right(transport),
                    address,
                    request(&url, HeaderMap::new()).unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.chunk().await.unwrap().unwrap(), "x");
            received.send(()).unwrap();
            assert!(matches!(response.chunk().await, Err(BoundError::Closed)));
            // Keep the response alive until the socket has been dropped by cancellation.
            response
        };
        tokio::join!(server, fetch);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelling_a_pending_dial_drops_the_future() {
    timeout(LIMIT, async {
        let cancel = CancellationToken::new();
        let client = client(cancel.clone());
        let url = Url::parse("http://127.0.0.1:8080/range").unwrap();
        let (entered, pending) = oneshot::channel();
        let (release, blocked) = oneshot::channel::<()>();
        let gate = Mutex::new(Some((entered, blocked)));
        let gate = &gate;
        let dial = move |_| async move {
            let (entered, blocked) = gate.lock().unwrap().take().unwrap();
            entered.send(()).unwrap();
            blocked.await.unwrap();
            Err(io::Error::other("retired dial resumed"))
        };
        let (result, ()) = tokio::join!(
            client.get_with_dial(
                &url,
                HeaderMap::new(),
                &TestResolver(literal_only),
                None,
                dial
            ),
            async {
                pending.await.unwrap();
                cancel.cancel();
            },
        );
        assert!(matches!(result, Err(BoundError::Closed)));
        assert!(release.send(()).is_err());
    })
    .await
    .unwrap();
}
