#![allow(clippy::unwrap_used)]

use std::{net::SocketAddr, time::Duration};

use nt_net::http_proxy::{self, CodecError, Credentials, HttpProxyError, ReplyError, TargetAddr};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time,
};

const LOOPBACK: &str = "127.0.0.1:0";
const DEADLINE: Duration = Duration::from_secs(5);
const REQUEST: &[u8] = b"CONNECT example.test:443 HTTP/1.1\r\nHost: example.test:443\r\n\r\n";

fn target() -> TargetAddr {
    TargetAddr::domain("example.test", 443).unwrap()
}

async fn fake_proxy<F, Fut>(serve: F) -> (SocketAddr, JoinHandle<()>)
where
    F: FnOnce(TcpStream) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        time::timeout(DEADLINE, async {
            let (stream, _) = listener.accept().await.unwrap();
            serve(stream).await;
        })
        .await
        .unwrap();
    });
    (address, server)
}

async fn expect_request(stream: &mut TcpStream, expected: &[u8]) {
    let mut request = vec![0; expected.len()];
    stream.read_exact(&mut request).await.unwrap();
    assert!(request == expected);
}

#[tokio::test]
async fn connect_without_auth() {
    let (proxy, server) = fake_proxy(|mut stream| async move {
        expect_request(&mut stream, REQUEST).await;
        stream.write_all(b"HTTP/1.1 200 OK\r\n\r\n").await.unwrap();
        expect_request(&mut stream, b"peer").await;
    })
    .await;
    let (mut stream, prefetched) = http_proxy::connect(proxy, target(), None, DEADLINE)
        .await
        .unwrap();
    assert!(prefetched.is_empty());
    stream.write_all(b"peer").await.unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn connect_with_basic_auth() {
    let (proxy, server) = fake_proxy(|mut stream| async move {
        expect_request(
            &mut stream,
            b"CONNECT example.test:443 HTTP/1.1\r\nHost: example.test:443\r\n\
              Proxy-Authorization: Basic dXNlcjpzZWNyZXQ=\r\n\r\n",
        )
        .await;
        for part in [b"HTTP/1.0 ".as_slice(), b"200 OK\r\n\r", b"\n"] {
            stream.write_all(part).await.unwrap();
            tokio::task::yield_now().await;
        }
    })
    .await;
    let auth = Credentials::new("user", "secret").unwrap();
    let (_, prefetched) = http_proxy::connect(proxy, target(), Some(auth), DEADLINE)
        .await
        .unwrap();
    assert!(prefetched.is_empty());
    server.await.unwrap();
}

#[tokio::test]
async fn connect_reports_proxy_auth_required() {
    let (proxy, server) = fake_proxy(|mut stream| async move {
        expect_request(&mut stream, REQUEST).await;
        stream
            .write_all(b"HTTP/1.1 407 Authentication Required\r\nProxy-Authenticate: Basic realm=\"test\"\r\n\r\n")
            .await
            .unwrap();
    })
    .await;
    let error = http_proxy::connect(proxy, target(), None, DEADLINE)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        HttpProxyError::Protocol(CodecError::Reply(ReplyError::ProxyAuthRequired {
            proxy_authenticate: Some(value),
        })) if value.as_ref() == b"Basic realm=\"test\""
    ));
    server.await.unwrap();
}

#[tokio::test]
async fn connect_reports_early_close() {
    let (proxy, server) = fake_proxy(|mut stream| async move {
        expect_request(&mut stream, REQUEST).await;
        stream.write_all(b"HTTP/1.1 200 OK\r\n").await.unwrap();
    })
    .await;
    let error = http_proxy::connect(proxy, target(), None, DEADLINE)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        HttpProxyError::Protocol(CodecError::Truncated)
    ));
    server.await.unwrap();
}

#[tokio::test]
async fn connect_preserves_data_sent_with_the_response() {
    let (proxy, server) = fake_proxy(|mut stream| async move {
        expect_request(&mut stream, REQUEST).await;
        stream
            .write_all(b"HTTP/1.1 200 OK\r\n\r\n\x00peer data")
            .await
            .unwrap();
    })
    .await;
    let (mut stream, prefetched) = http_proxy::connect(proxy, target(), None, DEADLINE)
        .await
        .unwrap();
    // TCP may split the proxy's write at any point.
    let mut data = prefetched.to_vec();
    time::timeout(DEADLINE, stream.read_to_end(&mut data))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(data, b"\x00peer data");
    server.await.unwrap();
}
