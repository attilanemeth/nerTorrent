#![allow(clippy::unwrap_used)]

use tokio::io::duplex;

use super::*;

#[tokio::test]
async fn authenticated_negotiation_returns_already_read_tunnel_bytes() {
    let (mut client, mut proxy) = duplex(256);
    let target = TargetAddr::domain("test", 80).unwrap();
    let auth = Credentials::new("user", "secret").unwrap();
    let request = codec::encode_request(&target, Some(&auth), None).unwrap();
    let fake_proxy = async move {
        let expected = b"CONNECT test:80 HTTP/1.1\r\nHost: test:80\r\n\
                         Proxy-Authorization: Basic dXNlcjpzZWNyZXQ=\r\n\r\n";
        let mut received = vec![0; expected.len()];
        proxy.read_exact(&mut received).await.unwrap();
        assert!(received.as_slice() == expected);
        proxy
            .write_all(b"HTTP/1.1 200 OK\r\n\r\n\x00tunnel")
            .await
            .unwrap();
    };
    let handshake = negotiate(&mut client, request);
    let (prefetched, ()) = time::timeout(Duration::from_secs(5), async {
        tokio::join!(handshake, fake_proxy)
    })
    .await
    .unwrap();
    assert_eq!(prefetched.unwrap().as_ref(), b"\x00tunnel");
}

#[tokio::test]
async fn incomplete_response_maps_eof_to_protocol_error() {
    let (mut client, mut proxy) = duplex(64);
    proxy.write_all(b"HTTP/1.1 200 OK\r\nX: v").await.unwrap();
    drop(proxy);
    assert!(matches!(
        read_reply(&mut client).await,
        Err(HttpProxyError::Protocol(CodecError::Truncated))
    ));
}
