#![allow(clippy::unwrap_used)]

use tokio::io::duplex;

use super::*;

#[tokio::test]
async fn authenticated_negotiation_preserves_bytes_after_reply() {
    let (mut client, mut server) = duplex(512);
    let target = TargetAddr::domain("test", 80).unwrap();
    let auth = Credentials::new("user", "secret").unwrap();

    let fake_proxy = async move {
        let mut greeting = [0; 3];
        server.read_exact(&mut greeting).await.unwrap();
        assert_eq!(greeting, [5, 1, 2]);
        server.write_all(&[5, 2]).await.unwrap();

        let mut auth_request = [0; 13];
        server.read_exact(&mut auth_request).await.unwrap();
        assert!(auth_request == *b"\x01\x04user\x06secret");
        server.write_all(&[1, 0]).await.unwrap();

        let mut request = [0; 11];
        server.read_exact(&mut request).await.unwrap();
        assert_eq!(&request, b"\x05\x01\x00\x03\x04test\x00\x50");
        server
            .write_all(b"\x05\x00\x00\x01\xc0\x00\x02\x01\x12\x34peer-data")
            .await
            .unwrap();
    };
    let handshake = negotiate(&mut client, Some(auth), Command::Connect, &target);
    let (bound, ()) = time::timeout(Duration::from_secs(5), async {
        tokio::join!(handshake, fake_proxy)
    })
    .await
    .unwrap();
    assert_eq!(
        bound.unwrap(),
        TargetAddr::Ip([192, 0, 2, 1].into(), 0x1234)
    );
    let mut remaining = Vec::new();
    client.read_to_end(&mut remaining).await.unwrap();
    assert_eq!(remaining, b"peer-data");
}

#[tokio::test]
async fn incomplete_command_reply_maps_eof_to_protocol_error() {
    let (mut client, mut server) = duplex(16);
    server.write_all(b"\x05\x00\x00\x03\x05name").await.unwrap();
    drop(server);
    assert!(matches!(
        read_reply(&mut client).await,
        Err(Socks5Error::Protocol(CodecError::Truncated))
    ));
}
