#![allow(clippy::unwrap_used)]

use std::{io, net::SocketAddr, time::Duration};

use nt_net::socks5::{
    self, CodecError, Credentials, Socks5Error, Socks5UdpDrops, Socks5UdpError, Socks5UdpSocket,
    TargetAddr,
    codec::{decode_udp_datagram, encode_udp_datagram},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream, UdpSocket},
    sync::oneshot,
    task::JoinHandle,
    time,
};

const LOOPBACK: &str = "127.0.0.1:0";
const DEADLINE: Duration = Duration::from_secs(5);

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

async fn expect_bytes<const N: usize>(stream: &mut TcpStream, expected: &[u8; N]) {
    let mut received = [0; N];
    stream.read_exact(&mut received).await.unwrap();
    assert_eq!(&received, expected);
}

async fn select_no_auth(stream: &mut TcpStream) {
    expect_bytes(stream, b"\x05\x01\x00").await;
    stream.write_all(b"\x05\x00").await.unwrap();
}

async fn select_user_pass(stream: &mut TcpStream, status: u8) {
    expect_bytes(stream, b"\x05\x01\x02").await;
    stream.write_all(b"\x05\x02").await.unwrap();
    let mut received = [0; 13];
    stream.read_exact(&mut received).await.unwrap();
    assert!(received == *b"\x01\x04user\x06secret");
    stream.write_all(&[1, status]).await.unwrap();
}

#[tokio::test]
async fn connect_without_auth_preserves_pipelined_data() {
    let (proxy, server) = fake_proxy(|mut stream| async move {
        select_no_auth(&mut stream).await;
        expect_bytes(&mut stream, b"\x05\x01\x00\x03\x0cexample.test\x1a\xe1").await;
        stream
            .write_all(b"\x05\x00\x00\x01\x7f\x00\x00\x01\x12\x34hello")
            .await
            .unwrap();
        expect_bytes(&mut stream, b"peer").await;
    })
    .await;
    let target = TargetAddr::domain("example.test", 6881).unwrap();
    let mut stream = socks5::connect(proxy, None, target, DEADLINE)
        .await
        .unwrap();
    time::timeout(DEADLINE, expect_bytes(&mut stream, b"hello"))
        .await
        .unwrap();
    stream.write_all(b"peer").await.unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn connect_with_username_password() {
    let (proxy, server) = fake_proxy(|mut stream| async move {
        select_user_pass(&mut stream, 0).await;
        expect_bytes(
            &mut stream,
            b"\x05\x01\x00\x04\x20\x01\x0d\xb8\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x42\x01\xbb",
        )
        .await;
        for byte in b"\x05\x00\x00\x03\x09localhost\x12\x34" {
            stream.write_all(&[*byte]).await.unwrap();
            tokio::task::yield_now().await;
        }
    })
    .await;
    let target = TargetAddr::from("[2001:db8::42]:443".parse::<SocketAddr>().unwrap());
    let creds = Credentials::new("user", "secret").unwrap();
    let _stream = socks5::connect(proxy, Some(creds), target, DEADLINE)
        .await
        .unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn authentication_failure_stops_before_connect_request() {
    let (proxy, server) = fake_proxy(|mut stream| async move {
        select_user_pass(&mut stream, 7).await;
        assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
    })
    .await;
    let target = TargetAddr::domain("example.test", 80).unwrap();
    let creds = Credentials::new("user", "secret").unwrap();
    let error = socks5::connect(proxy, Some(creds), target, DEADLINE)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        Socks5Error::Protocol(CodecError::AuthRejected(7))
    ));
    server.await.unwrap();
}

#[tokio::test]
async fn incomplete_command_reply_at_eof_is_truncated() {
    let (proxy, server) = fake_proxy(|mut stream| async move {
        select_no_auth(&mut stream).await;
        expect_bytes(&mut stream, b"\x05\x01\x00\x01\xc0\x00\x02\x01\x00\x50").await;
        stream
            .write_all(b"\x05\x00\x00\x03\x09local")
            .await
            .unwrap();
    })
    .await;
    let target = TargetAddr::from("192.0.2.1:80".parse::<SocketAddr>().unwrap());
    let error = socks5::connect(proxy, None, target, DEADLINE)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        Socks5Error::Protocol(CodecError::Truncated)
    ));
    server.await.unwrap();
}

#[tokio::test]
async fn handshake_timeout_closes_control_stream() {
    let (proxy, server) = fake_proxy(|mut stream| async move {
        expect_bytes(&mut stream, b"\x05\x01\x00").await;
        assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
    })
    .await;
    let target = TargetAddr::domain("example.test", 80).unwrap();
    let error = socks5::connect(proxy, None, target, Duration::from_millis(200))
        .await
        .unwrap_err();
    assert!(matches!(error, Socks5Error::Timeout));
    server.await.unwrap();
}

async fn udp_round_trip(relay_host: &[u8]) {
    let relay = UdpSocket::bind(LOOPBACK).await.unwrap();
    let relay_addr = relay.local_addr().unwrap();
    let mut reply = [b"\x05\x00\x00".as_slice(), relay_host].concat();
    reply.extend_from_slice(&relay_addr.port().to_be_bytes());
    let (proxy, server) = fake_proxy(move |mut control| async move {
        select_no_auth(&mut control).await;
        expect_bytes(&mut control, b"\x05\x03\x00\x01\x00\x00\x00\x00\x00\x00").await;
        control.write_all(&reply).await.unwrap();

        let mut bytes = [0; 128];
        let (len, source) = relay.recv_from(&mut bytes).await.unwrap();
        assert_eq!(
            &bytes[..len],
            b"\x00\x00\x00\x03\x0cexample.test\x1a\xe1ping"
        );
        assert_eq!(
            control.try_read(&mut [0]).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        relay
            .send_to(b"\x00\x00\x00\x01\xc0\x00\x02\x01\x1a\xe1pong", source)
            .await
            .unwrap();
        assert_eq!(control.read(&mut [0]).await.unwrap(), 0);
    })
    .await;

    let association = socks5::udp_associate(proxy, None, DEADLINE).await.unwrap();
    assert_eq!(association.relay, relay_addr);
    assert_eq!(association.socket.peer_addr().unwrap(), relay_addr);
    let target = TargetAddr::domain("example.test", 6881).unwrap();
    let mut encoded = Vec::new();
    encode_udp_datagram(&target, b"ping", &mut encoded);
    association.socket.send(&encoded).await.unwrap();
    let mut bytes = [0; 128];
    let len = time::timeout(DEADLINE, association.socket.recv(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    let (source, payload) = decode_udp_datagram(&bytes[..len]).unwrap();
    assert_eq!(
        source,
        TargetAddr::from("192.0.2.1:6881".parse::<SocketAddr>().unwrap())
    );
    assert_eq!(payload, b"pong");
    drop(association);
    server.await.unwrap();
}

#[tokio::test]
async fn udp_associate_with_wildcard_relay() {
    udp_round_trip(b"\x01\x00\x00\x00\x00").await;
}

#[tokio::test]
async fn udp_associate_with_domain_relay() {
    udp_round_trip(b"\x03\x09localhost").await;
}

async fn fake_udp_proxy<F, Fut>(serve: F) -> (SocketAddr, JoinHandle<()>)
where
    F: FnOnce(TcpStream, UdpSocket) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let relay = UdpSocket::bind(LOOPBACK).await.unwrap();
    let port = relay.local_addr().unwrap().port().to_be_bytes();
    fake_proxy(move |mut control| async move {
        select_no_auth(&mut control).await;
        expect_bytes(&mut control, b"\x05\x03\x00\x01\x00\x00\x00\x00\x00\x00").await;
        control
            .write_all(&[5, 0, 0, 1, 127, 0, 0, 1, port[0], port[1]])
            .await
            .unwrap();
        serve(control, relay).await;
    })
    .await
}

const RELAY_REPLY: &[u8] = b"\x00\x00\x00\x01\xc0\x00\x02\x01\x1a\xe1pong";
const TARGET: SocketAddr = SocketAddr::new(
    std::net::IpAddr::V4(std::net::Ipv4Addr::new(192, 0, 2, 1)),
    6881,
);

#[tokio::test]
async fn udp_socket_round_trips_through_split_halves() {
    let (proxy, server) = fake_udp_proxy(|mut control, relay| async move {
        let mut packet = [0; 64];
        let (len, client) = relay.recv_from(&mut packet).await.unwrap();
        assert_eq!(
            &packet[..len],
            b"\x00\x00\x00\x03\x0cexample.test\x1a\xe1ping"
        );
        // An IPv4 relay can return a packet with an IPv6 source in its header.
        relay
            .send_to(
                b"\x00\x00\x00\x04\x20\x01\x0d\xb8\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x42\x1a\xe1pong",
                client,
            )
            .await
            .unwrap();
        assert_eq!(control.read(&mut [0]).await.unwrap(), 0);
    })
    .await;

    let mut socket = Socks5UdpSocket::associate(proxy, None, DEADLINE)
        .await
        .unwrap();
    let (mut sender, mut receiver) = socket.split();
    let dest = TargetAddr::domain("example.test", 6881).unwrap();
    let (sent, received) = time::timeout(DEADLINE, async {
        tokio::join!(sender.send_to(b"ping", dest), receiver.recv_from())
    })
    .await
    .unwrap();
    sent.unwrap();
    let (payload, source) = received.unwrap();
    assert_eq!(source, "[2001:db8::42]:6881".parse::<SocketAddr>().unwrap());
    assert_eq!(&payload[..], b"pong");
    drop(socket);
    server.await.unwrap();
}

#[tokio::test]
async fn udp_socket_ignores_datagrams_from_other_senders() {
    let (sent, client_ready) = oneshot::channel();
    let (proxy, server) = fake_udp_proxy(|mut control, relay| async move {
        let client = client_ready.await.unwrap();
        relay.send_to(RELAY_REPLY, client).await.unwrap();
        assert_eq!(control.read(&mut [0]).await.unwrap(), 0);
    })
    .await;
    let association = socks5::udp_associate(proxy, None, DEADLINE).await.unwrap();
    let client = association.socket.local_addr().unwrap();
    let mut socket = Socks5UdpSocket::from_association(association).unwrap();
    let outsider = UdpSocket::bind(LOOPBACK).await.unwrap();
    outsider
        .send_to(b"\x00\x00\x00\x01\xc0\x00\x02\x01\x1a\xe1foreign", client)
        .await
        .unwrap();
    assert!(
        time::timeout(Duration::from_millis(50), socket.recv_from())
            .await
            .is_err()
    );

    sent.send(client).unwrap();
    let (payload, source) = time::timeout(DEADLINE, socket.recv_from())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(source, TARGET);
    assert_eq!(&payload[..], b"pong");
    assert_eq!(socket.drop_counts(), Socks5UdpDrops::default());
    drop(socket);
    server.await.unwrap();
}

#[tokio::test]
async fn udp_socket_counts_invalid_relay_datagrams_and_continues() {
    let (proxy, server) = fake_udp_proxy(|mut control, relay| async move {
        let mut packet = [0; 64];
        let (len, client) = relay.recv_from(&mut packet).await.unwrap();
        assert_eq!(&packet[..len], b"\x00\x00\x00\x01\xc0\x00\x02\x01\x1a\xe1");
        for packet in [
            b"\x01\x00\x00\x01\xc0\x00\x02\x01\x1a\xe1".as_slice(),
            b"\x00\x00\x00\x01",
            b"\x00\x00\x81\x01\xc0\x00\x02\x01\x1a\xe1",
            b"\x00\x00\x00\x03\x0cexample.test\x1a\xe1",
            RELAY_REPLY,
        ] {
            relay.send_to(packet, client).await.unwrap();
        }
        assert_eq!(control.read(&mut [0]).await.unwrap(), 0);
    })
    .await;

    let mut socket = Socks5UdpSocket::associate(proxy, None, DEADLINE)
        .await
        .unwrap();
    socket.send_to(b"", TARGET).await.unwrap();
    let (payload, source) = time::timeout(DEADLINE, socket.recv_from())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(source, TARGET);
    assert_eq!(&payload[..], b"pong");
    assert_eq!(
        socket.drop_counts(),
        Socks5UdpDrops {
            malformed: 2,
            fragmented: 1,
            domain_source: 1
        }
    );
    drop(socket);
    server.await.unwrap();
}

#[tokio::test]
async fn udp_socket_control_close_wakes_receive_and_disables_both_directions() {
    let (close, close_requested) = oneshot::channel();
    let (proxy, server) = fake_udp_proxy(|mut control, _relay| async move {
        close_requested.await.unwrap();
        control.shutdown().await.unwrap();
    })
    .await;
    let mut socket = Socks5UdpSocket::associate(proxy, None, DEADLINE)
        .await
        .unwrap();
    let (received, ()) = time::timeout(DEADLINE, async {
        tokio::join!(biased; socket.recv_from(), async { close.send(()).unwrap() })
    })
    .await
    .unwrap();
    assert!(matches!(received, Err(Socks5UdpError::AssociationClosed)));
    time::timeout(DEADLINE, socket.closed()).await.unwrap();
    assert!(matches!(
        socket.send_to(b"late", TARGET).await,
        Err(Socks5UdpError::AssociationClosed)
    ));
    assert!(matches!(
        socket.recv_from().await,
        Err(Socks5UdpError::AssociationClosed)
    ));
    server.await.unwrap();
}

#[tokio::test]
async fn udp_socket_send_limit_includes_socks5_header() {
    let (proxy, server) = fake_udp_proxy(|mut control, relay| async move {
        let mut packet = [0; 128];
        let (len, _) = relay.recv_from(&mut packet).await.unwrap();
        assert_eq!(
            &packet[..len],
            b"\x00\x00\x00\x01\xc0\x00\x02\x01\x1a\xe1ping"
        );
        assert_eq!(control.read(&mut [0]).await.unwrap(), 0);
    })
    .await;
    let mut socket = Socks5UdpSocket::associate(proxy, None, DEADLINE)
        .await
        .unwrap();
    let payload = vec![0; 65_498];
    assert!(matches!(
        socket.send_to(&payload, TARGET).await,
        Err(Socks5UdpError::PayloadTooLarge {
            size: 65_498,
            max: 65_497
        })
    ));
    socket.send_to(b"ping", TARGET).await.unwrap();
    drop(socket);
    server.await.unwrap();
}
