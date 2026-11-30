//! Loopback integration test for the session's metadata download configuration.

#![allow(clippy::unwrap_used)]

use std::time::Duration;

use bytes::{Bytes, BytesMut};
use nt_bencode::OwnedValue;
use nt_core::BLOCK_SIZE;
use nt_metainfo::Magnet;
use nt_session::{EncryptionPolicy, Session, SessionConfig, UtpPolicy, generate_peer_id};
use nt_wire::ut_metadata::{MetadataMessage, serve_request};
use nt_wire::{
    Decoder, EXT_HANDSHAKE_ID, ExtendedHandshake, Handshake, Message, Reserved, UT_METADATA, encode,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[tokio::test]
async fn session_honors_metadata_size_override() {
    let info = Bytes::from(
        OwnedValue::dict()
            .with("name", "example")
            .with("length", 1)
            .with("piece length", i64::from(BLOCK_SIZE))
            .with("pieces", nt_hash::sha1(b"x").0.to_vec())
            .with("padding", vec![0; 20 * 1024 * 1024])
            .to_bytes(),
    );
    let hash = nt_hash::sha1(&info);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let magnet = Magnet::parse(&format!("magnet:?xt=urn:btih:{hash}&x.pe={addr}")).unwrap();
    let session = Session::new(SessionConfig {
        listen_addr: None,
        encryption: EncryptionPolicy::Disabled,
        utp: UtpPolicy::Disabled,
        enable_trackers: false,
        enable_dht: false,
        enable_pex: false,
        enable_portmap: false,
        max_metadata_size: 32 * 1024 * 1024,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    })
    .await
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut download = session.add_magnet(magnet, dir.path()).unwrap();
    let metadata = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::select! {
            result = download.wait_metadata() => result.unwrap(),
            () = serve_metadata(listener, &info) => panic!("peer disconnected before verification"),
        }
    })
    .await
    .expect("metadata download timed out");
    assert_eq!(metadata.raw_info(), info.as_ref());
    session.shutdown().await;
}

async fn serve_metadata(listener: TcpListener, info: &Bytes) {
    const METADATA_ID: u8 = 7;
    let (mut socket, _) = listener.accept().await.unwrap();
    socket.set_nodelay(true).unwrap();
    let mut buf = BytesMut::new();
    let handshake = loop {
        assert_ne!(socket.read_buf(&mut buf).await.unwrap(), 0);
        if let Some(handshake) = Handshake::decode(&mut buf).unwrap() {
            break handshake;
        }
    };
    let ours = Handshake {
        reserved: Reserved::NONE.with_extension_protocol(true),
        peer_id: generate_peer_id(),
        ..handshake
    };
    socket.write_all(&ours.to_bytes()).await.unwrap();
    let extended = ExtendedHandshake {
        m: vec![(UT_METADATA.to_owned(), METADATA_ID)],
        metadata_size: Some(u32::try_from(info.len()).unwrap()),
        ..ExtendedHandshake::default()
    };
    send(&mut socket, &extended.to_message()).await;

    let decoder = Decoder::new();
    let mut remote_id = None;
    loop {
        while let Some(message) = decoder.decode(&mut buf).unwrap() {
            match message {
                Message::Extended {
                    id: EXT_HANDSHAKE_ID,
                    payload,
                } => {
                    remote_id = ExtendedHandshake::decode(&payload)
                        .unwrap()
                        .id_of(UT_METADATA);
                }
                Message::Extended {
                    id: METADATA_ID,
                    payload,
                } => {
                    if let MetadataMessage::Request { piece } =
                        MetadataMessage::decode(payload).unwrap()
                    {
                        let payload = serve_request(info, piece).encode().unwrap();
                        let id = remote_id.expect("the leecher advertises ut_metadata");
                        send(&mut socket, &Message::Extended { id, payload }).await;
                    }
                }
                _ => {}
            }
        }
        if socket.read_buf(&mut buf).await.unwrap() == 0 {
            return;
        }
    }
}

async fn send(socket: &mut TcpStream, msg: &Message) {
    let mut frame = BytesMut::new();
    encode(msg, &mut frame);
    socket.write_all(&frame).await.unwrap();
}
