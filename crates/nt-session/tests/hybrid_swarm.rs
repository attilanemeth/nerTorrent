//! Hybrid discovery and transfers using only loopback peers and trackers.

#![allow(clippy::unwrap_used)]

use std::net::{SocketAddr, SocketAddrV4};
use std::path::Path;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use nt_bencode::OwnedValue;
use nt_core::{BLOCK_SIZE, BlockRef, Id20, InfoHash, PieceIndex};
use nt_metainfo::builder::{BuildOptions as MetainfoOptions, PieceSize, TorrentFormat};
use nt_metainfo::{Magnet, Metainfo};
use nt_session::{
    DetailInclude, EncryptionPolicy, Session, SessionConfig, TorrentHandle, TorrentState, UtpPolicy,
};
use nt_storage::create::{BuildInput, BuildOptions, CancellationToken, build_torrent};
use nt_tracker::http::percent_encode_into;
use nt_wire::pex::{PeerFlags, PexMessage, PexPeer};
use nt_wire::ut_metadata::{MetadataMessage, serve_request};
use nt_wire::{
    Decoder, EXT_HANDSHAKE_ID, ExtendedHandshake, Handshake, Message, Reserved, UT_METADATA,
    UT_PEX, encode,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::timeout;

const TIMEOUT: Duration = Duration::from_secs(15);
const LISTEN: &str = "127.0.0.1:0";

fn hybrid(dir: &Path) -> Metainfo {
    let file = dir.join("hybrid.bin");
    std::fs::write(&file, b"one piece in both swarms").unwrap();
    let options = BuildOptions {
        metainfo: MetainfoOptions {
            format: TorrentFormat::Hybrid,
            ..MetainfoOptions::default()
        },
        ..BuildOptions::default()
    };
    let built = build_torrent(
        BuildInput::Path(file),
        options,
        &CancellationToken::default(),
        |_| {},
    )
    .unwrap();
    built.torrent.metainfo
}

fn config(enable_trackers: bool) -> SessionConfig {
    SessionConfig {
        listen_addr: Some(LISTEN.parse().unwrap()),
        encryption: EncryptionPolicy::Disabled,
        utp: UtpPolicy::Disabled,
        enable_dht: false,
        enable_lsd: false,
        enable_portmap: false,
        enable_trackers,
        allow_local_trackers: true,
        tracker_scrape_interval: Duration::ZERO,
        ..SessionConfig::default()
    }
}

struct Peer {
    stream: TcpStream,
    buf: BytesMut,
    decoder: Decoder,
}

impl Peer {
    fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            buf: BytesMut::new(),
            decoder: Decoder::default(),
        }
    }

    async fn fill(&mut self) {
        assert_ne!(
            self.stream.read_buf(&mut self.buf).await.unwrap(),
            0,
            "peer closed"
        );
    }

    async fn recv_handshake(&mut self) -> Handshake {
        loop {
            if let Some(hs) = Handshake::decode(&mut self.buf).unwrap() {
                return hs;
            }
            self.fill().await;
        }
    }

    async fn send_handshake(&mut self, info_hash: Id20, v2_upgrade: bool) {
        let reserved = Reserved::NONE
            .with_extension_protocol(true)
            .with_v2(v2_upgrade);
        self.send_handshake_with(info_hash, reserved).await;
    }

    async fn send_handshake_with(&mut self, info_hash: Id20, reserved: Reserved) {
        let hs = Handshake {
            reserved,
            info_hash,
            peer_id: nt_session::generate_peer_id(),
        };
        self.stream.write_all(&hs.to_bytes()).await.unwrap();
    }

    async fn recv_message(&mut self) -> Message {
        loop {
            if let Some(msg) = self.decoder.decode(&mut self.buf).unwrap() {
                return msg;
            }
            self.fill().await;
        }
    }

    async fn extensions(&mut self) -> ExtendedHandshake {
        loop {
            if let Message::Extended {
                id: EXT_HANDSHAKE_ID,
                payload,
            } = self.recv_message().await
            {
                return ExtendedHandshake::decode(&payload).unwrap();
            }
        }
    }

    async fn send(&mut self, msg: Message) {
        let mut buf = BytesMut::new();
        encode(&msg, &mut buf);
        self.stream.write_all(&buf).await.unwrap();
    }
}

async fn check_incoming(addr: SocketAddr, sent: Id20, wants_upgrade: bool, reply: Id20, size: u32) {
    let mut peer = Peer::new(TcpStream::connect(addr).await.unwrap());
    peer.send_handshake(sent, wants_upgrade).await;
    let hs = peer.recv_handshake().await;
    assert_eq!(hs.info_hash, reply);
    assert_eq!(peer.extensions().await.metadata_size, Some(size));
}

async fn ready(handle: &mut TorrentHandle) {
    loop {
        let stats = handle.stats();
        assert_ne!(stats.state, TorrentState::Error, "{:?}", stats.error);
        if !stats.queued
            && matches!(
                stats.state,
                TorrentState::Downloading | TorrentState::Seeding
            )
        {
            return;
        }
        assert!(handle.changed().await);
    }
}

#[tokio::test]
async fn initial_check_rejects_conflicting_hybrid_file_root() {
    let dir = tempfile::tempdir().unwrap();
    let payload = b"local";
    std::fs::write(dir.path().join("payload.bin"), payload).unwrap();
    let mut raw = b"d9:file treed11:payload.bind0:d6:lengthi5e11:pieces root32:".to_vec();
    raw.extend_from_slice(nt_hash::sha256(b"other").as_bytes());
    raw.extend_from_slice(
        b"eee6:lengthi5e12:meta versioni2e4:name11:payload.bin12:piece lengthi16384e6:pieces20:",
    );
    raw.extend_from_slice(nt_hash::sha1(payload).as_bytes());
    raw.push(b'e');
    let meta = Metainfo::from_info_bytes(&raw).unwrap();
    assert_eq!(meta.num_pieces(), 1);
    assert!(meta.piece_layer(0).is_none());
    // This exercises the disk checker on a magnet-style dictionary with no piece layers.
    let session = Session::new(SessionConfig {
        listen_addr: None,
        utp: UtpPolicy::Disabled,
        enable_dht: false,
        enable_lsd: false,
        enable_portmap: false,
        enable_trackers: false,
        ..SessionConfig::default()
    })
    .await
    .unwrap();
    let mut handle = session.add_torrent(meta, dir.path()).unwrap();
    let stats = timeout(TIMEOUT, handle.wait_complete()).await.unwrap();
    assert_eq!(stats.state, TorrentState::Error, "{stats:?}");
    assert_eq!(stats.pieces_have, 0);
    assert!(stats.error.unwrap().contains("inconsistent hybrid torrent"));
    handle.shutdown().await;
}

#[tokio::test]
async fn initial_check_rejects_conflicting_hybrid_piece_hashes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hybrid.bin");
    let v2_data = vec![0x62; (2 * BLOCK_SIZE + 423) as usize];
    std::fs::write(&path, &v2_data).unwrap();
    let built = build_torrent(
        BuildInput::Path(path.clone()),
        BuildOptions {
            metainfo: MetainfoOptions {
                format: TorrentFormat::Hybrid,
                piece_size: PieceSize::Bytes(BLOCK_SIZE),
                ..MetainfoOptions::default()
            },
            ..BuildOptions::default()
        },
        &CancellationToken::default(),
        |_| {},
    )
    .unwrap();
    let mut v1_data = v2_data.clone();
    v1_data[0] ^= 1;
    let OwnedValue::Dict(mut torrent) = nt_bencode::decode(built.torrent.bytes())
        .unwrap()
        .to_owned_value()
    else {
        panic!("torrent is not a dictionary");
    };
    let Some(OwnedValue::Dict(info)) = torrent.get_mut(b"info".as_slice()) else {
        panic!("no info dictionary");
    };
    let Some(OwnedValue::Bytes(hashes)) = info.get_mut(b"pieces".as_slice()) else {
        panic!("no v1 piece hashes");
    };
    hashes[..Id20::LEN].copy_from_slice(nt_hash::sha1(&v1_data[..BLOCK_SIZE as usize]).as_bytes());
    let meta = Metainfo::from_bytes(&OwnedValue::Dict(torrent).to_bytes()).unwrap();
    assert!(meta.piece_layer(0).is_some());

    for data in [v1_data, v2_data] {
        std::fs::write(&path, data).unwrap();
        let session = Session::new(config(false)).await.unwrap();
        let mut handle = session.add_torrent(meta.clone(), dir.path()).unwrap();
        let stats = timeout(TIMEOUT, async {
            loop {
                let stats = handle.stats();
                if stats.state != TorrentState::Checking {
                    break stats;
                }
                assert!(handle.changed().await);
            }
        })
        .await
        .unwrap();
        assert_eq!(stats.state, TorrentState::Error, "{stats:?}");
        assert!(stats.error.unwrap().contains("inconsistent hybrid torrent"));
        assert!(stats.pieces_have < meta.num_pieces());
        assert_eq!(stats.hash_failures, 0);
        handle.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ranged_check_of_oversized_hybrid_pieces_verifies_both_hashes() {
    // 2 MiB pieces with a 512 KiB store: the check reads each piece in ranges and must
    // still feed both the SHA-1 and the v2 Merkle digest.
    let piece = 2 * 1024 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hybrid.bin");
    let v2_data: Vec<u8> = (0..piece + piece / 2 + 777)
        .map(|i| (i * 31 % 251) as u8)
        .collect();
    std::fs::write(&path, &v2_data).unwrap();
    let built = build_torrent(
        BuildInput::Path(path.clone()),
        BuildOptions {
            metainfo: MetainfoOptions {
                format: TorrentFormat::Hybrid,
                piece_size: PieceSize::Bytes(piece as u32),
                ..MetainfoOptions::default()
            },
            ..BuildOptions::default()
        },
        &CancellationToken::default(),
        |_| {},
    )
    .unwrap();
    let good = built.torrent.metainfo.clone();
    assert!(good.piece_layer(0).is_some());
    let mut v1_data = v2_data.clone();
    v1_data[piece - 1] ^= 1; // in the last 256 KiB range of piece 0
    let OwnedValue::Dict(mut torrent) = nt_bencode::decode(built.torrent.bytes())
        .unwrap()
        .to_owned_value()
    else {
        panic!("torrent is not a dictionary");
    };
    let Some(OwnedValue::Dict(info)) = torrent.get_mut(b"info".as_slice()) else {
        panic!("no info dictionary");
    };
    let Some(OwnedValue::Bytes(hashes)) = info.get_mut(b"pieces".as_slice()) else {
        panic!("no v1 piece hashes");
    };
    hashes[..Id20::LEN].copy_from_slice(nt_hash::sha1(&v1_data[..piece]).as_bytes());
    let conflicting = Metainfo::from_bytes(&OwnedValue::Dict(torrent).to_bytes()).unwrap();

    for (meta, data, consistent) in [
        (&good, &v2_data, true),
        (&conflicting, &v1_data, false),
        (&conflicting, &v2_data, false),
    ] {
        std::fs::write(&path, data).unwrap();
        let session = Session::new(SessionConfig {
            store_buffer_bytes: 512 * 1024,
            ..config(false)
        })
        .await
        .unwrap();
        let mut handle = session.add_torrent(meta.clone(), dir.path()).unwrap();
        let stats = timeout(Duration::from_secs(60), async {
            loop {
                let stats = handle.stats();
                if stats.state != TorrentState::Checking {
                    break stats;
                }
                assert!(handle.changed().await);
            }
        })
        .await
        .unwrap();
        if consistent {
            assert_eq!(stats.state, TorrentState::Seeding, "{stats:?}");
            assert_eq!(stats.pieces_have, meta.num_pieces());
        } else {
            assert_eq!(stats.state, TorrentState::Error, "{stats:?}");
            assert!(stats.error.unwrap().contains("inconsistent hybrid torrent"));
            assert!(stats.pieces_have < meta.num_pieces());
        }
        handle.shutdown().await;
    }
}

#[tokio::test]
async fn incoming_v1_v2_and_upgrade_route_to_the_same_torrent() {
    timeout(TIMEOUT, async {
        let dir = tempfile::tempdir().unwrap();
        let meta = hybrid(dir.path());
        let v1 = meta.info_hash.v1_swarm_id().unwrap();
        let v2 = meta.info_hash.v2_swarm_id().unwrap();
        let size = meta.raw_info().len() as u32;
        let session = Session::new(config(false)).await.unwrap();
        let mut handle = session.add_torrent(meta, dir.path()).unwrap();
        ready(&mut handle).await;
        let addr = session.local_addr().unwrap();
        check_incoming(addr, v1, false, v1, size).await;
        check_incoming(addr, v2, false, v2, size).await;
        check_incoming(addr, v1, true, v2, size).await;
        handle.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn outgoing_v1_upgrade_is_accepted_and_pex_inherits_v2() {
    timeout(TIMEOUT, async {
        let dir = tempfile::tempdir().unwrap();
        let save = tempfile::tempdir().unwrap();
        let meta = hybrid(dir.path());
        let v1 = meta.info_hash.v1_swarm_id().unwrap();
        let v2 = meta.info_hash.v2_swarm_id().unwrap();
        let session = Session::new(config(false)).await.unwrap();
        let mut handle = session.add_torrent(meta, save.path()).unwrap();
        ready(&mut handle).await;
        let relay = TcpListener::bind(LISTEN).await.unwrap();
        let discovered = TcpListener::bind(LISTEN).await.unwrap();
        handle.add_peers(vec![relay.local_addr().unwrap()]).await;
        let mut peer = Peer::new(relay.accept().await.unwrap().0);
        let hs = peer.recv_handshake().await;
        assert_eq!(hs.info_hash, v1);
        assert!(hs.reserved.supports_v2());

        peer.send_handshake(v2, false).await;
        let pex_id = peer.extensions().await.id_of(UT_PEX).unwrap();
        peer.send(
            ExtendedHandshake {
                m: vec![(UT_PEX.to_owned(), 9)],
                ..ExtendedHandshake::default()
            }
            .to_message(),
        )
        .await;
        let pex = PexMessage {
            added: vec![PexPeer {
                addr: discovered.local_addr().unwrap(),
                flags: PeerFlags::from_bits(0),
            }],
            dropped: Vec::new(),
        };
        peer.send(Message::Extended {
            id: pex_id,
            payload: Bytes::from(pex.encode()),
        })
        .await;
        let mut next = Peer::new(discovered.accept().await.unwrap().0);
        let hs = next.recv_handshake().await;
        assert_eq!(hs.info_hash, v2);
        assert!(!hs.reserved.supports_v2());
        handle.shutdown().await;
    })
    .await
    .unwrap();
}

async fn tracker(
    info_hash: InfoHash,
    v2_peer: Option<SocketAddrV4>,
) -> (String, mpsc::Receiver<Id20>) {
    let listener = TcpListener::bind(LISTEN).await.unwrap();
    let url = format!("http://{}/announce", listener.local_addr().unwrap());
    let (seen, rx) = mpsc::channel(16);
    tokio::spawn(async move {
        let ids: Vec<_> = info_hash
            .swarm_ids()
            .map(|(_, id)| {
                let mut param = String::from("info_hash=");
                percent_encode_into(&mut param, &id.0);
                (id, param)
            })
            .collect();
        let v2 = info_hash.v2_swarm_id().unwrap();
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut request = BytesMut::new();
            while !request.windows(4).any(|part| part == b"\r\n\r\n") {
                if stream.read_buf(&mut request).await.unwrap() == 0 {
                    break;
                }
            }
            let text = std::str::from_utf8(&request).unwrap();
            let query = text
                .split_whitespace()
                .nth(1)
                .unwrap_or_default()
                .split_once('?');
            let id = query.and_then(|(_, query)| {
                ids.iter()
                    .find(|(_, param)| query.split('&').any(|p| p == param))
                    .map(|(id, _)| *id)
            });
            let Some(id) = id else {
                continue;
            };
            let mut peers = Vec::new();
            let (_, query) = query.unwrap();
            if query.split('&').any(|p| p == "event=started") {
                let _ = seen.try_send(id);
                if id == v2
                    && let Some(v2_peer) = v2_peer
                {
                    peers.extend(v2_peer.ip().octets());
                    peers.extend(v2_peer.port().to_be_bytes());
                }
            }
            let body = OwnedValue::dict()
                .with("interval", 600_i64)
                .with("peers", peers)
                .to_bytes();
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            if stream.write_all(headers.as_bytes()).await.is_ok() {
                let _ = stream.write_all(&body).await;
            }
        }
    });
    (url, rx)
}

async fn expect_both_announces(mut seen: mpsc::Receiver<Id20>, hash: InfoHash) {
    let mut ids = [seen.recv().await.unwrap(), seen.recv().await.unwrap()];
    ids.sort_unstable_by_key(|id| id.0);
    let mut expected = [hash.v1_swarm_id().unwrap(), hash.v2_swarm_id().unwrap()];
    expected.sort_unstable_by_key(|id| id.0);
    assert_eq!(ids, expected);
}

fn ipv4(listener: &TcpListener) -> SocketAddrV4 {
    let SocketAddr::V4(addr) = listener.local_addr().unwrap() else {
        panic!("expected an IPv4 listener")
    };
    addr
}

#[tokio::test]
async fn tracker_announces_both_swarms_and_dials_v2_referrals_with_v2() {
    timeout(TIMEOUT, async {
        let dir = tempfile::tempdir().unwrap();
        let save = tempfile::tempdir().unwrap();
        let mut meta = hybrid(dir.path());
        let hash = meta.info_hash;
        let listener = TcpListener::bind(LISTEN).await.unwrap();
        let (url, seen) = tracker(hash, Some(ipv4(&listener))).await;
        meta.trackers = vec![vec![url]];
        let session = Session::new(config(true)).await.unwrap();
        let handle = session.add_torrent(meta, save.path()).unwrap();
        expect_both_announces(seen, hash).await;
        let mut peer = Peer::new(listener.accept().await.unwrap().0);
        let hs = peer.recv_handshake().await;
        assert_eq!(hs.info_hash, hash.v2_swarm_id().unwrap());
        assert!(!hs.reserved.supports_v2());
        peer.send_handshake(hs.info_hash, false).await;
        peer.extensions().await;
        let detail = handle
            .detail(DetailInclude {
                trackers: true,
                ..DetailInclude::default()
            })
            .await
            .unwrap();
        assert_eq!(detail.trackers.len(), 1);
        handle.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn hybrid_magnet_fetches_metadata_from_a_peer_only_in_v2() {
    timeout(TIMEOUT, async {
        let dir = tempfile::tempdir().unwrap();
        let save = tempfile::tempdir().unwrap();
        let meta = hybrid(dir.path());
        let hash = meta.info_hash;
        let v1 = hash.v1_swarm_id().unwrap();
        let v2 = hash.v2_swarm_id().unwrap();
        let listener = TcpListener::bind(LISTEN).await.unwrap();
        let (url, seen) = tracker(hash, Some(ipv4(&listener))).await;
        let uri = format!(
            "magnet:?xt=urn:btih:{v1}&xt=urn:btmh:1220{}",
            hash.v2().unwrap()
        );
        let mut magnet = Magnet::parse(&uri).unwrap();
        magnet.trackers.push(url);
        let session = Session::new(config(true)).await.unwrap();
        let mut handle = session.add_magnet(magnet, save.path()).unwrap();
        expect_both_announces(seen, hash).await;
        let mut peer = Peer::new(listener.accept().await.unwrap().0);
        assert_eq!(peer.recv_handshake().await.info_hash, v2);
        peer.send_handshake(v2, false).await;
        let info = Bytes::copy_from_slice(meta.raw_info());
        serve_metadata(&mut peer, &info).await;
        let adopted = handle.wait_metadata().await.unwrap();
        assert_eq!(adopted.info_hash, hash);
        assert_eq!(adopted.raw_info(), info.as_ref());
        ready(&mut handle).await;
        let addr = session.local_addr().unwrap();
        check_incoming(addr, v1, false, v1, info.len() as u32).await;
        check_incoming(addr, v2, false, v2, info.len() as u32).await;
        handle.shutdown().await;
    })
    .await
    .unwrap();
}

async fn serve_metadata(peer: &mut Peer, info: &Bytes) {
    let extensions = peer.extensions().await;
    assert_eq!(extensions.metadata_size, None);
    let request_id = 7;
    peer.send(
        ExtendedHandshake {
            m: vec![(UT_METADATA.to_owned(), request_id)],
            metadata_size: Some(info.len() as u32),
            ..ExtendedHandshake::default()
        }
        .to_message(),
    )
    .await;
    for _ in 0..info
        .len()
        .div_ceil(nt_wire::ut_metadata::PIECE_SIZE as usize)
    {
        loop {
            if let Message::Extended { id, payload } = peer.recv_message().await
                && id == request_id
            {
                let MetadataMessage::Request { piece } = MetadataMessage::decode(payload).unwrap()
                else {
                    panic!("expected a metadata request");
                };
                peer.send(Message::Extended {
                    id: extensions.id_of(UT_METADATA).unwrap(),
                    payload: serve_request(info, piece).encode().unwrap(),
                })
                .await;
                break;
            }
        }
    }
}

async fn single_topic_joins_other_swarm(v2_topic: bool) {
    timeout(TIMEOUT, async {
        let dir = tempfile::tempdir().unwrap();
        let save = tempfile::tempdir().unwrap();
        let meta = hybrid(dir.path());
        let hash = meta.info_hash;
        let v1 = hash.v1_swarm_id().unwrap();
        let v2 = hash.v2_swarm_id().unwrap();
        let (topic, initial, other) = if v2_topic {
            (format!("btmh:1220{}", hash.v2().unwrap()), v2, v1)
        } else {
            (format!("btih:{v1}"), v1, v2)
        };
        let mut magnet = Magnet::parse(&format!("magnet:?xt=urn:{topic}")).unwrap();
        let (url, mut seen) = tracker(hash, None).await;
        magnet.trackers.push(url);
        let session = Session::new(config(true)).await.unwrap();
        let mut handle = session.add_magnet(magnet, save.path()).unwrap();
        assert_eq!(seen.recv().await, Some(initial));

        let addr = session.local_addr().unwrap();
        let mut peer = Peer::new(TcpStream::connect(addr).await.unwrap());
        peer.send_handshake(initial, false).await;
        assert_eq!(peer.recv_handshake().await.info_hash, initial);
        let info = Bytes::copy_from_slice(meta.raw_info());
        serve_metadata(&mut peer, &info).await;

        assert_eq!(handle.wait_metadata().await.unwrap().info_hash, hash);
        assert_eq!(handle.info_hash(), initial);
        ready(&mut handle).await;
        check_incoming(addr, other, false, other, info.len() as u32).await;
        assert_eq!(seen.recv().await, Some(other));
        assert!(seen.try_recv().is_err());
        handle.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn btih_only_magnet_joins_v2_after_hybrid_metadata() {
    single_topic_joins_other_swarm(false).await;
}

#[tokio::test]
async fn btmh_only_magnet_joins_v1_after_hybrid_metadata() {
    single_topic_joins_other_swarm(true).await;
}

#[tokio::test]
async fn two_single_topic_magnets_of_one_hybrid_each_keep_their_own_swarm() {
    timeout(TIMEOUT, async {
        let dir = tempfile::tempdir().unwrap();
        let meta = hybrid(dir.path());
        let hash = meta.info_hash;
        let v1 = hash.v1_swarm_id().unwrap();
        let v2 = hash.v2_swarm_id().unwrap();
        let info = Bytes::copy_from_slice(meta.raw_info());
        let session = Session::new(config(false)).await.unwrap();
        let addr = session.local_addr().unwrap();
        let magnet_v1 = Magnet::parse(&format!("magnet:?xt=urn:btih:{v1}")).unwrap();
        let magnet_v2 =
            Magnet::parse(&format!("magnet:?xt=urn:btmh:1220{}", hash.v2().unwrap())).unwrap();
        let (save_a, save_b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut a = session.add_magnet(magnet_v1, save_a.path()).unwrap();
        let mut b = session.add_magnet(magnet_v2, save_b.path()).unwrap();
        for (handle, id) in [(&mut a, v1), (&mut b, v2)] {
            let mut peer = Peer::new(TcpStream::connect(addr).await.unwrap());
            peer.send_handshake(id, false).await;
            assert_eq!(peer.recv_handshake().await.info_hash, id);
            serve_metadata(&mut peer, &info).await;
            assert_eq!(handle.wait_metadata().await.unwrap().info_hash, hash);
            ready(handle).await;
            assert_eq!(handle.info_hash(), id);
        }
        // Each route still reaches its own torrent, and nothing failed.
        check_incoming(addr, v1, false, v1, info.len() as u32).await;
        check_incoming(addr, v2, false, v2, info.len() as u32).await;
        for handle in [&a, &b] {
            assert_ne!(handle.stats().state, TorrentState::Error);
        }
        a.shutdown().await;
        b.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn v1_swarm_uploads_file_tail_and_pad_bytes_in_one_block() {
    const PIECE: u32 = 2 * BLOCK_SIZE;
    timeout(TIMEOUT, async {
        let source = tempfile::tempdir().unwrap();
        let root = source.path().join("content");
        std::fs::create_dir(&root).unwrap();
        let tail = b"end of the first file";
        let mut first = vec![0x39; BLOCK_SIZE as usize];
        first.extend_from_slice(tail);
        std::fs::write(root.join("a.bin"), &first).unwrap();
        std::fs::write(root.join("b.bin"), b"second file").unwrap();
        let built = build_torrent(
            BuildInput::Path(root),
            BuildOptions {
                metainfo: MetainfoOptions {
                    format: TorrentFormat::Hybrid,
                    piece_size: PieceSize::Bytes(PIECE),
                    ..MetainfoOptions::default()
                },
                ..BuildOptions::default()
            },
            &CancellationToken::default(),
            |_| {},
        )
        .unwrap();
        let meta = built.torrent.metainfo;
        let pad = &meta.files[1];
        assert!(pad.pad);
        assert_eq!(pad.offset, first.len() as u64);
        assert_eq!(pad.end(), u64::from(PIECE));
        let v1 = meta.info_hash.v1_swarm_id().unwrap();
        let session = Session::new(config(false)).await.unwrap();
        let mut handle = session.add_torrent(meta, source.path()).unwrap();
        let stats = handle.wait_active_seeding().await;
        assert_eq!(stats.state, TorrentState::Seeding, "{:?}", stats.error);

        let addr = session.local_addr().unwrap();
        let mut peer = Peer::new(TcpStream::connect(addr).await.unwrap());
        // Negotiate Fast so a refusal is visible on the wire. Request the full v1 block.
        peer.send_handshake_with(v1, Reserved::NONE.with_fast_extension(true))
            .await;
        let hs = peer.recv_handshake().await;
        assert_eq!(hs.info_hash, v1);
        assert!(hs.reserved.fast_extension());
        peer.send(Message::HaveNone).await;
        peer.send(Message::Interested).await;
        while !matches!(peer.recv_message().await, Message::Unchoke) {}

        let request = BlockRef {
            piece: PieceIndex(0),
            offset: BLOCK_SIZE,
            len: BLOCK_SIZE,
        };
        peer.send(Message::Request(request)).await;
        let data = loop {
            match peer.recv_message().await {
                Message::Piece {
                    piece,
                    offset,
                    data,
                } => {
                    assert_eq!((piece, offset), (request.piece, request.offset));
                    break data;
                }
                Message::RejectRequest(block) => panic!("v1 block was rejected: {block:?}"),
                _ => {}
            }
        };
        assert_eq!(data.len(), request.len as usize);
        assert_eq!(&data[..tail.len()], tail);
        assert!(data[tail.len()..].iter().all(|&byte| byte == 0));

        // Drain the reply stream through the choke to catch a trailing rejection too.
        peer.send(Message::NotInterested).await;
        loop {
            match peer.recv_message().await {
                Message::Choke => break,
                Message::RejectRequest(block) => panic!("v1 block was rejected: {block:?}"),
                _ => {}
            }
        }
        handle.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn hybrid_downloads_padded_pieces_from_v1_and_serves_padding_to_v2() {
    const PIECE: u32 = 4 * BLOCK_SIZE;
    timeout(TIMEOUT, async {
        let source = tempfile::tempdir().unwrap();
        let root = source.path().join("content");
        std::fs::create_dir(&root).unwrap();
        let first = Bytes::from(vec![0x39; (BLOCK_SIZE + 2113) as usize]);
        let second = Bytes::from(vec![0x64; (PIECE + 6019) as usize]);
        std::fs::write(root.join("a.bin"), &first).unwrap();
        std::fs::write(root.join("b.bin"), &second).unwrap();
        let built = build_torrent(
            BuildInput::Path(root),
            BuildOptions {
                metainfo: MetainfoOptions {
                    format: TorrentFormat::Hybrid,
                    piece_size: PieceSize::Bytes(PIECE),
                    ..MetainfoOptions::default()
                },
                ..BuildOptions::default()
            },
            &CancellationToken::default(),
            |_| {},
        )
        .unwrap();
        // Magnets have the same info dictionary without the v2 piece layers.
        let meta = Metainfo::from_info_bytes(built.torrent.metainfo.raw_info()).unwrap();
        let v1 = meta.info_hash.v1_swarm_id().unwrap();
        let v2 = meta.info_hash.v2_swarm_id().unwrap();
        assert_eq!(meta.num_pieces(), 3);
        let pad = &meta.files[1];
        assert!(pad.pad);
        assert_eq!(pad.offset, first.len() as u64);
        assert_eq!(pad.end(), u64::from(PIECE));
        let second_file = meta
            .files
            .iter()
            .position(|f| f.length == second.len() as u64)
            .unwrap();
        assert!(meta.piece_layer(second_file).is_none());
        let mut padded = first.to_vec();
        padded.resize(PIECE as usize, 0);
        let expected = meta.piece_hash_v1(PieceIndex(0)).unwrap();
        assert_eq!(expected, nt_hash::sha1(&padded).as_bytes());
        assert_ne!(expected, nt_hash::sha1(&first).as_bytes());
        let mut last = second[PIECE as usize..].to_vec();
        last.resize(PIECE as usize, 0);
        let pieces = [
            Bytes::from(padded),
            second.slice(..PIECE as usize),
            Bytes::from(last),
        ];
        assert_eq!(meta.total_length, u64::from(3 * PIECE));

        // Exercise both in-memory verification and storage read-back verification.
        for store_buffer_bytes in [1024 * 1024, 2 * BLOCK_SIZE as usize] {
            let save = tempfile::tempdir().unwrap();
            let session = Session::new(SessionConfig {
                store_buffer_bytes,
                ..config(false)
            })
            .await
            .unwrap();
            let mut handle = session.add_torrent(meta.clone(), save.path()).unwrap();
            ready(&mut handle).await;
            let addr = session.local_addr().unwrap();
            let mut peer = Peer::new(TcpStream::connect(addr).await.unwrap());
            peer.send_handshake_with(v1, Reserved::NONE).await;
            assert_eq!(peer.recv_handshake().await.info_hash, v1);
            peer.send(Message::Bitfield(Bytes::from_static(&[0xe0])))
                .await;
            peer.send(Message::Unchoke).await;

            let mut remaining = std::collections::HashSet::new();
            for (index, bytes) in pieces.iter().enumerate() {
                for offset in (0..bytes.len() as u32).step_by(BLOCK_SIZE as usize) {
                    remaining.insert(BlockRef {
                        piece: PieceIndex(index as u32),
                        offset,
                        len: (bytes.len() as u32 - offset).min(BLOCK_SIZE),
                    });
                }
            }
            while !remaining.is_empty() {
                if let Message::Request(block) = peer.recv_message().await {
                    assert!(remaining.remove(&block), "unexpected block: {block:?}");
                    let data = &pieces[block.piece.0 as usize];
                    peer.send(Message::Piece {
                        piece: block.piece,
                        offset: block.offset,
                        data: data
                            .slice(block.offset as usize..(block.offset + block.len) as usize),
                    })
                    .await;
                }
            }
            let stats = handle.wait_complete().await;
            assert_eq!(stats.state, TorrentState::Seeding, "{:?}", stats.error);
            assert_eq!(stats.hash_failures, 0);
            assert_eq!(stats.downloaded, meta.total_length);
            let root = save.path().join(&meta.name);
            assert_eq!(std::fs::read(root.join("a.bin")).unwrap(), first.as_ref());
            assert_eq!(std::fs::read(root.join("b.bin")).unwrap(), second.as_ref());
            assert!(!root.join(".pad").exists());
            check_v2_padded_upload(addr, v2, &pieces[0], first.len()).await;
            handle.shutdown().await;
        }
    })
    .await
    .unwrap();
}

async fn check_v2_padded_upload(addr: SocketAddr, v2: Id20, piece: &Bytes, payload_len: usize) {
    let mut peer = Peer::new(TcpStream::connect(addr).await.unwrap());
    peer.send_handshake_with(v2, Reserved::NONE.with_fast_extension(true))
        .await;
    let hs = peer.recv_handshake().await;
    assert_eq!(hs.info_hash, v2);
    assert!(hs.reserved.fast_extension());
    peer.send(Message::HaveNone).await;
    peer.send(Message::Interested).await;
    while !matches!(peer.recv_message().await, Message::Unchoke) {}
    // Request a block across the file end and another entirely in the pad.
    for offset in [BLOCK_SIZE, 2 * BLOCK_SIZE] {
        let block = BlockRef {
            piece: PieceIndex(0),
            offset,
            len: BLOCK_SIZE,
        };
        peer.send(Message::Request(block)).await;
        loop {
            match peer.recv_message().await {
                Message::Piece {
                    piece: index,
                    offset,
                    data,
                } => {
                    assert_eq!((index, offset), (block.piece, block.offset));
                    let start = offset as usize;
                    let real = payload_len.saturating_sub(start);
                    assert_eq!(data.len(), block.len as usize);
                    assert_eq!(&data[..real], &piece[start..start + real]);
                    assert!(data[real..].iter().all(|&byte| byte == 0));
                    break;
                }
                Message::RejectRequest(block) => panic!("v2 swarm rejected pad request: {block:?}"),
                _ => {}
            }
        }
    }

    let beyond_piece = BlockRef {
        piece: PieceIndex(0),
        offset: piece.len() as u32,
        len: BLOCK_SIZE,
    };
    peer.send(Message::Request(beyond_piece)).await;
    loop {
        match peer.recv_message().await {
            Message::RejectRequest(block) => {
                assert_eq!(block, beyond_piece);
                break;
            }
            Message::Piece { .. } => panic!("served a request past the piece end"),
            _ => {}
        }
    }
}

/// What a seeder did with one request.
#[derive(Debug)]
enum Reply {
    Served(Bytes),
    Rejected(BlockRef),
    Closed,
}

impl Peer {
    /// Send one request and wait for its reply. A connection the seeder drops counts as
    /// `Closed` (a malformed request is a protocol violation).
    async fn request(&mut self, block: BlockRef) -> Reply {
        let mut out = BytesMut::new();
        encode(&Message::Request(block), &mut out);
        if self.stream.write_all(&out).await.is_err() {
            return Reply::Closed;
        }
        loop {
            while let Some(msg) = self.decoder.decode(&mut self.buf).unwrap() {
                match msg {
                    Message::Piece {
                        piece,
                        offset,
                        data,
                    } => {
                        assert_eq!((piece, offset), (block.piece, block.offset));
                        return Reply::Served(data);
                    }
                    Message::RejectRequest(rejected) => return Reply::Rejected(rejected),
                    _ => {}
                }
            }
            match self.stream.read_buf(&mut self.buf).await {
                Ok(n) if n > 0 => {}
                _ => return Reply::Closed,
            }
        }
    }
}

/// Connect to `swarm`, negotiate Fast so refusals are visible and wait to be unchoked.
async fn unchoked_peer(addr: SocketAddr, swarm: Id20) -> Peer {
    let mut peer = Peer::new(TcpStream::connect(addr).await.unwrap());
    peer.send_handshake_with(swarm, Reserved::NONE.with_fast_extension(true))
        .await;
    let hs = peer.recv_handshake().await;
    assert_eq!(hs.info_hash, swarm);
    assert!(hs.reserved.fast_extension());
    peer.send(Message::HaveNone).await;
    peer.send(Message::Interested).await;
    while !matches!(peer.recv_message().await, Message::Unchoke) {}
    peer
}

fn block(piece: u32, offset: u32, len: u32) -> BlockRef {
    BlockRef {
        piece: PieceIndex(piece),
        offset,
        len,
    }
}

/// A request the seeder must refuse, on a fresh connection so a drop cannot hide later cases.
async fn assert_refused(addr: SocketAddr, swarm: Id20, bad: BlockRef) {
    let mut peer = unchoked_peer(addr, swarm).await;
    match peer.request(bad).await {
        Reply::Rejected(rejected) => assert_eq!(rejected, bad),
        other => panic!("request {bad:?} was not rejected: {other:?}"),
    }
}

/// A malformed request (rejected by the wire decoder) closes the connection.
async fn assert_dropped(addr: SocketAddr, swarm: Id20, bad: BlockRef) {
    let mut peer = unchoked_peer(addr, swarm).await;
    match peer.request(bad).await {
        Reply::Closed => {}
        other => panic!("request {bad:?} did not drop the connection: {other:?}"),
    }
}

async fn assert_served(peer: &mut Peer, good: BlockRef, expected: &[u8]) {
    match peer.request(good).await {
        Reply::Served(data) => assert_eq!(data.as_ref(), expected, "{good:?}"),
        other => panic!("request {good:?} was not served: {other:?}"),
    }
}

const BOUNDARY_PIECE: u32 = 16 * BLOCK_SIZE;
const BOUNDARY_TAIL: usize = 3000;

/// `a.bin` spans piece 0 and 5000 bytes of piece 1 (then padding); `b.bin` is the short
/// last piece 2. Returns the metainfo (without v2 layers, like a magnet), the source
/// directory and `a.bin`'s and `b.bin`'s contents.
fn boundary_fixture() -> (Metainfo, tempfile::TempDir, Bytes, Bytes) {
    let source = tempfile::tempdir().unwrap();
    let root = source.path().join("content");
    std::fs::create_dir(&root).unwrap();
    let first: Vec<u8> = (0..BOUNDARY_PIECE as usize + 5000)
        .map(|i| (i % 251) as u8)
        .collect();
    let second: Vec<u8> = (0..BOUNDARY_TAIL).map(|i| 0x80 | (i % 61) as u8).collect();
    std::fs::write(root.join("a.bin"), &first).unwrap();
    std::fs::write(root.join("b.bin"), &second).unwrap();
    let built = build_torrent(
        BuildInput::Path(root),
        BuildOptions {
            metainfo: MetainfoOptions {
                format: TorrentFormat::Hybrid,
                piece_size: PieceSize::Bytes(BOUNDARY_PIECE),
                ..MetainfoOptions::default()
            },
            ..BuildOptions::default()
        },
        &CancellationToken::default(),
        |_| {},
    )
    .unwrap();
    // The builder pads the last file too. Real hybrids often do not, so drop the trailing
    // pad entry and hash the unpadded last piece to make that piece short.
    let OwnedValue::Dict(mut info) = nt_bencode::decode(built.torrent.metainfo.raw_info())
        .unwrap()
        .to_owned_value()
    else {
        panic!("info is not a dictionary");
    };
    let Some(OwnedValue::List(files)) = info.get_mut(b"files".as_slice()) else {
        panic!("no v1 file list");
    };
    let Some(OwnedValue::Dict(trailing)) = files.pop() else {
        panic!("no trailing file");
    };
    assert!(trailing.contains_key(b"attr".as_slice()));
    let Some(OwnedValue::Bytes(pieces)) = info.get_mut(b"pieces".as_slice()) else {
        panic!("no v1 pieces");
    };
    let at = pieces.len() - 20;
    pieces[at..].copy_from_slice(&nt_hash::sha1(&second).0);
    let meta = Metainfo::from_info_bytes(&OwnedValue::Dict(info).to_bytes()).unwrap();
    assert_eq!(meta.num_pieces(), 3);
    assert_eq!(
        meta.total_length,
        2 * u64::from(BOUNDARY_PIECE) + BOUNDARY_TAIL as u64
    );
    assert_eq!(meta.piece_len(PieceIndex(2)), BOUNDARY_TAIL as u32);
    (meta, source, Bytes::from(first), Bytes::from(second))
}

#[tokio::test]
async fn request_boundaries_of_a_full_piece_hold_in_both_swarms() {
    timeout(TIMEOUT, async {
        let (meta, source, first, _) = boundary_fixture();
        let swarms = [
            meta.info_hash.v1_swarm_id().unwrap(),
            meta.info_hash.v2_swarm_id().unwrap(),
        ];
        let session = Session::new(config(false)).await.unwrap();
        let mut handle = session.add_torrent(meta, source.path()).unwrap();
        let stats = handle.wait_active_seeding().await;
        assert_eq!(stats.state, TorrentState::Seeding, "{:?}", stats.error);
        let addr = session.local_addr().unwrap();
        let piece = BOUNDARY_PIECE;
        let max = nt_core::MAX_REQUEST_LEN;

        for swarm in swarms {
            // Accepted: requests that end exactly on the piece end.
            let mut peer = unchoked_peer(addr, swarm).await;
            let start = (piece - BLOCK_SIZE) as usize;
            assert_served(
                &mut peer,
                block(0, piece - BLOCK_SIZE, BLOCK_SIZE),
                &first[start..piece as usize],
            )
            .await;
            assert_served(
                &mut peer,
                block(0, piece - 1, 1),
                &first[piece as usize - 1..piece as usize],
            )
            .await;
            // Piece 1: file tail then padding, ending exactly at the piece end.
            let data = match peer.request(block(1, piece - BLOCK_SIZE, BLOCK_SIZE)).await {
                Reply::Served(data) => data,
                other => panic!("pad block was not served: {other:?}"),
            };
            assert_eq!(data.len(), BLOCK_SIZE as usize);
            assert!(data.iter().all(|&byte| byte == 0));

            // Rejected with a RejectRequest: one byte past the end, a request starting at the
            // end, a u32 sum that would wrap, and a long request running past the end.
            assert_refused(addr, swarm, block(0, piece - 1, 2)).await;
            assert_refused(addr, swarm, block(0, piece, 1)).await;
            assert_refused(addr, swarm, block(0, u32::MAX, 1)).await;
            assert_refused(addr, swarm, block(0, u32::MAX, BLOCK_SIZE)).await;
            assert_refused(addr, swarm, block(0, piece - BLOCK_SIZE, max)).await;
            // The wire decoder drops the connection on a length of zero or over the maximum
            // (including u32::MAX with an overflowing offset), even inside the piece.
            assert_dropped(addr, swarm, block(0, u32::MAX, u32::MAX)).await;
            assert_dropped(addr, swarm, block(0, 0, max + 1)).await;
            assert_dropped(addr, swarm, block(0, 0, 0)).await;
        }
        handle.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn request_boundaries_of_a_short_last_piece_hold_in_both_swarms() {
    timeout(TIMEOUT, async {
        let (meta, source, _, second) = boundary_fixture();
        let swarms = [
            meta.info_hash.v1_swarm_id().unwrap(),
            meta.info_hash.v2_swarm_id().unwrap(),
        ];
        let session = Session::new(config(false)).await.unwrap();
        let mut handle = session.add_torrent(meta, source.path()).unwrap();
        let stats = handle.wait_active_seeding().await;
        assert_eq!(stats.state, TorrentState::Seeding, "{:?}", stats.error);
        let addr = session.local_addr().unwrap();
        let len = second.len() as u32;

        for swarm in swarms {
            let mut peer = unchoked_peer(addr, swarm).await;
            // The whole short piece, and requests ending exactly on its end.
            assert_served(&mut peer, block(2, 0, len), &second).await;
            assert_served(&mut peer, block(2, len - 1, 1), &second[len as usize - 1..]).await;
            assert_served(&mut peer, block(2, 1000, len - 1000), &second[1000..]).await;

            // Past the real end, though still inside a full-length piece.
            assert_refused(addr, swarm, block(2, len - 1, 2)).await;
            assert_refused(addr, swarm, block(2, 0, len + 1)).await;
            assert_refused(addr, swarm, block(2, len, 1)).await;
            assert_refused(addr, swarm, block(2, BLOCK_SIZE, BLOCK_SIZE)).await;
            assert_refused(addr, swarm, block(2, u32::MAX, BLOCK_SIZE)).await;
            assert_dropped(addr, swarm, block(2, u32::MAX, u32::MAX)).await;
        }
        handle.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn dht_looks_up_and_announces_both_swarms_and_keeps_the_referral_swarm() {
    use nt_dht::NodeId;
    use nt_dht::krpc::{self, Body, Message as Packet, Query, Response};
    use tokio::net::UdpSocket;

    timeout(TIMEOUT, async {
        let dir = tempfile::tempdir().unwrap();
        let save = tempfile::tempdir().unwrap();
        let meta = hybrid(dir.path());
        let v1 = meta.info_hash.v1_swarm_id().unwrap();
        let v2 = meta.info_hash.v2_swarm_id().unwrap();
        let peer = TcpListener::bind(LISTEN).await.unwrap();
        let v2_addr = peer.local_addr().unwrap();
        let router = UdpSocket::bind(LISTEN).await.unwrap();
        let bootstrap = router.local_addr().unwrap().to_string();
        let (tx, mut rx) = mpsc::channel(16);
        tokio::spawn(async move {
            let mut buf = [0; 2048];
            while let Ok((n, from)) = router.recv_from(&mut buf).await {
                let packet = krpc::decode(&buf[..n]).unwrap();
                let Body::Query { method, .. } = packet.body else {
                    continue;
                };
                let mut answer = Response::new(NodeId([0x4f; 20]));
                match method {
                    Query::FindNode { .. } => answer.nodes = Some(Vec::new()),
                    Query::GetPeers { info_hash, .. } => {
                        let swarm = Id20(info_hash.0);
                        let _ = tx.try_send((false, swarm));
                        answer.token = Some(b"test-token");
                        if swarm == v2 {
                            answer.values = Some(vec![v2_addr]);
                        } else {
                            answer.nodes = Some(Vec::new());
                        }
                    }
                    Query::AnnouncePeer {
                        info_hash, token, ..
                    } => {
                        assert_eq!(token, b"test-token");
                        let _ = tx.try_send((true, Id20(info_hash.0)));
                    }
                    _ => {}
                }
                let bytes = krpc::encode(&Packet::new(packet.transaction, Body::Response(answer)));
                router.send_to(&bytes, from).await.unwrap();
            }
        });
        let session = Session::new(SessionConfig {
            enable_dht: true,
            dht_bootstrap: vec![bootstrap],
            dht_unlimited_queries: true,
            ..config(false)
        })
        .await
        .unwrap();
        let handle = session.add_torrent(meta, save.path()).unwrap();
        let mut pending =
            std::collections::HashSet::from([(false, v1), (false, v2), (true, v1), (true, v2)]);
        while !pending.is_empty() {
            pending.remove(&rx.recv().await.unwrap());
        }
        assert_eq!(session.dht_stats().unwrap().tracked, 2);
        let mut peer = Peer::new(peer.accept().await.unwrap().0);
        assert_eq!(peer.recv_handshake().await.info_hash, v2);
        handle.shutdown().await;
    })
    .await
    .unwrap();
}
