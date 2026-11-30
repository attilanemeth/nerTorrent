//! Wire-level upload slot scheduling against interested loopback peers.

#![allow(clippy::unwrap_used)]

mod common;

use std::net::SocketAddr;
use std::time::Duration;

use bytes::BytesMut;
use nt_bencode::OwnedValue;
use nt_core::{BLOCK_SIZE, Id20};
use nt_metainfo::Metainfo;
use nt_session::choker::OPTIMISTIC_INTERVAL;
use nt_session::{DetailInclude, Session, SessionConfig, TorrentHandle, TorrentState};
use nt_wire::{Decoder, Handshake, Message, Reserved, encode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;

const SLOTS: usize = 2;
const PEERS: usize = 5;

async fn interested_peer(addr: SocketAddr, info_hash: Id20) -> (SocketAddr, watch::Receiver<bool>) {
    let mut socket = TcpStream::connect(addr).await.unwrap();
    let local_addr = socket.local_addr().unwrap();
    let mut out = BytesMut::new();
    let hs = Handshake {
        reserved: Reserved::NONE,
        info_hash,
        peer_id: nt_session::generate_peer_id(),
    };
    out.extend_from_slice(&hs.to_bytes());
    encode(&Message::Interested, &mut out);
    socket.write_all(&out).await.unwrap();

    let (choked, observed) = watch::channel(true);
    tokio::spawn(async move {
        let mut buf = BytesMut::new();
        while Handshake::decode(&mut buf).unwrap().is_none() {
            assert_ne!(socket.read_buf(&mut buf).await.unwrap(), 0);
        }
        let decoder = Decoder::default();
        loop {
            while let Some(msg) = decoder.decode(&mut buf).unwrap() {
                match msg {
                    Message::Choke => choked.send_replace(true),
                    Message::Unchoke => choked.send_replace(false),
                    _ => continue,
                };
            }
            if socket.read_buf(&mut buf).await.unwrap() == 0 {
                break;
            }
        }
    });
    (local_addr, observed)
}

async fn wait_for_grants(
    torrent: &TorrentHandle,
    peers: &[(SocketAddr, watch::Receiver<bool>)],
    count: usize,
    previous_trial: Option<SocketAddr>,
) -> Option<SocketAddr> {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let detail = torrent
                .detail(DetailInclude {
                    peers: true,
                    ..DetailInclude::default()
                })
                .await
                .unwrap();
            let grants = detail.peers.iter().filter(|p| !p.am_choking).count();
            let mut trials = detail.peers.iter().filter(|p| p.optimistic);
            let trial = trials.next().map(|p| {
                assert!(!p.am_choking);
                p.addr
            });
            assert!(trials.next().is_none());
            if detail.peers.len() == peers.len()
                && grants == count
                && trial.is_some() == (count > SLOTS)
                && previous_trial
                    .is_none_or(|old| detail.peers.iter().any(|p| p.addr == old && p.am_choking))
                && detail.peers.iter().all(|p| {
                    p.peer_interested
                        && peers
                            .iter()
                            .any(|(addr, wire)| *addr == p.addr && *wire.borrow() == p.am_choking)
                })
            {
                return trial;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("wire choke state and torrent detail should agree on the expected grants")
}

#[tokio::test]
async fn seeder_preserves_regular_slots_and_rotates_one_wire_unchoke() {
    let payload = vec![0x5a; BLOCK_SIZE as usize];
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("seed.bin"), &payload).unwrap();
    let meta = Metainfo::from_bytes(
        &OwnedValue::dict()
            .with(
                "info",
                OwnedValue::dict()
                    .with("length", i64::from(BLOCK_SIZE))
                    .with("name", "seed.bin")
                    .with("piece length", i64::from(BLOCK_SIZE))
                    .with("pieces", nt_hash::sha1(&payload).0.to_vec()),
            )
            .to_bytes(),
    )
    .unwrap();
    let hash = meta.info_hash.wire_id();
    let session = Session::new(SessionConfig {
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        enable_trackers: false,
        enable_dht: false,
        enable_pex: false,
        enable_portmap: false,
        enable_lsd: false,
        upload_slots: SLOTS,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    })
    .await
    .unwrap();
    let torrent = session.add_torrent(meta, dir.path()).unwrap();
    common::wait_for_stats(&torrent, common::IO_TIMEOUT, "seeding", |s| {
        s.state == TorrentState::Seeding && !s.queued
    })
    .await;
    let addr = session.local_addr().unwrap();
    let mut peers = Vec::new();
    // Fill both regular slots and then the optimistic slot while the previous grants
    // are still fresh. Each peer sends Interested together with its handshake.
    tokio::time::timeout(Duration::from_millis(300), async {
        for _ in 0..=SLOTS {
            let (peer_addr, mut wire) = interested_peer(addr, hash).await;
            wire.wait_for(|choked| !*choked).await.unwrap();
            peers.push((peer_addr, wire));
        }
    })
    .await
    .expect("the fresh seeder should fill regular and optimistic slots within 300 ms");
    for _ in peers.len()..PEERS {
        peers.push(interested_peer(addr, hash).await);
    }
    let first = wait_for_grants(&torrent, &peers, SLOTS + 1, None)
        .await
        .unwrap();

    tokio::time::pause();
    tokio::time::advance(OPTIMISTIC_INTERVAL + Duration::from_secs(1)).await;
    tokio::time::resume();
    let second = wait_for_grants(&torrent, &peers, SLOTS + 1, Some(first))
        .await
        .unwrap();
    assert_ne!(first, second);

    session.set_limits(Some(0), None);
    wait_for_grants(&torrent, &peers, 0, None).await;
    session.set_limits(None, None);
    wait_for_grants(&torrent, &peers, SLOTS + 1, None).await;
    torrent.shutdown().await;
}
