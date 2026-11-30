//! Connection admission (security audit H1, H2): idle sockets, one slot per IP, duplicate
//! peer ids and rotation of peers that give nothing. Loopback only, no internet.

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use nt_bencode::OwnedValue;
use nt_core::{Bitfield, PeerId};
use nt_metainfo::Metainfo;
use nt_session::{Session, SessionConfig, TorrentHandle, TorrentState};
use nt_wire::{Handshake, Message, Reserved, encode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const PIECE: usize = 32 * 1024;

fn data(len: usize) -> Vec<u8> {
    let mut x = 0x9e37_79b9_7f4a_7c15_u64;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

fn torrent_bytes(payload: &[u8]) -> Vec<u8> {
    let pieces: Vec<u8> = payload
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", payload.len() as i64)
        .with("name", "adm.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    OwnedValue::dict().with("info", info).to_bytes()
}

fn config(listen: Option<SocketAddr>) -> SessionConfig {
    SessionConfig {
        listen_addr: listen,
        enable_trackers: false,
        enable_dht: false,
        enable_pex: false,
        enable_portmap: false,
        handshake_timeout: Duration::from_secs(3),
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

struct Fixture {
    payload: Vec<u8>,
    meta: Metainfo,
}

fn fixture() -> Fixture {
    let payload = data(PIECE * 16);
    let meta = Metainfo::from_bytes(&torrent_bytes(&payload)).unwrap();
    Fixture { payload, meta }
}

async fn seeder(
    fx: &Fixture,
    dir: &std::path::Path,
    cfg: SessionConfig,
) -> (Session, TorrentHandle, SocketAddr) {
    std::fs::write(dir.join("adm.bin"), &fx.payload).unwrap();
    let s = Session::new(cfg).await.unwrap();
    let addr = s
        .local_addr()
        .unwrap_or_else(|| "0.0.0.0:0".parse().unwrap());
    let mut h = s.add_torrent(fx.meta.clone(), dir).unwrap();
    let st = tokio::time::timeout(Duration::from_secs(30), h.wait_active_seeding())
        .await
        .unwrap();
    assert_eq!(st.state, TorrentState::Seeding);
    (s, h, addr)
}

/// Opens a connection and performs our side of the handshake with `peer_id`; the peer's
/// handshake is read back. With `keepalives`, the peer claims every piece and then only
/// sends keep-alives, never answering anything.
async fn fake_peer(
    addr: SocketAddr,
    meta: &Metainfo,
    peer_id: PeerId,
    keepalives: bool,
) -> Option<TcpStream> {
    let mut sock = TcpStream::connect(addr).await.ok()?;
    let hs = Handshake {
        reserved: Reserved::NONE,
        info_hash: meta.info_hash.wire_id(),
        peer_id,
    };
    let mut out = BytesMut::new();
    out.extend_from_slice(&hs.to_bytes());
    if keepalives {
        encode(
            &Message::bitfield(&Bitfield::full(meta.num_pieces())),
            &mut out,
        );
    }
    sock.write_all(&out).await.ok()?;
    let mut buf = [0u8; 68];
    tokio::time::timeout(Duration::from_secs(3), sock.read_exact(&mut buf))
        .await
        .ok()?
        .ok()?;
    Some(sock)
}

fn keepalive_forever(mut sock: TcpStream) {
    tokio::spawn(async move {
        let mut sink = [0u8; 4096];
        loop {
            tokio::select! {
                r = sock.read(&mut sink) => if !matches!(r, Ok(n) if n > 0) { return },
                () = tokio::time::sleep(Duration::from_millis(100)) => {
                    if sock.write_all(&[0, 0, 0, 0]).await.is_err() {
                        return;
                    }
                }
            }
        }
    });
}

async fn wait_for(what: &str, mut ok: impl FnMut() -> bool) {
    let t0 = Instant::now();
    while !ok() {
        assert!(t0.elapsed() < Duration::from_secs(15), "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn download(fx: &Fixture, seed_addr: SocketAddr, secs: u64) {
    let dir = tempfile::tempdir().unwrap();
    let leech = Session::new(config(None)).await.unwrap();
    let mut h = leech.add_torrent(fx.meta.clone(), dir.path()).unwrap();
    h.add_peers(vec![seed_addr]).await;
    let st = tokio::time::timeout(Duration::from_secs(secs), h.wait_complete())
        .await
        .expect("download did not finish");
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    assert_eq!(
        std::fs::read(dir.path().join("adm.bin")).unwrap(),
        fx.payload
    );
    h.shutdown().await;
}

/// (a) Idle sockets beyond the handshake cap do not keep a real peer out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_flood_does_not_block_a_real_peer() {
    let fx = fixture();
    let dir = tempfile::tempdir().unwrap();
    let cfg = SessionConfig {
        max_inflight_handshakes: 4,
        ..config(Some("127.0.0.1:0".parse().unwrap()))
    };
    let (_s, h, addr) = seeder(&fx, dir.path(), cfg).await;
    let mut idle = Vec::new();
    for _ in 0..40 {
        idle.push(TcpStream::connect(addr).await.unwrap());
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    download(&fx, addr, 20).await;
    assert_eq!(h.stats().state, TorrentState::Seeding);
    drop(idle);
}

/// (b) One IP gets one slot per torrent. Loopback peers are normally told apart by port, so
/// the test turns the strict rule on and connects from 127.0.0.1 with different source ports.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_connection_per_ip() {
    let fx = fixture();
    let dir = tempfile::tempdir().unwrap();
    let (_s, h, addr) = seeder(
        &fx,
        dir.path(),
        SessionConfig {
            strict_loopback_per_ip: true,
            ..config(Some("127.0.0.1:0".parse().unwrap()))
        },
    )
    .await;
    let first = fake_peer(addr, &fx.meta, nt_session::generate_peer_id(), false)
        .await
        .unwrap();
    wait_for("one peer", || h.stats().peers == 1).await;
    let mut socks = Vec::new();
    for _ in 0..7 {
        if let Some(s) = fake_peer(addr, &fx.meta, nt_session::generate_peer_id(), false).await {
            socks.push(s);
        }
    }
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert_eq!(h.stats().peers, 1, "{:?}", h.stats());
    assert!(socks.is_empty(), "later connections must be dropped");
    drop(first);
}

/// (c) A second connection with the same peer id is dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duplicate_peer_id_is_dropped() {
    let fx = fixture();
    let dir = tempfile::tempdir().unwrap();
    let (_s, h, addr) = seeder(
        &fx,
        dir.path(),
        config(Some("127.0.0.1:0".parse().unwrap())),
    )
    .await;
    let id = nt_session::generate_peer_id();
    let first = fake_peer(addr, &fx.meta, id, false).await.unwrap();
    wait_for("first peer", || h.stats().peers == 1).await;
    let second = fake_peer(addr, &fx.meta, id, false).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(h.stats().peers, 1, "{:?}", h.stats());
    // A peer with another id still gets in.
    let third = fake_peer(addr, &fx.meta, nt_session::generate_peer_id(), false)
        .await
        .unwrap();
    wait_for("third peer", || h.stats().peers == 2).await;
    drop((first, second, third));
}

/// (d) Outgoing side: a peer that only sends keep-alives is rotated out for an honest seeder when the
/// torrent is full.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn keepalive_only_peer_is_rotated_out() {
    let fx = fixture();
    // The leecher listens and has room for two peers.
    let ldir = tempfile::tempdir().unwrap();
    let leech = Session::new(SessionConfig {
        max_peers_per_torrent: 2,
        peer_rotation_grace: Duration::from_millis(400),
        ..config(Some("127.0.0.1:0".parse().unwrap()))
    })
    .await
    .unwrap();
    let laddr = leech.local_addr().unwrap();
    let mut lh = leech.add_torrent(fx.meta.clone(), ldir.path()).unwrap();
    wait_for("leecher ready", || {
        lh.stats().state == TorrentState::Downloading
    })
    .await;
    for _ in 0..2 {
        let s = fake_peer(laddr, &fx.meta, nt_session::generate_peer_id(), true)
            .await
            .unwrap();
        keepalive_forever(s);
    }
    wait_for("leecher full", || lh.stats().peers == 2).await;
    tokio::time::sleep(Duration::from_millis(700)).await;
    // An honest seeder connects to the full torrent.
    let hdir = tempfile::tempdir().unwrap();
    let (honest, _hh, haddr) = seeder(
        &fx,
        hdir.path(),
        config(Some("127.0.0.1:0".parse().unwrap())),
    )
    .await;
    lh.add_peers(vec![haddr]).await;
    let st = tokio::time::timeout(Duration::from_secs(20), lh.wait_complete())
        .await
        .expect("honest seeder was kept out by keep-alive-only peers");
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    assert_eq!(
        std::fs::read(ldir.path().join("adm.bin")).unwrap(),
        fx.payload
    );
    drop(honest);
}

/// (d) Incoming side: a full seed rotates keep-alive-only peers out for an honest leecher.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_seed_rotates_out_idle_peers_for_incoming() {
    let fx = fixture();
    let dir = tempfile::tempdir().unwrap();
    let cfg = SessionConfig {
        max_peers_per_torrent: 2,
        peer_rotation_grace: Duration::from_millis(400),
        ..config(Some("127.0.0.1:0".parse().unwrap()))
    };
    let (_s, h, addr) = seeder(&fx, dir.path(), cfg).await;
    for _ in 0..2 {
        let s = fake_peer(addr, &fx.meta, nt_session::generate_peer_id(), true)
            .await
            .unwrap();
        keepalive_forever(s);
    }
    wait_for("seed full", || h.stats().peers == 2).await;
    tokio::time::sleep(Duration::from_millis(700)).await;
    download(&fx, addr, 20).await;
}
