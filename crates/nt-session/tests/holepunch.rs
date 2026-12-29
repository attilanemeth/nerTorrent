//! BEP 55 hole punching between three sessions on loopback.
//!
//! `relay` is connected to both `seed` and `leech`. The latter two model peers behind NATs
//! (`SessionConfig::nat_simulation`): they refuse incoming TCP and drop uTP datagrams from
//! endpoints they have not sent to, so a direct dial between them fails. The relay learns each
//! peer's listen address from its extended handshake and passes the seed's address to the
//! leech by PEX with the holepunch flag. The leech's failed direct dial makes it ask the relay
//! for an introduction; both then open uTP connections at each other. The relay serves no
//! data (its upload limit is zero), so everything the leech gets comes over the punched
//! connection.
//!
//! The `seed` lacks the last piece. A complete seed would never dial the relay (only a
//! downloading torrent makes outgoing connections) and the relay cannot dial a NATed seed,
//! so the missing piece keeps it downloading and connected to the relay. The leech therefore
//! ends one piece short, which is what the tests wait for.

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{
    DetailInclude, PeerSource, PeerTransport, Session, SessionConfig, TorrentHandle, TorrentState,
};

const PIECE: usize = 32 * 1024;
const PEERS: DetailInclude = DetailInclude {
    peers: true,
    trackers: false,
    files: false,
    pieces: false,
};

fn data(len: usize, seed: u64) -> Vec<u8> {
    let mut x = seed | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

fn make_torrent(file: &[u8]) -> Vec<u8> {
    let pieces: Vec<u8> = file
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", file.len() as i64)
        .with("name", "punch.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    OwnedValue::dict().with("info", info).to_bytes()
}

fn config(nat: bool) -> SessionConfig {
    SessionConfig {
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        enable_lsd: false,
        store_buffer_bytes: 1024 * 1024,
        nat_simulation: nat,
        utp_connect_timeout: Duration::from_secs(20),
        handshake_timeout: Duration::from_secs(20),
        reconnect_backoff: Duration::from_millis(200),
        ..SessionConfig::default()
    }
}

struct Node {
    session: Session,
    handle: TorrentHandle,
    dir: tempfile::TempDir,
    addr: SocketAddr,
}

async fn node(cfg: SessionConfig, torrent: &[u8], content: Option<&[u8]>) -> Node {
    let dir = tempfile::tempdir().unwrap();
    if let Some(file) = content {
        std::fs::write(dir.path().join("punch.bin"), file).unwrap();
    }
    let session = Session::new(cfg).await.unwrap();
    let addr = session.local_addr().unwrap();
    let meta = Metainfo::from_bytes(torrent).unwrap();
    let handle = session.add_torrent(meta, dir.path()).unwrap();
    Node {
        session,
        handle,
        dir,
        addr,
    }
}

async fn wait_for(secs: u64, mut done: impl AsyncFnMut() -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while Instant::now() < deadline {
        if done().await {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

/// A relay that holds the torrent but never moves data, and is connected to `seed`.
async fn relay_with(seed_cfg: SessionConfig, torrent: &[u8], file: &[u8]) -> (Node, Node) {
    let relay = node(
        SessionConfig {
            upload_limit: Some(0),
            ..config(false)
        },
        torrent,
        None,
    )
    .await;
    let mut cut = file.to_vec();
    let last = (file.len() - 1) / PIECE * PIECE;
    cut[last..].fill(0);
    let seed = node(seed_cfg, torrent, Some(&cut)).await;
    let pieces = file.len().div_ceil(PIECE) as u32;
    assert!(
        wait_for(30, async || seed.handle.stats().pieces_have == pieces - 1).await,
        "{:?}",
        seed.handle.stats()
    );
    assert_eq!(seed.handle.stats().state, TorrentState::Downloading);
    seed.handle.add_peers(vec![relay.addr]).await;
    // The relay has the seed (and its listen port) before the leech arrives, so its first PEX
    // message to the leech names the seed.
    assert!(
        wait_for(20, async || relay.handle.stats().peers == 1).await,
        "seed never connected to the relay"
    );
    // The seed's listen port arrives in its extended handshake, together with its client
    // string. Once the relay shows the client, it knows the address it will pass on by PEX.
    let mut known = false;
    for _ in 0..600 {
        let d = relay.handle.detail(PEERS).await.unwrap();
        if d.peers.len() == 1 && d.peers[0].client.is_some() {
            known = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        known,
        "the relay never completed the seed's extended handshake"
    );
    (relay, seed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_natted_peers_connect_through_a_relay_and_transfer() {
    let file = data(PIECE * 40 + 77, 5);
    let torrent = make_torrent(&file);
    let (relay, seed) = relay_with(config(true), &torrent, &file).await;
    let leech = node(config(true), &torrent, None).await;
    leech.handle.add_peers(vec![relay.addr]).await;

    let pieces = file.len().div_ceil(PIECE) as u32;
    assert!(
        wait_for(120, async || leech.handle.stats().pieces_have == pieces - 1).await,
        "{:?}",
        leech.handle.stats()
    );
    let st = leech.handle.stats();
    assert_eq!(st.hash_failures, 0);
    let last = (file.len() - 1) / PIECE * PIECE;
    assert!(!leech.dir.path().join("punch.bin").exists());
    let got = std::fs::read(leech.dir.path().join("punch.bin.part")).unwrap();
    assert_eq!(got[..last], file[..last]);

    // The leech's view: a uTP peer that was hole punched, reached at the seed's address.
    let d = leech.handle.detail(PEERS).await.unwrap();
    let punched: Vec<_> = d.peers.iter().filter(|p| p.holepunched).collect();
    assert_eq!(punched.len(), 1, "{:?}", d.peers);
    let p = punched[0];
    assert_eq!(p.addr, seed.addr);
    assert_eq!(p.source, PeerSource::Holepunch);
    assert_eq!(p.transport, PeerTransport::Utp);
    assert!(p.outgoing && !p.seed);
    assert!(!p.encrypted);
    // The relay could not have served anything: its upload limit is zero.
    assert_eq!(relay.handle.stats().uploaded, 0);
    assert!(st.downloaded >= (last as u64));
    assert!(leech.session.utp_stats().unwrap().connected >= 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_holepunch_support_the_natted_peers_never_meet() {
    let file = data(PIECE * 4 + 1, 6);
    let torrent = make_torrent(&file);
    let (relay, _seed) = relay_with(config(true), &torrent, &file).await;
    let leech = node(
        SessionConfig {
            enable_holepunch: false,
            ..config(true)
        },
        &torrent,
        None,
    )
    .await;
    leech.handle.add_peers(vec![relay.addr]).await;
    // Plenty of time for the PEX message, the failed direct dial and a rendezvous.
    tokio::time::sleep(Duration::from_secs(6)).await;
    let st = leech.handle.stats();
    assert_eq!(st.pieces_have, 0, "{st:?}");
    let d = leech.handle.detail(PEERS).await.unwrap();
    assert!(d.peers.iter().all(|p| !p.holepunched), "{:?}", d.peers);
}
