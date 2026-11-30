//! A finished torrent dials the peers it learns: in a swarm full of seeds, leechers rarely
//! find a given seed, so the seed has to find them. It leaves known seeds alone.

#![allow(clippy::unwrap_used)]

mod common;
#[allow(dead_code)]
#[path = "common/wire.rs"]
mod wire;

use std::net::SocketAddr;
use std::time::Duration;

use common::{IO_TIMEOUT, wait_for_stats};
use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{
    EncryptionPolicy, Session, SessionConfig, TorrentHandle, TorrentState, UtpPolicy,
};
use nt_wire::Handshake;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;

const PIECE: usize = 32 * 1024;

fn payload() -> Vec<u8> {
    let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
    (0..PIECE * 8 + 11)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

fn make_torrent(data: &[u8]) -> Vec<u8> {
    let pieces: Vec<u8> = data
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", data.len() as i64)
        .with("name", "seed-dial")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    OwnedValue::dict().with("info", info).to_bytes()
}

fn config(backoff: Duration) -> SessionConfig {
    SessionConfig {
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        enable_trackers: false,
        enable_dht: false,
        enable_lsd: false,
        encryption: EncryptionPolicy::Disabled,
        reconnect_backoff: backoff,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

async fn seeding(data: &[u8], torrent: &[u8], backoff: Duration) -> (Session, TorrentHandle) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("seed-dial"), data).unwrap();
    let session = Session::new(config(backoff)).await.unwrap();
    let meta = Metainfo::from_bytes(torrent).unwrap();
    let mut h = session.add_torrent(meta, dir.path()).unwrap();
    let st = tokio::time::timeout(IO_TIMEOUT, h.wait_active_seeding())
        .await
        .unwrap_or_else(|_| panic!("seeder not ready: {:?}", h.stats()));
    assert_eq!(st.state, TorrentState::Seeding);
    // The data stays on disk for the whole test.
    std::mem::forget(dir);
    (session, h)
}

#[tokio::test]
async fn failed_first_dial_retries_without_rediscovery() {
    let torrent = make_torrent(&payload());
    let meta = Metainfo::from_bytes(&torrent).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(SessionConfig {
        utp: UtpPolicy::Disabled,
        ..config(SessionConfig::default().reconnect_backoff)
    })
    .await
    .unwrap();
    let h = session.add_torrent(meta.clone(), dir.path()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    h.add_peers(vec![listener.local_addr().unwrap()]).await;

    let (mut first, _) = tokio::time::timeout(IO_TIMEOUT, listener.accept())
        .await
        .expect("the torrent did not dial")
        .unwrap();
    // Accept TCP but fail the BitTorrent handshake, without changing the listening address.
    tokio::time::timeout(IO_TIMEOUT, first.read_exact(&mut [0; Handshake::LEN]))
        .await
        .unwrap()
        .unwrap();
    drop(first);

    assert!(
        tokio::time::timeout(Duration::from_secs(1), listener.accept())
            .await
            .is_err(),
        "a failed dial should not retry immediately"
    );
    let mut peer = tokio::time::timeout(
        Duration::from_secs(8),
        wire::Seeder::accept(&listener, &meta, 4),
    )
    .await
    .expect("the torrent did not retry soon after a failed handshake");
    // A well-formed hello on that retry brings the connection into service.
    assert!(
        tokio::time::timeout(IO_TIMEOUT, peer.request())
            .await
            .unwrap()
            .is_some()
    );
    h.shutdown().await;
}

/// The leecher knows nothing about the seed and never dials it: only the seed's own dial
/// can connect them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seed_dials_a_leecher_that_cannot_find_it() {
    let data = payload();
    let torrent = make_torrent(&data);
    let (_seed_session, seed) = seeding(&data, &torrent, Duration::from_secs(60)).await;

    let leech_dir = tempfile::tempdir().unwrap();
    let leech_session = Session::new(config(Duration::from_secs(60))).await.unwrap();
    let leech_addr = leech_session.local_addr().unwrap();
    let meta = Metainfo::from_bytes(&torrent).unwrap();
    let mut leech = leech_session.add_torrent(meta, leech_dir.path()).unwrap();

    seed.add_peers(vec![leech_addr]).await;

    let st = tokio::time::timeout(IO_TIMEOUT, leech.wait_complete())
        .await
        .unwrap_or_else(|_| panic!("leecher did not complete: {:?}", leech.stats()));
    assert_eq!(st.state, TorrentState::Seeding);
    assert_eq!(
        std::fs::read(leech_dir.path().join("seed-dial")).unwrap(),
        data
    );
}

/// A seed that dials another seed closes the connection after the redundant grace and then
/// remembers the address as a seed: it is not dialled again, even with a short backoff.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seed_does_not_redial_a_known_seed() {
    let data = payload();
    let torrent = make_torrent(&data);
    let meta = Metainfo::from_bytes(&torrent).unwrap();
    let (_session, seed) = seeding(&data, &torrent, Duration::from_millis(50)).await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    seed.add_peers(vec![addr]).await;

    // First dial: the other end is a seed (full bitfield). Wait until our side closes it.
    let mut fake = tokio::time::timeout(IO_TIMEOUT, wire::Seeder::accept(&listener, &meta, 4))
        .await
        .expect("the seed did not dial the address");
    wait_for_stats(&seed, IO_TIMEOUT, "the seed connected", |s| s.peers > 0).await;
    tokio::time::timeout(IO_TIMEOUT, async {
        while fake.receive().await.is_some() {}
    })
    .await
    .expect("the redundant seed connection was not closed");

    // The 50 ms backoff would have redialled by now were the address not a known seed.
    assert!(
        tokio::time::timeout(Duration::from_secs(3), listener.accept())
            .await
            .is_err(),
        "a known seed was dialled again"
    );
}
