//! Payload file descriptors do not outlive what owns them: a shut down and dropped session, a
//! removed torrent, a moved torrent. Loopback only; Linux and macOS (it inspects this
//! process's descriptors).
//!
//! Peer TCP sockets belong to the peer tasks, which `Session::shutdown` does not join: they
//! close a few scheduler turns after it returns, so these tests look at payload files only.
#![cfg(any(target_os = "linux", target_os = "macos"))]
#![allow(clippy::unwrap_used)]

#[path = "common/fds.rs"]
mod fds;

use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{Session, SessionConfig, TorrentHandle, TorrentState};

/// These tests inspect the descriptor table of the whole test process, and file identities
/// (device, inode) can be reused as soon as another test deletes a file: run them one at a
/// time so a neighbour's descriptors never show up in a count.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const PIECE: usize = 32 * 1024;
const NAME: &str = "fd.bin";
const LEN: usize = PIECE * 8;

fn payload() -> Vec<u8> {
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    (0..LEN)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

fn torrent(content: &[u8]) -> Vec<u8> {
    let pieces: Vec<u8> = content
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", content.len() as i64)
        .with("name", NAME)
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    OwnedValue::dict().with("info", info).to_bytes()
}

fn cfg(listen: bool) -> SessionConfig {
    SessionConfig {
        listen_addr: listen.then(|| "127.0.0.1:0".parse().unwrap()),
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

struct Seed {
    _session: Session,
    _handle: TorrentHandle,
    _dir: tempfile::TempDir,
    addr: SocketAddr,
    torrent: Vec<u8>,
}

async fn seed() -> Seed {
    let content = payload();
    let torrent = torrent(&content);
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(NAME), &content).unwrap();
    let session = Session::new(cfg(true)).await.unwrap();
    let addr = session.local_addr().unwrap();
    let mut handle = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    let st = handle.wait_active_seeding().await;
    assert_eq!(st.state, TorrentState::Seeding);
    Seed {
        _session: session,
        _handle: handle,
        _dir: dir,
        addr,
        torrent,
    }
}

/// A leecher session that downloaded the whole payload into `dir`.
async fn leech(seed: &Seed, dir: &Path) -> (Session, TorrentHandle) {
    leech_from(seed, seed.addr, dir, false).await
}

async fn leech_from(
    seed: &Seed,
    from: SocketAddr,
    dir: &Path,
    listen: bool,
) -> (Session, TorrentHandle) {
    let session = Session::new(cfg(listen)).await.unwrap();
    let mut h = session
        .add_torrent(Metainfo::from_bytes(&seed.torrent).unwrap(), dir)
        .unwrap();
    h.add_peers(vec![from]).await;
    let st = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
        .await
        .expect("download timed out");
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    // Publication closes the old `.part` handles. Warm the published file's
    // read handle so the release assertions still test an actual cached handle.
    assert_eq!(h.read_range(0, 0, 1).await.unwrap().len(), 1);
    (session, h)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shut_down_and_dropped_session_holds_no_payload_handle() {
    let _serial = SERIAL.lock().await;
    let seed = seed().await;
    let dir = tempfile::tempdir().unwrap();
    let (session, h) = leech(&seed, dir.path()).await;
    let id = fds::identity(&dir.path().join(NAME));
    assert!(fds::open_handles(id) > 0, "the download opened the file");

    session.shutdown().await;
    drop(h);
    drop(session);
    std::fs::remove_file(dir.path().join(NAME)).unwrap();
    assert_eq!(
        fds::open_handles(id),
        0,
        "a handle on the deleted payload survived"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_torrent_holds_no_payload_handle() {
    let _serial = SERIAL.lock().await;
    let seed = seed().await;
    let dir = tempfile::tempdir().unwrap();
    let (session, h) = leech(&seed, dir.path()).await;
    let id = fds::identity(&dir.path().join(NAME));
    assert!(fds::open_handles(id) > 0, "the download opened the file");

    // Removal stops the torrent (the session lives on), then deletes the payload.
    h.shutdown().await;
    assert_eq!(fds::open_handles(id), 0, "a handle survived the removal");
    std::fs::remove_file(dir.path().join(NAME)).unwrap();
    assert_eq!(fds::open_handles(id), 0);
    drop(session);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_torrent_holds_handles_only_in_the_new_place() {
    let _serial = SERIAL.lock().await;
    let seed = seed().await;
    let (old, new) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (session, h) = leech_from(&seed, seed.addr, old.path(), true).await;
    assert!(
        !fds::open_under(old.path()).is_empty(),
        "the download opened the file"
    );

    h.move_storage(new.path().join("moved")).await.unwrap();
    assert_eq!(h.stats().state, TorrentState::Seeding);
    // Peer tasks still holding the previous context drop the old storage (and its directory
    // handle) a few milliseconds after the move resolves; give them a bounded moment.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !fds::open_under(old.path()).is_empty() && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        fds::open_under(old.path()),
        Vec::<std::path::PathBuf>::new(),
        "a handle on the old location survived the move"
    );

    // Uploading from the new place opens the file there, and only there.
    let third = tempfile::tempdir().unwrap();
    let from = session.local_addr().unwrap();
    let (other, other_h) = leech_from(&seed, from, third.path(), false).await;
    assert!(
        !fds::open_under(new.path()).is_empty(),
        "the upload read the new file"
    );
    assert!(fds::open_under(old.path()).is_empty());
    other_h.shutdown().await;
    drop(other);
    h.shutdown().await;
    assert!(fds::open_under(old.path()).is_empty());
    assert!(
        fds::open_under(new.path()).is_empty(),
        "shutdown leaves no handle"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_session_without_shutdown_still_releases_the_payload() {
    let _serial = SERIAL.lock().await;
    let seed = seed().await;
    let dir = tempfile::tempdir().unwrap();
    let (session, mut h) = leech(&seed, dir.path()).await;
    let id = fds::identity(&dir.path().join(NAME));
    assert!(fds::open_handles(id) > 0, "the download opened the file");

    drop(session);
    // The torrent's stats channel closes when its actor ends: that is the signal.
    tokio::time::timeout(Duration::from_secs(30), async {
        while h.changed().await {}
    })
    .await
    .expect("the torrent kept running after its session was dropped");
    // The actor drops its storage after the stats sender, possibly on another worker
    // thread, so the last handle can close a moment after the channel does.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while fds::open_handles(id) > 0 && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    std::fs::remove_file(dir.path().join(NAME)).unwrap();
    assert_eq!(fds::open_handles(id), 0, "a handle survived the drop");
}
