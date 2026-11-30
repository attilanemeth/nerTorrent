//! Local Service Discovery and the IP filter between real sessions on loopback.
//!
//! Multicast is not dependable on loopback (macOS, containers), so the LSD sessions bind a
//! private unicast port and list each other as extra destinations; everything after the
//! datagram (state machine, candidate path, dial, download) is the production code.

#![allow(clippy::unwrap_used)]

use std::net::{SocketAddr, UdpSocket};
use std::path::Path;
use std::time::{Duration, Instant};

use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{Session, SessionConfig, TorrentHandle, TorrentState, TorrentStats};

const PIECE: usize = 32 * 1024;

fn data(len: usize) -> Vec<u8> {
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

fn make_torrent(file: &[u8], private: bool) -> Vec<u8> {
    let pieces: Vec<u8> = file
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let mut info = OwnedValue::dict()
        .with("length", file.len() as i64)
        .with("name", "lsd.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    if private {
        info = info.with("private", 1i64);
    }
    OwnedValue::dict().with("info", info).to_bytes()
}

fn free_udp_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn base() -> SessionConfig {
    SessionConfig {
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        enable_lsd: false,
        store_buffer_bytes: 1024 * 1024,
        reconnect_backoff: Duration::from_millis(100),
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

/// An LSD session that announces to `peer_port` (the other session's LSD port).
fn lsd_cfg(own_port: u16, peer_port: u16) -> SessionConfig {
    SessionConfig {
        enable_lsd: true,
        lsd_bind_addr: Some(SocketAddr::from(([127, 0, 0, 1], own_port))),
        lsd_extra_dests: vec![SocketAddr::from(([127, 0, 0, 1], peer_port))],
        ..base()
    }
}

async fn wait_for(
    h: &TorrentHandle,
    secs: u64,
    cond: impl Fn(&TorrentStats) -> bool,
) -> TorrentStats {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let s = h.stats();
        if cond(&s) {
            return s;
        }
        assert!(Instant::now() < deadline, "timed out; stats {s:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn seeding(
    session: &Session,
    file: &[u8],
    torrent: &[u8],
) -> (TorrentHandle, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("lsd.bin"), file).unwrap();
    let h = session
        .add_torrent(Metainfo::from_bytes(torrent).unwrap(), dir.path())
        .unwrap();
    wait_for(&h, 30, |s| s.state == TorrentState::Seeding).await;
    (h, dir)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peers_find_each_other_through_lsd_alone() {
    let file = data(PIECE * 12 + 5);
    let torrent = make_torrent(&file, false);
    let (pa, pb) = (free_udp_port(), free_udp_port());
    let seeder = Session::new(lsd_cfg(pa, pb)).await.unwrap();
    let leecher = Session::new(lsd_cfg(pb, pa)).await.unwrap();

    // The leecher listens first, so the seeder's first announce reaches a registered torrent.
    let save = tempfile::tempdir().unwrap();
    let mut h = leecher
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
        .unwrap();
    wait_for(&h, 10, |_| {
        leecher.lsd_stats().is_some_and(|s| s.tracked == 1)
    })
    .await;
    let (_sh, _dir) = seeding(&seeder, &file, &torrent).await;

    let done = tokio::time::timeout(Duration::from_secs(30), h.wait_complete())
        .await
        .expect("LSD-only download timed out");
    assert_eq!(done.state, TorrentState::Seeding, "{done:?}");
    assert_eq!(std::fs::read(save.path().join("lsd.bin")).unwrap(), file);
    let st = leecher.lsd_stats().unwrap();
    assert!(st.peers_delivered >= 1, "{st:?}");
    assert!(seeder.lsd_stats().unwrap().sent >= 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn private_torrents_are_never_announced() {
    let file = data(PIECE * 4);
    let torrent = make_torrent(&file, true);
    // The observer binds first (port 0), so no other test can take its port in between.
    let observer = UdpSocket::bind("127.0.0.1:0").unwrap();
    let pb = observer.local_addr().unwrap().port();
    let seeder = Session::new(lsd_cfg(free_udp_port(), pb)).await.unwrap();
    observer
        .set_read_timeout(Some(Duration::from_millis(1500)))
        .unwrap();
    let (_h, _dir) = seeding(&seeder, &file, &torrent).await;

    let mut buf = [0u8; 2048];
    assert!(
        observer.recv_from(&mut buf).is_err(),
        "private torrent was announced"
    );
    let st = seeder.lsd_stats().unwrap();
    assert_eq!((st.tracked, st.sent), (0, 0), "{st:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_carry_the_listen_port_for_public_torrents() {
    let file = data(PIECE * 4);
    let torrent = make_torrent(&file, false);
    let observer = UdpSocket::bind("127.0.0.1:0").unwrap();
    let pb = observer.local_addr().unwrap().port();
    observer
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let seeder = Session::new(lsd_cfg(free_udp_port(), pb)).await.unwrap();
    let (h, _dir) = seeding(&seeder, &file, &torrent).await;

    let mut buf = [0u8; 2048];
    let (n, _) = observer.recv_from(&mut buf).unwrap();
    let text = String::from_utf8_lossy(&buf[..n]).to_lowercase();
    assert!(text.starts_with("bt-search"), "{text}");
    assert!(text.contains(&h.info_hash().to_hex()), "{text}");
    assert!(
        text.contains(&format!("port: {}", seeder.local_addr().unwrap().port())),
        "{text}"
    );
}

fn filter_file(dir: &Path, body: &str) -> std::path::PathBuf {
    let p = dir.join("ipfilter.dat");
    std::fs::write(&p, body).unwrap();
    p
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outgoing_connections_to_filtered_peers_are_never_made_and_reload_lifts_it() {
    let file = data(PIECE * 6);
    let torrent = make_torrent(&file, false);
    let seeder = Session::new(base()).await.unwrap();
    let (_sh, _sd) = seeding(&seeder, &file, &torrent).await;
    let seeder_addr = seeder.local_addr().unwrap();

    let cfgdir = tempfile::tempdir().unwrap();
    let blocking = filter_file(cfgdir.path(), "# loopback\n127.0.0.0/8\n");
    let save = tempfile::tempdir().unwrap();
    let leecher = Session::new(SessionConfig {
        ip_filter_path: Some(blocking),
        ..base()
    })
    .await
    .unwrap();
    assert_eq!(leecher.ip_filter_stats().ranges, 1);
    let mut h = leecher
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
        .unwrap();
    wait_for(&h, 30, |s| s.state == TorrentState::Downloading).await;
    h.add_peers(vec![seeder_addr]).await;
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let st = h.stats();
    assert_eq!(
        (st.peers, st.connecting, st.candidates),
        (0, 0, 0),
        "{st:?}"
    );
    assert_eq!(st.downloaded, 0);
    assert!(leecher.ip_filter_stats().blocked >= 1);

    // Reload with a filter that blocks something else: the same peer now connects.
    let other = filter_file(cfgdir.path(), "10.0.0.0 - 10.255.255.255 , 000 , lan\n");
    leecher.reload_ip_filter(&other).await.unwrap();
    h.add_peers(vec![seeder_addr]).await;
    let done = tokio::time::timeout(Duration::from_secs(30), h.wait_complete())
        .await
        .expect("download after reload timed out");
    assert_eq!(done.state, TorrentState::Seeding, "{done:?}");
    assert_eq!(std::fs::read(save.path().join("lsd.bin")).unwrap(), file);

    // A reload that fails keeps the active filter.
    assert!(
        leecher
            .reload_ip_filter(cfgdir.path().join("missing"))
            .await
            .is_err()
    );
    assert_eq!(leecher.ip_filter_stats().ranges, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn incoming_connections_from_filtered_addresses_are_dropped() {
    let file = data(PIECE * 6);
    let torrent = make_torrent(&file, false);
    let cfgdir = tempfile::tempdir().unwrap();
    let seeder = Session::new(SessionConfig {
        ip_filter_path: Some(filter_file(cfgdir.path(), "127.0.0.1\n")),
        ..base()
    })
    .await
    .unwrap();
    let (_sh, _sd) = seeding(&seeder, &file, &torrent).await;
    let seeder_addr = seeder.local_addr().unwrap();

    let save = tempfile::tempdir().unwrap();
    let leecher = Session::new(base()).await.unwrap();
    let h = leecher
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
        .unwrap();
    h.add_peers(vec![seeder_addr]).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while seeder.ip_filter_stats().blocked == 0 {
        assert!(Instant::now() < deadline, "no connection was refused");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let st = h.stats();
    assert_eq!((st.peers, st.downloaded), (0, 0), "{st:?}");

    // Cleared at runtime, the next attempt gets through.
    seeder.clear_ip_filter();
    let mut h = h;
    let done = tokio::time::timeout(Duration::from_secs(30), h.wait_complete())
        .await
        .expect("download after clearing the filter timed out");
    assert_eq!(done.state, TorrentState::Seeding, "{done:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unreadable_filter_file_fails_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let r = Session::new(SessionConfig {
        ip_filter_path: Some(dir.path().join("nope.dat")),
        ..base()
    })
    .await;
    assert!(r.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reload_closes_connections_to_newly_blocked_addresses() {
    // Two leechers with nothing to trade stay connected, so the close is the filter's doing.
    let file = data(PIECE * 6);
    let torrent = make_torrent(&file, false);
    let (sa, sb) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = Session::new(base()).await.unwrap();
    let b = Session::new(base()).await.unwrap();
    let ha = a
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), sa.path())
        .unwrap();
    let hb = b
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), sb.path())
        .unwrap();
    wait_for(&ha, 30, |s| s.state == TorrentState::Downloading).await;
    wait_for(&hb, 30, |s| s.state == TorrentState::Downloading).await;
    ha.add_peers(vec![b.local_addr().unwrap()]).await;
    wait_for(&ha, 15, |s| s.peers == 1).await;

    let cfgdir = tempfile::tempdir().unwrap();
    a.reload_ip_filter(filter_file(cfgdir.path(), "127.0.0.0/8\n"))
        .await
        .unwrap();
    wait_for(&ha, 15, |s| s.peers == 0).await;
    assert!(a.ip_filter_stats().blocked >= 1);
}
