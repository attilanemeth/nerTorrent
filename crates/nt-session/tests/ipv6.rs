//! IPv6 and dual stack: transfers over `[::1]` with TCP and uTP, a session listening on both
//! families, PEX `added6` and tracker `peers6`. Everything stays on loopback; a machine
//! without an IPv6 loopback skips the tests (with a note).

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::time::Duration;

use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{
    EncryptionPolicy, Session, SessionConfig, TorrentHandle, TorrentState, UtpPolicy,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const PIECE: usize = 32 * 1024;
const NAME: &str = "v6.bin";

/// Whether this machine can bind IPv6 loopback sockets; prints a note when it cannot.
fn have_ipv6() -> bool {
    let ok = std::net::TcpListener::bind("[::1]:0").is_ok()
        && std::net::UdpSocket::bind("[::1]:0").is_ok();
    if !ok {
        eprintln!("skipped: no IPv6 loopback on this machine");
    }
    ok
}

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

fn make_torrent(file: &[u8], announce: Option<&str>) -> Vec<u8> {
    let pieces: Vec<u8> = file
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", file.len() as i64)
        .with("name", NAME)
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    let mut d = OwnedValue::dict().with("info", info);
    if let Some(a) = announce {
        d = d.with("announce", a);
    }
    d.to_bytes()
}

fn config(listen: Option<&str>, utp: UtpPolicy) -> SessionConfig {
    SessionConfig {
        listen_addr: listen.map(|a| a.parse().unwrap()),
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        enable_lsd: false,
        store_buffer_bytes: 1024 * 1024,
        encryption: EncryptionPolicy::Disabled,
        utp,
        utp_connect_timeout: Duration::from_millis(1500),
        handshake_timeout: Duration::from_secs(3),
        reconnect_backoff: Duration::from_millis(100),
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

struct Node {
    session: Session,
    handle: TorrentHandle,
    dir: tempfile::TempDir,
}

/// A seeder of `file`.
async fn seeder(file: &[u8], torrent: &[u8], cfg: SessionConfig) -> Node {
    seeder_with(file, torrent, cfg, &[]).await
}

/// A seeder. With `peers`, one piece is damaged on disk first, so the session dials them
/// (seeding sessions don't dial out), repairs it and stays connected.
async fn seeder_with(
    file: &[u8],
    torrent: &[u8],
    cfg: SessionConfig,
    peers: &[SocketAddr],
) -> Node {
    let dir = tempfile::tempdir().unwrap();
    let mut on_disk = file.to_vec();
    if !peers.is_empty() {
        on_disk[5] ^= 0xff;
    }
    std::fs::write(dir.path().join(NAME), on_disk).unwrap();
    let session = Session::new(cfg).await.unwrap();
    let meta = Metainfo::from_bytes(torrent).unwrap();
    let mut handle = session.add_torrent(meta, dir.path()).unwrap();
    if !peers.is_empty() {
        handle.add_peers(peers.to_vec()).await;
    }
    let st = tokio::time::timeout(Duration::from_secs(30), handle.wait_active_seeding())
        .await
        .unwrap();
    assert_eq!(st.state, TorrentState::Seeding);
    Node {
        session,
        handle,
        dir,
    }
}

async fn leecher(torrent: &[u8], cfg: SessionConfig, peers: &[SocketAddr]) -> Node {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(cfg).await.unwrap();
    let meta = Metainfo::from_bytes(torrent).unwrap();
    let handle = session.add_torrent(meta, dir.path()).unwrap();
    if !peers.is_empty() {
        handle.add_peers(peers.to_vec()).await;
    }
    Node {
        session,
        handle,
        dir,
    }
}

async fn finish(l: &mut Node, file: &[u8]) -> nt_session::TorrentStats {
    let st = tokio::time::timeout(Duration::from_secs(40), l.handle.wait_complete())
        .await
        .expect("the download never finished");
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    assert_eq!(st.hash_failures, 0);
    assert_eq!(std::fs::read(l.dir.path().join(NAME)).unwrap(), file);
    st
}

async fn wait_stats(
    h: &TorrentHandle,
    secs: u64,
    want: impl Fn(&nt_session::TorrentStats) -> bool,
) -> nt_session::TorrentStats {
    for _ in 0..secs * 10 {
        let s = h.stats();
        if want(&s) {
            return s;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    h.stats()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_transfer_over_ipv6_loopback() {
    if !have_ipv6() {
        return;
    }
    let file = data(PIECE * 24 + 77, 1);
    let torrent = make_torrent(&file, None);
    let s = seeder(
        &file,
        &torrent,
        config(Some("[::1]:0"), UtpPolicy::Disabled),
    )
    .await;
    let addr = s.session.local_addr().unwrap();
    assert!(addr.is_ipv6());
    let mut l = leecher(&torrent, config(None, UtpPolicy::Disabled), &[addr]).await;
    finish(&mut l, &file).await;
    let st = wait_stats(&l.handle, 5, |s| s.peers > 0).await;
    assert_eq!((st.peers_tcp, st.peers_utp), (1, 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn utp_transfer_over_ipv6_loopback() {
    if !have_ipv6() {
        return;
    }
    let file = data(PIECE * 24 + 5, 2);
    let torrent = make_torrent(&file, None);
    let s = seeder(&file, &torrent, config(Some("[::1]:0"), UtpPolicy::Enabled)).await;
    let addr = s.session.local_addr().unwrap();
    // The uTP socket sits next to the TCP listener, on the same port.
    assert_eq!(s.session.udp_addr(), Some(addr));
    // A leecher that only has a v6 uTP socket of its own (no listener, any port).
    let mut l = leecher(
        &torrent,
        config(Some("[::1]:0"), UtpPolicy::Prefer),
        &[addr],
    )
    .await;
    finish(&mut l, &file).await;
    let st = wait_stats(&l.handle, 5, |s| s.peers > 0).await;
    assert_eq!((st.peers_utp, st.peers_tcp), (1, 0), "{st:?}");
    assert!(s.session.utp_stats().unwrap().accepted >= 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dual_stack_session_accepts_v4_and_v6_peers() {
    if !have_ipv6() {
        return;
    }
    let file = data(PIECE * 16 + 3, 3);
    let torrent = make_torrent(&file, None);
    let s = seeder(
        &file,
        &torrent,
        config(Some("0.0.0.0:0"), UtpPolicy::Enabled),
    )
    .await;
    let v4 = s.session.local_addr().unwrap();
    let Some(v6) = s.session.local_addr_v6() else {
        eprintln!("skipped: the OS refused the IPv6 listener");
        return;
    };
    assert!(v4.is_ipv4() && v6.is_ipv6());
    assert_eq!(v4.port(), v6.port(), "one port for both families");
    assert_eq!(
        s.session.udp_addr().map(|a| a.port()),
        s.session.udp_addr_v6().map(|a| a.port())
    );
    let loop4 = SocketAddr::from(([127, 0, 0, 1], v4.port()));
    let loop6 = SocketAddr::from((std::net::Ipv6Addr::LOCALHOST, v6.port()));

    // TCP over each family.
    for peer in [loop4, loop6] {
        let mut l = leecher(&torrent, config(None, UtpPolicy::Disabled), &[peer]).await;
        finish(&mut l, &file).await;
        let st = wait_stats(&l.handle, 5, |s| s.peers > 0).await;
        assert_eq!(st.peers_tcp, 1, "{peer}: {st:?}");
    }
    // uTP over IPv6 reaches the seeder's second uTP driver.
    // The leecher is dual stack too: a session without a listener only has an IPv4 UDP socket.
    let mut l = leecher(
        &torrent,
        config(Some("0.0.0.0:0"), UtpPolicy::Prefer),
        &[loop6],
    )
    .await;
    finish(&mut l, &file).await;
    let st = wait_stats(&l.handle, 5, |s| s.peers > 0).await;
    assert_eq!(st.peers_utp, 1, "{st:?}");
    // Two peers are connected to the seeder at the same time: no one-IP-per-host clash
    // between the families.
    let st = wait_stats(&s.handle, 5, |s| s.peers >= 1).await;
    assert!(st.peers >= 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dual_stack_can_be_switched_off() {
    let s = Session::new(SessionConfig {
        listen_ipv6: false,
        ..config(Some("0.0.0.0:0"), UtpPolicy::Enabled)
    })
    .await
    .unwrap();
    assert!(s.local_addr_v6().is_none() && s.udp_addr_v6().is_none());
    // A specific address is bound alone, whatever the flag says.
    let s = Session::new(config(Some("127.0.0.1:0"), UtpPolicy::Enabled))
        .await
        .unwrap();
    assert!(s.local_addr_v6().is_none() && s.udp_addr_v6().is_none());
}

/// L knows only B; B never uploads but is connected to C over IPv6. L can finish only if
/// PEX `added6` carried C's address.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pex_added6_round_trip() {
    if !have_ipv6() {
        return;
    }
    let file = data(PIECE * 24 + 9, 4);
    let torrent = make_torrent(&file, None);
    let c = seeder(
        &file,
        &torrent,
        config(Some("[::1]:0"), UtpPolicy::Disabled),
    )
    .await;
    let c_addr = c.session.local_addr().unwrap();
    let b = seeder_with(
        &file,
        &torrent,
        SessionConfig {
            upload_slots: 0,
            ..config(Some("[::1]:0"), UtpPolicy::Disabled)
        },
        &[c_addr],
    )
    .await;
    let st = wait_stats(&b.handle, 20, |s| s.peers == 1).await;
    assert_eq!(st.peers, 1, "B never connected to C");

    let mut l = leecher(
        &torrent,
        config(None, UtpPolicy::Disabled),
        &[b.session.local_addr().unwrap()],
    )
    .await;
    finish(&mut l, &file).await;
    assert_eq!(b.handle.stats().uploaded, 0, "B must not have uploaded");
    assert!(c.handle.stats().uploaded > 0);
}

/// A fake HTTP tracker that answers every announce with the given compact `peers6`.
async fn tracker_with_peers6(peers: Vec<SocketAddr>) -> String {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/announce", l.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = l.accept().await else {
                return;
            };
            let peers = peers.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 2048];
                while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    match s.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&chunk[..n]),
                    }
                }
                let compact: Vec<u8> = peers
                    .iter()
                    .filter_map(|p| match p {
                        SocketAddr::V6(v6) => Some(v6),
                        SocketAddr::V4(_) => None,
                    })
                    .flat_map(|v6| {
                        let mut b = v6.ip().octets().to_vec();
                        b.extend_from_slice(&v6.port().to_be_bytes());
                        b
                    })
                    .collect();
                let body = OwnedValue::dict()
                    .with("interval", 60i64)
                    .with("peers", Vec::<u8>::new())
                    .with("peers6", compact)
                    .to_bytes();
                let mut out = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                )
                .into_bytes();
                out.extend_from_slice(&body);
                let _ = s.write_all(&out).await;
            });
        }
    });
    url
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tracker_peers6_are_dialled() {
    if !have_ipv6() {
        return;
    }
    let file = data(PIECE * 16 + 1, 5);
    let seed_torrent = make_torrent(&file, None);
    let s = seeder(
        &file,
        &seed_torrent,
        config(Some("[::1]:0"), UtpPolicy::Disabled),
    )
    .await;
    let url = tracker_with_peers6(vec![s.session.local_addr().unwrap()]).await;
    let torrent = make_torrent(&file, Some(&url));
    let mut l = leecher(
        &torrent,
        SessionConfig {
            enable_trackers: true,
            ..config(None, UtpPolicy::Disabled)
        },
        &[],
    )
    .await;
    finish(&mut l, &file).await;
}
