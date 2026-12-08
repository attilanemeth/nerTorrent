//! uTP as a peer transport end to end: uTP-only transfers with and without MSE, mixed
//! TCP/uTP swarms, fallback from uTP to TCP, backpressure with a tiny store buffer, and a
//! UDP tracker served over the session's shared UDP socket.

#![allow(clippy::unwrap_used)]

use std::net::{SocketAddr, SocketAddrV4};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{
    EncryptionPolicy, Session, SessionConfig, TorrentHandle, TorrentState, UtpPolicy,
};
use nt_tracker::udp::{
    UdpRequest, decode_request, encode_announce_response_v4, encode_connect_response,
};
use nt_utp::{packet::HEADER_LEN, pmtu::MAX_PAYLOAD_SIZE};
use tokio::net::UdpSocket;

const PIECE: usize = 32 * 1024;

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
        .with("name", "utp.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    let mut d = OwnedValue::dict().with("info", info);
    if let Some(a) = announce {
        d = d.with("announce", a);
    }
    d.to_bytes()
}

fn config(listen: bool, utp: UtpPolicy, enc: EncryptionPolicy) -> SessionConfig {
    SessionConfig {
        listen_addr: listen.then(|| "127.0.0.1:0".parse().unwrap()),
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        store_buffer_bytes: 1024 * 1024,
        encryption: enc,
        utp,
        utp_connect_timeout: Duration::from_millis(700),
        handshake_timeout: Duration::from_secs(3),
        reconnect_backoff: Duration::from_millis(100),
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

async fn seeder(
    file: &[u8],
    torrent: &[u8],
    cfg: SessionConfig,
) -> (Session, TorrentHandle, tempfile::TempDir, SocketAddr) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("utp.bin"), file).unwrap();
    let session = Session::new(cfg).await.unwrap();
    let addr = session.local_addr().unwrap();
    let meta = Metainfo::from_bytes(torrent).unwrap();
    let mut h = session.add_torrent(meta, dir.path()).unwrap();
    let st = tokio::time::timeout(Duration::from_secs(120), h.wait_active_seeding())
        .await
        .unwrap_or_else(|_| panic!("uTP seeder not ready: {:?}", h.stats()));
    assert_eq!(st.state, TorrentState::Seeding);
    (session, h, dir, addr)
}

/// Waits for `want` on the stats (they refresh about once a second).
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

struct Leech {
    session: Session,
    handle: TorrentHandle,
    dir: tempfile::TempDir,
}

async fn leecher(
    file_len: usize,
    torrent: &[u8],
    cfg: SessionConfig,
    peers: &[SocketAddr],
) -> Leech {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(cfg).await.unwrap();
    let meta = Metainfo::from_bytes(torrent).unwrap();
    assert_eq!(meta.total_length as usize, file_len);
    let handle = session.add_torrent(meta, dir.path()).unwrap();
    if !peers.is_empty() {
        handle.add_peers(peers.to_vec()).await;
    }
    Leech {
        session,
        handle,
        dir,
    }
}

fn assert_file(l: &Leech, file: &[u8]) {
    assert_eq!(std::fs::read(l.dir.path().join("utp.bin")).unwrap(), file);
}

async fn utp_only(enc: EncryptionPolicy) {
    let file = data(PIECE * 40 + 123, 11);
    let torrent = make_torrent(&file, None);
    let (s, _h, _d, _tcp_addr) =
        seeder(&file, &torrent, config(true, UtpPolicy::Enabled, enc)).await;
    let addr = s.udp_addr().expect("the uTP seeder must have a UDP socket");
    let mut l = leecher(
        file.len(),
        &torrent,
        config(false, UtpPolicy::Prefer, enc),
        &[addr],
    )
    .await;
    let st = tokio::time::timeout(Duration::from_secs(30), l.handle.wait_complete())
        .await
        .unwrap();
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    assert_eq!(st.hash_failures, 0);
    assert_file(&l, &file);
    let st = wait_stats(&l.handle, 5, |s| s.peers > 0).await;
    assert_eq!(
        (st.peers_utp, st.peers_tcp, st.transport_fallbacks),
        (1, 0, 0)
    );
    assert_eq!(
        st.peers_encrypted,
        // `Enabled` negotiates a plaintext payload after the MSE handshake; only `Required`
        // runs RC4.
        usize::from(enc == EncryptionPolicy::Required)
    );
    assert!(s.utp_stats().unwrap().accepted >= 1);
    assert_eq!(l.session.utp_stats().unwrap().connected, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn utp_only_with_mse_enabled() {
    utp_only(EncryptionPolicy::Enabled).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn utp_only_with_mse_required() {
    utp_only(EncryptionPolicy::Required).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn utp_only_without_mse() {
    utp_only(EncryptionPolicy::Disabled).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn enabled_policy_uses_tcp_first() {
    let file = data(PIECE * 8 + 5, 12);
    let torrent = make_torrent(&file, None);
    let cfg = || config(true, UtpPolicy::Enabled, EncryptionPolicy::Enabled);
    let (s, _h, _d, addr) = seeder(&file, &torrent, cfg()).await;
    let mut l = leecher(file.len(), &torrent, cfg(), &[addr]).await;
    tokio::time::timeout(Duration::from_secs(30), l.handle.wait_complete())
        .await
        .unwrap();
    assert_file(&l, &file);
    let st = wait_stats(&l.handle, 5, |s| s.peers > 0).await;
    assert_eq!((st.peers_tcp, st.peers_utp), (1, 0));
    assert_eq!(s.utp_stats().unwrap().accepted, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "timing: loopback fallback and durable download completion depend on scheduling"]
async fn prefer_falls_back_to_tcp_when_the_peer_has_no_utp() {
    let file = data(PIECE * 8 + 5, 13);
    let torrent = make_torrent(&file, None);
    let (s, h, _d, addr) = seeder(
        &file,
        &torrent,
        config(true, UtpPolicy::Disabled, EncryptionPolicy::Enabled),
    )
    .await;
    let mut l = leecher(
        file.len(),
        &torrent,
        config(false, UtpPolicy::Prefer, EncryptionPolicy::Enabled),
        &[addr],
    )
    .await;
    let st = tokio::time::timeout(Duration::from_secs(30), l.handle.wait_complete())
        .await
        .unwrap_or_else(|_| {
            panic!(
                "TCP fallback download timed out: seeder torrent {:?}, uTP {:?}; leecher torrent {:?}, uTP {:?}",
                h.stats(),
                s.utp_stats(),
                l.handle.stats(),
                l.session.utp_stats()
            )
        });
    assert_eq!(st.hash_failures, 0);
    assert_file(&l, &file);
    let st = wait_stats(&l.handle, 5, |s| s.peers > 0).await;
    assert_eq!(
        (st.peers_tcp, st.peers_utp, st.transport_fallbacks),
        (1, 0, 1)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_and_utp_peers_in_one_torrent() {
    let file = data(PIECE * 64 + 9, 14);
    let torrent = make_torrent(&file, None);
    let (_a, _ha, _da, tcp_addr) = seeder(
        &file,
        &torrent,
        config(true, UtpPolicy::Disabled, EncryptionPolicy::Enabled),
    )
    .await;
    let (utp_seeder, _hb, _db, _tcp_addr) = seeder(
        &file,
        &torrent,
        config(true, UtpPolicy::Enabled, EncryptionPolicy::Enabled),
    )
    .await;
    let utp_addr = utp_seeder
        .udp_addr()
        .expect("the uTP seeder must have a UDP socket");
    // The download is throttled to a crawl so that it cannot finish before both peers are
    // seen. A seed closes the connection to any peer that has become a seed too (a short
    // grace after it finished seeding itself), so a leecher that completes first would lose
    // both peers, and how soon that happens depends on the machine's speed.
    let mut cfg = config(false, UtpPolicy::Prefer, EncryptionPolicy::Enabled);
    cfg.download_limit = Some(16 * 1024);
    let mut l = leecher(file.len(), &torrent, cfg, &[tcp_addr, utp_addr]).await;
    let st = wait_stats(&l.handle, 60, |s| s.peers_tcp == 1 && s.peers_utp == 1).await;
    assert_eq!((st.peers_tcp, st.peers_utp), (1, 1), "{st:?}");
    assert_ne!(st.state, TorrentState::Seeding, "{st:?}");
    l.session.set_limits(None, None);
    tokio::time::timeout(Duration::from_secs(30), l.handle.wait_complete())
        .await
        .unwrap();
    assert_file(&l, &file);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "timing: loopback uTP transfer with a small store depends on scheduling and disk I/O"]
async fn a_tiny_store_buffer_throttles_a_utp_download() {
    let file = data(PIECE * 256, 15); // 8 MiB
    let torrent = make_torrent(&file, None);
    let (s, _h, _d, _tcp_addr) = seeder(
        &file,
        &torrent,
        config(true, UtpPolicy::Enabled, EncryptionPolicy::Disabled),
    )
    .await;
    let addr = s.udp_addr().expect("the uTP seeder must have a UDP socket");
    let mut cfg = config(false, UtpPolicy::Prefer, EncryptionPolicy::Disabled);
    cfg.store_buffer_bytes = 128 * 1024;
    cfg.utp_connect_timeout = SessionConfig::default().utp_connect_timeout;
    let mut l = leecher(file.len(), &torrent, cfg, &[addr]).await;
    let st = tokio::time::timeout(Duration::from_secs(120), l.handle.wait_complete())
        .await
        .unwrap_or_else(|_| panic!("uTP download timed out: {:?}", l.handle.stats()));
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    assert_file(&l, &file);
    let lu = l.session.utp_stats().unwrap();
    let su = s.utp_stats().unwrap();
    // The driver checks the limit before forwarding a datagram's payload. With loopback
    // PMTU, the last enqueue can overshoot by up to one maximum-size uTP datagram.
    assert!(
        lu.rx_queued_max <= lu.rx_limit + MAX_PAYLOAD_SIZE + HEADER_LEN,
        "leecher driver buffered {} bytes (limit {})",
        lu.rx_queued_max,
        lu.rx_limit
    );
    assert!(su.tx_pending_max <= su.tx_limit, "{su:?}");
    assert!(st.peers_utp <= 1);
    assert!(
        su.accepted >= 1 && lu.connected >= 1,
        "seeder {su:?}; leecher {lu:?}"
    );
}

// ---- UDP tracker over the shared socket ------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_to_a_udp_tracker_through_the_session_socket() {
    let file = data(PIECE * 16 + 1, 16);
    // A fake tracker on loopback.
    let tracker = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let tracker_addr = tracker.local_addr().unwrap();
    let url = format!("udp://127.0.0.1:{}/announce", tracker_addr.port());
    let torrent = make_torrent(&file, Some(&url));
    let (_s, _h, _d, seed_addr) = seeder(
        &file,
        &torrent,
        config(true, UtpPolicy::Enabled, EncryptionPolicy::Enabled),
    )
    .await;
    let SocketAddr::V4(seed_v4) = seed_addr else {
        panic!("expected an IPv4 seeder");
    };
    let events = Arc::new(Mutex::new(Vec::new()));
    let ev = Arc::clone(&events);
    tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        loop {
            let Ok((n, from)) = tracker.recv_from(&mut buf).await else {
                return;
            };
            let reply = match decode_request(&buf[..n]) {
                Ok(UdpRequest::Connect { transaction_id }) => {
                    encode_connect_response(transaction_id, 0x1234_5678_9abc)
                }
                Ok(UdpRequest::Announce {
                    connection_id: 0x1234_5678_9abc,
                    transaction_id,
                    event,
                    ..
                }) => {
                    ev.lock().unwrap().push((from, event));
                    encode_announce_response_v4(
                        transaction_id,
                        60,
                        0,
                        1,
                        &[SocketAddrV4::new(*seed_v4.ip(), seed_v4.port())],
                    )
                }
                _ => continue,
            };
            let _ = tracker.send_to(&reply, from).await;
        }
    });
    let mut cfg = config(false, UtpPolicy::Enabled, EncryptionPolicy::Enabled);
    cfg.enable_trackers = true;
    let mut l = leecher(file.len(), &torrent, cfg, &[]).await;
    let st = tokio::time::timeout(Duration::from_secs(30), l.handle.wait_complete())
        .await
        .unwrap();
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    assert_file(&l, &file);
    let seen = events.lock().unwrap().clone();
    assert!(!seen.is_empty(), "the tracker saw no announce");
    // `started` (event 2) came from the session's shared UDP socket, not a one-off socket.
    assert_eq!(seen[0].1, 2);
    assert_eq!(seen[0].0.port(), l.session.udp_addr().unwrap().port());
}

// ---- path MTU black hole ---------------------------------------------------------------------

/// A UDP relay between a dialling peer and `target`. After `shrink_after` bytes went from the
/// dialler to the target, datagrams in the dialler-to-target direction larger than `limit`
/// are dropped (the path MTU shrank under data the sender had confirmed with probes).
/// Returns the relay's address and the number of datagrams it dropped.
async fn shrinking_relay(
    target: SocketAddr,
    shrink_after: usize,
    limit: usize,
) -> (SocketAddr, Arc<std::sync::atomic::AtomicU64>) {
    use std::sync::atomic::Ordering;
    let front = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = front.local_addr().unwrap();
    let back = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let dropped = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let counter = Arc::clone(&dropped);
    tokio::spawn(async move {
        let mut dialler: Option<SocketAddr> = None;
        let mut forwarded = 0usize;
        let (mut a, mut b) = (vec![0u8; 65536], vec![0u8; 65536]);
        loop {
            tokio::select! {
                Ok((n, from)) = front.recv_from(&mut a) => {
                    dialler = Some(from);
                    if forwarded >= shrink_after && n > limit {
                        counter.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    forwarded += n;
                    let _ = back.send_to(&a[..n], target).await;
                }
                Ok((n, _)) = back.recv_from(&mut b) => {
                    if let Some(to) = dialler {
                        let _ = front.send_to(&b[..n], to).await;
                    }
                }
            }
        }
    });
    (relay_addr, dropped)
}

/// Two partial seeds, A (dials, holds a quarter) and B (listens, holds all but the last piece),
/// exchange their pieces through a relay whose path MTU shrinks mid-transfer for A's datagrams:
/// nt-utp resets A's connection (`PmtuBlackHole`), the session redials at once with the retry
/// config (no 60 s backoff), and both end up with every piece that exists.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pmtu_black_hole_reconnects_and_completes() {
    let file = data(PIECE * 512, 17); // 16 MiB
    let quarter = file.len() / 4;
    // Nobody has the last piece, so neither torrent completes: A stays a downloader (a complete
    // torrent does not dial, so the redial would never happen) however fast B's data arrives.
    let present = file.len() - PIECE;
    let torrent = make_torrent(&file, None);
    let mut first = vec![0u8; file.len()];
    first[..quarter].copy_from_slice(&file[..quarter]);
    let mut second = vec![0u8; file.len()];
    second[quarter..present].copy_from_slice(&file[quarter..present]);
    // A does not listen: B must not be able to dial A around the relay, so only A's redial can
    // bring the transfer back.
    let mut cfg_a = config(false, UtpPolicy::Prefer, EncryptionPolicy::Disabled);
    cfg_a.reconnect_backoff = Duration::from_secs(60);
    let cfg_b = config(true, UtpPolicy::Enabled, EncryptionPolicy::Disabled);

    let dir_b = tempfile::tempdir().unwrap();
    std::fs::write(dir_b.path().join("utp.bin"), &second).unwrap();
    let b = Session::new(cfg_b).await.unwrap();
    let hb = b
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir_b.path())
        .unwrap();
    let dir_a = tempfile::tempdir().unwrap();
    std::fs::write(dir_a.path().join("utp.bin"), &first).unwrap();
    let a = Session::new(cfg_a).await.unwrap();
    let ha = a
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir_a.path())
        .unwrap();

    // B drops incoming connections while it checks its pieces; a refused first dial would sit
    // out A's 60 s backoff and hide what this test measures.
    for h in [&ha, &hb] {
        while h.stats().state == TorrentState::Checking {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    let (relay, dropped) = shrinking_relay(b.udp_addr().unwrap(), 1024 * 1024, 1400).await;
    let started = std::time::Instant::now();
    ha.add_peers(vec![relay]).await;
    let want = (file.len() / PIECE - 1) as u32;
    let done = async {
        while ha.stats().pieces_have < want || hb.stats().pieces_have < want {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    if tokio::time::timeout(Duration::from_secs(90), done)
        .await
        .is_err()
    {
        panic!(
            "no completion: A {:?} {:?} B {:?} {:?} dropped {}",
            a.utp_stats(),
            ha.stats(),
            b.utp_stats(),
            hb.stats(),
            dropped.load(std::sync::atomic::Ordering::Relaxed)
        );
    }
    let took = started.elapsed();
    let (sa, sb) = (ha.stats(), hb.stats());
    assert_eq!((sa.hash_failures, sb.hash_failures), (0, 0));
    assert_eq!(
        std::fs::read(dir_a.path().join("utp.bin")).unwrap()[..present],
        file[..present]
    );
    assert_eq!(
        std::fs::read(dir_b.path().join("utp.bin")).unwrap()[..present],
        file[..present]
    );
    let ua = a.utp_stats().unwrap();
    eprintln!(
        "black-hole test: {took:?}, dropped {}, {ua:?}",
        dropped.load(std::sync::atomic::Ordering::Relaxed)
    );
    assert!(dropped.load(std::sync::atomic::Ordering::Relaxed) > 0);
    assert!(ua.pmtu_black_holes >= 1, "{ua:?}");
    assert!(ua.pmtu_retries >= 1, "{ua:?}");
    // The first connection plus at least one reconnect, without waiting out the 60 s backoff.
    assert!(ua.connected >= 2, "{ua:?}");
    assert!(took < Duration::from_secs(60), "{took:?}");
}
