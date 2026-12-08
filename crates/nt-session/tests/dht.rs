//! The Mainline DHT in the session, on loopback only: a magnet link without trackers or peer
//! hints finds the seeder through the DHT; private torrents stay out of it; BEP 5 `port`
//! messages go both ways.

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nt_bencode::OwnedValue;
use nt_core::Id20;
use nt_metainfo::{Magnet, Metainfo};
use nt_session::{Session, SessionConfig, TorrentHandle, TorrentState};
use nt_wire::{Handshake, Reserved};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, UdpSocket};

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

fn make_torrent(file: &[u8], private: bool) -> Vec<u8> {
    let pieces: Vec<u8> = file
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let mut info = OwnedValue::dict()
        .with("length", file.len() as i64)
        .with("name", "dht.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    if private {
        info = info.with("private", 1i64);
    }
    OwnedValue::dict().with("info", info).to_bytes()
}

fn config(bootstrap: Vec<String>) -> SessionConfig {
    SessionConfig {
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        enable_trackers: false,
        enable_portmap: false,
        enable_dht: true,
        // These tests are about DHT discovery: LSD (real multicast, default on) would let
        // sessions of this very test, or of other processes running the same infohash, find
        // each other by a second route at an unpredictable moment.
        enable_lsd: false,
        dht_bootstrap: bootstrap,
        dht_unlimited_queries: true,
        store_buffer_bytes: 1024 * 1024,
        handshake_timeout: Duration::from_secs(3),
        reconnect_backoff: Duration::from_millis(100),
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

async fn wait_until(what: &str, secs: u64, mut cond: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(secs);
    while !cond() {
        assert!(std::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn shutdown(session: &Session) {
    tokio::time::timeout(Duration::from_secs(30), session.shutdown())
        .await
        .expect("session shutdown timed out");
}

async fn seed(
    session: &Session,
    file: &[u8],
    torrent: &[u8],
) -> (TorrentHandle, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("dht.bin"), file).unwrap();
    let mut h = session
        .add_torrent(Metainfo::from_bytes(torrent).unwrap(), dir.path())
        .unwrap();
    let st = tokio::time::timeout(Duration::from_secs(30), h.wait_active_seeding())
        .await
        .unwrap();
    assert_eq!(st.state, TorrentState::Seeding);
    (h, dir)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn magnet_without_trackers_finds_the_seeder_through_the_dht() {
    let file = data(PIECE * 24 + 77, 5);
    let torrent = make_torrent(&file, false);
    let ih = Metainfo::from_bytes(&torrent).unwrap().info_hash.wire_id();

    // A node that only routes: nobody tracks anything on it.
    let router = Session::new(config(Vec::new())).await.unwrap();
    let router_addr = router.udp_addr().unwrap().to_string();

    let seeder = Session::new(config(vec![router_addr.clone()]))
        .await
        .unwrap();
    let (_h, _dir) = seed(&seeder, &file, &torrent).await;
    // Its first lookup and announce have finished: the router knows the seeder.
    wait_until("seeder announced", 20, || {
        seeder.dht_stats().unwrap().lookups_done >= 1
    })
    .await;
    assert_eq!(seeder.dht_stats().unwrap().tracked, 1);

    let leech = Session::new(config(vec![router_addr])).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let magnet = Magnet::parse(&format!("magnet:?xt=urn:btih:{ih}")).unwrap();
    assert!(magnet.trackers.is_empty() && magnet.peers.is_empty());
    let mut l = leech.add_magnet(magnet, dir.path()).unwrap();
    let st = tokio::time::timeout(Duration::from_secs(40), l.wait_complete())
        .await
        .unwrap();
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    assert_eq!(st.hash_failures, 0);
    assert!(st.dht_peers >= 1, "{st:?}");
    assert_eq!(std::fs::read(dir.path().join("dht.bin")).unwrap(), file);
    wait_until("routing table filled", 5, || {
        leech.dht_stats().unwrap().nodes_good >= 1
    })
    .await;
    let d = leech.dht_stats().unwrap();
    assert!(d.peers_delivered >= 1, "{d:?}");
}

/// A bare UDP socket posing as the only DHT node: answers `ping` and `find_node` (with an
/// empty node list) and records every datagram.
struct FakeRouter {
    addr: SocketAddr,
    seen: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl FakeRouter {
    async fn start() -> Self {
        let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = sock.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        tokio::spawn(async move {
            let mut buf = vec![0u8; 2048];
            loop {
                let Ok((n, from)) = sock.recv_from(&mut buf).await else {
                    return;
                };
                let q = buf[..n].to_vec();
                if let Some(t) = txid(&q)
                    && (contains(&q, b"9:find_node") || contains(&q, b"4:ping"))
                {
                    let mut r = b"d1:rd2:id20:".to_vec();
                    r.extend_from_slice(&[0x42; 20]);
                    r.extend_from_slice(if contains(&q, b"4:ping") {
                        b"e1:t"
                    } else {
                        b"5:nodes0:e1:t"
                    });
                    r.extend_from_slice(format!("{}:", t.len()).as_bytes());
                    r.extend_from_slice(&t);
                    r.extend_from_slice(b"1:y1:re");
                    let _ = sock.send_to(&r, from).await;
                }
                log.lock().unwrap().push(q);
            }
        });
        Self { addr, seen }
    }

    fn count(&self, needle: &[u8]) -> usize {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .filter(|q| contains(q, needle))
            .count()
    }
}

fn contains(hay: &[u8], needle: &[u8]) -> bool {
    hay.windows(needle.len()).any(|w| w == needle)
}

fn txid(q: &[u8]) -> Option<Vec<u8>> {
    let i = q.windows(3).position(|w| w == b"1:t")? + 3;
    let colon = i + q[i..].iter().position(|&b| b == b':')?;
    let len: usize = std::str::from_utf8(&q[i..colon]).ok()?.parse().ok()?;
    q.get(colon + 1..colon + 1 + len).map(<[u8]>::to_vec)
}

/// Connects as a peer that speaks the DHT extension, optionally sends `port`, and returns
/// whether the session's handshake had the DHT bit and the `port` it sent right after it.
///
/// Every call uses its own peer ID: the session refuses a second connection that claims the
/// ID of one it has not finished closing yet (the previous call's socket is dropped, but the
/// session notices later, especially under load), and would close it before its handshake.
async fn raw_peer(session: &Session, ih: Id20, send_port: Option<u16>) -> (bool, Option<u16>) {
    static NEXT_ID: AtomicU8 = AtomicU8::new(1);
    let peer_id = Id20([NEXT_ID.fetch_add(1, Ordering::Relaxed); 20]);
    let mut s = TcpStream::connect(session.local_addr().unwrap())
        .await
        .unwrap();
    let hs = Handshake {
        reserved: Reserved::NONE.with_dht(true),
        info_hash: ih,
        peer_id,
    };
    s.write_all(&hs.to_bytes()).await.unwrap();
    if let Some(p) = send_port {
        let mut m = vec![0, 0, 0, 3, 9];
        m.extend_from_slice(&p.to_be_bytes());
        s.write_all(&m).await.unwrap();
    }
    let mut buf = [0u8; 68];
    tokio::time::timeout(Duration::from_secs(5), s.read_exact(&mut buf))
        .await
        .unwrap()
        .unwrap();
    let dht_bit = buf[27] & 1 != 0;
    let mut msg = [0u8; 7];
    let port = match tokio::time::timeout(Duration::from_secs(2), s.read_exact(&mut msg)).await {
        Ok(Ok(_)) if msg[..5] == [0, 0, 0, 3, 9] => Some(u16::from_be_bytes([msg[5], msg[6]])),
        _ => None,
    };
    (dht_bit, port)
}

async fn private_or_public(private: bool) {
    let file = data(PIECE * 3, 9);
    let torrent = make_torrent(&file, private);
    let ih = Metainfo::from_bytes(&torrent).unwrap().info_hash.wire_id();
    let router = FakeRouter::start().await;
    let session = Session::new(config(vec![router.addr.to_string()]))
        .await
        .unwrap();
    let (_h, _dir) = seed(&session, &file, &torrent).await;
    // The node works: it bootstrapped from the router.
    wait_until("bootstrap", 10, || router.count(b"9:find_node") >= 1).await;

    let (dht_bit, port) = raw_peer(&session, ih, None).await;
    if private {
        // No lookups, no announces, no DHT bit, no `port`, nothing tracked.
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(router.count(b"9:get_peers"), 0);
        assert_eq!(router.count(b"13:announce_peer"), 0);
        assert_eq!(session.dht_stats().unwrap().tracked, 0);
        assert!(!dht_bit && port.is_none());
    } else {
        wait_until("get_peers", 10, || router.count(b"9:get_peers") >= 1).await;
        assert!(contains(
            &router
                .seen
                .lock()
                .unwrap()
                .iter()
                .find(|q| contains(q, b"9:get_peers"))
                .unwrap()
                .clone(),
            &ih.0
        ));
        assert_eq!(session.dht_stats().unwrap().tracked, 1);
        assert!(dht_bit);
        assert_eq!(port, Some(session.udp_addr().unwrap().port()));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_torrent_never_touches_the_dht() {
    private_or_public(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_torrent_is_looked_up_and_advertises_its_dht_port() {
    private_or_public(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn port_message_leads_to_a_ping() {
    let file = data(PIECE * 2, 3);
    let torrent = make_torrent(&file, false);
    let ih = Metainfo::from_bytes(&torrent).unwrap().info_hash.wire_id();
    let session = Session::new(config(Vec::new())).await.unwrap();
    let (_h, _dir) = seed(&session, &file, &torrent).await;

    let node = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let node_port = node.local_addr().unwrap().port();
    let (dht_bit, _) = raw_peer(&session, ih, Some(node_port)).await;
    assert!(dht_bit);
    let mut buf = [0u8; 512];
    let (n, from) = tokio::time::timeout(Duration::from_secs(5), node.recv_from(&mut buf))
        .await
        .expect("no ping after the port message")
        .unwrap();
    assert_eq!(from, session.udp_addr().unwrap());
    assert!(contains(&buf[..n], b"4:ping") && contains(&buf[..n], b"1:y1:q"));
    let d = session.dht_stats().unwrap();
    assert_eq!((d.port_nodes, d.probes_queued), (1, 1));
}

/// A peer's `port` leads to a real node: a second session answers the probe, and the first
/// one's routing table (not just a counter) holds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn port_message_adds_the_node_to_the_routing_table() {
    let file = data(PIECE * 2, 4);
    let torrent = make_torrent(&file, false);
    let ih = Metainfo::from_bytes(&torrent).unwrap().info_hash.wire_id();
    let session = Session::new(config(Vec::new())).await.unwrap();
    let (_h, _dir) = seed(&session, &file, &torrent).await;
    let other = Session::new(config(Vec::new())).await.unwrap();
    assert_eq!(session.dht_stats().unwrap().nodes_good, 0);

    let (dht_bit, _) = raw_peer(&session, ih, Some(other.udp_addr().unwrap().port())).await;
    assert!(dht_bit);
    wait_until("node in the routing table", 10, || {
        let d = session.dht_stats().unwrap();
        d.nodes_good + d.nodes_questionable >= 1
    })
    .await;
    let d = session.dht_stats().unwrap();
    assert_eq!((d.port_nodes, d.probes_queued), (1, 1));
}

/// A UDP socket answering `ping` and `find_node` like a node that reports `ip` (BEP 42) as
/// the asker's address; the reported port is `port`, after `delay`.
async fn fake_reporter(report: Option<([u8; 4], u16)>, delay: Duration) -> SocketAddr {
    let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = sock.local_addr().unwrap();
    let sock = Arc::new(sock);
    tokio::spawn(async move {
        let mut buf = vec![0u8; 2048];
        loop {
            let Ok((n, from)) = sock.recv_from(&mut buf).await else {
                return;
            };
            let q = buf[..n].to_vec();
            let Some(t) = txid(&q) else { continue };
            if !(contains(&q, b"9:find_node") || contains(&q, b"4:ping")) {
                continue;
            }
            let mut r = b"d".to_vec();
            if let Some((ip, port)) = report {
                r.extend_from_slice(b"2:ip6:");
                r.extend_from_slice(&ip);
                r.extend_from_slice(&port.to_be_bytes());
            }
            r.extend_from_slice(b"1:rd2:id20:");
            r.extend_from_slice(&[0x42; 20]);
            r.extend_from_slice(if contains(&q, b"4:ping") {
                b"e1:t"
            } else {
                b"5:nodes0:e1:t"
            });
            r.extend_from_slice(format!("{}:", t.len()).as_bytes());
            r.extend_from_slice(&t);
            r.extend_from_slice(b"1:y1:re");
            let sock = Arc::clone(&sock);
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                let _ = sock.send_to(&r, from).await;
            });
        }
    });
    addr
}

const PUBLIC_IP: [u8; 4] = [93, 184, 216, 34];

/// BEP 42: one report of a public address is not enough to change the node ID; two agreeing
/// ones rekey it in place.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn external_address_reports_alone_do_not_rekey() {
    // One router, one report (its later replies repeat the same address and port).
    let one = fake_reporter(Some((PUBLIC_IP, 40000)), Duration::ZERO).await;
    let s = Session::new(config(vec![one.to_string()])).await.unwrap();
    let id_before = s.dht_stats().unwrap().node_id;
    wait_until("one report", 10, || {
        s.dht_stats().unwrap().external_reports >= 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let d = s.dht_stats().unwrap();
    assert_eq!((d.external_reports, d.id_rekeys), (1, 0), "{d:?}");
    assert_eq!(d.node_id, id_before);
    assert_eq!(d.external_addr, Some(SocketAddr::from((PUBLIC_IP, 40000))));

    // Three routers that see us on three different ports. They all sit on 127.0.0.1, i.e.
    // in one /16, so the driver's vote (≥ 2 reporters from distinct /16 or /48, nt-dht #69)
    // must not agree: reports are counted, the node ID stays. The vote itself, including
    // the rekey, is tested in nt-dht.
    let mut routers = Vec::new();
    for i in 0..3u16 {
        routers.push(
            fake_reporter(
                Some((PUBLIC_IP, 40001 + i)),
                Duration::from_millis(100 * u64::from(i)),
            )
            .await
            .to_string(),
        );
    }
    let s = Session::new(config(routers)).await.unwrap();
    let id_before = s.dht_stats().unwrap().node_id;
    wait_until("reports", 10, || {
        s.dht_stats().unwrap().external_reports >= 2
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let d = s.dht_stats().unwrap();
    assert_eq!(d.id_rekeys, 0, "{d:?}");
    assert_eq!(d.node_id, id_before);
}

fn state_config(dir: &std::path::Path, bootstrap: Vec<String>) -> SessionConfig {
    SessionConfig {
        state_dir: Some(dir.to_path_buf()),
        ..config(bootstrap)
    }
}

/// The routing table survives a restart: shutdown writes `dht.dat`, a new session loads it
/// and probes the saved nodes (no router needed).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "timing: peer PORT delivery and DHT verification use real loopback sockets"]
async fn dht_nodes_are_saved_and_loaded() {
    let state = tempfile::tempdir().unwrap();
    let file = data(PIECE * 2, 6);
    let torrent = make_torrent(&file, false);
    let ih = Metainfo::from_bytes(&torrent).unwrap().info_hash.wire_id();
    // Three DHT nodes on different ports of the same host share one routing slot.
    let mut nodes = Vec::new();
    for _ in 0..3 {
        nodes.push(Session::new(config(Vec::new())).await.unwrap());
    }
    // The first run learns them from peers' `port` messages.
    let first = Session::new(state_config(state.path(), Vec::new()))
        .await
        .unwrap();
    assert_eq!(first.dht_stats().unwrap().saved_nodes_loaded, 0);
    let (_h, _dir) = seed(&first, &file, &torrent).await;
    for n in &nodes {
        let (dht_bit, _) = raw_peer(&first, ih, Some(n.udp_addr().unwrap().port())).await;
        assert!(dht_bit);
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let dht = first.dht_stats().unwrap();
        if dht.port_nodes >= 3 && dht.nodes_good == 1 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for port messages and a verified route \
             (port_nodes={}, probes_queued={}, nodes_good={}, nodes_questionable={}, \
             sent={}, received={}, send_dropped={})",
            dht.port_nodes,
            dht.probes_queued,
            dht.nodes_good,
            dht.nodes_questionable,
            dht.sent,
            dht.received,
            dht.send_dropped,
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    shutdown(&first).await;
    assert!(state.path().join("dht.dat").is_file());
    drop(_h);
    drop(first);

    // Restart without any router: only the file leads to the network.
    let second = Session::new(state_config(state.path(), Vec::new()))
        .await
        .unwrap();
    // `dht.dat` is read on a blocking thread when the DHT task starts: poll for it.
    wait_until("saved nodes loaded", 20, || {
        second.dht_stats().unwrap().saved_nodes_loaded == 1
    })
    .await;
    wait_until("saved nodes probed", 20, || {
        second.dht_stats().unwrap().nodes_good == 1
    })
    .await;
    drop(second);
    drop(nodes);
}

/// Prints the time from session start to the first DHT peers (router, seeder, leecher on
/// loopback; run with `--nocapture`). The assertion is only a sanity bound (a lookup that
/// got no answer is retried after 60 s).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn startup_latency_report() {
    let file = data(PIECE * 4, 11);
    let torrent = make_torrent(&file, false);
    let ih = Metainfo::from_bytes(&torrent).unwrap().info_hash.wire_id();
    let router = Session::new(config(Vec::new())).await.unwrap();
    let router_addr = router.udp_addr().unwrap().to_string();
    let seeder = Session::new(config(vec![router_addr.clone()]))
        .await
        .unwrap();
    let (_h, _dir) = seed(&seeder, &file, &torrent).await;
    wait_until("seeder announced", 90, || {
        seeder.dht_stats().unwrap().lookups_done >= 1
    })
    .await;
    let mut samples = Vec::new();
    for _ in 0..5 {
        let started = std::time::Instant::now();
        let leech = Session::new(config(vec![router_addr.clone()]))
            .await
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let magnet = Magnet::parse(&format!("magnet:?xt=urn:btih:{ih}")).unwrap();
        let _l = leech.add_magnet(magnet, dir.path()).unwrap();
        wait_until("first DHT peers", 90, || {
            leech.dht_stats().unwrap().peers_delivered >= 1
        })
        .await;
        samples.push(started.elapsed());
    }
    eprintln!("DHT startup latency (session start to first peers): {samples:?}");
    assert!(samples.iter().all(|s| *s < Duration::from_secs(20)));
}

/// Peers the DHT reports on a private address are not dialled by a session that faces the
/// internet (its listen address is a wildcard); an address given explicitly is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn private_dht_peers_are_not_dialled_but_explicit_ones_are() {
    let file = data(PIECE * 6 + 5, 9);
    let torrent = make_torrent(&file, false);
    let ih = Metainfo::from_bytes(&torrent).unwrap().info_hash.wire_id();

    let router = Session::new(config(Vec::new())).await.unwrap();
    let router_addr = router.udp_addr().unwrap().to_string();
    let seeder = Session::new(config(vec![router_addr.clone()]))
        .await
        .unwrap();
    let (_h, _dir) = seed(&seeder, &file, &torrent).await;
    wait_until("seeder announced", 20, || {
        seeder.dht_stats().unwrap().lookups_done >= 1
    })
    .await;

    let leech = Session::new(SessionConfig {
        listen_addr: Some("0.0.0.0:0".parse().unwrap()),
        ..config(vec![router_addr])
    })
    .await
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let magnet = Magnet::parse(&format!("magnet:?xt=urn:btih:{ih}")).unwrap();
    let mut l = leech.add_magnet(magnet, dir.path()).unwrap();
    wait_until("the DHT delivered the seeder", 30, || {
        leech.dht_stats().unwrap().peers_delivered >= 1
    })
    .await;
    // Give a (wrongly) accepted address time to be dialled.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let st = l.stats();
    assert_eq!((st.peers, st.candidates), (0, 0), "{st:?}");
    assert_ne!(st.state, TorrentState::Seeding);

    l.add_peers(vec![seeder.local_addr().unwrap()]).await;
    let st = tokio::time::timeout(Duration::from_secs(40), l.wait_complete())
        .await
        .unwrap();
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    assert_eq!(std::fs::read(dir.path().join("dht.bin")).unwrap(), file);
}
