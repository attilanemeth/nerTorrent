//! SOCKS5 and HTTP CONNECT proxies for peers, HTTP trackers and web seeds, and `force_proxy`.
//! Every proxy, tracker, web seed and peer here is a loopback socket of the test: no real
//! network.

#![allow(clippy::unwrap_used)]

use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use nt_bencode::OwnedValue as V;
use nt_core::Id20;
use nt_metainfo::Metainfo;
use nt_session::{
    DetailInclude, ProxyConfig, ProxyKind, Session, SessionConfig, TorrentHandle, TorrentState,
    TrackerState, UtpPolicy,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt, copy_bidirectional};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::oneshot;

const PIECE: usize = 32 * 1024;
const SOCKS5_CONNECTED: [u8; 10] = [5, 0, 0, 1, 0, 0, 0, 0, 0, 0];

// ---- captured logs -----------------------------------------------------------------------

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl io::Write for Log {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Log {
    type Writer = Log;
    fn make_writer(&'a self) -> Log {
        self.clone()
    }
}

fn log() -> Log {
    static LOG: OnceLock<Log> = OnceLock::new();
    LOG.get_or_init(|| {
        let log = Log::default();
        tracing::subscriber::set_global_default(
            tracing_subscriber::fmt()
                .with_writer(log.clone())
                .with_ansi(false)
                .with_max_level(tracing::Level::DEBUG)
                .finish(),
        )
        .unwrap();
        log
    })
    .clone()
}

impl Log {
    fn count(&self, needle: &str) -> usize {
        String::from_utf8_lossy(&self.0.lock().unwrap())
            .matches(needle)
            .count()
    }
}

// ---- an in-process proxy -----------------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Socks5,
    Http,
}

struct Proxy {
    addr: SocketAddr,
    /// `host:port` of every tunnel / forwarded request the proxy set up.
    targets: Arc<Mutex<Vec<String>>>,
    auth_failures: Arc<AtomicUsize>,
}

impl Proxy {
    async fn start(mode: Mode, creds: Option<(&str, &str)>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let targets = Arc::new(Mutex::new(Vec::new()));
        let auth_failures = Arc::new(AtomicUsize::new(0));
        let creds = creds.map(|(u, p)| (u.to_owned(), p.to_owned()));
        let (t, a) = (Arc::clone(&targets), Arc::clone(&auth_failures));
        tokio::spawn(async move {
            loop {
                let Ok((s, _)) = listener.accept().await else {
                    return;
                };
                let (t, a, creds) = (Arc::clone(&t), Arc::clone(&a), creds.clone());
                tokio::spawn(async move {
                    let _ = match mode {
                        Mode::Socks5 => socks5(s, creds, t, a).await,
                        Mode::Http => http(s, creds, t, a).await,
                    };
                });
            }
        });
        Self {
            addr,
            targets,
            auth_failures,
        }
    }

    fn saw(&self, target: SocketAddr) -> bool {
        self.targets
            .lock()
            .unwrap()
            .iter()
            .any(|t| *t == target.to_string())
    }

    fn tunnels(&self) -> usize {
        self.targets.lock().unwrap().len()
    }

    fn rejected(&self) -> usize {
        self.auth_failures.load(Ordering::SeqCst)
    }

    fn config(&self, mode: Mode, creds: Option<(&str, &str)>) -> ProxyConfig {
        ProxyConfig {
            kind: if mode == Mode::Socks5 {
                ProxyKind::Socks5
            } else {
                ProxyKind::Http
            },
            host: "127.0.0.1".into(),
            port: self.addr.port(),
            username: creds.map(|c| c.0.to_owned()),
            password: creds.map(|c| c.1.to_owned()),
            ..ProxyConfig::default()
        }
    }
}

async fn socks5(
    mut s: TcpStream,
    creds: Option<(String, String)>,
    targets: Arc<Mutex<Vec<String>>>,
    failures: Arc<AtomicUsize>,
) -> io::Result<()> {
    let Some(target) = socks5_target(&mut s, creds, &failures).await? else {
        return Ok(());
    };
    let Ok(mut upstream) = TcpStream::connect(&target).await else {
        return s.write_all(&[5, 5, 0, 1, 0, 0, 0, 0, 0, 0]).await;
    };
    targets.lock().unwrap().push(target);
    s.write_all(&SOCKS5_CONNECTED).await?;
    copy_bidirectional(&mut s, &mut upstream).await.map(|_| ())
}

async fn socks5_target(
    s: &mut TcpStream,
    creds: Option<(String, String)>,
    failures: &AtomicUsize,
) -> io::Result<Option<String>> {
    let mut head = [0u8; 2];
    s.read_exact(&mut head).await?;
    let mut methods = vec![0u8; head[1] as usize];
    s.read_exact(&mut methods).await?;
    if let Some((user, pass)) = creds {
        if !methods.contains(&2) {
            failures.fetch_add(1, Ordering::SeqCst);
            s.write_all(&[5, 0xff]).await?;
            return Ok(None);
        }
        s.write_all(&[5, 2]).await?;
        let mut v = [0u8; 2];
        s.read_exact(&mut v).await?;
        let mut u = vec![0u8; v[1] as usize];
        s.read_exact(&mut u).await?;
        let mut l = [0u8; 1];
        s.read_exact(&mut l).await?;
        let mut p = vec![0u8; l[0] as usize];
        s.read_exact(&mut p).await?;
        if u != user.as_bytes() || p != pass.as_bytes() {
            failures.fetch_add(1, Ordering::SeqCst);
            s.write_all(&[1, 1]).await?;
            return Ok(None);
        }
        s.write_all(&[1, 0]).await?;
    } else {
        s.write_all(&[5, 0]).await?;
    }
    let mut req = [0u8; 4];
    s.read_exact(&mut req).await?;
    let target = match req[3] {
        1 => {
            let mut b = [0u8; 6];
            s.read_exact(&mut b).await?;
            format!(
                "{}.{}.{}.{}:{}",
                b[0],
                b[1],
                b[2],
                b[3],
                u16::from_be_bytes([b[4], b[5]])
            )
        }
        3 => {
            let mut n = [0u8; 1];
            s.read_exact(&mut n).await?;
            let mut b = vec![0u8; n[0] as usize + 2];
            s.read_exact(&mut b).await?;
            let port = u16::from_be_bytes([b[b.len() - 2], b[b.len() - 1]]);
            format!("{}:{port}", String::from_utf8_lossy(&b[..b.len() - 2]))
        }
        _ => return Err(io::Error::other("unsupported address type")),
    };
    Ok(Some(target))
}

fn base64(input: &[u8]) -> String {
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for c in input.chunks(3) {
        let n = (u32::from(c[0]) << 16)
            | (u32::from(*c.get(1).unwrap_or(&0)) << 8)
            | u32::from(*c.get(2).unwrap_or(&0));
        for i in 0..4 {
            if i <= c.len() {
                out.push(T[(n >> (18 - 6 * i) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

async fn http(
    mut s: TcpStream,
    creds: Option<(String, String)>,
    targets: Arc<Mutex<Vec<String>>>,
    failures: Arc<AtomicUsize>,
) -> io::Result<()> {
    let mut buf = Vec::new();
    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
        let mut chunk = [0u8; 1024];
        let n = s.read(&mut chunk).await?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    let head = String::from_utf8_lossy(&buf).into_owned();
    let mut lines = head.split("\r\n");
    let first = lines.next().unwrap_or("").to_owned();
    let headers: Vec<&str> = lines.take_while(|l| !l.is_empty()).collect();
    if let Some((user, pass)) = creds {
        let want = format!("Basic {}", base64(format!("{user}:{pass}").as_bytes()));
        let ok = headers.iter().any(|l| {
            l.split_once(':').is_some_and(|(k, v)| {
                k.eq_ignore_ascii_case("proxy-authorization") && v.trim() == want
            })
        });
        if !ok {
            failures.fetch_add(1, Ordering::SeqCst);
            return s
                .write_all(b"HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic\r\nContent-Length: 0\r\n\r\n")
                .await;
        }
    }
    let mut parts = first.split(' ');
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("").to_owned();
    if method == "CONNECT" {
        let Ok(mut up) = TcpStream::connect(&target).await else {
            return s.write_all(b"HTTP/1.1 502 Bad Gateway\r\n\r\n").await;
        };
        targets.lock().unwrap().push(target);
        s.write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
            .await?;
        return copy_bidirectional(&mut s, &mut up).await.map(|_| ());
    }
    // Absolute-URI form: forward the request in origin form and relay the answer.
    let url = url::Url::parse(&target).map_err(io::Error::other)?;
    let authority = format!("{}:{}", url.host_str().unwrap(), url.port().unwrap_or(80));
    let mut up = TcpStream::connect(&authority).await?;
    targets.lock().unwrap().push(authority);
    let origin = match url.query() {
        Some(q) => format!("{}?{q}", url.path()),
        None => url.path().to_owned(),
    };
    let mut req = format!("{method} {origin} HTTP/1.1\r\n");
    for h in headers {
        if !h.to_ascii_lowercase().starts_with("proxy-")
            && !h.to_ascii_lowercase().starts_with("connection:")
        {
            req.push_str(h);
            req.push_str("\r\n");
        }
    }
    req.push_str("Connection: close\r\n\r\n");
    up.write_all(req.as_bytes()).await?;
    copy_bidirectional(&mut s, &mut up).await.map(|_| ())
}

// ---- torrents and sessions ---------------------------------------------------------------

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

fn torrent_info(file: &[u8]) -> V {
    let pieces: Vec<u8> = file
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    V::dict()
        .with("length", file.len() as i64)
        .with("name", "t.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces)
}

fn torrent(file: &[u8], extra: Vec<(&str, V)>) -> Vec<u8> {
    extra
        .into_iter()
        .fold(V::dict().with("info", torrent_info(file)), |d, (k, v)| {
            d.with(k, v)
        })
        .to_bytes()
}

fn base_config() -> SessionConfig {
    SessionConfig {
        listen_addr: None,
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        enable_lsd: false,
        utp: UtpPolicy::Disabled,
        store_buffer_bytes: 1024 * 1024,
        reconnect_backoff: Duration::from_millis(100),
        connect_timeout: Duration::from_secs(3),
        tracker_min_interval: Duration::ZERO,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

async fn seeder(file: &[u8], torrent: &[u8]) -> (Session, tempfile::TempDir, SocketAddr) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("t.bin"), file).unwrap();
    let session = Session::new(SessionConfig {
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        ..base_config()
    })
    .await
    .unwrap();
    let addr = session.local_addr().unwrap();
    let mut h = session
        .add_torrent(Metainfo::from_bytes(torrent).unwrap(), dir.path())
        .unwrap();
    let st = tokio::time::timeout(Duration::from_secs(30), h.wait_active_seeding())
        .await
        .unwrap();
    assert_eq!(st.state, TorrentState::Seeding);
    (session, dir, addr)
}

async fn leech(cfg: SessionConfig, torrent: &[u8]) -> (Session, TorrentHandle, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(cfg).await.unwrap();
    let h = session
        .add_torrent(Metainfo::from_bytes(torrent).unwrap(), dir.path())
        .unwrap();
    (session, h, dir)
}

async fn download_through(mode: Mode) {
    let file = data(PIECE * 5 + 123);
    let t = torrent(&file, vec![]);
    let (_s, _sd, seed) = seeder(&file, &t).await;
    let proxy = Proxy::start(mode, None).await;
    let cfg = SessionConfig {
        proxy: proxy.config(mode, None),
        ..base_config()
    };
    let (_ls, mut h, dir) = leech(cfg, &t).await;
    h.add_peers(vec![seed]).await;
    let st = tokio::time::timeout(Duration::from_secs(30), h.wait_complete())
        .await
        .expect("download timed out");
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    assert_eq!(std::fs::read(dir.path().join("t.bin")).unwrap(), file);
    assert!(proxy.saw(seed), "the peer connection did not use the proxy");
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peers_connect_through_a_socks5_proxy() {
    download_through(Mode::Socks5).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peers_connect_through_an_http_connect_proxy() {
    download_through(Mode::Http).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn credentials_are_used_and_bad_ones_fail_cleanly() {
    let log = log();
    let file = data(PIECE * 3);
    let t = torrent(&file, vec![]);
    let (_s, _sd, seed) = seeder(&file, &t).await;
    for mode in [Mode::Socks5, Mode::Http] {
        let proxy = Proxy::start(mode, Some(("alice", "p@ss:word"))).await;
        // Right credentials: the download works.
        let cfg = SessionConfig {
            proxy: proxy.config(mode, Some(("alice", "p@ss:word"))),
            ..base_config()
        };
        let (_ls, mut h, _d) = leech(cfg, &t).await;
        h.add_peers(vec![seed]).await;
        let st = tokio::time::timeout(Duration::from_secs(30), h.wait_complete())
            .await
            .expect("download timed out");
        assert_eq!(st.state, TorrentState::Seeding);
        assert!(proxy.saw(seed));
        assert_eq!(proxy.rejected(), 0);
        h.shutdown().await;

        // Wrong password: dials fail, nothing connects, nothing crashes, and the rejection
        // is logged once however many dials there are.
        let tunnels = proxy.tunnels();
        let before = log.count("the proxy rejected our credentials");
        let cfg = SessionConfig {
            proxy: proxy.config(mode, Some(("alice", "wrong"))),
            ..base_config()
        };
        let (ls, h, _d) = leech(cfg, &t).await;
        h.add_peers(vec![seed]).await;
        let deadline = Instant::now() + Duration::from_secs(20);
        while proxy.rejected() < 3 {
            assert!(Instant::now() < deadline, "no repeated dials");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(
            proxy.tunnels(),
            tunnels,
            "a tunnel opened despite bad credentials"
        );
        assert_eq!(h.stats().downloaded, 0);
        assert_ne!(h.stats().state, TorrentState::Seeding);
        let after = log.count("the proxy rejected our credentials");
        assert_eq!(after - before, 1, "auth failure logged per dial");
        h.shutdown().await;
        ls.shutdown().await;
        // The proxy's own credentials never show up in the logs.
        assert_eq!(log.count("wrong"), 0);
        assert_eq!(log.count("p@ss"), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_proxy_is_an_ordinary_dial_failure() {
    let file = data(PIECE * 3);
    let t = torrent(&file, vec![]);
    let (_s, _sd, seed) = seeder(&file, &t).await;
    // A port nothing listens on.
    let port = {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        l.local_addr().unwrap().port()
    };
    let cfg = SessionConfig {
        proxy: ProxyConfig {
            kind: ProxyKind::Socks5,
            host: "127.0.0.1".into(),
            port,
            ..ProxyConfig::default()
        },
        ..base_config()
    };
    let (ls, h, _d) = leech(cfg, &t).await;
    h.add_peers(vec![seed]).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let st = h.stats();
    assert_eq!(st.downloaded, 0);
    assert_eq!(st.peers, 0);
    assert!(st.error.is_none(), "{:?}", st.error);
    h.shutdown().await;
    ls.shutdown().await;
}

#[tokio::test]
async fn unusable_settings_stop_the_session_from_starting() {
    for proxy in [
        // `force_proxy` without a proxy would silently leak or silently do nothing.
        ProxyConfig {
            force_proxy: true,
            ..ProxyConfig::default()
        },
        ProxyConfig {
            kind: ProxyKind::Http,
            host: "127.0.0.1".into(),
            port: 0,
            ..ProxyConfig::default()
        },
        ProxyConfig {
            kind: ProxyKind::Socks5,
            host: "127.0.0.1".into(),
            port: 1080,
            username: Some("only-a-user".into()),
            ..ProxyConfig::default()
        },
    ] {
        let err = match Session::new(SessionConfig {
            proxy,
            ..base_config()
        })
        .await
        {
            Ok(_) => panic!("must not start"),
            Err(e) => e,
        };
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(!err.to_string().contains("only-a-user"));
    }
}

// ---- trackers ----------------------------------------------------------------------------

/// A fake HTTP tracker answering every announce with no peers; counts requests.
struct Tracker {
    addr: SocketAddr,
    hits: Arc<AtomicUsize>,
}

impl Tracker {
    async fn start() -> Self {
        Self::start_with_scrape(None).await
    }

    async fn start_with_scrape(hash: Option<Id20>) -> Self {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let h = Arc::clone(&hits);
        tokio::spawn(async move {
            loop {
                let Ok((mut s, _)) = l.accept().await else {
                    return;
                };
                let h = Arc::clone(&h);
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 2048];
                    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                        match s.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    }
                    h.fetch_add(1, Ordering::SeqCst);
                    let body = if let Some(hash) = hash
                        && buf.starts_with(b"GET /scrape?")
                    {
                        let entry = V::dict()
                            .with("complete", 3i64)
                            .with("incomplete", 5i64)
                            .with("downloaded", 42i64);
                        V::dict().with("files", V::dict().with(hash.0, entry))
                    } else {
                        V::dict()
                            .with("interval", 1800i64)
                            .with("peers", Vec::<u8>::new())
                    }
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
        Self { addr, hits }
    }

    fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }
}

fn tracker_torrent(url: &str) -> Vec<u8> {
    torrent(&data(PIECE * 2), vec![("announce", V::from(url))])
}

fn tracker_config(proxy: ProxyConfig) -> SessionConfig {
    SessionConfig {
        enable_trackers: true,
        proxy,
        ..base_config()
    }
}

async fn wait_until(what: &str, secs: u64, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while !cond() {
        assert!(Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_trackers_are_announced_to_through_the_proxy() {
    for mode in [Mode::Socks5, Mode::Http] {
        let tracker = Tracker::start().await;
        // The proxy itself is on loopback and works: the policy is about the target. The
        // tracker is a loopback `/announce`, which the session's tracker policy allows.
        let proxy = Proxy::start(mode, Some(("u", "p"))).await;
        let t = tracker_torrent(&format!("http://{}/announce", tracker.addr));
        let (_s, h, _d) = leech(tracker_config(proxy.config(mode, Some(("u", "p")))), &t).await;
        wait_until("tracker announce through the proxy", 20, || {
            tracker.hits() >= 1
        })
        .await;
        assert!(
            proxy.saw(tracker.addr),
            "the announce did not use the proxy"
        );
        h.shutdown().await;
    }
}

#[tokio::test]
async fn replacing_a_private_tracker_cancels_its_pending_proxy_connect() {
    replace_tracker_during_proxy_connect(false).await;
}

#[tokio::test]
async fn readding_a_private_torrent_cancels_its_previous_pending_proxy_connect() {
    replace_tracker_during_proxy_connect(true).await;
}

async fn replace_tracker_during_proxy_connect(readd: bool) {
    let old = "127.0.0.1:61001";
    let new = "127.0.0.1:61002";
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = tracker_config(ProxyConfig {
        kind: ProxyKind::Socks5,
        host: "127.0.0.1".into(),
        port: proxy.local_addr().unwrap().port(),
        force_proxy: true,
        ..ProxyConfig::default()
    });
    let without_trackers =
        V::dict().with("info", torrent_info(&data(PIECE * 2)).with("private", 1i64));
    let file = without_trackers
        .clone()
        .with("announce", format!("http://{old}/announce").as_str())
        .to_bytes();
    let (connecting, old_connect) = oneshot::channel();
    let (release, gate) = oneshot::channel();
    let server = async {
        let failures = AtomicUsize::new(0);
        let (mut tunnel, _) = proxy.accept().await.unwrap();
        let target = socks5_target(&mut tunnel, None, &failures).await.unwrap();
        assert_eq!(target.as_deref(), Some(old));
        connecting.send(()).unwrap();
        gate.await.unwrap();
        // The client may have closed already. Any HTTP byte here is a leaked announce.
        let _ = tunnel.write_all(&SOCKS5_CONNECTED).await;
        let mut byte = [0];
        assert_old_tracker_tunnel_closed(tunnel.read(&mut byte).await);

        let (mut tunnel, _) = proxy.accept().await.unwrap();
        let target = socks5_target(&mut tunnel, None, &failures).await.unwrap();
        assert_eq!(target.as_deref(), Some(new));
        tunnel.write_all(&SOCKS5_CONNECTED).await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(tunnel.read_u8().await.unwrap());
        }
        let request = std::str::from_utf8(&request).unwrap();
        let line = request.lines().next().unwrap();
        assert!(line.starts_with("GET /announce?"));
        assert!(line.contains("event=started"));
    };
    let client = async {
        let (session, mut handle, dir) = leech(config, &file).await;
        old_connect.await.unwrap();
        if readd {
            handle.shutdown().await;
            handle = session
                .add_torrent(
                    Metainfo::from_bytes(&without_trackers.to_bytes()).unwrap(),
                    dir.path(),
                )
                .unwrap();
            while handle.stats().state != TorrentState::Downloading {
                assert!(handle.changed().await, "re-added torrent stopped");
            }
        }
        handle
            .replace_trackers(vec![vec![format!("http://{new}/announce")]])
            .await
            .unwrap();
        release.send(()).unwrap();
        (session, handle, dir)
    };
    let ((session, _handle, _dir), ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(client, server)
    })
    .await
    .expect("proxy and tracker edit completed");
    session.shutdown().await;
}

fn assert_old_tracker_tunnel_closed(read: io::Result<usize>) {
    match read {
        Ok(n) => assert_eq!(
            n, 0,
            "removed tracker received HTTP announce bytes after the edit"
        ),
        // Winsock can report WSAECONNABORTED after the client closes the tunnel.
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::ConnectionReset | io::ErrorKind::ConnectionAborted
            ) => {}
        Err(error) => panic!("read old tracker tunnel: {error}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn force_proxy_sends_http_scrapes_through_the_tracker_proxy() {
    let hash = Metainfo::from_bytes(&tracker_torrent("http://example.test/announce"))
        .unwrap()
        .info_hash
        .wire_id();
    let tracker = Tracker::start_with_scrape(Some(hash)).await;
    let proxy = Proxy::start(Mode::Http, Some(("u", "p"))).await;
    let cfg = SessionConfig {
        allow_local_trackers: true,
        tracker_scrape_interval: Duration::from_secs(10),
        ..tracker_config(ProxyConfig {
            force_proxy: true,
            trackers: false,
            ..proxy.config(Mode::Http, Some(("u", "p")))
        })
    };
    let t = tracker_torrent(&format!("http://{}/announce", tracker.addr));
    let (_session, h, _dir) = leech(cfg, &t).await;
    let trackers = DetailInclude {
        trackers: true,
        ..DetailInclude::default()
    };
    tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            let detail = h.detail(trackers).await.unwrap();
            if detail.trackers.iter().any(|t| t.downloaded == Some(42)) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the tracker did not return a scrape sample");
    // The mock tracker closes each response, so the announce and scrape each use the proxy.
    assert_eq!(
        proxy.targets.lock().unwrap().as_slice(),
        [tracker.addr.to_string(), tracker.addr.to_string()]
    );
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_tracker_policy_applies_to_the_target_not_to_the_proxy() {
    for mode in [Mode::Socks5, Mode::Http] {
        let tracker = Tracker::start().await;
        let proxy = Proxy::start(mode, None).await;
        // A loopback target with a query string is refused (not a bare `/announce`) even
        // though the proxy is reachable and the request would arrive: nothing is sent.
        let t = tracker_torrent(&format!("http://{}/announce?passkey=1", tracker.addr));
        let (_s, h, _d) = leech(tracker_config(proxy.config(mode, None)), &t).await;
        let mut blocked = false;
        for _ in 0..200 {
            let d = h
                .detail(DetailInclude {
                    trackers: true,
                    ..DetailInclude::default()
                })
                .await
                .unwrap();
            if d.trackers
                .first()
                .is_some_and(|t| t.state == TrackerState::Error)
            {
                let err = d.trackers[0].last_error.clone().unwrap_or_default();
                assert!(err.contains("blocked"), "{err}");
                blocked = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(blocked, "the announce was not refused");
        assert_eq!(proxy.tunnels(), 0, "a blocked target reached the proxy");
        assert_eq!(tracker.hits(), 0);
        h.shutdown().await;

        // A literal private address is refused without dialing the proxy either.
        let t = tracker_torrent("http://10.1.2.3/announce?passkey=1");
        let (_s, h, _d) = leech(tracker_config(proxy.config(mode, None)), &t).await;
        tokio::time::sleep(Duration::from_millis(800)).await;
        assert_eq!(proxy.tunnels(), 0);
        h.shutdown().await;

        // With the opt-in the same URL goes through the proxy.
        let mut cfg = tracker_config(proxy.config(mode, None));
        cfg.allow_local_trackers = true;
        let t = tracker_torrent(&format!("http://{}/announce?passkey=1", tracker.addr));
        let (_s, h, _d) = leech(cfg, &t).await;
        wait_until("opted-in tracker", 20, || tracker.hits() >= 1).await;
        assert!(proxy.saw(tracker.addr));
        h.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tracker_host_name_goes_to_the_proxy_unresolved() {
    for mode in [Mode::Socks5, Mode::Http] {
        let tracker = Tracker::start().await;
        let proxy = Proxy::start(mode, None).await;
        let mut cfg = tracker_config(proxy.config(mode, None));
        cfg.allow_local_trackers = true;
        let name = format!("localhost:{}", tracker.addr.port());
        let t = tracker_torrent(&format!("http://{name}/announce"));
        let (_s, h, _d) = leech(cfg, &t).await;
        wait_until("announce by host name", 20, || tracker.hits() >= 1).await;
        // The proxy was handed the name itself, not an address resolved on our side.
        assert!(
            proxy.targets.lock().unwrap().contains(&name),
            "{:?}",
            proxy.targets.lock().unwrap()
        );
        h.shutdown().await;
    }
}

// ---- web seeds ---------------------------------------------------------------------------

/// A web seed that serves `file` at `/t.bin` with Range support.
async fn web_seed(file: Vec<u8>) -> (SocketAddr, Arc<AtomicUsize>) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let h = Arc::clone(&hits);
    let file = Arc::new(file);
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = l.accept().await else {
                return;
            };
            let (h, file) = (Arc::clone(&h), Arc::clone(&file));
            tokio::spawn(async move {
                let mut buf = Vec::new();
                loop {
                    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                        let mut chunk = [0u8; 2048];
                        match s.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    }
                    let end = buf.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
                    let head = String::from_utf8_lossy(&buf[..end]).into_owned();
                    buf.drain(..end);
                    h.fetch_add(1, Ordering::SeqCst);
                    let range = head
                        .split("\r\n")
                        .filter_map(|l| l.split_once(':'))
                        .find(|(k, _)| k.eq_ignore_ascii_case("range"))
                        .and_then(|(_, v)| v.trim().strip_prefix("bytes="))
                        .and_then(|v| v.split_once('-'))
                        .and_then(|(a, b)| {
                            Some((a.parse::<usize>().ok()?, b.parse::<usize>().ok()?))
                        });
                    let (a, b) = range.unwrap_or((0, file.len() - 1));
                    let body = &file[a..=b.min(file.len() - 1)];
                    let out = format!(
                        "HTTP/1.1 206 X\r\nContent-Length: {}\r\nContent-Range: bytes {a}-{}/{}\r\n\r\n",
                        body.len(),
                        a + body.len() - 1,
                        file.len()
                    );
                    if s.write_all(out.as_bytes()).await.is_err()
                        || s.write_all(body).await.is_err()
                    {
                        return;
                    }
                }
            });
        }
    });
    (addr, hits)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn web_seeds_are_fetched_through_the_proxy() {
    for mode in [Mode::Socks5, Mode::Http] {
        let file = data(PIECE * 4 + 7);
        let (ws, hits) = web_seed(file.clone()).await;
        let t = torrent(
            &file,
            vec![(
                "url-list",
                V::List(vec![V::from(format!("http://{ws}/t.bin").as_str())]),
            )],
        );
        let proxy = Proxy::start(mode, None).await;
        let cfg = SessionConfig {
            proxy: proxy.config(mode, None),
            webseed_allow_local: true,
            webseed_request_timeout: Duration::from_secs(5),
            ..base_config()
        };
        let (_s, mut h, dir) = leech(cfg, &t).await;
        let st = tokio::time::timeout(Duration::from_secs(30), h.wait_complete())
            .await
            .expect("web seed download timed out");
        assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
        assert_eq!(std::fs::read(dir.path().join("t.bin")).unwrap(), file);
        assert!(proxy.saw(ws), "the web seed did not use the proxy");
        assert!(hits.load(Ordering::SeqCst) > 0);
        h.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_web_seed_policy_applies_to_the_target_not_to_the_proxy() {
    let file = data(PIECE * 2);
    let (ws, hits) = web_seed(file.clone()).await;
    let t = torrent(
        &file,
        vec![(
            "url-list",
            V::List(vec![V::from(format!("http://{ws}/t.bin").as_str())]),
        )],
    );
    let proxy = Proxy::start(Mode::Socks5, None).await;
    // Local web seeds are off by default: a loopback target is refused although the
    // loopback proxy is fine.
    let cfg = SessionConfig {
        proxy: proxy.config(Mode::Socks5, None),
        ..base_config()
    };
    let (_s, h, _d) = leech(cfg, &t).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(proxy.tunnels(), 0);
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    h.shutdown().await;
}

// ---- force_proxy -------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn force_proxy_closes_every_direct_path() {
    let file = data(PIECE * 3);
    let t = torrent(&file, vec![]);
    let (_s, _sd, seed) = seeder(&file, &t).await;
    let proxy = Proxy::start(Mode::Socks5, None).await;

    // A UDP tracker that would see any direct datagram.
    let udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let udp_url = format!("udp://{}/announce", udp.local_addr().unwrap());
    let with_udp = torrent(&file, vec![("announce", V::from(udp_url.as_str()))]);
    let mut buf = [0u8; 64];

    // Control: without `force_proxy` the UDP tracker is contacted directly.
    let cfg = SessionConfig {
        enable_trackers: true,
        allow_local_trackers: true,
        proxy: proxy.config(Mode::Socks5, None),
        ..base_config()
    };
    let (_cs, ch, _cd) = leech(cfg, &with_udp).await;
    tokio::time::timeout(Duration::from_secs(10), udp.recv_from(&mut buf))
        .await
        .expect("control: no UDP datagram")
        .unwrap();
    ch.shutdown().await;

    let cfg = SessionConfig {
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        enable_trackers: true,
        enable_dht: true,
        enable_lsd: true,
        enable_portmap: true,
        enable_holepunch: true,
        allow_local_trackers: true,
        utp: UtpPolicy::Enabled,
        dht_bootstrap: vec![],
        proxy: ProxyConfig {
            force_proxy: true,
            peers: false,
            ..proxy.config(Mode::Socks5, None)
        },
        ..base_config()
    };
    let (ls, mut h, dir) = leech(cfg, &with_udp).await;
    assert!(ls.local_addr().is_none(), "force_proxy must not listen");
    assert!(ls.udp_addr().is_none(), "force_proxy must not open UDP");
    assert!(ls.utp_stats().is_none());
    assert!(ls.dht_stats().is_none());
    assert!(ls.lsd_stats().is_none());
    assert!(ls.portmap_state().is_none());
    // No datagram reaches the UDP tracker.
    assert!(
        tokio::time::timeout(Duration::from_secs(2), udp.recv_from(&mut buf))
            .await
            .is_err(),
        "a UDP tracker was contacted directly"
    );
    // The peer connection still works, through the proxy.
    h.add_peers(vec![seed]).await;
    let st = tokio::time::timeout(Duration::from_secs(30), h.wait_complete())
        .await
        .expect("download timed out");
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    assert_eq!(std::fs::read(dir.path().join("t.bin")).unwrap(), file);
    assert!(proxy.saw(seed));
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn without_force_proxy_the_listener_stays() {
    let proxy = Proxy::start(Mode::Http, None).await;
    let s = Session::new(SessionConfig {
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        proxy: proxy.config(Mode::Http, None),
        ..base_config()
    })
    .await
    .unwrap();
    assert!(s.local_addr().is_some());
    s.shutdown().await;
}
