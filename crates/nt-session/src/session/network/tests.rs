// Linux loopback reports an operstate of unknown. It cannot provide a strict binding.
#[cfg(target_os = "macos")]
use std::net::{IpAddr, Ipv4Addr};
#[cfg(target_os = "macos")]
use std::sync::atomic::AtomicBool;

use super::*;
use crate::{EncryptionPolicy, NetworkInterface};

fn offline(network_interface: NetworkInterface) -> SessionConfig {
    SessionConfig {
        network_interface,
        listen_addr: None,
        enable_trackers: false,
        enable_dht: false,
        enable_lsd: false,
        enable_portmap: false,
        encryption: EncryptionPolicy::Disabled,
        utp: UtpPolicy::Disabled,
        ..SessionConfig::default()
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
#[tokio::test]
async fn session_rejects_both_unsupported_binding_modes() {
    for selection in [
        NetworkInterface::Interface("test-vpn".into()),
        NetworkInterface::Address(std::net::Ipv4Addr::LOCALHOST.into()),
    ] {
        let Err(error) = Session::new(offline(selection)).await else {
            panic!("expected an unsupported binding startup error");
        };
        assert_eq!(error.kind(), io::ErrorKind::Unsupported);
    }
}

#[cfg(target_os = "macos")]
fn loopback() -> NetworkInterface {
    NetworkInterface::Address(IpAddr::V4(Ipv4Addr::LOCALHOST))
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn missing_interface_has_no_network_and_cannot_dial() {
    let session = Session::new(offline(NetworkInterface::Interface(
        "nt-376-missing".into(),
    )))
    .await
    .unwrap();
    assert!(session.network_interface_unavailable());
    assert_eq!(session.network_interface_outages(), 1);
    assert!(session.shared.network().is_none());
    assert!(session.local_addr().is_none());
    assert!(session.udp_addr().is_none());
    assert!(session.dht_stats().is_none());
    let directory = tempfile::tempdir().unwrap();
    let magnet = Magnet::parse(
        "magnet:?xt=urn:btih:0123456789012345678901234567890123456789&x.pe=127.0.0.1:49600",
    )
    .unwrap();
    let torrent = session.add_magnet(magnet, directory.path()).unwrap();
    // Start the actor and run maintenance without waiting on real network I/O.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(torrent.stats().connecting, 0);
    assert_eq!(
        session.shared.admission.conns_available(),
        session.shared.cfg.max_connections
    );
    session.shutdown().await;
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn outgoing_peer_uses_loopback_address_binding() {
    let remote = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = remote.local_addr().unwrap();
    let available = Arc::new(AtomicBool::new(true));
    let resolver = Switchable {
        available: Arc::clone(&available),
        binding: Binding::resolve(&loopback()).unwrap(),
    };
    let session = Session::new_with_resolver(offline(loopback()), resolver)
        .await
        .unwrap();
    assert!(!session.network_interface_unavailable());
    let directory = tempfile::tempdir().unwrap();
    let magnet = Magnet::parse(&format!(
        "magnet:?xt=urn:btih:0123456789012345678901234567890123456789&x.pe={address}"
    ))
    .unwrap();
    let _torrent = session.add_magnet(magnet, directory.path()).unwrap();
    let (mut stream, source) = tokio::time::timeout(Duration::from_secs(5), remote.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(source.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    use tokio::io::AsyncReadExt as _;
    let mut handshake = [0; nt_wire::Handshake::LEN];
    tokio::time::timeout(Duration::from_secs(2), stream.read_exact(&mut handshake))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&handshake[1..20], b"BitTorrent protocol");
    available.store(false, Ordering::Release);
    assert_eq!(
        tokio::time::timeout(2 * RECHECK_EVERY, stream.read(&mut handshake[..1]))
            .await
            .expect("the old peer socket closes when the interface disappears")
            .unwrap(),
        0
    );
    assert!(session.network_interface_unavailable());
    assert!(
        tokio::time::timeout(Duration::from_millis(100), remote.accept())
            .await
            .is_err()
    );

    available.store(true, Ordering::Release);
    let (_stream, source) = tokio::time::timeout(3 * RECHECK_EVERY, remote.accept())
        .await
        .expect("the existing torrent dials when the interface returns")
        .unwrap();
    assert_eq!(source.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    assert!(!session.network_interface_unavailable());
    session.shutdown().await;
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn live_announce_policy_is_retained_while_no_binding_is_available() {
    let session = Session::new(SessionConfig {
        enable_trackers: true,
        ..offline(NetworkInterface::Interface("nt-376-missing".into()))
    })
    .await
    .expect("session waits for an available binding");
    assert!(session.network_interface_unavailable());
    session.set_tracker_announce_policy(Some(false), None).await;
    session.set_tracker_announce_policy(None, Some(true)).await;
    assert_eq!(
        *session.shared.tracker_announce_policy.borrow(),
        (false, true)
    );
    assert!(session.shared.network().is_none());
    session.shutdown().await;
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn restricted_listener_admits_incoming_tcp_handshake() {
    use nt_wire::{Handshake, Reserved};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let session = Session::new(SessionConfig {
        listen_addr: Some((Ipv4Addr::LOCALHOST, 0).into()),
        ..offline(loopback())
    })
    .await
    .unwrap();
    let listen = session.local_addr().expect("bound TCP listener");
    let directory = tempfile::tempdir().unwrap();
    let magnet =
        Magnet::parse("magnet:?xt=urn:btih:0123456789012345678901234567890123456789").unwrap();
    let _torrent = session
        .add_magnet(magnet.clone(), directory.path())
        .unwrap();
    let hello = Handshake {
        reserved: Reserved::NONE,
        info_hash: magnet.info_hash.wire_id(),
        peer_id: nt_core::Id20([b'r'; 20]),
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut remote = tokio::net::TcpStream::connect(listen).await.unwrap();
        remote.write_all(&hello.to_bytes()).await.unwrap();
        let mut reply = [0; Handshake::LEN];
        remote.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply[1..20], b"BitTorrent protocol");
    })
    .await
    .expect("accepted peer completes its incoming handshake");
    session.shutdown().await;
}

#[cfg(target_os = "macos")]
#[test]
fn restricted_addresses_preserve_explicit_listen_ip_and_secondary_family_setting() {
    let selection = NetworkInterface::Interface("lo0".into());
    let binding = Binding::resolve(&selection).unwrap();
    let exact = SocketAddr::from((Ipv4Addr::LOCALHOST, 6881));
    let mut cfg = SessionConfig {
        listen_addr: Some(exact),
        ..offline(selection)
    };
    assert_eq!(restricted_addresses(&cfg, &binding), [Some(exact), None]);
    cfg.listen_addr = Some(([192, 0, 2, 1], 6881).into());
    assert_eq!(restricted_addresses(&cfg, &binding), [None, None]);

    cfg.listen_addr = Some((Ipv4Addr::UNSPECIFIED, 6881).into());
    cfg.listen_ipv6 = false;
    assert_eq!(restricted_addresses(&cfg, &binding), [Some(exact), None]);
    cfg.listen_ipv6 = true;
    assert_eq!(
        restricted_addresses(&cfg, &binding),
        [Some(exact), binding.local_addr(true, 6881)]
    );
}

#[cfg(target_os = "macos")]
struct Switchable {
    available: Arc<AtomicBool>,
    binding: Binding,
}

#[cfg(target_os = "macos")]
impl Resolver for Switchable {
    fn resolve(&self, _: &NetworkInterface) -> io::Result<Binding> {
        if self.available.load(Ordering::Acquire) {
            Ok(self.binding.clone())
        } else {
            Err(io::Error::from(io::ErrorKind::AddrNotAvailable))
        }
    }
}

#[cfg(target_os = "macos")]
#[tokio::test(start_paused = true)]
async fn resolver_recovers_and_cancels_the_old_network_generation() {
    let available = Arc::new(AtomicBool::new(false));
    let resolver = Switchable {
        available: Arc::clone(&available),
        binding: Binding::resolve(&loopback()).unwrap(),
    };
    let session = Session::new_with_resolver(
        offline(NetworkInterface::Interface("test-vpn".into())),
        resolver,
    )
    .await
    .unwrap();
    let mut generations = session.shared.network.subscribe();
    assert!(session.network_interface_unavailable());

    available.store(true, Ordering::Release);
    let first = tokio::time::timeout(2 * RECHECK_EVERY, generations.wait_for(Option::is_some))
        .await
        .unwrap()
        .unwrap()
        .clone()
        .unwrap();
    assert!(!session.network_interface_unavailable());
    assert!(!first.cancel.is_cancelled());

    available.store(false, Ordering::Release);
    tokio::time::timeout(2 * RECHECK_EVERY, generations.wait_for(Option::is_none))
        .await
        .unwrap()
        .unwrap();
    assert!(first.cancel.is_cancelled());
    assert!(session.network_interface_unavailable());

    available.store(true, Ordering::Release);
    let second = tokio::time::timeout(2 * RECHECK_EVERY, generations.wait_for(Option::is_some))
        .await
        .unwrap()
        .unwrap()
        .clone()
        .unwrap();
    assert!(!Arc::ptr_eq(&first, &second));
    assert_eq!(session.network_interface_outages(), 2);
    assert!(!session.network_interface_unavailable());
    session.shutdown().await;
}

#[derive(Clone)]
pub(super) struct CleanupHook {
    entered: mpsc::UnboundedSender<()>,
    release: Arc<Semaphore>,
}

impl CleanupHook {
    pub(super) async fn wait(&self) {
        let _ = self.entered.send(());
        self.release.acquire().await.expect("cleanup gate").forget();
    }
}

#[cfg(target_os = "macos")]
fn hold_cleanup(network: &Network) -> (mpsc::UnboundedReceiver<()>, Arc<Semaphore>) {
    let (entered, observed) = mpsc::unbounded_channel();
    let release = Arc::new(Semaphore::new(0));
    *network
        .http_tasks
        .as_ref()
        .expect("restricted generation")
        .cleanup
        .lock()
        .expect("cleanup hook") = Some(CleanupHook {
        entered,
        release: release.clone(),
    });
    (observed, release)
}

#[cfg(target_os = "macos")]
struct Replacing {
    binding: Arc<Mutex<Binding>>,
    starts: mpsc::UnboundedSender<Binding>,
}

#[cfg(target_os = "macos")]
impl Resolver for Replacing {
    fn resolve(&self, _: &NetworkInterface) -> io::Result<Binding> {
        Ok(self.binding.lock().expect("fixture binding").clone())
    }

    fn starting(&self, binding: &Binding) {
        self.starts.send(binding.clone()).expect("start observer");
    }
}

#[cfg(target_os = "macos")]
async fn request_head(listener: &TcpListener, prefix: &str) -> tokio::net::TcpStream {
    use tokio::io::AsyncReadExt as _;

    let (mut socket, peer) = listener.accept().await.expect("local HTTP connection");
    assert_eq!(peer.ip(), Ipv4Addr::LOCALHOST);
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        request.push(socket.read_u8().await.expect("request head"));
    }
    assert!(request.starts_with(prefix.as_bytes()));
    socket
}

#[cfg(target_os = "macos")]
async fn expect_disconnected(socket: &mut tokio::net::TcpStream) {
    use tokio::io::AsyncReadExt as _;

    match socket.read(&mut [0]).await {
        Ok(bytes) => assert_eq!(bytes, 0),
        Err(error) => assert_eq!(error.kind(), io::ErrorKind::ConnectionReset),
    }
}

#[cfg(target_os = "macos")]
fn downloading_fixture(seed: SocketAddr, tracker: Option<SocketAddr>) -> Metainfo {
    use nt_bencode::OwnedValue;

    let info = OwnedValue::dict()
        .with("name", "fixture")
        .with("length", 4i64)
        .with("piece length", i64::from(nt_core::BLOCK_SIZE))
        .with("pieces", nt_hash::sha1(b"abcd").0.to_vec());
    let mut torrent = OwnedValue::dict()
        .with("info", info)
        .with("url-list", format!("http://{seed}/fixture").into_bytes());
    if let Some(tracker) = tracker {
        torrent = torrent.with(
            "announce",
            format!("http://{tracker}/announce").into_bytes(),
        );
    }
    Metainfo::from_bytes(&torrent.to_bytes()).expect("torrent fixture")
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn replacement_waits_for_web_seed_and_tracker_cleanup_before_starting() {
    use tokio::io::AsyncWriteExt as _;

    tokio::time::timeout(Duration::from_secs(120), async {
        let seed = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let selected = Binding::resolve(&loopback()).unwrap();
        let binding = Arc::new(Mutex::new(selected.clone()));
        let (starts, mut started) = mpsc::unbounded_channel();
        let session = Session::new_with_resolver(SessionConfig {
            enable_trackers: true,
            allow_local_trackers: true,
            webseed_allow_local: true,
            queue: crate::queue::QueueConfig::unlimited(),
            ..offline(loopback())
        }, Replacing { binding: binding.clone(), starts }).await.unwrap();
        assert_eq!(started.recv().await, Some(selected.clone()));
        let mut generations = session.shared.network.subscribe();
        let first = session.shared.network().unwrap();
        let (mut cleanup, release) = hold_cleanup(&first);
        let dir = tempfile::tempdir().unwrap();
        let mut torrent = session.add_torrent(
            downloading_fixture(seed.local_addr().unwrap(), Some(tracker.local_addr().unwrap())),
            dir.path(),
        ).unwrap();

        // The real torrent actor keeps draining its mailbox, including WebEvent::Ended.
        let (mut web, mut announce) = tokio::join!(
            request_head(&seed, "GET /fixture "),
            request_head(&tracker, "GET /announce?"),
        );
        web.write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-3/4\r\nContent-Length: 4\r\n\r\na").await.unwrap();
        announce.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 16\r\n\r\nd").await.unwrap();
        assert!(session.shared.store.available() < session.shared.store.capacity());

        let replaced = Binding::resolve(&NetworkInterface::Interface(selected.name().into())).unwrap();
        assert_ne!(selected, replaced, "replacement includes the IPv6 source");
        *binding.lock().unwrap() = replaced.clone();
        first.recheck_binding();

        first.cancel.cancelled().await;
        assert!(first.admit_http().is_err(), "stale network cannot admit HTTP");
        for _ in 0..2 {
            // The web seed and tracker announce have closed their connections.
            assert_eq!(cleanup.recv().await, Some(()));
        }
        expect_disconnected(&mut web).await;
        expect_disconnected(&mut announce).await;
        assert_eq!(session.shared.store.available(), session.shared.store.capacity());
        assert!(Arc::ptr_eq(&session.shared.network().unwrap(), &first));

        // The driver can acknowledge tracker edits only once the announce has joined.
        release.add_permits(2);
        assert_eq!(cleanup.recv().await, Some(()));
        generations.wait_for(Option::is_none).await.unwrap();
        assert!(matches!(started.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
        release.add_permits(1);
        assert_eq!(started.recv().await, Some(replaced));
        let next = generations.wait_for(Option::is_some).await.unwrap().clone().unwrap();
        assert!(!Arc::ptr_eq(&first, &next));

        let mut web = request_head(&seed, "GET /fixture ").await;
        web.write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-3/4\r\nContent-Length: 4\r\n\r\nabcd").await.unwrap();
        assert!(torrent.wait_complete().await.is_durable_finished());
        assert_eq!(std::fs::read(dir.path().join("fixture")).unwrap(), b"abcd");
        assert_eq!(session.shared.store.available(), session.shared.store.capacity());
        assert!(first.trackers.as_ref().unwrap().query(torrent.info_hash()).await.is_empty());

        // Finish the replacement generation without waiting on the test tracker.
        session.shared.network_stop.cancel();
        session.shutdown().await;
    }).await.unwrap();
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn restricted_shutdown_waits_for_http_cleanup_past_the_socket_task_timeout() {
    use tokio::io::AsyncWriteExt as _;

    let seed = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let session = Session::new(SessionConfig {
        enable_trackers: true,
        allow_local_trackers: true,
        webseed_allow_local: true,
        queue: crate::queue::QueueConfig::unlimited(),
        ..offline(loopback())
    })
    .await
    .unwrap();
    let first = session.shared.network().unwrap();
    let (mut cleanup, release) = hold_cleanup(&first);
    let mut generations = session.shared.network.subscribe();
    let dir = tempfile::tempdir().unwrap();
    let _torrent = session
        .add_torrent(
            downloading_fixture(
                seed.local_addr().unwrap(),
                Some(tracker.local_addr().unwrap()),
            ),
            dir.path(),
        )
        .unwrap();
    let (mut web, mut announce) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            request_head(&seed, "GET /fixture "),
            request_head(&tracker, "GET /announce?"),
        )
    })
    .await
    .unwrap();
    announce
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 16\r\n\r\nd")
        .await
        .unwrap();

    // The held web task still owns the torrent's storage, so the torrent's own bounded
    // wait (30 s) for its files to be released runs first. Paused time lets it elapse
    // without a real wait: the sockets are already connected.
    tokio::time::pause();
    let mut shutdown = std::pin::pin!(session.shutdown());
    let ready = async {
        first.cancel.cancelled().await;
        for _ in 0..2 {
            assert_eq!(cleanup.recv().await, Some(()));
        }
        expect_disconnected(&mut web).await;
        expect_disconnected(&mut announce).await;
        release.add_permits(2);
        assert_eq!(cleanup.recv().await, Some(()));
        generations.wait_for(Option::is_none).await.unwrap();
    };
    tokio::time::timeout(Duration::from_secs(120), async {
        tokio::select! {
            () = &mut shutdown => panic!("shutdown finished before cleanup"),
            () = ready => {}
        }
    })
    .await
    .unwrap();
    assert!(first.admit_http().is_err());

    tokio::time::advance(SHUTDOWN_TASKS_TIMEOUT + Duration::from_secs(1)).await;
    tokio::select! {
        biased;
        () = &mut shutdown => panic!("the socket-task timeout cut off the HTTP drain"),
        () = tokio::task::yield_now() => {}
    }
    assert_eq!(
        session.shared.store.available(),
        session.shared.store.capacity()
    );
    release.add_permits(1);
    shutdown.await;
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn restricted_admission_and_drain_order_without_network_io() {
    let a = Binding::resolve(&loopback()).unwrap();
    let b = Binding::resolve(&NetworkInterface::Interface(a.name().into())).unwrap();
    assert_ne!(a, b);
    let binding = Arc::new(Mutex::new(a.clone()));
    let (starts, mut started) = mpsc::unbounded_channel();
    let session = Session::new_with_resolver(
        offline(loopback()),
        Replacing {
            binding: binding.clone(),
            starts,
        },
    )
    .await
    .unwrap();
    assert_eq!(started.try_recv().unwrap(), a);
    let mut generations = session.shared.network.subscribe();
    let old = session.shared.network().unwrap();
    let (mut cleanup, release) = hold_cleanup(&old);
    for _ in 0..2 {
        let task = old.admit_http().unwrap();
        let cancel = old.cancel.clone();
        tokio::spawn(task.run(async move { cancel.cancelled().await }));
    }

    *binding.lock().unwrap() = b.clone();
    old.recheck_binding();
    tokio::time::timeout(Duration::from_secs(5), async {
        generations.wait_for(Option::is_none).await.unwrap();
        for _ in 0..2 {
            assert_eq!(cleanup.recv().await, Some(()));
        }
    })
    .await
    .expect("the retiring generation publishes None before the owners can finish");
    assert!(old.admit_http().is_err());
    release.add_permits(1);
    tokio::task::yield_now().await;
    assert!(matches!(
        started.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    release.add_permits(1);
    let current = tokio::time::timeout(Duration::from_secs(5), async {
        assert_eq!(started.recv().await, Some(b));
        generations
            .wait_for(Option::is_some)
            .await
            .unwrap()
            .clone()
            .unwrap()
    })
    .await
    .unwrap();

    let (mut cleanup, release) = hold_cleanup(&current);
    let task = current.admit_http().unwrap();
    let cancel = current.cancel.clone();
    tokio::spawn(task.run(async move { cancel.cancelled().await }));
    let mut shutdown = std::pin::pin!(session.shutdown());
    let retiring = async {
        generations.wait_for(Option::is_none).await.unwrap();
        assert_eq!(cleanup.recv().await, Some(()));
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            () = &mut shutdown => panic!("shutdown finished before draining its network"),
            () = retiring => {}
        }
    })
    .await
    .unwrap();
    assert!(current.admit_http().is_err());
    tokio::time::pause();
    tokio::time::advance(SHUTDOWN_TASKS_TIMEOUT + Duration::from_secs(1)).await;
    tokio::select! {
        biased;
        () = &mut shutdown => panic!("shutdown returned with an HTTP owner alive"),
        () = tokio::task::yield_now() => {}
    }
    release.add_permits(1);
    shutdown.await;
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn replacement_starts_before_web_seed_ended_can_enter_the_mailbox() {
    use crate::torrent::{TorrentMsg, make_ctx};
    use crate::webseed::{WebCtx, WebEnd, WebEvent};
    use nt_webseed::{fetch::Seed, url::TorrentPaths};

    let selected = Binding::resolve(&loopback()).unwrap();
    let replacement =
        Binding::resolve(&NetworkInterface::Interface(selected.name().into())).unwrap();
    assert_ne!(selected, replacement);
    let binding = Arc::new(Mutex::new(selected.clone()));
    let (starts, mut started) = mpsc::unbounded_channel();
    let session = Session::new_with_resolver(
        offline(loopback()),
        Replacing {
            binding: Arc::clone(&binding),
            starts,
        },
    )
    .await
    .unwrap();
    assert_eq!(started.recv().await, Some(selected));
    let mut generations = session.shared.network.subscribe();
    let first = session.shared.network().unwrap();
    // Let the web seed ask the actor for blocks without supplying any to fetch.
    let meta = Arc::new(downloading_fixture((Ipv4Addr::LOCALHOST, 1).into(), None));
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(nt_storage::FileStorage::new(
        dir.path().to_path_buf(),
        nt_storage::StorageLayout::new(Vec::new(), 1).unwrap(),
        Arc::clone(&session.shared.files),
    ));
    let (events, mut mailbox) = mpsc::channel(1);
    let (io, _io_rx) = mpsc::unbounded_channel();
    let ctx = make_ctx(
        &session.shared,
        meta.info_hash.wire_id(),
        Some(&meta),
        storage,
        Arc::new(|_| Ok(None)),
        events.clone(),
        io,
    );
    let seed = Arc::new(Seed::new(
        nt_webseed::url::SeedUrl::parse(&meta.url_list[0]).unwrap(),
    ));
    let web = Arc::new(WebCtx {
        paths: TorrentPaths::from_metainfo(&meta).unwrap(),
        meta,
        fetcher: first.webseed_fetcher(&session.shared).unwrap(),
    });
    let (_commands, rx) = mpsc::unbounded_channel();
    let key = 1;
    let worker = tokio::spawn(crate::webseed::run(
        first.admit_http().unwrap(),
        ctx,
        web,
        key,
        seed,
        rx,
        first.cancel.clone(),
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        assert!(matches!(
            mailbox.recv().await,
            Some(TorrentMsg::Web(1, WebEvent::WantBlocks(_)))
        ));
        assert!(events.try_send(TorrentMsg::IpFilterChanged).is_ok());
        *binding.lock().unwrap() = replacement.clone();
        first.recheck_binding();
        assert_eq!(started.recv().await, Some(replacement));
        let next = generations
            .wait_for(|current| current.as_ref().is_some_and(|n| !Arc::ptr_eq(n, &first)))
            .await
            .unwrap()
            .clone()
            .unwrap();
        assert!(next.admit_http().is_ok());
        assert_eq!(events.capacity(), 0, "the old actor mailbox is still full");
        assert!(!worker.is_finished());
        assert!(matches!(
            mailbox.recv().await,
            Some(TorrentMsg::IpFilterChanged)
        ));
        assert!(matches!(
            mailbox.recv().await,
            Some(TorrentMsg::Web(1, WebEvent::Ended(WebEnd::Closed)))
        ));
        worker.await.unwrap();
    })
    .await
    .expect("replacement and Ended delivery should both complete");
    session.shutdown().await;
}
