//! The torrent queue on loopback: slot limits, queue positions, auto-managed torrents, the
//! user's pause, seeding goals and persistence across a restart.

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::queue::QueueConfig;
use nt_session::{Session, SessionConfig, TorrentHandle, TorrentState, TorrentStats};
use nt_wire::{Decoder, Handshake, Message, Reserved, encode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

const PIECE: usize = 32 * 1024;
const LEN: usize = PIECE * 8;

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

/// A single-file torrent `q<n>.bin` with its own content.
struct Fixture {
    name: String,
    bytes: Vec<u8>,
    torrent: Vec<u8>,
}

fn fixture(n: u64) -> Fixture {
    let name = format!("q{n}.bin");
    let bytes = data(LEN, n * 7919 + 1);
    let pieces: Vec<u8> = bytes
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", bytes.len() as i64)
        .with("name", name.as_str())
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    let torrent = OwnedValue::dict().with("info", info).to_bytes();
    Fixture {
        name,
        bytes,
        torrent,
    }
}

fn meta(f: &Fixture) -> Metainfo {
    Metainfo::from_bytes(&f.torrent).unwrap()
}

fn unlimited() -> QueueConfig {
    QueueConfig {
        active_downloads: usize::MAX,
        active_seeds: usize::MAX,
        active_checking: usize::MAX,
        ..QueueConfig::default()
    }
}

fn cfg(listen: bool, queue: QueueConfig) -> SessionConfig {
    SessionConfig {
        listen_addr: listen.then(|| "127.0.0.1:0".parse().unwrap()),
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        enable_lsd: false,
        store_buffer_bytes: 1024 * 1024,
        checkpoint_interval: Duration::from_millis(200),
        queue,
        ..SessionConfig::default()
    }
}

async fn until(secs: u64, what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A session seeding every fixture (no queue limits). Keep the returned values alive.
async fn seeder(
    fixtures: &[&Fixture],
) -> (
    Session,
    Vec<TorrentHandle>,
    Vec<tempfile::TempDir>,
    SocketAddr,
) {
    let session = Session::new(cfg(true, unlimited())).await.unwrap();
    let addr = session.local_addr().unwrap();
    let mut handles = Vec::new();
    let mut dirs = Vec::new();
    for f in fixtures {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(&f.name), &f.bytes).unwrap();
        handles.push(session.add_torrent(meta(f), dir.path()).unwrap());
        dirs.push(dir);
    }
    for h in &mut handles {
        let stats = timeout(Duration::from_secs(30), h.wait_active_seeding())
            .await
            .expect("seeder never became active");
        assert!(stats.is_active_seeding(), "{stats:?}");
    }
    (session, handles, dirs, addr)
}

fn running_downloads(hs: &[TorrentHandle]) -> usize {
    hs.iter()
        .filter(|h| {
            let s = h.stats();
            s.state == TorrentState::Downloading && !s.queued
        })
        .count()
}

fn is_queued(s: &TorrentStats) -> bool {
    s.queued && s.state != TorrentState::Paused
}

async fn queued_seed(listen: bool) -> (Session, TorrentHandle, tempfile::TempDir) {
    let f = fixture(30);
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(&f.name), &f.bytes).unwrap();
    let session = Session::new(cfg(
        listen,
        QueueConfig {
            active_seeds: 0,
            ..unlimited()
        },
    ))
    .await
    .unwrap();
    let mut h = session.add_torrent(meta(&f), dir.path()).unwrap();
    let stats = timeout(Duration::from_secs(10), h.wait_complete())
        .await
        .unwrap();
    assert_eq!(stats.state, TorrentState::Seeding);
    assert!(!stats.queued && stats.is_durable_finished(), "{stats:?}");
    (session, h, dir)
}

#[tokio::test]
async fn standby_seed_is_available_without_consuming_a_transfer_grant() {
    let (session, mut h, _dir) = queued_seed(false).await;
    let stats = timeout(Duration::from_secs(1), h.wait_active_seeding())
        .await
        .expect("standby seed remains available");
    assert!(stats.is_active_seeding());
    session.set_queue_limits(unlimited());
    let stats = timeout(Duration::from_secs(10), h.wait_active_seeding())
        .await
        .expect("the queue did not activate the completed torrent");
    assert_eq!(stats.state, TorrentState::Seeding);
    assert!(stats.is_active_seeding(), "{stats:?}");
}

#[tokio::test]
async fn inbound_seed_demand_transfers_before_the_queue_waiter_expires() {
    let session = Session::new(cfg(
        true,
        QueueConfig {
            active_downloads: 3,
            active_seeds: 5,
            active_checking: usize::MAX,
            ..QueueConfig::default()
        },
    ))
    .await
    .unwrap();
    let fixtures: Vec<_> = (100..106).map(fixture).collect();
    let dirs: Vec<_> = fixtures
        .iter()
        .map(|_| tempfile::tempdir().unwrap())
        .collect();
    let mut handles = Vec::new();
    for (f, dir) in fixtures.iter().zip(&dirs) {
        std::fs::write(dir.path().join(&f.name), &f.bytes).unwrap();
        let mut handle = session.add_torrent(meta(f), dir.path()).unwrap();
        timeout(Duration::from_secs(10), handle.wait_complete())
            .await
            .unwrap();
        handles.push(handle);
    }
    assert!(handles.iter().all(|handle| !handle.stats().queued));
    let target = &handles[5];
    timeout(Duration::from_secs(2), async {
        let mut socket = initiate_handshake(&session, target).await;
        let mut out = BytesMut::new();
        encode(&Message::Interested, &mut out);
        socket.write_all(&out).await.unwrap();
        let mut buf = BytesMut::new();
        while Handshake::decode(&mut buf).unwrap().is_none() {
            assert_ne!(socket.read_buf(&mut buf).await.unwrap(), 0);
        }
        let decoder = Decoder::default();
        loop {
            if let Some(message) = decoder.decode(&mut buf).unwrap() {
                if message == Message::Unchoke {
                    break;
                }
            } else {
                assert_ne!(socket.read_buf(&mut buf).await.unwrap(), 0);
            }
        }
        out.clear();
        encode(
            &Message::Request(nt_core::BlockRef {
                piece: nt_core::PieceIndex(0),
                offset: 0,
                len: nt_core::BLOCK_SIZE,
            }),
            &mut out,
        );
        socket.write_all(&out).await.unwrap();
        loop {
            match decoder.decode(&mut buf).unwrap() {
                Some(Message::Piece { data, .. }) => {
                    assert_eq!(
                        &data[..],
                        &fixtures[5].bytes[..nt_core::BLOCK_SIZE as usize]
                    );
                    break;
                }
                Some(_) => {}
                None => assert_ne!(socket.read_buf(&mut buf).await.unwrap(), 0),
            }
        }
    })
    .await
    .expect("incoming demand must not wait for the 120-second seed grace");
    session.shutdown().await;
}

async fn initiate_handshake(session: &Session, h: &TorrentHandle) -> TcpStream {
    let mut socket = TcpStream::connect(session.local_addr().unwrap())
        .await
        .unwrap();
    let hs = Handshake {
        reserved: Reserved::NONE,
        info_hash: h.info_hash(),
        peer_id: nt_session::generate_peer_id(),
    };
    socket.write_all(&hs.to_bytes()).await.unwrap();
    socket
}

async fn expect_still_waiting(socket: &mut TcpStream) {
    assert!(
        timeout(Duration::from_millis(100), socket.read_u8())
            .await
            .is_err(),
        "the queued torrent replied or closed the connection before a queue grant"
    );
}

#[tokio::test]
async fn queued_torrent_answers_the_same_connection_after_a_grant() {
    let (session, h, _dir) = queued_seed(true).await;
    let mut socket = initiate_handshake(&session, &h).await;
    expect_still_waiting(&mut socket).await;

    session.set_queue_limits(unlimited());
    let mut buf = [0; Handshake::LEN];
    timeout(Duration::from_secs(5), socket.read_exact(&mut buf))
        .await
        .expect("the pending connection did not receive a handshake")
        .unwrap();
    let reply = Handshake::decode(&mut BytesMut::from(&buf[..]))
        .unwrap()
        .unwrap();
    assert_eq!(reply.info_hash, h.info_hash());
}

async fn expect_closed(socket: &mut TcpStream, within: Duration) {
    let result = timeout(within, socket.read_u8())
        .await
        .expect("the connection stayed open");
    assert!(
        matches!(result, Err(ref e) if matches!(e.kind(),
            std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset)),
        "expected a close before the handshake reply, got {result:?}"
    );
}

#[tokio::test]
async fn queued_connections_expire_and_user_pause_closes_them_early() {
    let (session, h, _dir) = queued_seed(true).await;
    let mut socket = initiate_handshake(&session, &h).await;
    expect_still_waiting(&mut socket).await;
    expect_closed(&mut socket, Duration::from_secs(4)).await;

    let mut socket = initiate_handshake(&session, &h).await;
    expect_still_waiting(&mut socket).await;
    h.pause().await.unwrap();
    expect_closed(&mut socket, Duration::from_secs(1)).await;
    let mut paused_socket = initiate_handshake(&session, &h).await;
    expect_closed(&mut paused_socket, Duration::from_secs(1)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn at_most_the_limit_download_at_once_and_the_rest_start_as_others_finish() {
    let fx: Vec<Fixture> = (1..=4).map(fixture).collect();
    let (_s, _sh, _sd, addr) = seeder(&fx.iter().collect::<Vec<_>>()).await;

    let leech = Session::new(cfg(
        false,
        QueueConfig {
            active_downloads: 2,
            ..QueueConfig::default()
        },
    ))
    .await
    .unwrap();
    let saves: Vec<_> = fx.iter().map(|_| tempfile::tempdir().unwrap()).collect();
    let hs: Vec<TorrentHandle> = fx
        .iter()
        .zip(&saves)
        .map(|(f, d)| leech.add_torrent(meta(f), d.path()).unwrap())
        .collect();
    // No peers yet: two run, two wait in the queue (positions in add order).
    until(20, "two running and two queued", || {
        running_downloads(&hs) == 2 && hs.iter().filter(|h| is_queued(&h.stats())).count() == 2
    })
    .await;
    until(5, "queue positions", || {
        hs.iter().all(|h| h.queue_position().is_some())
    })
    .await;
    let positions: Vec<_> = hs.iter().map(TorrentHandle::queue_position).collect();
    assert_eq!(positions, [Some(0), Some(1), Some(2), Some(3)]);
    assert!(hs[0].auto_managed());

    for h in &hs {
        h.add_peers(vec![addr]).await;
    }
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let all: Vec<TorrentStats> = hs.iter().map(TorrentHandle::stats).collect();
        let running = all
            .iter()
            .filter(|s| s.state == TorrentState::Downloading && !s.queued)
            .count();
        assert!(running <= 2, "{running} downloads at once: {all:?}");
        for s in all.iter().filter(|s| is_queued(s)) {
            assert_eq!(
                (s.peers, s.connecting),
                (0, 0),
                "a queued torrent connects: {s:?}"
            );
        }
        // Seeding begins before the final flush publishes the canonical payload name.
        if all
            .iter()
            .all(|s| s.state == TorrentState::Seeding && s.is_durable_complete())
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "downloads did not finish: {all:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    for (f, d) in fx.iter().zip(&saves) {
        assert!(std::fs::read(d.path().join(&f.name)).unwrap() == f.bytes);
    }
    // Finished torrents are seeds: no download position. The queue task drops the positions
    // on its own step after it sees the new state, which can lag the torrent stats under load.
    until(20, "seeds without a download position", || {
        hs.iter().all(|h| h.queue_position().is_none())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_position_decides_which_torrent_starts_next() {
    let fx: Vec<Fixture> = (11..=13).map(fixture).collect();
    let (_s, _sh, _sd, addr) = seeder(&fx.iter().collect::<Vec<_>>()).await;
    let leech = Session::new(cfg(
        false,
        QueueConfig {
            active_downloads: 1,
            ..QueueConfig::default()
        },
    ))
    .await
    .unwrap();
    let saves: Vec<_> = fx.iter().map(|_| tempfile::tempdir().unwrap()).collect();
    let hs: Vec<TorrentHandle> = fx
        .iter()
        .zip(&saves)
        .map(|(f, d)| leech.add_torrent(meta(f), d.path()).unwrap())
        .collect();
    let [a, b, c] = [&hs[0], &hs[1], &hs[2]];
    until(20, "A running, B and C queued", || {
        running_downloads(&hs) == 1
            && !a.stats().queued
            && is_queued(&b.stats())
            && is_queued(&c.stats())
    })
    .await;

    // Moves apply in place: down/up swap neighbours, top and bottom go to the ends.
    b.queue_up().await.unwrap();
    assert_eq!([b.queue_position(), a.queue_position()], [Some(0), Some(1)]);
    b.queue_down().await.unwrap();
    assert_eq!([a.queue_position(), b.queue_position()], [Some(0), Some(1)]);
    c.queue_top().await.unwrap();
    assert_eq!(
        [c.queue_position(), a.queue_position(), b.queue_position()],
        [Some(0), Some(1), Some(2)]
    );
    // C went to the front: it takes the slot, A is held back.
    until(10, "C running and A queued", || {
        !c.stats().queued && is_queued(&a.stats()) && is_queued(&b.stats())
    })
    .await;
    a.queue_bottom().await.unwrap();
    assert_eq!(a.queue_position(), Some(2));

    // C finishes first (A and B have not moved a byte); then B, now ahead of A, goes next.
    for h in &hs {
        h.add_peers(vec![addr]).await;
    }
    let deadline = Instant::now() + Duration::from_secs(60);
    while c.stats().state != TorrentState::Seeding {
        let (sa, sb) = (a.stats(), b.stats());
        if c.stats().state != TorrentState::Seeding {
            assert_eq!((sa.downloaded, sb.downloaded), (0, 0), "{sa:?} {sb:?}");
        }
        assert!(Instant::now() < deadline, "C did not finish");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    until(30, "B done before A starts", || {
        let (sa, sb) = (a.stats(), b.stats());
        assert!(
            sa.downloaded == 0 || sb.state == TorrentState::Seeding,
            "A started before B finished: {sa:?} {sb:?}"
        );
        sb.state == TorrentState::Seeding
    })
    .await;
    until(30, "A done", || a.stats().state == TorrentState::Seeding).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_that_is_not_auto_managed_ignores_the_limits_and_a_user_pause_stays() {
    let fx: Vec<Fixture> = (21..=23).map(fixture).collect();
    let leech = Session::new(cfg(
        false,
        QueueConfig {
            active_downloads: 1,
            ..QueueConfig::default()
        },
    ))
    .await
    .unwrap();
    let saves: Vec<_> = fx.iter().map(|_| tempfile::tempdir().unwrap()).collect();
    let hs: Vec<TorrentHandle> = fx
        .iter()
        .zip(&saves)
        .map(|(f, d)| leech.add_torrent(meta(f), d.path()).unwrap())
        .collect();
    let [a, b, c] = [&hs[0], &hs[1], &hs[2]];
    until(20, "A running, B and C queued", || {
        !a.stats().queued && is_queued(&b.stats()) && is_queued(&c.stats())
    })
    .await;

    // B opts out of the queue: it runs although the only download slot is A's.
    b.set_auto_managed(false).await.unwrap();
    assert!(!b.auto_managed());
    until(10, "B forced to run", || {
        let s = b.stats();
        s.state == TorrentState::Downloading && !s.queued
    })
    .await;
    // Checking and download slots are granted separately: wait until A and B both
    // download and C waits for a download slot (it may still be checking at first).
    until(10, "A and B downloading, C queued for download", || {
        let sc = c.stats();
        running_downloads(&hs[..2]) == 2 && sc.state == TorrentState::Downloading && sc.queued
    })
    .await;

    // The user pauses A: its slot goes to C, and the queue never resumes A by itself.
    a.pause().await.unwrap();
    until(10, "C takes A's slot", || !c.stats().queued).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let sa = a.stats();
    assert_eq!(sa.state, TorrentState::Paused, "{sa:?}");
    assert!(!c.stats().queued);

    // Resumed, A is auto-managed again and, being first in the queue, takes the slot back
    // from C (B is not managed and keeps running).
    a.resume().await.unwrap();
    until(10, "A back in the queue and C held back", || {
        let (sa, sc) = (a.stats(), c.stats());
        sa.state == TorrentState::Downloading && !sa.queued && is_queued(&sc)
    })
    .await;
    assert_eq!(a.queue_position(), Some(0));
    assert!(!b.stats().queued);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reached_share_ratio_pauses_the_torrent_and_a_resume_overrides_it() {
    let f = fixture(31);
    // Ratio 0.0 is reached the moment the torrent seeds.
    let session = Session::new(SessionConfig {
        share_ratio_limit: Some(0.0),
        ..cfg(false, unlimited())
    })
    .await
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(&f.name), &f.bytes).unwrap();
    let h = session.add_torrent(meta(&f), dir.path()).unwrap();
    until(20, "paused by the goal", || {
        h.stats().state == TorrentState::Paused
    })
    .await;
    assert!(
        !h.auto_managed(),
        "a reached goal takes the torrent out of the queue"
    );
    // The user's resume keeps it seeding although the goal still holds.
    h.resume().await.unwrap();
    tokio::time::sleep(Duration::from_millis(2500)).await;
    let s = h.stats();
    assert_eq!(s.state, TorrentState::Seeding, "{s:?}");
    h.shutdown().await;

    // Ratio 1.0: reached once a leecher took the whole torrent.
    let (seed, hs, _dirs, addr) = {
        let session = Session::new(cfg(true, unlimited())).await.unwrap();
        let addr = session.local_addr().unwrap();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(&f.name), &f.bytes).unwrap();
        let h = session.add_torrent(meta(&f), dir.path()).unwrap();
        h.set_share_ratio_limit(Some(1.0)).await.unwrap();
        (session, vec![h], vec![dir], addr)
    };
    let h = &hs[0];
    until(20, "seeding", || h.stats().state == TorrentState::Seeding).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        h.stats().state,
        TorrentState::Seeding,
        "no goal reached without a leecher"
    );
    assert_eq!(h.share_ratio_limit(), Some(1.0));

    let leech = Session::new(cfg(false, unlimited())).await.unwrap();
    let save = tempfile::tempdir().unwrap();
    let mut l = leech.add_torrent(meta(&f), save.path()).unwrap();
    l.add_peers(vec![addr]).await;
    tokio::time::timeout(Duration::from_secs(60), l.wait_complete())
        .await
        .unwrap();
    until(20, "ratio goal pause", || {
        h.stats().state == TorrentState::Paused
    })
    .await;
    assert!(h.stats().total_uploaded >= LEN as u64);
    assert!(!h.auto_managed());
    drop(seed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reached_seed_time_pauses_the_torrent() {
    let f = fixture(41);
    let session = Session::new(SessionConfig {
        seed_time_limit: Some(Duration::from_secs(2)),
        ..cfg(false, unlimited())
    })
    .await
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(&f.name), &f.bytes).unwrap();
    let h = session.add_torrent(meta(&f), dir.path()).unwrap();
    until(20, "seeding", || h.stats().state == TorrentState::Seeding).await;
    let seeding_since = Instant::now();
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert_eq!(h.stats().state, TorrentState::Seeding);
    until(20, "paused by the seed time goal", || {
        h.stats().state == TorrentState::Paused
    })
    .await;
    assert!(seeding_since.elapsed() >= Duration::from_millis(1800));
    assert!(!h.auto_managed());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn position_auto_managed_and_goals_survive_a_restart() {
    let fx: Vec<Fixture> = (51..=53).map(fixture).collect();
    let state = tempfile::tempdir().unwrap();
    let saves: Vec<_> = fx.iter().map(|_| tempfile::tempdir().unwrap()).collect();
    let config = || SessionConfig {
        state_dir: Some(state.path().to_path_buf()),
        ..cfg(
            false,
            QueueConfig {
                active_downloads: 1,
                ..QueueConfig::default()
            },
        )
    };
    let add_all = |s: &Session, order: &[usize]| -> Vec<TorrentHandle> {
        let mut hs: Vec<(usize, TorrentHandle)> = order
            .iter()
            .map(|&i| (i, s.add_torrent(meta(&fx[i]), saves[i].path()).unwrap()))
            .collect();
        hs.sort_by_key(|(i, _)| *i);
        hs.into_iter().map(|(_, h)| h).collect()
    };

    let session = Session::new(config()).await.unwrap();
    let hs = add_all(&session, &[0, 1, 2]);
    until(20, "settled", || {
        !hs[0].stats().queued && hs[2].stats().queued
    })
    .await;
    hs[2].queue_top().await.unwrap(); // order: 2, 0, 1
    hs[1].set_auto_managed(false).await.unwrap();
    hs[0].set_share_ratio_limit(Some(2.5)).await.unwrap();
    hs[0]
        .set_seed_time_limit(Some(Duration::from_secs(90)))
        .await
        .unwrap();
    assert_eq!(
        hs.iter()
            .map(TorrentHandle::queue_position)
            .collect::<Vec<_>>(),
        [Some(1), Some(2), Some(0)]
    );
    // One at a time, each seen by its own queue step (250 ms tick): the positions saved
    // when the first one stopped must survive the later steps.
    for h in &hs {
        h.shutdown().await;
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    session.shutdown().await;
    drop(session);

    // Added in a different order, the torrents find their places again.
    let session = Session::new(config()).await.unwrap();
    let hs = add_all(&session, &[1, 2, 0]);
    until(20, "restored", || {
        hs.iter().all(|h| h.queue_position().is_some())
    })
    .await;
    assert_eq!(
        hs.iter()
            .map(TorrentHandle::queue_position)
            .collect::<Vec<_>>(),
        [Some(1), Some(2), Some(0)]
    );
    assert_eq!(
        hs.iter()
            .map(TorrentHandle::auto_managed)
            .collect::<Vec<_>>(),
        [true, false, true]
    );
    assert_eq!(hs[0].share_ratio_limit(), Some(2.5));
    assert_eq!(hs[0].seed_time_limit(), Some(Duration::from_secs(90)));
    assert_eq!(hs[1].share_ratio_limit(), None);
    // And the order is what runs: C (first) downloads, A is held back, B is forced.
    until(20, "C runs, A waits, B forced", || {
        !hs[2].stats().queued && hs[0].stats().queued && !hs[1].stats().queued
    })
    .await;
}

/// A torrent the queue holds back is moved while the queue grants it its slot and takes the
/// slot of another: nothing touches its files during the move, and afterwards the queue's
/// decision holds and the download completes from the new directory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_in_progress_defers_the_queues_decisions() {
    let fx: Vec<Fixture> = (21..=22).map(fixture).collect();
    let (_s, _sh, _sd, addr) = seeder(&fx.iter().collect::<Vec<_>>()).await;
    let leech = Session::new(cfg(
        false,
        QueueConfig {
            active_downloads: 1,
            ..QueueConfig::default()
        },
    ))
    .await
    .unwrap();
    let saves: Vec<_> = fx.iter().map(|_| tempfile::tempdir().unwrap()).collect();
    let hs: Vec<TorrentHandle> = fx
        .iter()
        .zip(&saves)
        .map(|(f, d)| leech.add_torrent(meta(f), d.path()).unwrap())
        .collect();
    until(20, "first runs, second queued", || {
        running_downloads(&hs) == 1 && is_queued(&hs[1].stats())
    })
    .await;

    let new_dir = tempfile::tempdir().unwrap();
    let mover = hs[1].clone();
    let target = new_dir.path().to_path_buf();
    let moving = tokio::spawn(async move { mover.move_storage(target).await });
    // The queue now wants the moved torrent to run and the other one held back.
    hs[1].queue_top().await.unwrap();
    for h in &hs {
        h.add_peers(vec![addr]).await;
    }
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut saw_moving = false;
    loop {
        let all: Vec<TorrentStats> = hs.iter().map(TorrentHandle::stats).collect();
        let s = &all[1];
        if s.moving {
            saw_moving = true;
            assert_eq!(
                (s.peers, s.connecting, s.downloaded),
                (0, 0, 0),
                "I/O during the move: {s:?}"
            );
        }
        // Keep checking move/queue invariants until both canonical payloads are durable.
        if all
            .iter()
            .all(|s| s.state == TorrentState::Seeding && s.is_durable_complete())
            && moving.is_finished()
        {
            break;
        }
        assert!(Instant::now() < deadline, "did not finish: {all:?}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    moving.await.unwrap().unwrap();
    let _ = saw_moving; // the move may be quicker than the poll; the asserts above are the check
    assert!(std::fs::read(new_dir.path().join(&fx[1].name)).unwrap() == fx[1].bytes);
    assert!(!saves[1].path().join(&fx[1].name).exists());
    assert!(std::fs::read(saves[0].path().join(&fx[0].name)).unwrap() == fx[0].bytes);
    assert!(hs.iter().all(|h| !h.stats().queued && !h.stats().moving));
}

/// A user resume of an auto-managed torrent whose slot went to another torrent while it was
/// paused must wait for a fresh grant: it does not dial anyone in the meantime.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resume_waits_for_a_fresh_grant_before_dialing() {
    let leech = Session::new(cfg(
        false,
        QueueConfig {
            active_downloads: 1,
            active_limit: 1,
            ..QueueConfig::default()
        },
    ))
    .await
    .unwrap();
    let [(_a_save, mut a), (_b_save, mut b)] = [41, 42].map(|n| {
        let save = tempfile::tempdir().unwrap();
        let torrent = leech.add_torrent(meta(&fixture(n)), save.path()).unwrap();
        (save, torrent)
    });
    let downloading =
        |s: TorrentStats, queued| s.state == TorrentState::Downloading && s.queued == queued;
    timeout(Duration::from_secs(20), async {
        while !downloading(a.stats(), false) || !downloading(b.stats(), true) {
            tokio::select! {
                changed = a.changed() => assert!(changed, "A stopped"),
                changed = b.changed() => assert!(changed, "B stopped"),
            }
        }
    })
    .await
    .expect("A never held the download slot with B waiting");

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    a.pause().await.unwrap();
    timeout(Duration::from_secs(10), async {
        while !downloading(b.stats(), false) {
            assert!(b.changed().await, "B stopped");
        }
    })
    .await
    .expect("B never took the download slot");
    a.add_peers(vec![listener.local_addr().unwrap()]).await;
    // Behind B in the queue, so that B keeps its slot when A rejoins.
    a.queue_bottom().await.unwrap();
    assert_eq!((b.queue_position(), a.queue_position()), (Some(0), Some(1)));
    a.resume().await.unwrap();
    // The move is acknowledged after a queue step that can see the resumed state.
    a.queue_bottom().await.unwrap();
    assert!(
        downloading(a.stats(), true),
        "A was not held: {:?}",
        a.stats()
    );
    assert!(
        downloading(b.stats(), false),
        "B lost its slot: {:?}",
        b.stats()
    );

    // A connection already in the TCP backlog cannot count as a dial after release.
    let before_release = listener.accept();
    assert!(
        matches!(&before_release, Err(e) if e.kind() == std::io::ErrorKind::WouldBlock),
        "A dialed before B released the slot: {before_release:?}"
    );
    b.pause().await.unwrap();
    let listener = tokio::net::TcpListener::from_std(listener).unwrap();
    timeout(Duration::from_secs(10), async {
        while !downloading(a.stats(), false) {
            assert!(a.changed().await, "A stopped");
        }
        listener.accept().await.unwrap()
    })
    .await
    .expect("A never dialed after B released the download slot");
}

/// With no checking slot at all, a torrent that has existing data waits for one, while a new
/// torrent without any data on disk has nothing to read and finishes its check regardless.
#[tokio::test]
async fn a_torrent_without_data_does_not_wait_for_a_checking_slot() {
    let with_data = fixture(40);
    let without = fixture(41);
    let existing = tempfile::tempdir().unwrap();
    std::fs::write(existing.path().join(&with_data.name), &with_data.bytes).unwrap();
    let empty = tempfile::tempdir().unwrap();
    let session = Session::new(cfg(
        false,
        QueueConfig {
            active_checking: 0,
            ..unlimited()
        },
    ))
    .await
    .unwrap();
    let waiting = session
        .add_torrent(meta(&with_data), existing.path())
        .unwrap();
    let fresh = session.add_torrent(meta(&without), empty.path()).unwrap();
    until(10, "the empty torrent to leave checking", || {
        fresh.stats().state == TorrentState::Downloading
    })
    .await;
    assert_eq!(fresh.stats().pieces_have, 0);
    assert_eq!(waiting.stats().state, TorrentState::Checking);
}
