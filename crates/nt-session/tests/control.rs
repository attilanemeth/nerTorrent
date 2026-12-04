//! Torrent control on loopback: pause, resume, recheck and the paused flag in the resume
//! record. (Tracker behaviour of these commands is in `tracker_announce.rs`.)

#![allow(clippy::unwrap_used)]

mod common;

use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, Instant};

use common::{IO_TIMEOUT, wait_for_stats};
use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{
    AddTorrentError, Session, SessionConfig, TorrentHandle, TorrentState, TorrentStats,
};

const PIECE: usize = 32 * 1024;
/// Pieces the partial seeder has.
const CUT_PIECES: u32 = 24;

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

fn files(seed: u64) -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("a.bin", data(600_001, seed)),
        ("b.bin", data(17, seed + 1)),
        ("c.bin", data(PIECE * 20 + 9, seed + 2)),
    ]
}

fn make_torrent(files: &[(&str, Vec<u8>)]) -> Vec<u8> {
    let all: Vec<u8> = files.iter().flat_map(|(_, d)| d.iter().copied()).collect();
    let pieces: Vec<u8> = all.chunks(PIECE).flat_map(|c| nt_hash::sha1(c).0).collect();
    let list: Vec<OwnedValue> = files
        .iter()
        .map(|(name, d)| {
            OwnedValue::dict()
                .with("length", d.len() as i64)
                .with("path", vec![OwnedValue::from(*name)])
        })
        .collect();
    let info = OwnedValue::dict()
        .with("files", list)
        .with("name", "control-test")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    OwnedValue::dict().with("info", info).to_bytes()
}

/// The files with everything from piece `CUT_PIECES` on zeroed: a seeder over them has exactly
/// the first `CUT_PIECES` pieces.
fn partial(files: &[(&'static str, Vec<u8>)]) -> Vec<(&'static str, Vec<u8>)> {
    let cut = CUT_PIECES as usize * PIECE;
    let mut pos = 0;
    files
        .iter()
        .map(|(n, d)| {
            let mut d = d.clone();
            for (i, b) in d.iter_mut().enumerate() {
                if pos + i >= cut {
                    *b = 0;
                }
            }
            pos += d.len();
            (*n, d)
        })
        .collect()
}

fn write_files(root: &Path, files: &[(&str, Vec<u8>)]) {
    let dir = root.join("control-test");
    std::fs::create_dir_all(&dir).unwrap();
    for (name, d) in files {
        std::fs::write(dir.join(name), d).unwrap();
    }
}

fn assert_same(root: &Path, files: &[(&str, Vec<u8>)]) {
    for (name, d) in files {
        let got = std::fs::read(root.join("control-test").join(name)).unwrap_or_default();
        assert!(got == *d, "{name} differs");
    }
}

fn cfg(listen: bool, state: Option<&Path>) -> SessionConfig {
    SessionConfig {
        listen_addr: listen.then(|| "127.0.0.1:0".parse().unwrap()),
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        store_buffer_bytes: 1024 * 1024,
        state_dir: state.map(Path::to_path_buf),
        checkpoint_interval: Duration::from_millis(200),
        ..SessionConfig::default()
    }
}

async fn wait_state(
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

/// A seeder over `files` (not necessarily complete) that finished its check.
async fn seeder(
    files: &[(&str, Vec<u8>)],
    torrent: &[u8],
) -> (Session, TorrentHandle, tempfile::TempDir, SocketAddr) {
    let dir = tempfile::tempdir().unwrap();
    write_files(dir.path(), files);
    let session = Session::new(cfg(true, None)).await.unwrap();
    let addr = session.local_addr().unwrap();
    let h = session
        .add_torrent(Metainfo::from_bytes(torrent).unwrap(), dir.path())
        .unwrap();
    wait_for_stats(&h, IO_TIMEOUT, "seeder check", |s| {
        s.state != TorrentState::Checking
    })
    .await;
    (session, h, dir, addr)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pause_mid_download_stops_all_traffic_and_resume_completes_identically() {
    let all = files(1);
    let torrent = make_torrent(&all);
    let (_s1, _h1, _d1, partial_addr) = seeder(&partial(&all), &torrent).await;
    let (_s2, full_h, _d2, full_addr) = seeder(&all, &torrent).await;

    let save = tempfile::tempdir().unwrap();
    let leech = Session::new(cfg(false, None)).await.unwrap();
    let mut h = leech
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
        .unwrap();
    h.add_peers(vec![partial_addr]).await;
    wait_state(&h, 30, |s| s.pieces_have == CUT_PIECES && s.peers == 1).await;

    h.pause().await.unwrap();
    h.pause().await.unwrap(); // idempotent
    let st = wait_state(&h, 10, |s| s.state == TorrentState::Paused && s.peers == 0).await;
    assert_eq!(st.connecting, 0, "{st:?}");

    // The complete seeder is offered, but nothing connects and no byte moves for 2 s.
    h.add_peers(vec![full_addr]).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let later = h.stats();
    assert_eq!(later.state, TorrentState::Paused);
    assert_eq!(later.peers, 0, "{later:?}");
    assert_eq!(later.connecting, 0, "{later:?}");
    assert_eq!(later.downloaded, st.downloaded, "{later:?}");
    assert_eq!(later.pieces_have, CUT_PIECES);
    assert_eq!(full_h.stats().uploaded, 0);

    h.resume().await.unwrap();
    h.resume().await.unwrap(); // idempotent
    let done = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
        .await
        .expect("download timed out");
    assert_eq!(done.state, TorrentState::Seeding, "{done:?}");
    assert_eq!(done.hash_failures, 0);
    assert_same(save.path(), &all);
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn active_and_seeding_time_stand_still_while_paused() {
    let all = files(3);
    let torrent = make_torrent(&all);
    let (_s, h, _d, _addr) = seeder(&all, &torrent).await;
    wait_state(&h, 10, |s| s.state == TorrentState::Seeding).await;
    // Let both clocks reach one second. A settled seed advances them on its 10 s heartbeat.
    let running = wait_state(&h, 30, |s| s.active_secs >= 1 && s.seeding_secs >= 1).await;

    h.pause().await.unwrap();
    wait_state(&h, 10, |s| s.state == TorrentState::Paused).await;
    // The pause is published once; read the clocks only after that.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let at_pause = h.stats();
    assert!(at_pause.active_secs >= running.active_secs, "{at_pause:?}");
    tokio::time::sleep(Duration::from_millis(2200)).await;
    let later = h.stats();
    assert_eq!(later.active_secs, at_pause.active_secs, "{later:?}");
    assert_eq!(later.seeding_secs, at_pause.seeding_secs, "{later:?}");

    // After the resume the clocks run again, without the paused 2.5 s.
    h.resume().await.unwrap();
    wait_state(&h, 10, |s| s.state == TorrentState::Seeding).await;
    let resumed = h.stats();
    assert!(
        resumed.active_secs <= at_pause.active_secs + 1,
        "{resumed:?}"
    );
    assert!(
        resumed.seeding_secs <= at_pause.seeding_secs + 1,
        "{resumed:?}"
    );
    wait_state(&h, 30, |s| s.active_secs > at_pause.active_secs).await;
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_paused_torrent_keeps_its_output_reservation_and_info_hash() {
    let a = files(10);
    let b = files(20); // other content, same output paths
    let (ta, tb) = (make_torrent(&a), make_torrent(&b));
    let save = tempfile::tempdir().unwrap();
    let session = Session::new(cfg(false, None)).await.unwrap();
    let ma = Metainfo::from_bytes(&ta).unwrap();
    let h = session.add_torrent(ma.clone(), save.path()).unwrap();
    h.pause().await.unwrap();
    wait_state(&h, 10, |s| s.state == TorrentState::Paused).await;

    let conflict = session.add_torrent(Metainfo::from_bytes(&tb).unwrap(), save.path());
    assert!(
        matches!(conflict, Err(AddTorrentError::PathConflict { .. })),
        "{conflict:?}"
    );
    let dup = session.add_torrent(ma, save.path());
    assert!(matches!(dup, Err(AddTorrentError::Duplicate)), "{dup:?}");

    // Resumed, then removed: the paths are free again.
    h.resume().await.unwrap();
    h.shutdown().await;
    let again = session.add_torrent(Metainfo::from_bytes(&tb).unwrap(), save.path());
    assert!(again.is_ok(), "{:?}", again.err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recheck_drops_a_corrupted_piece_and_fetches_it_again() {
    let all = files(30);
    let torrent = make_torrent(&all);
    let (first_seed, _sh, _sd, addr) = seeder(&all, &torrent).await;

    let save = tempfile::tempdir().unwrap();
    let leech = Session::new(cfg(false, None)).await.unwrap();
    let mut h = leech
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
        .unwrap();
    h.add_peers(vec![addr]).await;
    let first = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
        .await
        .unwrap();
    assert_eq!(first.state, TorrentState::Seeding);
    let total = first.pieces_total;

    // Bind the replacement while the first port is still in use, but offer it only
    // after observing the missing piece. The first seed could otherwise repair it at once.
    let (_s2, _sh2, _sd2, addr2) = seeder(&all, &torrent).await;
    first_seed.try_shutdown().await.unwrap();

    // Corrupt piece 3 in place (same length) while the torrent is seeding.
    let path = save.path().join("control-test").join("a.bin");
    let mut bytes = std::fs::read(&path).unwrap();
    for b in &mut bytes[3 * PIECE + 100..3 * PIECE + 200] {
        *b ^= 0xA5;
    }
    std::fs::write(&path, &bytes).unwrap();

    h.recheck().await.unwrap();
    h.recheck().await.unwrap(); // a recheck already waiting is that recheck
    let mid = wait_for_stats(
        &h,
        Duration::from_secs(60),
        "rechecked piece missing",
        |s| s.state == TorrentState::Downloading && !s.queued && s.pieces_have == total - 1,
    )
    .await;
    assert_eq!(mid.pieces_rechecked, total, "{mid:?}");
    assert_eq!(mid.downloaded, first.downloaded, "{mid:?}");
    assert!(!mid.durable);

    h.add_peers(vec![addr2]).await;
    let st = wait_for_stats(&h, Duration::from_secs(60), "repaired torrent", |s| {
        s.state == TorrentState::Seeding && s.durable
    })
    .await;
    assert_eq!(st.pieces_have, total);
    assert_eq!(
        st.pieces_rechecked, total,
        "every piece is read again: {st:?}"
    );
    assert_eq!(
        st.downloaded,
        first.downloaded + PIECE as u64,
        "only the damaged piece is fetched again: {st:?}"
    );
    assert_same(save.path(), &all);
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recheck_of_a_paused_torrent_leaves_it_paused() {
    let all = files(40);
    let torrent = make_torrent(&all);
    let save = tempfile::tempdir().unwrap();
    write_files(save.path(), &all);
    let session = Session::new(cfg(false, None)).await.unwrap();
    let h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
        .unwrap();
    wait_state(&h, 30, |s| s.durable).await;
    h.pause().await.unwrap();
    let path = save.path().join("control-test").join("c.bin");
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[5] ^= 0xFF;
    std::fs::write(&path, &bytes).unwrap();
    let total = h.stats().pieces_total;
    h.recheck().await.unwrap();
    // The check runs to the end and finds the damage; the torrent stays paused.
    let st = wait_state(&h, 30, |s| {
        s.state == TorrentState::Paused && s.pieces_have == total - 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let later = h.stats();
    assert_eq!((later.peers, later.connecting), (0, 0), "{st:?}");
    assert_eq!(later.state, TorrentState::Paused);
    h.resume().await.unwrap();
    // Nothing offers the piece: the torrent downloads, waiting for a peer.
    wait_state(&h, 10, |s| s.state == TorrentState::Downloading).await;
    h.shutdown().await;
}

#[test]
fn a_paused_torrent_stays_paused_after_a_restart() {
    let rt = || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap()
    };
    let all = files(50);
    let torrent = make_torrent(&all);
    let save = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();

    // First run: part of the data, then pause and a clean shutdown.
    rt().block_on(async {
        let (_s, _sh, _sd, addr) = seeder(&partial(&all), &torrent).await;
        let leech = Session::new(cfg(false, Some(state.path()))).await.unwrap();
        let h = leech
            .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
            .unwrap();
        h.add_peers(vec![addr]).await;
        wait_for_stats(&h, IO_TIMEOUT, "the partial download", |s| {
            s.pieces_have == CUT_PIECES
        })
        .await;
        h.pause().await.unwrap();
        // The pause writes a record that says so.
        let ih = Metainfo::from_bytes(&torrent).unwrap().info_hash;
        let deadline = Instant::now() + IO_TIMEOUT;
        loop {
            let rec = nt_resume::load_record(&state.path().join("resume"), ih)
                .ok()
                .flatten();
            if rec.is_some_and(|r| r.data.paused) {
                break;
            }
            assert!(Instant::now() < deadline, "no paused record");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::timeout(IO_TIMEOUT, h.shutdown())
            .await
            .expect("paused torrent did not shut down");
    });

    // Second run: the torrent comes back paused, keeps its pieces and does not connect.
    rt().block_on(async {
        let (_s, full_h, _sd, addr) = seeder(&all, &torrent).await;
        let leech = Session::new(cfg(false, Some(state.path()))).await.unwrap();
        let h = leech
            .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
            .unwrap();
        let st = wait_for_stats(&h, IO_TIMEOUT, "restored paused torrent", |s| {
            s.state == TorrentState::Paused && s.pieces_have == CUT_PIECES
        })
        .await;
        assert_eq!(st.pieces_resumed, CUT_PIECES, "{st:?}");
        h.add_peers(vec![addr]).await;
        // The next snapshot containing the candidate is published after the actor's
        // dial decision. The address must still be queued while the torrent is paused.
        let st = wait_for_stats(&h, IO_TIMEOUT, "peer queued while paused", |s| {
            s.candidates == 1 || s.state != TorrentState::Paused || s.connecting > 0 || s.peers > 0
        })
        .await;
        assert_eq!(st.candidates, 1, "{st:?}");
        assert_eq!(st.connecting, 0, "{st:?}");
        assert_eq!(
            (st.state, st.peers, st.downloaded),
            (TorrentState::Paused, 0, 0)
        );
        assert_eq!(full_h.stats().uploaded, 0);

        h.resume().await.unwrap();
        let mut h = h;
        let done = tokio::time::timeout(IO_TIMEOUT, h.wait_complete())
            .await
            .unwrap_or_else(|_| panic!("resumed download timed out: {:?}", h.stats()));
        assert_eq!(done.state, TorrentState::Seeding);
        assert_same(save.path(), &all);
        h.shutdown().await;
    });
}

/// The record file of the only torrent in `<state>/resume`.
fn record_path(state: &Path) -> std::path::PathBuf {
    let dir = state.join("resume");
    let mut found: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "resume"))
        .collect();
    assert_eq!(found.len(), 1, "{found:?}");
    found.remove(0)
}

#[test]
fn a_crash_during_a_recheck_cannot_bring_the_old_record_back() {
    let rt = || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap()
    };
    // Big enough that the recheck takes a moment to read and hash.
    let all = vec![("big.bin", data(96 << 20, 60))];
    let torrent = make_torrent(&all);
    let save = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    write_files(save.path(), &all);
    let big = save.path().join("control-test").join("big.bin");
    let mut tombstone = None;

    // Run 1: a complete torrent with a durable record. The data is then damaged without
    // touching size or mtime (so the record still vouches for it), a recheck starts, and the
    // record as it is while the recheck reads is captured, as a crash would leave it.
    rt().block_on(async {
        let session = Session::new(cfg(false, Some(state.path()))).await.unwrap();
        let h = session
            .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
            .unwrap();
        wait_state(&h, 60, |s| s.durable).await;
        let ih = Metainfo::from_bytes(&torrent).unwrap().info_hash;
        let rec = state.path().join("resume");
        let waited = Instant::now();
        while nt_resume::load_record(&rec, ih)
            .ok()
            .flatten()
            .is_none_or(|r| r.data.have.count_ones() == 0)
        {
            assert!(waited.elapsed() < Duration::from_secs(30), "no full record");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let mtime = std::fs::metadata(&big).unwrap().modified().unwrap();
        let mut bytes = std::fs::read(&big).unwrap();
        bytes[1000] ^= 0xFF;
        let f = std::fs::OpenOptions::new().write(true).open(&big).unwrap();
        std::fs::write(&big, &bytes).unwrap();
        f.set_modified(mtime).unwrap();
        drop(f);

        h.recheck().await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let rec = nt_resume::load_record(&rec, ih).ok().flatten();
            if rec.is_some_and(|r| r.data.have.is_empty()) {
                tombstone = Some(std::fs::read(record_path(state.path())).unwrap());
                break;
            }
            assert!(
                h.stats().state == TorrentState::Checking && Instant::now() < deadline,
                "never saw the invalidated record; {:?}",
                h.stats()
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        h.shutdown().await;
    });

    // Run 2: the process "died" mid-recheck, leaving the invalidated record. The damaged
    // piece is found because every piece is read.
    std::fs::write(record_path(state.path()), tombstone.unwrap()).unwrap();
    rt().block_on(async {
        let session = Session::new(cfg(false, Some(state.path()))).await.unwrap();
        let h = session
            .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
            .unwrap();
        let st = wait_state(&h, 60, |s| s.state != TorrentState::Checking).await;
        assert_eq!(st.pieces_resumed, 0, "{st:?}");
        assert_eq!(st.pieces_have, st.pieces_total - 1, "{st:?}");
        h.shutdown().await;
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pause_during_the_initial_check_is_written_when_the_check_ends() {
    let all = files(70);
    let torrent = make_torrent(&all);
    let save = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    write_files(save.path(), &all);
    let session = Session::new(cfg(false, Some(state.path()))).await.unwrap();
    let h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
        .unwrap();
    h.pause().await.unwrap();
    let ih = Metainfo::from_bytes(&torrent).unwrap().info_hash;
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let rec = nt_resume::load_record(&state.path().join("resume"), ih)
            .ok()
            .flatten();
        if rec.is_some_and(|r| r.data.paused && r.data.have.count_ones() > 0) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "no paused record; {:?}",
            h.stats()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(h.stats().state, TorrentState::Paused);
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_dials_the_same_peer_again_without_waiting_for_its_backoff() {
    let all = files(9);
    let torrent = make_torrent(&all);
    let (_s1, _h1, _d1, partial_addr) = seeder(&partial(&all), &torrent).await;

    let save = tempfile::tempdir().unwrap();
    let leech = Session::new(cfg(false, None)).await.unwrap();
    let h = leech
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
        .unwrap();
    h.add_peers(vec![partial_addr]).await;
    wait_state(&h, 30, |s| s.pieces_have == CUT_PIECES && s.peers == 1).await;

    h.pause().await.unwrap();
    wait_state(&h, 10, |s| s.state == TorrentState::Paused && s.peers == 0).await;
    h.resume().await.unwrap();
    // Same address, never offered again: the default reconnect backoff is 60 s.
    wait_state(&h, 10, |s| s.peers == 1).await;
    h.shutdown().await;
}
