//! Sequential mode, streaming windows and ranged reads on loopback.

#![allow(clippy::unwrap_used)]

mod common;
#[path = "common/verified_reader.rs"]
mod verified_reader;
#[path = "common/wire.rs"]
mod wire;

use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::{IO_TIMEOUT, wait_for_stats};
use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{
    EncryptionPolicy, FilePriority, Session, SessionConfig, StreamError, TorrentHandle,
    TorrentState, TorrentStats, UtpPolicy,
};
use tokio::net::TcpListener;
use tokio::time::{Instant as Deadline, timeout_at};

const PIECE: usize = 64 * 1024;
const PIECES: usize = 64;
const NAME: &str = "stream-test";
/// Seeder upload limit: the 4 MiB take about four seconds.
const PACE: u64 = 1024 * 1024;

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

/// One big file of `PIECES` pieces, then a small second file (to test file offsets).
fn files() -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("movie.bin", data(PIECE * PIECES, 7)),
        ("extra.bin", data(PIECE + 5000, 9)),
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
        .with("name", NAME)
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    OwnedValue::dict().with("info", info).to_bytes()
}

fn write_files(root: &Path, files: &[(&str, Vec<u8>)]) {
    let dir = root.join(NAME);
    std::fs::create_dir_all(&dir).unwrap();
    for (name, d) in files {
        std::fs::write(dir.join(name), d).unwrap();
    }
}

fn cfg(listen: bool, state: Option<&Path>) -> SessionConfig {
    SessionConfig {
        listen_addr: listen.then(|| "127.0.0.1:0".parse().unwrap()),
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        store_buffer_bytes: 4 * 1024 * 1024,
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
    wait_for_stats(h, Duration::from_secs(secs), "torrent state", cond).await
}

struct Swarm {
    _seed_session: Session,
    seed: TorrentHandle,
    _seed_dir: tempfile::TempDir,
    addr: SocketAddr,
    torrent: Vec<u8>,
    all: Vec<(&'static str, Vec<u8>)>,
}

async fn swarm() -> Swarm {
    let all = files();
    let torrent = make_torrent(&all);
    let dir = tempfile::tempdir().unwrap();
    write_files(dir.path(), &all);
    let session = Session::new(cfg(true, None)).await.unwrap();
    let addr = session.local_addr().unwrap();
    let seed = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    wait_state(&seed, 30, |s| s.state != TorrentState::Checking).await;
    seed.set_limits(Some(PACE), None);
    Swarm {
        _seed_session: session,
        seed,
        _seed_dir: dir,
        addr,
        torrent,
        all,
    }
}

impl Swarm {
    async fn leech(&self, state: Option<&Path>) -> (Session, TorrentHandle, tempfile::TempDir) {
        let save = tempfile::tempdir().unwrap();
        let session = Session::new(cfg(false, state)).await.unwrap();
        let h = session
            .add_torrent(Metainfo::from_bytes(&self.torrent).unwrap(), save.path())
            .unwrap();
        wait_state(&h, 30, |s| s.state == TorrentState::Downloading).await;
        (session, h, save)
    }
}

/// Records the order in which the pieces of the big file become readable.
fn watch_order(h: &TorrentHandle) -> Arc<Mutex<Vec<usize>>> {
    let order = Arc::new(Mutex::new(Vec::new()));
    for piece in 0..PIECES {
        let (h, order) = (h.clone(), Arc::clone(&order));
        tokio::spawn(async move {
            let got = h.read_range(0, (piece * PIECE) as u64, 1).await;
            if got.is_ok() {
                order.lock().unwrap().push(piece);
            }
        });
    }
    order
}

async fn wait_order(order: &Arc<Mutex<Vec<usize>>>, n: usize, secs: u64) -> Vec<usize> {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let got = order.lock().unwrap().clone();
        if got.len() >= n {
            return got;
        }
        assert!(Instant::now() < deadline, "timed out; order so far {got:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// How far (in positions) the completion order is from sorted: the largest number of pieces
/// that completed before a lower-numbered piece.
fn max_displacement(order: &[usize]) -> usize {
    order
        .iter()
        .enumerate()
        .map(|(i, &p)| order[..i].iter().filter(|&&q| q > p).count())
        .max()
        .unwrap_or(0)
}

// With eight blocks outstanding, at most eight pieces can already be on the wire at a seek.
const ORDER_REQQ: u32 = 8;

struct RequestOrder {
    peer: wire::Seeder,
    payload: Bytes,
    pieces: Vec<usize>,
}

impl RequestOrder {
    async fn record_until(&mut self, n: usize, deadline: Deadline) {
        timeout_at(deadline, async {
            while self.pieces.len() < n {
                let block = self.peer.request().await.expect("seeder connection closed");
                let piece = block.piece.0 as usize;
                if piece < PIECES && !self.pieces.contains(&piece) {
                    self.pieces.push(piece);
                }
                self.peer.send_block(block, &self.payload, PIECE).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out after requests for {:?}", self.pieces));
    }

    async fn finish(&mut self, mut h: TorrentHandle, deadline: Deadline) -> TorrentStats {
        timeout_at(deadline, async {
            let complete = h.wait_complete();
            tokio::pin!(complete);
            loop {
                tokio::select! {
                    done = &mut complete => return done,
                    block = self.peer.request() => {
                        let Some(block) = block else {
                            return complete.await;
                        };
                        self.peer.send_block(block, &self.payload, PIECE).await;
                    }
                }
            }
        })
        .await
        .expect("download did not finish")
    }
}

async fn ordering_leecher(torrent: &[u8], save: &Path) -> (Session, TorrentHandle, Metainfo) {
    let session = Session::new(SessionConfig {
        encryption: EncryptionPolicy::Disabled,
        utp: UtpPolicy::Disabled,
        request_timeout: IO_TIMEOUT,
        ..cfg(false, None)
    })
    .await
    .unwrap();
    let meta = Metainfo::from_bytes(torrent).unwrap();
    let h = session.add_torrent(meta.clone(), save).unwrap();
    wait_for_stats(&h, IO_TIMEOUT, "initial check", |s| {
        s.state == TorrentState::Downloading
    })
    .await;
    (session, h, meta)
}

async fn observe_requests(
    h: &TorrentHandle,
    meta: &Metainfo,
    files: &[(&str, Vec<u8>)],
    deadline: Deadline,
) -> RequestOrder {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    h.add_peers(vec![listener.local_addr().unwrap()]).await;
    let peer = timeout_at(deadline, wire::Seeder::accept(&listener, meta, ORDER_REQQ))
        .await
        .expect("leecher did not connect");
    RequestOrder {
        peer,
        payload: files
            .iter()
            .flat_map(|(_, data)| data.iter().copied())
            .collect(),
        pieces: Vec::new(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sequential_mode_downloads_in_order() {
    let all = files();
    let save = tempfile::tempdir().unwrap();
    let (_s, h, meta) = ordering_leecher(&make_torrent(&all), save.path()).await;
    h.set_sequential(true).await.unwrap();
    assert!(h.stats().sequential);
    let deadline = Deadline::now() + IO_TIMEOUT;
    let mut order = observe_requests(&h, &meta, &all, deadline).await;
    order.record_until(PIECES, deadline).await;
    let got = &order.pieces;
    let d = max_displacement(got);
    assert!(d <= 3, "sequential order displaced by {d}: {got:?}");
    let done = order.finish(h, deadline).await;
    assert_eq!(done.state, TorrentState::Seeding, "{done:?}");
    assert_eq!(done.hash_failures, 0);
    for (name, d) in &all {
        let got = std::fs::read(save.path().join(NAME).join(name)).unwrap();
        assert!(&got == d, "{name} differs");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_mode_is_not_in_order() {
    // Control for the test above: without the flag the same setup is far from sorted.
    let sw = swarm().await;
    let (_s, h, _save) = sw.leech(None).await;
    let order = watch_order(&h);
    h.add_peers(vec![sw.addr]).await;
    let got = wait_order(&order, PIECES, 60).await;
    assert!(
        max_displacement(&got) > 8,
        "rarest-first order looks sequential: {got:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sequential_respects_skipped_files() {
    let sw = swarm().await;
    let (_s, h, save) = sw.leech(None).await;
    h.set_file_priorities(vec![FilePriority::Normal, FilePriority::Skip])
        .await
        .unwrap();
    h.set_sequential(true).await.unwrap();
    h.add_peers(vec![sw.addr]).await;
    let done = wait_state(&h, 60, |s| {
        s.state == TorrentState::Finished && s.is_durable_finished()
    })
    .await;
    assert_eq!(done.hash_failures, 0);
    assert!(!save.path().join(NAME).join("extra.bin").exists());
    let got = std::fs::read(save.path().join(NAME).join("movie.bin")).unwrap();
    assert!(got == sw.all[0].1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn streaming_window_in_the_middle_goes_first() {
    let sw = swarm().await;
    let (_s, h, _save) = sw.leech(None).await;
    let first = 40usize;
    h.set_streaming_range(0, (first * PIECE) as u64, (6 * PIECE) as u64, 256 * 1024)
        .await
        .unwrap();
    assert!(h.stats().streaming);
    let order = watch_order(&h);
    h.add_peers(vec![sw.addr]).await;
    let got = wait_order(&order, PIECES, 60).await;
    let window = first..first + 6;
    let rank = |p: usize| got.iter().position(|&q| q == p).unwrap();
    let worst = window.clone().map(rank).max().unwrap();
    assert!(worst <= 6 + 8, "window pieces finished late: {got:?}");
    // The rest still arrives, byte for byte.
    wait_state(&h, 30, |s| s.state == TorrentState::Seeding).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seek_moves_the_window_and_clear_restores_picking() {
    let all = files();
    let save = tempfile::tempdir().unwrap();
    let (_s, h, meta) = ordering_leecher(&make_torrent(&all), save.path()).await;
    h.set_streaming_range(0, (50 * PIECE) as u64, (4 * PIECE) as u64, 256 * 1024)
        .await
        .unwrap();
    let deadline = Deadline::now() + IO_TIMEOUT;
    let mut order = observe_requests(&h, &meta, &all, deadline).await;
    // Stop feeding the peer at exactly twelve distinct requests before moving the window.
    let at_seek = 12;
    order.record_until(at_seek, deadline).await;
    for p in 50..54 {
        assert!(
            order.pieces.contains(&p),
            "piece {p} late: {:?}",
            order.pieces
        );
    }
    h.set_streaming_range(0, (10 * PIECE) as u64, (4 * PIECE) as u64, 256 * 1024)
        .await
        .unwrap();
    let pipeline = ORDER_REQQ as usize;
    order.record_until(at_seek + pipeline + 16, deadline).await;
    let got = &order.pieces;
    let tail = &got[at_seek..];
    for p in 10..14 {
        // A piece already requested before the seek is fine.
        if got[..at_seek].contains(&p) {
            continue;
        }
        let at = tail.iter().position(|&q| q == p);
        assert!(
            at.is_some_and(|i| i < pipeline + 12),
            "piece {p} not early after the seek (pipeline {pipeline}): {tail:?}"
        );
    }
    // Clearing the window keeps the download going to the end.
    h.clear_streaming().await.unwrap();
    assert!(!h.stats().streaming);
    let done = order.finish(h, deadline).await;
    assert_eq!(done.state, TorrentState::Seeding, "{done:?}");
    assert_eq!(done.hash_failures, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_range_waits_for_the_piece_and_matches_the_file() {
    let sw = swarm().await;
    let (_s, h, _save) = sw.leech(None).await;
    // A range spanning two pieces of the big file, and one in the second file.
    let off = (30 * PIECE + PIECE / 2) as u64;
    let len = PIECE as u64 + 100;
    let want = sw.all[0].1[off as usize..(off + len) as usize].to_vec();
    h.set_streaming_range(0, off, len, 512 * 1024)
        .await
        .unwrap();
    let mut verified = tokio::spawn({
        let reader = verified_reader::open(&h, 0).await.unwrap();
        async move { reader.pull(off, off + len).await }
    });
    let reader = {
        let h = h.clone();
        tokio::spawn(async move { h.read_range(0, off, len).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !reader.is_finished(),
        "the read cannot finish without peers"
    );
    assert!(!verified.is_finished());
    h.add_peers(vec![sw.addr]).await;
    let chunk = tokio::time::timeout(Duration::from_secs(60), &mut verified)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(chunk.len(), PIECE / 2);
    assert_eq!(&chunk[..], &want[..PIECE / 2]);
    let got = tokio::time::timeout(Duration::from_secs(60), reader)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(got.as_ref() == want.as_slice());
    let mid = h.read_range(1, 100, 4000).await.map(|b| b.to_vec());
    wait_state(&h, 60, |s| s.state == TorrentState::Seeding).await;
    let mid = match mid {
        Ok(b) => b,
        Err(e) => panic!("{e}"),
    };
    assert_eq!(mid, sw.all[1].1[100..4100].to_vec());
    // Validation.
    assert_eq!(h.read_range(5, 0, 1).await, Err(StreamError::BadIndex));
    assert_eq!(h.read_range(0, 0, 0).await, Err(StreamError::BadRange));
    assert_eq!(
        h.read_range(0, (PIECE * PIECES) as u64, 1).await,
        Err(StreamError::BadRange)
    );
    assert_eq!(
        h.read_range(0, 0, nt_session::MAX_READ_RANGE + 1).await,
        Err(StreamError::TooLarge)
    );
    assert_eq!(
        h.set_streaming_range(0, 0, 10, 0).await,
        Err(StreamError::BadRate)
    );
    assert_eq!(
        h.set_streaming_range(3, 0, 10, 1).await,
        Err(StreamError::BadIndex)
    );
    // A completed torrent reads straight from disk.
    let again = h.read_range(0, off, len).await.unwrap();
    assert!(again.as_ref() == want.as_slice());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_read_is_forgotten() {
    let sw = swarm().await;
    let (_s, h, _save) = sw.leech(None).await;
    let pending = tokio::time::timeout(Duration::from_millis(200), h.read_range(0, 0, 10)).await;
    assert!(pending.is_err(), "no peers: the read waits");
    // The torrent still works afterwards.
    h.add_peers(vec![sw.addr]).await;
    let got = h.read_range(0, 0, 10).await.unwrap();
    assert!(got.as_ref() == &sw.all[0].1[..10]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sequential_flag_survives_a_restart() {
    let sw = swarm().await;
    let state = tempfile::tempdir().unwrap();
    let save = tempfile::tempdir().unwrap();
    {
        let session = Session::new(cfg(false, Some(state.path()))).await.unwrap();
        let h = session
            .add_torrent(Metainfo::from_bytes(&sw.torrent).unwrap(), save.path())
            .unwrap();
        wait_state(&h, 30, |s| s.state == TorrentState::Downloading).await;
        assert!(!h.stats().sequential);
        h.set_sequential(true).await.unwrap();
        // A checkpoint writes the flag; pausing forces one.
        h.pause().await.unwrap();
        tokio::time::sleep(Duration::from_millis(800)).await;
        h.shutdown().await;
        session.shutdown().await;
    }
    let session = Session::new(cfg(false, Some(state.path()))).await.unwrap();
    let h = session
        .add_torrent(Metainfo::from_bytes(&sw.torrent).unwrap(), save.path())
        .unwrap();
    let s = wait_state(&h, 30, |s| s.state != TorrentState::Checking).await;
    assert!(s.sequential, "{s:?}");
    h.set_sequential(false).await.unwrap();
    assert!(!h.stats().sequential);
    let _ = sw.seed.stats();
}

/// A torrent of `pieces` one-block pieces, with its payload.
fn block_torrent(pieces: usize, seed: u64, name: &str) -> (Bytes, Vec<u8>) {
    let payload = Bytes::from(data(pieces * nt_core::BLOCK_SIZE as usize, seed));
    let hashes: Vec<_> = payload
        .chunks(nt_core::BLOCK_SIZE as usize)
        .flat_map(|piece| nt_hash::sha1(piece).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", payload.len() as i64)
        .with("name", name)
        .with("piece length", i64::from(nt_core::BLOCK_SIZE))
        .with("pieces", hashes);
    (payload, OwnedValue::dict().with("info", info).to_bytes())
}

/// How long the slow scripted peer takes to answer its first request.
const SLOW_REPLY: Duration = Duration::from_millis(3500);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_stream_block_is_requested_from_a_faster_peer_and_the_slow_copy_is_cancelled() {
    use nt_core::{BLOCK_SIZE, Bitfield, PieceIndex};
    use nt_wire::Message;

    let block_size = u64::from(BLOCK_SIZE);
    let (payload, torrent) = block_torrent(3, 53, "stream-rtt.bin");
    let save = tempfile::tempdir().unwrap();
    let (_session, h, meta) = ordering_leecher(&torrent, save.path()).await;
    let deadline = Deadline::now() + IO_TIMEOUT;

    h.set_streaming_range(0, 0, block_size, block_size)
        .await
        .unwrap();
    let slow_socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    h.add_peers(vec![slow_socket.local_addr().unwrap()]).await;
    let mut only_training = Bitfield::new(3);
    only_training.set(0);
    let mut slow = timeout_at(
        deadline,
        wire::Seeder::accept_with_pieces(&slow_socket, &meta, 1, &only_training),
    )
    .await
    .unwrap();
    let sample = timeout_at(deadline, slow.request()).await.unwrap().unwrap();
    assert_eq!(sample.piece, PieceIndex(0));
    // The scripted seeder holds its reply for a known time, far above the two seconds that
    // piece 2 is given below (less the queue's serialization time, which the estimate
    // excludes), and far below the 10 s sample cap.
    tokio::time::sleep(SLOW_REPLY).await;
    slow.send_block(sample, &payload, BLOCK_SIZE as usize).await;
    timeout_at(deadline, h.read_range(0, 0, block_size))
        .await
        .unwrap()
        .unwrap();

    // Connect the backup without the target so the slow peer takes it first.
    let fast_socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    h.add_peers(vec![fast_socket.local_addr().unwrap()]).await;
    let mut fast = timeout_at(
        deadline,
        wire::Seeder::accept_with_pieces(&fast_socket, &meta, 1, &only_training),
    )
    .await
    .unwrap();
    // Piece 2 is due in two seconds, well before the holder's observed response time (about
    // 3.25 s), while the backup (default estimate, 0.4 s) has a wide margin.
    let target = PieceIndex(2);
    h.set_streaming_range(0, block_size, 2 * block_size, block_size / 2)
        .await
        .unwrap();
    slow.send_message(Message::Have(target)).await;
    let held = timeout_at(deadline, slow.request()).await.unwrap().unwrap();
    assert_eq!(held.piece, target);

    fast.send_message(Message::Have(target)).await;
    let duplicate = timeout_at(deadline, fast.request()).await.unwrap().unwrap();
    assert_eq!(duplicate, held);
    fast.send_block(duplicate, &payload, BLOCK_SIZE as usize)
        .await;
    timeout_at(deadline, async {
        while let Some(message) = slow.receive().await {
            if let Message::Cancel(block) = message {
                assert_eq!(block, held);
                return;
            }
        }
        panic!("slow peer disconnected before receiving CANCEL");
    })
    .await
    .unwrap();
    let read = timeout_at(deadline, h.read_range(0, 2 * block_size, block_size))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read, payload.slice(2 * BLOCK_SIZE as usize..));
}

/// A leecher streaming pieces 1..=3 of a four-piece torrent from one scripted peer that holds
/// only piece 3 and takes one request at a time. The window starts in the middle of piece 1, so
/// piece 2 is due in four seconds and piece 3 in twelve: ample margin for every prediction.
/// Returns after the peer has been asked for piece 3, the later deadline.
struct Preemption {
    _session: Session,
    _save: tempfile::TempDir,
    handle: TorrentHandle,
    seeder: wire::Seeder,
    payload: Bytes,
    victim: nt_core::BlockRef,
    deadline: Deadline,
}

async fn preemption_setup() -> Preemption {
    use nt_core::{BLOCK_SIZE, Bitfield, PieceIndex};

    let block_size = u64::from(BLOCK_SIZE);
    let (payload, torrent) = block_torrent(4, 61, "stream-preempt.bin");
    let save = tempfile::tempdir().unwrap();
    let (session, handle, meta) = ordering_leecher(&torrent, save.path()).await;
    let deadline = Deadline::now() + IO_TIMEOUT;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    handle.add_peers(vec![listener.local_addr().unwrap()]).await;
    let mut only_last = Bitfield::new(4);
    only_last.set(3);
    let mut seeder = timeout_at(
        deadline,
        wire::Seeder::accept_with_pieces(&listener, &meta, 1, &only_last),
    )
    .await
    .unwrap();
    handle
        .set_streaming_range(
            0,
            block_size + block_size / 2,
            2 * block_size,
            block_size / 8,
        )
        .await
        .unwrap();
    let victim = timeout_at(deadline, seeder.request())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(victim.piece, PieceIndex(3));
    Preemption {
        _session: session,
        _save: save,
        handle,
        seeder,
        payload,
        victim,
        deadline,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn preempted_request_is_cancelled_before_the_replacement_is_sent() {
    use nt_core::PieceIndex;
    use nt_wire::Message;

    let mut p = preemption_setup().await;
    // The peer has a full pipeline of one; an earlier deadline appears.
    p.seeder.send_message(Message::Have(PieceIndex(2))).await;
    let mut cancelled = false;
    let replacement = timeout_at(p.deadline, async {
        loop {
            match p.seeder.receive().await.expect("leecher disconnected") {
                Message::Cancel(block) => {
                    assert_eq!(block, p.victim);
                    cancelled = true;
                }
                Message::Request(block) => return block,
                _ => {}
            }
        }
    })
    .await
    .unwrap();
    assert!(cancelled, "REQUEST for the new block preceded the CANCEL");
    assert_eq!(replacement.piece, PieceIndex(2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_that_crosses_the_cancel_is_dropped_and_the_pieces_still_verify() {
    use nt_core::{BLOCK_SIZE, PieceIndex};
    use nt_wire::Message;

    let mut p = preemption_setup().await;
    let block = BLOCK_SIZE as usize;
    p.seeder.send_message(Message::Have(PieceIndex(2))).await;
    let replacement = timeout_at(p.deadline, async {
        loop {
            if let Message::Request(block) = p.seeder.receive().await.expect("leecher gone") {
                return block;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(replacement.piece, PieceIndex(2));
    // The victim's data was already on its way when the CANCEL arrived: it comes anyway, ahead
    // of the replacement's answer.
    p.seeder.send_block(p.victim, &p.payload, block).await;
    p.seeder.send_block(replacement, &p.payload, block).await;
    // The scheduler gets the cancelled block back and asks for it again.
    let again = timeout_at(p.deadline, p.seeder.request())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(again, p.victim);
    p.seeder.send_block(again, &p.payload, block).await;

    let read = timeout_at(
        p.deadline,
        p.handle.read_range(0, 2 * block as u64, 2 * block as u64),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(read, p.payload.slice(2 * block..));
    // The crossed copy was counted as wasted, not written a second time, and the peer stays.
    wait_for_stats(&p.handle, IO_TIMEOUT, "wasted copy and two pieces", |s| {
        s.wasted_bytes >= block as u64 && s.pieces_have == 2
    })
    .await;
}
