//! Partial seeds on loopback: BEP 21 `upload_only` (handshake key and extension message) in
//! both directions, BEP 54 `lt_donthave` in both directions, and what the torrent does with
//! upload-only peers (no unchoke, redundant connections closed while finished, kept while we
//! still download).

#![allow(clippy::unwrap_used)]

use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use nt_bencode::OwnedValue as V;
use nt_core::{BlockRef, InfoHash, PieceIndex};
use nt_metainfo::Metainfo;
use nt_session::{
    DetailInclude, FilePriority, Session, SessionConfig, TorrentHandle, TorrentState, TorrentStats,
};
use nt_wire::{Decoder, ExtendedHandshake, Handshake, Message, Reserved, encode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const PIECE: usize = 32 * 1024;
const BLOCK: u32 = 16 * 1024;
const NAME: &str = "partial-test";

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

fn cfg(listen: bool) -> SessionConfig {
    SessionConfig {
        listen_addr: listen.then(|| "127.0.0.1:0".parse().unwrap()),
        enable_trackers: false,
        enable_dht: false,
        enable_pex: false,
        enable_portmap: false,
        ..SessionConfig::default()
    }
}

fn pieces_of(all: &[u8]) -> Vec<u8> {
    all.chunks(PIECE).flat_map(|c| nt_hash::sha1(c).0).collect()
}

/// A single-file torrent of 16 pieces.
fn single() -> (Vec<u8>, Vec<u8>) {
    let payload = data(PIECE * 16, 7);
    let info = V::dict()
        .with("length", payload.len() as i64)
        .with("name", NAME)
        .with("piece length", PIECE as i64)
        .with("pieces", pieces_of(&payload));
    (V::dict().with("info", info).to_bytes(), payload)
}

/// a: 100_000 bytes, b: 150_000, c: 80_000 (11 pieces; 3 is shared by a and b, 7 by b and c).
fn files() -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("a.bin", data(100_000, 1)),
        ("b.bin", data(150_000, 2)),
        ("c.bin", data(80_000, 3)),
    ]
}

fn multi(files: &[(&str, Vec<u8>)]) -> Vec<u8> {
    let all: Vec<u8> = files.iter().flat_map(|(_, d)| d.iter().copied()).collect();
    let list: Vec<V> = files
        .iter()
        .map(|(name, d)| {
            V::dict()
                .with("length", d.len() as i64)
                .with("path", vec![V::from(*name)])
        })
        .collect();
    let info = V::dict()
        .with("files", list)
        .with("name", NAME)
        .with("piece length", PIECE as i64)
        .with("pieces", pieces_of(&all));
    V::dict().with("info", info).to_bytes()
}

fn write_files(root: &Path, files: &[(&str, Vec<u8>)]) {
    let dir = root.join(NAME);
    std::fs::create_dir_all(&dir).unwrap();
    for (name, d) in files {
        std::fs::write(dir.join(name), d).unwrap();
    }
}

async fn wait_for(
    h: &TorrentHandle,
    secs: u64,
    what: &str,
    cond: impl Fn(&TorrentStats) -> bool,
) -> TorrentStats {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let s = h.stats();
        if cond(&s) {
            return s;
        }
        assert!(Instant::now() < deadline, "timed out: {what}; stats {s:?}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// A session that seeds the single-file torrent.
async fn seeder(
    torrent: &[u8],
    payload: &[u8],
) -> (Session, TorrentHandle, tempfile::TempDir, InfoHash) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(NAME), payload).unwrap();
    let session = Session::new(cfg(true)).await.unwrap();
    let meta = Metainfo::from_bytes(torrent).unwrap();
    let ih = meta.info_hash;
    let h = session.add_torrent(meta, dir.path()).unwrap();
    let st = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let s = h.stats();
            if s.state == TorrentState::Seeding {
                return s;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(st.state, TorrentState::Seeding);
    (session, h, dir, ih)
}

/// A hand-driven peer.
struct Raw {
    s: TcpStream,
    buf: BytesMut,
    dec: Decoder,
}

impl Raw {
    /// Connects, sends the BEP 3 handshake and an extended handshake that offers
    /// `lt_donthave` as 8 and `upload_only` as 9.
    async fn connect(addr: SocketAddr, ih: InfoHash, upload_only: Option<bool>) -> Self {
        let mut s = TcpStream::connect(addr).await.unwrap();
        let hs = Handshake {
            reserved: Reserved::NONE
                .with_extension_protocol(true)
                .with_fast_extension(true),
            info_hash: ih.wire_id(),
            peer_id: nt_session::generate_peer_id(),
        };
        let ext = ExtendedHandshake {
            m: vec![("lt_donthave".into(), 8), ("upload_only".into(), 9)],
            upload_only,
            ..ExtendedHandshake::default()
        };
        let mut out = BytesMut::new();
        out.extend_from_slice(&hs.to_bytes());
        encode(&ext.to_message(), &mut out);
        s.write_all(&out).await.unwrap();
        let mut me = Self {
            s,
            buf: BytesMut::new(),
            dec: Decoder::default(),
        };
        // The remote handshake.
        let deadline = Instant::now() + Duration::from_secs(10);
        while Handshake::decode(&mut me.buf).unwrap().is_none() {
            assert!(Instant::now() < deadline, "no handshake");
            me.fill(Duration::from_millis(500)).await;
        }
        me
    }

    /// Reads more bytes (false: nothing arrived in `wait`).
    async fn fill(&mut self, wait: Duration) -> bool {
        match tokio::time::timeout(wait, self.s.read_buf(&mut self.buf)).await {
            Ok(Ok(n)) => {
                assert!(n > 0, "connection closed by the torrent");
                true
            }
            Ok(Err(e)) => panic!("read: {e}"),
            Err(_) => false,
        }
    }

    async fn send(&mut self, msgs: &[Message]) {
        let mut out = BytesMut::new();
        for m in msgs {
            encode(m, &mut out);
        }
        self.s.write_all(&out).await.unwrap();
    }

    /// The next message, or `None` after `wait` without one.
    async fn next(&mut self, wait: Duration) -> Option<Message> {
        let deadline = Instant::now() + wait;
        loop {
            if let Some(m) = self.dec.decode(&mut self.buf).unwrap() {
                return Some(m);
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() || !self.fill(left).await {
                return None;
            }
        }
    }

    /// The torrent's extended handshake (other messages before it are returned in `seen`).
    async fn their_ext_handshake(&mut self) -> (ExtendedHandshake, Vec<Message>) {
        let mut seen = Vec::new();
        loop {
            let m = self
                .next(Duration::from_secs(10))
                .await
                .expect("no extended handshake");
            match m {
                Message::Extended { id: 0, payload } => {
                    return (ExtendedHandshake::decode(&payload).unwrap(), seen);
                }
                other => seen.push(other),
            }
        }
    }
}

/// `lt_donthave` as the torrent wants it (its local id from its extended handshake).
fn dont_have_msg(piece: u32) -> Message {
    Message::Extended {
        id: 3,
        payload: Bytes::copy_from_slice(&piece.to_be_bytes()),
    }
}

/// A seeder with `lt_donthave` and `upload_only` in its handshake serves pieces from `payload`.
async fn serve(raw: &mut Raw, payload: &[u8], requested: &mut HashSet<u32>, wait: Duration) {
    let deadline = Instant::now() + wait;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let Some(m) = raw.next(left).await else {
            return;
        };
        if let Message::Request(b) = m {
            requested.insert(b.piece.0);
            let at = b.piece.0 as usize * PIECE + b.offset as usize;
            raw.send(&[Message::Piece {
                piece: b.piece,
                offset: b.offset,
                data: Bytes::copy_from_slice(&payload[at..at + b.len as usize]),
            }])
            .await;
        }
    }
}

/// Receiving: `lt_donthave` takes the piece out of the peer's bitfield (no request for it,
/// lower availability and progress, no longer a seed), a later `have` brings it back, and
/// finishing the download makes the torrent send `upload_only` (extension message).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn donthave_is_honoured_and_upload_only_is_sent_on_completion() {
    let (torrent, payload) = single();
    let meta = Metainfo::from_bytes(&torrent).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(cfg(true)).await.unwrap();
    let addr = session.local_addr().unwrap();
    let h = session.add_torrent(meta.clone(), dir.path()).unwrap();
    wait_for(&h, 20, "checked", |s| s.state == TorrentState::Downloading).await;

    let mut raw = Raw::connect(addr, meta.info_hash, None).await;
    let (hs, _) = raw.their_ext_handshake().await;
    assert_eq!(hs.upload_only, None, "still downloading: {hs:?}");
    assert_eq!(hs.id_of("lt_donthave"), Some(3));
    assert_eq!(hs.id_of("upload_only"), Some(4));

    // Seed, but without piece 5.
    raw.send(&[Message::HaveAll, dont_have_msg(5), Message::Unchoke])
        .await;
    let mut requested = HashSet::new();
    serve(&mut raw, &payload, &mut requested, Duration::from_secs(3)).await;
    wait_for(&h, 10, "15 pieces", |s| s.pieces_have == 15).await;
    assert!(!requested.contains(&5), "requested the withdrawn piece");
    assert_eq!(requested.len(), 15);
    let d = h
        .detail(DetailInclude {
            peers: true,
            ..DetailInclude::default()
        })
        .await
        .unwrap();
    assert_eq!(d.peers.len(), 1);
    assert!(!d.peers[0].seed);
    assert_eq!(d.peers[0].progress_ppm, Some(15 * 1_000_000 / 16));
    assert!(!d.peers[0].upload_only);

    // The piece is back: it is requested, and the finished torrent says it only uploads.
    raw.send(&[Message::Have(PieceIndex(5))]).await;
    let mut told = None;
    let deadline = Instant::now() + Duration::from_secs(20);
    while told.is_none() {
        assert!(Instant::now() < deadline, "no upload_only message");
        let Some(m) = raw.next(Duration::from_millis(500)).await else {
            continue;
        };
        match m {
            Message::Request(b) => {
                requested.insert(b.piece.0);
                let at = b.piece.0 as usize * PIECE + b.offset as usize;
                raw.send(&[Message::Piece {
                    piece: b.piece,
                    offset: b.offset,
                    data: Bytes::copy_from_slice(&payload[at..at + b.len as usize]),
                }])
                .await;
            }
            Message::Extended { id: 9, payload } => told = Some(payload),
            _ => {}
        }
    }
    assert!(requested.contains(&5));
    assert_eq!(told.unwrap().as_ref(), [1]);
    assert_eq!(h.stats().state, TorrentState::Seeding);
}

/// Sending: a seeder announces `upload_only` in its handshake; a read that finds the data gone
/// answers with `lt_donthave` (and a reject) instead of serving garbage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seeder_announces_upload_only_and_reports_lost_data() {
    let (torrent, payload) = single();
    let (_session, _h, dir, ih) = seeder(&torrent, &payload).await;
    let addr = _session.local_addr().unwrap();

    let mut raw = Raw::connect(addr, ih, None).await;
    let (hs, _) = raw.their_ext_handshake().await;
    assert_eq!(hs.upload_only, Some(true), "{hs:?}");

    raw.send(&[Message::Interested]).await;
    loop {
        match raw.next(Duration::from_secs(10)).await.expect("no unchoke") {
            Message::Unchoke => break,
            _ => continue,
        }
    }
    // The data disappears under the seeder.
    std::fs::File::create(dir.path().join(NAME)).unwrap();
    raw.send(&[Message::Request(BlockRef {
        piece: PieceIndex(3),
        offset: 0,
        len: BLOCK,
    })])
    .await;
    let (mut told, mut rejected) = (false, false);
    let deadline = Instant::now() + Duration::from_secs(10);
    while !(told && rejected) {
        assert!(
            Instant::now() < deadline,
            "told {told}, rejected {rejected}"
        );
        match raw.next(Duration::from_millis(500)).await {
            Some(Message::Extended { id: 8, payload }) => {
                assert_eq!(payload.as_ref(), 3u32.to_be_bytes());
                told = true;
            }
            Some(Message::RejectRequest(_)) => rejected = true,
            Some(Message::Piece { .. }) => panic!("served data that is gone"),
            _ => {}
        }
    }
    // The loss is reported to the torrent, which stops with a file error naming the file.
    let t0 = Instant::now();
    loop {
        let st = _h.stats();
        if st.state == TorrentState::Error {
            let msg = st.error.clone().unwrap_or_default();
            assert!(msg.contains(NAME), "error does not name the file: {msg}");
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(30),
            "still {:?} with {} pieces",
            st.state,
            st.pieces_have
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A peer that says it only uploads gets no upload slot, even if it claims interest; the
/// extension message `upload_only` = 0 turns it back into a normal peer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn upload_only_peer_is_not_unchoked() {
    let (torrent, payload) = single();
    let (session, _h, _dir, ih) = seeder(&torrent, &payload).await;
    let addr = session.local_addr().unwrap();

    let mut raw = Raw::connect(addr, ih, Some(true)).await;
    let (hs, _) = raw.their_ext_handshake().await;
    let our_id = hs.id_of("upload_only").unwrap();
    raw.send(&[Message::Interested]).await;
    while let Some(m) = raw.next(Duration::from_secs(2)).await {
        assert!(
            !matches!(m, Message::Unchoke),
            "unchoked an upload-only peer"
        );
    }
    raw.send(&[Message::Extended {
        id: our_id,
        payload: Bytes::from_static(&[0]),
    }])
    .await;
    // The choker runs on its next turn (its own period), so give it time.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        assert!(
            Instant::now() < deadline,
            "never unchoked after upload_only=0"
        );
        if matches!(
            raw.next(Duration::from_millis(500)).await,
            Some(Message::Unchoke)
        ) {
            break;
        }
    }
}

/// Two finished torrents that each skipped a different file are partial seeds: neither is a
/// full seed, each learns from the other's `upload_only` that it wants nothing, and both close
/// the connection after the grace.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finished_partial_seeds_close_the_redundant_connection() {
    let all = files();
    let torrent = multi(&all);
    let meta = Metainfo::from_bytes(&torrent).unwrap();
    let seed_dir = tempfile::tempdir().unwrap();
    write_files(seed_dir.path(), &all);
    let seed_session = Session::new(cfg(true)).await.unwrap();
    let seed_addr = seed_session.local_addr().unwrap();
    let seed_h = seed_session
        .add_torrent(meta.clone(), seed_dir.path())
        .unwrap();
    wait_for(&seed_h, 30, "seeding", |s| s.state == TorrentState::Seeding).await;

    let (dir_a, dir_b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (sa, sb) = (
        Session::new(cfg(true)).await.unwrap(),
        Session::new(cfg(true)).await.unwrap(),
    );
    let b_addr = sb.local_addr().unwrap();
    let a = sa.add_torrent(meta.clone(), dir_a.path()).unwrap();
    let b = sb.add_torrent(meta.clone(), dir_b.path()).unwrap();
    a.set_file_priorities(vec![
        FilePriority::Normal,
        FilePriority::Skip,
        FilePriority::Normal,
    ])
    .await
    .unwrap();
    b.set_file_priorities(vec![
        FilePriority::Skip,
        FilePriority::Normal,
        FilePriority::Normal,
    ])
    .await
    .unwrap();
    // A and B meet while both still download; the seeder is added afterwards.
    a.add_peers(vec![b_addr]).await;
    wait_for(&a, 20, "A meets B", |s| s.peers >= 1).await;
    a.add_peers(vec![seed_addr]).await;
    b.add_peers(vec![seed_addr]).await;
    for h in [&a, &b] {
        let st = wait_for(h, 60, "finished", |s| s.state == TorrentState::Finished).await;
        assert!(st.pieces_have < st.pieces_total, "not a full seed: {st:?}");
    }
    // Each side is told that the other only uploads.
    let peers_only = DetailInclude {
        peers: true,
        ..DetailInclude::default()
    };
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let d = a.detail(peers_only).await.unwrap();
        if d.peers.iter().any(|p| p.addr == b_addr && p.upload_only) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "B never showed as upload-only: {:?}",
            d.peers
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for h in [&a, &b] {
        wait_for(h, 40, "redundant connections closed", |s| s.peers == 0).await;
    }
}

/// A downloading torrent keeps its connection to a finished partial seed that has pieces it
/// needs, well past the partial seed's grace period.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn downloader_keeps_an_upload_only_peer_that_has_what_it_needs() {
    let all = files();
    let torrent = multi(&all);
    let meta = Metainfo::from_bytes(&torrent).unwrap();
    let seed_dir = tempfile::tempdir().unwrap();
    write_files(seed_dir.path(), &all);
    let seed_session = Session::new(cfg(true)).await.unwrap();
    let seed_addr = seed_session.local_addr().unwrap();
    let seed_h = seed_session
        .add_torrent(meta.clone(), seed_dir.path())
        .unwrap();
    wait_for(&seed_h, 30, "seeding", |s| s.state == TorrentState::Seeding).await;

    let dir_a = tempfile::tempdir().unwrap();
    let sa = Session::new(cfg(true)).await.unwrap();
    let a_addr = sa.local_addr().unwrap();
    let a = sa.add_torrent(meta.clone(), dir_a.path()).unwrap();
    a.set_file_priorities(vec![
        FilePriority::Normal,
        FilePriority::Skip,
        FilePriority::Normal,
    ])
    .await
    .unwrap();
    a.add_peers(vec![seed_addr]).await;
    let done = wait_for(&a, 60, "A finished", |s| s.state == TorrentState::Finished).await;
    seed_h.shutdown().await;
    drop(seed_session);

    let dir_l = tempfile::tempdir().unwrap();
    let sl = Session::new(cfg(false)).await.unwrap();
    let l = sl.add_torrent(meta, dir_l.path()).unwrap();
    l.add_peers(vec![a_addr]).await;
    wait_for(&l, 30, "L got A's pieces", |s| {
        s.pieces_have >= done.pieces_have
    })
    .await;
    // Past A's grace (10 s) and L's own checks: nothing closed.
    tokio::time::sleep(Duration::from_secs(13)).await;
    assert_eq!(l.stats().peers, 1, "{:?}", l.stats());
    assert_eq!(a.stats().peers, 1, "{:?}", a.stats());
    let d = l
        .detail(DetailInclude {
            peers: true,
            ..DetailInclude::default()
        })
        .await
        .unwrap();
    assert!(d.peers[0].upload_only && !d.peers[0].seed, "{:?}", d.peers);
}
