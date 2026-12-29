//! Resume data end to end on loopback: a torrent that is stopped uncleanly (its runtime is
//! dropped, nothing is shut down: the in-process stand-in for `kill -9`) continues from its
//! last checkpoint, never trusts the record more than the disk, and ignores bad records.

#![allow(clippy::unwrap_used)]

use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use nt_bencode::OwnedValue;
use nt_core::{Bitfield, InfoHash};
use nt_metainfo::{Magnet, Metainfo};
use nt_resume::{BanMetadata, ResumeData, ResumeRecord};
use nt_session::{
    AddTorrentOptions, SaveLocation, Session, SessionConfig, TorrentHandle, TorrentState,
    TorrentStats,
};

const PIECE: usize = 32 * 1024;
/// Pieces the partial seeder has (and so the leecher gets before it stalls).
const CUT_PIECES: u32 = 24;
/// Pieces touching d.bin, which has not been created at the first checkpoint.
const UNCREATED_PIECES: u32 = 4;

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
        .with("name", "resume-test")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    OwnedValue::dict().with("info", info).to_bytes()
}

fn files() -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("a.bin", data(600_001, 1)),
        ("b.bin", data(17, 2)),
        ("c.bin", data(900_000, 3)),
        ("empty.bin", Vec::new()),
        ("d.bin", data(PIECE * 3 + 5, 4)),
    ]
}

/// The same files with everything from piece `CUT_PIECES` on zeroed: a seeder over them has
/// exactly the first `CUT_PIECES` pieces.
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
    let dir = root.join("resume-test");
    std::fs::create_dir_all(&dir).unwrap();
    for (name, d) in files {
        std::fs::write(dir.join(name), d).unwrap();
    }
}

fn assert_same(root: &Path, files: &[(&str, Vec<u8>)]) {
    for (name, d) in files {
        let got = std::fs::read(root.join("resume-test").join(name)).unwrap_or_default();
        assert!(got == *d, "{name} differs");
    }
}

fn cfg(listen: Option<SocketAddr>, state: Option<&Path>) -> SessionConfig {
    SessionConfig {
        listen_addr: listen,
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        store_buffer_bytes: 1024 * 1024,
        state_dir: state.map(Path::to_path_buf),
        checkpoint_interval: Duration::from_millis(200),
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap()
}

/// A seeder over `files` (not necessarily complete) waiting for its check.
async fn seeder(
    files: &[(&str, Vec<u8>)],
    torrent: &[u8],
) -> (Session, TorrentHandle, tempfile::TempDir, SocketAddr) {
    let dir = tempfile::tempdir().unwrap();
    write_files(dir.path(), files);
    let session = Session::new(cfg(Some("127.0.0.1:0".parse().unwrap()), None))
        .await
        .unwrap();
    let addr = session.local_addr().unwrap();
    let meta = Metainfo::from_bytes(torrent).unwrap();
    let h = session.add_torrent(meta, dir.path()).unwrap();
    wait_state(&h, 30, |s| s.state != TorrentState::Checking).await;
    (session, h, dir, addr)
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

fn resume_dir(state: &Path) -> PathBuf {
    state.join("resume")
}

fn read_record(state: &Path, ih: InfoHash) -> Option<ResumeRecord> {
    nt_resume::load_record(&resume_dir(state), ih)
        .ok()
        .flatten()
}

/// Waits until a record with exactly `pieces` pieces is on disk.
async fn wait_record(state: &Path, ih: InfoHash, pieces: u32) -> ResumeData {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(r) = read_record(state, ih)
            && r.data.have.count_ones() == pieces
        {
            return r.data;
        }
        assert!(Instant::now() < deadline, "no record with {pieces} pieces");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn added_at_survives_the_first_check_and_resume() {
    let payload = vec![("seed.bin", b"seed payload".to_vec())];
    let meta = Metainfo::from_bytes(&make_torrent(&payload)).unwrap();
    let save = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    write_files(save.path(), &payload);
    let config = cfg(None, Some(state.path()));
    let added_at = Some(1_700_000_000);

    let session = Session::new(config.clone()).await.unwrap();
    let options = AddTorrentOptions {
        added_at,
        ..AddTorrentOptions::default()
    };
    let (start, ready) = tokio::sync::oneshot::channel();
    let mut handle = session
        .add_shared_torrent_gated(Arc::new(meta.clone()), save.path(), options, ready)
        .await
        .unwrap();
    let queued = handle.stats();
    assert!(queued.queued);
    assert_eq!(queued.added_at, added_at);
    let (ack, registered) = tokio::sync::oneshot::channel();
    start.send(ack).unwrap();
    registered.await.unwrap();
    assert_eq!(handle.wait_active_seeding().await.added_at, added_at);
    session.shutdown().await;
    let record = read_record(state.path(), meta.info_hash).unwrap();
    assert_eq!(record.data.stats.added_at, added_at);

    let session = Session::new(config.clone()).await.unwrap();
    let magnet =
        Magnet::parse(&format!("magnet:?xt=urn:btih:{}", meta.info_hash.wire_id())).unwrap();
    let mut handle = session.add_magnet(magnet, save.path()).unwrap();
    let fetching = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let stats = handle.stats();
            if stats.added_at.is_some() {
                break stats;
            }
            assert!(handle.changed().await);
        }
    })
    .await
    .unwrap();
    assert_eq!(fetching.state, TorrentState::FetchingMetadata);
    assert_eq!(fetching.added_at, added_at);
    session.shutdown().await;

    let session = Session::new(config).await.unwrap();
    let mut handle = session.add_torrent_async(meta, save.path()).await.unwrap();
    assert_eq!(handle.stats().added_at, added_at);
    assert_eq!(handle.wait_active_seeding().await.added_at, added_at);
    session.shutdown().await;
}

#[tokio::test]
async fn legacy_resume_fills_missing_added_at_when_the_check_finishes() {
    let payload = vec![("seed.bin", b"seed payload".to_vec())];
    let meta = Arc::new(Metainfo::from_bytes(&make_torrent(&payload)).unwrap());
    let save = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    write_files(save.path(), &payload);
    let dir = resume_dir(state.path());
    std::fs::create_dir(&dir).unwrap();
    let mut record = ResumeData::new(
        meta.info_hash,
        std::path::absolute(save.path()).unwrap(),
        Bitfield::new(meta.num_pieces()),
        Vec::new(),
    );
    record.save_volume = Some(
        nt_session::capture_save_location(save.path(), None)
            .unwrap()
            .0,
    );
    nt_resume::write_atomic(&dir, meta.info_hash, &record.encode()).unwrap();

    let session = Session::new(cfg(None, Some(state.path()))).await.unwrap();
    let (start, ready) = tokio::sync::oneshot::channel();
    let mut handle = session
        .add_shared_torrent_gated(meta, save.path(), AddTorrentOptions::default(), ready)
        .await
        .unwrap();
    assert_eq!(handle.stats().added_at, None);
    let (ack, registered) = tokio::sync::oneshot::channel();
    start.send(ack).unwrap();
    registered.await.unwrap();
    assert!(handle.wait_active_seeding().await.added_at.is_some());
    session.shutdown().await;
}

#[tokio::test]
async fn zero_traffic_seed_restores_elapsed_time_after_clean_shutdown_before_goal() {
    let payload = vec![("seed.bin", b"seed payload".to_vec())];
    let meta = Metainfo::from_bytes(&make_torrent(&payload)).unwrap();
    let save = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    write_files(save.path(), &payload);
    let goal = Duration::from_secs(60);
    let config = SessionConfig {
        checkpoint_interval: Duration::from_secs(30),
        seed_time_limit: Some(goal),
        ..cfg(None, Some(state.path()))
    };
    let session = Session::new(config.clone()).await.unwrap();
    let mut handle = session.add_torrent(meta.clone(), save.path()).unwrap();
    assert!(handle.wait_active_seeding().await.is_active_seeding());
    let first = wait_record(state.path(), meta.info_hash, meta.num_pieces()).await;
    let before = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let at = tokio::time::Instant::now().into_std();
            let (_, elapsed) = handle.transfer_seconds_at(at);
            if elapsed >= first.stats.seeding_secs + 2 {
                break elapsed;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(handle.stats().uploaded + handle.stats().downloaded, 0);
    // The initial queue grant may write another checkpoint. The latest one must still
    // lag the in-memory clock, so restoring `before` requires the shutdown checkpoint.
    let checkpoint = read_record(state.path(), meta.info_hash).unwrap();
    assert!(checkpoint.data.stats.seeding_secs < before);
    assert!(before < goal.as_secs());

    session.shutdown().await;
    let session = Session::new(config).await.unwrap();
    let mut handle = session.add_torrent(meta, save.path()).unwrap();
    let restored = handle.wait_active_seeding().await;
    assert!(restored.is_active_seeding(), "{restored:?}");
    assert!(restored.seeding_secs >= before, "{restored:?}");
    assert!(restored.seeding_secs < goal.as_secs());
    session.shutdown().await;
}

/// How a first run ends.
#[derive(Clone, Copy, PartialEq)]
enum Ending {
    /// The runtime is dropped: no shutdown, no final record (like `kill -9`).
    Killed,
    /// `TorrentHandle::shutdown`.
    Clean,
}

#[derive(Clone, Copy, PartialEq)]
enum Via {
    Torrent,
    Magnet,
}

struct Fixture {
    files: Vec<(&'static str, Vec<u8>)>,
    torrent: Vec<u8>,
    meta: Metainfo,
    save: tempfile::TempDir,
    state: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let files = files();
        let torrent = make_torrent(&files);
        let meta = Metainfo::from_bytes(&torrent).unwrap();
        Self {
            files,
            torrent,
            meta,
            save: tempfile::tempdir().unwrap(),
            state: tempfile::tempdir().unwrap(),
        }
    }

    fn ih(&self) -> InfoHash {
        self.meta.info_hash
    }

    fn magnet(&self, peers: Vec<SocketAddr>) -> Magnet {
        Magnet {
            info_hash: self.meta.info_hash,
            display_name: None,
            trackers: Vec::new(),
            web_seeds: Vec::new(),
            peers,
            select_only: Vec::new(),
        }
    }

    /// First run: download the `CUT_PIECES` pieces a partial seeder has, wait for the record
    /// that names all of them, then stop the way `ending` says.
    fn first_run(&self, via: Via, ending: Ending) {
        let rt = runtime();
        rt.block_on(async {
            let (_seed, _sh, _sdir, addr) = seeder(&partial(&self.files), &self.torrent).await;
            let leech = Session::new(cfg(None, Some(self.state.path())))
                .await
                .unwrap();
            let h = match via {
                Via::Torrent => {
                    let h = leech
                        .add_torrent(self.meta.clone(), self.save.path())
                        .unwrap();
                    h.add_peers(vec![addr]).await;
                    h
                }
                Via::Magnet => leech
                    .add_magnet(self.magnet(vec![addr]), self.save.path())
                    .unwrap(),
            };
            wait_state(&h, 30, |s| {
                s.pieces_have == CUT_PIECES
                    && self.save.path().join("resume-test/a.bin").exists()
                    && self.save.path().join("resume-test/b.bin").exists()
            })
            .await;
            let rec = wait_record(self.state.path(), self.ih(), CUT_PIECES).await;
            // Every piece the record names is really on disk.
            let all: Vec<u8> = self.files.iter().flat_map(|(_, d)| d.clone()).collect();
            for p in rec.have.iter_ones() {
                let start = p as usize * PIECE;
                let piece = &all[start..(start + PIECE).min(all.len())];
                let on_disk = read_range(self.save.path(), &self.files, start, piece.len());
                assert_eq!(on_disk, piece, "recorded piece {p} is not on disk");
            }
            if ending == Ending::Clean {
                h.shutdown().await;
            }
        });
        drop(rt); // tasks are cancelled where they stand
    }
}

fn read_range(root: &Path, files: &[(&str, Vec<u8>)], start: usize, len: usize) -> Vec<u8> {
    let mut out = Vec::new();
    let mut pos = 0;
    for (name, d) in files {
        let (a, b) = (pos, pos + d.len());
        pos = b;
        if b <= start || a >= start + len {
            continue;
        }
        let got = std::fs::read(root.join("resume-test").join(name))
            .or_else(|_| std::fs::read(root.join("resume-test").join(format!("{name}.part"))))
            .unwrap();
        let from = start.saturating_sub(a);
        let to = (start + len - a).min(d.len());
        out.extend_from_slice(&got[from..to]);
    }
    out
}

/// Second run: start with the full seeder available only after `check` looked at the stats
/// (the check ends before the seeder is added), then finish the download.
async fn second_run(fx: &Fixture, check: impl FnMut(&TorrentStats)) -> TorrentStats {
    second_run_with_location(fx, SaveLocation::Unspecified, check).await
}

async fn second_run_with_location(
    fx: &Fixture,
    save_location: SaveLocation,
    mut check: impl FnMut(&TorrentStats),
) -> TorrentStats {
    let (_seed, _sh, _sdir, addr) = seeder(&fx.files, &fx.torrent).await;
    let leech = Session::new(cfg(None, Some(fx.state.path())))
        .await
        .unwrap();
    let mut h = leech
        .add_torrent_with_options(
            fx.meta.clone(),
            fx.save.path(),
            AddTorrentOptions {
                save_location,
                ..Default::default()
            },
        )
        .unwrap();
    let after_check = wait_state(&h, 30, |s| s.state != TorrentState::Checking).await;
    check(&after_check);
    h.add_peers(vec![addr]).await;
    let st = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
        .await
        .expect("download timed out");
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    assert_eq!(st.hash_failures, 0);
    h.shutdown().await;
    st
}

fn total_pieces(fx: &Fixture) -> u32 {
    fx.meta.num_pieces()
}

#[test]
fn killed_download_resumes_without_refetching_recorded_pieces() {
    let fx = Fixture::new();
    fx.first_run(Via::Torrent, Ending::Killed);
    let rt = runtime();
    let total = total_pieces(&fx);
    let st = rt.block_on(second_run(&fx, |s| {
        assert_eq!(s.pieces_resumed, CUT_PIECES, "{s:?}");
        assert_eq!(s.pieces_have, CUT_PIECES, "{s:?}");
        // Only the absent d.bin is checked; the recorded partial payload is reused.
        assert_eq!(s.pieces_rechecked, UNCREATED_PIECES, "{s:?}");
    }));
    let remaining = u64::from(total - CUT_PIECES) * PIECE as u64;
    assert!(
        st.downloaded <= remaining + 6 * PIECE as u64,
        "re-downloaded recorded pieces: {} of at most {remaining}",
        st.downloaded
    );
    assert_same(fx.save.path(), &fx.files);
}

#[test]
fn clean_shutdown_resumes_too() {
    let fx = Fixture::new();
    fx.first_run(Via::Torrent, Ending::Clean);
    let rt = runtime();
    let st = rt.block_on(second_run(&fx, |s| {
        assert_eq!(s.pieces_resumed, CUT_PIECES, "{s:?}");
        assert_eq!(s.pieces_rechecked, UNCREATED_PIECES, "{s:?}");
    }));
    assert!(st.downloaded < u64::from(total_pieces(&fx)) * PIECE as u64);
    assert_same(fx.save.path(), &fx.files);
}

#[test]
fn changed_file_is_rechecked_and_a_bad_recorded_piece_is_dropped() {
    let fx = Fixture::new();
    fx.first_run(Via::Torrent, Ending::Killed);
    // Flip a byte inside recorded piece 21 (c.bin) and make the file look modified.
    let c = fx.save.path().join("resume-test").join("c.bin.part");
    let mut bytes = std::fs::read(&c).unwrap();
    bytes[100_000] ^= 0xff;
    std::fs::write(&c, &bytes).unwrap();
    let f = std::fs::OpenOptions::new().write(true).open(&c).unwrap();
    f.set_modified(SystemTime::now() + Duration::from_secs(5))
        .unwrap();
    drop(f);

    let rt = runtime();
    let st = rt.block_on(second_run(&fx, |s| {
        // a.bin's pieces before c.bin are trusted, everything touching c.bin was read again
        // and only the damaged piece failed.
        assert_eq!(s.pieces_have, CUT_PIECES - 1, "{s:?}");
        assert!(
            s.pieces_resumed > 0 && s.pieces_resumed < CUT_PIECES - 1,
            "{s:?}"
        );
        assert!(s.pieces_rechecked >= 28, "{s:?}");
    }));
    assert!(st.downloaded < u64::from(total_pieces(&fx)) * PIECE as u64);
    assert_same(fx.save.path(), &fx.files);
}

#[test]
fn resized_file_is_rechecked() {
    let fx = Fixture::new();
    fx.first_run(Via::Torrent, Ending::Killed);
    // a.bin grows by a byte: its size no longer matches the record.
    let a = fx.save.path().join("resume-test").join("a.bin");
    let mut bytes = std::fs::read(&a).unwrap();
    let exact = bytes.len() as u64;
    bytes.push(0);
    std::fs::write(&a, &bytes).unwrap();
    let rt = runtime();
    rt.block_on(second_run(&fx, |s| {
        // An over-long file stays readable for the recheck, but a torrent only seeds with
        // exact lengths: cut the extra byte before the download finishes.
        std::fs::OpenOptions::new()
            .write(true)
            .open(&a)
            .unwrap()
            .set_len(exact)
            .unwrap();
        // Pieces 0..=18 touch a.bin; the data there is still good (the extra byte is past
        // the end), so the recheck finds them again.
        assert_eq!(s.pieces_have, CUT_PIECES, "{s:?}");
        assert!(s.pieces_rechecked >= 19, "{s:?}");
        // The unchanged c.bin.part retains its recorded pieces after the shared boundary.
        assert_eq!(s.pieces_resumed, CUT_PIECES - 19, "{s:?}");
    }));
}

type Damage = fn(&Fixture);

fn corrupt_cases() -> Vec<(&'static str, Damage)> {
    fn flip(fx: &Fixture) {
        let p = record_path(fx);
        let mut b = std::fs::read(&p).unwrap();
        let mid = b.len() / 2;
        b[mid] ^= 0x55;
        std::fs::write(&p, b).unwrap();
    }
    fn truncate(fx: &Fixture) {
        let p = record_path(fx);
        let b = std::fs::read(&p).unwrap();
        std::fs::write(&p, &b[..b.len() / 2]).unwrap();
    }
    fn garbage(fx: &Fixture) {
        std::fs::write(record_path(fx), b"not a resume record at all").unwrap();
    }
    fn foreign(fx: &Fixture) {
        // A valid record of another torrent, stored under this torrent's name.
        let other = InfoHash::V1(nt_core::Id20([9; 20]));
        let d = ResumeData::new(
            other,
            nt_session_path(fx),
            Bitfield::full(fx.meta.num_pieces()),
            Vec::new(),
        );
        let dir = resume_dir(fx.state.path());
        nt_resume::write_atomic(&dir, fx.ih(), &d.encode()).unwrap();
    }
    fn other_pieces(fx: &Fixture) {
        // This torrent's record, but for a different piece count.
        let mut d = ResumeData::new(fx.ih(), nt_session_path(fx), Bitfield::full(3), Vec::new());
        d.save_volume = read_record(fx.state.path(), fx.ih())
            .unwrap()
            .data
            .save_volume;
        nt_resume::write_atomic(&resume_dir(fx.state.path()), fx.ih(), &d.encode()).unwrap();
    }
    vec![
        ("flipped byte", flip),
        ("truncated", truncate),
        ("garbage", garbage),
        ("another torrent's record", foreign),
        ("wrong piece count", other_pieces),
    ]
}

fn nt_session_path(fx: &Fixture) -> PathBuf {
    std::path::absolute(fx.save.path()).unwrap()
}

fn record_path(fx: &Fixture) -> PathBuf {
    let dir = resume_dir(fx.state.path());
    let mut found: Vec<PathBuf> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "resume"))
        .collect();
    assert_eq!(found.len(), 1);
    found.pop().unwrap()
}

#[test]
fn unusable_records_fall_back_to_the_full_check() {
    for (what, damage) in corrupt_cases() {
        let fx = Fixture::new();
        fx.first_run(Via::Torrent, Ending::Killed);
        let location = SaveLocation::Library {
            volume: read_record(fx.state.path(), fx.ih())
                .unwrap()
                .data
                .save_volume,
            create_missing: false,
        };
        damage(&fx);
        let total = total_pieces(&fx);
        let rt = runtime();
        rt.block_on(second_run_with_location(&fx, location, |s| {
            assert_eq!(s.pieces_resumed, 0, "{what}: {s:?}");
            assert_eq!(s.pieces_rechecked, total, "{what}: {s:?}");
            // The data itself is fine, so the full check finds the pieces.
            assert_eq!(s.pieces_have, CUT_PIECES, "{what}: {s:?}");
        }));
        assert_same(fx.save.path(), &fx.files);
    }
}

#[test]
fn record_for_another_save_path_is_ignored() {
    let fx = Fixture::new();
    fx.first_run(Via::Torrent, Ending::Killed);
    // The same data in another directory: file sizes and mtimes could even match (copy with
    // preserved times), but the record belongs to the first location.
    let moved = tempfile::tempdir().unwrap();
    let src = fx.save.path().join("resume-test");
    let dst = moved.path().join("resume-test");
    std::fs::create_dir_all(&dst).unwrap();
    for e in std::fs::read_dir(&src).unwrap() {
        let e = e.unwrap();
        std::fs::copy(e.path(), dst.join(e.file_name())).unwrap();
    }
    let rt = runtime();
    rt.block_on(async {
        let leech = Session::new(cfg(None, Some(fx.state.path())))
            .await
            .unwrap();
        let h = leech.add_torrent(fx.meta.clone(), moved.path()).unwrap();
        let s = wait_state(&h, 30, |s| s.state != TorrentState::Checking).await;
        assert_eq!(s.pieces_resumed, 0);
        assert_eq!(s.pieces_rechecked, fx.meta.num_pieces());
        assert_eq!(s.pieces_have, CUT_PIECES);
    });
}

#[test]
fn magnet_resumes_without_fetching_metadata_again() {
    let fx = Fixture::new();
    fx.first_run(Via::Magnet, Ending::Killed);
    assert!(
        std::fs::read_dir(resume_dir(fx.state.path()))
            .unwrap()
            .any(|e| e.unwrap().path().extension().is_some_and(|e| e == "info")),
        "the info dictionary was not saved"
    );
    let rt = runtime();
    rt.block_on(async {
        let (_seed, _sh, _sdir, addr) = seeder(&fx.files, &fx.torrent).await;
        let leech = Session::new(cfg(None, Some(fx.state.path())))
            .await
            .unwrap();
        // No peers at all: the metadata can only come from the state dir.
        let mut h = leech
            .add_magnet(fx.magnet(Vec::new()), fx.save.path())
            .unwrap();
        let meta = tokio::time::timeout(Duration::from_secs(20), h.wait_metadata())
            .await
            .expect("metadata was fetched again instead of read from the state dir")
            .unwrap();
        assert_eq!(meta.info_hash, fx.meta.info_hash);
        let s = wait_state(&h, 30, |s| s.state == TorrentState::Downloading).await;
        assert_eq!(s.pieces_resumed, CUT_PIECES, "{s:?}");
        assert_eq!(s.pieces_have, CUT_PIECES, "{s:?}");
        h.add_peers(vec![addr]).await;
        let st = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
            .await
            .expect("download timed out");
        assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
        assert!(
            st.downloaded
                <= u64::from(fx.meta.num_pieces() - CUT_PIECES) * PIECE as u64 + 6 * PIECE as u64,
            "{st:?}"
        );
        h.shutdown().await;
    });
    assert_same(fx.save.path(), &fx.files);
}

#[test]
fn saved_metadata_for_another_torrent_is_not_used() {
    let fx = Fixture::new();
    fx.first_run(Via::Magnet, Ending::Killed);
    let info = std::fs::read_dir(resume_dir(fx.state.path()))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|e| e == "info"))
        .unwrap();
    std::fs::write(&info, b"d4:name3:fooe").unwrap();
    let rt = runtime();
    rt.block_on(async {
        let leech = Session::new(cfg(None, Some(fx.state.path())))
            .await
            .unwrap();
        let h = leech
            .add_magnet(fx.magnet(Vec::new()), fx.save.path())
            .unwrap();
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(h.metainfo().is_none());
        assert_eq!(h.stats().state, TorrentState::FetchingMetadata);
    });
}

#[test]
fn bans_are_restored_and_persisted() {
    let fx = Fixture::new();
    let banned: IpAddr = "203.0.113.9".parse().unwrap();
    let fine: IpAddr = "203.0.113.10".parse().unwrap();
    // A record written by an earlier run: nothing downloaded, one banned address.
    let dir = resume_dir(fx.state.path());
    std::fs::create_dir_all(&dir).unwrap();
    let mut d = ResumeData::new(
        fx.ih(),
        nt_session_path(&fx),
        Bitfield::new(fx.meta.num_pieces()),
        Vec::new(),
    );
    // An empty saved torrent needs a volume pin to recover without payload evidence.
    let root = nt_storage::bound::SaveDirectory::open(fx.save.path()).unwrap();
    let volume = nt_session::save_volume(&root, fx.save.path()).unwrap();
    d.save_volume = Some(volume);
    // The file list of the record must match the torrent's.
    d.files = vec![nt_resume::FileState::default(); fx.meta.files.len()];
    d.banned_peers = vec![banned];
    let record = ResumeRecord {
        data: d,
        ban_metadata: [(
            banned,
            BanMetadata {
                reason: Some(1),
                timestamp: Some(1_700_000_000),
            },
        )]
        .into(),
    };
    nt_resume::write_atomic(&dir, fx.ih(), &record.encode().unwrap()).unwrap();

    let rt = runtime();
    rt.block_on(async {
        let leech = Session::new(cfg(None, Some(fx.state.path())))
            .await
            .unwrap();
        let h = leech.add_torrent(fx.meta.clone(), fx.save.path()).unwrap();
        wait_state(&h, 30, |s| s.state == TorrentState::Downloading).await;
        h.add_peers(vec![SocketAddr::new(banned, 6881)]).await;
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let s = h.stats();
        assert_eq!(
            s.connecting + s.candidates,
            0,
            "a banned address was queued or dialled: {s:?}"
        );
        h.add_peers(vec![SocketAddr::new(fine, 6881)]).await;
        let s = wait_state(&h, 10, |s| s.connecting + s.candidates > 0).await;
        assert!(s.connecting + s.candidates > 0);
        h.shutdown().await;
    });
    // The ban (with its metadata) survives the clean stop's record.
    let r = read_record(fx.state.path(), fx.ih()).unwrap();
    assert_eq!(r.data.banned_peers, vec![banned]);
    assert_eq!(
        r.ban_metadata.get(&banned),
        Some(&BanMetadata {
            reason: Some(1),
            timestamp: Some(1_700_000_000)
        })
    );
}

#[test]
fn no_state_dir_means_no_files_and_a_full_check() {
    let fx = Fixture::new();
    let rt = runtime();
    rt.block_on(async {
        let (_seed, _sh, _sdir, addr) = seeder(&fx.files, &fx.torrent).await;
        let leech = Session::new(cfg(None, None)).await.unwrap();
        let mut h = leech.add_torrent(fx.meta.clone(), fx.save.path()).unwrap();
        h.add_peers(vec![addr]).await;
        let st = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
            .await
            .unwrap();
        assert_eq!(st.pieces_resumed, 0);
        // Nothing is trusted. The save directory is empty, so whether the check reads every
        // piece or finds nothing on disk first and skips the reads (a race between the queue
        // slot and the empty-storage probe) is not what this test is about.
        assert!(
            [0, fx.meta.num_pieces()].contains(&st.pieces_rechecked),
            "{}",
            st.pieces_rechecked
        );
        h.shutdown().await;
    });
    assert!(std::fs::read_dir(fx.state.path()).unwrap().next().is_none());
}

/// The save root is swapped (renamed, and a directory with same-length different files put at
/// the old path) after the torrent started. The checkpoint must describe the files the torrent
/// really wrote (through its bound handles), not the decoys at the old path, so the next start
/// trusts nothing there and checks the data again.
#[cfg(unix)]
#[test]
fn swapped_save_root_is_not_trusted_on_restart() {
    let fx = Fixture::new();
    let holder = tempfile::tempdir().unwrap();
    let rt = runtime();
    rt.block_on(async {
        let (_seed, _sh, _sdir, addr) = seeder(&partial(&fx.files), &fx.torrent).await;
        let leech = Session::new(cfg(None, Some(fx.state.path())))
            .await
            .unwrap();
        let h = leech.add_torrent(fx.meta.clone(), fx.save.path()).unwrap();
        wait_state(&h, 30, |s| s.state != TorrentState::Checking).await;
        // Swap the root: the torrent keeps writing into the renamed directory.
        let moved = holder.path().join("moved");
        std::fs::rename(fx.save.path(), &moved).unwrap();
        let decoys: Vec<_> = fx
            .files
            .iter()
            .map(|(n, d)| (*n, vec![0u8; d.len()]))
            .collect();
        write_files(fx.save.path(), &decoys);
        h.add_peers(vec![addr]).await;
        wait_state(&h, 30, |s| s.pieces_have == CUT_PIECES).await;
        wait_record(fx.state.path(), fx.ih(), CUT_PIECES).await;
        // The real data went to the renamed directory.
        let all: Vec<u8> = fx.files.iter().flat_map(|(_, d)| d.clone()).collect();
        let on_disk = read_range(&moved, &fx.files, 0, CUT_PIECES as usize * PIECE);
        assert_eq!(on_disk, all[..CUT_PIECES as usize * PIECE]);
    });
    drop(rt); // killed
    let rt = runtime();
    rt.block_on(second_run(&fx, |s| {
        assert_eq!(s.pieces_resumed, 0, "{s:?}");
        assert_eq!(s.pieces_have, 0, "{s:?}");
        assert!(s.pieces_rechecked > 0, "{s:?}");
    }));
    assert_same(fx.save.path(), &fx.files);
}
