//! File selection on loopback: skipped files are not created, boundary pieces are kept in
//! the parts store and merged when the file is wanted, priorities survive a restart, BEP 53
//! `so=` selects on magnet add, and the ordering follows the priorities.

#![allow(clippy::unwrap_used)]

mod common;

use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, Instant};

use common::{IO_TIMEOUT, wait_for_stats};
use nt_bencode::OwnedValue;
use nt_metainfo::{Magnet, Metainfo};
use nt_session::{
    AddTorrentOptions, FilePriority, FilePriorityError, Session, SessionConfig, TorrentHandle,
    TorrentState, TorrentStats,
};

use FilePriority::{High, Low, Normal, Skip};

const PIECE: usize = 32 * 1024;
const NAME: &str = "select-test";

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

/// a: 100_000 bytes (ends inside piece 3), b: 150_000 (pieces 4-6 lie wholly inside it; pieces
/// 3 and 7 are shared with a and c), c: 80_000. 330_000 bytes, 11 pieces.
fn files(seed: u64) -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("a.bin", data(100_000, seed)),
        ("b.bin", data(150_000, seed + 1)),
        ("c.bin", data(80_000, seed + 2)),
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

fn assert_file(root: &Path, name: &str, want: &[u8]) {
    let got = std::fs::read(root.join(NAME).join(name)).unwrap_or_default();
    assert!(got == want, "{name} differs");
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
        queue: nt_session::queue::QueueConfig::unlimited(),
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

async fn seeder(
    files: &[(&str, Vec<u8>)],
    torrent: &[u8],
) -> (Session, TorrentHandle, tempfile::TempDir, SocketAddr) {
    let dir = tempfile::tempdir().unwrap();
    write_files(dir.path(), files);
    let (session, h, addr) = seed_existing(torrent, dir.path()).await;
    (session, h, dir, addr)
}

async fn seed_existing(torrent: &[u8], root: &Path) -> (Session, TorrentHandle, SocketAddr) {
    let session = Session::new(cfg(true, None)).await.unwrap();
    let addr = session.local_addr().unwrap();
    let h = session
        .add_torrent(Metainfo::from_bytes(torrent).unwrap(), root)
        .unwrap();
    wait_for_stats(&h, IO_TIMEOUT, "seeder check", |s| {
        s.state != TorrentState::Checking
    })
    .await;
    (session, h, addr)
}

fn parts_files(state: &Path) -> Vec<std::path::PathBuf> {
    std::fs::read_dir(state.join("parts"))
        .map(|d| d.map(|e| e.unwrap().path()).collect())
        .unwrap_or_default()
}

/// Skip the middle file: it is never created, everything else arrives byte for byte, the
/// state is `Finished`; then want it again: the file is downloaded and the bytes of the
/// boundary pieces (kept aside, not downloaded again) are merged into it.
async fn skip_then_unskip(with_state_dir: bool) {
    let all = files(1);
    let torrent = make_torrent(&all);
    let (_s, seed_h, seed_dir, addr) = seeder(&all, &torrent).await;

    let save = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let leech = Session::new(cfg(false, with_state_dir.then(|| state.path())))
        .await
        .unwrap();
    let mut h = leech
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
        .unwrap();
    h.set_file_priorities(vec![Normal, Skip, Normal])
        .await
        .unwrap();
    h.add_peers(vec![addr]).await;
    let done = tokio::time::timeout(IO_TIMEOUT, h.wait_complete())
        .await
        .unwrap_or_else(|_| panic!("selected download timed out: {:?}", h.stats()));
    assert_eq!(done.state, TorrentState::Finished, "{done:?}");
    assert!(done.durable && done.is_durable_finished());
    assert!(!done.is_durable_complete(), "{done:?}");
    assert_eq!(done.pieces_remaining, 0);
    // Pieces 4..=6 lie wholly inside b.bin and are not fetched; the shared ones 3 and 7 are.
    assert_eq!(done.pieces_have, done.pieces_total - 3, "{done:?}");
    assert_eq!(done.wanted_bytes, done.total_bytes - 3 * PIECE as u64);
    assert_eq!(done.wanted_verified_bytes, done.wanted_bytes);
    assert_eq!(done.hash_failures, 0);
    assert_file(save.path(), "a.bin", &all[0].1);
    assert_file(save.path(), "c.bin", &all[2].1);
    assert!(
        !save.path().join(NAME).join("b.bin").exists(),
        "a skipped file must not be created"
    );
    if with_state_dir {
        let parts = parts_files(state.path());
        assert_eq!(parts.len(), 2, "{parts:?}");
        assert!(
            parts
                .iter()
                .any(|p| p.extension().is_some_and(|e| e == "parts")
                    && std::fs::metadata(p).unwrap().len() > 0)
        );
    }
    let seeded = wait_for_stats(&seed_h, IO_TIMEOUT, "seeder upload accounting", |s| {
        s.uploaded >= done.downloaded
    })
    .await
    .uploaded;
    assert!(
        seeded < 250_000,
        "the skipped file is not downloaded: {seeded}"
    );

    // Finished torrents may close the original seed as redundant during the disk checks.
    // Serve from a fresh address for the unskipped phase, with only one active source.
    tokio::time::timeout(IO_TIMEOUT, seed_h.shutdown())
        .await
        .expect("original seeder did not shut down");
    let (_second, _second_h, second_addr) = seed_existing(&torrent, seed_dir.path()).await;
    h.set_file_priority(1, Normal).await.unwrap();
    h.add_peers(vec![second_addr]).await;
    let st = tokio::time::timeout(IO_TIMEOUT, h.wait_complete())
        .await
        .unwrap_or_else(|_| panic!("unskipped download timed out: {:?}", h.stats()));
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    assert!(st.durable);
    assert_eq!(st.pieces_have, st.pieces_total);
    assert_eq!(st.wanted_bytes, st.total_bytes);
    assert_eq!(st.wanted_verified_bytes, st.wanted_bytes);
    assert_eq!(st.hash_failures, 0, "{st:?}");
    for (name, d) in &all {
        assert_file(save.path(), name, d);
    }
    // Three interior pieces were still missing; the two boundary pieces were not requested again.
    assert!(
        st.downloaded <= done.downloaded + 3 * PIECE as u64,
        "{st:?}"
    );
    if with_state_dir {
        assert!(parts_files(state.path()).is_empty());
    }
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn skipped_file_is_not_created_and_unskip_merges_the_boundaries() {
    skip_then_unskip(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn skipped_file_without_a_state_dir_keeps_its_boundaries_in_memory() {
    skip_then_unskip(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unskip_rechecks_changed_sidecar_bytes_without_resuming_a_paused_torrent() {
    let all = files(40);
    let torrent = make_torrent(&all);
    let meta = Metainfo::from_bytes(&torrent).unwrap();
    let (_seed_session, seed, _seed_dir, addr) = seeder(&all, &torrent).await;
    let save = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let leech = Session::new(cfg(false, Some(state.path()))).await.unwrap();
    let mut h = leech.add_torrent(meta.clone(), save.path()).unwrap();
    h.set_file_priorities(vec![Normal, Skip, Normal])
        .await
        .unwrap();
    h.add_peers(vec![addr]).await;
    let done = tokio::time::timeout(IO_TIMEOUT, h.wait_complete())
        .await
        .unwrap();
    assert_eq!(done.state, TorrentState::Finished);
    assert!(done.durable);

    h.pause().await.unwrap();
    wait_state(&h, 10, |s| s.state == TorrentState::Paused && s.peers == 0).await;
    seed.shutdown().await;
    let before = h.stats();

    // Piece 3 starts in a.bin and continues at offset zero of b.bin. Flip that sidecar byte
    // without changing the file length: exact reads succeed, so only a hash recheck can find it.
    let stem = meta.info_hash.wire_id().to_string();
    let index = std::fs::read(state.path().join("parts").join(format!("{stem}.idx"))).unwrap();
    let slot = index
        .as_chunks::<4>()
        .0
        .iter()
        .position(|entry| u32::from_le_bytes(*entry) == 3)
        .expect("piece 3 has a sidecar slot");
    let data_path = state.path().join("parts").join(format!("{stem}.parts"));
    let mut bytes = std::fs::read(&data_path).unwrap();
    let offset = slot * PIECE + (100_000 - 3 * PIECE);
    bytes[offset] ^= 0xff;
    std::fs::write(&data_path, bytes).unwrap();

    h.set_file_priority(1, Normal).await.unwrap();
    let st = wait_state(&h, 30, |s| {
        s.state == TorrentState::Paused
            && s.pieces_rechecked == s.pieces_total
            && s.pieces_have == done.pieces_have - 1
    })
    .await;
    assert_eq!(st.downloaded, before.downloaded);
    assert_eq!(st.peers, 0);
    assert!(!st.durable);
    assert_eq!(
        std::fs::read(save.path().join(NAME).join("b.bin.part")).unwrap()[0],
        all[1].1[0] ^ 0xff,
        "the test must merge the damaged byte before rehashing it"
    );
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bad_requests_are_refused() {
    let all = files(2);
    let torrent = make_torrent(&all);
    let save = tempfile::tempdir().unwrap();
    let session = Session::new(cfg(false, None)).await.unwrap();
    let h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
        .unwrap();
    assert_eq!(
        h.set_file_priorities(vec![Skip]).await,
        Err(FilePriorityError::BadLength { expected: 3 })
    );
    assert_eq!(
        h.set_file_priority(3, Skip).await,
        Err(FilePriorityError::BadIndex)
    );
    h.set_file_priority(0, High).await.unwrap();
    h.shutdown().await;
    assert_eq!(
        h.set_file_priority(0, High).await,
        Err(FilePriorityError::Stopped)
    );

    // A magnet torrent has no file list yet.
    let ih = Metainfo::from_bytes(&torrent).unwrap().info_hash.wire_id();
    let magnet = Magnet::parse(&format!("magnet:?xt=urn:btih:{ih}")).unwrap();
    let m = session.add_magnet(magnet, save.path()).unwrap();
    assert_eq!(
        m.set_file_priority(0, Skip).await,
        Err(FilePriorityError::NoMetadata)
    );
}

async fn unskip_existing_one_piece_file(overlong: bool, paused: bool) -> (TorrentStats, Vec<u8>) {
    let all = vec![("a.bin", data(100, 41)), ("b.bin", data(100, 42))];
    let torrent = make_torrent(&all);
    assert_eq!(Metainfo::from_bytes(&torrent).unwrap().num_pieces(), 1);
    let save = tempfile::tempdir().unwrap();
    write_files(save.path(), &all);
    let mut expected = all[1].1.clone();
    if overlong {
        expected.extend_from_slice(b"do not truncate this suffix");
        std::fs::write(save.path().join(NAME).join("b.bin"), &expected).unwrap();
    }
    let session = Session::new(cfg(false, None)).await.unwrap();
    let h = session
        .add_torrent_with_options(
            Metainfo::from_bytes(&torrent).unwrap(),
            save.path(),
            AddTorrentOptions {
                file_priorities: vec![(1, Skip)],
                ..AddTorrentOptions::default()
            },
        )
        .unwrap();
    wait_state(&h, 10, |s| s.state == TorrentState::Seeding && s.durable).await;
    let checked = h.stats().pieces_rechecked;
    if paused {
        h.pause().await.unwrap();
        wait_state(&h, 10, |s| s.state == TorrentState::Paused && s.peers == 0).await;
    }

    h.set_file_priority(1, Normal).await.unwrap();
    let st = wait_state(&h, 10, |s| {
        if overlong {
            s.state == TorrentState::Error
        } else {
            s.durable
                && s.state
                    == if paused {
                        TorrentState::Paused
                    } else {
                        TorrentState::Seeding
                    }
        }
    })
    .await;
    assert_eq!(st.pieces_rechecked, checked, "length-only unskip rehashed");
    assert_eq!(st.downloaded, 0);
    if paused {
        assert_eq!(st.peers, 0);
    }
    let actual = std::fs::read(save.path().join(NAME).join("b.bin")).unwrap();
    h.shutdown().await;
    (st, actual)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unskip_rejects_an_overlong_existing_file_without_truncating_it() {
    let (st, actual) = unskip_existing_one_piece_file(true, false).await;
    assert!(!st.durable);
    assert!(st.error.is_some());
    assert!(actual.ends_with(b"do not truncate this suffix"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unskip_checks_lengths_while_paused_without_starting_a_download() {
    let (st, actual) = unskip_existing_one_piece_file(false, true).await;
    assert_eq!(st.state, TorrentState::Paused);
    assert!(st.durable);
    assert_eq!(actual.len(), 100);

    let (st, actual) = unskip_existing_one_piece_file(true, true).await;
    assert_eq!(st.state, TorrentState::Error);
    assert_eq!(st.peers, 0);
    assert!(actual.ends_with(b"do not truncate this suffix"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn priorities_and_the_missing_file_survive_a_restart() {
    let all = files(3);
    let torrent = make_torrent(&all);
    let (_s, _sh, _sd, addr) = seeder(&all, &torrent).await;
    let save = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let meta = Metainfo::from_bytes(&torrent).unwrap();

    {
        let leech = Session::new(cfg(false, Some(state.path()))).await.unwrap();
        let mut h = leech.add_torrent(meta.clone(), save.path()).unwrap();
        h.set_file_priorities(vec![High, Skip, Low]).await.unwrap();
        h.add_peers(vec![addr]).await;
        let done = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
            .await
            .unwrap();
        assert_eq!(done.state, TorrentState::Finished, "{done:?}");
        h.shutdown().await;
    }
    let rec = nt_resume::load_record(&state.path().join("resume"), meta.info_hash)
        .unwrap()
        .unwrap();
    assert_eq!(rec.data.file_priorities, vec![7, 0, 1]);

    // A new session: no peers, no new data. The priorities come from the record before the
    // check, so the missing b.bin is not damage and the torrent is finished at once.
    let leech = Session::new(cfg(false, Some(state.path()))).await.unwrap();
    let h = leech.add_torrent(meta, save.path()).unwrap();
    let st = wait_state(&h, 30, |s| s.state == TorrentState::Finished && s.durable).await;
    assert_eq!(st.pieces_have, st.pieces_total - 3, "{st:?}");
    assert_eq!(st.pieces_remaining, 0);
    assert_eq!(st.downloaded, 0);
    assert!(!save.path().join(NAME).join("b.bin").exists());
    assert_file(save.path(), "a.bin", &all[0].1);
    assert_file(save.path(), "c.bin", &all[2].1);

    // The boundary data survived the restart too: wanting b.bin again and fetching only
    // its interior gives the exact file.
    let (_s2, _sh2, _sd2, addr2) = seeder(&all, &torrent).await;
    h.set_file_priority(1, Normal).await.unwrap();
    h.add_peers(vec![addr2]).await;
    let st = wait_state(&h, 60, |s| s.state == TorrentState::Seeding && s.durable).await;
    assert_eq!(st.hash_failures, 0, "{st:?}");
    assert!(st.downloaded <= 3 * PIECE as u64 + 16 * 1024, "{st:?}");
    for (name, d) in &all {
        assert_file(save.path(), name, d);
    }
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restored_skip_keeps_an_empty_file_missing_until_unskipped() {
    let all = vec![
        ("data.bin", data(100, 14)),
        ("skipped.bin", Vec::new()),
        ("wanted.bin", Vec::new()),
    ];
    let meta = Metainfo::from_bytes(&make_torrent(&all)).unwrap();
    let save = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    write_files(save.path(), &all[..1]);
    let skipped = save.path().join(NAME).join("skipped.bin");
    let wanted = save.path().join(NAME).join("wanted.bin");

    {
        let session = Session::new(cfg(false, Some(state.path()))).await.unwrap();
        let h = session.add_torrent(meta.clone(), save.path()).unwrap();
        wait_state(&h, 10, |s| s.state == TorrentState::Seeding && s.durable).await;
        assert_eq!(std::fs::metadata(&skipped).unwrap().len(), 0);
        assert_eq!(std::fs::metadata(&wanted).unwrap().len(), 0);
        h.set_file_priority(1, Skip).await.unwrap();
        h.shutdown().await;
    }
    std::fs::remove_file(&skipped).unwrap();
    std::fs::remove_file(&wanted).unwrap();

    let session = Session::new(cfg(false, Some(state.path()))).await.unwrap();
    let h = session.add_torrent(meta, save.path()).unwrap();
    wait_state(&h, 10, |s| s.state == TorrentState::Seeding && s.durable).await;
    assert!(!skipped.exists());
    assert_eq!(std::fs::metadata(&wanted).unwrap().len(), 0);
    h.set_file_priority(1, Normal).await.unwrap();
    wait_state(&h, 10, |s| s.state == TorrentState::Seeding && s.durable).await;
    assert_eq!(std::fs::metadata(&skipped).unwrap().len(), 0);
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn magnet_selection_skips_empty_files_with_saved_metadata() {
    let all = vec![("data.bin", data(100, 15)), ("empty.bin", Vec::new())];
    let meta = Metainfo::from_bytes(&make_torrent(&all)).unwrap();
    let ih = meta.info_hash.wire_id();
    let save = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let resume = state.path().join("resume");
    std::fs::create_dir(&resume).unwrap();
    std::fs::write(resume.join(format!("{ih}.info")), meta.raw_info()).unwrap();
    write_files(save.path(), &all[..1]);

    let session = Session::new(cfg(false, Some(state.path()))).await.unwrap();
    let magnet = Magnet::parse(&format!("magnet:?xt=urn:btih:{ih}&so=0")).unwrap();
    let h = session.add_magnet(magnet, save.path()).unwrap();
    wait_state(&h, 10, |s| s.state == TorrentState::Seeding && s.durable).await;
    assert!(!save.path().join(NAME).join("empty.bin").exists());
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn magnet_so_selects_the_files_when_the_metadata_arrives() {
    let all = files(4);
    let torrent = make_torrent(&all);
    let (_s, _sh, _sd, addr) = seeder(&all, &torrent).await;
    let ih = Metainfo::from_bytes(&torrent).unwrap().info_hash.wire_id();
    let save = tempfile::tempdir().unwrap();
    let leech = Session::new(cfg(false, None)).await.unwrap();
    // Files 0 and 2; an index past the end is ignored.
    let magnet = Magnet::parse(&format!("magnet:?xt=urn:btih:{ih}&so=0,2,9")).unwrap();
    let mut h = leech.add_magnet(magnet, save.path()).unwrap();
    h.add_peers(vec![addr]).await;
    h.wait_metadata().await.unwrap();
    let done = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
        .await
        .unwrap();
    assert_eq!(done.state, TorrentState::Finished, "{done:?}");
    assert_file(save.path(), "a.bin", &all[0].1);
    assert_file(save.path(), "c.bin", &all[2].1);
    assert!(!save.path().join(NAME).join("b.bin").exists());
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn higher_priority_files_arrive_first() {
    // 4 files of ~1 MiB; the last is High, the first Low.
    let all = vec![
        ("a.bin", data(1_000_000, 10)),
        ("b.bin", data(1_000_000, 11)),
        ("c.bin", data(1_000_000, 12)),
        ("d.bin", data(1_000_000, 13)),
    ];
    let torrent = make_torrent(&all);
    let (_s, _sh, _sd, addr) = seeder(&all, &torrent).await;
    let save = tempfile::tempdir().unwrap();
    let leech = Session::new(cfg(false, None)).await.unwrap();
    let mut h = leech
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
        .unwrap();
    h.set_file_priorities(vec![Low, Normal, Normal, High])
        .await
        .unwrap();
    h.add_peers(vec![addr]).await;
    let dir = save.path().join(NAME);
    let (mut a_seen, mut d_before_a) = (false, false);
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let a = dir.join("a.bin").exists();
        let d = dir.join("d.bin").exists();
        if a && !a_seen {
            a_seen = true;
            // The Low file is first written only after the High file's first piece.
            d_before_a = d;
        }
        if h.stats().is_durable_complete() {
            break;
        }
        assert!(Instant::now() < deadline, "timed out");
        tokio::time::sleep(Duration::from_micros(300)).await;
    }
    let _ = h.wait_complete().await;
    assert!(
        a_seen && d_before_a,
        "the Low file started before the High one"
    );
    for (name, d) in &all {
        assert_file(save.path(), name, d);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recheck_with_a_skipped_file_is_not_damage() {
    let all = files(5);
    let torrent = make_torrent(&all);
    let (seed, _sh, _sd, addr) = seeder(&all, &torrent).await;
    let save = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let leech = Session::new(cfg(false, Some(state.path()))).await.unwrap();
    let mut h = leech
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
        .unwrap();
    h.set_file_priority(1, Skip).await.unwrap();
    h.add_peers(vec![addr]).await;
    let first = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
        .await
        .unwrap();
    assert_eq!(first.state, TorrentState::Finished);

    h.recheck().await.unwrap();
    let st = wait_for_stats(&h, Duration::from_secs(30), "skipped-file recheck", |s| {
        s.state == TorrentState::Finished && s.durable && s.pieces_rechecked == s.pieces_total
    })
    .await;
    // The boundary pieces verify from the kept bytes; nothing is fetched again.
    assert_eq!(st.pieces_have, first.pieces_have, "{st:?}");
    assert_eq!(st.downloaded, first.downloaded);
    assert!(!save.path().join(NAME).join("b.bin").exists());

    // Keep the wanted piece missing until the test observes the result of the check.
    seed.try_shutdown().await.unwrap();

    // A real damage in a wanted file is still found.
    let path = save.path().join(NAME).join("a.bin");
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[10] ^= 0xFF;
    std::fs::write(&path, &bytes).unwrap();
    h.recheck().await.unwrap();
    let damaged = wait_for_stats(&h, Duration::from_secs(30), "wanted piece missing", |s| {
        s.state == TorrentState::Downloading && !s.queued && s.pieces_have == first.pieces_have - 1
    })
    .await;
    assert_eq!(
        damaged.pieces_rechecked, damaged.pieces_total,
        "{damaged:?}"
    );
    assert_eq!(damaged.downloaded, first.downloaded, "{damaged:?}");
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_with_only_skipped_pieces_is_not_interesting() {
    let all = files(6);
    let torrent = make_torrent(&all);
    // The seeder only has pieces 4..=6: wholly inside b.bin.
    let (lo, hi) = (4 * PIECE, 7 * PIECE);
    let mut pos = 0;
    let partial: Vec<(&str, Vec<u8>)> = all
        .iter()
        .map(|(n, d)| {
            let mut d = d.clone();
            for (i, b) in d.iter_mut().enumerate() {
                if !(lo..hi).contains(&(pos + i)) {
                    *b = 0;
                }
            }
            pos += d.len();
            (*n, d)
        })
        .collect();
    let (_s, sh, _sd, addr) = seeder(&partial, &torrent).await;
    assert_eq!(sh.stats().pieces_have, 3);
    let save = tempfile::tempdir().unwrap();
    let leech = Session::new(cfg(false, None)).await.unwrap();
    let h = leech
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
        .unwrap();
    h.set_file_priority(1, Skip).await.unwrap();
    h.add_peers(vec![addr]).await;
    wait_state(&h, 10, |s| s.peers == 1).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let st = h.stats();
    assert_eq!((st.downloaded, st.pieces_have), (0, 0), "{st:?}");
    assert_eq!(sh.stats().uploaded, 0);
    assert!(!save.path().join(NAME).join("b.bin").exists());
}

async fn file_priorities(h: &TorrentHandle) -> Vec<FilePriority> {
    let inc = nt_session::DetailInclude {
        files: true,
        ..nt_session::DetailInclude::default()
    };
    h.detail(inc)
        .await
        .unwrap()
        .files
        .iter()
        .map(|f| f.priority)
        .collect()
}

/// Single-file changes for different files that are in flight together must all land: a
/// change popped for its storage phase is neither queued nor applied yet, so the next request
/// has to build on it, not on the old applied vector.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_single_file_changes_do_not_overwrite_each_other() {
    let all = files(8);
    let torrent = make_torrent(&all);
    let save = tempfile::tempdir().unwrap();
    let session = Session::new(cfg(false, None)).await.unwrap();
    let h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), save.path())
        .unwrap();
    let cycle = [High, Low, Normal, Skip];
    for round in 0..40usize {
        let want = [
            cycle[round % 4],
            cycle[(round + 1) % 4],
            cycle[(round + 2) % 4],
        ];
        let tasks: Vec<_> = (0..3)
            .map(|i| {
                let h = h.clone();
                tokio::spawn(async move { h.set_file_priority(i, want[i]).await })
            })
            .collect();
        for t in tasks {
            t.await.unwrap().unwrap();
        }
        assert_eq!(file_priorities(&h).await, want, "round {round}");
    }
    h.shutdown().await;
}

/// A selection change on a torrent whose initial check still waits for its queue slot must
/// not start the check.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_selection_change_does_not_start_a_check_that_waits_for_its_slot() {
    let all = files(9);
    let torrent = make_torrent(&all);
    let dir = tempfile::tempdir().unwrap();
    write_files(dir.path(), &all);
    let session = Session::new(SessionConfig {
        queue: nt_session::queue::QueueConfig {
            active_checking: 0,
            ..nt_session::queue::QueueConfig::default()
        },
        ..cfg(false, None)
    })
    .await
    .unwrap();
    let h = session
        .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
        .unwrap();
    wait_state(&h, 10, |s| s.queued).await;
    h.set_file_priority(0, High).await.unwrap();
    h.set_file_priorities(vec![Normal, Normal, Skip])
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let s = h.stats();
    assert_eq!(s.state, TorrentState::Checking, "{s:?}");
    assert_eq!(
        s.pieces_have, 0,
        "the check read pieces without a slot: {s:?}"
    );
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn held_magnet_fetches_from_peers_before_requesting_payload() {
    let all = vec![
        ("wanted.bin", data(PIECE, 15)),
        ("skipped.bin", data(PIECE, 16)),
        ("empty.bin", Vec::new()),
    ];
    let torrent = make_torrent(&all);
    let (_seed, seed, _files, addr) = seeder(&all, &torrent).await;
    let hash = Metainfo::from_bytes(&torrent).unwrap().info_hash.wire_id();
    let save = tempfile::tempdir().unwrap();
    let root = save.path().join("download");
    let leech = Session::new(cfg(false, None)).await.unwrap();
    let magnet = Magnet::parse(&format!("magnet:?xt=urn:btih:{hash}&so=1")).unwrap();
    let mut handle = leech
        .add_magnet_with_options(
            magnet,
            &root,
            nt_session::AddTorrentOptions {
                preallocation: Some(nt_session::Preallocation::Full),
                select_files_before_download: true,
                ..Default::default()
            },
        )
        .unwrap();
    handle.add_peers(vec![addr]).await;
    tokio::time::timeout(IO_TIMEOUT, handle.wait_metadata())
        .await
        .unwrap()
        .unwrap();
    let held = handle.stats();
    assert_eq!(held.state, TorrentState::FetchingMetadata);
    assert_eq!(held.pieces_total, 0);
    assert_eq!(held.pieces_rechecked, 0);
    assert_eq!(seed.stats().uploaded, 0);
    assert!(!root.exists());

    handle
        .confirm_file_selection(vec![(1, Skip), (2, Skip)], true)
        .await
        .unwrap();
    wait_state(&handle, 10, |s| {
        s.state == TorrentState::Paused && s.pieces_total == 2
    })
    .await;
    assert_eq!(handle.stats().pieces_rechecked, 0);
    assert_eq!(seed.stats().uploaded, 0);
    assert!(!root.join(NAME).exists());

    handle.resume().await.unwrap();
    let done = tokio::time::timeout(IO_TIMEOUT, handle.wait_complete())
        .await
        .unwrap();
    assert_eq!(done.state, TorrentState::Finished);
    assert_eq!(done.downloaded, PIECE as u64);
    assert_file(&root, "wanted.bin", &all[0].1);
    assert!(!root.join(NAME).join("skipped.bin").exists());
    assert!(!root.join(NAME).join("empty.bin").exists());
    handle.shutdown().await;
}

#[tokio::test]
async fn sparse_batch_validates_every_index_before_changing_priorities() {
    let save = tempfile::tempdir().unwrap();
    let session = Session::new(SessionConfig {
        utp: nt_session::UtpPolicy::Disabled,
        ..cfg(false, None)
    })
    .await
    .unwrap();
    let all = [("a.bin", data(PIECE, 21)), ("b.bin", data(PIECE, 22))];
    write_files(save.path(), &all);
    let meta = Metainfo::from_bytes(&make_torrent(&all)).unwrap();
    let handle = session.add_torrent(meta, save.path()).unwrap();
    let include = nt_session::DetailInclude {
        files: true,
        ..Default::default()
    };
    assert_eq!(
        handle
            .update_file_priorities(vec![(0, Skip), (2, High)])
            .await,
        Err(FilePriorityError::BadIndex)
    );
    let actual = handle.detail(include).await.unwrap();
    assert!(actual.files.iter().all(|file| file.priority == Normal));
    handle
        .update_file_priorities(vec![(0, Skip), (0, Low), (1, High)])
        .await
        .unwrap();
    let actual = handle.detail(include).await.unwrap();
    assert_eq!(
        actual
            .files
            .iter()
            .map(|file| file.priority)
            .collect::<Vec<_>>(),
        [Low, High]
    );
    handle.shutdown().await;
}
