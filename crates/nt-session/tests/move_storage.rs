//! `TorrentHandle::move_storage` on loopback: files move, the torrent keeps working from the
//! new place, conflicts and failures leave it where it was.

#![allow(clippy::unwrap_used)]

#[path = "common/verified_reader.rs"]
mod verified_reader;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{
    DetailInclude, FilePriority, MoveError, MoveGate, Session, SessionConfig, TorrentHandle,
    TorrentState, TorrentStats,
};

const PIECE: usize = 32 * 1024;
const CUT_PIECES: u32 = 24;
const NAME: &str = "move-test";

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
        .with("name", NAME)
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    OwnedValue::dict().with("info", info).to_bytes()
}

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
    let dir = root.join(NAME);
    std::fs::create_dir_all(&dir).unwrap();
    for (name, d) in files {
        std::fs::write(dir.join(name), d).unwrap();
    }
}

fn assert_same(root: &Path, files: &[(&str, Vec<u8>)]) {
    for (name, d) in files {
        let got = std::fs::read(root.join(NAME).join(name)).unwrap_or_default();
        assert!(got == *d, "{name} differs under {root:?}");
    }
}

/// No payload file of the torrent is left under `root`.
fn assert_no_payload(root: &Path, files: &[(&str, Vec<u8>)]) {
    for (name, _) in files {
        assert!(
            !root.join(NAME).join(name).exists(),
            "{name} is still under {root:?}"
        );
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

fn meta(torrent: &[u8]) -> Metainfo {
    Metainfo::from_bytes(torrent).unwrap()
}

/// A seeder over `files` that finished its check.
async fn seeder(
    files: &[(&str, Vec<u8>)],
    torrent: &[u8],
    dir: &Path,
    state: Option<&Path>,
) -> (Session, TorrentHandle, SocketAddr) {
    write_files(dir, files);
    let session = Session::new(cfg(true, state)).await.unwrap();
    let addr = session.local_addr().unwrap();
    let h = session.add_torrent(meta(torrent), dir).unwrap();
    wait_state(&h, 30, |s| s.state != TorrentState::Checking).await;
    (session, h, addr)
}

/// A fresh leecher downloads everything from `addr` into a new directory.
async fn leech_all(torrent: &[u8], addr: SocketAddr, all: &[(&str, Vec<u8>)]) {
    let save = tempfile::tempdir().unwrap();
    let session = Session::new(cfg(false, None)).await.unwrap();
    let mut h = session.add_torrent(meta(torrent), save.path()).unwrap();
    h.add_peers(vec![addr]).await;
    let done = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
        .await
        .expect("download timed out");
    assert_eq!(done.state, TorrentState::Seeding, "{done:?}");
    assert_same(save.path(), all);
    h.shutdown().await;
}

fn target(parent: &Path) -> PathBuf {
    parent.join("moved")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seeding_torrent_moves_and_keeps_seeding_from_the_new_place() {
    let all = files(1);
    let torrent = make_torrent(&all);
    let (a, b, state) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let (session, h, addr) = seeder(&all, &torrent, a.path(), Some(state.path())).await;
    let mut h2 = h.clone();
    tokio::time::timeout(Duration::from_secs(30), h2.wait_complete())
        .await
        .unwrap();

    let checked = h.stats().pieces_rechecked;
    h.move_storage(target(b.path())).await.unwrap();
    assert_eq!(h.stats().pieces_rechecked, checked);
    assert_eq!(h.stats().state, TorrentState::Seeding, "{:?}", h.stats());
    assert_same(&target(b.path()), &all);
    assert_no_payload(a.path(), &all);
    // Directories that existed before the torrent are left alone (empty).
    assert!(
        std::fs::read_dir(a.path().join(NAME)).is_ok_and(|mut d| d.next().is_none()),
        "no payload is left in the old directory"
    );

    // Seeds from the new location.
    leech_all(&torrent, addr, &all).await;

    // The record has the new path: a restart over it trusts every piece.
    h.shutdown().await;
    drop(session);
    let session = Session::new(cfg(false, Some(state.path()))).await.unwrap();
    let h = session
        .add_torrent(meta(&torrent), target(b.path()))
        .unwrap();
    let st = wait_state(&h, 30, |s| s.state == TorrentState::Seeding).await;
    assert_eq!(st.pieces_resumed, st.pieces_total, "{st:?}");
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_download_in_progress_moves_and_completes_in_the_new_place() {
    let all = files(2);
    let torrent = make_torrent(&all);
    let (sa, sb) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (_s1, _h1, partial_addr) = seeder(&partial(&all), &torrent, sa.path(), None).await;
    let (_s2, _h2, full_addr) = seeder(&all, &torrent, sb.path(), None).await;

    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let leech = Session::new(cfg(false, None)).await.unwrap();
    let mut h = leech.add_torrent(meta(&torrent), a.path()).unwrap();
    h.add_peers(vec![partial_addr]).await;
    wait_state(&h, 30, |s| s.pieces_have == CUT_PIECES && s.peers == 1).await;

    h.move_storage(target(b.path())).await.unwrap();
    let st = h.stats();
    assert_eq!(st.pieces_have, CUT_PIECES, "{st:?}");
    assert_ne!(st.state, TorrentState::Paused, "{st:?}");
    assert_no_payload(a.path(), &all);

    h.add_peers(vec![full_addr]).await;
    let done = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
        .await
        .expect("download timed out");
    assert_eq!(done.state, TorrentState::Seeding, "{done:?}");
    assert_eq!(done.hash_failures, 0);
    assert_same(&target(b.path()), &all);
    assert_no_payload(a.path(), &all);
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn moving_onto_another_torrents_files_is_refused_and_changes_nothing() {
    let (mine, other) = (files(3), files(4)); // same output paths, other content
    let (t_mine, t_other) = (make_torrent(&mine), make_torrent(&other));
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (session, h, addr) = seeder(&mine, &t_mine, a.path(), None).await;
    let other_h = session.add_torrent(meta(&t_other), b.path()).unwrap();
    wait_state(&other_h, 30, |s| s.state != TorrentState::Checking).await;

    let err = h.move_storage(b.path()).await.unwrap_err();
    assert!(matches!(err, MoveError::PathConflict { .. }), "{err:?}");
    assert_same(a.path(), &mine);
    assert_eq!(h.stats().state, TorrentState::Seeding);
    leech_all(&t_mine, addr, &mine).await;
    // The refused target was released again: a torrent may take it after the other leaves.
    other_h.shutdown().await;
    h.move_storage(b.path()).await.unwrap();
    assert_same(b.path(), &mine);
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_paused_torrent_stays_paused_and_the_same_directory_is_a_no_op() {
    let all = files(5);
    let torrent = make_torrent(&all);
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (_session, h, _addr) = seeder(&all, &torrent, a.path(), None).await;
    h.pause().await.unwrap();

    h.move_storage(target(b.path())).await.unwrap();
    assert_eq!(h.stats().state, TorrentState::Paused);
    assert_same(&target(b.path()), &all);
    assert_no_payload(a.path(), &all);

    // Same directory (also spelled differently): nothing happens, and it stays paused.
    h.move_storage(target(b.path())).await.unwrap();
    h.move_storage(target(b.path()).join(".")).await.unwrap();
    assert_eq!(h.stats().state, TorrentState::Paused);
    assert_same(&target(b.path()), &all);

    h.resume().await.unwrap();
    wait_state(&h, 10, |s| s.state == TorrentState::Seeding).await;
    // Not paused: the same-directory no-op leaves it running.
    h.move_storage(target(b.path())).await.unwrap();
    assert_eq!(h.stats().state, TorrentState::Seeding);
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_magnet_without_metadata_only_changes_its_save_path() {
    let session = Session::new(cfg(false, None)).await.unwrap();
    let magnet =
        nt_metainfo::Magnet::parse("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567")
            .unwrap();
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let h = session.add_magnet(magnet, a.path()).unwrap();
    h.move_storage(target(b.path())).await.unwrap();
    assert_eq!(h.stats().state, TorrentState::FetchingMetadata);
    h.shutdown().await;
}

/// A source file replaced behind the torrent's back stops the move after the files before it
/// were moved; they are put back and the torrent seeds from where it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_move_puts_the_files_back() {
    let all = files(6);
    let torrent = make_torrent(&all);
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (_session, h, addr) = seeder(&all, &torrent, a.path(), None).await;
    h.pause().await.unwrap();
    wait_state(&h, 10, |s| s.state == TorrentState::Paused).await;
    // Same bytes, new file: the reservation (file identity) no longer matches.
    let c = a.path().join(NAME).join("c.bin");
    let copy = a.path().join("replacement");
    std::fs::copy(&c, &copy).unwrap();
    std::fs::rename(&copy, &c).unwrap();

    let err = h.move_storage(target(b.path())).await.unwrap_err();
    assert!(matches!(err, MoveError::Failed(_)), "{err:?}");
    assert_same(a.path(), &all);
    assert_no_payload(&target(b.path()), &all);
    assert_eq!(h.stats().state, TorrentState::Paused);

    // The torrent still works from its old place (rebuilt storage, new identities).
    h.resume().await.unwrap();
    leech_all(&torrent, addr, &all).await;
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_destination_collision_leaves_the_existing_file_in_place() {
    let all = files(7);
    let torrent = make_torrent(&all);
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_files(a.path(), &all);
    let session = Session::new(cfg(false, None)).await.unwrap();
    let h = session.add_torrent(meta(&torrent), a.path()).unwrap();
    wait_state(&h, 10, |s| s.state == TorrentState::Seeding).await;
    // a.bin moves before b.bin collides with an unrelated file.
    let dest = target(b.path()).join(NAME);
    std::fs::create_dir_all(&dest).unwrap();
    std::fs::write(dest.join("b.bin"), b"someone else's file").unwrap();

    let err = h.move_storage(target(b.path())).await.unwrap_err();
    assert!(matches!(err, MoveError::Failed(_)), "{err:?}");
    assert_eq!(h.stats().state, TorrentState::Seeding);
    assert_same(a.path(), &all);
    assert!(!dest.join("a.bin").exists());
    assert_eq!(
        std::fs::read(dest.join("b.bin")).unwrap(),
        b"someone else's file"
    );
    h.shutdown().await;
}

/// A skipped file that is not on disk stays absent through a move; the boundary bytes kept
/// beside it follow the torrent, and the file completes in the new place once wanted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_keeps_skipped_files_absent_and_their_parts_usable() {
    let all = files(9);
    let torrent = make_torrent(&all);
    let sdir = tempfile::tempdir().unwrap();
    let (_s, _sh, addr) = seeder(&all, &torrent, sdir.path(), None).await;
    let sdir2 = tempfile::tempdir().unwrap();
    let (_s2, _sh2, addr2) = seeder(&all, &torrent, sdir2.path(), None).await;
    let (a, b, state) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let leech = Session::new(cfg(false, Some(state.path()))).await.unwrap();
    let mut h = leech.add_torrent(meta(&torrent), a.path()).unwrap();
    h.set_file_priority(2, FilePriority::Skip).await.unwrap();
    h.add_peers(vec![addr]).await;
    wait_state(&h, 30, |s| s.state == TorrentState::Finished).await;
    assert!(!a.path().join(NAME).join("c.bin").exists());

    h.move_storage(target(b.path())).await.unwrap();
    assert_eq!(h.stats().state, TorrentState::Finished);
    assert_same(&target(b.path()), &all[..2]);
    assert_no_payload(a.path(), &all);
    assert!(!target(b.path()).join(NAME).join("c.bin").exists());

    h.set_file_priority(2, FilePriority::Normal).await.unwrap();
    // Peers closed for the move are not redialled by themselves (same as after a pause):
    // another seeder is offered.
    h.add_peers(vec![addr2]).await;
    let done = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
        .await
        .expect("download timed out");
    assert_eq!(done.state, TorrentState::Seeding, "{done:?}");
    assert_eq!(done.hash_failures, 0);
    assert_same(&target(b.path()), &all);
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_peer_is_dialed_again_at_once_after_a_move_and_the_stats_say_moving() {
    let all = files(8);
    let torrent = make_torrent(&all);
    let sa = tempfile::tempdir().unwrap();
    let (_s1, _h1, partial_addr) = seeder(&partial(&all), &torrent, sa.path(), None).await;

    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let leech = Session::new(cfg(false, None)).await.unwrap();
    let h = leech.add_torrent(meta(&torrent), a.path()).unwrap();
    h.add_peers(vec![partial_addr]).await;
    wait_state(&h, 30, |s| s.pieces_have == CUT_PIECES && s.peers == 1).await;

    let mut watcher = h.clone();
    let seen = tokio::spawn(async move {
        let mut moving = false;
        while watcher.changed().await {
            moving |= watcher.stats().moving;
        }
        moving
    });
    h.move_storage(target(b.path())).await.unwrap();
    assert!(!h.stats().moving);
    // The same address, no new add_peers: the 60 s reconnect backoff must not apply.
    wait_state(&h, 10, |s| s.peers == 1).await;
    h.shutdown().await;
    assert!(
        seen.await.unwrap(),
        "no snapshot said the torrent was moving"
    );
}

/// The move's checkpoint with the new path fails (the record directory is read-only): the
/// files are moved, but the caller is told the record is not saved instead of getting `Ok`.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_whose_record_cannot_be_written_reports_it() {
    use std::os::unix::fs::PermissionsExt;

    let all = files(9);
    let torrent = make_torrent(&all);
    let (a, b, state) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let (_session, h, _addr) = seeder(&all, &torrent, a.path(), Some(state.path())).await;
    let mut h2 = h.clone();
    tokio::time::timeout(Duration::from_secs(30), h2.wait_complete())
        .await
        .unwrap();
    let resume = state.path().join("resume");
    std::fs::set_permissions(&resume, std::fs::Permissions::from_mode(0o555)).unwrap();
    // A process that ignores permissions (root) cannot make the write fail: nothing to test.
    if std::fs::write(resume.join("probe"), b"x").is_ok() {
        std::fs::set_permissions(&resume, std::fs::Permissions::from_mode(0o755)).unwrap();
        return;
    }

    let err = h.move_storage(target(b.path())).await.unwrap_err();
    assert!(matches!(err, MoveError::NotRecorded), "{err:?}");
    // The files did move and the torrent runs from there.
    assert_same(&target(b.path()), &all);
    assert_no_payload(a.path(), &all);
    assert_eq!(h.stats().state, TorrentState::Seeding);

    // Once the directory is writable again the record is retried and lands.
    std::fs::set_permissions(&resume, std::fs::Permissions::from_mode(0o755)).unwrap();
    h.shutdown().await;
}

/// Opens the gate when dropped, so a failed assertion does not leave a relocation waiting.
struct OpenOnDrop(std::sync::Arc<MoveGate>);

impl Drop for OpenOnDrop {
    fn drop(&mut self) {
        self.0.open();
    }
}

#[tokio::test]
async fn a_move_drops_both_boundary_pieces_of_an_unrelated_destination_file() {
    move_with_destination_only_file(false).await;
}

#[tokio::test]
async fn a_move_recovers_both_boundary_pieces_of_a_matching_destination_file() {
    move_with_destination_only_file(true).await;
}

async fn move_with_destination_only_file(matches_torrent: bool) {
    let all = [
        ("a", data(3 * PIECE / 2, 1)),
        ("middle", data(PIECE, 3)),
        ("c", data(3 * PIECE / 2, 5)),
    ];
    let fixture = tempfile::tempdir().unwrap();
    let source = fixture.path().join("source");
    let dest = fixture.path().join("dest");
    let state = fixture.path().join("state");
    write_files(&source, &all);
    let gate = std::sync::Arc::new(MoveGate::default());
    let _open = OpenOnDrop(std::sync::Arc::clone(&gate));
    let config = cfg(false, Some(&state));
    let session = Session::new(SessionConfig {
        move_gate: Some(std::sync::Arc::clone(&gate)),
        ..config.clone()
    })
    .await
    .unwrap();
    let torrent = make_torrent(&all);
    let info_hash = meta(&torrent).info_hash;
    let h = session.add_torrent(meta(&torrent), &source).unwrap();
    let seeded = wait_state(&h, 10, |s| s.state == TorrentState::Seeding).await;
    assert_eq!(seeded.pieces_have, 4);

    let mover = h.clone();
    let dir = dest.clone();
    let moving = tokio::spawn(async move { mover.move_storage(dir).await });
    let deadline = Instant::now() + Duration::from_secs(10);
    while !gate.reached() {
        assert!(Instant::now() < deadline, "the move never reached the gate");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    std::fs::remove_file(source.join(NAME).join("middle")).unwrap();
    let mut replacement = all[1].1.clone();
    if !matches_torrent {
        for byte in &mut replacement {
            *byte ^= 0xff;
        }
    }
    write_files(&dest, &[("middle", replacement)]);
    gate.open();
    tokio::time::timeout(Duration::from_secs(10), moving)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let expected: &[u32] = if matches_torrent {
        &[0, 1, 2, 3]
    } else {
        &[0, 3]
    };
    let record = nt_resume::load_record(&state.join("resume"), info_hash)
        .unwrap()
        .unwrap();
    assert_eq!(record.data.save_path, dest);
    assert_eq!(record.data.have.iter_ones().collect::<Vec<_>>(), expected);
    assert_eq!(h.stats().pieces_rechecked, seeded.pieces_rechecked + 2);
    assert_have(&h, expected).await;
    h.shutdown().await;
    drop(session);

    let reopened = Session::new(config).await.unwrap();
    let h = reopened.add_torrent(meta(&torrent), &dest).unwrap();
    let resumed = wait_state(&h, 10, |s| s.state != TorrentState::Checking).await;
    assert_eq!(resumed.pieces_resumed as usize, expected.len());
    assert_have(&h, expected).await;
    h.shutdown().await;
}

async fn assert_have(h: &TorrentHandle, expected: &[u32]) {
    let map = h
        .detail(DetailInclude {
            pieces: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .pieces
        .unwrap();
    let have = (0..map.piece_count)
        .filter(|&p| (map.packed[p as usize / 4] >> (2 * (p % 4))) & 3 == 1)
        .collect::<Vec<_>>();
    assert_eq!(have, expected);
}

/// A `read_range` that arrives while the files are being moved waits for the move and is then
/// served from the new place: it never reads the old storage during the relocation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_range_read_waits_for_a_running_move_and_reads_the_new_files() {
    let all = files(10);
    let torrent = make_torrent(&all);
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_files(a.path(), &all);
    let gate = std::sync::Arc::new(MoveGate::default());
    let _open = OpenOnDrop(std::sync::Arc::clone(&gate));
    let session = Session::new(SessionConfig {
        move_gate: Some(std::sync::Arc::clone(&gate)),
        ..cfg(false, None)
    })
    .await
    .unwrap();
    let h = session.add_torrent(meta(&torrent), a.path()).unwrap();
    wait_state(&h, 30, |s| s.state == TorrentState::Seeding).await;

    let verified = verified_reader::open(&h, 0).await.unwrap();
    let mover = h.clone();
    let dir = target(b.path());
    let moving = tokio::spawn(async move { mover.move_storage(dir).await });
    let deadline = Instant::now() + Duration::from_secs(20);
    while !gate.reached() {
        assert!(Instant::now() < deadline, "the move never reached the gate");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    assert_eq!(
        verified_reader::open(&h, 0).await.unwrap_err(),
        nt_session::ReaderError::Busy
    );
    let chunk = verified.pull(1000, 6000);
    tokio::pin!(chunk);
    tokio::select! {
        biased;
        result = &mut chunk => panic!("read ran during the move: {result:?}"),
        () = std::future::ready(()) => {}
    }
    let reader = h.clone();
    let mut read = tokio::spawn(async move { reader.read_range(0, 1000, 5000).await });
    // Held back for as long as the relocation is pending.
    let early = tokio::time::timeout(Duration::from_millis(400), &mut read).await;
    assert!(early.is_err(), "the read ran during the move: {early:?}");

    gate.open();
    moving.await.unwrap().unwrap();
    let got = tokio::time::timeout(Duration::from_secs(20), read)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(got[..] == all[0].1[1000..6000]);
    assert_eq!(
        &tokio::time::timeout(Duration::from_secs(20), chunk)
            .await
            .unwrap()
            .unwrap()[..],
        &all[0].1[1000..6000]
    );
    assert_same(&target(b.path()), &all);
    h.shutdown().await;
}
