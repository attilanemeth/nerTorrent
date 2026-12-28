//! Opt-in BEP 47 symlink creation in the session (DECISIONS.md, 2026-11-25): off by default,
//! links are created once the payload is complete, ownership is recorded in the state
//! directory, and only links the torrent created are ever removed.

#![cfg(unix)]
#![allow(clippy::unwrap_used)]

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{
    AddTorrentOptions, Session, SessionConfig, SymlinkPolicy, TorrentHandle, TorrentState,
    TorrentStats,
};

const PIECE: usize = 32 * 1024;
const NAME: &str = "links";

fn payload() -> Vec<u8> {
    let mut x = 0x9e37_79b9_7f4a_7c15_u64;
    (0..PIECE * 3 + 5)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

/// `data/payload.bin` plus the BEP 47 entry `alias/link` -> `data/payload.bin`.
fn torrent(data: &[u8]) -> Vec<u8> {
    let pieces: Vec<u8> = data
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let file = OwnedValue::dict().with("length", data.len() as i64).with(
        "path",
        vec![OwnedValue::from("data"), OwnedValue::from("payload.bin")],
    );
    let link = OwnedValue::dict()
        .with("attr", "l")
        .with("length", 0i64)
        .with(
            "path",
            vec![OwnedValue::from("alias"), OwnedValue::from("link")],
        )
        .with(
            "symlink path",
            vec![OwnedValue::from("data"), OwnedValue::from("payload.bin")],
        );
    let info = OwnedValue::dict()
        .with("files", vec![file, link])
        .with("name", NAME)
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    OwnedValue::dict().with("info", info).to_bytes()
}

/// `data/payload.bin` plus two BEP 47 entries, `a-alias/link` and `b-alias/link`, both
/// -> `data/payload.bin` (in this order).
fn two_link_torrent(data: &[u8]) -> Vec<u8> {
    let pieces: Vec<u8> = data
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let file = OwnedValue::dict().with("length", data.len() as i64).with(
        "path",
        vec![OwnedValue::from("data"), OwnedValue::from("payload.bin")],
    );
    let link = |dir: &str| {
        OwnedValue::dict()
            .with("attr", "l")
            .with("length", 0i64)
            .with(
                "path",
                vec![OwnedValue::from(dir), OwnedValue::from("link")],
            )
            .with(
                "symlink path",
                vec![OwnedValue::from("data"), OwnedValue::from("payload.bin")],
            )
    };
    let info = OwnedValue::dict()
        .with("files", vec![file, link("a-alias"), link("b-alias")])
        .with("name", NAME)
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    OwnedValue::dict().with("info", info).to_bytes()
}

fn meta(data: &[u8]) -> Metainfo {
    let meta = Metainfo::from_bytes(&torrent(data)).unwrap();
    assert!(meta.files.iter().any(nt_metainfo::FileEntry::is_symlink));
    meta
}

fn write_payload(save: &Path, data: &[u8]) {
    let dir = save.join(NAME).join("data");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("payload.bin"), data).unwrap();
}

fn link_path(save: &Path) -> PathBuf {
    save.join(NAME).join("alias").join("link")
}

/// The relative text the link must have: from `links/alias` to `links/data/payload.bin`.
fn expected_target() -> PathBuf {
    ["..", "data", "payload.bin"].iter().collect()
}

fn cfg(symlinks: SymlinkPolicy, state: Option<&Path>) -> SessionConfig {
    SessionConfig {
        listen_addr: None,
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        store_buffer_bytes: 1024 * 1024,
        state_dir: state.map(Path::to_path_buf),
        checkpoint_interval: Duration::from_millis(200),
        symlinks,
        ..SessionConfig::default()
    }
}

async fn wait_for(h: &TorrentHandle, cond: impl Fn(&TorrentStats) -> bool) -> TorrentStats {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let s = h.stats();
        if cond(&s) {
            return s;
        }
        assert!(Instant::now() < deadline, "timed out; stats {s:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Checked and seeding, with the link job (if any) finished: `done` says what to wait for.
async fn seeding(h: &TorrentHandle, done: impl Fn(&TorrentStats) -> bool) -> TorrentStats {
    wait_for(h, |s| {
        s.state == TorrentState::Seeding && s.durable && done(s)
    })
    .await
}

fn is_link(path: &Path) -> bool {
    std::fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_symlink())
}

fn record_path(state: &Path, meta: &Metainfo) -> PathBuf {
    state
        .join("resume")
        .join(format!("{}.links", meta.info_hash.wire_id()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn policy_off_creates_no_link() {
    let data = payload();
    let (save, state) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_payload(save.path(), &data);
    let session = Session::new(cfg(SymlinkPolicy::Skip, Some(state.path())))
        .await
        .unwrap();
    let h = session.add_torrent(meta(&data), save.path()).unwrap();
    let s = seeding(&h, |_| true).await;
    // Give a (wrongly started) link job time to show itself.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(std::fs::symlink_metadata(link_path(save.path())).is_err());
    assert!(!save.path().join(NAME).join("alias").exists());
    assert_eq!((s.symlinks_created, s.symlink_errors), (0, 0));
    assert!(!record_path(state.path(), &meta(&data)).exists());
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn policy_on_creates_the_link_after_completion() {
    let data = payload();
    let (save, state) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_payload(save.path(), &data);
    let session = Session::new(cfg(SymlinkPolicy::Create, Some(state.path())))
        .await
        .unwrap();
    let m = meta(&data);
    let h = session.add_torrent(m.clone(), save.path()).unwrap();
    let s = seeding(&h, |s| s.symlinks_created == 1).await;
    assert_eq!(s.symlink_errors, 0, "{s:?}");
    let link = link_path(save.path());
    assert!(is_link(&link));
    assert_eq!(std::fs::read_link(&link).unwrap(), expected_target());
    // Reading through the link gives the payload; the target itself is untouched.
    assert_eq!(std::fs::read(&link).unwrap(), data);
    // Ownership is in the state directory, not next to the payload.
    assert!(record_path(state.path(), &m).is_file());
    let in_save: Vec<_> = walk(save.path());
    assert!(
        in_save
            .iter()
            .all(|p| !p.to_string_lossy().contains(".links")),
        "{in_save:?}"
    );
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn per_torrent_option_overrides_the_session_default() {
    let data = payload();
    let save = tempfile::tempdir().unwrap();
    write_payload(save.path(), &data);
    let session = Session::new(cfg(SymlinkPolicy::Skip, None)).await.unwrap();
    let h = session
        .add_torrent_with_options(
            meta(&data),
            save.path(),
            AddTorrentOptions {
                symlinks: Some(SymlinkPolicy::Create),
                ..AddTorrentOptions::default()
            },
        )
        .unwrap();
    seeding(&h, |s| s.symlinks_created == 1).await;
    assert!(is_link(&link_path(save.path())));
    // A recheck must carry in-memory ownership even without a record to import.
    h.recheck().await.unwrap();
    seeding(&h, |s| s.symlinks_skipped == 1).await;
    assert_eq!(h.remove_symlinks().await.unwrap(), 1);
    assert!(std::fs::symlink_metadata(link_path(save.path())).is_err());
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ownership_survives_a_restart_and_delete_removes_our_link() {
    let data = payload();
    let (save, state) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_payload(save.path(), &data);
    let m = meta(&data);
    {
        let session = Session::new(cfg(SymlinkPolicy::Create, Some(state.path())))
            .await
            .unwrap();
        let h = session.add_torrent(m.clone(), save.path()).unwrap();
        seeding(&h, |s| s.symlinks_created == 1).await;
        h.shutdown().await;
    }
    assert!(record_path(state.path(), &m).is_file());
    assert!(is_link(&link_path(save.path())));

    // A new session over the same state: the link is ours again (nothing is created), and
    // delete-with-files removes it.
    let session = Session::new(cfg(SymlinkPolicy::Create, Some(state.path())))
        .await
        .unwrap();
    let h = session.add_torrent(m.clone(), save.path()).unwrap();
    let s = seeding(&h, |_| true).await;
    assert_eq!(s.symlinks_created, 0, "the existing link is not recreated");
    h.shutdown().await;
    drop(session);

    let session = Session::new(cfg(SymlinkPolicy::Create, Some(state.path())))
        .await
        .unwrap();
    let h = session.add_torrent(m.clone(), save.path()).unwrap();
    seeding(&h, |_| true).await;
    assert_eq!(h.remove_symlinks().await.unwrap(), 1);
    assert!(std::fs::symlink_metadata(link_path(save.path())).is_err());
    assert!(!record_path(state.path(), &m).exists());
    assert_eq!(
        std::fs::read(save.path().join(NAME).join("data/payload.bin")).unwrap(),
        data
    );
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seed_only_reopen_cannot_remove_previously_owned_links() {
    let data = payload();
    let (save, state) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_payload(save.path(), &data);
    let m = meta(&data);
    let writer = Session::new(cfg(SymlinkPolicy::Create, Some(state.path())))
        .await
        .unwrap();
    let h = writer.add_torrent(m.clone(), save.path()).unwrap();
    seeding(&h, |s| s.symlinks_created == 1).await;
    writer.shutdown().await;
    let record = record_path(state.path(), &m);
    let before = std::fs::read(&record).unwrap();
    let reader = Session::new(cfg(SymlinkPolicy::Skip, Some(state.path())))
        .await
        .unwrap();
    let h = reader
        .add_torrent_with_options(
            m,
            save.path(),
            AddTorrentOptions {
                seed_only: true,
                ..Default::default()
            },
        )
        .unwrap();
    seeding(&h, |_| true).await;
    assert_eq!(
        h.remove_symlinks().await.unwrap_err().kind(),
        std::io::ErrorKind::PermissionDenied
    );
    assert!(is_link(&link_path(save.path())));
    assert_eq!(std::fs::read(&record).unwrap(), before);
    assert_eq!(
        std::fs::read(save.path().join(NAME).join("data/payload.bin")).unwrap(),
        data
    );
    reader.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_preexisting_identical_link_survives_delete() {
    let data = payload();
    let (save, state) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_payload(save.path(), &data);
    // The user's own link, with exactly the text the torrent would create.
    std::fs::create_dir_all(save.path().join(NAME).join("alias")).unwrap();
    std::os::unix::fs::symlink(expected_target(), link_path(save.path())).unwrap();
    let m = meta(&data);
    let session = Session::new(cfg(SymlinkPolicy::Create, Some(state.path())))
        .await
        .unwrap();
    let h = session.add_torrent(m.clone(), save.path()).unwrap();
    let s = seeding(&h, |s| s.symlinks_skipped == 1).await;
    assert_eq!((s.symlinks_created, s.symlink_errors), (0, 0), "{s:?}");
    assert_eq!(h.remove_symlinks().await.unwrap(), 0);
    assert!(
        is_link(&link_path(save.path())),
        "the user's link was removed"
    );
    assert!(!record_path(state.path(), &m).exists());
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn without_a_record_the_link_is_not_adopted_after_a_restart() {
    let data = payload();
    let (save, state) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_payload(save.path(), &data);
    let m = meta(&data);
    {
        let session = Session::new(cfg(SymlinkPolicy::Create, Some(state.path())))
            .await
            .unwrap();
        let h = session.add_torrent(m.clone(), save.path()).unwrap();
        seeding(&h, |s| s.symlinks_created == 1).await;
        h.shutdown().await;
    }
    // Lose the record (and, in a second round, corrupt it): we own nothing afterwards.
    for corrupt in [false, true] {
        let record = record_path(state.path(), &m);
        if corrupt {
            std::fs::write(&record, b"not a record").unwrap();
        } else {
            std::fs::remove_file(&record).unwrap();
        }
        let session = Session::new(cfg(SymlinkPolicy::Create, Some(state.path())))
            .await
            .unwrap();
        let h = session.add_torrent(m.clone(), save.path()).unwrap();
        let s = seeding(&h, |s| s.symlinks_skipped == 1).await;
        assert_eq!(s.symlinks_created, 0, "{s:?}");
        assert_eq!(h.remove_symlinks().await.unwrap(), 0);
        assert!(
            is_link(&link_path(save.path())),
            "a link we do not own was removed"
        );
        h.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_move_carries_the_link_and_rewrites_the_record() {
    let data = payload();
    let (save, dest, state) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    write_payload(save.path(), &data);
    let m = meta(&data);
    let session = Session::new(cfg(SymlinkPolicy::Create, Some(state.path())))
        .await
        .unwrap();
    let h = session.add_torrent(m.clone(), save.path()).unwrap();
    seeding(&h, |s| s.symlinks_created == 1).await;
    let before = std::fs::read(record_path(state.path(), &m)).unwrap();

    let target = dest.path().join("moved");
    h.move_storage(&target).await.unwrap();
    assert!(is_link(&link_path(&target)));
    assert_eq!(
        std::fs::read_link(link_path(&target)).unwrap(),
        expected_target()
    );
    assert_eq!(std::fs::read(link_path(&target)).unwrap(), data);
    assert!(std::fs::symlink_metadata(link_path(save.path())).is_err());
    // The record names the same relative path and is still there after the move.
    assert_eq!(
        std::fs::read(record_path(state.path(), &m)).unwrap(),
        before
    );

    // A restart finds the link at the new place as ours.
    h.shutdown().await;
    drop(session);
    let session = Session::new(cfg(SymlinkPolicy::Create, Some(state.path())))
        .await
        .unwrap();
    let h = session.add_torrent(m.clone(), &target).unwrap();
    seeding(&h, |_| true).await;
    assert_eq!(h.remove_symlinks().await.unwrap(), 1);
    assert!(std::fs::symlink_metadata(link_path(&target)).is_err());
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_creation_is_counted_and_not_fatal() {
    let data = payload();
    let save = tempfile::tempdir().unwrap();
    write_payload(save.path(), &data);
    // A regular file where the link must go: AlreadyExists.
    std::fs::create_dir_all(save.path().join(NAME).join("alias")).unwrap();
    std::fs::write(link_path(save.path()), b"mine").unwrap();
    let session = Session::new(cfg(SymlinkPolicy::Create, None))
        .await
        .unwrap();
    let h = session.add_torrent(meta(&data), save.path()).unwrap();
    let s = seeding(&h, |s| s.symlink_errors >= 1).await;
    assert_eq!(s.symlinks_created, 0);
    assert_eq!(s.state, TorrentState::Seeding);
    assert_eq!(std::fs::read(link_path(save.path())).unwrap(), b"mine");
    assert_eq!(h.remove_symlinks().await.unwrap(), 0);
    assert_eq!(std::fs::read(link_path(save.path())).unwrap(), b"mine");
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failing_link_does_not_stop_the_others_and_counts_are_right() {
    let data = payload();
    let (save, state) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_payload(save.path(), &data);
    let m = Metainfo::from_bytes(&two_link_torrent(&data)).unwrap();
    // The first link's path holds the user's file; the second link is free.
    let first = save.path().join(NAME).join("a-alias").join("link");
    let second = save.path().join(NAME).join("b-alias").join("link");
    std::fs::create_dir_all(first.parent().unwrap()).unwrap();
    std::fs::write(&first, b"mine").unwrap();
    let session = Session::new(cfg(SymlinkPolicy::Create, Some(state.path())))
        .await
        .unwrap();
    let h = session.add_torrent(m.clone(), save.path()).unwrap();
    let s = seeding(&h, |s| s.symlinks_created == 1 && s.symlink_errors >= 1).await;
    assert_eq!(
        (s.symlinks_created, s.symlinks_skipped, s.symlink_errors),
        (1, 0, 1),
        "{s:?}"
    );
    assert_eq!(s.state, TorrentState::Seeding);
    assert_eq!(std::fs::read(&first).unwrap(), b"mine");
    assert!(is_link(&second));
    // Only the link we created is owned: the record names exactly one entry.
    assert!(record_path(state.path(), &m).is_file());
    assert_eq!(h.remove_symlinks().await.unwrap(), 1);
    assert!(std::fs::symlink_metadata(&second).is_err());
    assert_eq!(std::fs::read(&first).unwrap(), b"mine");
    assert!(!record_path(state.path(), &m).exists());
    h.shutdown().await;
}

/// Delete removes the links of the record whatever the policy is now: the option was turned
/// off after the link was created.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_removes_our_link_after_the_option_was_turned_off() {
    let data = payload();
    let (save, state) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_payload(save.path(), &data);
    let m = meta(&data);
    {
        let session = Session::new(cfg(SymlinkPolicy::Create, Some(state.path())))
            .await
            .unwrap();
        let h = session.add_torrent(m.clone(), save.path()).unwrap();
        seeding(&h, |s| s.symlinks_created == 1).await;
        h.shutdown().await;
    }
    assert!(record_path(state.path(), &m).is_file());

    let session = Session::new(cfg(SymlinkPolicy::Skip, Some(state.path())))
        .await
        .unwrap();
    let h = session.add_torrent(m.clone(), save.path()).unwrap();
    let s = seeding(&h, |_| true).await;
    assert_eq!((s.symlinks_created, s.symlink_errors), (0, 0));
    assert!(is_link(&link_path(save.path())));
    assert_eq!(h.remove_symlinks().await.unwrap(), 1);
    assert!(std::fs::symlink_metadata(link_path(save.path())).is_err());
    assert!(!record_path(state.path(), &m).exists());
    assert_eq!(
        std::fs::read(save.path().join(NAME).join("data/payload.bin")).unwrap(),
        data
    );
    h.shutdown().await;
}

/// Removal by the record verifies like any other: a link the user replaced (other text) is
/// not ours any more and is left alone; the stale record goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removal_by_record_leaves_a_replaced_link_alone() {
    let data = payload();
    let (save, state) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_payload(save.path(), &data);
    let m = meta(&data);
    {
        let session = Session::new(cfg(SymlinkPolicy::Create, Some(state.path())))
            .await
            .unwrap();
        let h = session.add_torrent(m.clone(), save.path()).unwrap();
        seeding(&h, |s| s.symlinks_created == 1).await;
        h.shutdown().await;
    }
    let link = link_path(save.path());
    std::fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink("elsewhere", &link).unwrap();

    let session = Session::new(cfg(SymlinkPolicy::Skip, Some(state.path())))
        .await
        .unwrap();
    let h = session.add_torrent(m.clone(), save.path()).unwrap();
    seeding(&h, |_| true).await;
    assert_eq!(h.remove_symlinks().await.unwrap(), 0);
    assert_eq!(std::fs::read_link(&link).unwrap(), Path::new("elsewhere"));
    assert!(!record_path(state.path(), &m).exists());
    h.shutdown().await;
}

/// Policy `Skip` and no record: nothing is ours, nothing is read or removed, and a link that
/// happens to be identical is left alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn skip_without_a_record_removes_nothing() {
    let data = payload();
    let (save, state) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_payload(save.path(), &data);
    std::fs::create_dir_all(save.path().join(NAME).join("alias")).unwrap();
    std::os::unix::fs::symlink(expected_target(), link_path(save.path())).unwrap();
    let m = meta(&data);
    let session = Session::new(cfg(SymlinkPolicy::Skip, Some(state.path())))
        .await
        .unwrap();
    let h = session.add_torrent(m.clone(), save.path()).unwrap();
    seeding(&h, |_| true).await;
    assert_eq!(h.remove_symlinks().await.unwrap(), 0);
    assert!(
        is_link(&link_path(save.path())),
        "the user's link was removed"
    );
    // No job ran: nothing was written to the record either.
    assert!(!record_path(state.path(), &m).exists());
    h.shutdown().await;
}

fn walk(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                stack.push(path.clone());
            }
            out.push(path);
        }
    }
    out
}

/// Runs one session that checks the torrent, creates its link and shuts it down: the state
/// directory then holds the torrent's records and the save directory the payload and the link.
async fn seed_once(save: &Path, state: &Path, m: &Metainfo) {
    let session = Session::new(cfg(SymlinkPolicy::Create, Some(state)))
        .await
        .unwrap();
    let h = session.add_torrent(m.clone(), save).unwrap();
    seeding(&h, |s| s.symlinks_created == 1).await;
    h.shutdown().await;
}

/// Every file under `<state>/resume` or `<state>/parts` (a missing directory is empty).
fn state_files(state: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for sub in ["resume", "parts"] {
        if let Ok(dir) = std::fs::read_dir(state.join(sub)) {
            out.extend(dir.map(|e| e.unwrap().path()));
        }
    }
    out.sort();
    out
}

/// A torrent with no handle (queued, not started): the record alone removes our link, then
/// the record goes; the payload stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_without_a_handle_gets_its_recorded_link_removed() {
    let data = payload();
    let (save, state) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_payload(save.path(), &data);
    let m = meta(&data);
    seed_once(save.path(), state.path(), &m).await;
    assert!(record_path(state.path(), &m).is_file());
    assert!(is_link(&link_path(save.path())));

    let removed = nt_session::remove_recorded_symlinks(state.path(), &m, save.path())
        .await
        .unwrap();
    assert_eq!(removed, 1);
    assert!(std::fs::symlink_metadata(link_path(save.path())).is_err());
    assert!(!record_path(state.path(), &m).exists());
    assert_eq!(
        std::fs::read(save.path().join(NAME).join("data/payload.bin")).unwrap(),
        data
    );
}

/// The same removal verifies the link like the handle path: one the user replaced stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recorded_removal_without_a_handle_leaves_a_replaced_link_alone() {
    let data = payload();
    let (save, state) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_payload(save.path(), &data);
    let m = meta(&data);
    seed_once(save.path(), state.path(), &m).await;
    let link = link_path(save.path());
    std::fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink("elsewhere", &link).unwrap();

    let removed = nt_session::remove_recorded_symlinks(state.path(), &m, save.path())
        .await
        .unwrap();
    assert_eq!(removed, 0);
    assert_eq!(std::fs::read_link(&link).unwrap(), Path::new("elsewhere"));
    assert!(!record_path(state.path(), &m).exists());
}

/// No record: `Ok(0)`, no disk work (nothing is created in the state directory) and a link
/// that merely looks like ours is left alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recorded_removal_without_a_record_does_nothing() {
    let data = payload();
    let (save, state) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_payload(save.path(), &data);
    std::fs::create_dir_all(save.path().join(NAME).join("alias")).unwrap();
    std::os::unix::fs::symlink(expected_target(), link_path(save.path())).unwrap();
    let m = meta(&data);

    let removed = nt_session::remove_recorded_symlinks(state.path(), &m, save.path())
        .await
        .unwrap();
    assert_eq!(removed, 0);
    assert!(is_link(&link_path(save.path())));
    assert!(std::fs::read_dir(state.path()).unwrap().next().is_none());
    // A save directory that does not exist is the same: nothing to remove.
    let gone = save.path().join("gone");
    assert_eq!(
        nt_session::remove_recorded_symlinks(state.path(), &m, &gone)
            .await
            .unwrap(),
        0
    );
}

/// A plain remove (keep files) deletes every per-torrent file of the state directory, also
/// the ones only some torrents have, and leaves the payload and our link; nothing comes back
/// after the shutdown that preceded it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removing_the_state_keeps_the_payload_and_our_link() {
    let data = payload();
    let (save, state) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_payload(save.path(), &data);
    let m = meta(&data);
    let session = Session::new(cfg(SymlinkPolicy::Create, Some(state.path())))
        .await
        .unwrap();
    let h = session.add_torrent(m.clone(), save.path()).unwrap();
    seeding(&h, |s| s.symlinks_created == 1).await;
    h.shutdown().await;

    let wire = m.info_hash.wire_id();
    for (sub, ext) in [
        ("resume", "info"),
        ("resume", "layers"),
        ("parts", "parts"),
        ("parts", "idx"),
    ] {
        let dir = state.path().join(sub);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(format!("{wire}.{ext}")), b"x").unwrap();
    }
    // A neighbour's files (same extensions, other hash) are not ours to delete.
    let neighbour = "0".repeat(40);
    let mut others = Vec::new();
    for (sub, name) in [
        ("resume", format!("v1-{neighbour}.resume")),
        ("resume", format!("{neighbour}.info")),
        ("resume", format!("{neighbour}.links")),
        ("parts", format!("{neighbour}.parts")),
        ("parts", format!("{neighbour}.idx")),
    ] {
        let path = state.path().join(sub).join(name);
        std::fs::write(&path, b"y").unwrap();
        others.push(path);
    }
    others.sort();
    let before = state_files(state.path());
    assert!(
        before
            .iter()
            .any(|p| p.extension().is_some_and(|e| e == "resume"))
    );
    assert!(
        before
            .iter()
            .any(|p| p.extension().is_some_and(|e| e == "links"))
    );

    session
        .remove_torrent_state(m.info_hash, false)
        .await
        .unwrap();
    assert_eq!(state_files(state.path()), others);
    assert!(is_link(&link_path(save.path())));
    assert_eq!(
        std::fs::read(save.path().join(NAME).join("data/payload.bin")).unwrap(),
        data
    );
    // Removing again (everything missing) is fine.
    session
        .remove_torrent_state(m.info_hash, false)
        .await
        .unwrap();
}

/// After a failed link removal the engine asks to keep the ownership record: everything else
/// goes, the record stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keep_links_leaves_only_the_ownership_record() {
    let data = payload();
    let (save, state) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_payload(save.path(), &data);
    let m = meta(&data);
    let session = Session::new(cfg(SymlinkPolicy::Create, Some(state.path())))
        .await
        .unwrap();
    let h = session.add_torrent(m.clone(), save.path()).unwrap();
    seeding(&h, |s| s.symlinks_created == 1).await;
    h.shutdown().await;
    session
        .remove_torrent_state(m.info_hash, true)
        .await
        .unwrap();
    assert_eq!(
        state_files(state.path()),
        vec![record_path(state.path(), &m)]
    );
}
