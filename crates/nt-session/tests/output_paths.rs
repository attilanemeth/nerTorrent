//! Output path safety of the session (audit M5, M15): torrents of one session never share an
//! output file, empty files are created without following symlinks, and a torrent only seeds
//! once every file has its exact length.

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use nt_metainfo::builder::{BuildOptions as MetainfoOptions, PieceSize, TorrentFormat};
use nt_metainfo::{Magnet, Metainfo};
use nt_session::{AddTorrentError, Session, SessionConfig, TorrentHandle, TorrentState};
use nt_storage::bound::OwnedDirectory;
use nt_storage::create::{BuildInput, BuildOptions, CancellationToken, build_torrent};

const PIECE: usize = 32 * 1024;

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

fn config(listen: Option<SocketAddr>) -> SessionConfig {
    SessionConfig {
        listen_addr: listen,
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        store_buffer_bytes: 1024 * 1024,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

/// Builds a torrent from `files` under `root/content`; a single entry makes a single-file
/// torrent named like the entry. Returns the metainfo and the directory holding the payload.
fn make(root: &Path, files: &[(&str, Vec<u8>)], format: TorrentFormat) -> (Metainfo, PathBuf) {
    let top = root.join("content");
    std::fs::create_dir_all(&top).unwrap();
    for (name, d) in files {
        std::fs::write(top.join(name), d).unwrap();
    }
    let input = if let [(name, _)] = files {
        top.join(name)
    } else {
        top.clone()
    };
    let options = BuildOptions {
        metainfo: MetainfoOptions {
            format,
            piece_size: PieceSize::Bytes(PIECE as u32),
            ..MetainfoOptions::default()
        },
        ..BuildOptions::default()
    };
    let built = build_torrent(
        BuildInput::Path(input),
        options,
        &CancellationToken::default(),
        |_| {},
    )
    .unwrap();
    let meta = Metainfo::from_bytes(&built.torrent.into_bytes()).unwrap();
    let save = if meta.is_single_file() {
        top
    } else {
        root.to_path_buf()
    };
    (meta, save)
}

fn is_conflict(r: &Result<TorrentHandle, AddTorrentError>) -> bool {
    matches!(r, Err(AddTorrentError::PathConflict { .. }))
}

#[tokio::test]
async fn shutdown_cancels_gated_adds_while_the_start_sender_is_alive() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let (meta, _) = make(source.path(), &[("payload", vec![])], TorrentFormat::V1);
    let session = Session::new(config(None)).await.unwrap();
    let (start, gate) = tokio::sync::oneshot::channel();
    let handle = session
        .add_shared_torrent_gated(
            Arc::new(meta.clone()),
            target.path(),
            Default::default(),
            gate,
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), handle.shutdown())
        .await
        .expect("shutdown must cancel the pending file reservation");
    assert!(start.is_closed());
    assert!(!target.path().join("payload").exists());
    let replacement = session.add_torrent(meta.clone(), target.path()).unwrap();
    replacement.shutdown().await;

    let magnet =
        Magnet::parse(&format!("magnet:?xt=urn:btih:{}", meta.info_hash.wire_id())).unwrap();
    let (start, gate) = tokio::sync::oneshot::channel();
    let handle = session
        .add_magnet_gated(
            magnet.clone(),
            target.path(),
            Default::default(),
            |_, _| panic!("the gated magnet must stay unresolved"),
            gate,
        )
        .unwrap();
    let directories = tokio::time::timeout(
        Duration::from_secs(2),
        handle.shutdown_with_directory_snapshot(),
    )
    .await
    .expect("shutdown must cancel the pending magnet reservation");
    assert!(directories.is_empty());
    assert!(start.is_closed());
    session.add_magnet(magnet, target.path()).unwrap();
    session.shutdown().await;
}

#[tokio::test]
async fn directory_snapshot_survives_shutdown_and_does_not_hold_the_output_claim() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let (meta, _) = make(
        source.path(),
        &[("one", vec![]), ("two", vec![])],
        TorrentFormat::V1,
    );
    let session = Session::new(config(None)).await.unwrap();
    let mut handle = session.add_torrent(meta.clone(), target.path()).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(5), handle.wait_complete())
            .await
            .unwrap()
            .is_durable_complete()
    );
    let live: Vec<OwnedDirectory> = handle.payload_directory_snapshot().await;
    let stopped: Vec<OwnedDirectory> = handle.shutdown_with_directory_snapshot().await;
    let replacement = session.add_torrent(meta, target.path()).unwrap();
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].0, Path::new("content"));
    assert_eq!(stopped, live);
    assert!(handle.payload_directory_snapshot().await.is_empty());
    replacement.shutdown().await;
    session.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn second_torrent_with_the_same_output_file_is_refused_until_the_first_is_removed() {
    let (r1, r2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, _) = make(
        r1.path(),
        &[("same.bin", data(PIECE, 1))],
        TorrentFormat::V1,
    );
    let (b, _) = make(
        r2.path(),
        &[("same.bin", data(PIECE, 2))],
        TorrentFormat::V1,
    );
    assert_ne!(a.info_hash, b.info_hash);
    let save = tempfile::tempdir().unwrap();
    let session = Session::new(config(None)).await.unwrap();
    let first = session.add_torrent(a, save.path()).unwrap();
    // Another spelling of the same directory conflicts too.
    let again = session.add_torrent(b.clone(), save.path().join("."));
    assert!(is_conflict(&again), "{again:?}");
    // A different save directory is independent.
    let other = tempfile::tempdir().unwrap();
    let elsewhere = session.add_torrent(b.clone(), other.path()).unwrap();
    elsewhere.shutdown().await;
    first.shutdown().await;
    session.add_torrent(b, save.path()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_versus_directory_of_the_same_name_conflicts_both_ways() {
    let (r1, r2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    // Single file `content` against the directory `content/` of a multi-file torrent.
    let (file, _) = make(r1.path(), &[("content", data(PIECE, 1))], TorrentFormat::V1);
    let (dir, _) = make(
        r2.path(),
        &[("x.bin", data(PIECE, 2)), ("y.bin", data(10, 3))],
        TorrentFormat::V1,
    );
    assert_eq!(file.name, dir.name);
    let save = tempfile::tempdir().unwrap();

    let session = Session::new(config(None)).await.unwrap();
    let h = session.add_torrent(file.clone(), save.path()).unwrap();
    assert!(is_conflict(&session.add_torrent(dir.clone(), save.path())));
    h.shutdown().await;

    let h = session.add_torrent(dir, save.path()).unwrap();
    assert!(is_conflict(&session.add_torrent(file, save.path())));
    h.shutdown().await;
}

/// A magnet whose metadata turns out to collide with a running torrent ends in `Error` when
/// the metadata is adopted, before any storage is opened.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn magnet_whose_metadata_conflicts_fails_at_adoption() {
    let (r1, r2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (served, content) = make(
        r1.path(),
        &[("same.bin", data(PIECE, 1))],
        TorrentFormat::V1,
    );
    let (blocker, _) = make(
        r2.path(),
        &[("same.bin", data(PIECE, 2))],
        TorrentFormat::V1,
    );
    let seeder = Session::new(config(Some("127.0.0.1:0".parse().unwrap())))
        .await
        .unwrap();
    let addr = seeder.local_addr().unwrap();
    let mut seed = seeder.add_torrent(served.clone(), &content).unwrap();
    assert_eq!(
        seed.wait_active_seeding().await.state,
        TorrentState::Seeding
    );

    let save = tempfile::tempdir().unwrap();
    let session = Session::new(config(None)).await.unwrap();
    let _blocker = session.add_torrent(blocker, save.path()).unwrap();
    let mut h = session
        .add_magnet(
            Magnet {
                info_hash: served.info_hash,
                display_name: None,
                trackers: Vec::new(),
                web_seeds: Vec::new(),
                peers: vec![addr],
                select_only: Vec::new(),
            },
            save.path(),
        )
        .unwrap();
    let st = tokio::time::timeout(Duration::from_secs(30), h.wait_complete())
        .await
        .expect("timed out");
    assert_eq!(st.state, TorrentState::Error, "{st:?}");
    let why = st.error.unwrap_or_default();
    assert!(why.contains("conflict"), "{why}");
    assert!(!save.path().join("same.bin").exists());
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_file_creation_does_not_follow_a_symlinked_parent() {
    let root = tempfile::tempdir().unwrap();
    let files = [("a.bin", data(PIECE, 1)), ("empty.bin", Vec::new())];
    let (meta, _) = make(root.path(), &files, TorrentFormat::V2);
    let save = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink(outside.path(), save.path().join(&meta.name)).unwrap();
    let session = Session::new(config(None)).await.unwrap();
    // The handle-bound storage refuses the symlinked parent while reserving the paths, so
    // the add itself fails (an `Error` state later would be acceptable too).
    match session.add_torrent(meta, save.path()) {
        Err(AddTorrentError::Output(_)) => {}
        Err(e) => panic!("{e:?}"),
        Ok(mut h) => {
            let st = tokio::time::timeout(Duration::from_secs(30), h.wait_complete())
                .await
                .expect("timed out");
            assert_eq!(st.state, TorrentState::Error, "{st:?}");
        }
    }
    assert_eq!(std::fs::read_dir(outside.path()).unwrap().count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_empty_file_is_created_and_the_complete_torrent_seeds() {
    let root = tempfile::tempdir().unwrap();
    let files = [("a.bin", data(PIECE, 1)), ("empty.bin", Vec::new())];
    let (meta, content_save) = make(root.path(), &files, TorrentFormat::V2);
    // Payload present, but the empty file was never written to the save directory.
    let save = tempfile::tempdir().unwrap();
    let dir = save.path().join(&meta.name);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::copy(
        content_save.join("content").join("a.bin"),
        dir.join("a.bin"),
    )
    .unwrap();
    let session = Session::new(config(None)).await.unwrap();
    let mut h = session.add_torrent(meta, save.path()).unwrap();
    let st = tokio::time::timeout(Duration::from_secs(30), h.wait_complete())
        .await
        .expect("timed out");
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    assert_eq!(std::fs::metadata(dir.join("empty.bin")).unwrap().len(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_over_long_file_never_enters_seeding() {
    let root = tempfile::tempdir().unwrap();
    let files = [("a.bin", data(PIECE * 2, 1)), ("b.bin", data(100, 2))];
    let (meta, save) = make(root.path(), &files, TorrentFormat::V1);
    // Every piece verifies, but the file carries trailing bytes.
    let long = root.path().join("content").join("b.bin");
    let mut bytes = std::fs::read(&long).unwrap();
    bytes.extend_from_slice(b"trailing");
    std::fs::write(&long, bytes).unwrap();
    let session = Session::new(config(None)).await.unwrap();
    let mut h = session.add_torrent(meta, save).unwrap();
    let st = tokio::time::timeout(Duration::from_secs(30), h.wait_complete())
        .await
        .expect("timed out");
    assert_eq!(st.state, TorrentState::Error, "{st:?}");
    assert!(st.error.unwrap_or_default().contains("not intact"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_nonempty_file_where_an_empty_one_belongs_does_not_seed() {
    let root = tempfile::tempdir().unwrap();
    let files = [("a.bin", data(PIECE, 1)), ("e.bin", Vec::new())];
    let (meta, save) = make(root.path(), &files, TorrentFormat::V1);
    std::fs::write(root.path().join("content").join("e.bin"), b"junk").unwrap();
    let session = Session::new(config(None)).await.unwrap();
    let mut h = session.add_torrent(meta, save).unwrap();
    let st = tokio::time::timeout(Duration::from_secs(30), h.wait_complete())
        .await
        .expect("timed out");
    assert_eq!(st.state, TorrentState::Error, "{st:?}");
}

/// The save root is bound when the torrent is added: renaming the directory and putting a
/// symlink (or another directory) at its old path afterwards must not redirect the writes.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn swapping_the_save_root_after_the_reservation_does_not_redirect_writes() {
    for use_symlink in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let files = [("a.bin", data(PIECE * 3, 1)), ("b.bin", data(PIECE, 2))];
        let (meta, seed_save) = make(root.path(), &files, TorrentFormat::V1);
        let seeder = Session::new(config(Some("127.0.0.1:0".parse().unwrap())))
            .await
            .unwrap();
        let addr = seeder.local_addr().unwrap();
        let mut seed = seeder.add_torrent(meta.clone(), &seed_save).unwrap();
        assert_eq!(
            seed.wait_active_seeding().await.state,
            TorrentState::Seeding
        );

        let base = tempfile::tempdir().unwrap();
        let save = base.path().join("save");
        let moved = base.path().join("moved");
        let evil = base.path().join("evil");
        std::fs::create_dir_all(&evil).unwrap();
        // The root exists, so a by-path storage would accept it and then follow the swap.
        std::fs::create_dir_all(&save).unwrap();
        let session = Session::new(config(None)).await.unwrap();
        let mut h = session.add_torrent(meta.clone(), &save).unwrap();
        // The root is bound and reserved; now swap what its pathname points at.
        std::fs::rename(&save, &moved).unwrap();
        if use_symlink {
            std::os::unix::fs::symlink(&evil, &save).unwrap();
        } else {
            std::fs::create_dir(&save).unwrap();
        }
        h.add_peers(vec![addr]).await;
        let st = tokio::time::timeout(Duration::from_secs(30), h.wait_complete())
            .await
            .expect("timed out");
        assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
        for dir in [&evil, &save] {
            assert_eq!(std::fs::read_dir(dir).unwrap().count(), 0, "{dir:?}");
        }
        let got = std::fs::read(moved.join(&meta.name).join("a.bin")).unwrap();
        assert_eq!(got, files[0].1);
        let got = std::fs::read(moved.join(&meta.name).join("b.bin")).unwrap();
        assert_eq!(got, files[1].1);
    }
}

/// `add_torrent_async` gives the same results as `add_torrent`: success, `Duplicate` and
/// `PathConflict`, and it binds the save root like the sync call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn add_torrent_async_matches_add_torrent() {
    let (r1, r2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, _) = make(
        r1.path(),
        &[("same.bin", data(PIECE, 1))],
        TorrentFormat::V1,
    );
    let (b, _) = make(
        r2.path(),
        &[("same.bin", data(PIECE, 2))],
        TorrentFormat::V1,
    );
    let save = tempfile::tempdir().unwrap();
    let missing = save.path().join("new/dir");
    let session = Session::new(config(None)).await.unwrap();

    let first = session
        .add_torrent_async(a.clone(), save.path())
        .await
        .unwrap();
    assert_eq!(first.info_hash(), a.info_hash.wire_id());
    let dup = session.add_torrent_async(a.clone(), save.path()).await;
    let dup_sync = session.add_torrent(a.clone(), save.path());
    assert!(matches!(dup, Err(AddTorrentError::Duplicate)), "{dup:?}");
    assert!(matches!(dup_sync, Err(AddTorrentError::Duplicate)));
    let conflict = session.add_torrent_async(b.clone(), save.path()).await;
    assert!(is_conflict(&conflict), "{conflict:?}");
    assert!(is_conflict(&session.add_torrent(b.clone(), save.path())));
    first.shutdown().await;

    // A missing save root is created, as by the sync call.
    let h = session.add_torrent_async(b, &missing).await.unwrap();
    assert!(missing.is_dir());
    h.shutdown().await;
}
