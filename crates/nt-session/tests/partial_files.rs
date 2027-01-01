//! Physical `.part` names follow verified file completion, independently of torrent completion.

#![allow(clippy::unwrap_used)]

mod common;

use std::{fs, path::Path, time::Duration};

use common::{IO_TIMEOUT, wait_for_stats};
use nt_bencode::OwnedValue as V;
use nt_metainfo::Metainfo;
use nt_session::{
    AddTorrentOptions, FilePriority, Session, SessionConfig, TorrentHandle, TorrentState,
};

const PIECE: usize = 16 * 1024;
const TIMEOUT: Duration = IO_TIMEOUT;

fn config(state: Option<&Path>, listen: bool) -> SessionConfig {
    SessionConfig {
        listen_addr: listen.then(|| "127.0.0.1:0".parse().unwrap()),
        enable_trackers: false,
        enable_dht: false,
        enable_lsd: false,
        enable_pex: false,
        enable_portmap: false,
        state_dir: state.map(Path::to_path_buf),
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..Default::default()
    }
}

fn torrent(files: &[(&str, &[u8])]) -> Metainfo {
    let data: Vec<_> = files
        .iter()
        .flat_map(|(_, data)| data.iter().copied())
        .collect();
    let pieces: Vec<_> = data
        .chunks(PIECE)
        .flat_map(|part| nt_hash::sha1(part).0)
        .collect();
    let info = V::dict()
        .with("name", "payload")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces)
        .with(
            "files",
            files
                .iter()
                .map(|(name, data)| {
                    V::dict()
                        .with("length", data.len() as i64)
                        .with("path", vec![V::from(*name)])
                })
                .collect::<Vec<_>>(),
        );
    Metainfo::from_bytes(&V::dict().with("info", info).to_bytes()).unwrap()
}

fn write(root: &Path, name: &str, data: &[u8]) {
    fs::create_dir_all(root.join("payload")).unwrap();
    fs::write(root.join("payload").join(name), data).unwrap();
}

async fn checked(handle: &TorrentHandle) {
    wait_for_stats(handle, TIMEOUT, "partial-file check", |stats| {
        stats.state != TorrentState::Checking && stats.pieces_rechecked == stats.pieces_total
    })
    .await;
}

async fn published(root: &Path, name: &str) {
    tokio::time::timeout(TIMEOUT, async {
        while !root.join("payload").join(name).exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!root.join("payload").join(format!("{name}.part")).exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn absent_payload_skips_piece_reads_with_and_without_saved_state() {
    let data = vec![3; PIECE * 32];
    for (saved_state, checking_slots) in [(false, 0), (false, 1), (true, 0), (true, 1)] {
        let root = tempfile::tempdir().unwrap();
        let state = tempfile::tempdir().unwrap();
        let mut cfg = config(saved_state.then(|| state.path()), false);
        cfg.queue.active_checking = checking_slots;
        let session = Session::new(cfg).await.unwrap();
        let handle = session
            .add_torrent(torrent(&[("missing.bin", &data)]), root.path())
            .unwrap();
        let stats = wait_for_stats(&handle, TIMEOUT, "empty initial check", |stats| {
            stats.state == TorrentState::Downloading
        })
        .await;
        assert_eq!(stats.pieces_rechecked, 0, "saved_state={saved_state}");
        assert_eq!(stats.pieces_have, 0);
        assert_eq!(stats.verified_bytes, 0);
        assert!(!root.path().join("payload/missing.bin").exists());
        assert!(!root.path().join("payload/missing.bin.part").exists());
        session.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adopted_partial_bytes_are_checked_and_not_downloaded_again() {
    let data: Vec<_> = (0..PIECE * 3 + 19).map(|i| (i % 251) as u8).collect();
    let meta = torrent(&[("a.bin", &data)]);
    let seed_root = tempfile::tempdir().unwrap();
    write(seed_root.path(), "a.bin", &data);
    let seed = Session::new(config(None, true)).await.unwrap();
    let mut seeder = seed.add_torrent(meta.clone(), seed_root.path()).unwrap();
    tokio::time::timeout(TIMEOUT, seeder.wait_complete())
        .await
        .unwrap();

    let root = tempfile::tempdir().unwrap();
    write(root.path(), "a.bin.part", &data[..PIECE * 2]);
    let session = Session::new(config(None, false)).await.unwrap();
    let mut handle = session.add_torrent(meta, root.path()).unwrap();
    checked(&handle).await;
    assert_eq!(handle.stats().pieces_have, 2);
    assert!(!root.path().join("payload/a.bin").exists());
    handle.add_peers(vec![seed.local_addr().unwrap()]).await;
    let done = tokio::time::timeout(TIMEOUT, handle.wait_complete())
        .await
        .unwrap();
    assert!(done.is_durable_complete(), "{done:?}");
    assert_eq!(done.downloaded, (data.len() - PIECE * 2) as u64);
    assert_eq!(fs::read(root.path().join("payload/a.bin")).unwrap(), data);
    assert!(!root.path().join("payload/a.bin.part").exists());
    session.shutdown().await;
    seed.shutdown().await;
}

#[tokio::test]
async fn paused_recheck_publishes_files_only_after_all_shared_pieces_verify() {
    let a = vec![3; PIECE + 5];
    let b = vec![7; PIECE * 2 - 5];
    let meta = torrent(&[("a.bin", &a), ("b.bin", &b)]);
    let root = tempfile::tempdir().unwrap();
    write(root.path(), "a.bin.part", &a);
    let mut damaged = b.clone();
    damaged[0] ^= 1;
    write(root.path(), "b.bin.part", &damaged);
    let session = Session::new(config(None, false)).await.unwrap();
    let handle = session.add_torrent(meta, root.path()).unwrap();
    checked(&handle).await;
    assert_eq!(handle.stats().pieces_have, 2);
    // a.bin has the right size and every byte, but its shared last piece failed.
    assert!(!root.path().join("payload/a.bin").exists());
    assert!(!root.path().join("payload/b.bin").exists());

    handle.pause().await.unwrap();
    damaged = b.clone();
    *damaged.last_mut().unwrap() ^= 1;
    write(root.path(), "b.bin.part", &damaged);
    handle.recheck().await.unwrap();
    published(root.path(), "a.bin").await;
    assert_eq!(handle.stats().state, TorrentState::Paused);
    assert!(!root.path().join("payload/b.bin").exists());
    assert_eq!(
        fs::read(root.path().join("payload/b.bin.part")).unwrap(),
        damaged
    );

    write(root.path(), "b.bin.part", &b);
    handle.recheck().await.unwrap();
    published(root.path(), "b.bin").await;
    wait_for_stats(&handle, TIMEOUT, "durable paused check", |stats| {
        stats.durable
    })
    .await;
    assert_eq!(handle.stats().state, TorrentState::Paused);
    assert_eq!(handle.stats().downloaded, 0);
    assert_eq!(fs::read(root.path().join("payload/a.bin")).unwrap(), a);
    assert_eq!(fs::read(root.path().join("payload/b.bin")).unwrap(), b);
    session.shutdown().await;
}

#[tokio::test]
async fn restart_reuses_verified_partial_pieces_and_rechecks_changed_files() {
    let data = vec![9; PIECE * 2];
    let meta = torrent(&[("a.bin", &data)]);
    let root = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let mut damaged = data.clone();
    damaged[PIECE] ^= 1;
    write(root.path(), "a.bin.part", &damaged);
    let session = Session::new(config(Some(state.path()), false))
        .await
        .unwrap();
    let handle = session.add_torrent(meta.clone(), root.path()).unwrap();
    checked(&handle).await;
    assert_eq!(handle.stats().pieces_have, 1);
    session.shutdown().await;

    let restarted = Session::new(config(Some(state.path()), false))
        .await
        .unwrap();
    let handle = restarted.add_torrent(meta.clone(), root.path()).unwrap();
    wait_for_stats(&handle, TIMEOUT, "partial-file fast resume", |stats| {
        stats.state == TorrentState::Downloading && stats.pieces_resumed == 1
    })
    .await;
    assert_eq!(handle.stats().pieces_resumed, 1);
    assert_eq!(handle.stats().pieces_rechecked, 0);
    assert_eq!(handle.stats().pieces_have, 1);
    assert!(!root.path().join("payload/a.bin").exists());
    assert_eq!(
        fs::read(root.path().join("payload/a.bin.part")).unwrap(),
        damaged
    );
    restarted.shutdown().await;

    // Repair the formerly missing piece and damage the formerly trusted piece.
    // A changed timestamp must invalidate the whole file, not just missing pieces.
    let part = root.path().join("payload/a.bin.part");
    let modified = fs::metadata(&part).unwrap().modified().unwrap();
    damaged = data.clone();
    damaged[0] ^= 1;
    fs::write(&part, &damaged).unwrap();
    fs::File::options()
        .write(true)
        .open(&part)
        .unwrap()
        .set_modified(modified + Duration::from_secs(5))
        .unwrap();
    let restarted = Session::new(config(Some(state.path()), false))
        .await
        .unwrap();
    let handle = restarted.add_torrent(meta, root.path()).unwrap();
    checked(&handle).await;
    assert_eq!(handle.stats().pieces_resumed, 0);
    assert_eq!(handle.stats().pieces_rechecked, 2);
    assert_eq!(handle.stats().pieces_have, 1);
    assert!(!root.path().join("payload/a.bin").exists());
    assert_eq!(fs::read(&part).unwrap(), damaged);
    restarted.shutdown().await;
}

#[tokio::test]
async fn selected_complete_file_is_published_while_skipped_file_stays_absent() {
    let a = vec![1; PIECE + 3];
    let b = vec![2; PIECE * 2 - 3];
    let meta = torrent(&[("a.bin", &a), ("b.bin", &b)]);
    let root = tempfile::tempdir().unwrap();
    let seed_root = tempfile::tempdir().unwrap();
    write(seed_root.path(), "a.bin", &a);
    write(seed_root.path(), "b.bin", &b);
    let seed = Session::new(config(None, true)).await.unwrap();
    let mut seeder = seed.add_torrent(meta.clone(), seed_root.path()).unwrap();
    tokio::time::timeout(TIMEOUT, seeder.wait_complete())
        .await
        .unwrap();
    let session = Session::new(config(None, false)).await.unwrap();
    let mut handle = session
        .add_torrent_with_options(
            meta,
            root.path(),
            AddTorrentOptions {
                file_priorities: vec![(1, FilePriority::Skip)],
                ..Default::default()
            },
        )
        .unwrap();
    handle.add_peers(vec![seed.local_addr().unwrap()]).await;
    let done = tokio::time::timeout(TIMEOUT, handle.wait_complete())
        .await
        .unwrap();
    assert_eq!(done.state, TorrentState::Finished);
    assert!(done.is_durable_finished());
    assert_eq!(fs::read(root.path().join("payload/a.bin")).unwrap(), a);
    assert!(!root.path().join("payload/a.bin.part").exists());
    assert!(!root.path().join("payload/b.bin").exists());
    assert!(!root.path().join("payload/b.bin.part").exists());
    session.shutdown().await;
    seed.shutdown().await;
}

#[tokio::test]
async fn readonly_seed_adopts_complete_partial_without_publishing_or_modifying_it() {
    let data = vec![5; PIECE + 23];
    let meta = torrent(&[("a.bin", &data)]);
    let root = tempfile::tempdir().unwrap();
    write(root.path(), "a.bin.part", &data);
    let part = root.path().join("payload/a.bin.part");
    let before = fs::metadata(&part).unwrap().modified().unwrap();
    let session = Session::new(config(None, false)).await.unwrap();
    let mut handle = session
        .add_torrent_with_options(
            meta,
            root.path(),
            AddTorrentOptions {
                seed_only: true,
                ..Default::default()
            },
        )
        .unwrap();
    let done = tokio::time::timeout(TIMEOUT, handle.wait_complete())
        .await
        .unwrap();
    assert!(done.is_durable_complete());
    handle.recheck().await.unwrap();
    checked(&handle).await;
    session.shutdown().await;
    assert!(!root.path().join("payload/a.bin").exists());
    assert_eq!(fs::read(&part).unwrap(), data);
    assert_eq!(fs::metadata(part).unwrap().modified().unwrap(), before);
}

#[tokio::test]
async fn canonical_and_partial_present_are_rejected_without_overwriting_either() {
    let data = vec![6; PIECE];
    let meta = torrent(&[("a.bin", &data)]);
    let root = tempfile::tempdir().unwrap();
    write(root.path(), "a.bin", b"existing canonical");
    write(root.path(), "a.bin.part", &data);
    let session = Session::new(config(None, false)).await.unwrap();
    assert!(session.add_torrent(meta, root.path()).is_err());
    assert_eq!(
        fs::read(root.path().join("payload/a.bin")).unwrap(),
        b"existing canonical"
    );
    assert_eq!(
        fs::read(root.path().join("payload/a.bin.part")).unwrap(),
        data
    );
    session.shutdown().await;
}

#[tokio::test]
async fn all_formats_publish_verified_partial_files_and_empty_files_without_materializing_pads() {
    use nt_metainfo::builder::{PieceSize, TorrentFormat};
    use nt_storage::create::{BuildInput, BuildOptions, CancellationToken, build_torrent};

    let source = tempfile::tempdir().unwrap();
    let files = [
        ("a.bin", vec![7; PIECE + 3]),
        ("b.bin", vec![9; PIECE * 2 + 5]),
        ("empty", Vec::new()),
    ];
    for (name, data) in &files {
        write(source.path(), name, data);
    }
    for format in [TorrentFormat::V1, TorrentFormat::V2, TorrentFormat::Hybrid] {
        let built = build_torrent(
            BuildInput::Path(source.path().join("payload")),
            BuildOptions {
                metainfo: nt_metainfo::builder::BuildOptions {
                    format,
                    piece_size: PieceSize::Bytes(PIECE as u32),
                    ..Default::default()
                },
                ..Default::default()
            },
            &CancellationToken::default(),
            |_| {},
        )
        .unwrap();
        let meta = Metainfo::from_bytes(built.torrent.bytes()).unwrap();
        let root = tempfile::tempdir().unwrap();
        for (name, data) in &files {
            write(root.path(), &format!("{name}.part"), data);
        }
        let session = Session::new(config(None, false)).await.unwrap();
        let mut handle = session.add_torrent(meta, root.path()).unwrap();
        let done = tokio::time::timeout(TIMEOUT, handle.wait_complete())
            .await
            .unwrap();
        assert!(done.is_durable_complete(), "{format:?}: {done:?}");
        assert_eq!(done.downloaded, 0);
        for (name, data) in &files {
            assert_eq!(
                fs::read(root.path().join("payload").join(name)).unwrap(),
                *data
            );
            assert!(
                !root
                    .path()
                    .join("payload")
                    .join(format!("{name}.part"))
                    .exists()
            );
        }
        assert_eq!(
            fs::read_dir(root.path().join("payload")).unwrap().count(),
            files.len()
        );
        session.shutdown().await;
    }
}
