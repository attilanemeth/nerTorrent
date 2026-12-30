//! Read-only cross-seeds retain independent swarms over a shared payload.
#![allow(clippy::unwrap_used)]

use nt_bencode::OwnedValue as V;
use nt_metainfo::Metainfo;
use nt_session::{AddTorrentOptions, Session, SessionConfig, TorrentHandle, TorrentState};
use std::{fs, time::Duration};

fn torrent(source: &str, data: &[u8]) -> Metainfo {
    let pieces: Vec<u8> = data
        .chunks(16384)
        .flat_map(|piece| nt_hash::sha1(piece).0)
        .collect();
    let info = V::dict()
        .with("name", "shared.bin")
        .with("length", data.len() as i64)
        .with("piece length", 16384i64)
        .with("pieces", pieces)
        .with("source", source);
    Metainfo::from_bytes(&V::dict().with("info", info).to_bytes()).unwrap()
}

fn config() -> SessionConfig {
    SessionConfig {
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        enable_trackers: false,
        enable_dht: false,
        enable_lsd: false,
        enable_pex: false,
        enable_portmap: false,
        preallocation: nt_session::Preallocation::Full,
        ..Default::default()
    }
}

fn options() -> AddTorrentOptions {
    AddTorrentOptions {
        seed_only: true,
        ..Default::default()
    }
}

#[tokio::test]
async fn seed_only_recheck_recovers_repaired_missing_and_corrupt_payload() {
    for initial in [None, Some(b"wrong".as_slice())] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("shared.bin");
        if let Some(bytes) = initial {
            fs::write(&path, bytes).unwrap();
        }
        let session = Session::new(config()).await.unwrap();
        let mut handle = session
            .add_torrent_with_options(torrent("repair", b"right"), root.path(), options())
            .unwrap();
        let before = settled(&handle).await;
        assert_eq!(before.state, TorrentState::Error);
        fs::write(&path, b"right").unwrap();
        handle.recheck().await.unwrap();
        let after = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let stats = handle.stats();
                if stats.state == TorrentState::Seeding && stats.is_durable_complete() {
                    break stats;
                }
                assert!(
                    handle.changed().await,
                    "torrent stopped before repaired data was checked"
                );
            }
        })
        .await
        .unwrap();
        assert_eq!(before.pieces_have, 0);
        assert_eq!(after.pieces_rechecked, after.pieces_total);
        assert_eq!(after.downloaded, 0);
        assert_eq!(fs::read(path).unwrap(), b"right");
        session.shutdown().await;
    }
}

async fn settled(handle: &TorrentHandle) -> nt_session::TorrentStats {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let stats = handle.stats();
            if matches!(stats.state, TorrentState::Seeding | TorrentState::Error) {
                return stats;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn seed_only_shared_payload_serves_two_distinct_swarms_and_rechecks() {
    let root = tempfile::tempdir().unwrap();
    let data: Vec<u8> = (0..65536).map(|i| (i % 251) as u8).collect();
    fs::write(root.path().join("shared.bin"), &data).unwrap();
    let session = Session::new(config()).await.unwrap();
    let a = torrent("one", &data);
    let b = torrent("two", &data);
    assert_ne!(a.info_hash, b.info_hash);
    let first = session
        .add_torrent_with_options(a.clone(), root.path(), options())
        .unwrap();
    let second = session
        .add_torrent_with_options(b.clone(), root.path(), options())
        .unwrap();
    for handle in [&first, &second] {
        let stats = settled(handle).await;
        assert_eq!(stats.state, TorrentState::Seeding, "{stats:?}");
        assert_eq!(stats.downloaded, 0);
    }
    assert!(
        session
            .add_torrent(torrent("writer", &data), root.path())
            .is_err()
    );
    first.recheck().await.unwrap();
    assert_eq!(settled(&first).await.state, TorrentState::Seeding);
    assert!(first.move_storage(root.path().join("moved")).await.is_err());
    assert!(!root.path().join("moved").exists());
    // Both independent info hashes must actually serve a peer.
    for meta in [a, b] {
        let destination = tempfile::tempdir().unwrap();
        let peer = Session::new(config()).await.unwrap();
        let mut download = peer.add_torrent(meta, destination.path()).unwrap();
        download
            .add_peers(vec![session.local_addr().unwrap()])
            .await;
        // Seeding alone can precede the flush and publication of shared.bin.part.
        let completed = tokio::time::timeout(Duration::from_secs(30), download.wait_complete())
            .await
            .expect("cross-seed download did not become durable");
        assert_eq!(completed.state, TorrentState::Seeding, "{completed:?}");
        assert!(completed.is_durable_complete(), "{completed:?}");
        assert_eq!(
            fs::read(destination.path().join("shared.bin")).unwrap(),
            data
        );
        peer.shutdown().await;
    }
    assert_eq!(fs::read(root.path().join("shared.bin")).unwrap(), data);
    session.shutdown().await;
}

#[tokio::test]
async fn seed_only_bad_or_missing_payload_never_downloads_or_allocates() {
    for content in [None, Some(b"bad".as_slice()), Some(b"wrong".as_slice())] {
        let root = tempfile::tempdir().unwrap();
        if let Some(content) = content {
            fs::write(root.path().join("shared.bin"), content).unwrap();
        }
        let session = Session::new(config()).await.unwrap();
        let handle = session
            .add_torrent_with_options(torrent("one", b"right"), root.path(), options())
            .unwrap();
        let stats = settled(&handle).await;
        assert_eq!(stats.state, TorrentState::Error, "{stats:?}");
        assert_eq!(stats.downloaded, 0);
        assert_eq!(
            fs::read(root.path().join("shared.bin")).ok().as_deref(),
            content
        );
        handle.resume().await.unwrap();
        handle.recheck().await.unwrap();
        assert_eq!(settled(&handle).await.state, TorrentState::Error);
        assert_eq!(
            fs::read(root.path().join("shared.bin")).ok().as_deref(),
            content
        );
        session.shutdown().await;
    }
}

#[tokio::test]
async fn seed_only_cannot_share_a_live_writer() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("shared.bin"), b"right").unwrap();
    let session = Session::new(config()).await.unwrap();
    let writer = session
        .add_torrent(torrent("writer", b"right"), root.path())
        .unwrap();
    assert_eq!(settled(&writer).await.state, TorrentState::Seeding);
    assert!(
        session
            .add_torrent_with_options(torrent("reader", b"right"), root.path(), options())
            .is_err()
    );
    session.shutdown().await;
}

#[tokio::test]
async fn seed_only_restart_reuses_verified_canonical_and_partial_payloads() {
    for partial in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let state = tempfile::tempdir().unwrap();
        let data = vec![7; 32768];
        let canonical = root.path().join("shared.bin");
        let physical = if partial {
            root.path().join("shared.bin.part")
        } else {
            canonical.clone()
        };
        fs::write(&physical, &data).unwrap();
        let modified = fs::metadata(&physical).unwrap().modified().unwrap();
        let cfg = || SessionConfig {
            state_dir: Some(state.path().to_path_buf()),
            ..config()
        };
        let meta = torrent("checkpoint", &data);
        let session = Session::new(cfg()).await.unwrap();
        let handle = session
            .add_torrent_with_options(meta.clone(), root.path(), options())
            .unwrap();
        let first = settled(&handle).await;
        assert_eq!(first.state, TorrentState::Seeding);
        assert_eq!(first.pieces_rechecked, 2);
        session.shutdown().await;

        let session = Session::new(cfg()).await.unwrap();
        let handle = session
            .add_torrent_with_options(meta, root.path(), options())
            .unwrap();
        let restored = settled(&handle).await;
        assert_eq!(restored.state, TorrentState::Seeding, "{restored:?}");
        assert_eq!(restored.pieces_resumed, 2);
        assert_eq!(restored.pieces_rechecked, 0);
        assert_eq!(restored.downloaded, 0);
        handle.pause().await.unwrap();
        handle.resume().await.unwrap();
        assert_eq!(settled(&handle).await.pieces_rechecked, 0);
        handle.recheck().await.unwrap();
        let rechecked = settled(&handle).await;
        assert_eq!(rechecked.state, TorrentState::Seeding);
        assert_eq!(rechecked.pieces_rechecked, 2);
        assert_eq!(fs::read(&physical).unwrap(), data);
        assert_eq!(
            fs::metadata(&physical).unwrap().modified().unwrap(),
            modified
        );
        if partial {
            assert!(!canonical.exists());
        }
        session.shutdown().await;
    }
}

#[tokio::test]
async fn seed_only_restart_checks_changed_payload_and_missing_checkpoints() {
    for case in ["changed-file", "missing-file", "missing-checkpoint"] {
        let root = tempfile::tempdir().unwrap();
        let state = tempfile::tempdir().unwrap();
        let path = root.path().join("shared.bin");
        fs::write(&path, b"right").unwrap();
        let cfg = || SessionConfig {
            state_dir: Some(state.path().to_path_buf()),
            ..config()
        };
        let meta = torrent("checkpoint", b"right");
        let session = Session::new(cfg()).await.unwrap();
        let handle = session
            .add_torrent_with_options(meta.clone(), root.path(), options())
            .unwrap();
        assert_eq!(settled(&handle).await.state, TorrentState::Seeding);
        session.shutdown().await;
        match case {
            "changed-file" => {
                let modified = fs::metadata(&path).unwrap().modified().unwrap();
                fs::write(&path, b"wrong").unwrap();
                fs::File::options()
                    .write(true)
                    .open(&path)
                    .unwrap()
                    .set_times(fs::FileTimes::new().set_modified(modified + Duration::from_secs(5)))
                    .unwrap();
            }
            "missing-file" => fs::remove_file(&path).unwrap(),
            "missing-checkpoint" => {
                nt_resume::remove(&state.path().join("resume"), meta.info_hash).unwrap();
            }
            _ => unreachable!(),
        }
        let session = Session::new(cfg()).await.unwrap();
        let handle = session
            .add_torrent_with_options(meta, root.path(), options())
            .unwrap();
        let restored = settled(&handle).await;
        assert_eq!(restored.pieces_resumed, 0, "{case}");
        assert_eq!(restored.downloaded, 0, "{case}");
        if case == "missing-checkpoint" {
            assert_eq!(restored.state, TorrentState::Seeding);
            assert_eq!(restored.pieces_rechecked, 1);
        } else {
            assert_eq!(restored.state, TorrentState::Error, "{restored:?}");
            assert_eq!(restored.pieces_have, 0);
        }
        session.shutdown().await;
    }
}

#[tokio::test]
async fn seed_only_explicit_recheck_ignores_an_unchanged_checkpoint_timestamp() {
    let root = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let path = root.path().join("shared.bin");
    fs::write(&path, b"right").unwrap();
    let cfg = || SessionConfig {
        state_dir: Some(state.path().to_path_buf()),
        ..config()
    };
    let session = Session::new(cfg()).await.unwrap();
    let handle = session
        .add_torrent_with_options(torrent("one", b"right"), root.path(), options())
        .unwrap();
    assert_eq!(settled(&handle).await.state, TorrentState::Seeding);
    session.shutdown().await;
    let modified = fs::metadata(&path).unwrap().modified().unwrap();
    fs::write(&path, b"wrong").unwrap();
    fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_times(fs::FileTimes::new().set_modified(modified))
        .unwrap();
    let session = Session::new(cfg()).await.unwrap();
    let handle = session
        .add_torrent_with_options(
            torrent("one", b"right"),
            root.path(),
            AddTorrentOptions {
                start_paused: true,
                ..options()
            },
        )
        .unwrap();
    handle.recheck().await.unwrap();
    let stats = settled(&handle).await;
    assert_eq!(stats.state, TorrentState::Error, "{stats:?}");
    assert_eq!(stats.downloaded, 0);
    assert_eq!(fs::read(path).unwrap(), b"wrong");
    session.shutdown().await;
}

#[tokio::test]
async fn seed_only_hardlinked_payloads_share_but_exclude_writers() {
    let root = tempfile::tempdir().unwrap();
    let a = root.path().join("a");
    let b = root.path().join("b");
    fs::create_dir(&a).unwrap();
    fs::create_dir(&b).unwrap();
    fs::write(a.join("shared.bin"), b"right").unwrap();
    fs::hard_link(a.join("shared.bin"), b.join("shared.bin")).unwrap();
    let session = Session::new(config()).await.unwrap();
    let first = session
        .add_torrent_with_options(torrent("one", b"right"), &a, options())
        .unwrap();
    let second = session
        .add_torrent_with_options(torrent("two", b"right"), &b, options())
        .unwrap();
    assert_eq!(settled(&first).await.state, TorrentState::Seeding);
    assert_eq!(settled(&second).await.state, TorrentState::Seeding);
    assert!(
        session
            .add_torrent(torrent("writer", b"right"), &b)
            .is_err()
    );
    session.shutdown().await;
}

#[tokio::test]
async fn seed_only_multifile_cross_seeds_verify_all_formats_and_empty_files() {
    use nt_metainfo::builder::{PieceSize, TorrentFormat};
    use nt_storage::create::{BuildInput, BuildOptions, CancellationToken, build_torrent};
    let root = tempfile::tempdir().unwrap();
    let payload = root.path().join("shared");
    fs::create_dir(&payload).unwrap();
    fs::write(payload.join("a.bin"), vec![7; 20000]).unwrap();
    fs::write(payload.join("b.bin"), vec![9; 30000]).unwrap();
    fs::write(payload.join("empty"), []).unwrap();
    let session = Session::new(config()).await.unwrap();
    let mut handles = Vec::new();
    for (format, piece_size) in [
        (TorrentFormat::V1, 16384),
        (TorrentFormat::V2, 32768),
        (TorrentFormat::Hybrid, 65536),
    ] {
        let built = build_torrent(
            BuildInput::Path(payload.clone()),
            BuildOptions {
                metainfo: nt_metainfo::builder::BuildOptions {
                    format,
                    piece_size: PieceSize::Bytes(piece_size),
                    ..Default::default()
                },
                ..Default::default()
            },
            &CancellationToken::default(),
            |_| {},
        )
        .unwrap();
        let meta = Metainfo::from_bytes(built.torrent.bytes()).unwrap();
        let handle = session
            .add_torrent_with_options(meta, root.path(), options())
            .unwrap();
        let stats = settled(&handle).await;
        assert_eq!(stats.state, TorrentState::Seeding, "{stats:?}");
        assert_eq!(stats.downloaded, 0);
        handles.push(handle);
    }
    fs::remove_file(payload.join("empty")).unwrap();
    for handle in &handles {
        handle.recheck().await.unwrap();
        assert_eq!(settled(handle).await.state, TorrentState::Error);
        assert!(!payload.join("empty").exists());
    }
    session.shutdown().await;
}
