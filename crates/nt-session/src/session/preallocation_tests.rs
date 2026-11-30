#![allow(clippy::unwrap_used)]

use std::fs;
use std::time::Duration;

use bytes::Bytes;
use nt_core::PieceIndex;
use nt_metainfo::builder::{BuildOptions as MetaOptions, PieceSize, TorrentFormat};
use nt_storage::Storage;
use nt_storage::create::{BuildInput, BuildOptions, CancellationToken, build_torrent};

use super::*;

const PIECE: usize = 128 * 1024;
const LENGTH: usize = 2 * PIECE;
const PAYLOAD: &str = "payload.bin";
const TIMEOUT: Duration = Duration::from_secs(15);

fn config() -> SessionConfig {
    SessionConfig {
        listen_addr: None,
        utp: UtpPolicy::Disabled,
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        enable_lsd: false,
        enable_webseeds: false,
        disk_threads: 1,
        hasher_threads: 1,
        ..SessionConfig::default()
    }
}

fn metainfo() -> Metainfo {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(PAYLOAD);
    fs::write(&file, vec![1; LENGTH]).unwrap();
    let built = build_torrent(
        BuildInput::Path(file),
        BuildOptions {
            metainfo: MetaOptions {
                piece_size: PieceSize::Bytes(PIECE as u32),
                format: TorrentFormat::V1,
                ..MetaOptions::default()
            },
            ..BuildOptions::default()
        },
        &CancellationToken::default(),
        |_| {},
    )
    .unwrap();
    Metainfo::from_bytes(&built.torrent.into_bytes()).unwrap()
}

async fn wait_for(handle: &mut TorrentHandle, state: TorrentState) -> TorrentStats {
    let stats = tokio::time::timeout(
        TIMEOUT,
        handle
            .stats
            .wait_for(|stats| stats.state == state || stats.state == TorrentState::Error),
    )
    .await
    .expect("torrent did not reach the expected state")
    .unwrap()
    .clone();
    assert_eq!(stats.state, state, "{stats:?}");
    stats
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn full_allocates_blocks_before_download_and_default_sparse_stays_lazy() {
    use std::os::unix::fs::MetadataExt as _;

    let session = Session::new(config()).await.unwrap();
    let meta = metainfo();
    let full_root = tempfile::tempdir().unwrap();
    let mut full = session
        .add_torrent_async_with_options(
            meta.clone(),
            full_root.path(),
            AddTorrentOptions {
                preallocation: Some(Preallocation::Full),
                ..AddTorrentOptions::default()
            },
        )
        .await
        .unwrap();
    let stats = wait_for(&mut full, TorrentState::Downloading).await;
    assert_eq!(stats.pieces_have, 0);
    let stat = fs::metadata(full_root.path().join(PAYLOAD)).unwrap();
    assert_eq!(stat.len(), LENGTH as u64);
    assert!(stat.blocks() * 512 >= LENGTH as u64, "{stat:?}");
    full.shutdown().await;

    let sparse_root = tempfile::tempdir().unwrap();
    let mut sparse = session.add_torrent(meta, sparse_root.path()).unwrap();
    wait_for(&mut sparse, TorrentState::Downloading).await;
    assert!(!sparse_root.path().join(PAYLOAD).exists());
    sparse.shutdown().await;
}

#[tokio::test]
async fn none_allows_partial_writes_and_still_checks_exact_lengths() {
    let session = Session::new(SessionConfig {
        preallocation: Preallocation::Full,
        ..config()
    })
    .await
    .unwrap();
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join(PAYLOAD);
    fs::File::create(&file).unwrap();
    let meta = metainfo();
    let mut handle = session
        .add_torrent_with_options(
            meta.clone(),
            root.path(),
            AddTorrentOptions {
                preallocation: Some(Preallocation::None),
                ..AddTorrentOptions::default()
            },
        )
        .unwrap();
    wait_for(&mut handle, TorrentState::Downloading).await;
    assert_eq!(fs::metadata(&file).unwrap().len(), 0);

    // Supply deterministic pieces on the disk pool so this test needs no peer sockets.
    let prepared = prepare_add(&meta, root.path(), None, SymlinkPolicy::Skip).unwrap();
    let storage: Arc<dyn Storage> = session.shared.bound_storage(prepared, Preallocation::None);
    for (piece, expected) in [(0, PIECE), (1, LENGTH)] {
        let (done, result) = oneshot::channel();
        session
            .shared
            .disk
            .try_submit(nt_storage::DiskJob::Write {
                storage: Arc::clone(&storage),
                piece: PieceIndex(piece),
                offset: 0,
                blocks: vec![Bytes::from(vec![1; PIECE])],
                permit: None,
                on_done: Box::new(move |result| {
                    let _ = done.send(result);
                }),
            })
            .unwrap();
        result.await.unwrap().unwrap();
        assert_eq!(fs::metadata(&file).unwrap().len(), expected as u64);
    }
    let (done, result) = oneshot::channel();
    session
        .shared
        .disk
        .try_submit(nt_storage::DiskJob::Flush {
            storage,
            on_done: Box::new(move |result| {
                let _ = done.send(result);
            }),
        })
        .unwrap();
    result.await.unwrap().unwrap();
    handle.recheck().await.unwrap();
    let stats = tokio::time::timeout(TIMEOUT, handle.wait_complete())
        .await
        .unwrap();
    assert_eq!(stats.state, TorrentState::Seeding, "{stats:?}");

    fs::OpenOptions::new()
        .write(true)
        .open(&file)
        .unwrap()
        .set_len(LENGTH as u64 + 1)
        .unwrap();
    handle.recheck().await.unwrap();
    let stats = wait_for(&mut handle, TorrentState::Error).await;
    assert!(stats.error.unwrap().contains("not intact"));
    handle.shutdown().await;
}

static ENOSPC: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);

#[tokio::test]
async fn full_enospc_reports_the_failing_file_as_a_torrent_error() {
    let session = Session::new(SessionConfig {
        preallocation: Preallocation::Full,
        test_full_allocator: Some(|file, len| {
            assert!(
                std::thread::current()
                    .name()
                    .is_some_and(|name| name.starts_with("nt-disk-"))
            );
            if ENOSPC.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(io::ErrorKind::StorageFull.into());
            }
            file.set_len(len)
        }),
        ..config()
    })
    .await
    .unwrap();
    let root = tempfile::tempdir().unwrap();
    let mut handle = session.add_torrent(metainfo(), root.path()).unwrap();
    let stats = wait_for(&mut handle, TorrentState::Error).await;
    let error = stats.error.unwrap();
    assert!(
        error.contains("preallocate") && error.contains(PAYLOAD),
        "{error}"
    );
    assert_eq!(fs::metadata(root.path().join(PAYLOAD)).unwrap().len(), 0);
    // The error is recoverable: a recheck clears it and allocates again.
    ENOSPC.store(false, std::sync::atomic::Ordering::SeqCst);
    handle.recheck().await.unwrap();
    wait_for(&mut handle, TorrentState::Downloading).await;
    assert_eq!(
        fs::metadata(root.path().join(PAYLOAD)).unwrap().len(),
        LENGTH as u64
    );
    handle.shutdown().await;
}

#[tokio::test]
async fn full_falls_back_on_unsupported_filesystems() {
    let session = Session::new(SessionConfig {
        preallocation: Preallocation::Full,
        test_full_allocator: Some(|_, _| Err(io::ErrorKind::Unsupported.into())),
        ..config()
    })
    .await
    .unwrap();
    let root = tempfile::tempdir().unwrap();
    let mut handle = session.add_torrent(metainfo(), root.path()).unwrap();
    wait_for(&mut handle, TorrentState::Downloading).await;
    assert_eq!(
        fs::metadata(root.path().join(PAYLOAD)).unwrap().len(),
        LENGTH as u64
    );
    handle.shutdown().await;
}

#[tokio::test]
async fn full_magnet_promotion_relocation_and_resume_keep_the_mode() {
    let meta = metainfo();
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let dest = tempfile::tempdir().unwrap();
    let id = meta.info_hash.wire_id();
    let magnet = Magnet::parse(&format!("magnet:?xt=urn:btih:{}", id.to_hex())).unwrap();
    crate::resume::save_info(&crate::resume::dir(state.path()), id, meta.raw_info()).unwrap();
    let session = Session::new(SessionConfig {
        state_dir: Some(state.path().into()),
        ..config()
    })
    .await
    .unwrap();
    let options = AddTorrentOptions {
        preallocation: Some(Preallocation::Full),
        ..AddTorrentOptions::default()
    };
    let mut handle = session
        .add_magnet_with_options(magnet.clone(), root.path(), options.clone())
        .unwrap();
    wait_for(&mut handle, TorrentState::Downloading).await;
    assert_eq!(
        fs::metadata(root.path().join(PAYLOAD)).unwrap().len(),
        LENGTH as u64
    );
    tokio::time::timeout(TIMEOUT, handle.move_storage(dest.path()))
        .await
        .unwrap()
        .unwrap();
    let relocated = dest.path().join(PAYLOAD);
    assert!(!root.path().join(PAYLOAD).exists());
    assert_eq!(fs::metadata(&relocated).unwrap().len(), LENGTH as u64);
    fs::File::create(&relocated).unwrap();
    handle.recheck().await.unwrap();
    wait_for(&mut handle, TorrentState::Downloading).await;
    assert_eq!(fs::metadata(&relocated).unwrap().len(), LENGTH as u64);
    handle.shutdown().await;

    fs::File::create(&relocated).unwrap();
    let mut resumed = session
        .add_magnet_with_options(magnet, dest.path(), options)
        .unwrap();
    wait_for(&mut resumed, TorrentState::Downloading).await;
    assert_eq!(fs::metadata(&relocated).unwrap().len(), LENGTH as u64);
    resumed.shutdown().await;
}
