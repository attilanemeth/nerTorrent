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
const PARTIAL_PAYLOAD: &str = "payload.bin.part";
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
    metainfo_with_byte(1)
}

fn metainfo_with_byte(byte: u8) -> Metainfo {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(PAYLOAD);
    fs::write(&file, vec![byte; LENGTH]).unwrap();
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
    assert!(!full_root.path().join(PAYLOAD).exists());
    let stat = fs::metadata(full_root.path().join(PARTIAL_PAYLOAD)).unwrap();
    assert_eq!(stat.len(), LENGTH as u64);
    assert!(stat.blocks() * 512 >= LENGTH as u64, "{stat:?}");
    full.shutdown().await;

    let sparse_root = tempfile::tempdir().unwrap();
    let mut sparse = session.add_torrent(meta, sparse_root.path()).unwrap();
    wait_for(&mut sparse, TorrentState::Downloading).await;
    assert!(!sparse_root.path().join(PAYLOAD).exists());
    assert!(!sparse_root.path().join(PARTIAL_PAYLOAD).exists());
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
    let bound = SaveDirectory::open(root.path()).unwrap();
    let prepared = layout_for(&meta, SymlinkPolicy::Skip)
        .unwrap()
        .output_path_keys_in(&bound)
        .unwrap();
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
    assert_eq!(
        fs::metadata(root.path().join(PARTIAL_PAYLOAD))
            .unwrap()
            .len(),
        0
    );
    // The error is recoverable: a recheck clears it and allocates again.
    ENOSPC.store(false, std::sync::atomic::Ordering::SeqCst);
    handle.recheck().await.unwrap();
    wait_for(&mut handle, TorrentState::Downloading).await;
    assert_eq!(
        fs::metadata(root.path().join(PARTIAL_PAYLOAD))
            .unwrap()
            .len(),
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
        fs::metadata(root.path().join(PARTIAL_PAYLOAD))
            .unwrap()
            .len(),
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
        fs::metadata(root.path().join(PARTIAL_PAYLOAD))
            .unwrap()
            .len(),
        LENGTH as u64
    );
    tokio::time::timeout(TIMEOUT, handle.move_storage(dest.path()))
        .await
        .unwrap()
        .unwrap();
    let relocated = dest.path().join(PARTIAL_PAYLOAD);
    assert!(!root.path().join(PAYLOAD).exists());
    assert!(!root.path().join(PARTIAL_PAYLOAD).exists());
    assert_eq!(fs::metadata(&relocated).unwrap().len(), LENGTH as u64);
    let moved = nt_resume::load(&crate::resume::dir(state.path()), meta.info_hash)
        .unwrap()
        .unwrap();
    let dest_volume =
        crate::resume::save_volume(&SaveDirectory::open(dest.path()).unwrap(), dest.path())
            .unwrap();
    assert_eq!(moved.save_path, crate::resume::absolute(dest.path()));
    assert_eq!(moved.save_volume, Some(dest_volume));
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

static VOLUME_ALLOCATIONS: AtomicU64 = AtomicU64::new(0);

fn volume_config(state: &Path) -> SessionConfig {
    SessionConfig {
        state_dir: Some(state.to_path_buf()),
        preallocation: Preallocation::Full,
        test_full_allocator: Some(|file, length| {
            VOLUME_ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
            file.set_len(length)
        }),
        ..config()
    }
}

fn save_volume_checkpoint(
    dir: &Path,
    meta: &Metainfo,
    root: &Path,
    have: nt_core::Bitfield,
    volume: Option<SaveVolume>,
) {
    fs::create_dir_all(dir).unwrap();
    let mut record = nt_resume::ResumeData::new(
        meta.info_hash,
        crate::resume::absolute(root),
        have,
        vec![nt_resume::FileState::default(); meta.files.len()],
    );
    record.save_volume = volume;
    nt_resume::write_atomic(dir, meta.info_hash, &record.encode()).unwrap();
}

fn other_volume(volume: &SaveVolume) -> SaveVolume {
    match volume {
        SaveVolume::UnixMount(_) | SaveVolume::Unix(_) => SaveVolume::Windows(u64::MAX),
        SaveVolume::Windows(id) => SaveVolume::Windows(id ^ (1 << 63)),
    }
}

fn boundary_metainfo() -> Metainfo {
    use nt_bencode::OwnedValue as V;

    let file = |name| {
        V::dict()
            .with("path", V::List(vec![V::from(name)]))
            .with("length", (PIECE / 2) as i64)
    };
    let info = V::dict()
        .with("name", "boundary")
        .with("piece length", PIECE as i64)
        .with("pieces", nt_hash::sha1(&vec![1; PIECE]).0.to_vec())
        .with("files", V::List(vec![file("a"), file("b")]));
    Metainfo::from_bytes(&V::dict().with("info", info).to_bytes()).unwrap()
}

#[tokio::test]
async fn save_volume_blocks_full_allocation_for_cold_file_and_restored_magnet() {
    VOLUME_ALLOCATIONS.store(0, Ordering::Relaxed);
    for magnet in [false, true] {
        let meta = if magnet {
            boundary_metainfo()
        } else {
            metainfo()
        };
        let state = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let dir = crate::resume::dir(state.path());
        let volume =
            crate::resume::save_volume(&SaveDirectory::open(root.path()).unwrap(), root.path())
                .unwrap();
        let expected = other_volume(&volume);
        let have = if magnet {
            // The one verified piece crosses both files, so neither wholly owns it.
            nt_core::Bitfield::full(meta.num_pieces())
        } else {
            nt_core::Bitfield::new(meta.num_pieces())
        };
        let id = meta.info_hash.wire_id();
        crate::resume::save_info(&dir, id, meta.raw_info()).unwrap();
        let session = Session::new(volume_config(state.path())).await.unwrap();
        for (pin, want) in [
            (expected, TorrentState::Error),
            (volume, TorrentState::Downloading),
        ] {
            save_volume_checkpoint(&dir, &meta, root.path(), have.clone(), Some(pin.clone()));
            let before = VOLUME_ALLOCATIONS.load(Ordering::Relaxed);
            let mut handle = if magnet {
                let link = Magnet::parse(&format!("magnet:?xt=urn:btih:{}", id.to_hex())).unwrap();
                session.add_magnet(link, root.path()).unwrap()
            } else {
                session.add_torrent(meta.clone(), root.path()).unwrap()
            };
            let stats = tokio::time::timeout(
                TIMEOUT,
                handle.stats.wait_for(|stats| {
                    matches!(stats.state, TorrentState::Error | TorrentState::Downloading)
                }),
            )
            .await
            .unwrap()
            .unwrap()
            .clone();
            assert_eq!(stats.state, want, "{stats:?}");
            if want == TorrentState::Error {
                assert!(stats.error.unwrap().contains("different volume"));
                assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
                assert_eq!(VOLUME_ALLOCATIONS.load(Ordering::Relaxed), before);
            } else {
                assert!(VOLUME_ALLOCATIONS.load(Ordering::Relaxed) > before);
            }
            handle.shutdown().await;
            assert_eq!(
                nt_resume::load(&dir, meta.info_hash)
                    .unwrap()
                    .unwrap()
                    .save_volume,
                Some(pin)
            );
        }
        session.shutdown().await;
    }
}

#[tokio::test]
async fn damaged_checkpoint_cannot_authorize_full_allocation_at_an_empty_mountpoint() {
    static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);

    let meta = metainfo_with_byte(41);
    let damaged_state = tempfile::tempdir().unwrap();
    let dir = crate::resume::dir(damaged_state.path());
    fs::create_dir(&dir).unwrap();
    let session = Session::new(SessionConfig {
        state_dir: Some(damaged_state.path().to_path_buf()),
        preallocation: Preallocation::Full,
        test_full_allocator: Some(|file, length| {
            ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
            file.set_len(length)
        }),
        ..config()
    })
    .await
    .unwrap();
    let mountpoint = tempfile::tempdir().unwrap();
    let path = mountpoint.path();
    let actual = crate::save_volume(&SaveDirectory::open(path).unwrap(), path).unwrap();

    for (saved, want) in [
        (None, TorrentState::Error),
        (Some(other_volume(&actual)), TorrentState::Error),
        (Some(actual.clone()), TorrentState::Downloading),
    ] {
        nt_resume::write_atomic(&dir, meta.info_hash, b"truncated").unwrap();
        let mut handle = session
            .add_torrent_with_options(
                meta.clone(),
                path,
                AddTorrentOptions {
                    save_location: SaveLocation::Library {
                        volume: saved,
                        create_missing: false,
                    },
                    ..AddTorrentOptions::default()
                },
            )
            .unwrap();
        let reached = tokio::time::timeout(
            TIMEOUT,
            handle.stats.wait_for(|stats| {
                matches!(stats.state, TorrentState::Error | TorrentState::Downloading)
            }),
        )
        .await
        .unwrap()
        .unwrap()
        .state;
        handle.shutdown().await;
        if want == TorrentState::Error {
            assert_eq!(ALLOCATIONS.load(Ordering::Relaxed), 0);
            assert_eq!(fs::read_dir(path).unwrap().count(), 0);
            assert!(matches!(
                nt_resume::load(&dir, meta.info_hash),
                Err(nt_resume::LoadError::Corrupt(_))
            ));
        } else {
            assert_eq!(ALLOCATIONS.load(Ordering::Relaxed), 1);
            let saved = nt_resume::load(&dir, meta.info_hash).unwrap().unwrap();
            assert_eq!(saved.save_volume.as_ref(), Some(&actual));
        }
        assert_eq!(reached, want);
    }
    session.shutdown().await;
}

async fn wait_for_gate(gate: &crate::torrent::write_gate::Gate) {
    let reached = tokio::time::timeout(TIMEOUT, async {
        while gate.entered() == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    if reached.is_err() {
        gate.open();
    }
    reached.expect("blocking job did not reach the gate");
}

#[tokio::test]
async fn cancelled_gated_start_clears_verification_on_retained_handles() {
    use crate::VerificationState;

    let session = Session::new(config()).await.unwrap();
    for shutdown in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let (start, pending) = oneshot::channel();
        let handle = session
            .add_shared_torrent_gated(
                Arc::new(metainfo()),
                root.path(),
                AddTorrentOptions::default(),
                pending,
            )
            .await
            .unwrap();
        let retained = handle.clone();
        assert_eq!(retained.stats().verification, VerificationState::Queued);
        if shutdown {
            tokio::time::timeout(TIMEOUT, handle.shutdown())
                .await
                .unwrap();
        } else {
            drop(start);
        }
        tokio::time::timeout(TIMEOUT, retained.tx.closed())
            .await
            .unwrap();
        assert_eq!(retained.stats().verification, VerificationState::Idle);
        assert_eq!(retained.stats().pieces_rechecked, 0);
        assert!(!root.path().join(PAYLOAD).exists());
    }
    session.shutdown().await;
}

#[tokio::test]
async fn save_volume_is_recorded_after_gated_start_and_before_full_allocation() {
    use crate::torrent::write_gate::{Point, install};

    static RECORD: std::sync::Mutex<Option<(PathBuf, nt_core::InfoHash, SaveVolume)>> =
        std::sync::Mutex::new(None);
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let dir = crate::resume::dir(state.path());
    let meta = Arc::new(metainfo_with_byte(29));
    let expected =
        crate::resume::save_volume(&SaveDirectory::open(root.path()).unwrap(), root.path())
            .unwrap();
    *RECORD.lock().unwrap() = Some((dir.clone(), meta.info_hash, expected.clone()));
    let session = Session::new(SessionConfig {
        state_dir: Some(state.path().into()),
        preallocation: Preallocation::Full,
        test_full_allocator: Some(|file, length| {
            let (dir, hash, volume) = RECORD.lock().unwrap().take().unwrap();
            let saved = nt_resume::load(&dir, hash).unwrap().unwrap();
            assert_eq!(saved.save_volume, Some(volume));
            file.set_len(length)
        }),
        ..config()
    })
    .await
    .unwrap();
    let gate = install(Point::RecordBinding, meta.info_hash.wire_id());
    let (start, pending) = oneshot::channel();
    let mut handle = session
        .add_shared_torrent_gated(
            Arc::clone(&meta),
            root.path(),
            AddTorrentOptions::default(),
            pending,
        )
        .await
        .unwrap();
    assert!(nt_resume::load(&dir, meta.info_hash).unwrap().is_none());
    assert_eq!(gate.entered(), 0);
    let (ack, started) = oneshot::channel();
    start.send(ack).unwrap();
    started.await.unwrap();
    wait_for_gate(&gate).await;
    let payload_before_pin = root.path().join(PARTIAL_PAYLOAD).exists();
    gate.open();
    assert!(!payload_before_pin);
    wait_for(&mut handle, TorrentState::Downloading).await;
    let saved = nt_resume::load(&dir, meta.info_hash).unwrap().unwrap();
    assert_eq!(saved.save_volume, Some(expected));
    assert!(saved.have.none());
    assert!(root.path().join(PARTIAL_PAYLOAD).is_file());
    handle.shutdown().await;
    session.shutdown().await;
}

#[tokio::test]
async fn pause_during_binding_checks_existing_files_and_saves_priorities() {
    use crate::torrent::write_gate::{Point, install};

    let meta = metainfo_with_byte(79);
    let root = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    fs::write(root.path().join(PAYLOAD), vec![79; LENGTH]).unwrap();
    let session = Session::new(SessionConfig {
        state_dir: Some(state.path().into()),
        queue: crate::queue::QueueConfig {
            active_checking: 0,
            ..crate::queue::QueueConfig::default()
        },
        ..config()
    })
    .await
    .unwrap();
    let gate = install(Point::RecordBinding, meta.info_hash.wire_id());
    let mut handle = session
        .add_torrent_async(meta.clone(), root.path())
        .await
        .unwrap();
    wait_for_gate(&gate).await;

    // Both commands reach the torrent actor while the binding write is blocked.
    let commands = tokio::time::timeout(TIMEOUT, async {
        handle.pause().await?;
        let (reply, result) = oneshot::channel();
        let budget = handle.reserve_priority_bytes(0).unwrap();
        handle
            .tx
            .send(TorrentMsg::Select(
                torrent::Change::One(0, FilePriority::High),
                budget,
                reply,
            ))
            .await
            .map_err(|_| TorrentStopped)?;
        handle.pause().await?;
        Ok::<_, TorrentStopped>(result)
    })
    .await;
    gate.open();
    let applied = commands
        .expect("pause and priority commands should arrive")
        .unwrap();
    tokio::time::timeout(TIMEOUT, applied)
        .await
        .expect("queued priority should be applied")
        .unwrap()
        .unwrap();

    let stats = tokio::time::timeout(TIMEOUT, handle.wait_complete())
        .await
        .expect("the paused torrent should check its files without a queue slot");
    assert_eq!(stats.state, TorrentState::Paused);
    assert_eq!(stats.pieces_have, meta.num_pieces());
    handle.shutdown().await;
    let saved = nt_resume::load(&crate::resume::dir(state.path()), meta.info_hash)
        .unwrap()
        .unwrap();
    assert!(saved.paused);
    assert_eq!(saved.have.count_ones(), meta.num_pieces());
    assert_eq!(
        saved.file_priorities,
        [crate::select::priority_byte(FilePriority::High)]
    );
    session.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn save_volume_validation_and_layout_use_the_same_open_directory() {
    use crate::torrent::write_gate::{Point, install};

    let meta = metainfo_with_byte(31);
    let state = tempfile::tempdir().unwrap();
    let parent = tempfile::tempdir().unwrap();
    let root = parent.path().join("save");
    let original = parent.path().join("original");
    fs::create_dir(&root).unwrap();
    let volume = crate::resume::save_volume(&SaveDirectory::open(&root).unwrap(), &root).unwrap();
    save_volume_checkpoint(
        &crate::resume::dir(state.path()),
        &meta,
        &root,
        nt_core::Bitfield::new(meta.num_pieces()),
        Some(volume),
    );
    let gate = install(Point::BoundRoot, meta.info_hash.wire_id());
    let session = Session::new(SessionConfig {
        state_dir: Some(state.path().into()),
        preallocation: Preallocation::Full,
        test_full_allocator: Some(|file, length| file.set_len(length)),
        ..config()
    })
    .await
    .unwrap();

    let add = session.add_torrent_async(meta, &root);
    tokio::pin!(add);
    let mut handle = tokio::select! {
        _ = &mut add => panic!("the bind finished before the pathname swap"),
        () = wait_for_gate(&gate) => {
            let replaced = fs::rename(&root, &original).and_then(|()| fs::create_dir(&root));
            gate.open();
            replaced.unwrap();
            add.await.unwrap()
        }
    };
    wait_for(&mut handle, TorrentState::Downloading).await;
    assert!(original.join(PARTIAL_PAYLOAD).is_file());
    assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
    handle.shutdown().await;
    session.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn legacy_checkpoint_file_stat_error_checks_the_save_root() {
    use crate::torrent::write_gate::{Point, install};

    for (byte, lose_root) in [(113, false), (114, true)] {
        let session_state = tempfile::tempdir().unwrap();
        let parent = tempfile::tempdir().unwrap();
        let save = parent.path().join("save");
        fs::create_dir(&save).unwrap();
        fs::write(save.join(PAYLOAD), vec![byte; LENGTH]).unwrap();
        let meta = metainfo_with_byte(byte);
        let dir = crate::resume::dir(session_state.path());
        let hash = meta.info_hash;
        let shared_config = SessionConfig {
            state_dir: Some(session_state.path().to_path_buf()),
            ..config()
        };
        let session = Session::new(shared_config).await.unwrap();
        let root = SaveDirectory::open(&save).unwrap();
        let layout = layout_for(&meta, SymlinkPolicy::Skip).unwrap();
        let prepared = layout.output_path_keys_in(&root).unwrap();
        let bound = session
            .shared
            .bound_storage(prepared, Preallocation::default());
        let files = crate::resume::file_states(bound.layout(), &stat_fn(&bound));
        let legacy = nt_resume::ResumeData::new(
            hash,
            crate::resume::absolute(&save),
            nt_core::Bitfield::full(meta.num_pieces()),
            files,
        );
        fs::create_dir_all(&dir).unwrap();
        nt_resume::write_atomic(&dir, hash, &legacy.encode()).unwrap();
        let before = nt_resume::load_record(&dir, hash).unwrap().unwrap();
        let gate = install(Point::LegacyPayload, hash.wire_id());
        let add = session.add_torrent_async(meta, &save);
        tokio::pin!(add);
        let added = tokio::select! {
            _ = &mut add => panic!("the bind finished before the payload was replaced"),
            () = wait_for_gate(&gate) => {
                let displaced = parent.path().join("displaced");
                let live = if lose_root { &displaced } else { &save };
                let replaced = (|| {
                    if lose_root {
                        fs::rename(&save, &displaced)?;
                    }
                    fs::remove_file(live.join(PAYLOAD))?;
                    fs::create_dir(live.join(PAYLOAD))
                })();
                gate.open();
                replaced.unwrap();
                add.await
            }
        };
        if lose_root {
            let mut handle = added.unwrap();
            wait_for(&mut handle, TorrentState::Error).await;
            handle.shutdown().await;
            let mut marked = before;
            marked.data.needs_revalidation = true;
            assert_eq!(nt_resume::load_record(&dir, hash).unwrap(), Some(marked));
        } else {
            assert!(matches!(added, Err(AddTorrentError::Output(_))));
            assert_eq!(nt_resume::load_record(&dir, hash).unwrap(), Some(before));
        }
        session.try_shutdown().await.unwrap();
    }
}
