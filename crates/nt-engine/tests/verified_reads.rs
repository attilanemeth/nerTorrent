//! Verified readers through the public engine API and the real session disk pool.

#![allow(clippy::unwrap_used)]

use std::future::{Future, ready};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::time::Duration;

use nt_api::alert::Alert;
use nt_api::command::{
    Command, CommandErrorCode, CommandOutcome, FilePriority, MetainfoSource, QueueMove,
    StreamingRange,
};
use nt_api::read::{ReadError, ReadMode};
use nt_api::snapshot::TorrentState;
use nt_api::{FileIndex, TorrentId};
use nt_bench::data::{self, Built, Layout};
use nt_engine::{
    Engine, EngineConfig, EngineSettings, MAX_READ_CHUNK, ProxyKind, ProxySettings, VerifiedReader,
};

const TIMEOUT: Duration = Duration::from_secs(20);
const PIECE: u32 = 512 * 1024;
const FIRST: FileIndex = FileIndex(0);

fn settings() -> EngineSettings {
    EngineSettings {
        listen_port: 0,
        enable_portmap: false,
        enable_dht: false,
        enable_lsd: false,
        enable_trackers: false,
        // These scenarios supply data directly on disk and need no peer listener or dial.
        proxy: ProxySettings {
            kind: ProxyKind::Socks5,
            host: "127.0.0.1".into(),
            port: 1,
            force_proxy: true,
            ..ProxySettings::default()
        },
        worker_threads: Some(2),
        ..EngineSettings::default()
    }
}

fn start(work: &Path, settings: EngineSettings) -> Engine {
    Engine::start(EngineConfig {
        state_dir: work.join("state"),
        settings,
    })
    .unwrap()
}

fn playback() -> ReadMode {
    ReadMode::Playback {
        bytes_per_sec: NonZeroU64::new(512 * 1024).unwrap(),
    }
}

fn file(root: &Path, built: &Built, index: usize) -> PathBuf {
    let [dir, name] = Layout::path(index);
    root.join(&built.name).join(dir).join(name)
}

fn fixture(root: &Path, name: &str, sizes: Vec<u64>) -> Built {
    data::build(root, name, &Layout { sizes }, PIECE, 18).unwrap()
}

async fn add(engine: &Engine, root: &Path, built: &Built, paused: bool) -> TorrentId {
    tokio::time::timeout(TIMEOUT, async {
        loop {
            let result = engine
                .command(Command::AddTorrent {
                    root_name: None,
                    path_mappings: Vec::new(),
                    source: MetainfoSource::Bytes(built.torrent.clone()),
                    save_path: root.to_owned(),
                    incomplete_path: None,
                    paused,
                    preallocation: None,
                    file_priorities: vec![],
                    labels: vec![],
                })
                .await;
            match result {
                Ok(CommandOutcome::Added { id }) => break id,
                Err(error) if error.code == CommandErrorCode::Busy => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                other => panic!("expected Added, got {other:?}"),
            }
        }
    })
    .await
    .unwrap()
}

fn state(engine: &Engine, id: TorrentId) -> TorrentState {
    engine.snapshot().torrents[&id].row.state
}

async fn wait_state(engine: &Engine, id: TorrentId, expected: TorrentState) {
    tokio::time::timeout(TIMEOUT, async {
        while state(engine, id) != expected {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("expected {expected:?}, got {:?}", state(engine, id)));
}

async fn open(engine: &Engine, id: TorrentId, file: FileIndex, mode: ReadMode) -> VerifiedReader {
    tokio::time::timeout(TIMEOUT, engine.open_reader(id, file, mode))
        .await
        .unwrap()
        .unwrap()
}

async fn poll_pending(future: std::pin::Pin<&mut impl Future>) {
    tokio::select! {
        biased;
        _ = future => panic!("read completed while expected to wait"),
        () = ready(()) => {}
    }
}

#[tokio::test]
async fn verified_reader_reads_existing_partial_seed_without_changing_its_name() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let built = fixture(root, "partial-seed", vec![u64::from(PIECE) + 37]);
    let canonical = file(root, &built, 0);
    let partial = nt_storage::partial_file_path(&canonical);
    let expected = std::fs::read(&canonical).unwrap();
    std::fs::rename(&canonical, &partial).unwrap();
    let engine = start(root, settings());
    let CommandOutcome::Added { id } = engine
        .command(Command::AddSeed {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(built.torrent),
            save_path: root.to_owned(),
            paused: false,
            labels: Vec::new(),
        })
        .await
        .unwrap()
    else {
        panic!("expected Added");
    };
    wait_state(&engine, id, TorrentState::Seeding).await;
    let mut reader = open(&engine, id, FIRST, ReadMode::Passive).await;
    let mut received = Vec::new();
    while let Some(bytes) = tokio::time::timeout(TIMEOUT, reader.next_chunk())
        .await
        .unwrap()
        .unwrap()
    {
        received.extend_from_slice(&bytes);
    }
    assert_eq!(received, expected);
    assert_eq!(std::fs::read(&partial).unwrap(), expected);
    assert!(!canonical.exists());
    engine.shutdown().await;
}

#[test]
fn bounded_range_reads_and_eof_work_across_runtimes() {
    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let built = fixture(root, "ranges", vec![91, u64::from(PIECE) * 2, 0]);
    let expected = std::fs::read(file(root, &built, 1)).unwrap();
    let engine = start(root, settings());

    let id = runtime().block_on(add(&engine, root, &built, false));
    // Admission returns before verification and queue selection finish. Passive
    // reads need the complete fixture to have entered its running seed state.
    runtime().block_on(wait_state(&engine, id, TorrentState::Seeding));
    let mut reader = runtime().block_on(open(&engine, id, FileIndex(1), ReadMode::Passive));
    std::thread::spawn(move || {
        runtime().block_on(async {
            let start = 17;
            let end = PIECE as usize + 203;
            assert_eq!(reader.file_len(), expected.len() as u64);
            reader
                .seek_range(StreamingRange {
                    offset: start as u64,
                    len: (end - start) as u64,
                })
                .unwrap();
            assert_eq!(
                reader.seek_range(StreamingRange {
                    offset: 1,
                    len: u64::MAX
                }),
                Err(ReadError::InvalidRange)
            );
            let mut cursor = start;
            while let Some(bytes) = tokio::time::timeout(TIMEOUT, reader.next_chunk())
                .await
                .unwrap()
                .unwrap()
            {
                let piece_tail = PIECE as usize - (91 + cursor) % PIECE as usize;
                assert_eq!(
                    bytes.len(),
                    (end - cursor).min(piece_tail).min(MAX_READ_CHUNK)
                );
                assert_eq!(&bytes[..], &expected[cursor..cursor + bytes.len()]);
                cursor += bytes.len();
                assert_eq!(reader.position(), cursor as u64);
            }
            assert_eq!(cursor, end);
            reader
                .seek_range(StreamingRange {
                    offset: reader.file_len(),
                    len: 0,
                })
                .unwrap();
            assert!(reader.next_chunk().await.unwrap().is_none());
        });
    })
    .join()
    .unwrap();

    runtime().block_on(async {
        let mut empty = open(&engine, id, FileIndex(2), ReadMode::Passive).await;
        assert_eq!(empty.file_len(), 0);
        assert!(empty.next_chunk().await.unwrap().is_none());
        assert_eq!(
            engine
                .open_reader(id, FileIndex(u64::MAX), ReadMode::Passive)
                .await
                .unwrap_err(),
            ReadError::InvalidFile
        );
        engine.shutdown().await;
    });
}

#[tokio::test]
async fn cancelled_pull_keeps_its_position_and_a_waiting_read_does_not_block_the_engine() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let built = fixture(root, "wait", vec![u64::from(PIECE)]);
    std::fs::remove_file(file(root, &built, 0)).unwrap();
    let engine = start(root, settings());
    let id = add(&engine, root, &built, false).await;
    wait_state(&engine, id, TorrentState::Downloading).await;
    let mut reader = open(&engine, id, FIRST, ReadMode::Passive).await;
    {
        let pull = reader.next_chunk();
        tokio::pin!(pull);
        poll_pending(pull.as_mut()).await;
        let send = async {
            engine.session_network_status().await.unwrap();
            engine
                .command(Command::SetLabels {
                    id,
                    labels: vec!["while reading".into()],
                })
                .await
                .unwrap();
        };
        tokio::time::timeout(TIMEOUT, send).await.unwrap();
        poll_pending(pull.as_mut()).await;
    }
    assert_eq!(reader.position(), 0);
    let pull = reader.next_chunk();
    tokio::pin!(pull);
    poll_pending(pull.as_mut()).await;
    engine
        .command(Command::SetFilePriority {
            id,
            file_index: FIRST,
            priority: FilePriority::Skip,
        })
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(TIMEOUT, pull).await.unwrap(),
        Err(ReadError::Skipped)
    );
    assert_eq!(
        engine
            .open_reader(id, FIRST, ReadMode::Passive)
            .await
            .unwrap_err(),
        ReadError::Skipped
    );
    engine.shutdown().await;
}

#[tokio::test]
async fn retained_slices_hold_chunk_and_admission_credits_until_the_last_view_drops() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let built = fixture(root, "credits", vec![u64::from(PIECE) * 2]);
    let engine = start(root, settings());
    let id = add(&engine, root, &built, false).await;
    wait_state(&engine, id, TorrentState::Seeding).await;
    let mut reader = open(&engine, id, FIRST, ReadMode::Passive).await;
    let others = [
        open(&engine, id, FIRST, ReadMode::Passive).await,
        open(&engine, id, FIRST, ReadMode::Passive).await,
        open(&engine, id, FIRST, ReadMode::Passive).await,
    ];
    let first = reader.next_chunk().await.unwrap().unwrap();
    let retained = first.slice(10..11);
    let last = retained.clone();
    drop(first);
    let second = reader.next_chunk().await.unwrap().unwrap();
    {
        let third = reader.next_chunk();
        tokio::pin!(third);
        poll_pending(third.as_mut()).await;
        drop(retained);
        poll_pending(third.as_mut()).await;
    }
    assert_eq!(reader.position(), u64::from(PIECE));
    drop(second);
    let third = tokio::time::timeout(TIMEOUT, reader.next_chunk())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    drop(third);
    drop(reader);
    assert_eq!(
        engine
            .open_reader(id, FIRST, ReadMode::Passive)
            .await
            .unwrap_err(),
        ReadError::Busy
    );
    drop(last);
    let _admitted = open(&engine, id, FIRST, ReadMode::Passive).await;
    drop(others);
    engine.shutdown().await;
}

#[tokio::test]
async fn global_admission_is_shared_across_torrents() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let engine = start(root, settings());
    let mut ids = Vec::new();
    for index in 0..5 {
        let built = fixture(root, &format!("admission-{index}"), vec![8]);
        ids.push(add(&engine, root, &built, false).await);
    }
    let mut admitted = Vec::new();
    for &id in &ids[..4] {
        for _ in 0..4 {
            admitted.push(open(&engine, id, FIRST, ReadMode::Passive).await);
        }
    }
    assert_eq!(
        engine
            .open_reader(ids[4], FIRST, ReadMode::Passive)
            .await
            .unwrap_err(),
        ReadError::Busy
    );
    drop(admitted.pop());
    let _replacement = open(&engine, ids[4], FIRST, ReadMode::Passive).await;
    engine.shutdown().await;
}

#[tokio::test]
async fn pause_after_playback_wins_until_a_fresh_seek_and_resume_is_persisted() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let built = fixture(root, "resume", vec![u64::from(PIECE), u64::from(PIECE)]);
    std::fs::remove_file(file(root, &built, 1)).unwrap();
    let engine = start(root, settings());
    let id = add(&engine, root, &built, true).await;
    assert_eq!(
        engine
            .open_reader(id, FIRST, ReadMode::Passive)
            .await
            .unwrap_err(),
        ReadError::Stopped
    );
    assert_eq!(state(&engine, id), TorrentState::Paused);
    let mut player = open(&engine, id, FileIndex(1), playback()).await;
    wait_state(&engine, id, TorrentState::Downloading).await;
    assert!(
        engine
            .drain_alerts(256)
            .await
            .contains(&Alert::TorrentStateChanged {
                id,
                state: TorrentState::Downloading
            })
    );

    {
        let pull = player.next_chunk();
        tokio::pin!(pull);
        poll_pending(pull.as_mut()).await;
        engine.command(Command::Pause { id }).await.unwrap();
        assert_eq!(
            tokio::time::timeout(TIMEOUT, pull).await.unwrap(),
            Err(ReadError::Paused)
        );
    }
    let mut passive = open(&engine, id, FIRST, ReadMode::Passive).await;
    assert_eq!(
        passive.next_chunk().await.unwrap().unwrap().len(),
        MAX_READ_CHUNK
    );
    let mut missing = open(&engine, id, FileIndex(1), ReadMode::Passive).await;
    assert_eq!(missing.next_chunk().await, Err(ReadError::Paused));
    assert_eq!(player.next_chunk().await, Err(ReadError::Paused));
    assert_eq!(state(&engine, id), TorrentState::Paused);
    player
        .seek_range(StreamingRange {
            offset: 0,
            len: 123,
        })
        .unwrap();
    wait_state(&engine, id, TorrentState::Downloading).await;
    drop(player);
    engine.shutdown().await;
    let reopened = start(root, settings());
    wait_state(&reopened, id, TorrentState::Downloading).await;
    reopened.shutdown().await;
}

#[tokio::test]
async fn queued_playback_serves_verified_bytes_and_waits_for_missing_pieces() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let held = fixture(root, "queued", vec![u64::from(PIECE), u64::from(PIECE)]);
    let verified = std::fs::read(file(root, &held, 0)).unwrap();
    let held_path = file(root, &held, 1);
    let payload = std::fs::read(&held_path).unwrap();
    std::fs::write(&held_path, vec![0; payload.len()]).unwrap();
    let blocker = fixture(root, "slot", vec![u64::from(PIECE)]);
    std::fs::remove_file(file(root, &blocker, 0)).unwrap();
    let engine = start(
        root,
        EngineSettings {
            active_downloads: 1,
            ..settings()
        },
    );
    let block = add(&engine, root, &blocker, true).await;
    let id = add(&engine, root, &held, false).await;
    wait_state(&engine, id, TorrentState::Downloading).await;
    engine.command(Command::Pause { id }).await.unwrap();
    engine.command(Command::Resume { id: block }).await.unwrap();
    wait_state(&engine, block, TorrentState::Downloading).await;
    engine
        .command(Command::QueueMove {
            id: block,
            to: QueueMove::Top,
        })
        .await
        .unwrap();

    let mut head = open(&engine, id, FIRST, playback()).await;
    wait_state(&engine, id, TorrentState::Queued).await;
    assert_eq!(
        &tokio::time::timeout(TIMEOUT, head.next_chunk())
            .await
            .unwrap()
            .unwrap()
            .unwrap()[..],
        &verified[..MAX_READ_CHUNK],
    );
    let mut passive = open(&engine, id, FileIndex(1), ReadMode::Passive).await;
    assert_eq!(
        tokio::time::timeout(TIMEOUT, passive.next_chunk())
            .await
            .unwrap(),
        Err(ReadError::Queued)
    );
    let mut reader = open(&engine, id, FileIndex(1), playback()).await;
    reader
        .seek_range(StreamingRange {
            offset: 0,
            len: 100,
        })
        .unwrap();
    let pull = reader.next_chunk();
    tokio::pin!(pull);
    poll_pending(pull.as_mut()).await;
    // Install the missing bytes and let the normal checker verify them after the slot opens.
    std::fs::write(&held_path, &payload).unwrap();
    engine.command(Command::Pause { id: block }).await.unwrap();
    engine.command(Command::Recheck { id }).await.unwrap();
    assert_eq!(
        &tokio::time::timeout(TIMEOUT, pull)
            .await
            .unwrap()
            .unwrap()
            .unwrap()[..],
        &payload[..100]
    );
    engine.shutdown().await;
}

#[tokio::test]
async fn keep_files_removal_and_engine_shutdown_cancel_existing_capabilities() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let built = fixture(root, "lifecycle", vec![u64::from(PIECE)]);
    std::fs::remove_file(file(root, &built, 0)).unwrap();
    let engine = start(root, settings());
    let id = add(&engine, root, &built, false).await;
    wait_state(&engine, id, TorrentState::Downloading).await;
    let mut old = open(&engine, id, FIRST, ReadMode::Passive).await;
    {
        let pull = old.next_chunk();
        tokio::pin!(pull);
        poll_pending(pull.as_mut()).await;
        engine
            .command(Command::Remove {
                id,
                delete_files: false,
            })
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(TIMEOUT, pull).await.unwrap(),
            Err(ReadError::Stopped)
        );
    }
    let next = add(&engine, root, &built, false).await;
    assert_ne!(id, next);
    assert_eq!(old.next_chunk().await, Err(ReadError::Stopped));
    let mut current = open(&engine, next, FIRST, ReadMode::Passive).await;
    let pull = current.next_chunk();
    tokio::pin!(pull);
    poll_pending(pull.as_mut()).await;
    let (result, ()) =
        tokio::time::timeout(TIMEOUT, async { tokio::join!(pull, engine.shutdown()) })
            .await
            .unwrap();
    assert_eq!(result, Err(ReadError::EngineStopped));
}

#[cfg(feature = "test-util")]
#[tokio::test]
async fn removal_publication_refuses_playback_and_rollback_preserves_readers() {
    use nt_engine::RemovalSavePhase;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let built = fixture(root, "rollback-remove", vec![777]);
    let expected = std::fs::read(file(root, &built, 0)).unwrap();
    let engine = start(root, settings());
    let id = add(&engine, root, &built, false).await;
    wait_state(&engine, id, TorrentState::Seeding).await;
    let mut reader = open(&engine, id, FIRST, ReadMode::Passive).await;
    engine.command(Command::Pause { id }).await.unwrap();

    let (entered, release) = engine.gate_removal_save(id, RemovalSavePhase::Publish);
    let removing = engine.command(Command::Remove {
        id,
        delete_files: true,
    });
    tokio::pin!(removing);
    tokio::select! {
        result = &mut removing => panic!("remove finished before the gate: {result:?}"),
        entered = tokio::time::timeout(TIMEOUT, entered) => entered.unwrap().unwrap(),
    }
    assert_eq!(
        tokio::time::timeout(TIMEOUT, engine.open_reader(id, FIRST, playback()))
            .await
            .unwrap()
            .unwrap_err(),
        ReadError::NotFound
    );
    let pull = reader.next_chunk();
    tokio::pin!(pull);
    poll_pending(pull.as_mut()).await;
    release
        .send(Err(std::io::Error::other("reject removal")))
        .unwrap();
    assert_eq!(
        tokio::time::timeout(TIMEOUT, removing)
            .await
            .unwrap()
            .unwrap_err()
            .code,
        CommandErrorCode::Io
    );
    assert_eq!(
        &tokio::time::timeout(TIMEOUT, pull)
            .await
            .unwrap()
            .unwrap()
            .unwrap()[..],
        &expected
    );
    assert_eq!(state(&engine, id), TorrentState::Paused);
    engine.shutdown().await;
}

#[tokio::test]
async fn move_rollback_keeps_the_reader_bound_to_its_original_payload() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let built = fixture(root, "rollback-move", vec![1400, 1100]);
    let expected = std::fs::read(file(root, &built, 0)).unwrap();
    let engine = start(root, settings());
    let id = add(&engine, root, &built, false).await;
    wait_state(&engine, id, TorrentState::Seeding).await;
    let mut reader = open(&engine, id, FIRST, ReadMode::Passive).await;

    let destination = root.join("destination");
    let conflict = file(&destination, &built, 1);
    let rolled_back = file(&destination, &built, 0);
    std::fs::create_dir_all(conflict.parent().unwrap()).unwrap();
    std::fs::write(&conflict, b"different contents").unwrap();
    assert!(
        tokio::time::timeout(
            TIMEOUT,
            engine.command(Command::MoveStorage {
                id,
                save_path: destination,
            })
        )
        .await
        .unwrap()
        .is_err()
    );
    assert_eq!(
        &tokio::time::timeout(TIMEOUT, reader.next_chunk())
            .await
            .unwrap()
            .unwrap()
            .unwrap()[..],
        &expected
    );
    assert_eq!(std::fs::read(conflict).unwrap(), b"different contents");
    assert!(!rolled_back.exists());
    engine.shutdown().await;
}

#[tokio::test]
async fn metadata_holds_refuse_playback_and_short_reads_have_sanitized_errors() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let engine = start(root, settings());
    for (index, awaiting) in [false, true].into_iter().enumerate() {
        let CommandOutcome::Added { id } = engine
            .command(Command::AddMagnet {
                uri: format!("magnet:?xt=urn:btih:{:040x}", index + 10),
                save_path: root.to_owned(),
                incomplete_path: None,
                paused: true,
                preallocation: None,
                select_files_before_download: awaiting,
                file_priorities: vec![],
                labels: vec![],
            })
            .await
            .unwrap()
        else {
            panic!("expected Added");
        };
        let before = state(&engine, id);
        let expected = if awaiting {
            ReadError::Busy
        } else {
            ReadError::NoMetadata
        };
        assert_eq!(
            engine.open_reader(id, FIRST, playback()).await.unwrap_err(),
            expected
        );
        assert_eq!(state(&engine, id), before);
    }

    let save = root.join("short-read");
    let built = fixture(&save, "short", vec![777]);
    let id = add(&engine, &save, &built, false).await;
    wait_state(&engine, id, TorrentState::Seeding).await;
    engine.command(Command::Pause { id }).await.unwrap();
    let mut reader = open(&engine, id, FIRST, ReadMode::Passive).await;
    std::fs::OpenOptions::new()
        .write(true)
        .open(file(&save, &built, 0))
        .unwrap()
        .set_len(0)
        .unwrap();
    assert_eq!(
        tokio::time::timeout(TIMEOUT, reader.next_chunk())
            .await
            .unwrap(),
        Err(ReadError::Io)
    );
    assert_eq!(state(&engine, id), TorrentState::Paused);
    engine.shutdown().await;
}
