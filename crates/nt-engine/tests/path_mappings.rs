//! Persistent local path mappings through the public engine API.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use nt_api::command::{Command, CommandOutcome, MetainfoSource, Preallocation};
use nt_api::read::ReadMode;
use nt_api::snapshot::{TorrentRow, TorrentState};
use nt_api::{FileIndex, TorrentId};
use nt_engine::{Engine, EngineConfig, EngineSettings, ProxyKind, ProxySettings, StartError};
use nt_metainfo::Metainfo;
use nt_metainfo::builder::{PieceSize, TorrentFormat};
use nt_storage::create::{BuildInput, BuildOptions, CancellationToken, build_torrent};

const WIRE_ROOT: &str = "Published collection";
const LOCAL_ROOT: &str = "Existing collection";
const TIMEOUT: Duration = Duration::from_secs(20);

fn config(state: &Path) -> EngineConfig {
    EngineConfig {
        state_dir: state.to_owned(),
        settings: EngineSettings {
            listen_port: 0,
            enable_portmap: false,
            enable_dht: false,
            enable_lsd: false,
            enable_trackers: false,
            proxy: ProxySettings {
                kind: ProxyKind::Socks5,
                host: "127.0.0.1".into(),
                port: 1,
                force_proxy: true,
                ..ProxySettings::default()
            },
            worker_threads: Some(2),
            ..EngineSettings::default()
        },
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn mappings() -> Vec<(String, String)> {
    vec![
        ("nested".into(), "renamed".into()),
        (
            "nested/disc/special.bin".into(),
            "hand-picked/special.local".into(),
        ),
    ]
}

fn write(path: &Path, bytes: &[u8]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, bytes).unwrap();
}

/// Include empty directories as well as file contents when checking import preservation.
fn snapshot(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    fn visit(root: &Path, directory: &Path, entries: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
        for entry in fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let relative = path.strip_prefix(root).unwrap().to_owned();
            if entry.file_type().unwrap().is_dir() {
                entries.insert(relative, None);
                visit(root, &path, entries);
            } else {
                assert!(entry.file_type().unwrap().is_file());
                entries.insert(relative, Some(fs::read(path).unwrap()));
            }
        }
    }
    let mut entries = BTreeMap::new();
    visit(root, root, &mut entries);
    entries
}

fn files(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    snapshot(root)
        .into_iter()
        .filter_map(|(path, bytes)| bytes.map(|bytes| (path, bytes)))
        .collect()
}

fn sentinels(root: &Path) {
    for (path, bytes) in [
        (
            root.join(WIRE_ROOT).join("nested/disc/special.bin"),
            b"unrelated file at the original wire path".as_slice(),
        ),
        (
            root.join(LOCAL_ROOT).join("nested/disc/special.bin"),
            b"unrelated file at the original relative path".as_slice(),
        ),
        (
            root.join(LOCAL_ROOT).join("renamed/disc/unrelated.txt"),
            b"unrelated neighbor inside the mapped directory".as_slice(),
        ),
        (
            root.join("unrelated.txt"),
            b"unrelated save-root file".as_slice(),
        ),
    ] {
        write(&path, bytes);
    }
}

struct Fixture {
    torrent: Vec<u8>,
    payload: BTreeMap<PathBuf, Vec<u8>>,
}

impl Fixture {
    fn new(root: &Path, format: TorrentFormat) -> Self {
        let original = root.join(WIRE_ROOT);
        for (name, bytes) in [
            ("nested/disc/ordinary.bin", vec![7; 20_003]),
            ("nested/disc/special.bin", vec![9; 30_007]),
            ("nested/disc/empty.txt", Vec::new()),
            ("keep.txt", vec![3; 7_001]),
        ] {
            write(&original.join(name), &bytes);
        }
        let built = build_torrent(
            BuildInput::Path(original.clone()),
            BuildOptions {
                metainfo: nt_metainfo::builder::BuildOptions {
                    format,
                    piece_size: PieceSize::Bytes(16 * 1024),
                    ..Default::default()
                },
                ..Default::default()
            },
            &CancellationToken::default(),
            |_| {},
        )
        .unwrap();
        let local = root.join(LOCAL_ROOT);
        fs::rename(original, &local).unwrap();
        fs::rename(local.join("nested"), local.join("renamed")).unwrap();
        fs::create_dir(local.join("hand-picked")).unwrap();
        fs::rename(
            local.join("renamed/disc/special.bin"),
            local.join("hand-picked/special.local"),
        )
        .unwrap();
        let payload = files(root);
        sentinels(root);
        Self {
            torrent: built.torrent.bytes().to_vec(),
            payload,
        }
    }

    fn add(&self, root: &Path) -> Command {
        Command::AddTorrent {
            source: MetainfoSource::Bytes(self.torrent.clone()),
            root_name: Some(LOCAL_ROOT.into()),
            path_mappings: mappings(),
            save_path: root.to_owned(),
            incomplete_path: None,
            paused: true,
            preallocation: Some(Preallocation::Full),
            file_priorities: Vec::new(),
            labels: Vec::new(),
        }
    }
}

fn row(engine: &Engine, id: TorrentId) -> TorrentRow {
    engine.snapshot().torrents[&id].row.clone()
}

fn wait_complete(engine: &Engine, id: TorrentId, state: TorrentState) {
    let start = Instant::now();
    loop {
        let row = row(engine, id);
        if row.state == state && row.progress.as_ppm() == 1_000_000 {
            assert_eq!(row.downloaded, 0);
            assert_eq!(row.total_downloaded, 0);
            return;
        }
        assert!(
            start.elapsed() < TIMEOUT,
            "expected complete {state:?}: {row:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

async fn assert_identity_and_paths(engine: &Engine, id: TorrentId, fixture: &Fixture) {
    let original = Metainfo::from_bytes(&fixture.torrent).unwrap();
    let restored = engine.metainfo(id).await.unwrap().unwrap();
    assert_eq!(restored.info_hash, original.info_hash);
    assert_eq!(restored.raw_info(), original.raw_info());
    assert_eq!(restored.name, original.name);
    assert_eq!(
        restored
            .files
            .iter()
            .map(|file| &file.path)
            .collect::<Vec<_>>(),
        original
            .files
            .iter()
            .map(|file| &file.path)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        row(engine, id).info_hash,
        original.info_hash.wire_id().to_hex()
    );
    let detail = engine.detail(id).await.unwrap();
    let actual: BTreeMap<_, _> = detail
        .files
        .iter()
        .map(|file| (PathBuf::from(&file.path), file.size))
        .collect();
    let expected: BTreeMap<_, _> = fixture
        .payload
        .iter()
        .map(|(path, bytes)| (path.clone(), bytes.len() as u64))
        .collect();
    assert_eq!(actual, expected);
}

async fn assert_verified_reads(engine: &Engine, id: TorrentId, fixture: &Fixture) {
    let meta = engine.metainfo(id).await.unwrap().unwrap();
    for (index, _) in meta.files.iter().enumerate().filter(|(_, file)| !file.pad) {
        let path: PathBuf = meta.storage_file_path(index).iter().collect();
        let mut reader = tokio::time::timeout(
            TIMEOUT,
            engine.open_reader(id, FileIndex(index as u64), ReadMode::Passive),
        )
        .await
        .unwrap()
        .unwrap();
        let mut actual = Vec::new();
        while let Some(bytes) = tokio::time::timeout(TIMEOUT, reader.next_chunk())
            .await
            .unwrap()
            .unwrap()
        {
            actual.extend_from_slice(&bytes);
        }
        assert_eq!(actual, fixture.payload[&path], "{}", path.display());
    }
}

#[test]
fn nested_mapping_survives_verification_move_restart_and_selective_deletion() {
    for format in [TorrentFormat::V1, TorrentFormat::V2, TorrentFormat::Hybrid] {
        let work = tempfile::tempdir().unwrap();
        let source = work.path().join("source");
        let destination = work.path().join("destination");
        let state = work.path().join("state");
        let fixture = Fixture::new(&source, format);
        let before = snapshot(&source);
        let protected_source: BTreeMap<_, _> = files(&source)
            .into_iter()
            .filter(|(path, _)| !fixture.payload.contains_key(path))
            .collect();
        sentinels(&destination);
        let protected_destination = files(&destination);
        let runtime = runtime();
        let engine = Engine::start(config(&state)).unwrap();
        let CommandOutcome::Added { id } = runtime
            .block_on(engine.command(fixture.add(&source)))
            .unwrap()
        else {
            panic!("expected Added");
        };
        assert_eq!(row(&engine, id).state, TorrentState::Paused);
        assert_eq!(snapshot(&source), before, "paused import changed payload");
        runtime.block_on(assert_identity_and_paths(&engine, id, &fixture));
        runtime
            .block_on(engine.command(Command::Recheck { id }))
            .unwrap();
        wait_complete(&engine, id, TorrentState::Paused);
        runtime.block_on(assert_verified_reads(&engine, id, &fixture));
        assert_eq!(snapshot(&source), before, "verification changed payload");

        runtime
            .block_on(engine.command(Command::MoveStorage {
                id,
                save_path: destination.clone(),
            }))
            .unwrap();
        assert_eq!(row(&engine, id).save_path, destination);
        assert_eq!(row(&engine, id).state, TorrentState::Paused);
        assert_eq!(files(&source), protected_source);
        let mut expected_destination = protected_destination.clone();
        expected_destination.extend(fixture.payload.clone());
        assert_eq!(files(&destination), expected_destination);
        runtime.block_on(engine.shutdown());
        drop(engine);

        let saved: serde_json::Value =
            serde_json::from_slice(&fs::read(state.join("torrents.json")).unwrap()).unwrap();
        assert_eq!(
            saved["torrents"][0]["source"]["path_mappings"],
            serde_json::json!(mappings())
        );
        assert_eq!(saved["torrents"][0]["source"]["root_name"], LOCAL_ROOT);
        assert_eq!(
            saved["torrents"][0]["save_path"],
            serde_json::json!(destination)
        );
        let engine = Engine::start(config(&state)).unwrap();
        assert_eq!(row(&engine, id).state, TorrentState::Paused);
        assert_eq!(row(&engine, id).save_path, destination);
        runtime.block_on(assert_identity_and_paths(&engine, id, &fixture));
        let export = work.path().join("export.torrent");
        runtime
            .block_on(engine.save_torrent(id, export.clone()))
            .unwrap();
        assert_eq!(fs::read(export).unwrap(), fixture.torrent);
        runtime
            .block_on(engine.command(Command::Resume { id }))
            .unwrap();
        wait_complete(&engine, id, TorrentState::Seeding);
        runtime.block_on(assert_verified_reads(&engine, id, &fixture));
        assert_eq!(files(&destination), expected_destination);
        runtime
            .block_on(engine.command(Command::Pause { id }))
            .unwrap();
        runtime
            .block_on(engine.command(Command::Remove {
                id,
                delete_files: true,
            }))
            .unwrap();
        runtime.block_on(engine.shutdown());
        drop(engine);
        assert_eq!(files(&destination), protected_destination);
        assert_eq!(files(&source), protected_source);
        let engine = Engine::start(config(&state)).unwrap();
        assert!(engine.snapshot().torrents.is_empty());
        runtime.block_on(engine.shutdown());
        assert_eq!(files(&destination), protected_destination);
    }
}

#[test]
fn removing_a_paused_mapped_torrent_without_files_preserves_the_whole_tree() {
    let work = tempfile::tempdir().unwrap();
    let source = work.path().join("source");
    let state = work.path().join("state");
    let fixture = Fixture::new(&source, TorrentFormat::Hybrid);
    let before = snapshot(&source);
    let runtime = runtime();
    let engine = Engine::start(config(&state)).unwrap();
    let CommandOutcome::Added { id } = runtime
        .block_on(engine.command(fixture.add(&source)))
        .unwrap()
    else {
        panic!("expected Added");
    };
    runtime
        .block_on(engine.command(Command::Remove {
            id,
            delete_files: false,
        }))
        .unwrap();
    runtime.block_on(engine.shutdown());
    assert_eq!(snapshot(&source), before);
}

#[test]
fn invalid_saved_mappings_reject_startup_without_rewriting_library_or_payload() {
    let work = tempfile::tempdir().unwrap();
    let source = work.path().join("source");
    let state = work.path().join("state");
    let fixture = Fixture::new(&source, TorrentFormat::Hybrid);
    let runtime = runtime();
    let engine = Engine::start(config(&state)).unwrap();
    let CommandOutcome::Added { id } = runtime
        .block_on(engine.command(fixture.add(&source)))
        .unwrap()
    else {
        panic!("expected Added");
    };
    runtime.block_on(engine.shutdown());
    drop(engine);
    let list_path = state.join("torrents.json");
    let valid_bytes = fs::read(&list_path).unwrap();
    let valid: serde_json::Value = serde_json::from_slice(&valid_bytes).unwrap();
    let payload_before = snapshot(&source);
    let metadata_before = snapshot(&state.join("torrents"));

    // Both are ordinary invalid edits: an empty destination and a directory mapped onto
    // the unchanged keep.txt file. Startup must preserve the library for correction.
    for destination in ["", "keep.txt"] {
        let mut invalid = valid.clone();
        invalid["torrents"][0]["source"]["path_mappings"][0][1] = serde_json::json!(destination);
        invalid["torrents"][0]["paused"] = serde_json::json!(false);
        let invalid_bytes = serde_json::to_vec_pretty(&invalid).unwrap();
        fs::write(&list_path, &invalid_bytes).unwrap();
        let error = Engine::start(config(&state)).unwrap_err();
        assert!(
            matches!(&error, StartError::Io(error) if error.kind() == std::io::ErrorKind::InvalidData),
            "expected invalid mapped state, got {error}"
        );
        assert_eq!(fs::read(&list_path).unwrap(), invalid_bytes);
        assert!(!state.join("torrents.json.corrupt").exists());
        assert_eq!(snapshot(&source), payload_before);
        assert_eq!(snapshot(&state.join("torrents")), metadata_before);
    }

    fs::write(&list_path, valid_bytes).unwrap();
    let engine = Engine::start(config(&state)).unwrap();
    assert_eq!(row(&engine, id).state, TorrentState::Paused);
    runtime.block_on(assert_identity_and_paths(&engine, id, &fixture));
    runtime.block_on(engine.shutdown());
    assert_eq!(snapshot(&source), payload_before);
}
