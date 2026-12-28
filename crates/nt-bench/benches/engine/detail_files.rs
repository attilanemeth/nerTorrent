//! Run with `cargo bench -p nt-bench --bench engine -- detail_files`.

use std::hint::black_box;

use criterion::Criterion;
use nt_api::command::{Command, CommandOutcome, FilePriority, MetainfoSource};
use nt_api::{FileIndex, TorrentId};
use nt_core::PieceIndex;
use nt_engine::{Engine, EngineConfig, EngineSettings, ProxyKind, ProxySettings};
use nt_metainfo::builder::{
    BuildOptions, BuildPlan, BuiltTorrent, InputFile, PieceSize, TorrentFormat,
};
use nt_session::{DetailInclude, Session, SessionConfig, UtpPolicy};
use ntops::{
    GetFileChildrenArgs, PreviewFolder, SetFolderPriorityArgs, get_file_children,
    set_folder_priority,
};

fn build(count: usize, in_folder: bool) -> BuiltTorrent {
    const PIECE_BYTES: u32 = 128 * 1024;
    let files = (0..count)
        .map(|i| {
            let leaf = format!("{i:05}.bin");
            let path = if in_folder {
                vec!["data".into(), leaf]
            } else {
                vec![leaf]
            };
            InputFile::new(path, 1)
        })
        .collect();
    let plan = BuildPlan::multi(
        "detail".into(),
        files,
        BuildOptions {
            format: TorrentFormat::V1,
            piece_size: PieceSize::Bytes(PIECE_BYTES),
            ..BuildOptions::default()
        },
    )
    .expect("valid multifile layout");
    let mut assembler = plan.assembler();
    assembler
        .set_v1_piece(PieceIndex(0), nt_hash::sha1(&vec![0; count]))
        .expect("the torrent fits in one piece");
    assembler.finish().expect("valid metainfo")
}

async fn add(engine: &Engine, root: &std::path::Path, bytes: Vec<u8>) -> TorrentId {
    let CommandOutcome::Added { id } = engine
        .command(Command::AddTorrent {
            root_name: None,
            path_mappings: Vec::new(),
            source: MetainfoSource::Bytes(bytes),
            save_path: root.to_owned(),
            incomplete_path: None,
            paused: false,
            preallocation: None,
            file_priorities: Vec::new(),
            labels: Vec::new(),
        })
        .await
        .expect("add benchmark torrent")
    else {
        panic!("expected torrent ID")
    };
    id
}

pub(super) fn bench(c: &mut Criterion) {
    const FILES: usize = 100_000;
    const LIMIT: usize = 2_000;
    let fixture = build(FILES, false);
    let dir = tempfile::tempdir().expect("temporary save directory");
    let runtime = tokio::runtime::Runtime::new().expect("benchmark runtime");
    let engine = Engine::start(EngineConfig {
        state_dir: dir.path().join("state"),
        settings: EngineSettings {
            listen_port: 0,
            enable_dht: false,
            enable_lsd: false,
            enable_portmap: false,
            enable_trackers: false,
            worker_threads: Some(2),
            proxy: ProxySettings {
                kind: ProxyKind::Socks5,
                host: "127.0.0.1".into(),
                port: 1,
                force_proxy: true,
                ..ProxySettings::default()
            },
            ..EngineSettings::default()
        },
    })
    .expect("benchmark engine");
    let status_root = dir.path().join("status");
    let folder_root = dir.path().join("folder");
    std::fs::create_dir(&status_root).expect("status save directory");
    std::fs::create_dir(&folder_root).expect("folder save directory");
    let indexed = runtime.block_on(add(&engine, &status_root, fixture.bytes().to_vec()));
    let folder_id = runtime.block_on(add(&engine, &folder_root, build(50_000, true).into_bytes()));
    let (session, torrent) = runtime.block_on(async {
        let session = Session::new(SessionConfig {
            listen_addr: None,
            enable_dht: false,
            enable_lsd: false,
            enable_portmap: false,
            enable_trackers: false,
            enable_webseeds: false,
            utp: UtpPolicy::Disabled,
            ..SessionConfig::default()
        })
        .await
        .expect("offline session");
        let torrent = session
            .add_torrent_async(fixture.metainfo, dir.path())
            .await
            .expect("add benchmark torrent");
        torrent.pause().await.expect("pause the benchmark torrent");
        (session, torrent)
    });
    let include = DetailInclude {
        files: true,
        ..DetailInclude::default()
    };
    let (sample, count) = runtime
        .block_on(torrent.detail_with_file_limit(include, LIMIT))
        .expect("sample the capped file table");
    assert_eq!(sample.files.len(), LIMIT);
    assert_eq!(count, FILES);

    let mut group = c.benchmark_group("detail_files_100k");
    group.bench_function("full_table", |b| {
        b.iter(|| {
            black_box(
                runtime
                    .block_on(torrent.detail(include))
                    .expect("file table"),
            )
        });
    });
    group.bench_function("first_2000", |b| {
        b.iter(|| {
            black_box(
                runtime
                    .block_on(torrent.detail_with_file_limit(include, LIMIT))
                    .expect("capped file table"),
            )
        });
    });
    let indices: Vec<_> = (FILES - 100..FILES).map(|i| FileIndex(i as u64)).collect();
    group.bench_function("last_100_status", |b| {
        b.iter(|| {
            black_box(
                runtime
                    .block_on(engine.file_status(indexed, indices.clone()))
                    .expect("indexed status"),
            )
        });
    });
    group.finish();
    runtime.block_on(session.shutdown());

    let hash = runtime
        .block_on(engine.metainfo(folder_id))
        .expect("live torrent")
        .expect("metadata")
        .info_hash
        .to_string();
    let folder = || PreviewFolder {
        index: FileIndex(0),
        folder_depth: 1,
    };
    let mut group = c.benchmark_group("detail_files_folder_50k");
    group.bench_function("children", |b| {
        b.iter(|| {
            black_box(
                runtime
                    .block_on(get_file_children(
                        &engine,
                        GetFileChildrenArgs {
                            id: folder_id,
                            info_hash: Some(hash.clone()),
                            folder: Some(folder()),
                            cursor: None,
                        },
                    ))
                    .expect("folder page"),
            )
        });
    });
    group.bench_function("priority", |b| {
        let mut priority = FilePriority::Skip;
        b.iter(|| {
            runtime
                .block_on(set_folder_priority(
                    &engine,
                    SetFolderPriorityArgs {
                        id: folder_id,
                        info_hash: hash.clone(),
                        folder: folder(),
                        priority,
                    },
                ))
                .expect("folder priority");
            priority = if priority == FilePriority::Skip {
                FilePriority::Normal
            } else {
                FilePriority::Skip
            };
        });
    });
    group.finish();
    runtime.block_on(engine.shutdown());
}
