//! Compare complete root-prefixed previews with the first and later bounded pages.

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use nt_api::FileIndex;
use nt_api::command::{Command, CommandOutcome, DetailParts};
use nt_engine::{Engine, EngineConfig, EngineSettings, ProxyKind, ProxySettings};
use nt_metainfo::Metainfo;
use ntops::{DetailArgs, PreviewFile, PreviewPageArgs, TorrentPreview, TorrentPreviewPage};

mod fixture {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../apps/nt-ops/tests/fixtures/preview.rs"
    ));
}

// The previous local/upload projection moved every path and cloned the root into every row.
fn full_preview(meta: Metainfo) -> TorrentPreview {
    let total_size = meta.content_length();
    let files = meta
        .files
        .into_iter()
        .enumerate()
        .filter(|(_, file)| !file.pad)
        .map(|(index, file)| PreviewFile {
            index: FileIndex(index as u64),
            path: std::iter::once(meta.name.clone())
                .chain(file.path)
                .collect(),
            size: file.length,
            display_path: None,
            flag: None,
            risk: None,
        })
        .collect();
    TorrentPreview {
        name: meta.name,
        total_size,
        info_hash: meta.info_hash.wire_id().to_hex(),
        files,
        content_warning: None,
    }
}

fn preview(c: &mut Criterion) {
    let torrent = fixture::many_files(&"r".repeat(255), 10_000, "", true);
    let parse = || Metainfo::from_bytes(black_box(&torrent)).expect("valid torrent fixture");
    let meta = parse();
    let hash = meta.info_hash.to_string();
    let cursor = meta
        .files
        .iter()
        .enumerate()
        .filter(|(_, file)| !file.pad)
        .nth(9_000)
        .expect("fixture has a later page")
        .0
        .to_string();
    let later = || PreviewPageArgs {
        cursor: Some(cursor.clone()),
        info_hash: Some(hash.clone()),
        filter: None,
    };
    let full = full_preview(parse());
    let first =
        TorrentPreviewPage::project(&meta, PreviewPageArgs::default()).expect("first page fits");
    let continued = TorrentPreviewPage::project(&meta, later()).expect("later page fits");
    eprintln!(
        "Preview rows/JSON bytes: previous {}/{}, first {}/{}, later {}/{}",
        full.files.len(),
        serde_json::to_vec(&full)
            .expect("serialize complete preview")
            .len(),
        first.files.len(),
        serde_json::to_vec(&first)
            .expect("serialize first page")
            .len(),
        continued.files.len(),
        serde_json::to_vec(&continued)
            .expect("serialize later page")
            .len(),
    );

    let mut group = c.benchmark_group("preview_10000_files");
    group.bench_function("previous_full_parse_and_json", |b| {
        b.iter(|| serde_json::to_vec(&full_preview(parse())).expect("serialize complete preview"));
    });
    let serialize_page = |meta: &Metainfo, args| {
        let page = TorrentPreviewPage::project(meta, args).expect("fixture page fits");
        serde_json::to_vec(&page).expect("serialize page")
    };
    group.bench_function("first_page_parse_and_json", |b| {
        b.iter(|| serialize_page(&parse(), PreviewPageArgs::default()));
    });
    group.bench_function("later_page_parse_and_json", |b| {
        b.iter(|| serialize_page(&parse(), later()));
    });
    group.bench_function("held_later_page_and_json", |b| {
        b.iter(|| serialize_page(black_box(&meta), later()));
    });
    group.finish();
}

fn held_detail(c: &mut Criterion) {
    let dir = tempfile::tempdir().expect("benchmark directory");
    let state_dir = dir.path().join("state");
    let bytes = fixture::many_files(&"r".repeat(255), 10_000, &"x".repeat(120), true);
    let meta = Metainfo::from_bytes(&bytes).expect("valid held magnet fixture");
    let hash = meta.info_hash.wire_id();
    let resume = state_dir.join("resume");
    std::fs::create_dir_all(&resume).expect("resume directory");
    std::fs::write(resume.join(format!("{hash}.info")), meta.raw_info()).expect("cache metadata");
    let engine = Engine::start(EngineConfig {
        state_dir,
        settings: EngineSettings {
            enable_trackers: false,
            enable_dht: false,
            enable_lsd: false,
            enable_portmap: false,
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
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("benchmark runtime");
    let id = runtime.block_on(async {
        let CommandOutcome::Added { id } = engine
            .command(Command::AddMagnet {
                uri: format!("magnet:?xt=urn:btih:{hash}"),
                incomplete_path: None,
                save_path: dir.path().join("download"),
                paused: true,
                preallocation: None,
                select_files_before_download: true,
                file_priorities: Vec::new(),
                labels: Vec::new(),
            })
            .await
            .expect("add held magnet")
        else {
            panic!("expected torrent ID");
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !engine
                .detail_summary(id)
                .await
                .expect("held magnet")
                .has_metadata
            {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("publish held metadata");
        id
    });
    let sample = || {
        runtime
            .block_on(ntops::get_detail(
                &engine,
                DetailArgs {
                    id,
                    general: false,
                    parts: DetailParts {
                        files: true,
                        ..Default::default()
                    },
                },
            ))
            .expect("sample held magnet")
    };
    let sample_once = sample();
    assert_eq!(sample_once.files_total, Some(10_000));
    eprintln!(
        "Held detail rows/JSON bytes: {}/{}",
        sample_once.parts.as_ref().expect("file table").files.len(),
        serde_json::to_vec(&sample_once)
            .expect("serialize detail")
            .len(),
    );
    c.bench_function("held_detail_10000_files_and_json", |b| {
        b.iter(|| black_box(serde_json::to_vec(&sample()).expect("serialize detail")));
    });
    runtime.block_on(engine.shutdown());
}

criterion_group!(benches, preview, held_detail);
criterion_main!(benches);
