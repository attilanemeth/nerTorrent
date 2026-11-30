//! Run with `cargo bench -p nt-bench --bench engine -- detail_files`.

use std::hint::black_box;

use criterion::Criterion;
use nt_core::PieceIndex;
use nt_metainfo::builder::{BuildOptions, BuildPlan, InputFile, PieceSize, TorrentFormat};
use nt_session::{DetailInclude, Session, SessionConfig, UtpPolicy};

pub(super) fn bench(c: &mut Criterion) {
    const FILES: usize = 100_000;
    const PIECE_BYTES: u32 = 128 * 1024;
    const LIMIT: usize = 2_000;
    let files = (0..FILES)
        .map(|i| InputFile::new(vec![format!("{i:05}.bin")], 1))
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
        .set_v1_piece(PieceIndex(0), nt_hash::sha1(&vec![0; FILES]))
        .expect("the torrent fits in one piece");
    let metainfo = assembler.finish().expect("valid metainfo").metainfo;
    let dir = tempfile::tempdir().expect("temporary save directory");
    let runtime = tokio::runtime::Runtime::new().expect("benchmark runtime");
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
            .add_torrent_async(metainfo, dir.path())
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
    group.finish();
    runtime.block_on(session.shutdown());
}
