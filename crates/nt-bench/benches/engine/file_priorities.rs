//! Run with `cargo bench -p nt-bench --bench engine -- file_priorities_10k`.

use criterion::Criterion;
use nt_core::PieceIndex;
use nt_metainfo::builder::{BuildOptions, BuildPlan, InputFile, PieceSize, TorrentFormat};
use nt_session::{FilePriority, Session, SessionConfig, UtpPolicy};

pub(super) fn bench(c: &mut Criterion) {
    const FILES: usize = 10_000;
    let plan = BuildPlan::multi(
        "priorities".into(),
        (0..FILES)
            .map(|i| InputFile::new(vec![format!("{i:05}.bin")], 1))
            .collect(),
        BuildOptions {
            format: TorrentFormat::V1,
            piece_size: PieceSize::Bytes(16 * 1024),
            ..BuildOptions::default()
        },
    )
    .expect("valid multifile layout");
    let mut assembler = plan.assembler();
    assembler
        .set_v1_piece(PieceIndex(0), nt_hash::sha1(&[0; FILES]))
        .expect("all files fit in one piece");
    let meta = assembler.finish().expect("valid metainfo").metainfo;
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
            .add_torrent_async(meta, dir.path())
            .await
            .expect("add benchmark torrent");
        (session, torrent)
    });
    let mut group = c.benchmark_group("file_priorities_10k");
    group.sample_size(10);
    for batch in [false, true] {
        let name = if batch { "single_batch" } else { "per_file" };
        group.bench_function(name, |b| {
            let mut priority = FilePriority::High;
            b.iter(|| {
                runtime.block_on(async {
                    if batch {
                        torrent
                            .update_file_priorities((0..FILES).map(|i| (i, priority)).collect())
                            .await
                            .expect("batch priority update");
                    } else {
                        // This was the engine's behavior for a sparse priority batch.
                        for i in 0..FILES {
                            torrent
                                .set_file_priority(i, priority)
                                .await
                                .expect("priority update");
                        }
                    }
                });
                priority = if priority == FilePriority::High {
                    FilePriority::Low
                } else {
                    FilePriority::High
                };
            });
        });
    }
    group.finish();
    runtime.block_on(session.shutdown());
}
