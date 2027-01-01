//! Same-binary paired checkpoint benchmark; invoked by bench-lifecycle.py.

use super::*;
use nt_storage::bound::{BoundFilePool, BoundFileStorage};
use nt_storage::{LayoutFile, Storage};
use std::sync::atomic::AtomicUsize;
use std::time::Instant;

fn setting(name: &str, fallback: usize) -> usize {
    std::env::var(name).map_or(fallback, |value| value.parse().unwrap())
}

struct Fixture {
    storage: Arc<BoundFileStorage>,
    check: StorageCheck,
    snapshot: Snapshot,
}

fn snapshot(source: &Snapshot, tick: usize) -> Snapshot {
    let mut stats = source.stats.clone();
    stats.active_secs += tick as u64;
    stats.seeding_secs += tick as u64;
    Snapshot {
        info_hash: source.info_hash,
        save_path: source.save_path.clone(),
        save_volume: source.save_volume.clone(),
        have: source.have.clone(),
        hybrid_verified: source.hybrid_verified,
        bans: source.bans.clone(),
        stats,
        partial: source.partial.clone(),
        paused: source.paused,
        file_priorities: source.file_priorities.clone(),
        sequential: source.sequential,
    }
}

#[test]
#[ignore = "paired filesystem benchmark; run scripts/bench-lifecycle.py"]
fn paired_checkpoint() {
    let torrents = setting("NT_BENCH_TORRENTS", 1706);
    let files = setting("NT_BENCH_FILES", 30348);
    let pieces = setting("NT_BENCH_PIECES", 4764871);
    let partial_names = setting("NT_BENCH_PARTIAL", 1) != 0;
    let samples = setting("NT_BENCH_SAMPLES", 15);
    let warmup = setting("NT_BENCH_WARMUP", 2);
    assert!(torrents > 0 && files >= torrents && pieces >= files);
    let temporary = tempfile::Builder::new()
        .prefix("nt-checkpoint-paired-")
        .tempdir_in(std::env::var_os("NT_BENCH_DIRECTORY").unwrap())
        .unwrap();
    let base = temporary.path().canonicalize().unwrap();
    let records = base.join("resume");
    let pool = Arc::new(BoundFilePool::default());
    let warned = AtomicBool::new(false);
    let fixtures: Vec<_> = (0..torrents)
        .map(|torrent| {
            let path = base.join(format!("torrent-{torrent:06}"));
            fs::create_dir(&path).unwrap();
            let count = files / torrents + usize::from(torrent < files % torrents);
            let torrent_pieces = pieces / torrents + usize::from(torrent < pieces % torrents);
            let layout = StorageLayout::new(
                (0..count)
                    .map(|file| {
                        let relative = PathBuf::from(format!("file-{file:05}.fixture"));
                        let file_pieces =
                            torrent_pieces / count + usize::from(file < torrent_pieces % count);
                        let length = file_pieces as u64 * 16384;
                        File::create(path.join(&relative))
                            .unwrap()
                            .set_len(length)
                            .unwrap();
                        LayoutFile {
                            path: relative,
                            length,
                            pad: false,
                        }
                    })
                    .collect(),
                16384,
            )
            .unwrap();
            let root = SaveDirectory::open(&path).unwrap();
            let volume = save_volume(&root, &path).unwrap();
            let check = StorageCheck::new(&root, &path, None, &volume);
            let prepared = if partial_names {
                layout.clone().output_path_keys_in_partial(&root).unwrap()
            } else {
                layout.clone().output_path_keys_in(&root).unwrap()
            };
            let storage = Arc::new(BoundFileStorage::new(prepared, Arc::clone(&pool)));
            let mut hash = [0u8; 20];
            hash[..8].copy_from_slice(&(torrent as u64 + 1).to_le_bytes());
            let mut have = Bitfield::new(layout.num_pieces());
            for piece in 0..layout.num_pieces() {
                have.set(piece);
            }
            let initial = Snapshot {
                info_hash: InfoHash::V1(Id20(hash)),
                save_path: path,
                save_volume: Some(volume),
                have,
                hybrid_verified: false,
                bans: Vec::new(),
                stats: Stats::default(),
                partial: BTreeMap::new(),
                paused: false,
                file_priorities: Vec::new(),
                sequential: false,
            };
            let bound = Arc::clone(&storage);
            let stat: StatFn = Arc::new(move |index| bound.file_stat(index));
            prepare_checkpoint(&stat, &layout, snapshot(&initial, 0), &warned, Some(&check))
                .unwrap()
                .write(&records, &warned)
                .unwrap();
            Fixture {
                storage,
                check,
                snapshot: initial,
            }
        })
        .collect();
    let stat_calls = Arc::new(AtomicUsize::new(0));
    for pair in 0..warmup + samples {
        for arm in 0..2 {
            let stats_only = (pair + arm) % 2 == 1;
            let mut flush_ns = 0;
            let mut prepare_ns = 0;
            let mut write_ns = 0;
            stat_calls.store(0, Ordering::Relaxed);
            nt_storage::bench_counters::take();
            let start = Instant::now();
            for fixture in &fixtures {
                let bound = Arc::clone(&fixture.storage);
                let calls = Arc::clone(&stat_calls);
                let stat: StatFn = Arc::new(move |index| {
                    calls.fetch_add(1, Ordering::Relaxed);
                    bound.file_stat(index)
                });
                let current = snapshot(&fixture.snapshot, pair + 1);
                let flush_start = Instant::now();
                fixture.storage.flush().unwrap();
                flush_ns += flush_start.elapsed().as_nanos();
                let prepare_start = Instant::now();
                let prepared = if stats_only {
                    prepare_stats_checkpoint(
                        &records,
                        fixture.storage.layout(),
                        &current,
                        Some(&fixture.check),
                    )
                    .unwrap()
                    .expect("unchanged fixture must take stats-only path")
                } else {
                    prepare_checkpoint(
                        &stat,
                        fixture.storage.layout(),
                        current,
                        &warned,
                        Some(&fixture.check),
                    )
                    .unwrap()
                };
                prepare_ns += prepare_start.elapsed().as_nanos();
                let write_start = Instant::now();
                prepared.write(&records, &warned).unwrap();
                write_ns += write_start.elapsed().as_nanos();
            }
            let elapsed_ns = start.elapsed().as_nanos();
            let counts = nt_storage::bench_counters::take();
            let calls = stat_calls.load(Ordering::Relaxed);
            assert_eq!(calls, if stats_only { 0 } else { files });
            if pair >= warmup {
                let variant = if stats_only {
                    "stats_only"
                } else {
                    "full_inspection"
                };
                println!(
                    "LIFECYCLE_SAMPLE {{\"case\":\"checkpoint\",\"pair\":{},\"order\":{arm},\
                     \"variant\":\"{variant}\",\"torrents\":{torrents},\"files\":{files},\
                     \"pieces\":{pieces},\
                     \"partial_names\":{partial_names},\
                     \"elapsed_ns\":{elapsed_ns},\"flush_ns\":{flush_ns},\
                     \"prepare_ns\":{prepare_ns},\"write_ns\":{write_ns},\
                     \"payload_stat_calls\":{calls},\"explicit_root_checks_inferred\":{},\
                     \"record_writes\":{torrents},\
                     \"storage_metadata\":{},\"storage_file_opens\":{},\"storage_dir_opens\":{}}}",
                    pair - warmup,
                    if stats_only { torrents } else { 0 },
                    counts.metadata,
                    counts.file_opens,
                    counts.dir_opens,
                );
            }
        }
    }
}
