//! Paired startup validation + checkpoint preparation; durable writes in both arms.
//! Disk-worker scheduling is covered by the held-inspection actor regression.

use super::*;
use nt_bencode::OwnedValue;
use nt_storage::bound::{BoundFilePool, BoundFileStorage};
use nt_storage::{LayoutFile, Storage};
use std::sync::atomic::AtomicUsize;
use std::time::Instant;

fn setting(name: &str, fallback: usize) -> usize {
    std::env::var(name).map_or(fallback, |value| value.parse().unwrap())
}

struct Fixture {
    meta: Metainfo,
    storage: Arc<BoundFileStorage>,
    check: StorageCheck,
    snapshot: Snapshot,
}

fn snapshot(source: &Snapshot, tick: usize) -> Snapshot {
    Snapshot {
        info_hash: source.info_hash,
        save_path: source.save_path.clone(),
        save_volume: source.save_volume.clone(),
        have: source.have.clone(),
        hybrid_verified: source.hybrid_verified,
        bans: source.bans.clone(),
        stats: source
            .stats
            .saturating_add_counters(0, 0, tick as u64, tick as u64),
        partial: source.partial.clone(),
        paused: source.paused,
        file_priorities: source.file_priorities.clone(),
        sequential: source.sequential,
    }
}

#[test]
#[ignore = "paired startup filesystem benchmark; run only with a quiet source tree"]
fn paired_startup_checkpoint() {
    let torrents = setting("NT_BENCH_TORRENTS", 1706);
    let files = setting("NT_BENCH_FILES", 30348);
    let pieces = setting("NT_BENCH_PIECES", 4764871);
    let samples = setting("NT_BENCH_SAMPLES", 15);
    let warmup = setting("NT_BENCH_WARMUP", 2);
    let partial_names = setting("NT_BENCH_PARTIAL", 1) != 0;
    assert!(torrents > 0 && files >= torrents && pieces >= files);
    let temporary = tempfile::Builder::new()
        .prefix("nt-startup-checkpoint-paired-")
        .tempdir_in(std::env::var_os("NT_BENCH_DIRECTORY").unwrap())
        .unwrap();
    let base = temporary.path().canonicalize().unwrap();
    let records = base.join("resume");
    let pool = Arc::new(BoundFilePool::default());
    let warned = AtomicBool::new(false);
    let fixtures: Vec<_> = (0..torrents)
        .map(|torrent| {
            let name = format!("torrent-{torrent:06}");
            let path = base.join(&name);
            fs::create_dir(&path).unwrap();
            let count = files / torrents + usize::from(torrent < files % torrents);
            let torrent_pieces = pieces / torrents + usize::from(torrent < pieces % torrents);
            let mut meta_files = Vec::new();
            let layout = StorageLayout::new(
                (0..count)
                    .map(|file| {
                        let relative = format!("file-{file:05}.fixture");
                        let count =
                            torrent_pieces / count + usize::from(file < torrent_pieces % count);
                        let length = count as u64 * 16384;
                        File::create(path.join(&relative))
                            .unwrap()
                            .set_len(length)
                            .unwrap();
                        meta_files.push(
                            OwnedValue::dict()
                                .with("path", OwnedValue::List(vec![relative.as_str().into()]))
                                .with("length", length as i64),
                        );
                        LayoutFile {
                            path: relative.into(),
                            length,
                            pad: false,
                        }
                    })
                    .collect(),
                16384,
            )
            .unwrap();
            // Only metadata validation is measured. These sparse files are never
            // hashed, and the synthetic hashes are not claims about their content.
            let info = OwnedValue::dict()
                .with("name", name.as_str())
                .with("piece length", 16384)
                .with("files", OwnedValue::List(meta_files))
                .with("pieces", vec![0u8; torrent_pieces * 20]);
            let meta =
                Metainfo::from_bytes(&OwnedValue::dict().with("info", info).to_bytes()).unwrap();
            let root = SaveDirectory::open(&path).unwrap();
            let volume = save_volume(&root, &path).unwrap();
            let check = StorageCheck::new(&root, &path, None, &volume);
            let prepared = if partial_names {
                layout.clone().output_path_keys_in_partial(&root).unwrap()
            } else {
                layout.clone().output_path_keys_in(&root).unwrap()
            };
            let storage = Arc::new(BoundFileStorage::new(prepared, Arc::clone(&pool)));
            let mut have = Bitfield::new(layout.num_pieces());
            for piece in 0..layout.num_pieces() {
                have.set(piece);
            }
            let initial = Snapshot {
                info_hash: meta.info_hash,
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
            storage.flush().unwrap();
            prepare_checkpoint(&stat, &layout, snapshot(&initial, 0), &warned, Some(&check))
                .unwrap()
                .write(&records, &warned)
                .unwrap();
            Fixture {
                meta,
                storage,
                check,
                snapshot: initial,
            }
        })
        .collect();
    let stat_calls = Arc::new(AtomicUsize::new(0));
    for pair in 0..warmup + samples {
        for order in 0..2 {
            let reuse = (pair + order) % 2 == 1;
            let mut load_ns = 0;
            let mut flush_ns = 0;
            let mut prepare_ns = 0;
            let mut write_ns = 0;
            let mut load_stats = 0;
            let mut checkpoint_stats = 0;
            let mut writes = 0;
            let mut record_write_bytes = 0;
            nt_storage::bench_counters::take();
            let start = Instant::now();
            for fixture in &fixtures {
                let bound = Arc::clone(&fixture.storage);
                let calls = Arc::clone(&stat_calls);
                let stat: StatFn = Arc::new(move |index| {
                    calls.fetch_add(1, Ordering::Relaxed);
                    bound.file_stat(index)
                });
                stat_calls.store(0, Ordering::Relaxed);
                let at = Instant::now();
                let restored = load(
                    &records,
                    &fixture.meta,
                    fixture.storage.layout(),
                    &fixture.snapshot.save_path,
                    &stat,
                    false,
                )
                .restored
                .unwrap();
                assert!(restored.trusted.is_full() && restored.recheck.none());
                assert_eq!(restored.files_changed, 0);
                load_ns += at.elapsed().as_nanos();
                load_stats += stat_calls.swap(0, Ordering::Relaxed);
                let current = snapshot(&fixture.snapshot, pair * 2 + order + 1);
                let at = Instant::now();
                fixture.storage.flush().unwrap();
                flush_ns += at.elapsed().as_nanos();
                let at = Instant::now();
                let prepared = if reuse {
                    prepare_stats_checkpoint(
                        &records,
                        fixture.storage.layout(),
                        &current,
                        Some(&fixture.check),
                    )
                    .unwrap()
                    .expect("unchanged restore must retain its file evidence")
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
                prepare_ns += at.elapsed().as_nanos();
                checkpoint_stats += stat_calls.load(Ordering::Relaxed);
                record_write_bytes += prepared.bytes.len();
                let at = Instant::now();
                prepared.write(&records, &warned).unwrap();
                write_ns += at.elapsed().as_nanos();
                writes += 1;
            }
            let elapsed_ns = start.elapsed().as_nanos();
            let counts = nt_storage::bench_counters::take();
            assert_eq!(load_stats, files);
            assert_eq!(checkpoint_stats, if reuse { 0 } else { files });
            assert_eq!(writes, torrents);
            if pair >= warmup {
                let variant = if reuse { "candidate" } else { "baseline" };
                println!(
                    "LIFECYCLE_SAMPLE {{\"case\":\"startup_checkpoint\",\"pair\":{},\
                     \"order\":{order},\"variant\":\"{variant}\",\"torrents\":{torrents},\
                     \"files\":{files},\"pieces\":{pieces},\"partial_names\":{partial_names},\
                     \"elapsed_ns\":{elapsed_ns},\"load_ns\":{load_ns},\"flush_ns\":{flush_ns},\
                     \"prepare_ns\":{prepare_ns},\"write_ns\":{write_ns},\
                     \"load_payload_stat_calls\":{load_stats},\
                     \"checkpoint_payload_stat_calls\":{checkpoint_stats},\
                     \"record_writes\":{writes},\"record_write_bytes\":{record_write_bytes},\
                     \"mandatory_flushes\":{torrents},\"explicit_root_checks_inferred\":{},\
                     \"storage_metadata\":{},\"storage_file_opens\":{},\"storage_dir_opens\":{}}}",
                    pair - warmup,
                    if reuse { torrents } else { 0 },
                    counts.metadata,
                    counts.file_opens,
                    counts.dir_opens,
                );
            }
        }
    }
}
