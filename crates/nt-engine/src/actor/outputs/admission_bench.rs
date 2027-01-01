//! Opt-in measurement of admission against a restored, disjoint local library.
//!
//! Run with scripts/bench-output-admission.py. Fixture construction is excluded
//! from timings; every measured call uses the real admission and filesystem code.

use super::*;
use std::time::Instant;

fn setting(name: &str, fallback: usize) -> usize {
    std::env::var(name).map_or(fallback, |value| {
        value.parse().expect("benchmark settings must be integers")
    })
}

fn output(base: &Path, torrent: usize, files: usize, present: bool) -> ResolvedOutput {
    let directory = format!("torrent-{torrent:06}");
    std::fs::create_dir(base.join(&directory)).unwrap();
    let files = (0..files)
        .map(|index| {
            let path = PathBuf::from(&directory).join(format!("file-{index:04}.fixture"));
            if present {
                std::fs::write(base.join(&path), b"benchmark fixture\n").unwrap();
            }
            LayoutFile {
                path,
                length: 0,
                pad: false,
            }
        })
        .collect();
    OutputPaths::resolve(
        Arc::new(StorageLayout::new(files, 1).unwrap()),
        OutputRoot {
            path: base.to_path_buf(),
            allowed: base.to_path_buf(),
        },
    )
}

#[test]
#[ignore = "local filesystem benchmark; run scripts/bench-output-admission.py"]
fn restored_library_admission() {
    let torrents = setting("NT_BENCH_TORRENTS", 1225);
    let files = setting("NT_BENCH_FILES", 33712);
    let samples = setting("NT_BENCH_SAMPLES", 15);
    let warmup = setting("NT_BENCH_WARMUP", 2);
    let candidate_files = setting("NT_BENCH_CANDIDATE_FILES", 28);
    let present = setting("NT_BENCH_PRESENT", 1) != 0;
    let seed = setting("NT_BENCH_SEED", 0) != 0;
    let existing_seed = setting("NT_BENCH_EXISTING_SEED", 0) != 0;
    assert!(torrents > 0 || files == 0);
    assert!(samples > 0);
    let mut temporary = tempfile::Builder::new();
    temporary.prefix("nt-admission-fixture-");
    let temp = match std::env::var_os("NT_BENCH_DIRECTORY") {
        Some(directory) => temporary.tempdir_in(directory),
        None if Path::new("/tmp/opencode").is_dir() => temporary.tempdir_in("/tmp/opencode"),
        None => temporary.tempdir(),
    }
    .unwrap();
    let base = temp.path().canonicalize().unwrap();
    let outputs = Outputs::default();
    for torrent in 0..torrents {
        let count = files / torrents + usize::from(torrent < files % torrents);
        let paths = output(&base, torrent, count, present);
        let id = TorrentId(torrent as u64 + 1);
        outputs.restore(
            id,
            Some(paths.root.clone()),
            Ok(RestoredOutput::Known(paths)),
            None,
        );
        if existing_seed {
            outputs.set_read_only(id);
        }
    }
    // Prepare distinct incoming torrents outside the timed section. Repeatedly
    // replacing one ID could accidentally benchmark a replacement-cache shortcut.
    let candidates: Vec<_> = (0..warmup + samples)
        .map(|sample| output(&base, torrents + sample, candidate_files, present))
        .collect();
    tests::OBSERVATIONS.with(|count| count.set(0));
    let start = Instant::now();
    let report = outputs.initialize_index().unwrap();
    assert!(report.unresolved.is_empty());
    println!(
        "ADMISSION_STARTUP {}",
        serde_json::json!({
            "torrents": torrents,
            "files": files,
            "elapsed_ns": start.elapsed().as_nanos(),
            "observations": tests::OBSERVATIONS.with(|count| count.get()),
        })
    );
    for (sample, candidate) in candidates.iter().enumerate() {
        let id = TorrentId((torrents + sample) as u64 + 1);
        tests::OBSERVATIONS.with(|count| count.set(0));
        let start = Instant::now();
        outputs
            .insert_with_access(id, Arc::clone(candidate), seed)
            .unwrap();
        let elapsed_ns = start.elapsed().as_nanos();
        let observations = tests::OBSERVATIONS.with(|count| count.get());
        if sample >= warmup {
            println!(
                "ADMISSION_SAMPLE {}",
                serde_json::json!({
                    "sample": sample - warmup,
                    "torrents": torrents,
                    "files": files,
                    "candidate_files": candidate_files,
                    "present": present,
                    "seed": seed,
                    "existing_seed": existing_seed,
                    "elapsed_ns": elapsed_ns,
                    "observations": observations,
                })
            );
        }
    }
}

/// Compare both startup algorithms in the same optimized binary. Each arm gets
/// fresh claim tables; fixture creation and claim restoration are not timed.
/// Both arms retain serial fresh observation, preserving the original x19
/// one-pass-versus-two-pass experiment.
#[test]
#[ignore = "paired filesystem benchmark; run scripts/bench-lifecycle.py"]
fn paired_startup() {
    let torrents = setting("NT_BENCH_TORRENTS", 1706);
    let files = setting("NT_BENCH_FILES", 30348);
    let seeds = setting("NT_BENCH_SEEDS", 1052);
    let samples = setting("NT_BENCH_SAMPLES", 15);
    let warmup = setting("NT_BENCH_WARMUP", 2);
    assert!(torrents > 0 && files >= torrents && seeds <= torrents);
    let directory = std::env::var_os("NT_BENCH_DIRECTORY").unwrap();
    let temp = tempfile::Builder::new()
        .prefix("nt-startup-paired-")
        .tempdir_in(directory)
        .unwrap();
    let base = temp.path().canonicalize().unwrap();
    let paths: Vec<_> = (0..torrents)
        .map(|torrent| {
            output(
                &base,
                torrent,
                files / torrents + usize::from(torrent < files % torrents),
                true,
            )
        })
        .collect();
    for pair in 0..warmup + samples {
        for arm in 0..2 {
            let combined = (pair + arm) % 2 == 1;
            let outputs = Outputs::default();
            for (torrent, paths) in paths.iter().enumerate() {
                let id = TorrentId(torrent as u64 + 1);
                outputs.restore(
                    id,
                    Some(paths.root.clone()),
                    Ok(RestoredOutput::Known(Arc::clone(paths))),
                    None,
                );
                if torrent < seeds {
                    outputs.set_read_only(id);
                }
            }
            tests::OBSERVATIONS.with(|count| count.set(0));
            let start = Instant::now();
            let report = if combined {
                outputs.initialize_index_with_workers(true, 1).unwrap()
            } else {
                let report = outputs.initialize_index_with_workers(false, 1).unwrap();
                outputs.validate_read_only().unwrap();
                report
            };
            let elapsed_ns = start.elapsed().as_nanos();
            let observations = tests::OBSERVATIONS.with(|count| count.get());
            assert!(report.unresolved.is_empty());
            assert_eq!(report.observed, 2 * files);
            let validation_observes = !combined && seeds > 0 && seeds < torrents;
            assert_eq!(
                observations,
                if validation_observes {
                    4 * files
                } else {
                    2 * files
                }
            );
            if pair >= warmup {
                println!(
                    "LIFECYCLE_SAMPLE {}",
                    serde_json::json!({
                        "case": "startup", "pair": pair - warmup, "order": arm,
                        "variant": if combined { "one_pass" } else { "two_pass" },
                        "torrents": torrents, "files": files, "seeds": seeds,
                        "elapsed_ns": elapsed_ns, "observations": observations,
                    })
                );
            }
        }
    }
}

/// Fresh serial versus bounded parallel observations, including the identical
/// index/validation barrier. This is a same-binary sequential reference, not the
/// immutable x19 binary. Optional per-observation sleep models metadata latency;
/// it is deliberately not described as CIFS or a network-filesystem measurement.
#[test]
#[ignore = "paired startup observation benchmark; run scripts/bench-lifecycle.py"]
fn paired_parallel_startup() {
    let torrents = setting("NT_BENCH_TORRENTS", 1706);
    let files = setting("NT_BENCH_FILES", 30348);
    let seeds = setting("NT_BENCH_SEEDS", 1052);
    let roots = setting("NT_BENCH_ROOTS", 1);
    let samples = setting("NT_BENCH_SAMPLES", 15);
    let warmup = setting("NT_BENCH_WARMUP", 2);
    let latency_us = setting("NT_BENCH_METADATA_LATENCY_US", 0);
    assert!(torrents > 0 && files >= torrents && seeds <= torrents);
    assert!(roots > 0 && roots <= torrents && samples > 0);
    let directory = std::env::var_os("NT_BENCH_DIRECTORY").unwrap();
    let temp = tempfile::Builder::new()
        .prefix("nt-startup-parallel-")
        .tempdir_in(directory)
        .unwrap();
    let base = temp.path().canonicalize().unwrap();
    for root in 0..roots {
        std::fs::create_dir(base.join(format!("root-{root}"))).unwrap();
    }
    let paths: Vec<_> = (0..torrents)
        .map(|torrent| {
            output(
                &base.join(format!("root-{}", torrent % roots)),
                torrent,
                files / torrents + usize::from(torrent < files % torrents),
                true,
            )
        })
        .collect();
    tests::STARTUP_OBSERVATION_LATENCY
        .with(|latency| latency.set(std::time::Duration::from_micros(latency_us as u64)));
    for pair in 0..warmup + samples {
        for arm in 0..2 {
            let parallel = (pair + arm) % 2 == 1;
            let outputs = Outputs::default();
            for (torrent, paths) in paths.iter().enumerate() {
                let id = TorrentId(torrent as u64 + 1);
                outputs.restore(
                    id,
                    Some(paths.root.clone()),
                    Ok(RestoredOutput::Known(Arc::clone(paths))),
                    None,
                );
                if torrent < seeds {
                    outputs.set_read_only(id);
                }
            }
            tests::OBSERVATIONS.with(|count| count.set(0));
            let workers = if parallel {
                startup_observation::WORKERS
            } else {
                1
            };
            let start = Instant::now();
            let report = outputs
                .initialize_index_with_workers(true, workers)
                .unwrap();
            let elapsed_ns = start.elapsed().as_nanos();
            let observations = tests::OBSERVATIONS.with(|count| count.get());
            assert!(report.unresolved.is_empty());
            assert_eq!(report.observed, 2 * files);
            assert_eq!(observations, 2 * files);
            if pair >= warmup {
                println!(
                    "LIFECYCLE_SAMPLE {}",
                    serde_json::json!({
                        "case": "parallel-startup", "pair": pair - warmup, "order": arm,
                        "variant": if parallel { "parallel" } else { "sequential" },
                        "reference": "same_binary_sequential_not_exact_x19_baseline",
                        "workload": if latency_us == 0 { "local_filesystem" } else { "simulated_metadata_latency_not_cifs" },
                        "torrents": torrents, "files": files, "seeds": seeds, "roots": roots,
                        "elapsed_ns": elapsed_ns, "observations": observations,
                        "metadata_latency_us": latency_us, "worker_limit": workers,
                        "chunk_entries": startup_observation::CHUNK_ENTRIES,
                    })
                );
            }
        }
    }
    tests::STARTUP_OBSERVATION_LATENCY.with(|latency| latency.set(std::time::Duration::ZERO));
}
