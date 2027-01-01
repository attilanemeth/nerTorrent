use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

thread_local! {
    pub(super) static SPAWN_FAILURE_AFTER: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

struct FailSpawn;

impl FailSpawn {
    fn after(workers: usize) -> Self {
        SPAWN_FAILURE_AFTER.with(|limit| limit.set(Some(workers)));
        Self
    }
}

impl Drop for FailSpawn {
    fn drop(&mut self) {
        SPAWN_FAILURE_AFTER.with(|limit| limit.set(None));
    }
}

struct CountExit<'a>(&'a AtomicUsize);

impl Drop for CountExit<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn root(path: &Path) -> OutputRoot {
    OutputRoot {
        path: path.into(),
        allowed: path.into(),
    }
}

fn paths(base: &Path, path: &str) -> ResolvedOutput {
    OutputPaths::resolve(
        Arc::new(
            StorageLayout::new(
                vec![LayoutFile {
                    path: path.into(),
                    length: 1,
                    pad: false,
                }],
                1,
            )
            .unwrap(),
        ),
        root(base),
    )
}

fn files(base: &Path, count: usize) -> ResolvedOutput {
    let layout = StorageLayout::new(
        (0..count)
            .map(|index| LayoutFile {
                path: format!("file-{index}.part").into(),
                length: 1,
                pad: false,
            })
            .collect(),
        1,
    )
    .unwrap();
    OutputPaths::resolve(Arc::new(layout), root(base))
}

fn inspect(
    probe: &mut ClaimProbe,
    output: &OutputPaths,
    path: Option<&Path>,
) -> io::Result<ClaimPath> {
    probe.observe(&output.root.path, &output.root.allowed, path)
}

#[test]
fn round_robin_chunks_admit_small_claims_before_a_giant_tail() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let claims = vec![
        (TorrentId(1), vec![(PathKind::Main, files(&base, 1000))]),
        (TorrentId(2), vec![(PathKind::Main, paths(&base, "small"))]),
    ];
    let mut work = Work::new(claims.len());
    let first = work.next(&claims).unwrap();
    assert_eq!(first.claim, 0);
    assert_eq!(first.entries, 0..CHUNK_ENTRIES);
    assert_eq!(work.next(&claims).unwrap().claim, 1);
    let next = work.next(&claims).unwrap();
    assert_eq!(next.claim, 0);
    assert_eq!(next.entries, CHUNK_ENTRIES..2 * CHUNK_ENTRIES);

    let mut failed = Work::new(claims.len());
    let first = failed.next(&claims).unwrap();
    failed.finish(first, Err(io::ErrorKind::PermissionDenied.into()));
    assert_eq!(failed.next(&claims).unwrap().claim, 1);
    assert!(failed.next(&claims).is_none());
}

#[test]
fn single_giant_claim_runs_four_chunks_concurrently_with_a_full_join_barrier() {
    let temp = tempfile::tempdir().unwrap();
    // macOS's temporary directory commonly starts with the /var symlink.
    // ClaimProbe intentionally rejects linked ancestors; test a bound real root.
    let base = temp.path().canonicalize().unwrap();
    let claims = vec![(
        TorrentId(1),
        vec![(PathKind::Main, files(&base, 4 * CHUNK_ENTRIES))],
    )];
    let rendezvous = std::sync::Barrier::new(WORKERS);
    let entered = AtomicUsize::new(0);
    let active = AtomicUsize::new(0);
    let maximum = AtomicUsize::new(0);
    let completed = AtomicUsize::new(0);
    let result = observe(&claims, WORKERS, |probe, output, path| {
        let current = active.fetch_add(1, Ordering::SeqCst) + 1;
        maximum.fetch_max(current, Ordering::SeqCst);
        if entered.fetch_add(1, Ordering::SeqCst) < WORKERS {
            rendezvous.wait();
        }
        let result = inspect(probe, output, path);
        active.fetch_sub(1, Ordering::SeqCst);
        completed.fetch_add(1, Ordering::SeqCst);
        result
    })
    .unwrap();
    assert_eq!(maximum.load(Ordering::SeqCst), WORKERS);
    assert_eq!(active.load(Ordering::SeqCst), 0);
    assert_eq!(completed.load(Ordering::SeqCst), 8 * CHUNK_ENTRIES);
    assert_eq!(result[0].as_ref().unwrap().paths().len(), 8 * CHUNK_ENTRIES);
}

#[test]
fn multiple_worker_panics_are_all_joined_before_returning_an_error() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let claims = vec![(
        TorrentId(1),
        vec![(PathKind::Main, files(&base, WORKERS * CHUNK_ENTRIES))],
    )];
    let rendezvous = std::sync::Barrier::new(WORKERS);
    let exited = AtomicUsize::new(0);
    let result = observe(&claims, WORKERS, |_, _, _| {
        let _exit = CountExit(&exited);
        rendezvous.wait();
        panic!("injected observation failure");
    });
    assert_eq!(
        result.unwrap_err().to_string(),
        "startup output observation worker panicked"
    );
    assert_eq!(exited.load(Ordering::SeqCst), WORKERS);
}

#[test]
fn spawn_failure_joins_all_started_workers_even_when_they_panic() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let claims = vec![(
        TorrentId(1),
        vec![(PathKind::Main, files(&base, WORKERS * CHUNK_ENTRIES))],
    )];
    let _failure = FailSpawn::after(2);
    let rendezvous = std::sync::Barrier::new(2);
    let exited = AtomicUsize::new(0);
    let result = observe(&claims, WORKERS, |_, _, _| {
        let _exit = CountExit(&exited);
        rendezvous.wait();
        panic!("injected observation failure during spawn failure");
    });
    assert_eq!(
        result.unwrap_err().to_string(),
        "injected observation worker spawn failure"
    );
    assert_eq!(exited.load(Ordering::SeqCst), 2);
}

#[test]
fn spawn_failure_never_installs_partial_observations() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    for started_workers in [0, 2] {
        let outputs = Outputs::default();
        let id = TorrentId(1);
        outputs.restore(
            id,
            Some(root(&base)),
            Ok(RestoredOutput::Known(files(&base, WORKERS * CHUNK_ENTRIES))),
            None,
        );
        {
            let _failure = FailSpawn::after(started_workers);
            assert!(
                outputs
                    .initialize_index_with_workers(true, WORKERS)
                    .is_err()
            );
            let table = outputs.lock();
            assert!(!table.initialized);
            assert!(table.claims[&id].observation.is_none());
        }
        // A subsequent attempt remains fresh and can establish the full index.
        let report = outputs
            .initialize_index_with_workers(true, WORKERS)
            .unwrap();
        assert_eq!(report.observed, 2 * WORKERS * CHUNK_ENTRIES);
        assert!(outputs.lock().claims[&id].observation.is_some());
    }
}

#[test]
fn parallel_matches_serial_order_for_multiroot_aliases_pending_and_literal_part_names() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let other = base.join("other");
    std::fs::create_dir(&other).unwrap();
    std::fs::write(base.join("file-0.part"), b"keep").unwrap();
    std::fs::hard_link(base.join("file-0.part"), base.join("file-65.part.part")).unwrap();
    std::fs::hard_link(base.join("file-0.part"), other.join("alias")).unwrap();
    let claims = vec![
        (
            TorrentId(1),
            vec![
                (PathKind::Main, files(&base, 3 * CHUNK_ENTRIES + 1)),
                (PathKind::MagnetRoot, OutputPaths::whole_root(root(&other))),
                (PathKind::PendingRoot, paths(&other, "alias")),
            ],
        ),
        (
            TorrentId(2),
            vec![(PathKind::Main, paths(&base, "file-0.part"))],
        ),
        (TorrentId(3), Vec::new()),
    ];
    let serial = observe(&claims, 1, inspect).unwrap();
    let parallel = observe(&claims, WORKERS, inspect).unwrap();
    for (serial, parallel) in serial.into_iter().zip(parallel) {
        assert_eq!(serial.unwrap(), parallel.unwrap());
    }
}

#[test]
fn cross_chunk_appended_partial_hardlink_rejects_a_writer_after_full_collection() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    std::fs::write(base.join("seed.part"), b"keep").unwrap();
    // The writer's 66th logical file already ends in .part. Its appended
    // partial variant is in the third chunk, separate from the seed's chunk.
    std::fs::hard_link(base.join("seed.part"), base.join("file-65.part.part")).unwrap();
    for workers in [1, WORKERS] {
        let outputs = Outputs::default();
        outputs.restore(
            TorrentId(1),
            Some(root(&base)),
            Ok(RestoredOutput::Known(paths(&base, "seed"))),
            None,
        );
        outputs.set_read_only(TorrentId(1));
        outputs.restore(
            TorrentId(2),
            Some(root(&base)),
            Ok(RestoredOutput::Known(files(&base, 3 * CHUNK_ENTRIES))),
            None,
        );
        let error = outputs
            .initialize_index_with_workers(true, workers)
            .err()
            .expect("appended partial hardlink must conflict");
        assert!(error.to_string().contains("conflicts with torrent 2"));
        let table = outputs.lock();
        assert_eq!(
            table.claims[&TorrentId(1)]
                .observation
                .as_ref()
                .unwrap()
                .paths()
                .len(),
            2
        );
        assert_eq!(
            table.claims[&TorrentId(2)]
                .observation
                .as_ref()
                .unwrap()
                .paths()
                .len(),
            6 * CHUNK_ENTRIES
        );
        assert_eq!(std::fs::read(base.join("seed.part")).unwrap(), b"keep");
    }
}

#[cfg(unix)]
#[test]
fn cross_chunk_directory_alias_with_appended_partial_payload_fails_closed() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let real = base.join("real");
    std::fs::create_dir(&real).unwrap();
    std::fs::write(real.join("leaf.part.part"), b"keep").unwrap();
    std::os::unix::fs::symlink(&real, base.join("alias")).unwrap();
    let layout = StorageLayout::new(
        (0..3 * CHUNK_ENTRIES)
            .map(|index| LayoutFile {
                path: if index == 65 {
                    "alias/leaf.part".into()
                } else {
                    format!("file-{index}").into()
                },
                length: 1,
                pad: false,
            })
            .collect(),
        1,
    )
    .unwrap();
    let writer = OutputPaths::resolve(Arc::new(layout), root(&base));
    for workers in [1, WORKERS] {
        let outputs = Outputs::default();
        outputs.restore(
            TorrentId(1),
            Some(root(&real)),
            Ok(RestoredOutput::Known(paths(&real, "leaf.part"))),
            None,
        );
        outputs.set_read_only(TorrentId(1));
        outputs.restore(
            TorrentId(2),
            Some(root(&base)),
            Ok(RestoredOutput::Known(Arc::clone(&writer))),
            None,
        );
        assert!(
            outputs
                .initialize_index_with_workers(true, workers)
                .is_err()
        );
        assert!(outputs.is_frozen(TorrentId(2)));
        assert!(outputs.lock().claims[&TorrentId(2)].observation.is_none());
        assert_eq!(std::fs::read(real.join("leaf.part.part")).unwrap(), b"keep");
    }
}

#[test]
fn failed_claim_discards_partial_chunks_and_keeps_other_claims() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let claims = vec![
        (TorrentId(1), vec![(PathKind::Main, files(&base, 1000))]),
        (TorrentId(2), vec![(PathKind::Main, paths(&base, "small"))]),
    ];
    let result = observe(&claims, WORKERS, |probe, output, path| {
        if path == Some(Path::new("file-0.part")) {
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, "fixture"));
        }
        inspect(probe, output, path)
    })
    .unwrap();
    assert_eq!(
        result[0].as_ref().unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    assert_eq!(result[1].as_ref().unwrap().paths().len(), 2);
}

#[cfg(unix)]
#[test]
fn fresh_parallel_pass_rejects_replaced_directory_symlinks() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let directory = base.join("payload");
    std::fs::create_dir(&directory).unwrap();
    let claims = vec![(TorrentId(1), vec![(PathKind::Main, files(&directory, 100))])];
    assert!(observe(&claims, WORKERS, inspect).unwrap()[0].is_ok());
    std::fs::remove_dir(&directory).unwrap();
    std::os::unix::fs::symlink(&base, &directory).unwrap();
    assert!(observe(&claims, WORKERS, inspect).unwrap()[0].is_err());
}
