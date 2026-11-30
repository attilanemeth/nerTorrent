//! Smoke tests: tiny versions of the built-in scenarios must complete cleanly.

#![allow(clippy::unwrap_used)]

use std::path::Path;

use nt_bench::report;
use nt_bench::scenario::{self, Kind, Overrides};

fn same_tree(a: &Path, b: &Path) {
    let mut n = 0;
    for e in std::fs::read_dir(a).unwrap() {
        let e = e.unwrap();
        let other = b.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            same_tree(&e.path(), &other);
        } else {
            assert!(
                std::fs::read(e.path()).unwrap() == std::fs::read(&other).unwrap(),
                "{} differs",
                other.display()
            );
            n += 1;
        }
    }
    let _ = n;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_4mib() {
    let sc = scenario::builtin(
        Kind::Single,
        &Overrides {
            size: Some(4 * 1024 * 1024),
            timeout_secs: Some(60),
            ..Overrides::default()
        },
    );
    let dir = tempfile::tempdir().unwrap();
    let r = scenario::run(&sc, dir.path()).await.unwrap();
    assert!(r.complete(), "{}", report::table(&r));
    assert_eq!(r.hash_failures(), 0);
    assert_eq!(r.timings.len(), 1);
    assert!(r.aggregate_bytes_per_sec() > 0.0);
    // The JSON line is a single line and mentions the scenario.
    let j = report::json(&r);
    assert!(!j.contains('\n') && j.contains("\"scenario\":\"single\""));
    // Byte-identical copy landed in the leecher dir.
    same_tree(
        &dir.path().join("seed/single-00"),
        &dir.path().join("leech0/single-00"),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_torrent_and_multi_peer_tiny() {
    let o = Overrides {
        size: Some(1024 * 1024),
        torrents: Some(3),
        seeders: Some(2),
        leechers: Some(2),
        mesh: true,
        timeout_secs: Some(60),
        ..Overrides::default()
    };
    let sc = scenario::builtin(Kind::MultiTorrent, &o);
    let dir = tempfile::tempdir().unwrap();
    let r = scenario::run(&sc, dir.path()).await.unwrap();
    assert!(r.complete(), "{}", report::table(&r));
    assert_eq!(r.timings.len(), 6);
    assert!(r.fairness_spread().is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_files_tiny() {
    let sc = scenario::builtin(
        Kind::SmallFiles,
        &Overrides {
            files: Some(40),
            timeout_secs: Some(120),
            ..Overrides::default()
        },
    );
    let dir = tempfile::tempdir().unwrap();
    let r = scenario::run(&sc, dir.path()).await.unwrap();
    assert!(r.complete(), "{}", report::table(&r));
    assert_eq!(r.hash_failures(), 0);
}
