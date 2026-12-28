//! Fresh ownership probes over synthetic files, with warm filesystem metadata.
//! Run with `cargo bench -p nt-bench --bench claim_probe`.
//! This measures the storage walk, not full engine admission or network-filesystem latency.

use std::fs;
use std::hint::black_box;
use std::path::PathBuf;
use std::time::Duration;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use nt_storage::bound::ClaimProbe;

struct Fixture {
    _directory: tempfile::TempDir,
    root: PathBuf,
    paths: Vec<PathBuf>,
}

impl Fixture {
    fn new(files: usize, parents: usize) -> Self {
        let directory = tempfile::tempdir().expect("create synthetic fixture");
        let root = directory.path().canonicalize().expect("resolve fixture");
        let mut paths = Vec::with_capacity(files);
        for parent in 0..parents {
            let relative = PathBuf::from(format!("directory-{parent:04}"));
            fs::create_dir(root.join(&relative)).expect("create parent");
            for file in (parent..files).step_by(parents) {
                let path = relative.join(format!("file-{file:06}"));
                fs::write(root.join(&path), b"x").expect("create payload");
                paths.push(path);
            }
        }
        Self {
            _directory: directory,
            root,
            paths,
        }
    }

    fn scan(&self) {
        // A probe never survives an ownership comparison. Group neighboring paths
        // just as an ordered layout does; file identities are still freshly read.
        let mut probe = ClaimProbe::default();
        for path in &self.paths {
            black_box(
                probe
                    .observe(&self.root, &self.root, Some(path))
                    .expect("observe existing payload"),
            );
        }
    }
}

fn claim_probe(c: &mut Criterion) {
    let mut group = c.benchmark_group("claim_probe");
    group.sample_size(30);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(3));
    for files in [64, 1024, 8192] {
        for parents in [1, 32] {
            let fixture = Fixture::new(files, parents);
            group.throughput(Throughput::Elements(files as u64));
            group.bench_function(BenchmarkId::new(format!("{parents}_parents"), files), |b| {
                b.iter(|| fixture.scan())
            });
        }
    }
    group.finish();
}

criterion_group!(benches, claim_probe);
criterion_main!(benches);
