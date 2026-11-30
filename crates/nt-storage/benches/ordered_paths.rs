//! Compare reserving one 1,000-file torrent against 1,000 held torrents.
//! Run with `cargo bench -p nt-storage --bench ordered_paths`.

#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used)]

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::hint::black_box;
use std::ops::Bound::{Included, Unbounded};
use std::path::Path;
use std::time::Duration;

use criterion::{BatchSize, Criterion, SamplingMode, criterion_group, criterion_main};
use nt_storage::bound::{FileIdentity, OrderedPathKey, OutputPathKey, SaveDirectory};
use nt_storage::{LayoutFile, StorageLayout};

const TORRENTS: usize = 1_000;
const FILES: usize = 1_000;
type PathIndex = BTreeMap<FileIdentity, BTreeSet<Vec<String>>>;

#[derive(Default)]
struct Index {
    roots: PathIndex,
    anchors: PathIndex,
    identities: BTreeSet<FileIdentity>,
}

impl Index {
    fn conflicts(&self, key: &OutputPathKey) -> bool {
        has_overlap(&self.roots, key.ordered())
            || has_overlap(&self.anchors, key.ordered_anchor())
            || key
                .file_identity()
                .is_some_and(|id| self.identities.contains(&id))
    }

    fn insert(&mut self, key: &OutputPathKey) {
        for (index, (directory, components)) in [
            (&mut self.roots, key.ordered()),
            (&mut self.anchors, key.ordered_anchor()),
        ] {
            index
                .entry(directory)
                .or_default()
                .insert(components.to_vec());
        }
        if let Some(identity) = key.file_identity() {
            self.identities.insert(identity);
        }
    }

    fn remove(&mut self, key: &OutputPathKey) {
        for (index, (directory, components)) in [
            (&mut self.roots, key.ordered()),
            (&mut self.anchors, key.ordered_anchor()),
        ] {
            if let Some(paths) = index.get_mut(&directory) {
                paths.remove(components);
                if paths.is_empty() {
                    index.remove(&directory);
                }
            }
        }
        if let Some(identity) = key.file_identity() {
            self.identities.remove(&identity);
        }
    }
}

fn has_overlap(index: &PathIndex, (directory, components): OrderedPathKey<'_>) -> bool {
    index.get(&directory).is_some_and(|paths| {
        (1..components.len()).any(|len| paths.contains(&components[..len]))
            || paths
                .range::<[String], _>((Included(components), Unbounded))
                .next()
                .is_some_and(|next| next.starts_with(components))
    })
}

fn torrent(root: &SaveDirectory, path: &Path, torrent_id: usize) -> Vec<OutputPathKey> {
    let folder = format!("torrent-{torrent_id:04}");
    fs::create_dir(path.join(&folder)).unwrap();
    // One existing file per torrent exercises the identity index; the rest are lazy outputs.
    fs::write(path.join(&folder).join("file-0000"), []).unwrap();
    let files = (0..FILES)
        .map(|file| LayoutFile {
            path: format!("{folder}/file-{file:04}").into(),
            length: 0,
            pad: false,
        })
        .collect();
    StorageLayout::new(files, 16_384)
        .unwrap()
        .output_path_keys_in(root)
        .unwrap()
        .keys()
        .cloned()
        .collect()
}

fn ordered_paths(c: &mut Criterion) {
    let temp = tempfile::tempdir().unwrap();
    let root = SaveDirectory::open(temp.path()).unwrap();
    let held: Vec<_> = (0..TORRENTS)
        .flat_map(|id| torrent(&root, temp.path(), id * 2))
        .collect();
    let incoming = torrent(&root, temp.path(), TORRENTS + 1);

    let mut group = c.benchmark_group("reserve_output_paths");
    group
        .sample_size(10)
        .sampling_mode(SamplingMode::Flat)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));

    group.bench_function("indexed", |b| {
        let mut index = Index::default();
        for key in &held {
            index.insert(key);
        }
        let index = RefCell::new(index);
        b.iter_batched_ref(
            || {
                let mut index = index.borrow_mut();
                for key in &incoming {
                    index.remove(key);
                }
                index
            },
            |index| {
                let incoming = black_box(&incoming);
                assert!(!incoming.iter().any(|key| index.conflicts(key)));
                for key in incoming {
                    index.insert(key);
                }
            },
            BatchSize::PerIteration,
        );
    });

    group.bench_function("pairwise", |b| {
        let mut reservations = Vec::with_capacity(held.len() + incoming.len());
        reservations.extend(&held);
        let reservations = RefCell::new(reservations);
        b.iter_batched_ref(
            || {
                let mut reservations = reservations.borrow_mut();
                reservations.truncate(held.len());
                reservations
            },
            |reservations| {
                let incoming = black_box(&incoming);
                assert!(
                    !incoming
                        .iter()
                        .any(|key| reservations.iter().any(|held| key.conflicts_with(held)))
                );
                reservations.extend(incoming);
            },
            BatchSize::PerIteration,
        );
    });
    group.finish();
}

criterion_group!(benches, ordered_paths);
criterion_main!(benches);
