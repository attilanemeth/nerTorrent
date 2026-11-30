use nt_bench::data::{Layout, build};
use nt_metainfo::Metainfo;
use nt_storage::{LayoutFile, StorageLayout};
use tempfile::TempDir;

pub const MIB: u32 = 1024 * 1024;
pub const GIB: u64 = 1024 * MIB as u64;
pub const HANDLE_CAP: usize = 512;

pub fn payload(files: usize, piece_len: u32) -> (TempDir, StorageLayout, Metainfo) {
    let root = tempfile::tempdir().expect("create fixture directory");
    let count = files as u64;
    let sizes: Vec<_> = (0..count)
        .map(|i| GIB / count + u64::from(i < GIB % count))
        .collect();
    let layout = StorageLayout::new(
        sizes
            .iter()
            .enumerate()
            .map(|(i, &length)| {
                let [dir, file] = Layout::path(i);
                LayoutFile {
                    path: ["check", &dir, &file].into_iter().collect(),
                    length,
                    pad: false,
                }
            })
            .collect(),
        piece_len,
    )
    .expect("create storage layout");
    let built = build(root.path(), "check", &Layout { sizes }, piece_len, 42)
        .expect("write real fixture files");
    let meta = Metainfo::from_bytes(&built.torrent).expect("parse fixture metainfo");
    (root, layout, meta)
}
