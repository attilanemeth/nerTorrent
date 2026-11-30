#![allow(clippy::unwrap_used)]
//! Writes 5000 small files piece by piece in scattered order through the default file pool,
//! then flushes. Run with an output directory: shows the cost of handle eviction.

use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use nt_core::PieceIndex;
use nt_storage::{FilePool, FileStorage, LayoutFile, Storage, StorageLayout};

fn main() {
    let d = std::env::args().nth(1).unwrap();
    let files: Vec<LayoutFile> = (0..5000)
        .map(|i| LayoutFile {
            path: format!("d{}/f{i}", i % 50).into(),
            length: 32 * 1024,
            pad: false,
        })
        .collect();
    let layout = StorageLayout::new(files, 256 * 1024).unwrap();
    let n = layout.num_pieces();
    let st = FileStorage::new(d, layout, Arc::new(FilePool::default()));
    let t = Instant::now();
    for k in 0..n {
        let p = (k * 7919) % n;
        let len = st.layout().piece_len(PieceIndex(p)).unwrap() as usize;
        st.write(PieceIndex(p), 0, &[Bytes::from(vec![1u8; len])])
            .unwrap();
    }
    let w = t.elapsed();
    st.flush().unwrap();
    println!("pieces={n} write={w:?} total={:?}", t.elapsed());
}
