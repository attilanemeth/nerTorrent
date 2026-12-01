//! Deterministic test data and `.torrent` construction.
//!
//! Files are generated and hashed in a single streaming pass, so multi-GiB torrents
//! never sit in memory. On disk the content lives at `<root>/<name>/<path...>`, which is
//! exactly where a seeding session pointed at `<root>` expects it.

use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::Path;

use nt_bencode::OwnedValue;

/// Sizes (in bytes) of the files of one torrent, in torrent order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layout {
    /// One entry per file.
    pub sizes: Vec<u64>,
}

impl Layout {
    /// `count` files of `size` bytes each.
    #[must_use]
    pub fn uniform(count: usize, size: u64) -> Self {
        Self {
            sizes: vec![size; count],
        }
    }

    /// `count` files with pseudo-random sizes in `min..=max` (deterministic for `seed`).
    #[must_use]
    pub fn ranged(count: usize, min: u64, max: u64, seed: u64) -> Self {
        let mut rng = Rng::new(seed);
        let span = max.saturating_sub(min) + 1;
        Self {
            sizes: (0..count).map(|_| min + rng.next() % span).collect(),
        }
    }

    /// One `huge` file followed by `small_count` small files of `small_size` bytes.
    #[must_use]
    pub fn huge_plus_small(huge: u64, small_count: usize, small_size: u64) -> Self {
        let mut sizes = vec![huge];
        sizes.extend(std::iter::repeat_n(small_size, small_count));
        Self { sizes }
    }

    /// Total payload bytes.
    #[must_use]
    pub fn total(&self) -> u64 {
        self.sizes.iter().sum()
    }

    /// Relative path components of file `i`: `dNNN/fNNNNNN.bin` (256 files per directory).
    #[must_use]
    pub fn path(i: usize) -> [String; 2] {
        [format!("d{:03}", i / 256), format!("f{i:06}.bin")]
    }
}

/// A built torrent: the `.torrent` bytes plus what the runner needs to report.
#[derive(Debug, Clone)]
pub struct Built {
    /// Bencoded metainfo (v1, multi-file, no trackers).
    pub torrent: Vec<u8>,
    /// Torrent name (= top-level directory).
    pub name: String,
    /// Payload bytes.
    pub total_bytes: u64,
    /// Number of pieces.
    pub num_pieces: usize,
}

/// splitmix64: tiny, fast, good enough to make incompressible-looking data.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn fill(&mut self, buf: &mut [u8]) {
        for c in buf.chunks_mut(8) {
            let b = self.next().to_le_bytes();
            c.copy_from_slice(&b[..c.len()]);
        }
    }
}

/// Accumulates a byte stream into SHA-1 piece hashes.
struct PieceHasher {
    piece_len: usize,
    buf: Vec<u8>,
    hashes: Vec<u8>,
}

impl PieceHasher {
    fn new(piece_len: usize) -> Self {
        Self {
            piece_len,
            buf: Vec::with_capacity(piece_len),
            hashes: Vec::new(),
        }
    }

    fn update(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            if self.buf.is_empty() && data.len() >= self.piece_len {
                let (piece, rest) = data.split_at(self.piece_len);
                self.hashes.extend_from_slice(&nt_hash::sha1(piece).0);
                data = rest;
                continue;
            }
            let take = (self.piece_len - self.buf.len()).min(data.len());
            self.buf.extend_from_slice(&data[..take]);
            data = &data[take..];
            if self.buf.len() == self.piece_len {
                self.hashes.extend_from_slice(&nt_hash::sha1(&self.buf).0);
                self.buf.clear();
            }
        }
    }

    fn finish(mut self) -> Vec<u8> {
        if !self.buf.is_empty() {
            self.hashes.extend_from_slice(&nt_hash::sha1(&self.buf).0);
        }
        self.hashes
    }
}

/// Writes the files of `layout` under `root/<name>/` and returns the matching torrent.
///
/// Content depends only on `(seed, file index, offset)`, so the same arguments always
/// produce byte-identical data and torrents. Pieces span file boundaries and the last
/// piece is short, like a real multi-file torrent.
///
/// # Errors
/// Any filesystem error, or `piece_len == 0`.
pub fn build(
    root: &Path,
    name: &str,
    layout: &Layout,
    piece_len: u32,
    seed: u64,
) -> io::Result<Built> {
    if piece_len == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "piece_len is 0",
        ));
    }
    let base = root.join(name);
    let mut hasher = PieceHasher::new(piece_len as usize);
    let mut chunk = vec![0u8; 256 * 1024];
    let mut entries = Vec::with_capacity(layout.sizes.len());
    for (i, &size) in layout.sizes.iter().enumerate() {
        let comps = Layout::path(i);
        let dir = base.join(&comps[0]);
        fs::create_dir_all(&dir)?;
        let mut out = BufWriter::with_capacity(chunk.len(), File::create(dir.join(&comps[1]))?);
        let mut rng = Rng::new(seed ^ (i as u64).wrapping_mul(0xA24B_AED4_963E_E407));
        let mut left = size;
        while left > 0 {
            let n = left.min(chunk.len() as u64) as usize;
            rng.fill(&mut chunk[..n]);
            out.write_all(&chunk[..n])?;
            hasher.update(&chunk[..n]);
            left -= n as u64;
        }
        out.flush()?;
        let path: Vec<OwnedValue> = comps.iter().map(|c| OwnedValue::from(c.as_str())).collect();
        entries.push(
            OwnedValue::dict()
                .with("length", size as i64)
                .with("path", path),
        );
    }
    let pieces = hasher.finish();
    let num_pieces = pieces.len() / 20;
    let info = OwnedValue::dict()
        .with("files", entries)
        .with("name", name)
        .with("piece length", i64::from(piece_len))
        .with("pieces", pieces);
    Ok(Built {
        torrent: OwnedValue::dict().with("info", info).to_bytes(),
        name: name.to_owned(),
        total_bytes: layout.total(),
        num_pieces,
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use nt_metainfo::Metainfo;

    #[test]
    fn torrent_matches_files() {
        let dir = tempfile::tempdir().unwrap();
        let piece = 16 * 1024u32;
        // Mixed: tiny, empty, spanning, and a piece-unaligned tail.
        let layout = Layout {
            sizes: vec![5, 0, 100_000, 17, u64::from(piece) * 3, 1],
        };
        let built = build(dir.path(), "t", &layout, piece, 42).unwrap();
        let m = Metainfo::from_bytes(&built.torrent).unwrap();
        assert_eq!(m.name, "t");
        assert_eq!(m.piece_length, piece);
        assert_eq!(m.content_length(), layout.total());
        assert_eq!(m.num_pieces() as usize, built.num_pieces);

        let mut all = Vec::new();
        for (i, &size) in layout.sizes.iter().enumerate() {
            let [d, f] = Layout::path(i);
            let bytes = fs::read(dir.path().join("t").join(d).join(f)).unwrap();
            assert_eq!(bytes.len() as u64, size);
            all.extend(bytes);
        }
        assert_eq!(all.len() as u64, layout.total());
        for (i, chunk) in all.chunks(piece as usize).enumerate() {
            let want = m.piece_hash_v1((i as u32).into()).unwrap();
            assert_eq!(nt_hash::sha1(chunk).as_bytes(), want, "piece {i}");
        }
    }

    #[test]
    fn deterministic_and_seed_sensitive() {
        let layout = Layout::ranged(10, 1, 50_000, 7);
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        let c = tempfile::tempdir().unwrap();
        let ta = build(a.path(), "x", &layout, 8192, 1).unwrap().torrent;
        let tb = build(b.path(), "x", &layout, 8192, 1).unwrap().torrent;
        let tc = build(c.path(), "x", &layout, 8192, 2).unwrap().torrent;
        assert_eq!(ta, tb);
        assert_ne!(ta, tc);
    }

    #[test]
    fn layouts() {
        let l = Layout::ranged(100, 4096, 65536, 3);
        assert!(l.sizes.iter().all(|s| (4096..=65536).contains(s)));
        let h = Layout::huge_plus_small(1 << 20, 3, 10);
        assert_eq!(h.total(), (1 << 20) + 30);
    }
}
