use std::borrow::Borrow;
use std::collections::BTreeSet;
use std::io;
use std::path::{Component, Path, PathBuf};

use nt_core::PieceIndex;
use nt_metainfo::FileEntry;
use nt_metainfo::path::{component_key, find_conflict, is_sanitized_component};

mod symlinks;
pub use symlinks::SymlinkPolicy;
pub(crate) use symlinks::SymlinkTarget;
use symlinks::Symlinks;

/// One entry in the torrent's storage layout, in torrent order.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct LayoutFile {
    /// Path relative to the download root. Must contain only normal components.
    pub path: PathBuf,
    /// File length in bytes.
    pub length: u64,
    /// Virtual entry in the byte layout. Padding reads as zeros. BEP 47
    /// symlinks use the same flag and occupy zero bytes.
    pub pad: bool,
}

impl LayoutFile {
    /// Maps a parsed metainfo entry to its path relative to the save root.
    /// Set `pad` for entries that represent padding in this storage layout.
    ///
    /// BEP 47 symlink entries retain their layout index and occupy no piece data.
    /// Use [`StorageLayout::with_symlinks`] before binding to enable link creation.
    #[must_use]
    pub fn from_metainfo(path: PathBuf, entry: &FileEntry, pad: bool) -> Self {
        Self {
            path,
            length: entry.length,
            pad: pad || entry.is_symlink(),
        }
    }
}

/// Invalid layout input.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum LayoutError {
    /// `piece_length` was zero.
    #[error("piece length must be non-zero")]
    ZeroPieceLength,
    /// A path was empty, absolute, or used a component that is unsafe for output.
    #[error("unsafe file path: {0:?}")]
    UnsafePath(PathBuf),
    /// Two output paths alias or conflict as a file and a directory.
    #[error("conflicting file paths: {first:?} and {second:?}")]
    PathConflict {
        /// First conflicting path.
        first: PathBuf,
        /// Second conflicting path.
        second: PathBuf,
    },
    /// A metainfo symlink or its target does not match the storage layout.
    #[error("symlink does not match the storage layout: {0:?}")]
    InvalidSymlink(PathBuf),
    /// Total length overflowed `u64` or the piece count overflowed `u32`.
    #[error("torrent too large")]
    TooLarge,
}

/// Normalised file path for comparing output reservations.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OutputPathKey(Vec<String>);

impl OutputPathKey {
    /// Builds a comparison key from a path's components without resolving it.
    #[must_use]
    pub fn from_path(path: &Path) -> Self {
        Self(path.components().map(key_component).collect())
    }

    /// Canonically folded path components, including the root or volume for absolute paths.
    ///
    /// This key already orders by components. To index conflicts, look up each
    /// proper component prefix and seek from the inclusive lower bound, taking
    /// entries while they start with these components. This key represents
    /// paths only. See [`crate::bound::OutputPathKey::ordered`] for handle-bound
    /// reservations with filesystem identity checks.
    #[must_use]
    pub fn components(&self) -> &[String] {
        &self.0
    }

    /// True if the same file is reserved, or either path requires the other as a directory.
    #[must_use]
    pub fn conflicts_with(&self, other: &Self) -> bool {
        self.0.starts_with(&other.0) || other.0.starts_with(&self.0)
    }
}

impl Borrow<[String]> for OutputPathKey {
    fn borrow(&self) -> &[String] {
        self.components()
    }
}

/// A contiguous byte range inside one file.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct FileSlice {
    /// Index into [`StorageLayout::files`].
    pub file: usize,
    /// Byte offset within the file.
    pub file_offset: u64,
    /// Length in bytes.
    pub len: u32,
    /// True if the file is a padding file (no I/O).
    pub pad: bool,
}

/// Maps `(piece, offset, len)` onto files. Built by the session from metainfo.
#[derive(Clone, Debug)]
pub struct StorageLayout {
    files: Vec<LayoutFile>,
    pub(crate) symlinks: Symlinks,
    /// Absolute start offset of each file; non-decreasing.
    starts: Vec<u64>,
    piece_length: u32,
    total_length: u64,
}

impl StorageLayout {
    /// Validates paths and computes offsets.
    ///
    /// # Errors
    /// See [`LayoutError`].
    pub fn new(files: Vec<LayoutFile>, piece_length: u32) -> Result<Self, LayoutError> {
        if piece_length == 0 {
            return Err(LayoutError::ZeroPieceLength);
        }
        let mut starts = Vec::with_capacity(files.len());
        let mut total = 0u64;
        let mut output_paths = Vec::new();
        let mut output_files = Vec::new();
        for f in &files {
            let components = f.path.components();
            if components.clone().next().is_none() {
                return Err(LayoutError::UnsafePath(f.path.clone()));
            }
            let mut output_path = Vec::new();
            for component in components {
                let Component::Normal(name) = component else {
                    return Err(LayoutError::UnsafePath(f.path.clone()));
                };
                if !f.pad {
                    let name = name
                        .to_str()
                        .filter(|name| is_sanitized_component(name))
                        .ok_or_else(|| LayoutError::UnsafePath(f.path.clone()))?;
                    output_path.push(name);
                }
            }
            if !f.pad {
                output_paths.push(output_path);
                output_files.push(&f.path);
            }
            starts.push(total);
            total = total.checked_add(f.length).ok_or(LayoutError::TooLarge)?;
        }
        if u32::try_from(total.div_ceil(u64::from(piece_length))).is_err() {
            return Err(LayoutError::TooLarge);
        }
        if let Some((a, b)) = find_conflict(&output_paths) {
            return Err(LayoutError::PathConflict {
                first: output_files[a].clone(),
                second: output_files[b].clone(),
            });
        }
        Ok(Self {
            files,
            symlinks: Symlinks::default(),
            starts,
            piece_length,
            total_length: total,
        })
    }

    /// Files in torrent order.
    #[must_use]
    pub fn files(&self) -> &[LayoutFile] {
        &self.files
    }

    /// Normalised absolute output keys for every real file, including empty files.
    /// Resolves the caller-selected root through its nearest existing ancestor.
    /// Call on a disk thread before reserving the keys and starting any writes. Use
    /// the same configured root for storage, and keep the reservation until I/O stops.
    /// Use [`OutputPathKey::conflicts_with`] to include file/directory conflicts.
    ///
    /// # Errors
    /// I/O errors resolving the configured root. A missing root can still be reserved.
    pub fn output_path_keys(&self, root: &Path) -> io::Result<BTreeSet<OutputPathKey>> {
        if self.files.iter().all(|f| f.pad) {
            return Ok(BTreeSet::new());
        }
        let absolute = reservation_root(root)?;
        Ok(self.output_path_keys_at(&absolute))
    }

    /// Normalised output keys under an already resolved absolute root. Uses the supplied
    /// spelling without consulting the filesystem, so a recorded root cannot be redirected.
    #[must_use]
    pub fn output_path_keys_at(&self, root: &Path) -> BTreeSet<OutputPathKey> {
        let prefix: Vec<_> = root.components().map(key_component).collect();
        self.files
            .iter()
            .filter(|f| !f.pad)
            .map(|file| {
                let mut components = prefix.clone();
                components.extend(file.path.components().map(key_component));
                OutputPathKey(components)
            })
            .collect()
    }

    /// Reserve logical names and their appended incomplete-file variants.
    #[must_use]
    pub fn output_path_keys_at_partial(&self, root: &Path) -> BTreeSet<OutputPathKey> {
        let mut keys = self.output_path_keys_at(root);
        let prefix: Vec<_> = root.components().map(key_component).collect();
        for file in self.files.iter().filter(|file| !file.pad) {
            let mut components = prefix.clone();
            components.extend(
                crate::partial_file_path(&file.path)
                    .components()
                    .map(key_component),
            );
            keys.insert(OutputPathKey(components));
        }
        keys
    }

    /// Nominal piece length.
    #[must_use]
    pub const fn piece_length(&self) -> u32 {
        self.piece_length
    }

    /// Sum of all file lengths (including padding files).
    #[must_use]
    pub const fn total_length(&self) -> u64 {
        self.total_length
    }

    /// Number of pieces.
    #[must_use]
    pub fn num_pieces(&self) -> u32 {
        // Checked in `new`.
        u32::try_from(self.total_length.div_ceil(u64::from(self.piece_length))).unwrap_or(u32::MAX)
    }

    /// Length of `piece` (the last piece may be short); `None` if out of range.
    #[must_use]
    pub fn piece_len(&self, piece: PieceIndex) -> Option<u32> {
        if piece.0 >= self.num_pieces() {
            return None;
        }
        let start = u64::from(piece.0) * u64::from(self.piece_length);
        let len = (self.total_length - start).min(u64::from(self.piece_length));
        u32::try_from(len).ok()
    }

    /// Splits `[offset, offset+len)` of `piece` into per-file slices (in order, zero-length
    /// files skipped). `None` if the range does not lie within the piece.
    #[must_use]
    pub fn slices(&self, piece: PieceIndex, offset: u32, len: u32) -> Option<Slices<'_>> {
        let piece_len = self.piece_len(piece)?;
        if u64::from(offset) + u64::from(len) > u64::from(piece_len) {
            return None;
        }
        let pos = u64::from(piece.0) * u64::from(self.piece_length) + u64::from(offset);
        let idx = self.starts.partition_point(|&s| s <= pos).saturating_sub(1);
        Some(Slices {
            layout: self,
            idx,
            pos,
            remaining: u64::from(len),
        })
    }
}

/// Iterator returned by [`StorageLayout::slices`].
#[derive(Debug)]
pub struct Slices<'a> {
    layout: &'a StorageLayout,
    idx: usize,
    pos: u64,
    remaining: u64,
}

impl Iterator for Slices<'_> {
    type Item = FileSlice;

    fn next(&mut self) -> Option<FileSlice> {
        while self.remaining > 0 {
            let f = self.layout.files.get(self.idx)?;
            let start = *self.layout.starts.get(self.idx)?;
            let end = start + f.length;
            if self.pos >= end {
                self.idx += 1;
                continue;
            }
            let n = self.remaining.min(end - self.pos);
            let out = FileSlice {
                file: self.idx,
                file_offset: self.pos - start,
                len: u32::try_from(n).ok()?,
                pad: f.pad,
            };
            self.pos += n;
            self.remaining -= n;
            return Some(out);
        }
        None
    }
}

fn reservation_root(root: &Path) -> io::Result<PathBuf> {
    let root = if root.as_os_str().is_empty() {
        Path::new(".")
    } else {
        root
    };
    let absolute = std::path::absolute(root)?;
    let mut ancestor = absolute.as_path();
    let mut missing = Vec::new();
    loop {
        match ancestor.canonicalize() {
            Ok(mut canonical) => {
                canonical.extend(missing.into_iter().rev());
                return Ok(canonical);
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let Some(name) = ancestor.file_name() else {
                    return Err(error);
                };
                let Some(parent) = ancestor.parent() else {
                    return Err(error);
                };
                missing.push(name);
                ancestor = parent;
            }
            Err(error) => return Err(error),
        }
    }
}

pub(crate) fn key_component(component: Component<'_>) -> String {
    let spelling = component.as_os_str().to_string_lossy();
    #[cfg(windows)]
    if matches!(component, Component::Normal(_)) {
        return component_key(spelling.trim_end_matches(['.', ' ']));
    }
    component_key(&spelling)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f(name: &str, length: u64, pad: bool) -> LayoutFile {
        LayoutFile {
            path: name.into(),
            length,
            pad,
        }
    }

    #[test]
    fn rejects_bad_paths() {
        for p in [
            "",
            "/etc/passwd",
            "../x",
            "a/../b",
            "./a",
            "COM¹.txt",
            "file. ",
            "file:stream",
        ] {
            let r = StorageLayout::new(vec![f(p, 1, false)], 16);
            assert!(matches!(r, Err(LayoutError::UnsafePath(_))), "{p}");
        }
        assert_eq!(
            StorageLayout::new(vec![f("a", 1, false)], 0).unwrap_err(),
            LayoutError::ZeroPieceLength
        );
    }

    #[test]
    fn validates_output_conflicts_with_virtual_padding() {
        for (a, b) in [
            ("Readme", "README"),
            ("é", "e\u{301}"),
            ("dir", "DIR/child"),
        ] {
            assert!(matches!(
                StorageLayout::new(vec![f(a, 1, false), f(b, 1, false)], 16),
                Err(LayoutError::PathConflict { .. })
            ));
        }
        assert!(StorageLayout::new(vec![f("same", 1, true), f("same", 1, false)], 16).is_ok());
    }

    #[test]
    fn output_reservations_share_normalized_absolute_keys_and_include_empty_files() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("Missing");
        let a =
            StorageLayout::new(vec![f("Straße/É", 0, false), f("virtual", 10, true)], 16).unwrap();
        let b = StorageLayout::new(vec![f("STRASSE/e\u{301}", 8, false)], 16).unwrap();
        let a_keys = a.output_path_keys(&root).unwrap();
        assert_eq!(a_keys.len(), 1);
        assert!(!root.exists());
        std::fs::create_dir(&root).unwrap();
        assert_eq!(
            a_keys,
            b.output_path_keys(&dir.path().join("Missing/.")).unwrap()
        );
        let child = StorageLayout::new(vec![f("Child", 0, false)], 16).unwrap();
        let child_keys = child.output_path_keys(&root.join("STRASSE/É")).unwrap();
        assert!(
            a_keys
                .first()
                .unwrap()
                .conflicts_with(child_keys.first().unwrap())
        );
    }

    #[cfg(unix)]
    #[test]
    fn output_reservations_resolve_aliases_of_the_configured_root() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let real = temp.path().join("real");
        let alias = temp.path().join("alias");
        std::fs::create_dir(&real).unwrap();
        symlink(&real, &alias).unwrap();
        let layout = StorageLayout::new(vec![f("file", 0, false)], 16).unwrap();
        assert_eq!(
            layout.output_path_keys(&real.join("missing")).unwrap(),
            layout.output_path_keys(&alias.join("missing")).unwrap(),
        );
    }

    #[test]
    fn piece_spanning_three_files() {
        let l = StorageLayout::new(
            vec![
                f("a", 10, false),
                f("e", 0, false),
                f("b", 3, false),
                f("c", 2, true),
                f("d", 40, false),
            ],
            16,
        )
        .unwrap();
        assert_eq!(l.total_length(), 55);
        assert_eq!(l.num_pieces(), 4);
        assert_eq!(l.piece_len(PieceIndex(3)), Some(7));
        assert_eq!(l.piece_len(PieceIndex(4)), None);
        let s: Vec<_> = l.slices(PieceIndex(0), 0, 16).unwrap().collect();
        assert_eq!(
            s,
            vec![
                FileSlice {
                    file: 0,
                    file_offset: 0,
                    len: 10,
                    pad: false
                },
                FileSlice {
                    file: 2,
                    file_offset: 0,
                    len: 3,
                    pad: false
                },
                FileSlice {
                    file: 3,
                    file_offset: 0,
                    len: 2,
                    pad: true
                },
                FileSlice {
                    file: 4,
                    file_offset: 0,
                    len: 1,
                    pad: false
                },
            ]
        );
        let s: Vec<_> = l.slices(PieceIndex(0), 9, 5).unwrap().collect();
        assert_eq!(s.iter().map(|x| x.len).sum::<u32>(), 5);
        assert_eq!(s[0].file_offset, 9);
        // Last short piece.
        let s: Vec<_> = l.slices(PieceIndex(3), 0, 7).unwrap().collect();
        assert_eq!(
            s,
            vec![FileSlice {
                file: 4,
                file_offset: 33,
                len: 7,
                pad: false
            }]
        );
        assert!(l.slices(PieceIndex(3), 0, 8).is_none());
        assert!(l.slices(PieceIndex(0), 10, 7).is_none());
        assert_eq!(l.slices(PieceIndex(0), 4, 0).unwrap().count(), 0);
    }
}
