//! BEP 52 glue: storage layout, piece geometry and which v2 torrents the session can run.
//!
//! A v2-only torrent aligns every file to a piece boundary, so the last piece of each file is
//! short. Storage models the gaps as virtual BEP 47 padding files (no I/O, read as zeros), so
//! the linear piece space of `nt-storage` equals the aligned piece space of the metainfo.
//! Checks read only real file data. Write-through verification truncates virtual padding.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use nt_core::{Id32, PieceIndex};
use nt_metainfo::Metainfo;
use nt_storage::{LayoutError, LayoutFile, StorageLayout};

/// True for a torrent with no v1 piece hashes, which uses v2-only piece geometry.
pub(crate) fn is_v2_only(meta: &Metainfo) -> bool {
    meta.piece_hashes_v1().is_none()
}

/// Why the session cannot run this torrent at all, if it cannot (missing piece layers are
/// not checked here: a magnet fetches them, see [`missing_layers`]).
pub(crate) fn geometry_error(meta: &Metainfo) -> Option<&'static str> {
    if !is_v2_only(meta) {
        return None;
    }
    nt_storage::v2::V2Layout::new(meta)
        .is_none()
        .then_some("invalid v2 piece geometry")
}

/// A v2-only torrent that needs to fetch piece layers to start downloading payload.
pub(crate) fn missing_layers(meta: &Metainfo) -> bool {
    is_v2_only(meta) && has_missing_piece_layers(meta)
}

pub(crate) fn has_missing_piece_layers(meta: &Metainfo) -> bool {
    meta.files.iter().enumerate().any(|(i, f)| {
        !f.pad && f.length > u64::from(meta.piece_length) && meta.piece_layer(i).is_none()
    })
}

/// Why the session cannot run a torrent that was added from a `.torrent` file, if it cannot.
/// A file without its piece layers is refused (only magnets fetch layers over the wire).
pub(crate) fn unsupported(meta: &Metainfo) -> Option<&'static str> {
    geometry_error(meta).or_else(|| {
        missing_layers(meta).then_some(
            "v2 torrent without piece layers (add it as a magnet link to fetch them from peers)",
        )
    })
}

/// Encodes the `piece layers` dictionary body (`root -> concatenated hashes`).
pub(crate) fn encode_layers(layers: &BTreeMap<Id32, Vec<[u8; 32]>>) -> Vec<u8> {
    let mut out = vec![b'd'];
    for (root, hashes) in layers {
        nt_bencode::encode_bytes(&mut out, root.as_bytes());
        nt_bencode::encode_bytes(&mut out, hashes.as_flattened());
    }
    out.push(b'e');
    out
}

/// Parses `raw_info` together with an encoded `piece layers` dictionary. The parser hashes
/// the info again and checks every layer against its file's pieces root, so the result is
/// authenticated whatever the layers' origin. Blocking: run on a worker thread.
pub(crate) fn rebuild_with_layers(
    raw_info: &[u8],
    layers: &[u8],
) -> Result<Metainfo, nt_metainfo::MetainfoError> {
    let mut torrent = b"d4:info".to_vec();
    torrent.extend_from_slice(raw_info);
    torrent.extend_from_slice(b"12:piece layers");
    torrent.extend_from_slice(layers);
    torrent.push(b'e');
    // The limit counts the encoded dictionary, not just the hashes.
    let limits = nt_metainfo::MetainfoLimits {
        max_piece_layers_bytes: nt_metainfo::MAX_PIECE_LAYERS_BYTES * 2,
        ..nt_metainfo::MetainfoLimits::default()
    };
    Metainfo::from_bytes_with_limits(&torrent, limits)
}

/// Storage layout of a v2-only torrent: each file is followed by a virtual padding file up
/// to the next piece boundary.
pub(crate) fn layout_v2(meta: &Metainfo) -> Result<StorageLayout, LayoutError> {
    let single = meta.is_single_file();
    let piece = u64::from(meta.piece_length);
    let mut files = Vec::with_capacity(meta.files.len() * 2);
    for (i, f) in meta.files.iter().enumerate() {
        let mut path = PathBuf::new();
        if !single {
            path.push(meta.storage_root_name());
        }
        for c in &f.path {
            path.push(c);
        }
        files.push(LayoutFile::from_metainfo(path, f, false));
        let tail = f.length % piece;
        if tail != 0 {
            files.push(LayoutFile {
                path: PathBuf::from(format!(".pad/{i}")),
                length: piece - tail,
                pad: true,
            });
        }
    }
    StorageLayout::new(files, meta.piece_length)
}

/// Pieces shorter than the piece length as sorted `(piece, length)`: the last piece of the
/// torrent for v1 and hybrid, the last piece of every non-empty file for v2-only.
pub(crate) fn short_pieces(meta: &Metainfo) -> Arc<[(u32, u32)]> {
    if is_v2_only(meta) {
        return file_tails(meta);
    }
    if let Some(last) = meta.num_pieces().checked_sub(1) {
        let len = meta.piece_len(PieceIndex(last));
        if len < meta.piece_length {
            return Arc::from([(last, len)]);
        }
    }
    Arc::from([])
}

/// Payload lengths at aligned file ends of a v2-only torrent.
fn file_tails(meta: &Metainfo) -> Arc<[(u32, u32)]> {
    let piece = u64::from(meta.piece_length);
    meta.files
        .iter()
        .filter(|f| !f.pad && f.length % piece != 0)
        .filter_map(|f| {
            let last = u32::try_from(f.offset / piece + f.length / piece).ok()?;
            Some((last, (f.length % piece) as u32))
        })
        .collect()
}
