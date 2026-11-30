//! Metainfo-specific limits applied while bencode values are built.

use nt_bencode::{DEFAULT_MAX_DEPTH, Decoder, ErrorKind, FieldLimits, Value};

use crate::{MetainfoError, MetainfoLimits};

#[derive(Clone, Copy)]
enum Scope {
    Torrent,
    Info,
    FileTree,
}

pub(crate) fn decode(
    data: &[u8],
    limits: MetainfoLimits,
    bare_info: bool,
) -> Result<Value<'_>, MetainfoError> {
    let root = if bare_info {
        Scope::Info
    } else {
        Scope::Torrent
    };
    let decoder = Decoder {
        // Leave space for the metainfo and info dictionaries and the file properties.
        max_depth: limits
            .max_path_depth
            .saturating_add(5)
            .max(DEFAULT_MAX_DEPTH),
    };
    let mut tree_nodes_left = limits.max_file_tree_nodes;
    let mut tree_files_left = limits.max_files;
    decoder
        .decode_with_field_limits(data, limits.bencode, root, |scope, key, start| {
            let mut field = FieldLimits::default();
            match (scope, key, start) {
                (Scope::Torrent, b"info", b'd') => field.children = Some(Scope::Info),
                (Scope::Torrent, b"piece layers", b'd') => {
                    field.max_encoded_len =
                        Some((limits.max_piece_layers_bytes, "piece layers bytes"));
                }
                (Scope::Info, b"files", b'l') => {
                    field.max_list_items = Some((limits.max_files, "file count"));
                }
                (Scope::Info, b"file tree", b'd') => {
                    charge(&mut tree_nodes_left, "file tree nodes")?;
                    field.children = Some(Scope::FileTree);
                }
                (Scope::FileTree, b"", _) => charge(&mut tree_files_left, "file count")?,
                (Scope::FileTree, _, _) => {
                    charge(&mut tree_nodes_left, "file tree nodes")?;
                    field.children = Some(Scope::FileTree);
                }
                _ => {}
            }
            Ok(field)
        })
        .map_err(|err| match err.kind {
            ErrorKind::FieldLimit(name) => MetainfoError::Limit(name),
            _ => err.into(),
        })
}

fn charge(left: &mut usize, name: &'static str) -> Result<(), &'static str> {
    *left = left.checked_sub(1).ok_or(name)?;
    Ok(())
}
