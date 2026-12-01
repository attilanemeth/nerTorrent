use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::ops::Range;

use nt_bencode::{OwnedValue, encode_bytes};
use nt_core::{Id20, Id32};

use super::layout::Layout;
use super::{BuildError, BuildOptions, BuiltTorrent};
use crate::{FileEntry, Metainfo, merkle};

pub(super) fn validate_options(options: &BuildOptions) -> Result<(), BuildError> {
    if options.announce.as_deref().is_some_and(str::is_empty) {
        return Err(BuildError::InvalidOption("empty announce URL"));
    }
    if options
        .announce_list
        .iter()
        .any(|tier| tier.is_empty() || tier.iter().any(String::is_empty))
    {
        return Err(BuildError::InvalidOption("empty announce tier or URL"));
    }
    if options.url_list.iter().any(String::is_empty) {
        return Err(BuildError::InvalidOption("empty web seed URL"));
    }
    if options.nodes.iter().any(|node| {
        node.port == 0
            || node.host.is_empty()
            || node
                .host
                .chars()
                .any(|c| c.is_whitespace() || c.is_control())
    }) {
        return Err(BuildError::InvalidOption("invalid DHT node host or port"));
    }
    Ok(())
}

pub(super) fn finish(
    layout: &Layout,
    v1: Vec<Id20>,
    v2: Vec<Vec<Id32>>,
    options: &BuildOptions,
) -> Result<BuiltTorrent, BuildError> {
    let mut info = OwnedValue::dict()
        .with("name", layout.name.as_str())
        .with("piece length", i64::from(layout.piece_length));
    if options.private {
        info = info.with("private", 1);
    }
    if let Some(source) = &options.source {
        info = info.with("source", source.as_str());
    }
    if layout.format.has_v1() {
        info = add_v1(info, layout, &v1)?;
    }

    let mut top = outer_fields(options);
    let mut layers = BTreeMap::new();
    let mut roots = Vec::new();
    if layout.format.has_v2() {
        let tree = add_v2(layout, v2, &mut layers, &mut roots)?;
        info = info
            .with("file tree", OwnedValue::Dict(tree))
            .with("meta version", 2);
        let encoded_layers = layers
            .iter()
            .map(|(root, hashes)| {
                (
                    root.as_bytes().to_vec(),
                    OwnedValue::Bytes(flatten_hashes(hashes.iter().map(|hash| &hash.0))),
                )
            })
            .collect();
        top.insert(b"piece layers".to_vec(), OwnedValue::Dict(encoded_layers));
    }
    top.insert(b"info".to_vec(), info);
    let (bytes, info_range) = encode(top);
    let parsed = Metainfo::from_bytes(&bytes).map_err(BuildError::Parse)?;
    if parsed.raw_info() != &bytes[info_range.clone()] {
        return Err(BuildError::RoundTrip("info dictionary"));
    }
    validate(&parsed, layout, &v1, &roots, &layers)?;
    Ok(BuiltTorrent {
        bytes,
        info_range,
        info_hash: parsed.info_hash,
        piece_length: layout.piece_length,
        piece_count: layout.piece_count,
        metainfo: parsed,
    })
}

type Dict = BTreeMap<Vec<u8>, OwnedValue>;

fn add_v1(
    mut info: OwnedValue,
    layout: &Layout,
    hashes: &[Id20],
) -> Result<OwnedValue, BuildError> {
    info = info.with("pieces", flatten_hashes(hashes.iter().map(|hash| &hash.0)));
    if layout.single_file {
        let entry = &layout.files[0].entry;
        return Ok(add_file_attrs(
            info.with("length", bencode_length(entry.length)?),
            entry,
        ));
    }
    let files: Vec<OwnedValue> = layout
        .entries()
        .map(|entry| {
            let file = OwnedValue::dict()
                .with("length", bencode_length(entry.length)?)
                .with("path", strings(&entry.path));
            Ok(add_file_attrs(file, entry))
        })
        .collect::<Result<_, BuildError>>()?;
    Ok(info.with("files", files))
}

fn add_v2(
    layout: &Layout,
    hashes: Vec<Vec<Id32>>,
    layers: &mut BTreeMap<Id32, Vec<Id32>>,
    roots: &mut Vec<Option<Id32>>,
) -> Result<Dict, BuildError> {
    let mut tree = Dict::new();
    for (file, hashes) in layout.files.iter().zip(hashes) {
        let entry = &file.entry;
        let mut leaf = add_file_attrs(
            OwnedValue::dict().with("length", bencode_length(entry.length)?),
            entry,
        );
        let root = match hashes.as_slice() {
            [] => None,
            [only] => Some(*only),
            _ => {
                let root = merkle::file_root_from_layer(&hashes, layout.piece_length)
                    .ok_or(BuildError::RoundTrip("v2 file root"))?;
                match layers.entry(root) {
                    Entry::Vacant(slot) => {
                        slot.insert(hashes);
                    }
                    Entry::Occupied(slot) if slot.get() != &hashes => {
                        return Err(BuildError::RoundTrip("conflicting v2 piece layers"));
                    }
                    Entry::Occupied(_) => {}
                }
                Some(root)
            }
        };
        if let Some(root) = root {
            leaf = leaf.with("pieces root", root.as_bytes().as_slice());
        }
        roots.push(root);
        insert_leaf(&mut tree, &entry.path, leaf)?;
    }
    Ok(tree)
}

fn add_file_attrs(mut dict: OwnedValue, entry: &FileEntry) -> OwnedValue {
    let attr: Vec<_> = [
        (b'p', entry.pad),
        (b'h', entry.hidden),
        (b'x', entry.executable),
        (b'l', entry.is_symlink()),
    ]
    .into_iter()
    .filter_map(|(flag, enabled)| enabled.then_some(flag))
    .collect();
    if !attr.is_empty() {
        dict = dict.with("attr", attr);
    }
    if let Some(target) = &entry.symlink_target {
        dict = dict.with("symlink path", strings(target));
    }
    if let Some(hash) = &entry.sha1 {
        dict = dict.with("sha1", hash.as_bytes().as_slice());
    }
    dict
}

fn insert_leaf(mut tree: &mut Dict, path: &[String], leaf: OwnedValue) -> Result<(), BuildError> {
    for component in path {
        let child = tree
            .entry(component.as_bytes().to_vec())
            .or_insert_with(OwnedValue::dict);
        let OwnedValue::Dict(dict) = child else {
            return Err(BuildError::RoundTrip("v2 file tree"));
        };
        tree = dict;
    }
    tree.insert(Vec::new(), leaf);
    Ok(())
}

fn outer_fields(options: &BuildOptions) -> Dict {
    let mut top = Dict::new();
    let announce = options
        .announce
        .as_ref()
        .or_else(|| options.announce_list.first()?.first());
    for (name, value) in [
        ("announce", announce),
        ("comment", options.comment.as_ref()),
        ("created by", options.created_by.as_ref()),
    ] {
        if let Some(value) = value {
            top.insert(name.as_bytes().to_vec(), value.as_str().into());
        }
    }
    if let Some(creation_date) = options.creation_date {
        top.insert(b"creation date".to_vec(), creation_date.into());
    }
    if !options.announce_list.is_empty() {
        let tiers: Vec<_> = options
            .announce_list
            .iter()
            .map(|tier| OwnedValue::List(strings(tier)))
            .collect();
        top.insert(b"announce-list".to_vec(), tiers.into());
    }
    if !options.url_list.is_empty() {
        top.insert(b"url-list".to_vec(), strings(&options.url_list).into());
    }
    if !options.nodes.is_empty() {
        let nodes: Vec<_> = options
            .nodes
            .iter()
            .map(|node| {
                OwnedValue::List(vec![node.host.as_str().into(), i64::from(node.port).into()])
            })
            .collect();
        top.insert(b"nodes".to_vec(), nodes.into());
    }
    top
}

fn encode(top: Dict) -> (Vec<u8>, Range<usize>) {
    let mut bytes = vec![b'd'];
    let mut info_range = 0..0;
    for (key, value) in top {
        encode_bytes(&mut bytes, &key);
        let start = bytes.len();
        value.encode_into(&mut bytes);
        if key == b"info" {
            info_range = start..bytes.len();
        }
    }
    bytes.push(b'e');
    (bytes, info_range)
}

fn validate(
    parsed: &Metainfo,
    layout: &Layout,
    v1: &[Id20],
    roots: &[Option<Id32>],
    layers: &BTreeMap<Id32, Vec<Id32>>,
) -> Result<(), BuildError> {
    if parsed.piece_length != layout.piece_length || parsed.num_pieces() != layout.piece_count {
        return Err(BuildError::RoundTrip("piece geometry"));
    }
    if parsed.name != layout.name || parsed.files.len() != layout.entries().count() {
        return Err(BuildError::RoundTrip("file list"));
    }
    if parsed.info_hash.v1().is_some() != layout.format.has_v1()
        || parsed.info_hash.v2().is_some() != layout.format.has_v2()
    {
        return Err(BuildError::RoundTrip("info hash versions"));
    }
    let hashes_match = match parsed.piece_hashes_v1() {
        Some(hashes) => layout.format.has_v1() && hashes.iter().eq(v1.iter().map(Id20::as_bytes)),
        None => !layout.format.has_v1(),
    };
    if !hashes_match {
        return Err(BuildError::RoundTrip("v1 piece hashes"));
    }
    let mut roots = roots.iter();
    for (index, (entry, expected)) in parsed.files.iter().zip(layout.entries()).enumerate() {
        let root = if expected.pad {
            None
        } else {
            roots.next().copied().flatten()
        };
        if entry.path != expected.path
            || entry.length != expected.length
            || entry.offset != expected.offset
            || entry.pad != expected.pad
            || entry.executable != expected.executable
            || entry.hidden != expected.hidden
            || entry.is_symlink() != expected.is_symlink()
            || entry.symlink_target != expected.symlink_target
            || entry.sha1 != expected.sha1
            || entry.pieces_root != root
        {
            return Err(BuildError::RoundTrip("file list"));
        }
        if entry.length > u64::from(layout.piece_length)
            && let Some(root) = entry.pieces_root
        {
            let expected = layers
                .get(&root)
                .ok_or(BuildError::RoundTrip("missing v2 piece layer"))?;
            if parsed.piece_layer(index) != Some(expected.as_slice()) {
                return Err(BuildError::RoundTrip("v2 piece layer"));
            }
        }
    }
    Ok(())
}

fn flatten_hashes<'a, const LEN: usize>(hashes: impl Iterator<Item = &'a [u8; LEN]>) -> Vec<u8> {
    hashes.flatten().copied().collect()
}

fn strings(values: &[String]) -> Vec<OwnedValue> {
    values.iter().map(|value| value.as_str().into()).collect()
}

fn bencode_length(length: u64) -> Result<i64, BuildError> {
    i64::try_from(length).map_err(|_| BuildError::Limit("file length"))
}
