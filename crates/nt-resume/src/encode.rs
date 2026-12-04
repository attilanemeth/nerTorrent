use std::{
    collections::{BTreeMap, BTreeSet},
    net::IpAddr,
};

use nt_bencode::{encode_bytes, encode_int};
use nt_hash::sha256;

use crate::{
    BanMetadata, FILE_STATE_BYTES, FORMAT_VERSION, MAX_BANNED_PEERS, MISSING_MTIME_NANOS,
    ResumeData, SaveVolume, Stats, save_path,
};

pub(crate) fn encode(data: &ResumeData, metadata: &BTreeMap<IpAddr, BanMetadata>) -> Vec<u8> {
    let mut out = Vec::new();
    let mut packed = Vec::new();

    out.push(b'd');
    if data.auto_managed {
        integer(&mut out, b"auto_managed", 1);
    }
    let mut ordered;
    let mut banned = data.banned_peers.as_slice();
    if banned.len() > MAX_BANNED_PEERS && !metadata.is_empty() {
        ordered = banned.to_vec();
        ordered.sort_by_key(|ip| metadata.get(ip).and_then(|details| details.timestamp));
        banned = &ordered;
    }
    let banned = &banned[banned.len().saturating_sub(MAX_BANNED_PEERS)..];
    ban_metadata(&mut out, metadata, banned);
    if !banned.is_empty() {
        encode_bytes(&mut out, b"banned");
        out.push(b'l');
        for &address in banned {
            ip(&mut out, address);
        }
        out.push(b'e');
    }
    if !data.file_priorities.is_empty() {
        bytes(&mut out, b"file_priorities", &data.file_priorities);
    }
    packed.reserve(data.files.len() * FILE_STATE_BYTES);
    for file in &data.files {
        let (seconds, nanos) = file.mtime.map_or((0, MISSING_MTIME_NANOS), |mtime| {
            (mtime.seconds, mtime.nanos)
        });
        packed.extend_from_slice(&file.size.to_be_bytes());
        packed.extend_from_slice(&seconds.to_be_bytes());
        packed.extend_from_slice(&nanos.to_be_bytes());
    }
    bytes(&mut out, b"files", &packed);
    bytes(&mut out, b"have", data.have.as_bytes());
    if data.hybrid_verified {
        integer(&mut out, b"hybrid_verified", 1);
    }
    if let Some(v1) = data.info_hash.v1() {
        bytes(&mut out, b"info_v1", v1.as_bytes());
    }
    if let Some(v2) = data.info_hash.v2() {
        bytes(&mut out, b"info_v2", v2.as_bytes());
    }
    if data.needs_revalidation {
        integer(&mut out, b"needs_revalidation", 1);
    }
    if !data.partial_pieces.is_empty() {
        encode_bytes(&mut out, b"partial");
        out.push(b'd');
        for (piece, blocks) in &data.partial_pieces {
            packed.clear();
            packed.extend_from_slice(&blocks.len().to_be_bytes());
            packed.extend_from_slice(blocks.as_bytes());
            bytes(&mut out, &piece.0.to_be_bytes(), &packed);
        }
        out.push(b'e');
    }
    if data.paused {
        integer(&mut out, b"paused", 1);
    }
    integer(&mut out, b"piece_count", i64::from(data.have.len()));
    if !data.piece_layers.is_empty() {
        encode_bytes(&mut out, b"piece_layers");
        out.push(b'd');
        for (root, hashes) in &data.piece_layers {
            packed.clear();
            for hash in hashes {
                packed.extend_from_slice(hash.as_bytes());
            }
            bytes(&mut out, root.as_bytes(), &packed);
        }
        out.push(b'e');
    }
    if !data.piece_priorities.is_empty() {
        bytes(&mut out, b"piece_priorities", &data.piece_priorities);
    }
    if let Some(position) = data.queue_position {
        integer(&mut out, b"queue_position", i64::from(position));
    }
    let (path, encoding) = save_path::encode(&data.save_path);
    bytes(&mut out, b"save_path", &path);
    if let Some(encoding) = encoding {
        integer(&mut out, b"save_path_encoding", encoding);
    }
    match &data.save_volume {
        Some(SaveVolume::UnixMount(path)) => {
            let (path, encoding) = save_path::encode(path);
            let mut packed = Vec::with_capacity(2 + path.len());
            packed.extend([
                3,
                encoding
                    .and_then(|id| u8::try_from(id).ok())
                    .unwrap_or_default(),
            ]);
            packed.extend_from_slice(&path);
            bytes(&mut out, b"save_volume", &packed);
        }
        Some(SaveVolume::Unix(id) | SaveVolume::Windows(id)) => {
            let tag = if matches!(data.save_volume, Some(SaveVolume::Unix(_))) {
                1
            } else {
                2
            };
            let mut packed = [tag; 9];
            packed[1..].copy_from_slice(&id.to_be_bytes());
            bytes(&mut out, b"save_volume", &packed);
        }
        None => {}
    }
    if data.sequential {
        integer(&mut out, b"sequential", 1);
    }
    stats(&mut out, &data.stats);
    if data.streaming {
        integer(&mut out, b"streaming", 1);
    }
    if !data.trackers.is_empty() {
        encode_bytes(&mut out, b"trackers");
        out.push(b'l');
        for tier in &data.trackers {
            strings(&mut out, tier);
        }
        out.push(b'e');
    }
    if !data.url_seeds.is_empty() {
        encode_bytes(&mut out, b"url_seeds");
        strings(&mut out, &data.url_seeds);
    }
    integer(&mut out, b"version", FORMAT_VERSION);
    out.push(b'e');
    let checksum = sha256(&out);
    out.extend_from_slice(checksum.as_bytes());
    out
}

fn bytes(out: &mut Vec<u8>, key: &[u8], value: &[u8]) {
    encode_bytes(out, key);
    encode_bytes(out, value);
}

fn integer(out: &mut Vec<u8>, key: &[u8], value: i64) {
    encode_bytes(out, key);
    encode_int(out, value);
}

fn strings(out: &mut Vec<u8>, values: &[String]) {
    out.push(b'l');
    for value in values {
        encode_bytes(out, value.as_bytes());
    }
    out.push(b'e');
}

fn ip(out: &mut Vec<u8>, address: IpAddr) {
    match address {
        IpAddr::V4(ip) => encode_bytes(out, &ip.octets()),
        IpAddr::V6(ip) => encode_bytes(out, &ip.octets()),
    }
}

fn ban_metadata(out: &mut Vec<u8>, metadata: &BTreeMap<IpAddr, BanMetadata>, banned: &[IpAddr]) {
    if metadata.is_empty() {
        return;
    }
    let retained: BTreeSet<_> = banned.iter().collect();
    let mut entries = metadata
        .iter()
        .filter(|(ip, _)| retained.contains(ip))
        .peekable();
    if entries.peek().is_none() {
        return;
    }
    encode_bytes(out, b"ban_metadata");
    out.push(b'l');
    for (&address, details) in entries {
        out.push(b'd');
        encode_bytes(out, b"ip");
        ip(out, address);
        if let Some(reason) = details.reason {
            integer(out, b"reason", i64::from(reason));
        }
        if let Some(timestamp) = details.timestamp {
            integer(out, b"timestamp", timestamp);
        }
        out.push(b'e');
    }
    out.push(b'e');
}

fn stats(out: &mut Vec<u8>, stats: &Stats) {
    if *stats == Stats::default() {
        return;
    }
    encode_bytes(out, b"stats");
    out.push(b'd');
    if stats.active_secs != 0 {
        bytes(out, b"active_secs", &stats.active_secs.to_be_bytes());
    }
    if let Some(added_at) = stats.added_at {
        integer(out, b"added_at", added_at);
    }
    if let Some(completed_at) = stats.completed_at {
        integer(out, b"completed_at", completed_at);
    }
    if stats.downloaded != 0 {
        bytes(out, b"downloaded", &stats.downloaded.to_be_bytes());
    }
    if stats.seeding_secs != 0 {
        bytes(out, b"seeding_secs", &stats.seeding_secs.to_be_bytes());
    }
    if stats.uploaded != 0 {
        bytes(out, b"uploaded", &stats.uploaded.to_be_bytes());
    }
    out.push(b'e');
}
