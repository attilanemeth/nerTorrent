use std::collections::BTreeMap;
use std::net::IpAddr;

use nt_bencode::{Decoder, Dict, Value};
use nt_core::{Bitfield, Id20, Id32, InfoHash, PieceIndex, blocks_in_piece};
use nt_hash::sha256;

use crate::{
    BanMetadata, FILE_STATE_BYTES, FORMAT_VERSION, FileState, MAX_BANNED_PEERS, MAX_FILES,
    MAX_LAYERS, MAX_PARTIAL_PIECES, MAX_PATH_BYTES, MAX_PIECES, MAX_PRIORITY, MAX_RECORD_BYTES,
    MAX_TRACKERS, MAX_URL_BYTES, MAX_URL_SEEDS, MISSING_MTIME_NANOS, NANOS_PER_SECOND, ResumeData,
    ResumeRecord, SaveVolume, Stats, Timestamp, check_ban_metadata, save_path,
};

// nt-bencode allocates one node per container entry. Budget tokens before passing
// it a document so even unknown keys cannot expand into an arbitrarily wide tree.
const MAX_TOKENS: usize = 256 * 1024;
const MAX_DEPTH: usize = 16;
const MAX_BLOCKS: u32 = blocks_in_piece(u32::MAX);

/// A resume record could not be decoded or did not satisfy the v1 schema.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ResumeError {
    #[error("resume record exceeds {MAX_RECORD_BYTES} bytes")]
    TooLarge,
    #[error("missing or mismatched resume checksum")]
    Checksum,
    #[error("resume bencode exceeds {MAX_TOKENS} tokens")]
    TooManyTokens,
    #[error(transparent)]
    Bencode(#[from] nt_bencode::Error),
    #[error("unsupported resume format version {0}")]
    UnsupportedVersion(i64),
    #[error("missing resume field {0}")]
    MissingField(&'static str),
    #[error("invalid resume field {0}")]
    InvalidField(&'static str),
    #[error("resume field {0} exceeds its size or count limit")]
    FieldLimit(&'static str),
}

use ResumeError::{FieldLimit, InvalidField, MissingField};

fn save_volume(bytes: &[u8]) -> Result<SaveVolume, ResumeError> {
    let Some((tag, id)) = bytes.split_first_chunk::<1>() else {
        return Err(InvalidField("save_volume"));
    };
    if *tag == [3] {
        let (&encoding, path) = id.split_first().ok_or(InvalidField("save_volume"))?;
        limit(path.len(), MAX_PATH_BYTES, "save_volume")?;
        let path = save_path::decode(path, (encoding != 0).then_some(i64::from(encoding)))
            .map_err(|_| InvalidField("save_volume"))?;
        if !path.has_root() {
            return Err(InvalidField("save_volume"));
        }
        return Ok(SaveVolume::UnixMount(path));
    }
    let id = u64::from_be_bytes(id.try_into().map_err(|_| InvalidField("save_volume"))?);
    match *tag {
        [1] => Ok(SaveVolume::Unix(id)),
        [2] => Ok(SaveVolume::Windows(id)),
        _ => Err(InvalidField("save_volume")),
    }
}

pub(crate) fn decode(bytes: &[u8]) -> Result<ResumeRecord, ResumeError> {
    if bytes.len() > MAX_RECORD_BYTES {
        return Err(ResumeError::TooLarge);
    }
    let (body, digest) = bytes
        .split_last_chunk::<{ Id32::LEN }>()
        .ok_or(ResumeError::Checksum)?;
    if sha256(body).as_bytes() != digest {
        return Err(ResumeError::Checksum);
    }
    check_token_budget(body)?;
    let root = Decoder {
        max_depth: MAX_DEPTH,
    }
    .decode(body)?;
    let dict = root.as_dict().ok_or(InvalidField("root"))?;
    let version = required(dict, "version", Value::as_int)?;
    if version != FORMAT_VERSION {
        return Err(ResumeError::UnsupportedVersion(version));
    }

    let info_hash = info_hash(dict)?;
    let path = required(dict, "save_path", Value::as_bytes)?;
    limit(path.len(), MAX_PATH_BYTES, "save_path")?;
    let encoding = optional(dict, "save_path_encoding", Value::as_int)?;
    let save_path = save_path::decode(path, encoding)?;
    let piece_count = required(dict, "piece_count", unsigned_int)?;
    if piece_count > MAX_PIECES {
        return Err(FieldLimit("piece_count"));
    }
    let have = Bitfield::from_bytes(required(dict, "have", Value::as_bytes)?, piece_count)
        .ok_or(InvalidField("have"))?;
    let files = files(required(dict, "files", Value::as_bytes)?)?;
    let file_priorities = priorities(dict, "file_priorities", files.len())?;
    let piece_priorities = priorities(dict, "piece_priorities", piece_count as usize)?;
    let partial_pieces = optional(dict, "partial", Value::as_dict)?
        .map(|partial| partial_pieces(partial, &have))
        .transpose()?
        .unwrap_or_default();
    let piece_layers = optional(dict, "piece_layers", Value::as_dict)?
        .map(|layers| piece_layers(layers, info_hash, piece_count))
        .transpose()?
        .unwrap_or_default();

    let data = ResumeData {
        info_hash,
        save_path,
        save_volume: optional(dict, "save_volume", Value::as_bytes)?
            .map(save_volume)
            .transpose()?,
        have,
        hybrid_verified: flag(dict, "hybrid_verified")?,
        needs_revalidation: flag(dict, "needs_revalidation")?,
        files,
        partial_pieces,
        piece_layers,
        stats: optional(dict, "stats", Value::as_dict)?
            .map(stats)
            .transpose()?
            .unwrap_or_default(),
        file_priorities,
        piece_priorities,
        banned_peers: banned_peers(dict)?,
        trackers: trackers(dict)?,
        url_seeds: list(dict, "url_seeds", MAX_URL_SEEDS)?
            .iter()
            .map(|entry| url(entry, "url_seeds"))
            .collect::<Result<_, _>>()?,
        queue_position: optional(dict, "queue_position", unsigned_int)?,
        paused: flag(dict, "paused")?,
        auto_managed: flag(dict, "auto_managed")?,
        sequential: flag(dict, "sequential")?,
        streaming: flag(dict, "streaming")?,
    };
    let ban_metadata = ban_metadata(dict)?;
    check_ban_metadata(&data.banned_peers, &ban_metadata)?;
    Ok(ResumeRecord { data, ban_metadata })
}

fn check_token_budget(mut body: &[u8]) -> Result<(), ResumeError> {
    for _ in 0..MAX_TOKENS {
        // Only delimit tokens here. Malformed syntax is diagnosed by nt-bencode.
        body = match body.split_first() {
            None => break,
            Some((b'd' | b'l' | b'e', rest)) => rest,
            Some((b'i', rest)) => {
                let Some(end) = rest.iter().position(|&c| c == b'e') else {
                    return Ok(());
                };
                &rest[end + 1..]
            }
            Some((b'0'..=b'9', _)) => {
                let Some(colon) = body.iter().take(20).position(|&c| c == b':') else {
                    return Ok(());
                };
                let Some(length) = std::str::from_utf8(&body[..colon])
                    .ok()
                    .and_then(|s| s.parse::<usize>().ok())
                else {
                    return Ok(());
                };
                let Some((_, rest)) = body[colon + 1..].split_at_checked(length) else {
                    return Ok(());
                };
                rest
            }
            _ => return Ok(()),
        };
    }
    if !body.is_empty() {
        return Err(ResumeError::TooManyTokens);
    }
    Ok(())
}

fn required<'d, 'b, T>(
    dict: &'d Dict<'b>,
    field: &'static str,
    read: impl FnOnce(&'d Value<'b>) -> Option<T>,
) -> Result<T, ResumeError> {
    optional(dict, field, read)?.ok_or(MissingField(field))
}

fn optional<'d, 'b, T>(
    dict: &'d Dict<'b>,
    field: &'static str,
    read: impl FnOnce(&'d Value<'b>) -> Option<T>,
) -> Result<Option<T>, ResumeError> {
    dict.get(field.as_bytes())
        .map(|value| read(value).ok_or(InvalidField(field)))
        .transpose()
}

fn limit(length: usize, max: usize, field: &'static str) -> Result<(), ResumeError> {
    if length > max {
        return Err(FieldLimit(field));
    }
    Ok(())
}

fn list<'d, 'b>(
    dict: &'d Dict<'b>,
    field: &'static str,
    max: usize,
) -> Result<&'d [Value<'b>], ResumeError> {
    let items = optional(dict, field, |value| Some(value.as_list()?.items()))?.unwrap_or_default();
    limit(items.len(), max, field)?;
    Ok(items)
}

fn unsigned_int(value: &Value<'_>) -> Option<u32> {
    value.as_int()?.try_into().ok()
}

fn flag(dict: &Dict<'_>, field: &'static str) -> Result<bool, ResumeError> {
    Ok(optional(dict, field, |value| match value.as_int()? {
        0 => Some(false),
        1 => Some(true),
        _ => None,
    })?
    .unwrap_or_default())
}

fn info_hash(dict: &Dict<'_>) -> Result<InfoHash, ResumeError> {
    let v1 = optional(dict, "info_v1", |value| Id20::from_slice(value.as_bytes()?))?;
    let v2 = optional(dict, "info_v2", |value| Id32::from_slice(value.as_bytes()?))?;
    match (v1, v2) {
        (Some(v1), Some(v2)) => Ok(InfoHash::Hybrid { v1, v2 }),
        (Some(v1), None) => Ok(InfoHash::V1(v1)),
        (None, Some(v2)) => Ok(InfoHash::V2(v2)),
        (None, None) => Err(MissingField("info_v1 or info_v2")),
    }
}

fn files(bytes: &[u8]) -> Result<Vec<FileState>, ResumeError> {
    let (entries, remainder) = bytes.as_chunks::<FILE_STATE_BYTES>();
    if !remainder.is_empty() {
        return Err(InvalidField("files"));
    }
    limit(entries.len(), MAX_FILES, "files")?;
    entries
        .iter()
        .map(|entry| {
            let (size, rest) = entry.split_first_chunk().ok_or(InvalidField("files"))?;
            let (seconds, nanos) = rest.split_last_chunk().ok_or(InvalidField("files"))?;
            let size = u64::from_be_bytes(*size);
            let seconds =
                i64::from_be_bytes(seconds.try_into().map_err(|_| InvalidField("files"))?);
            let nanos = u32::from_be_bytes(*nanos);
            let mtime = match nanos {
                0..NANOS_PER_SECOND => Some(Timestamp { seconds, nanos }),
                MISSING_MTIME_NANOS if seconds == 0 => None,
                _ => return Err(InvalidField("files.mtime")),
            };
            Ok(FileState { size, mtime })
        })
        .collect()
}

fn priorities(
    dict: &Dict<'_>,
    field: &'static str,
    expected: usize,
) -> Result<Vec<u8>, ResumeError> {
    let values = optional(dict, field, Value::as_bytes)?.unwrap_or_default();
    if (!values.is_empty() && values.len() != expected) || values.iter().any(|&p| p > MAX_PRIORITY)
    {
        return Err(InvalidField(field));
    }
    Ok(values.to_vec())
}

fn partial_pieces(
    dict: &Dict<'_>,
    have: &Bitfield,
) -> Result<BTreeMap<PieceIndex, Bitfield>, ResumeError> {
    const FIELD: &str = "partial";
    limit(dict.len(), MAX_PARTIAL_PIECES, FIELD)?;
    dict.iter()
        .map(|(key, value)| {
            let piece = u32::from_be_bytes(key.try_into().map_err(|_| InvalidField(FIELD))?);
            if piece >= have.len() || have.get(piece) {
                return Err(InvalidField(FIELD));
            }
            let (count, bytes) = value
                .as_bytes()
                .and_then(|bytes| bytes.split_first_chunk())
                .ok_or(InvalidField(FIELD))?;
            let count = u32::from_be_bytes(*count);
            if count > MAX_BLOCKS {
                return Err(FieldLimit(FIELD));
            }
            let bits = Bitfield::from_bytes(bytes, count)
                .filter(|bits| !bits.none() && !bits.is_full())
                .ok_or(InvalidField(FIELD))?;
            Ok((PieceIndex(piece), bits))
        })
        .collect()
}

fn piece_layers(
    dict: &Dict<'_>,
    info_hash: InfoHash,
    piece_count: u32,
) -> Result<BTreeMap<Id32, Vec<Id32>>, ResumeError> {
    const FIELD: &str = "piece_layers";
    if !dict.is_empty() && info_hash.v2().is_none() {
        return Err(InvalidField(FIELD));
    }
    limit(dict.len(), MAX_LAYERS, FIELD)?;
    let mut remaining = piece_count as usize;
    dict.iter()
        .map(|(key, value)| {
            let root = Id32::from_slice(key).ok_or(InvalidField(FIELD))?;
            let bytes = value.as_bytes().ok_or(InvalidField(FIELD))?;
            let (hashes, spare) = bytes.as_chunks::<{ Id32::LEN }>();
            if hashes.len() < 2 || !spare.is_empty() {
                return Err(InvalidField(FIELD));
            }
            remaining = remaining
                .checked_sub(hashes.len())
                .ok_or(FieldLimit(FIELD))?;
            Ok((root, hashes.iter().copied().map(Id32).collect()))
        })
        .collect()
}

fn stats(dict: &Dict<'_>) -> Result<Stats, ResumeError> {
    fn counter(dict: &Dict<'_>, field: &'static str) -> Result<u64, ResumeError> {
        Ok(optional(dict, field, |value| {
            Some(u64::from_be_bytes(value.as_bytes()?.try_into().ok()?))
        })?
        .unwrap_or_default())
    }
    Ok(Stats {
        uploaded: counter(dict, "uploaded")?,
        downloaded: counter(dict, "downloaded")?,
        active_secs: counter(dict, "active_secs")?,
        seeding_secs: counter(dict, "seeding_secs")?,
        added_at: optional(dict, "added_at", Value::as_int)?,
        completed_at: optional(dict, "completed_at", Value::as_int)?,
    })
}

fn banned_peers(dict: &Dict<'_>) -> Result<Vec<IpAddr>, ResumeError> {
    const FIELD: &str = "banned";
    list(dict, FIELD, MAX_BANNED_PEERS)?
        .iter()
        .map(|value| banned_ip(value).ok_or(InvalidField(FIELD)))
        .collect()
}

fn banned_ip(value: &Value<'_>) -> Option<IpAddr> {
    let bytes = value.as_bytes()?;
    if let Ok(v4) = <[u8; 4]>::try_from(bytes) {
        return Some(IpAddr::from(v4));
    }
    Some(IpAddr::from(<[u8; 16]>::try_from(bytes).ok()?))
}

fn ban_metadata(dict: &Dict<'_>) -> Result<BTreeMap<IpAddr, BanMetadata>, ResumeError> {
    const FIELD: &str = "ban_metadata";
    let mut metadata = BTreeMap::new();
    for entry in list(dict, FIELD, MAX_BANNED_PEERS)? {
        let entry = entry.as_dict().ok_or(InvalidField(FIELD))?;
        let ip = entry
            .get(b"ip")
            .ok_or(MissingField("ban_metadata.ip"))
            .and_then(|value| banned_ip(value).ok_or(InvalidField("ban_metadata.ip")))?;
        let details = BanMetadata {
            reason: optional(entry, "reason", unsigned_int)?,
            timestamp: optional(entry, "timestamp", Value::as_int)?,
        };
        if metadata.insert(ip, details).is_some() {
            return Err(InvalidField("ban_metadata.ip"));
        }
    }
    Ok(metadata)
}

fn trackers(dict: &Dict<'_>) -> Result<Vec<Vec<String>>, ResumeError> {
    const FIELD: &str = "trackers";
    let mut remaining = MAX_TRACKERS;
    list(dict, FIELD, MAX_TRACKERS)?
        .iter()
        .map(|tier| {
            let tier = tier
                .as_list()
                .filter(|tier| !tier.is_empty())
                .ok_or(InvalidField(FIELD))?;
            remaining = remaining.checked_sub(tier.len()).ok_or(FieldLimit(FIELD))?;
            tier.iter().map(|entry| url(entry, FIELD)).collect()
        })
        .collect()
}

fn url(value: &Value<'_>, field: &'static str) -> Result<String, ResumeError> {
    let value = value.as_str().ok_or(InvalidField(field))?;
    limit(value.len(), MAX_URL_BYTES, field)?;
    if value
        .bytes()
        .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
        || !url::Url::parse(value).is_ok_and(|url| url.has_host())
    {
        return Err(InvalidField(field));
    }
    Ok(value.to_owned())
}

#[cfg(test)]
mod tests;
