//! BEP 9 metadata exchange for the raw bencoded `info` dictionary.
//!
//! Route incoming [`crate::Message::Extended`] payloads using the local `ut_metadata`
//! id. Use the peer's negotiated id for replies. Register peers using the size from their
//! extended handshake and forward responses and timer ticks to [`MetadataDownload`].
//! Use [`decode`] for raw extension payloads so unrecognized message types can be ignored.
//! On [`DownloadEvent::Assembled`], check the bytes against
//! [`MetadataDownload::metadata_hash`] with [`MetadataHash::matches`] on the dedicated
//! hasher pool, then pass the outcome to [`MetadataDownload::on_verified`].
//! Serve verified local metadata with [`serve_request`]. The caller handles upload rate limits.

use bytes::Bytes;
use nt_bencode::{DecodeLimits, Decoder, Dict, Error, ErrorKind, encode_int};

mod download;
#[cfg(test)]
mod tests;

pub use download::{DownloadConfig, DownloadEvent, MetadataDownload, MetadataHash};

/// Size of a metadata piece in bytes. The final piece may be shorter.
pub const PIECE_SIZE: u32 = 16 * 1024;

/// Default upper bound for a metadata download (16 MiB).
pub const DEFAULT_MAX_METADATA_SIZE: u32 = 16 * 1024 * 1024;

/// Maximum bytes in the bencoded header, including unknown fields.
pub const MAX_HEADER_LEN: usize = 1024;
/// Maximum extended payload bytes, including the header and one metadata piece.
pub const MAX_PAYLOAD_LEN: usize = MAX_HEADER_LEN + PIECE_SIZE as usize;

/// A BEP 9 message payload, without the BEP 10 extended id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MetadataMessage {
    /// Request a zero-based piece of the info dictionary.
    Request {
        /// Metadata piece index.
        piece: u32,
    },
    /// Return the requested piece.
    Data {
        /// Metadata piece index.
        piece: u32,
        /// Total size of the info dictionary in bytes.
        total_size: u32,
        /// Raw bytes following the bencoded header.
        bytes: Bytes,
    },
    /// The peer cannot serve the requested piece.
    Reject {
        /// Metadata piece index.
        piece: u32,
    },
}

/// An invalid metadata message or download parameter.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum MetadataError {
    /// The bencoded header is malformed.
    #[error(transparent)]
    Bencode(#[from] nt_bencode::Error),
    /// The header is not a dictionary.
    #[error("metadata header is not a dictionary")]
    NotDictionary,
    /// A required field is missing, has the wrong type or is out of range.
    #[error("invalid metadata field {0}")]
    InvalidField(&'static str),
    /// Unknown message type returned by the compatibility methods on [`MetadataMessage`].
    #[error("unknown metadata message type {0}")]
    UnknownMessageType(i64),
    /// A request or reject contains trailing payload bytes.
    #[error("unexpected payload after metadata header")]
    UnexpectedPayload,
    /// The piece index is outside the advertised size.
    #[error("metadata piece {0} is out of range")]
    PieceOutOfRange(u32),
    /// The data payload length does not match the piece index and advertised total size.
    #[error("invalid metadata piece length: expected {expected}, got {actual}")]
    InvalidPieceLength {
        /// Expected payload length.
        expected: usize,
        /// Actual payload length.
        actual: usize,
    },
    /// The advertised size is zero or exceeds the configured limit.
    #[error("metadata size {size} is outside 1..={max} bytes")]
    InvalidSize {
        /// Advertised size.
        size: u32,
        /// Configured upper bound.
        max: u32,
    },
    /// The advertisement or response conflicts with the selected metadata size.
    #[error("conflicting metadata size: expected {expected}, got {actual}")]
    SizeMismatch {
        /// Size selected when the download started.
        expected: u32,
        /// Size advertised by this peer.
        actual: u32,
    },
    /// The request timeout or per-peer request limit is zero.
    #[error("metadata request timeout and per-peer limit must be nonzero")]
    InvalidConfig,
}

impl MetadataMessage {
    /// Decodes an extended payload. A data piece shares the input's storage.
    /// The total size must fit in a `u32`; the download enforces its own size limit.
    /// Use [`decode`] when receiving raw payloads that may contain future message types.
    pub fn decode(payload: Bytes) -> Result<Self, MetadataError> {
        Self::decode_with_max_size(payload, u32::MAX)
    }

    /// Decodes with the given maximum advertised metadata size. Use the same limit
    /// as the downloader's [`DownloadConfig::max_metadata_size`].
    /// This compatibility method expects a known message type. [`crate::Decoder`] filters
    /// unknown metadata types before returning a registered `ut_metadata` message.
    pub fn decode_with_max_size(payload: Bytes, max_size: u32) -> Result<Self, MetadataError> {
        match decode(payload, max_size)? {
            Decoded::Known(message) => Ok(message),
            Decoded::Unknown(kind) => Err(MetadataError::UnknownMessageType(kind)),
        }
    }

    /// Encodes a bencoded header and returns it separately from the shared raw piece.
    /// The piece is empty for requests and rejects.
    pub fn encode_parts(&self) -> Result<(Bytes, Bytes), MetadataError> {
        let (kind, piece, data) = match self {
            Self::Request { piece } => (0, *piece, None),
            Self::Data {
                piece,
                total_size,
                bytes,
            } => {
                validate_piece(*piece, *total_size, bytes.len())?;
                (1, *piece, Some((*total_size, bytes)))
            }
            Self::Reject { piece } => (2, *piece, None),
        };
        let mut header = Vec::with_capacity(64);
        header.extend_from_slice(b"d8:msg_type");
        encode_int(&mut header, kind);
        header.extend_from_slice(b"5:piece");
        encode_int(&mut header, i64::from(piece));
        let mut tail = Bytes::new();
        if let Some((total_size, bytes)) = data {
            header.extend_from_slice(b"10:total_size");
            encode_int(&mut header, i64::from(total_size));
            tail = bytes.clone();
        }
        header.push(b'e');
        Ok((Bytes::from(header), tail))
    }

    /// Encodes a contiguous payload for [`crate::Message::Extended`].
    /// Use [`Self::encode_parts`] to send a data piece without copying it.
    pub fn encode(&self) -> Result<Bytes, MetadataError> {
        let (header, tail) = self.encode_parts()?;
        if tail.is_empty() {
            return Ok(header);
        }
        let mut payload = Vec::with_capacity(header.len() + tail.len());
        payload.extend_from_slice(&header);
        payload.extend_from_slice(&tail);
        Ok(payload.into())
    }
}

/// The result of decoding a raw BEP 9 extension payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decoded {
    /// A known, validated metadata message.
    Known(MetadataMessage),
    /// An unrecognized `msg_type`. Ignore the frame as required by BEP 9.
    Unknown(i64),
}

/// Decodes a raw extension payload with the given maximum advertised metadata size.
/// Data pieces share the input's storage. Unknown types need only a valid, bounded header
/// with an integer `msg_type`.
pub fn decode(payload: Bytes, max_size: u32) -> Result<Decoded, MetadataError> {
    let (dict, kind, trailing) = decode_header(&payload)?;
    let message = match kind {
        0 | 2 => {
            let piece = uint_field(&dict, "piece")?;
            if !trailing.is_empty() {
                return Err(MetadataError::UnexpectedPayload);
            }
            if kind == 0 {
                MetadataMessage::Request { piece }
            } else {
                MetadataMessage::Reject { piece }
            }
        }
        1 => {
            let piece = uint_field(&dict, "piece")?;
            let total_size = uint_field(&dict, "total_size")?;
            check_size(total_size, max_size)?;
            validate_piece(piece, total_size, trailing.len())?;
            let offset = payload.len() - trailing.len();
            MetadataMessage::Data {
                piece,
                total_size,
                bytes: payload.slice(offset..),
            }
        }
        _ => return Ok(Decoded::Unknown(kind)),
    };
    Ok(Decoded::Known(message))
}

pub(crate) fn is_unknown_type(payload: &[u8]) -> bool {
    matches!(decode_header(payload), Ok((_, kind, _)) if !(0..=2).contains(&kind))
}

fn decode_header(payload: &[u8]) -> Result<(Dict<'_>, i64, &[u8]), MetadataError> {
    if payload.len() > MAX_PAYLOAD_LEN {
        return Err(Error {
            kind: ErrorKind::InvalidLength,
            pos: MAX_PAYLOAD_LEN,
        }
        .into());
    }
    let (value, trailing) = Decoder::default().decode_prefix_with_limits(
        payload,
        DecodeLimits {
            max_input_len: MAX_HEADER_LEN,
            ..DecodeLimits::default()
        },
    )?;
    let nt_bencode::Value::Dict(dict) = value else {
        return Err(MetadataError::NotDictionary);
    };
    let kind = dict
        .get_int(b"msg_type")
        .ok_or(MetadataError::InvalidField("msg_type"))?;
    Ok((dict, kind, trailing))
}

fn check_size(size: u32, max: u32) -> Result<(), MetadataError> {
    if size == 0 || size > max {
        return Err(MetadataError::InvalidSize { size, max });
    }
    Ok(())
}

/// Answers a metadata request from an available raw info dictionary.
/// An empty dictionary buffer or an out-of-range index yields a reject.
#[must_use]
pub fn serve_request(info: &Bytes, piece: u32) -> MetadataMessage {
    if let Ok(total_size) = u32::try_from(info.len())
        && let Some(range) = piece_range(piece, total_size)
    {
        return MetadataMessage::Data {
            piece,
            total_size,
            bytes: info.slice(range),
        };
    }
    MetadataMessage::Reject { piece }
}

fn uint_field(dict: &Dict<'_>, name: &'static str) -> Result<u32, MetadataError> {
    dict.get_int(name.as_bytes())
        .and_then(|value| u32::try_from(value).ok())
        .ok_or(MetadataError::InvalidField(name))
}

fn piece_range(piece: u32, total_size: u32) -> Option<std::ops::Range<usize>> {
    let start = piece.checked_mul(PIECE_SIZE)?;
    if start >= total_size {
        return None;
    }
    let end = start.saturating_add(PIECE_SIZE).min(total_size);
    Some(start as usize..end as usize)
}

fn validate_piece(piece: u32, total_size: u32, actual: usize) -> Result<(), MetadataError> {
    let expected = piece_range(piece, total_size)
        .ok_or(MetadataError::PieceOutOfRange(piece))?
        .len();
    if actual != expected {
        return Err(MetadataError::InvalidPieceLength { expected, actual });
    }
    Ok(())
}
