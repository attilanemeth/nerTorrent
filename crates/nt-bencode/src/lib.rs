//! Zero-copy bencode parser and encoder (sans-IO).
//!
//! [`decode`] borrows strings from the input and records the raw byte span of every
//! dictionary, so callers can hash the exact `info` dictionary bytes. Parsing is
//! bounded by bytes, nesting depth, and element counts. Integers must be canonical.
//! Dictionary keys may be unsorted, but must be unique. Use [`Decoder::decode_strict`]
//! to require strictly ascending raw-byte keys in every dictionary.
//!
//! Encoding goes through [`OwnedValue`] (keys always sorted) or the low-level
//! `encode_*` helpers.

#![forbid(unsafe_code)]

mod decode;
mod encode;

pub use decode::{
    DEFAULT_MAX_DEPTH, DecodeLimits, Decoder, Dict, Error, ErrorKind, FieldLimits, List, MAX_DEPTH,
    MAX_INTEGER_LEN, MAX_LENGTH_DIGITS, Value, decode, decode_prefix,
};
pub use encode::{OwnedValue, encode_bytes, encode_int};
