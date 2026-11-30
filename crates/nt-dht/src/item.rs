//! BEP 44 item keys, validation and signing input.

use nt_bencode::{Decoder, encode_bytes, encode_int};
use ring::signature::{ED25519, UnparsedPublicKey};
use sha1::{Digest, Sha1};

use crate::NodeId;

mod key;

pub(crate) const KRPC_DEPTH: usize = nt_bencode::DEFAULT_MAX_DEPTH;
/// Maximum size of the complete bencoded value.
pub const MAX_VALUE_BYTES: usize = 1000;
/// Maximum mutable item salt length.
pub const MAX_SALT_BYTES: usize = 64;

/// A BEP 44 value ready for publishing or returned by a lookup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Item {
    /// Canonically bencoded value.
    Immutable(Vec<u8>),
    /// Signed, versioned value.
    Mutable(MutableItem),
}

/// A caller-signed mutable item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MutableItem {
    /// Ed25519 public key.
    pub key: [u8; 32],
    /// Ed25519 signature of the BEP 44 signing buffer.
    pub signature: [u8; 64],
    /// Nonnegative sequence number.
    pub seq: i64,
    /// Binary salt. An empty salt is omitted on the wire.
    pub salt: Vec<u8>,
    /// Canonically bencoded value.
    pub value: Vec<u8>,
}

/// Invalid BEP 44 item or conditional write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ItemError {
    /// Value exceeds the bencoded size limit (205).
    #[error("Bencoded value exceeds 1000 bytes")]
    ValueTooLarge,
    /// Key or signature fails Ed25519 verification (206).
    #[error("Invalid Ed25519 signature")]
    InvalidSignature,
    /// Salt exceeds its byte limit (207).
    #[error("Salt exceeds 64 bytes")]
    SaltTooLarge,
    /// Value is malformed or uses noncanonical bencode.
    #[error("Value must be canonically bencoded")]
    InvalidValue,
    /// Sequence number is negative.
    #[error("Sequence number must be nonnegative")]
    InvalidSequence,
    /// CAS only applies to mutable items and requires a nonnegative sequence.
    #[error("CAS requires a mutable item and a nonnegative sequence")]
    InvalidCas,
}

impl Item {
    /// Computes the item key. Call [`Self::validate`] to check the value and signature.
    pub fn target(&self) -> NodeId {
        match self {
            Self::Immutable(value) => immutable_target(value),
            Self::Mutable(item) => mutable_target(&item.key, &item.salt),
        }
    }

    /// Verifies size, canonical bencode and, for mutable items, the signature.
    pub fn validate(&self) -> Result<(), ItemError> {
        match self {
            Self::Immutable(value) => validate_value(value),
            Self::Mutable(item) => verify(
                &item.key,
                &item.signature,
                &item.salt,
                item.seq,
                &item.value,
            ),
        }
    }

    /// The complete bencoded value.
    pub fn value(&self) -> &[u8] {
        match self {
            Self::Immutable(value) => value,
            Self::Mutable(item) => &item.value,
        }
    }

    /// Sequence number of a mutable item.
    pub fn sequence(&self) -> Option<i64> {
        match self {
            Self::Immutable(_) => None,
            Self::Mutable(item) => Some(item.seq),
        }
    }
}

/// Hashes a complete bencoded value to form its immutable target.
pub fn immutable_target(value: &[u8]) -> NodeId {
    NodeId(Sha1::digest(value).into())
}

/// Hashes the concatenation of the Ed25519 public key and salt.
pub fn mutable_target(key: &[u8; 32], salt: &[u8]) -> NodeId {
    let mut hash = Sha1::new();
    hash.update(key);
    hash.update(salt);
    NodeId(hash.finalize().into())
}

/// Builds the exact bytes an external signer signs. The value includes its
/// bencode framing and an empty salt contributes no bytes.
pub fn signing_buffer(salt: &[u8], seq: i64, value: &[u8]) -> Result<Vec<u8>, ItemError> {
    validate_value(value)?;
    validate_salt(salt)?;
    validate_seq(seq)?;
    let mut buffer = Vec::with_capacity(salt.len() + value.len() + 36);
    if !salt.is_empty() {
        buffer.extend_from_slice(b"4:salt");
        encode_bytes(&mut buffer, salt);
    }
    buffer.extend_from_slice(b"3:seq");
    encode_int(&mut buffer, seq);
    buffer.extend_from_slice(b"1:v");
    buffer.extend_from_slice(value);
    Ok(buffer)
}

pub(crate) fn validate_seq(seq: i64) -> Result<(), ItemError> {
    if seq < 0 {
        return Err(ItemError::InvalidSequence);
    }
    Ok(())
}

pub(crate) fn validate_salt(salt: &[u8]) -> Result<(), ItemError> {
    if salt.len() > MAX_SALT_BYTES {
        return Err(ItemError::SaltTooLarge);
    }
    Ok(())
}

pub(crate) fn validate_value(value: &[u8]) -> Result<(), ItemError> {
    if value.len() > MAX_VALUE_BYTES {
        return Err(ItemError::ValueTooLarge);
    }
    // The KRPC envelope and argument/response dictionary occupy two levels.
    Decoder {
        max_depth: KRPC_DEPTH - 2,
    }
    .decode_strict(value)
    .map(|_| ())
    .map_err(|_| ItemError::InvalidValue)
}

pub(crate) fn verify(
    key: &[u8; 32],
    signature: &[u8; 64],
    salt: &[u8],
    seq: i64,
    value: &[u8],
) -> Result<(), ItemError> {
    let buffer = signing_buffer(salt, seq, value)?;
    if !key::valid_public_key(key) {
        return Err(ItemError::InvalidSignature);
    }
    UnparsedPublicKey::new(&ED25519, key)
        .verify(&buffer, signature)
        .map_err(|_| ItemError::InvalidSignature)
}

#[cfg(test)]
pub(crate) mod tests;
