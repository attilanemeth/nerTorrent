//! BEP 46 mutable torrent values, signing and resolution results.

use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

use ring::signature::{Ed25519KeyPair, KeyPair};

use crate::{Item, ItemError, MutableItem, NodeId, StartError, item};

const V1_PREFIX: &[u8] = b"d2:ih20:";
const V2_PREFIX: &[u8] = b"d2:ih32:";

/// The full torrent hash carried in a mutable value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TorrentInfoHash {
    /// The 20-byte SHA-1 info hash specified by BEP 46.
    V1([u8; 20]),
    /// A full 32-byte SHA-256 info hash for a v2 torrent.
    V2([u8; 32]),
}

/// Encodes the canonical BEP 46 `v` dictionary.
pub fn encode_ih(info_hash: TorrentInfoHash) -> Vec<u8> {
    let (prefix, hash): (&[u8], &[u8]) = match &info_hash {
        TorrentInfoHash::V1(hash) => (V1_PREFIX, hash),
        TorrentInfoHash::V2(hash) => (V2_PREFIX, hash),
    };
    let mut value = Vec::with_capacity(prefix.len() + hash.len() + 1);
    value.extend_from_slice(prefix);
    value.extend_from_slice(hash);
    value.push(b'e');
    value
}

/// Decodes exactly one canonical `ih` dictionary with a 20- or 32-byte hash.
pub fn decode_ih(value: &[u8]) -> Result<TorrentInfoHash, ItemError> {
    // Both legal encodings have a fixed prefix, payload length and terminator.
    let Some((b'e', body)) = value.split_last() else {
        return Err(ItemError::InvalidValue);
    };
    if let Some(hash) = body.strip_prefix(V1_PREFIX) {
        hash.try_into().map(TorrentInfoHash::V1)
    } else if let Some(hash) = body.strip_prefix(V2_PREFIX) {
        hash.try_into().map(TorrentInfoHash::V2)
    } else {
        return Err(ItemError::InvalidValue);
    }
    .map_err(|_| ItemError::InvalidValue)
}

/// Builds a signed value for [`crate::Dht::start_put_item`]. The caller owns
/// the signing key and chooses the salt and monotonically increasing sequence.
pub fn sign_item(
    info_hash: TorrentInfoHash,
    seq: i64,
    salt: &[u8],
    signing_key: &Ed25519KeyPair,
) -> Result<Item, ItemError> {
    let value = encode_ih(info_hash);
    let buffer = item::signing_buffer(salt, seq, &value)?;
    let mut key = [0; 32];
    key.copy_from_slice(signing_key.public_key().as_ref());
    let mut signature = [0; 64];
    signature.copy_from_slice(signing_key.sign(&buffer).as_ref());
    Ok(Item::Mutable(MutableItem {
        key,
        signature,
        seq,
        salt: salt.to_vec(),
        value,
    }))
}

/// A newly resolved, signature-verified mutable torrent version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MutableUpdate {
    /// The BEP 44 target derived from the subscriber's public key and salt.
    pub target: NodeId,
    /// The full info hash for this version.
    pub info_hash: TorrentInfoHash,
    /// The publisher's sequence number.
    pub seq: i64,
}

/// Maximum number of mutable targets for which one resolver retains history.
pub const MAX_MUTABLE_TARGETS: usize = 1024;

#[derive(Debug, Default)]
pub(crate) struct ResolveHistory(BTreeMap<NodeId, ResolveState>);

#[derive(Debug)]
struct ResolveState {
    last_start: Instant,
    seq: Option<i64>,
    pending: bool,
}

impl ResolveHistory {
    pub(crate) fn sequence_for_start(&self, target: NodeId) -> Result<Option<i64>, StartError> {
        match self.0.get(&target) {
            Some(state) if !state.pending => Ok(state.seq),
            None if self.0.len() < MAX_MUTABLE_TARGETS => Ok(None),
            _ => Err(StartError::Busy),
        }
    }

    pub(crate) fn is_due(&self, target: NodeId, interval: Duration, now: Instant) -> bool {
        self.0.get(&target).is_none_or(|state| {
            !state.pending && now.saturating_duration_since(state.last_start) >= interval
        })
    }

    pub(crate) fn started(&mut self, target: NodeId, seq: Option<i64>, now: Instant) {
        self.0.insert(
            target,
            ResolveState {
                last_start: now,
                seq,
                pending: true,
            },
        );
    }

    pub(crate) fn finished(&mut self, result: &ResolveResult) -> Option<MutableUpdate> {
        let state = self.0.get_mut(&result.target)?;
        state.pending = false;
        let update = result
            .update
            .filter(|update| state.seq.is_none_or(|seq| update.seq > seq))?;
        state.seq = Some(update.seq);
        Some(update)
    }

    pub(crate) fn forget(&mut self, target: NodeId) -> bool {
        self.0.get(&target).is_some_and(|state| !state.pending) && self.0.remove(&target).is_some()
    }
}

#[derive(Debug)]
pub(crate) struct ResolveResult {
    pub(crate) target: NodeId,
    pub(crate) update: Option<MutableUpdate>,
}

#[cfg(test)]
mod tests;
