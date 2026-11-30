use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use nt_core::Id32;

use super::{
    HASH_REJECT, HEADER_LEN, HashError, HashRequest, HashTree, MAX_TREE_DEPTH, decode_request,
    write_header,
};

/// Serving quota for one connection. The peer task retains this across requests and
/// creates fresh state on reconnect.
#[derive(Debug, Default)]
pub struct HashServePeer {
    window_start: Option<Instant>,
    requests: u32,
}

impl HashServePeer {
    fn admit(&mut self, limit: NonZeroU32, now: Instant) -> bool {
        if self
            .window_start
            .is_none_or(|start| now.saturating_duration_since(start) >= Duration::from_secs(1))
        {
            self.window_start = Some(now);
            self.requests = 0;
        }
        if self.requests >= limit.get() {
            return false;
        }
        self.requests += 1;
        true
    }
}

/// Torrent-local cache for serving BEP 52 hashes.
///
/// Build each [`HashTree`] from a stored piece layer on the hasher pool before inserting
/// it. Requests below the cached layer are rejected. The response path may run inline
/// on the peer or torrent actor. It performs no SHA-256, looks up at most 512 base
/// hashes and at most one uncle per proof layer, and allocates one bounded wire frame.
#[derive(Debug)]
pub struct HashServer {
    trees: BTreeMap<Id32, HashTree>,
    requests_per_second: NonZeroU32,
}

impl Default for HashServer {
    fn default() -> Self {
        Self::new(NonZeroU32::new(32).unwrap_or(NonZeroU32::MIN))
    }
}

impl HashServer {
    /// Starts with an empty cache and a fixed-window per-connection quota. Each
    /// connection's one-second window starts at its first request.
    #[must_use]
    pub fn new(requests_per_second: NonZeroU32) -> Self {
        Self {
            trees: BTreeMap::new(),
            requests_per_second,
        }
    }

    /// Adds or replaces a cache, keyed by its computed pieces root. Construct the cache
    /// from authenticated torrent data and check its root against the file's metadata.
    pub fn insert_tree(&mut self, tree: HashTree) {
        self.trees.insert(tree.pieces_root(), tree);
    }

    /// Validates a raw message 21 payload and returns a complete length-prefixed reply.
    /// Malformed headers or payloads return a codec error.
    pub fn on_request(
        &self,
        peer: &mut HashServePeer,
        payload: Bytes,
        now: Instant,
    ) -> Result<Bytes, HashError> {
        let request = decode_request(payload)?;
        Ok(self.respond_validated(peer, request, now))
    }

    /// Responds to a decoded or locally constructed request. Unknown roots, unavailable
    /// layers, invalid tree-relative ranges and requests over quota receive a hash reject.
    /// Structurally invalid requests return an error.
    pub fn respond(
        &self,
        peer: &mut HashServePeer,
        request: HashRequest,
        now: Instant,
    ) -> Result<Bytes, HashError> {
        request.validate_for_tree(MAX_TREE_DEPTH)?;
        Ok(self.respond_validated(peer, request, now))
    }

    fn respond_validated(
        &self,
        peer: &mut HashServePeer,
        request: HashRequest,
        now: Instant,
    ) -> Bytes {
        if peer.admit(self.requests_per_second, now)
            && let Some(tree) = self.trees.get(&request.pieces_root)
            && let Some(frame) = tree.encode_response(request)
        {
            return frame;
        }
        let mut out = BytesMut::with_capacity(5 + HEADER_LEN);
        write_header(&request, HASH_REJECT, 0, &mut out);
        out.freeze()
    }
}

#[cfg(test)]
mod properties;
