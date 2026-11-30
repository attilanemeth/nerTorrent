use std::collections::{BTreeMap, HashMap, VecDeque};
use std::hash::Hash;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nt_core::{Id32, PeerId};
use nt_metainfo::{Metainfo, merkle::blocks_per_piece};

use super::planner::piece_layer_request;
use super::{
    DEFAULT_MAX_PIECE_LAYER_HASHES, HashRequest, Hashes, PlannerError, VerificationJob,
    VerificationResult,
};

/// Limits for a torrent's piece-layer download.
#[derive(Clone, Copy, Debug)]
pub struct FetchConfig {
    /// Maximum number of ranges tracked across peers, including retries and verification.
    /// Each range can retain at most one frame of [`super::MAX_FRAME_LEN`] bytes at a time.
    pub max_outstanding: usize,
    /// Maximum number of requests awaiting a reply or verification for one connection.
    pub max_per_peer: usize,
    /// Time allowed for each network reply or verification and cooldown after a reject
    /// or network timeout.
    pub timeout: Duration,
    /// Maximum sum of the piece-layer lengths, in hashes, across all requested files.
    pub max_layer_hashes: u32,
}

impl Default for FetchConfig {
    fn default() -> Self {
        Self {
            max_outstanding: 32,
            max_per_peer: 4,
            timeout: Duration::from_secs(10),
            max_layer_hashes: DEFAULT_MAX_PIECE_LAYER_HASHES,
        }
    }
}

/// Failure to initialize a torrent's piece-layer fetcher.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum FetchError {
    /// Invalid piece geometry or fetch limits.
    #[error(transparent)]
    Plan(#[from] PlannerError),
    /// A single wire root cannot address two different piece-layer widths.
    #[error("files sharing pieces root {0} have different piece counts")]
    ConflictingRoot(Id32),
}

/// An outcome of authenticating a hash response.
#[derive(Debug, PartialEq, Eq)]
pub enum FetchEvent<P> {
    /// All real piece hashes for this file, in order.
    LayerComplete {
        /// Index of the file in the input metainfo (or the index supplied at construction).
        file: usize,
        /// Authenticated piece hashes, with implicit padding omitted.
        piece_layer: Vec<[u8; Id32::LEN]>,
    },
    /// The peer supplied an invalid proof. It is excluded from further requests.
    PeerMisbehaved {
        /// The connection that supplied the response.
        peer: P,
    },
}

#[derive(Debug, Default)]
struct Peer {
    backed_off_at: Option<Instant>,
    misbehaved: bool,
}

#[derive(Debug)]
struct Layer {
    files: Vec<usize>,
    count: u32,
    next_index: u32,
    remaining: u32,
    hashes: Vec<[u8; Id32::LEN]>,
}

#[derive(Debug)]
enum Stage<P> {
    Awaiting {
        peer: P,
        since: Instant,
    },
    Verifying {
        peer: P,
        since: Instant,
        ticket: Arc<()>,
    },
    Retry,
}

#[derive(Debug)]
struct Assignment<P> {
    request: HashRequest,
    stage: Stage<P>,
}

/// Torrent-actor state for downloading all missing piece layers.
///
/// The caller supplies monotonic time and offers connections when their send queues
/// have space. Network and worker results are correlated to live assignments.
#[derive(Debug)]
pub struct PieceLayerFetcher<P = PeerId> {
    config: FetchConfig,
    base_layer: u32,
    layers: BTreeMap<Id32, Layer>,
    unscheduled: VecDeque<Id32>,
    outstanding: Vec<Assignment<P>>,
    peers: HashMap<P, Peer>,
}

impl<P: Copy + Eq + Hash> PieceLayerFetcher<P> {
    /// Plans missing layers in parsed v2 or hybrid metadata. Empty, pad and single-piece
    /// files and files with an installed piece layer are skipped.
    pub fn from_metainfo(metadata: &Metainfo, config: FetchConfig) -> Result<Self, FetchError> {
        let files = (0..metadata.files.len()).filter_map(|index| {
            let file = metadata.v2_file(index)?;
            if file.piece_layer().is_some() {
                return None;
            }
            Some((index, file.pieces_root()?, file.entry().length))
        });
        Self::new(metadata.piece_length, files, config)
    }

    /// Plans layers from trusted `(file index, pieces root, length in bytes)` entries.
    /// Supply each file index once. Files with the same root and width share requests.
    pub fn new(
        piece_length: u32,
        files: impl IntoIterator<Item = (usize, Id32, u64)>,
        config: FetchConfig,
    ) -> Result<Self, FetchError> {
        if config.max_outstanding == 0 || config.max_per_peer == 0 || config.timeout.is_zero() {
            return Err(PlannerError::InvalidLimits.into());
        }
        let base_layer = blocks_per_piece(piece_length)
            .ok_or(PlannerError::InvalidPieceLength(piece_length))?
            .trailing_zeros();
        let mut layers = BTreeMap::new();
        let mut unscheduled = VecDeque::new();
        let mut total = 0;
        for (file, root, length) in files {
            let count = length.div_ceil(u64::from(piece_length));
            if count <= 1 {
                continue;
            }
            total += count;
            if total > u64::from(config.max_layer_hashes) {
                return Err(PlannerError::TooManyPieces(total).into());
            }
            let layer = layers.entry(root).or_insert_with(|| {
                unscheduled.push_back(root);
                Layer {
                    files: Vec::new(),
                    count: count as u32,
                    next_index: 0,
                    remaining: count as u32,
                    hashes: Vec::new(),
                }
            });
            if u64::from(layer.count) != count {
                return Err(FetchError::ConflictingRoot(root));
            }
            layer.files.push(file);
        }
        Ok(Self {
            config,
            base_layer,
            layers,
            unscheduled,
            outstanding: Vec::new(),
            peers: HashMap::new(),
        })
    }

    /// Registers a live v2 connection. Disqualified keys stay blocked for this fetch.
    /// Use a fresh key when a peer reconnects and call [`Self::on_peer_gone`] when the
    /// connection closes. The caller is responsible for bans across connection keys.
    pub fn register_peer(&mut self, peer: P, supports_v2: bool) {
        if supports_v2 {
            self.peers.entry(peer).or_default();
        }
    }

    /// Removes a connection and retries its unanswered requests. Already received
    /// responses can still finish verification.
    pub fn on_peer_gone(&mut self, peer: P) {
        if !self.peers.get(&peer).is_some_and(|state| state.misbehaved) {
            self.peers.remove(&peer);
        }
        self.release_unanswered(peer);
    }

    fn release_unanswered(&mut self, peer: P) {
        for assignment in &mut self.outstanding {
            if matches!(assignment.stage, Stage::Awaiting { peer: owner, .. } if owner == peer) {
                assignment.stage = Stage::Retry;
            }
        }
    }

    /// Reclaims expired assignments. Any later result for such an assignment is stale.
    pub fn expire(&mut self, now: Instant) {
        for assignment in &mut self.outstanding {
            let since = match assignment.stage {
                Stage::Awaiting { since, .. } | Stage::Verifying { since, .. } => since,
                Stage::Retry => continue,
            };
            if now.saturating_duration_since(since) < self.config.timeout {
                continue;
            }
            if let Stage::Awaiting { peer, .. } = assignment.stage
                && let Some(state) = self.peers.get_mut(&peer)
            {
                state.backed_off_at = Some(now);
            }
            assignment.stage = Stage::Retry;
        }
    }

    /// Reserves a range for a registered connection. Reserve send-queue space before
    /// calling this, then send the returned header as a hash request. Rotate the order
    /// in which peers are offered requests so every eligible peer can get a slot.
    #[must_use]
    pub fn next_request(&mut self, peer: P, now: Instant) -> Option<HashRequest> {
        self.expire(now);
        let state = self.peers.get(&peer)?;
        if state.misbehaved
            || state
                .backed_off_at
                .is_some_and(|at| now.saturating_duration_since(at) < self.config.timeout)
        {
            return None;
        }
        let peer_outstanding = self.outstanding.iter().filter(|assignment| {
            matches!(assignment.stage, Stage::Awaiting { peer: owner, .. }
                | Stage::Verifying { peer: owner, .. } if owner == peer)
        });
        if peer_outstanding.count() >= self.config.max_per_peer {
            return None;
        }
        let stage = Stage::Awaiting { peer, since: now };
        if let Some(assignment) = self
            .outstanding
            .iter_mut()
            .find(|item| matches!(item.stage, Stage::Retry))
        {
            assignment.stage = stage;
            return Some(assignment.request);
        }
        if self.outstanding.len() >= self.config.max_outstanding {
            return None;
        }
        let root = self.unscheduled.pop_front()?;
        let layer = self.layers.get_mut(&root)?;
        let request = piece_layer_request(root, self.base_layer, layer.count, layer.next_index);
        layer.next_index = layer
            .next_index
            .saturating_add(request.length)
            .min(layer.count);
        if layer.next_index < layer.count {
            self.unscheduled.push_back(root);
        }
        self.outstanding.push(Assignment { request, stage });
        Some(request)
    }

    fn awaiting(
        &mut self,
        peer: P,
        request: HashRequest,
        now: Instant,
    ) -> Option<&mut Assignment<P>> {
        self.expire(now);
        self.outstanding.iter_mut().find(|item| {
            item.request == request
                && matches!(item.stage, Stage::Awaiting { peer: owner, .. } if owner == peer)
        })
    }

    /// Releases a rejected range for retry and cools down the rejecting connection.
    /// Returns whether the reject matched a live request.
    pub fn on_reject(&mut self, peer: P, request: HashRequest, now: Instant) -> bool {
        let Some(assignment) = self.awaiting(peer, request, now) else {
            return false;
        };
        assignment.stage = Stage::Retry;
        if let Some(state) = self.peers.get_mut(&peer) {
            state.backed_off_at = Some(now);
        }
        true
    }

    /// Correlates a decoded response and hands it off for pool verification. If the pool
    /// is full, retain the job only within the caller's byte budget and apply backpressure.
    #[must_use]
    pub fn on_hashes(
        &mut self,
        peer: P,
        response: Hashes,
        now: Instant,
    ) -> Option<VerificationJob> {
        let request = response.request;
        let (&pieces_root, layer) = self.layers.get_key_value(&request.pieces_root)?;
        let piece_count = layer.count;
        let assignment = self.awaiting(peer, request, now)?;
        if response.hashes.len() != request.hashes_len() {
            return None;
        }
        let job = VerificationJob::new(response, pieces_root, piece_count);
        assignment.stage = Stage::Verifying {
            peer,
            since: now,
            ticket: Arc::clone(&job.ticket),
        };
        Some(job)
    }

    /// Commits a pool result and emits any completed layers or peer misconduct. A valid
    /// result can finish multiple files if they share a pieces root.
    #[must_use]
    pub fn on_verified(&mut self, result: VerificationResult, now: Instant) -> Vec<FetchEvent<P>> {
        self.expire(now);
        let Some((position, peer)) = self.outstanding.iter().enumerate().find_map(|(pos, item)| {
            if let Stage::Verifying { peer, ticket, .. } = &item.stage
                && item.request == result.request
                && Arc::ptr_eq(ticket, &result.ticket)
            {
                return Some((pos, *peer));
            }
            None
        }) else {
            return Vec::new();
        };

        let Ok(hashes) = result.hashes else {
            self.outstanding[position].stage = Stage::Retry;
            // Release other unanswered requests while keeping any queued proofs attributable.
            self.release_unanswered(peer);
            // The proof may finish after the connection closed.
            self.peers.entry(peer).or_default().misbehaved = true;
            return vec![FetchEvent::PeerMisbehaved { peer }];
        };
        self.outstanding.swap_remove(position);
        self.commit_range(result.request, &hashes)
    }

    fn commit_range(
        &mut self,
        request: HashRequest,
        hashes: &[[u8; Id32::LEN]],
    ) -> Vec<FetchEvent<P>> {
        let Some(layer) = self.layers.get_mut(&request.pieces_root) else {
            return Vec::new();
        };
        let length = (layer.count - request.index).min(request.length);
        let start = request.index as usize;
        let len = length as usize;
        if layer.hashes.is_empty() {
            layer.hashes = vec![[0; Id32::LEN]; layer.count as usize];
        }
        layer.hashes[start..start + len].copy_from_slice(&hashes[..len]);
        layer.remaining -= length;
        if layer.remaining != 0 {
            return Vec::new();
        }
        let Some(Layer {
            mut files, hashes, ..
        }) = self.layers.remove(&request.pieces_root)
        else {
            return Vec::new();
        };
        let Some(last) = files.pop() else {
            return Vec::new();
        };
        let mut events = Vec::with_capacity(files.len() + 1);
        events.extend(files.into_iter().map(|file| FetchEvent::LayerComplete {
            file,
            piece_layer: hashes.clone(),
        }));
        events.push(FetchEvent::LayerComplete {
            file: last,
            piece_layer: hashes,
        });
        events
    }

    /// All needed layers have been emitted.
    #[must_use]
    pub fn is_complete(&self) -> bool {
        self.layers.is_empty()
    }
}

#[cfg(test)]
mod properties;
