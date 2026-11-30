use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use nt_core::{Id32, PeerId};
use nt_metainfo::MAX_PIECE_LAYERS_BYTES;
use nt_metainfo::merkle::blocks_per_piece;

use super::{HashError, HashRequest, Hashes, MAX_REQUEST_HASHES, verify};

/// Default maximum hashes retained by one piece-layer download (32 MiB of hashes).
pub const DEFAULT_MAX_PIECE_LAYER_HASHES: u32 = (MAX_PIECE_LAYERS_BYTES / Id32::LEN) as u32;

/// Invalid configuration of a piece-layer download.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PlannerError {
    /// The piece length is not a power-of-two multiple of 16 KiB.
    #[error("invalid v2 piece length {0}")]
    InvalidPieceLength(u32),
    /// The number of pieces exceeds the configured piece-layer budget.
    #[error("piece layer has too many hashes: {0}")]
    TooManyPieces(u64),
    /// A positive request limit and timeout are required.
    #[error("hash request limit and timeout must be positive")]
    InvalidLimits,
}

#[derive(Debug)]
enum Stage {
    AwaitingResponse,
    Verifying(Arc<()>),
    Retry,
}

#[derive(Debug)]
struct Pending<P> {
    request: HashRequest,
    peer: P,
    since: Instant,
    stage: Stage,
}

impl<P> Pending<P> {
    fn retry(&mut self, now: Instant) {
        self.since = now;
        self.stage = Stage::Retry;
    }

    fn expire(&mut self, now: Instant, timeout: Duration) {
        if !matches!(self.stage, Stage::Retry)
            && now.saturating_duration_since(self.since) >= timeout
        {
            self.retry(now);
        }
    }
}

/// A matched response to verify on the hasher pool.
#[derive(Debug)]
pub struct VerificationJob {
    response: Hashes,
    pieces_root: Id32,
    piece_count: u32,
    pub(super) ticket: Arc<()>,
}

impl VerificationJob {
    pub(super) fn new(mut response: Hashes, pieces_root: Id32, piece_count: u32) -> Self {
        // The decoder's view may pin a larger socket buffer. Retain only the bytes
        // charged against the hasher pool budget while the response waits for a worker.
        response.hashes = Bytes::copy_from_slice(&response.hashes);
        Self {
            response,
            pieces_root,
            piece_count,
            ticket: Arc::new(()),
        }
    }

    /// Bytes of hash payload retained by this job while queued.
    #[must_use]
    pub fn payload_len(&self) -> usize {
        self.response.hashes.len()
    }

    /// Authenticates the response on a hasher worker. Return the outcome to the planner
    /// or fetcher that issued the job.
    #[must_use]
    pub fn verify(self) -> VerificationResult {
        VerificationResult {
            request: self.response.request,
            ticket: self.ticket,
            hashes: verify(
                &self.response,
                self.pieces_root,
                u64::from(self.piece_count),
            ),
        }
    }
}

/// An authenticated range or verification error, bound to its planner assignment.
#[derive(Debug)]
pub struct VerificationResult {
    pub(super) request: HashRequest,
    pub(super) ticket: Arc<()>,
    pub(super) hashes: Result<Vec<[u8; Id32::LEN]>, HashError>,
}

pub(super) fn piece_layer_request(
    pieces_root: Id32,
    base_layer: u32,
    piece_count: u32,
    index: u32,
) -> HashRequest {
    let layer_depth = u64::from(piece_count).next_power_of_two().ilog2();
    HashRequest {
        pieces_root,
        base_layer,
        index,
        length: (piece_count - index)
            .clamp(2, MAX_REQUEST_HASHES)
            .next_power_of_two(),
        proof_layers: layer_depth - 1,
    }
}

/// Torrent-actor state for downloading one file's piece layer.
///
/// Offer eligible peers to [`Self::next_request`] as their send queues become available.
/// Use a distinct `P` for each live connection. The request window is shared by all
/// peers and counts ranges waiting for a network response, verification or retry.
/// A failed range is immediately eligible for other peers and can be retried on the
/// same peer after one timeout. The actor can disconnect a peer on a verification error.
#[derive(Debug)]
pub struct PieceLayerPlanner<P = PeerId> {
    pieces_root: Id32,
    base_layer: u32,
    piece_count: u32,
    max_outstanding: usize,
    timeout: Duration,
    next_index: u32,
    pending: BTreeMap<u32, Pending<P>>,
    verified: BTreeMap<u32, Vec<[u8; Id32::LEN]>>,
    piece_layer: Vec<[u8; Id32::LEN]>,
}

impl<P: Copy + Eq> PieceLayerPlanner<P> {
    /// Starts a download using trusted file geometry. A file of at most one piece
    /// has no piece layer and starts complete with an empty result.
    pub fn new(
        pieces_root: Id32,
        file_length: u64,
        piece_length: u32,
        max_outstanding: usize,
        timeout: Duration,
    ) -> Result<Self, PlannerError> {
        Self::new_with_max_hashes(
            pieces_root,
            file_length,
            piece_length,
            max_outstanding,
            timeout,
            DEFAULT_MAX_PIECE_LAYER_HASHES,
        )
    }

    /// Starts a download with an explicit maximum number of stored piece-layer hashes.
    pub fn new_with_max_hashes(
        pieces_root: Id32,
        file_length: u64,
        piece_length: u32,
        max_outstanding: usize,
        timeout: Duration,
        max_hashes: u32,
    ) -> Result<Self, PlannerError> {
        if max_outstanding == 0 || timeout.is_zero() {
            return Err(PlannerError::InvalidLimits);
        }
        let base_layer = blocks_per_piece(piece_length)
            .ok_or(PlannerError::InvalidPieceLength(piece_length))?
            .trailing_zeros();
        let count = file_length.div_ceil(u64::from(piece_length));
        let count = if count > 1 { count } else { 0 };
        if count > u64::from(max_hashes) {
            return Err(PlannerError::TooManyPieces(count));
        }
        let piece_count = count as u32;
        Ok(Self {
            pieces_root,
            base_layer,
            piece_count,
            max_outstanding,
            timeout,
            next_index: 0,
            pending: BTreeMap::new(),
            verified: BTreeMap::new(),
            piece_layer: Vec::new(),
        })
    }

    /// Marks timed-out assignments for retry. The caller supplies a monotonic time.
    pub fn expire(&mut self, now: Instant) {
        for pending in self.pending.values_mut() {
            pending.expire(now, self.timeout);
        }
    }

    /// Assigns the next available range to this peer. Poll after capacity, time or peer
    /// availability changes. Issue the returned request on the supplied connection.
    #[must_use]
    pub fn next_request(&mut self, peer: P, now: Instant) -> Option<HashRequest> {
        self.expire(now);
        if let Some(pending) = self.pending.values_mut().find(|pending| {
            matches!(pending.stage, Stage::Retry)
                && (pending.peer != peer
                    || now.saturating_duration_since(pending.since) >= self.timeout)
        }) {
            pending.peer = peer;
            pending.since = now;
            pending.stage = Stage::AwaitingResponse;
            return Some(pending.request);
        }
        if self.pending.len() >= self.max_outstanding || self.next_index == self.piece_count {
            return None;
        }

        let request = piece_layer_request(
            self.pieces_root,
            self.base_layer,
            self.piece_count,
            self.next_index,
        );
        self.next_index = self
            .next_index
            .saturating_add(request.length)
            .min(self.piece_count);
        self.pending.insert(
            request.index,
            Pending {
                request,
                peer,
                since: now,
                stage: Stage::AwaitingResponse,
            },
        );
        Some(request)
    }

    fn awaiting_response(
        &mut self,
        peer: P,
        request: HashRequest,
        now: Instant,
    ) -> Option<&mut Pending<P>> {
        let pending = self.pending.get_mut(&request.index)?;
        if pending.peer != peer || pending.request != request {
            return None;
        }
        pending.expire(now, self.timeout);
        matches!(pending.stage, Stage::AwaitingResponse).then_some(pending)
    }

    /// Releases a matching network request after a reject. Returns whether it was matched.
    pub fn on_reject(&mut self, peer: P, request: HashRequest, now: Instant) -> bool {
        let Some(pending) = self.awaiting_response(peer, request, now) else {
            return false;
        };
        pending.retry(now);
        true
    }

    /// Correlates a response with an outstanding request from this peer. A successful match
    /// holds the slot until verification finishes or times out. Submit the returned job to
    /// the hasher pool using the caller's bounded queue.
    #[must_use]
    pub fn on_hashes(
        &mut self,
        peer: P,
        response: Hashes,
        now: Instant,
    ) -> Option<VerificationJob> {
        let pieces_root = self.pieces_root;
        let piece_count = self.piece_count;
        let pending = self.awaiting_response(peer, response.request, now)?;
        if response.hashes.len() != pending.request.hashes_len() {
            return None;
        }
        let job = VerificationJob::new(response, pieces_root, piece_count);
        pending.stage = Stage::Verifying(Arc::clone(&job.ticket));
        pending.since = now;
        Some(job)
    }

    /// Commits a verified range, or makes a failed range available for retry. Returns the
    /// assigned peer and outcome for a current job, or `None` for a stale result.
    pub fn finish_verification(
        &mut self,
        result: VerificationResult,
        now: Instant,
    ) -> Option<(P, Result<(), HashError>)> {
        let index = result.request.index;
        let pending = self.pending.get_mut(&index)?;
        let Stage::Verifying(ticket) = &pending.stage else {
            return None;
        };
        if !Arc::ptr_eq(ticket, &result.ticket) {
            return None;
        }
        pending.expire(now, self.timeout);
        if matches!(pending.stage, Stage::Retry) {
            return None;
        }

        let peer = pending.peer;
        match result.hashes {
            Ok(mut hashes) => {
                self.pending.remove(&index);
                hashes.truncate((self.piece_count - index) as usize);
                if index as usize == self.piece_layer.len() {
                    self.piece_layer.append(&mut hashes);
                    while let Some(mut next) =
                        self.verified.remove(&(self.piece_layer.len() as u32))
                    {
                        self.piece_layer.append(&mut next);
                    }
                } else {
                    self.verified.insert(index, hashes);
                }
                Some((peer, Ok(())))
            }
            Err(err) => {
                pending.retry(now);
                Some((peer, Err(err)))
            }
        }
    }

    /// The complete piece layer in file order, with padding excluded.
    #[must_use]
    pub fn piece_layer(&self) -> Option<&[[u8; Id32::LEN]]> {
        (self.piece_layer.len() == self.piece_count as usize).then_some(&self.piece_layer)
    }

    /// Takes ownership of the piece layer once complete.
    #[must_use]
    pub fn into_piece_layer(self) -> Option<Vec<[u8; Id32::LEN]>> {
        (self.piece_layer.len() == self.piece_count as usize).then_some(self.piece_layer)
    }
}
