use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::Hash;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use nt_core::{Id20, Id32, InfoHash};
use sha1::{Digest, Sha1};
use sha2::Sha256;

use super::{DEFAULT_MAX_METADATA_SIZE, MetadataError, PIECE_SIZE, validate_piece};

/// The trusted torrent identity used to verify the downloaded metadata.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetadataHash {
    /// Verify against a full torrent identity.
    ///
    /// V1 uses SHA-1, v2 uses all 32 bytes of SHA-256, and a hybrid can match either
    /// of its full digests. Use [`Self::All`] to enforce both identities from a hybrid magnet.
    Full(InfoHash),
    /// Verify the first 20 bytes of SHA-256 when only a known v2 wire ID is available.
    V2Truncated(Id20),
    /// Verify every full digest present in the trusted identity. A hybrid requires both.
    All(InfoHash),
}

impl From<InfoHash> for MetadataHash {
    fn from(hash: InfoHash) -> Self {
        Self::Full(hash)
    }
}

impl MetadataHash {
    /// Computes the required digests of the raw info bytes and checks this identity.
    /// In an async client, run this on the dedicated hasher pool.
    #[must_use]
    pub fn matches(&self, info: &[u8]) -> bool {
        self.matches_with(
            || Id20(Sha1::digest(info).into()),
            || Id32(Sha256::digest(info).into()),
        )
    }

    /// Checks SHA-1 and full SHA-256 digests already computed over the same raw info bytes.
    /// Use this for both downloaded and saved metadata when hashing is handled by the caller.
    #[must_use]
    pub fn matches_digests(&self, sha1: Id20, sha256: Id32) -> bool {
        self.matches_with(|| sha1, || sha256)
    }

    fn matches_with(&self, sha1: impl FnOnce() -> Id20, sha256: impl FnOnce() -> Id32) -> bool {
        match self {
            Self::Full(hash) => {
                hash.v1().is_some_and(|v1| sha1() == v1)
                    || hash.v2().is_some_and(|v2| sha256() == v2)
            }
            Self::All(hash) => {
                hash.v1().is_none_or(|v1| sha1() == v1) && hash.v2().is_none_or(|v2| sha256() == v2)
            }
            Self::V2Truncated(id) => sha256().0[..Id20::LEN] == id.0,
        }
    }
}

/// Local bounds for a metadata download.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DownloadConfig {
    /// Largest allowed metadata advertisement, in bytes.
    pub max_metadata_size: u32,
    /// Maximum outstanding pieces requested from any one peer.
    pub max_outstanding_per_peer: usize,
    /// Time after sending a request at which it expires.
    pub request_timeout: Duration,
}

impl Default for DownloadConfig {
    fn default() -> Self {
        Self {
            max_metadata_size: DEFAULT_MAX_METADATA_SIZE,
            max_outstanding_per_peer: 4,
            request_timeout: Duration::from_secs(20),
        }
    }
}

/// Result of assembling or verifying a metadata download attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DownloadEvent<K> {
    /// All pieces have arrived and are ready for the hasher pool.
    Assembled {
        /// Contiguous raw info bytes.
        info: Bytes,
        /// Attempt identifier within this download, to pass back with the result.
        attempt: u64,
    },
    /// The verified raw info bytes. The caller can now parse them as metainfo.
    Complete(Bytes),
    /// The hash failed and all pieces are needed again.
    HashMismatch {
        /// Distinct peers whose data was used, in unspecified order.
        suspects: Vec<K>,
    },
    /// The verification result did not belong to a pending attempt.
    Ignored,
}

#[derive(Debug)]
enum Piece<K> {
    Needed,
    Requested { peer: K, sent_at: Instant },
    Received { peer: K, bytes: Bytes },
}

#[derive(Debug)]
enum DownloadState<K> {
    Downloading { remaining: u32 },
    Verifying { info: Bytes, contributors: Vec<K> },
    Complete,
}

#[derive(Debug, Default)]
struct Peer {
    outstanding: usize,
    rejected_request_at: Option<Instant>,
}

/// A single metadata download shared by the connections for one torrent.
///
/// The first size is fixed for this download. If the initial advertisement is incorrect,
/// the caller can start a new download using a different peer's size. Register each
/// connection with [`Self::on_peer`] and remove it with [`Self::on_peer_gone`].
/// The caller's live connection limit bounds the peer registry.
/// During a download the caller supplies monotonic timestamps and calls [`Self::tick`]
/// periodically. Use a distinct key per connection while its replies can still arrive.
#[derive(Debug)]
pub struct MetadataDownload<K> {
    hash: MetadataHash,
    size: u32,
    config: DownloadConfig,
    pieces: Vec<Piece<K>>,
    needed: VecDeque<u32>,
    peers: HashMap<K, Peer>,
    state: DownloadState<K>,
    attempt: u64,
}

impl<K: Copy + Eq + Hash> MetadataDownload<K> {
    /// Creates a download with the default bounds and the first peer's advertised size.
    pub fn new(hash: impl Into<MetadataHash>, metadata_size: u32) -> Result<Self, MetadataError> {
        Self::with_config(hash, metadata_size, DownloadConfig::default())
    }

    /// Creates a download with custom bounds. Register the first peer before requesting data.
    pub fn with_config(
        hash: impl Into<MetadataHash>,
        metadata_size: u32,
        config: DownloadConfig,
    ) -> Result<Self, MetadataError> {
        super::check_size(metadata_size, config.max_metadata_size)?;
        if config.max_outstanding_per_peer == 0 || config.request_timeout.is_zero() {
            return Err(MetadataError::InvalidConfig);
        }
        let count = metadata_size.div_ceil(PIECE_SIZE);
        Ok(Self {
            hash: hash.into(),
            size: metadata_size,
            config,
            pieces: (0..count).map(|_| Piece::Needed).collect(),
            needed: (0..count).collect(),
            peers: HashMap::new(),
            state: DownloadState::Downloading { remaining: count },
            attempt: 0,
        })
    }

    /// Returns the trusted identity to use for verification on the hasher pool.
    #[must_use]
    pub fn metadata_hash(&self) -> MetadataHash {
        self.hash
    }

    /// Number of pieces still needed to assemble the dictionary.
    #[must_use]
    pub fn remaining_pieces(&self) -> u32 {
        match self.state {
            DownloadState::Downloading { remaining } => remaining,
            _ => 0,
        }
    }

    /// Whether the peer still owns any requests in this attempt.
    #[must_use]
    pub fn has_pending_requests(&self, peer: K) -> bool {
        self.peers
            .get(&peer)
            .is_some_and(|state| state.outstanding != 0)
    }

    /// Registers a peer with the selected metadata size. A conflicting size releases that
    /// peer's pending requests and removes it from the eligible peers.
    pub fn on_peer(&mut self, peer: K, metadata_size: u32) -> Result<(), MetadataError> {
        if metadata_size != self.size {
            self.on_peer_gone(peer);
            return Err(MetadataError::SizeMismatch {
                expected: self.size,
                actual: metadata_size,
            });
        }
        if !matches!(self.state, DownloadState::Complete) {
            self.peers.entry(peer).or_default();
        }
        Ok(())
    }

    /// Reserves a piece and starts its timeout when the caller is ready to send a request.
    /// Requests for a peer that recently rejected one resume when that request would expire.
    #[must_use]
    pub fn next_request(&mut self, peer: K, now: Instant) -> Option<u32> {
        let state = self.peers.get_mut(&peer)?;
        if state.outstanding >= self.config.max_outstanding_per_peer
            || state.rejected_request_at.is_some_and(|sent_at| {
                now.saturating_duration_since(sent_at) < self.config.request_timeout
            })
        {
            return None;
        }
        let piece = self.needed.pop_front()?;
        self.pieces[piece as usize] = Piece::Requested { peer, sent_at: now };
        state.outstanding += 1;
        Some(piece)
    }

    /// Accepts a well-formed piece from the peer that owns its live request.
    ///
    /// Unsolicited, duplicate and expired responses are ignored. Malformed replies to live
    /// requests leave the request pending for a valid reply or timeout. The final piece
    /// emits [`DownloadEvent::Assembled`]. While awaiting [`Self::on_verified`], the
    /// download issues no requests and ignores incoming data.
    pub fn on_data(
        &mut self,
        peer: K,
        piece: u32,
        total_size: u32,
        bytes: Bytes,
        now: Instant,
    ) -> Result<Option<DownloadEvent<K>>, MetadataError> {
        let DownloadState::Downloading { remaining } = self.state else {
            return Ok(None);
        };
        let index = piece as usize;
        let Some(&Piece::Requested {
            peer: requested_peer,
            sent_at,
        }) = self.pieces.get(index)
        else {
            return Ok(None);
        };
        if requested_peer != peer {
            return Ok(None);
        }
        if now.saturating_duration_since(sent_at) >= self.config.request_timeout {
            self.recycle_request(index, peer);
            return Ok(None);
        }
        if total_size != self.size {
            return Err(MetadataError::SizeMismatch {
                expected: self.size,
                actual: total_size,
            });
        }
        validate_piece(piece, total_size, bytes.len())?;

        // Retaining a slice of a socket slab per piece can pin many times the metadata
        // budget. Keep compact storage while collecting multi-piece downloads.
        let bytes = if self.pieces.len() > 1 {
            Bytes::copy_from_slice(&bytes)
        } else {
            bytes
        };
        self.finish_request(peer);
        self.pieces[index] = Piece::Received { peer, bytes };
        if remaining == 1 {
            Ok(Some(self.assemble()))
        } else {
            self.state = DownloadState::Downloading {
                remaining: remaining - 1,
            };
            Ok(None)
        }
    }

    /// Accepts the result of checking the assembled bytes with [`MetadataHash::matches`].
    /// Pass the attempt from [`DownloadEvent::Assembled`] back to the same download.
    /// Stale and duplicate results yield [`DownloadEvent::Ignored`].
    pub fn on_verified(&mut self, attempt: u64, ok: bool) -> DownloadEvent<K> {
        let DownloadState::Verifying { info, contributors } = &mut self.state else {
            return DownloadEvent::Ignored;
        };
        if attempt != self.attempt {
            return DownloadEvent::Ignored;
        }

        if ok {
            let info = std::mem::take(info);
            self.state = DownloadState::Complete;
            self.peers.clear();
            DownloadEvent::Complete(info)
        } else {
            let suspects: HashSet<_> = contributors.iter().copied().collect();
            let remaining = self.size.div_ceil(PIECE_SIZE);
            self.pieces
                .resize_with(remaining as usize, || Piece::Needed);
            self.needed.extend(0..remaining);
            for peer in self.peers.values_mut() {
                peer.rejected_request_at = None;
            }
            self.state = DownloadState::Downloading { remaining };
            DownloadEvent::HashMismatch {
                suspects: suspects.into_iter().collect(),
            }
        }
    }

    /// Releases a matching request so it can be retried elsewhere. Returns whether
    /// the rejection matched a request owned by this peer.
    pub fn on_reject(&mut self, peer: K, piece: u32) -> bool {
        let index = piece as usize;
        if let Some(&Piece::Requested {
            peer: requested_peer,
            sent_at,
        }) = self.pieces.get(index)
            && requested_peer == peer
        {
            self.recycle_request(index, peer);
            if let Some(state) = self.peers.get_mut(&peer) {
                state.rejected_request_at = state.rejected_request_at.max(Some(sent_at));
            }
            return true;
        }
        false
    }

    /// Removes the peer and releases its pending requests. Received pieces stay in this
    /// attempt with their source attribution.
    pub fn on_peer_gone(&mut self, peer: K) {
        if self
            .peers
            .remove(&peer)
            .is_some_and(|state| state.outstanding != 0)
        {
            self.recycle_requests(|owner, _| owner == peer);
        }
    }

    /// Releases all requests whose timeout has elapsed.
    pub fn tick(&mut self, now: Instant) {
        let timeout = self.config.request_timeout;
        self.recycle_requests(|_, sent_at| now.saturating_duration_since(sent_at) >= timeout);
    }

    fn recycle_requests(&mut self, expired: impl Fn(K, Instant) -> bool) {
        for index in 0..self.pieces.len() {
            if let Piece::Requested { peer, sent_at } = self.pieces[index]
                && expired(peer, sent_at)
            {
                self.recycle_request(index, peer);
            }
        }
    }

    fn recycle_request(&mut self, index: usize, peer: K) {
        self.pieces[index] = Piece::Needed;
        self.needed.push_back(index as u32);
        self.finish_request(peer);
    }

    fn finish_request(&mut self, peer: K) {
        if let Some(state) = self.peers.get_mut(&peer) {
            state.outstanding -= 1;
        }
    }

    fn assemble(&mut self) -> DownloadEvent<K> {
        let mut contributors = Vec::with_capacity(self.pieces.len());
        let info = if let [Piece::Received { peer, bytes }] = self.pieces.as_mut_slice() {
            contributors.push(*peer);
            std::mem::take(bytes)
        } else {
            let mut info = BytesMut::with_capacity(self.size as usize);
            for piece in self.pieces.drain(..) {
                if let Piece::Received { peer, bytes } = piece {
                    contributors.push(peer);
                    info.extend_from_slice(&bytes);
                }
            }
            info.freeze()
        };
        self.pieces.clear();
        self.attempt = self.attempt.wrapping_add(1);
        self.state = DownloadState::Verifying {
            info: info.clone(),
            contributors,
        };
        DownloadEvent::Assembled {
            info,
            attempt: self.attempt,
        }
    }
}
