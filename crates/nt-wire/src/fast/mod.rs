//! BEP 6 Allowed Fast generation and per-connection protocol state.

use std::collections::HashSet;
use std::net::IpAddr;

use nt_core::{BlockRef, Id20, PieceIndex};
use sha1::{Digest, Sha1};

use crate::{DEFAULT_MAX_INCOMING_REQUESTS, EXT_HANDSHAKE_ID, Message, Reserved};

#[cfg(test)]
mod tests;

/// Generates the IPv4 BEP 6 Allowed Fast set in discovery order, using the 20-byte wire
/// info hash and the receiver's address. `k` is a local setting, normally 10, and is capped
/// by the torrent's piece count. IPv6 addresses yield an empty set because BEP 6 only
/// specifies IPv4. Pass an IPv4 address explicitly if the transport normalizes mapped IPv6.
#[must_use]
pub fn allowed_fast_set(ip: IpAddr, info_hash: Id20, num_pieces: u32, k: u32) -> Vec<PieceIndex> {
    let IpAddr::V4(ip) = ip else {
        return Vec::new();
    };
    let count = k.min(num_pieces) as usize;
    if count == 0 {
        return Vec::new();
    }

    let mut seed = [0; 4 + Id20::LEN];
    seed[..3].copy_from_slice(&ip.octets()[..3]);
    seed[4..].copy_from_slice(&info_hash.0);
    let mut digest = Sha1::digest(seed);
    let mut seen = HashSet::new();
    let mut pieces = Vec::new();
    loop {
        for word in digest.as_chunks::<4>().0 {
            let piece = PieceIndex(u32::from_be_bytes(*word) % num_pieces);
            if seen.insert(piece) {
                pieces.push(piece);
                if pieces.len() == count {
                    return pieces;
                }
            }
        }
        digest = Sha1::digest(digest);
    }
}

/// Per-connection bounds for BEP 6 bookkeeping. Requests store only their block reference.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Maximum pending uploads. Extra incoming requests are explicitly rejected.
    pub uploads: usize,
    /// Maximum pending downloads, including cancelled requests awaiting a reply.
    pub downloads: usize,
    /// Maximum distinct Allowed Fast advertisements remembered per direction.
    pub allowed_pieces: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            uploads: DEFAULT_MAX_INCOMING_REQUESTS,
            downloads: 500,
            allowed_pieces: 256,
        }
    }
}

/// Work for the peer driver after a message transition.
#[derive(Debug, PartialEq, Eq)]
#[must_use]
pub enum Action {
    /// No Fast Extension work is needed. Ordinary messages can follow the driver's usual path.
    None,
    /// Validate the request against the torrent and decide whether to serve it. If it cannot
    /// be served, send a `RejectRequest` via [`FastPeer::on_sent`].
    Upload(BlockRef),
    /// Send a `RejectRequest` for this incoming request. No upload was queued for it.
    Reject(BlockRef),
    /// Abandon this pending upload and send a `RejectRequest` in response to a cancel.
    CancelUpload(BlockRef),
    /// Abandon these pending uploads and send one `RejectRequest` per block after the choke.
    ChokeUploads(Vec<BlockRef>),
    /// Advisory piece preference for the picker.
    Suggest(PieceIndex),
}

/// A protocol violation on receive or an invalid local send. Rejected sends leave state unchanged.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Violation {
    /// Both handshake fast bits are required.
    #[error("fast extension was not negotiated")]
    FastDisabled,
    /// HaveAll, HaveNone and Bitfield share one opening slot in each direction.
    #[error("initial availability message arrived out of order")]
    AvailabilityOrder,
    /// Outbound requests require an unchoke or an Allowed Fast advertisement for the piece.
    #[error("cannot request this piece while choked")]
    RequestWhileChoked,
    /// The local driver already has a pending request for this block.
    #[error("download request is already pending")]
    DuplicateDownload,
    /// The local download request limit was reached.
    #[error("download request limit reached")]
    DownloadLimit,
    /// The local driver cannot advertise another distinct allowed piece within its limit.
    #[error("local allowed fast set limit reached")]
    AllowedFastLimit,
    /// A Piece or Reject Request has no matching pending request.
    #[error("reply does not match a pending request: {0:?}")]
    UnexpectedReply(BlockRef),
    /// A Piece payload cannot be represented by a block reference.
    #[error("piece payload length exceeds the wire range")]
    PieceLength,
}

/// One BEP 6 state machine per peer connection. Feed it decoded messages in wire order and
/// call [`Self::on_sent`] when committing a send to the wire queue. Both sides start choked.
/// The driver owns availability, block validation, disk jobs and the byte-bounded send queue.
/// It queues generated rejects directly since actions already account for those replies. On
/// cancel or choke, discard affected jobs and their late results, even if a block is re-requested.
/// With Fast disabled, the driver retains its ordinary BEP 3 request handling.
#[derive(Debug)]
pub struct FastPeer {
    enabled: bool,
    limits: Limits,
    local: Side,
    remote: Side,
    uploads: HashSet<BlockRef>,
    downloads: HashSet<BlockRef>,
}

#[derive(Debug)]
struct Side {
    opening: Opening,
    choked: bool,
    allowed: HashSet<PieceIndex>,
}

impl Side {
    fn new() -> Self {
        Self {
            opening: Opening::Handshake,
            choked: true,
            allowed: HashSet::new(),
        }
    }

    fn permits_request(&self, piece: PieceIndex) -> bool {
        !self.choked || self.allowed.contains(&piece)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Opening {
    Handshake,
    ExtendedHandshake,
    Closed,
}

impl FastPeer {
    /// Starts after both BitTorrent handshakes, with the default bookkeeping limits.
    #[must_use]
    pub fn new(local: Reserved, remote: Reserved) -> Self {
        Self::with_limits(local, remote, Limits::default())
    }

    /// Starts after both BitTorrent handshakes, with caller-selected bookkeeping limits.
    #[must_use]
    pub fn with_limits(local: Reserved, remote: Reserved, limits: Limits) -> Self {
        Self {
            enabled: local.fast_extension() && remote.fast_extension(),
            limits,
            local: Side::new(),
            remote: Side::new(),
            uploads: HashSet::new(),
            downloads: HashSet::new(),
        }
    }

    /// Whether outbound requests for this piece pass the choke check. The caller must also
    /// check availability and budget. An Allowed Fast message does not announce possession.
    #[must_use]
    pub fn can_request(&self, piece: PieceIndex) -> bool {
        self.remote.permits_request(piece)
    }

    /// Updates state for a received message. With Fast enabled, a received Choke preserves
    /// pending downloads until their corresponding Piece or Reject arrives.
    pub fn on_received(&mut self, message: &Message) -> Result<Action, Violation> {
        let opening = check_message(self.enabled, self.remote.opening, message)?;
        let action = match *message {
            Message::Choke => {
                self.remote.choked = true;
                Action::None
            }
            Message::Unchoke => {
                self.remote.choked = false;
                Action::None
            }
            Message::SuggestPiece(piece) => Action::Suggest(piece),
            Message::AllowedFast(piece) => {
                // Advertisements are advisory. Ignore new entries after the memory cap.
                if self.remote.allowed.len() < self.limits.allowed_pieces {
                    self.remote.allowed.insert(piece);
                }
                Action::None
            }
            Message::Request(block) if self.enabled => {
                if self.local.permits_request(block.piece)
                    && self.uploads.len() < self.limits.uploads
                    && self.uploads.insert(block)
                {
                    Action::Upload(block)
                } else {
                    Action::Reject(block)
                }
            }
            Message::Cancel(block) if self.enabled && self.uploads.remove(&block) => {
                Action::CancelUpload(block)
            }
            _ => {
                if self.enabled {
                    finish_request(&mut self.downloads, message)?;
                }
                Action::None
            }
        };
        self.remote.opening = opening;
        Ok(action)
    }

    /// Updates state for a send. Handle [`Action::ChokeUploads`] after enqueuing the choke.
    /// A sent Cancel leaves the request pending until its corresponding Piece or Reject.
    pub fn on_sent(&mut self, message: &Message) -> Result<Action, Violation> {
        let opening = check_message(self.enabled, self.local.opening, message)?;
        let action = match *message {
            Message::Choke => {
                self.local.choked = true;
                let mut rejected = Vec::new();
                self.uploads.retain(|block| {
                    if self.local.allowed.contains(&block.piece) {
                        true
                    } else {
                        rejected.push(*block);
                        false
                    }
                });
                if rejected.is_empty() {
                    Action::None
                } else {
                    rejected.sort_unstable();
                    Action::ChokeUploads(rejected)
                }
            }
            Message::Unchoke => {
                self.local.choked = false;
                Action::None
            }
            Message::AllowedFast(piece) => {
                if self.local.allowed.len() >= self.limits.allowed_pieces
                    && !self.local.allowed.contains(&piece)
                {
                    return Err(Violation::AllowedFastLimit);
                }
                self.local.allowed.insert(piece);
                Action::None
            }
            Message::Request(block) if self.enabled => {
                if !self.can_request(block.piece) {
                    return Err(Violation::RequestWhileChoked);
                }
                if self.downloads.len() >= self.limits.downloads {
                    return Err(Violation::DownloadLimit);
                }
                if !self.downloads.insert(block) {
                    return Err(Violation::DuplicateDownload);
                }
                Action::None
            }
            _ => {
                if self.enabled {
                    finish_request(&mut self.uploads, message)?;
                }
                Action::None
            }
        };
        self.local.opening = opening;
        Ok(action)
    }
}

fn check_message(enabled: bool, opening: Opening, message: &Message) -> Result<Opening, Violation> {
    if !enabled {
        return match message {
            Message::HaveAll
            | Message::HaveNone
            | Message::RejectRequest(_)
            | Message::SuggestPiece(_)
            | Message::AllowedFast(_) => Err(Violation::FastDisabled),
            _ => Ok(Opening::Closed),
        };
    }
    match message {
        Message::Extended {
            id: EXT_HANDSHAKE_ID,
            ..
        } if opening == Opening::Handshake => Ok(Opening::ExtendedHandshake),
        Message::HaveAll | Message::HaveNone | Message::Bitfield(_)
            if opening == Opening::Closed =>
        {
            Err(Violation::AvailabilityOrder)
        }
        _ => Ok(Opening::Closed),
    }
}

fn finish_request(pending: &mut HashSet<BlockRef>, message: &Message) -> Result<(), Violation> {
    let block = match message {
        Message::RejectRequest(block) => *block,
        Message::Piece {
            piece,
            offset,
            data,
        } => BlockRef {
            piece: *piece,
            offset: *offset,
            len: u32::try_from(data.len()).map_err(|_| Violation::PieceLength)?,
        },
        _ => return Ok(()),
    };
    if pending.remove(&block) {
        Ok(())
    } else {
        Err(Violation::UnexpectedReply(block))
    }
}
