use bytes::Bytes;
use nt_core::{Bitfield, BlockRef, PieceIndex};

/// Message ids on the wire.
pub mod msg_id {
    /// `choke`
    pub const CHOKE: u8 = 0;
    /// `unchoke`
    pub const UNCHOKE: u8 = 1;
    /// `interested`
    pub const INTERESTED: u8 = 2;
    /// `not interested`
    pub const NOT_INTERESTED: u8 = 3;
    /// `have`
    pub const HAVE: u8 = 4;
    /// `bitfield`
    pub const BITFIELD: u8 = 5;
    /// `request`
    pub const REQUEST: u8 = 6;
    /// `piece`
    pub const PIECE: u8 = 7;
    /// `cancel`
    pub const CANCEL: u8 = 8;
    /// `port` (BEP 5)
    pub const PORT: u8 = 9;
    /// `suggest piece` (BEP 6)
    pub const SUGGEST_PIECE: u8 = 0x0D;
    /// `have all` (BEP 6)
    pub const HAVE_ALL: u8 = 0x0E;
    /// `have none` (BEP 6)
    pub const HAVE_NONE: u8 = 0x0F;
    /// `reject request` (BEP 6)
    pub const REJECT_REQUEST: u8 = 0x10;
    /// `allowed fast` (BEP 6)
    pub const ALLOWED_FAST: u8 = 0x11;
    /// `extended` (BEP 10)
    pub const EXTENDED: u8 = 20;
}

/// A peer wire message (after the handshake).
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Message {
    /// Zero-length frame.
    KeepAlive,
    /// `choke`
    Choke,
    /// `unchoke`
    Unchoke,
    /// `interested`
    Interested,
    /// `not interested`
    NotInterested,
    /// `have <piece>`
    Have(PieceIndex),
    /// `bitfield <bits>`; the spare bits and length are for the caller to validate
    /// (see [`nt_core::Bitfield::from_bytes`]).
    Bitfield(Bytes),
    /// `request <piece, offset, len>`
    Request(BlockRef),
    /// `piece <piece, offset, data>`
    Piece {
        /// Piece index.
        piece: PieceIndex,
        /// Offset within the piece.
        offset: u32,
        /// Block payload (a zero-copy view into the read buffer when decoded).
        data: Bytes,
    },
    /// `cancel <piece, offset, len>`
    Cancel(BlockRef),
    /// `port <dht port>` (BEP 5)
    Port(u16),
    /// `suggest piece` (BEP 6)
    SuggestPiece(PieceIndex),
    /// `have all` (BEP 6)
    HaveAll,
    /// `have none` (BEP 6)
    HaveNone,
    /// `reject request` (BEP 6)
    RejectRequest(BlockRef),
    /// `allowed fast` (BEP 6)
    AllowedFast(PieceIndex),
    /// BEP 10 extended message. `id == 0` is the extended handshake
    /// (see [`crate::ExtendedHandshake`]); other ids are the receiver's local ids.
    Extended {
        /// Extended message id.
        id: u8,
        /// Payload after the extended id.
        payload: Bytes,
    },
    /// An unrecognized wire message or BEP 9 message type. For the latter the id is
    /// [`msg_id::EXTENDED`] and the payload includes the extended id. Ignore those frames
    /// as required by BEP 9.
    Unknown {
        /// Message id.
        id: u8,
        /// Payload after the id byte.
        payload: Bytes,
    },
}

impl Message {
    /// Builds a `Bitfield` message from a [`Bitfield`] (copies the bits).
    #[must_use]
    pub fn bitfield(bits: &Bitfield) -> Self {
        Self::Bitfield(Bytes::copy_from_slice(bits.as_bytes()))
    }

    /// Wire id, or `None` for `KeepAlive`.
    #[must_use]
    pub fn id(&self) -> Option<u8> {
        use msg_id as m;
        Some(match self {
            Self::KeepAlive => return None,
            Self::Choke => m::CHOKE,
            Self::Unchoke => m::UNCHOKE,
            Self::Interested => m::INTERESTED,
            Self::NotInterested => m::NOT_INTERESTED,
            Self::Have(_) => m::HAVE,
            Self::Bitfield(_) => m::BITFIELD,
            Self::Request(_) => m::REQUEST,
            Self::Piece { .. } => m::PIECE,
            Self::Cancel(_) => m::CANCEL,
            Self::Port(_) => m::PORT,
            Self::SuggestPiece(_) => m::SUGGEST_PIECE,
            Self::HaveAll => m::HAVE_ALL,
            Self::HaveNone => m::HAVE_NONE,
            Self::RejectRequest(_) => m::REJECT_REQUEST,
            Self::AllowedFast(_) => m::ALLOWED_FAST,
            Self::Extended { .. } => m::EXTENDED,
            Self::Unknown { id, .. } => *id,
        })
    }
}
