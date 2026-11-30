//! Peer wire protocol codec (sans-IO).
//!
//! Covers the BEP 3 handshake and message framing, the BEP 6 fast extension and the
//! BEP 10 extension protocol (extended handshake and the name <-> id registry).
//!
//! Nothing here performs I/O or reads a clock. The peer task owns a [`bytes::BytesMut`] read
//! buffer, calls [`Handshake::decode`] once and then [`Decoder::decode`] in a loop. `Piece`
//! payloads come out as [`bytes::Bytes`] views into the read buffer (no copy). For uploads,
//! [`encode_piece_header`] writes only the 13 header bytes so the payload `Bytes` can be sent
//! with a vectored write.

#![forbid(unsafe_code)]

pub use bytes;

mod codec;
mod error;
mod extended;
pub mod fast;
mod handshake;
pub mod holepunch;
mod message;
pub mod mse;
pub mod pex;
pub mod ut_metadata;
pub mod v2hash;

pub use codec::{
    DEFAULT_MAX_EXTENSION_PAYLOAD_LEN, DEFAULT_MAX_INCOMING_REQUESTS, DEFAULT_MAX_MESSAGE_LEN,
    Decoder, PIECE_HEADER_LEN, QueuedDecodeError, encode, encode_piece_header, encoded_len,
};
pub use error::WireError;
pub use extended::{
    EXT_HANDSHAKE_ID, ExtendedHandshake, ExtensionIds, IncomingExtension, LT_DONTHAVE,
    MAX_EXT_HANDSHAKE_ENTRIES, MAX_EXT_HANDSHAKE_PAYLOAD_LEN, MAX_EXT_HANDSHAKE_VALUES,
    UPLOAD_ONLY, UT_METADATA, UT_PEX,
};
pub use handshake::{Handshake, HandshakeMatch, PROTOCOL_STRING, Reserved};
pub use message::{Message, msg_id};
