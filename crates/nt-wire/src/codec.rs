use bytes::{Buf, BufMut, BytesMut};
use nt_core::{BLOCK_SIZE, BlockRef, MAX_REQUEST_LEN, PieceIndex};

use crate::{
    EXT_HANDSHAKE_ID, ExtensionIds, Message, UT_METADATA, UT_PEX, WireError, holepunch, msg_id,
    pex, ut_metadata, v2hash,
};

/// Default maximum announced length (before the four-byte length prefix is added).
pub const DEFAULT_MAX_MESSAGE_LEN: usize = 2 * 1024 * 1024;

/// Default maximum payload of an unregistered BEP 10 extension.
pub const DEFAULT_MAX_EXTENSION_PAYLOAD_LEN: usize = 64 * 1024;

/// Default per-peer inbound request backlog (34,000 bytes of encoded requests).
pub const DEFAULT_MAX_INCOMING_REQUESTS: usize = 2_000;

/// Bytes of a `piece` message before the payload: length(4) + id(1) + piece(4) + offset(4).
pub const PIECE_HEADER_LEN: usize = 13;

/// Streaming decoder for peer wire messages.
///
/// Stateless apart from its limits: all framing state lives in the caller's [`BytesMut`], so
/// one decoder can be shared or copied freely.
#[derive(Clone, Copy, Debug)]
pub struct Decoder {
    max_message_len: usize,
    max_block_len: usize,
    max_bitfield_len: usize,
    max_extension_payload_len: usize,
    max_request_len: u32,
    max_incoming_requests: usize,
    metadata_id: Option<u8>,
    pex_id: Option<u8>,
    holepunch_id: Option<u8>,
}

impl Default for Decoder {
    fn default() -> Self {
        Self {
            max_message_len: DEFAULT_MAX_MESSAGE_LEN,
            max_block_len: BLOCK_SIZE as usize,
            max_bitfield_len: DEFAULT_MAX_MESSAGE_LEN - 1,
            max_extension_payload_len: DEFAULT_MAX_EXTENSION_PAYLOAD_LEN,
            max_request_len: MAX_REQUEST_LEN,
            max_incoming_requests: DEFAULT_MAX_INCOMING_REQUESTS,
            metadata_id: Some(1),
            pex_id: Some(2),
            holepunch_id: None,
        }
    }
}

impl Decoder {
    /// A decoder with the default limits.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the general limit on announced lengths. Piece frames use the block limit.
    #[must_use]
    pub const fn with_max_message_len(mut self, max: usize) -> Self {
        self.max_message_len = max;
        self
    }

    /// Sets the largest accepted `piece` payload, up to this codec's 16 KiB ceiling.
    #[must_use]
    pub const fn with_max_block_len(mut self, max: usize) -> Self {
        self.max_block_len = if max < BLOCK_SIZE as usize {
            max
        } else {
            BLOCK_SIZE as usize
        };
        self
    }

    /// Sets the maximum number of bitfield payload bytes, independent of other frames.
    #[must_use]
    pub const fn with_max_bitfield_len(mut self, max: usize) -> Self {
        self.max_bitfield_len = max;
        self
    }

    /// Sets the maximum payload length for unregistered extension ids (default 64 KiB).
    #[must_use]
    pub const fn with_max_extension_payload_len(mut self, max: usize) -> Self {
        self.max_extension_payload_len = max;
        self
    }

    /// Uses the local BEP 10 ids from the connection's registry. The default decoder uses
    /// local ids 1 and 2 for metadata and PEX. Supply the registry if advertising other ids
    /// or enabling holepunch.
    #[must_use]
    pub fn with_extension_ids(mut self, ids: &ExtensionIds) -> Self {
        self.metadata_id = ids.local_id(UT_METADATA);
        self.pex_id = ids.local_id(UT_PEX);
        self.holepunch_id = ids.local_id(holepunch::UT_HOLEPUNCH);
        self
    }

    /// Sets the maximum block length requested by a peer (default 128 KiB).
    #[must_use]
    pub const fn with_max_request_len(mut self, max: u32) -> Self {
        self.max_request_len = max;
        self
    }

    /// Sets the count enforced by [`Decoder::decode_with_queued_requests`].
    #[must_use]
    pub const fn with_max_incoming_requests(mut self, max: usize) -> Self {
        self.max_incoming_requests = max;
        self
    }

    /// Limits bitfields to ceil(`num_pieces` / 8) bytes, subject to the general 2 MiB cap.
    /// Use [`Self::with_max_message_len`] to allow larger bitfields explicitly.
    #[must_use]
    pub fn for_pieces(num_pieces: u32) -> Self {
        let bitfield = (num_pieces as usize).div_ceil(8);
        Self::default()
            .with_max_message_len((bitfield + 1).clamp(64 * 1024, DEFAULT_MAX_MESSAGE_LEN))
            .with_max_bitfield_len(bitfield)
    }

    /// Largest accepted message length.
    #[must_use]
    pub const fn max_message_len(&self) -> usize {
        self.max_message_len
    }

    /// How many more bytes the frame at the front of `buf` needs before it is complete
    /// according to the announced length. With a partial prefix, returns the bytes
    /// missing from the prefix. Use [`Self::reservation_hint`] to size read buffers.
    #[must_use]
    pub fn bytes_needed(&self, buf: &[u8]) -> usize {
        let Some(prefix) = buf.first_chunk::<4>() else {
            return 4 - buf.len();
        };
        let total = (u32::from_be_bytes(*prefix) as usize).saturating_add(4);
        total.saturating_sub(buf.len())
    }

    /// Bytes to reserve to reach the next header check or finish a length-validated frame.
    /// Returns zero when [`Self::decode`] can consume a frame or reject its header.
    #[must_use]
    pub fn reservation_hint(&self, buf: &[u8]) -> usize {
        let Some(prefix) = buf.first_chunk::<4>() else {
            return 4 - buf.len();
        };
        let len = u32::from_be_bytes(*prefix) as usize;
        if len == 0 || self.check_prefix(len).is_err() {
            return 0;
        }
        let Some(&id) = buf.get(4) else {
            return 1;
        };
        if self.check_len(id, len).is_err() {
            return 0;
        }
        if id == msg_id::EXTENDED {
            let Some(&id) = buf.get(5) else {
                return 1;
            };
            if self.check_extended_len(id, len).is_err() {
                return 0;
            }
        }
        self.bytes_needed(buf)
    }

    fn check_prefix(&self, len: usize) -> Result<(), WireError> {
        check_max(
            len,
            self.max_message_len
                .max(self.max_block_len.saturating_add(9)),
        )
    }

    fn check_len(&self, id: u8, len: usize) -> Result<(), WireError> {
        if id != msg_id::PIECE {
            check_max(len, self.max_message_len)?;
        }
        let ok = match id {
            msg_id::CHOKE
            | msg_id::UNCHOKE
            | msg_id::INTERESTED
            | msg_id::NOT_INTERESTED
            | msg_id::HAVE_ALL
            | msg_id::HAVE_NONE => len == 1,
            msg_id::HAVE | msg_id::SUGGEST_PIECE | msg_id::ALLOWED_FAST => len == 5,
            msg_id::REQUEST | msg_id::CANCEL | msg_id::REJECT_REQUEST => len == 13,
            msg_id::PORT => len == 3,
            msg_id::PIECE => {
                check_max(len, self.max_block_len.saturating_add(9))?;
                len >= 9
            }
            msg_id::BITFIELD => {
                check_max(len, self.max_bitfield_len.saturating_add(1))?;
                true
            }
            msg_id::EXTENDED => len >= 2,
            v2hash::HASH_REQUEST | v2hash::HASH_REJECT => len == 1 + v2hash::HEADER_LEN,
            v2hash::HASHES => {
                check_max(len, v2hash::MAX_FRAME_LEN - 4)?;
                len.checked_sub(1 + v2hash::HEADER_LEN).is_some_and(|n| {
                    n >= 2 * nt_core::Id32::LEN && n.is_multiple_of(nt_core::Id32::LEN)
                })
            }
            _ => true,
        };
        if ok {
            Ok(())
        } else {
            Err(WireError::BadLength { id, len })
        }
    }

    fn check_extended_len(&self, id: u8, len: usize) -> Result<(), WireError> {
        let max = if id == EXT_HANDSHAKE_ID {
            crate::MAX_EXT_HANDSHAKE_PAYLOAD_LEN
        } else if Some(id) == self.metadata_id {
            ut_metadata::MAX_PAYLOAD_LEN
        } else if Some(id) == self.pex_id {
            pex::MAX_PAYLOAD_LEN
        } else if Some(id) == self.holepunch_id {
            holepunch::MAX_PAYLOAD_LEN
        } else {
            self.max_extension_payload_len
        };
        check_max(len, max.saturating_add(2))
    }

    /// Decodes a message and rejects a request header when the caller's outstanding
    /// inbound request queue is already full. The caller owns the count and releases
    /// slots when requests are served, cancelled or discarded.
    pub fn decode_with_queued_requests(
        &self,
        buf: &mut BytesMut,
        queued: usize,
    ) -> Result<Option<Message>, QueuedDecodeError> {
        if queued >= self.max_incoming_requests
            && buf.get(..5) == Some(&[0, 0, 0, 13, msg_id::REQUEST])
        {
            return Err(QueuedDecodeError::QueueFull {
                max: self.max_incoming_requests,
            });
        }
        Ok(self.decode(buf)?)
    }

    /// Decodes one message from the front of `buf`.
    ///
    /// Returns `Ok(None)` if the frame is incomplete (nothing is consumed). Length checks run
    /// as soon as the id byte is available, so a hostile length is rejected before its body
    /// is buffered. `Piece`, `Bitfield`, `Extended` and `Unknown` payloads are zero-copy
    /// views of `buf`. After an `Err` the stream is unrecoverable.
    pub fn decode(&self, buf: &mut BytesMut) -> Result<Option<Message>, WireError> {
        let Some(prefix) = buf.first_chunk::<4>() else {
            return Ok(None);
        };
        let len = u32::from_be_bytes(*prefix) as usize;
        if len == 0 {
            buf.advance(4);
            return Ok(Some(Message::KeepAlive));
        }
        self.check_prefix(len)?;
        let Some(&id) = buf.get(4) else {
            return Ok(None);
        };
        self.check_len(id, len)?;
        if id == msg_id::EXTENDED {
            let Some(&id) = buf.get(5) else {
                return Ok(None);
            };
            self.check_extended_len(id, len)?;
        }
        if buf.len() - 4 < len {
            return Ok(None);
        }
        if id == msg_id::REQUEST {
            let request_len = (&buf[13..17]).get_u32();
            if !(1..=self.max_request_len).contains(&request_len) {
                return Err(WireError::BadLength {
                    id,
                    len: request_len as usize,
                });
            }
        }

        buf.advance(4);
        let mut body = buf.split_to(len).freeze();
        body.advance(1);
        let msg = match id {
            msg_id::CHOKE => Message::Choke,
            msg_id::UNCHOKE => Message::Unchoke,
            msg_id::INTERESTED => Message::Interested,
            msg_id::NOT_INTERESTED => Message::NotInterested,
            msg_id::HAVE => Message::Have(PieceIndex(body.get_u32())),
            msg_id::BITFIELD => Message::Bitfield(body),
            msg_id::REQUEST => Message::Request(read_block(&mut body)),
            msg_id::PIECE => {
                let piece = PieceIndex(body.get_u32());
                let offset = body.get_u32();
                Message::Piece {
                    piece,
                    offset,
                    data: body,
                }
            }
            msg_id::CANCEL => Message::Cancel(read_block(&mut body)),
            msg_id::PORT => Message::Port(body.get_u16()),
            msg_id::SUGGEST_PIECE => Message::SuggestPiece(PieceIndex(body.get_u32())),
            msg_id::HAVE_ALL => Message::HaveAll,
            msg_id::HAVE_NONE => Message::HaveNone,
            msg_id::REJECT_REQUEST => Message::RejectRequest(read_block(&mut body)),
            msg_id::ALLOWED_FAST => Message::AllowedFast(PieceIndex(body.get_u32())),
            msg_id::EXTENDED => {
                let ext_id = body[0];
                if Some(ext_id) == self.metadata_id && ut_metadata::is_unknown_type(&body[1..]) {
                    // Keep the original wire body and route through the caller's ignore path.
                    Message::Unknown { id, payload: body }
                } else {
                    body.advance(1);
                    Message::Extended {
                        id: ext_id,
                        payload: body,
                    }
                }
            }
            id => Message::Unknown { id, payload: body },
        };
        Ok(Some(msg))
    }
}

/// A frame or inbound request queue was rejected.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum QueuedDecodeError {
    /// The request header arrived while the caller's inbound queue was full.
    #[error("inbound request queue is full (limit {max})")]
    QueueFull {
        /// Maximum number of outstanding requests.
        max: usize,
    },
    /// An invalid wire frame.
    #[error(transparent)]
    Wire(#[from] WireError),
}

fn check_max(len: usize, max: usize) -> Result<(), WireError> {
    if len > max {
        return Err(WireError::MessageTooLong { len, max });
    }
    Ok(())
}

fn read_block(b: &mut bytes::Bytes) -> BlockRef {
    BlockRef {
        piece: PieceIndex(b.get_u32()),
        offset: b.get_u32(),
        len: b.get_u32(),
    }
}

fn put_block(out: &mut BytesMut, id: u8, b: &BlockRef) {
    out.put_u32(13);
    out.put_u8(id);
    out.put_u32(b.piece.0);
    out.put_u32(b.offset);
    out.put_u32(b.len);
}

fn put_simple(out: &mut BytesMut, id: u8) {
    out.put_u32(1);
    out.put_u8(id);
}

fn put_index(out: &mut BytesMut, id: u8, p: PieceIndex) {
    out.put_u32(5);
    out.put_u8(id);
    out.put_u32(p.0);
}

/// Exact number of bytes [`encode`] appends for `msg`.
#[must_use]
pub fn encoded_len(msg: &Message) -> usize {
    4 + match msg {
        Message::KeepAlive => 0,
        Message::Choke
        | Message::Unchoke
        | Message::Interested
        | Message::NotInterested
        | Message::HaveAll
        | Message::HaveNone => 1,
        Message::Have(_) | Message::SuggestPiece(_) | Message::AllowedFast(_) => 5,
        Message::Request(_) | Message::Cancel(_) | Message::RejectRequest(_) => 13,
        Message::Port(_) => 3,
        Message::Bitfield(b) => 1 + b.len(),
        Message::Piece { data, .. } => 9 + data.len(),
        Message::Extended { payload, .. } => 2 + payload.len(),
        Message::Unknown { payload, .. } => 1 + payload.len(),
    }
}

/// Appends the wire encoding of `msg` to `out`. `Piece` payloads are copied; for the upload
/// path use [`encode_piece_header`] and write the payload `Bytes` separately.
pub fn encode(msg: &Message, out: &mut BytesMut) {
    out.reserve(encoded_len(msg));
    match msg {
        Message::KeepAlive => out.put_u32(0),
        Message::Choke => put_simple(out, msg_id::CHOKE),
        Message::Unchoke => put_simple(out, msg_id::UNCHOKE),
        Message::Interested => put_simple(out, msg_id::INTERESTED),
        Message::NotInterested => put_simple(out, msg_id::NOT_INTERESTED),
        Message::HaveAll => put_simple(out, msg_id::HAVE_ALL),
        Message::HaveNone => put_simple(out, msg_id::HAVE_NONE),
        Message::Have(p) => put_index(out, msg_id::HAVE, *p),
        Message::SuggestPiece(p) => put_index(out, msg_id::SUGGEST_PIECE, *p),
        Message::AllowedFast(p) => put_index(out, msg_id::ALLOWED_FAST, *p),
        Message::Request(b) => put_block(out, msg_id::REQUEST, b),
        Message::Cancel(b) => put_block(out, msg_id::CANCEL, b),
        Message::RejectRequest(b) => put_block(out, msg_id::REJECT_REQUEST, b),
        Message::Port(p) => {
            out.put_u32(3);
            out.put_u8(msg_id::PORT);
            out.put_u16(*p);
        }
        Message::Bitfield(b) => {
            out.put_u32(1 + b.len() as u32);
            out.put_u8(msg_id::BITFIELD);
            out.put_slice(b);
        }
        Message::Piece {
            piece,
            offset,
            data,
        } => {
            encode_piece_header(*piece, *offset, data.len() as u32, out);
            out.put_slice(data);
        }
        Message::Extended { id, payload } => {
            out.put_u32(2 + payload.len() as u32);
            out.put_u8(msg_id::EXTENDED);
            out.put_u8(*id);
            out.put_slice(payload);
        }
        Message::Unknown { id, payload } => {
            out.put_u32(1 + payload.len() as u32);
            out.put_u8(*id);
            out.put_slice(payload);
        }
    }
}

/// Appends the 13-byte header of a `piece` message carrying `len` payload bytes. The caller
/// then writes the payload itself (e.g. a vectored write of header + `Bytes`).
pub fn encode_piece_header(piece: PieceIndex, offset: u32, len: u32, out: &mut BytesMut) {
    out.reserve(PIECE_HEADER_LEN);
    out.put_u32(9 + len);
    out.put_u8(msg_id::PIECE);
    out.put_u32(piece.0);
    out.put_u32(offset);
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use proptest::prelude::*;

    use super::*;

    fn dec(bytes: &[u8]) -> Result<Option<Message>, WireError> {
        Decoder::default().decode(&mut BytesMut::from(bytes))
    }

    fn enc(msg: &Message) -> Vec<u8> {
        let mut b = BytesMut::new();
        encode(msg, &mut b);
        assert_eq!(b.len(), encoded_len(msg));
        b.to_vec()
    }

    fn block() -> BlockRef {
        BlockRef {
            piece: PieceIndex(0x0102_0304),
            offset: 0x4000,
            len: 0x4000,
        }
    }

    #[test]
    fn known_vectors() {
        let cases: Vec<(Message, Vec<u8>)> = vec![
            (Message::KeepAlive, vec![0, 0, 0, 0]),
            (Message::Choke, vec![0, 0, 0, 1, 0]),
            (Message::Unchoke, vec![0, 0, 0, 1, 1]),
            (Message::Interested, vec![0, 0, 0, 1, 2]),
            (Message::NotInterested, vec![0, 0, 0, 1, 3]),
            (
                Message::Have(PieceIndex(7)),
                vec![0, 0, 0, 5, 4, 0, 0, 0, 7],
            ),
            (
                Message::Bitfield(Bytes::from_static(&[0xFF, 0x80])),
                vec![0, 0, 0, 3, 5, 0xFF, 0x80],
            ),
            (
                Message::Request(block()),
                vec![0, 0, 0, 13, 6, 1, 2, 3, 4, 0, 0, 0x40, 0, 0, 0, 0x40, 0],
            ),
            (
                Message::Piece {
                    piece: PieceIndex(1),
                    offset: 2,
                    data: Bytes::from_static(b"abc"),
                },
                vec![0, 0, 0, 12, 7, 0, 0, 0, 1, 0, 0, 0, 2, b'a', b'b', b'c'],
            ),
            (
                Message::Cancel(block()),
                vec![0, 0, 0, 13, 8, 1, 2, 3, 4, 0, 0, 0x40, 0, 0, 0, 0x40, 0],
            ),
            (Message::Port(6881), vec![0, 0, 0, 3, 9, 0x1A, 0xE1]),
            (
                Message::SuggestPiece(PieceIndex(1)),
                vec![0, 0, 0, 5, 0x0D, 0, 0, 0, 1],
            ),
            (Message::HaveAll, vec![0, 0, 0, 1, 0x0E]),
            (Message::HaveNone, vec![0, 0, 0, 1, 0x0F]),
            (
                Message::RejectRequest(block()),
                vec![0, 0, 0, 13, 0x10, 1, 2, 3, 4, 0, 0, 0x40, 0, 0, 0, 0x40, 0],
            ),
            (
                Message::AllowedFast(PieceIndex(9)),
                vec![0, 0, 0, 5, 0x11, 0, 0, 0, 9],
            ),
            (
                Message::Extended {
                    id: 0,
                    payload: Bytes::from_static(b"de"),
                },
                vec![0, 0, 0, 4, 20, 0, b'd', b'e'],
            ),
            (
                Message::Unknown {
                    id: 0x42,
                    payload: Bytes::from_static(&[1, 2]),
                },
                vec![0, 0, 0, 3, 0x42, 1, 2],
            ),
        ];
        for (msg, bytes) in cases {
            assert_eq!(enc(&msg), bytes, "encode {msg:?}");
            assert_eq!(dec(&bytes), Ok(Some(msg.clone())), "decode {msg:?}");
        }
    }

    #[test]
    fn piece_header_matches_encode() {
        let mut h = BytesMut::new();
        encode_piece_header(PieceIndex(1), 2, 3, &mut h);
        assert_eq!(h.len(), PIECE_HEADER_LEN);
        assert_eq!(
            &h[..],
            &enc(&Message::Piece {
                piece: PieceIndex(1),
                offset: 2,
                data: Bytes::from_static(b"abc"),
            })[..13]
        );
    }

    #[test]
    fn piece_is_zero_copy() {
        let mut buf = BytesMut::new();
        encode(
            &Message::Piece {
                piece: PieceIndex(0),
                offset: 0,
                data: Bytes::from(vec![7u8; 16384]),
            },
            &mut buf,
        );
        let start = buf.as_ptr() as usize;
        let Some(Message::Piece { data, .. }) = Decoder::default().decode(&mut buf).unwrap() else {
            panic!("expected piece");
        };
        assert_eq!(data.as_ptr() as usize, start + PIECE_HEADER_LEN);
        assert_eq!(data.len(), 16384);
    }

    #[test]
    fn rejects_bad_lengths() {
        // choke with a payload, have too short, request too long, port wrong size
        for bytes in [
            &[0u8, 0, 0, 2, 0, 0][..],
            &[0, 0, 0, 4, 4, 0, 0, 0],
            &[0, 0, 0, 14, 6],
            &[0, 0, 0, 2, 9, 1],
            &[0, 0, 0, 8, 7],
            &[0, 0, 0, 1, 20],
            &[0, 0, 0, 1, 0x0D],
        ] {
            assert!(
                matches!(dec(bytes), Err(WireError::BadLength { .. })),
                "{bytes:?}"
            );
        }
    }

    #[test]
    fn rejects_oversize() {
        let d = Decoder::default().with_max_message_len(100);
        let mut buf = BytesMut::from(&[0u8, 0, 1, 0, 5][..]);
        assert!(matches!(
            d.decode(&mut buf),
            Err(WireError::MessageTooLong { .. })
        ));
        let mut buf = BytesMut::from(&[0xFFu8, 0xFF, 0xFF, 0xFF][..]);
        assert!(matches!(
            Decoder::default().decode(&mut buf),
            Err(WireError::MessageTooLong { .. })
        ));
        // piece beyond max block
        let mut buf = BytesMut::from(&[0u8, 3, 0, 0, 7][..]);
        assert!(matches!(
            Decoder::default().decode(&mut buf),
            Err(WireError::MessageTooLong { .. })
        ));
    }

    #[test]
    fn frame_caps_apply_before_buffering_payloads() {
        let mut ids = ExtensionIds::new();
        ids.register_local(UT_METADATA, 11);
        ids.register_local(UT_PEX, 12);
        ids.register_local(holepunch::UT_HOLEPUNCH, 13);
        let dec = Decoder::new()
            .with_max_block_len(MAX_REQUEST_LEN as usize)
            .with_extension_ids(&ids);
        for (id, extended, max, step) in [
            (0x42, None, DEFAULT_MAX_MESSAGE_LEN, 1),
            (msg_id::PIECE, None, 9 + BLOCK_SIZE as usize, 1),
            (
                msg_id::EXTENDED,
                Some(0),
                2 + crate::MAX_EXT_HANDSHAKE_PAYLOAD_LEN,
                1,
            ),
            (
                msg_id::EXTENDED,
                Some(11),
                2 + ut_metadata::MAX_PAYLOAD_LEN,
                1,
            ),
            (msg_id::EXTENDED, Some(12), 2 + pex::MAX_PAYLOAD_LEN, 1),
            (
                msg_id::EXTENDED,
                Some(13),
                2 + holepunch::MAX_PAYLOAD_LEN,
                1,
            ),
            (
                msg_id::EXTENDED,
                Some(1),
                2 + DEFAULT_MAX_EXTENSION_PAYLOAD_LEN,
                1,
            ),
            (
                v2hash::HASHES,
                None,
                v2hash::MAX_FRAME_LEN - 4,
                nt_core::Id32::LEN,
            ),
        ] {
            for len in [max - step, max, max + step] {
                let mut buf = BytesMut::new();
                buf.put_u32(len as u32);
                if len <= DEFAULT_MAX_MESSAGE_LEN {
                    assert_eq!(dec.reservation_hint(&buf), 1);
                }
                buf.put_u8(id);
                if let Some(ext) = extended {
                    assert_eq!(dec.reservation_hint(&buf), 1);
                    buf.put_u8(ext);
                }
                if len <= max {
                    assert_eq!(dec.decode(&mut buf), Ok(None), "{id}/{extended:?}");
                    assert_eq!(dec.reservation_hint(&buf), len + 4 - buf.len());
                } else {
                    assert_eq!(
                        dec.decode(&mut buf),
                        Err(WireError::MessageTooLong { len, max })
                    );
                    assert_eq!(dec.reservation_hint(&buf), 0);
                }
            }
        }
        for id in [v2hash::HASH_REQUEST, v2hash::HASH_REJECT] {
            for len in [48, 49, 50] {
                let mut buf = BytesMut::new();
                buf.put_u32(len as u32);
                buf.put_u8(id);
                assert_eq!(
                    dec.decode(&mut buf),
                    if len == 49 {
                        Ok(None)
                    } else {
                        Err(WireError::BadLength { id, len })
                    }
                );
            }
        }
    }

    #[test]
    fn incoming_request_length_and_queue_limit() {
        let decoder = Decoder::new();
        for len in [0, MAX_REQUEST_LEN - 1, MAX_REQUEST_LEN, MAX_REQUEST_LEN + 1] {
            let request = Message::Request(BlockRef { len, ..block() });
            let mut buf = BytesMut::from(enc(&request).as_slice());
            assert_eq!(
                decoder.decode(&mut buf),
                if (1..=MAX_REQUEST_LEN).contains(&len) {
                    Ok(Some(request))
                } else {
                    Err(WireError::BadLength {
                        id: msg_id::REQUEST,
                        len: len as usize,
                    })
                }
            );
        }
        let max = DEFAULT_MAX_INCOMING_REQUESTS;
        let request_frame = enc(&Message::Request(block()));
        for queued in [max - 1, max, max + 1] {
            let mut buf = BytesMut::from(&request_frame[..5]);
            let result = decoder.decode_with_queued_requests(&mut buf, queued);
            assert_eq!(
                result,
                if queued < max {
                    Ok(None)
                } else {
                    Err(QueuedDecodeError::QueueFull { max })
                }
            );
            assert_eq!(buf.as_ref(), &request_frame[..5]);
        }
        let mut cancel = BytesMut::from(enc(&Message::Cancel(block())).as_slice());
        assert_eq!(
            decoder.decode_with_queued_requests(&mut cancel, max),
            Ok(Some(Message::Cancel(block())))
        );
    }

    #[test]
    fn large_bitfield_ok_with_sizing() {
        let d = Decoder::for_pieces(1_000_000);
        let mut buf = BytesMut::new();
        encode(
            &Message::Bitfield(Bytes::from(vec![0xAA; 125_000])),
            &mut buf,
        );
        assert!(matches!(d.decode(&mut buf), Ok(Some(Message::Bitfield(_)))));
    }

    #[test]
    fn bitfield_cap_applies_to_the_announced_length() {
        let decoder = Decoder::for_pieces(9);
        for payload_len in [1, 2, 3] {
            let mut buf = BytesMut::new();
            buf.put_u32(payload_len + 1);
            buf.put_u8(msg_id::BITFIELD);
            if payload_len <= 2 {
                assert_eq!(decoder.decode(&mut buf), Ok(None));
            } else {
                assert_eq!(
                    decoder.decode(&mut buf),
                    Err(WireError::MessageTooLong { len: 4, max: 3 })
                );
            }
        }
    }

    #[test]
    fn bytes_needed_tracks_frame() {
        let d = Decoder::default();
        assert_eq!(d.bytes_needed(&[]), 4);
        assert_eq!(d.bytes_needed(&[0, 0]), 2);
        assert_eq!(d.bytes_needed(&[0, 0, 0, 13]), 13);
        assert_eq!(d.bytes_needed(&[0, 0, 0, 13, 6, 0]), 11);
        assert_eq!(d.bytes_needed(&[0, 0, 0, 0]), 0);

        let len = BLOCK_SIZE + 9;
        assert_eq!(d.bytes_needed(&len.to_be_bytes()), len as usize);
        assert_eq!(d.reservation_hint(&len.to_be_bytes()), 1);
        assert_eq!(d.reservation_hint(&u32::MAX.to_be_bytes()), 0);
    }

    #[test]
    fn one_byte_at_a_time() {
        let msgs = [
            Message::Interested,
            Message::Have(PieceIndex(3)),
            Message::Piece {
                piece: PieceIndex(1),
                offset: 0,
                data: Bytes::from_static(b"hello"),
            },
            Message::KeepAlive,
            Message::Extended {
                id: 1,
                payload: Bytes::from_static(b"xyz"),
            },
        ];
        let mut wire = BytesMut::new();
        for m in &msgs {
            encode(m, &mut wire);
        }
        let d = Decoder::default();
        let mut buf = BytesMut::new();
        let mut out = Vec::new();
        for b in wire.iter() {
            buf.put_u8(*b);
            while let Some(m) = d.decode(&mut buf).unwrap() {
                out.push(m);
            }
        }
        assert_eq!(out, msgs);
        assert!(buf.is_empty());
    }

    #[test]
    fn unknown_metadata_is_ignored_without_hiding_other_frames() {
        let decoder = Decoder {
            metadata_id: Some(7),
            ..Decoder::default()
        };
        let future = Bytes::from_static(b"d8:msg_typei42eeextra");
        let unknown = Message::Extended {
            id: 7,
            payload: future.clone(),
        };
        let other_extension = Message::Extended {
            id: 1,
            payload: future,
        };
        let known = Message::Extended {
            id: 7,
            payload: Bytes::from_static(b"d8:msg_typei0e5:piecei0ee"),
        };
        let malformed = Message::Extended {
            id: 7,
            payload: Bytes::from_static(b"d8:msg_typei42e"),
        };
        let mut wire = BytesMut::new();
        for msg in [&unknown, &other_extension, &known, &malformed] {
            encode(msg, &mut wire);
        }
        let ignored = decoder.decode(&mut wire).unwrap().unwrap();
        assert!(
            matches!(&ignored, Message::Unknown { id: msg_id::EXTENDED, payload }
            if payload.as_ref() == b"\x07d8:msg_typei42eeextra")
        );
        let mut original = BytesMut::new();
        let mut round_trip = BytesMut::new();
        encode(&unknown, &mut original);
        encode(&ignored, &mut round_trip);
        assert_eq!(original, round_trip);
        for msg in [other_extension, known, malformed] {
            assert_eq!(decoder.decode(&mut wire), Ok(Some(msg)));
        }
        assert!(wire.is_empty());
    }

    fn arb_block() -> impl Strategy<Value = BlockRef> {
        (any::<u32>(), any::<u32>(), 1..=MAX_REQUEST_LEN).prop_map(|(p, offset, len)| BlockRef {
            piece: PieceIndex(p),
            offset,
            len,
        })
    }

    fn arb_msg() -> impl Strategy<Value = Message> {
        let bytes = proptest::collection::vec(any::<u8>(), 0..200).prop_map(Bytes::from);
        prop_oneof![
            Just(Message::KeepAlive),
            Just(Message::Choke),
            Just(Message::Unchoke),
            Just(Message::Interested),
            Just(Message::NotInterested),
            any::<u32>().prop_map(|p| Message::Have(PieceIndex(p))),
            bytes.clone().prop_map(Message::Bitfield),
            arb_block().prop_map(Message::Request),
            (any::<u32>(), any::<u32>(), bytes.clone()).prop_map(|(p, offset, data)| {
                Message::Piece {
                    piece: PieceIndex(p),
                    offset,
                    data,
                }
            }),
            arb_block().prop_map(Message::Cancel),
            any::<u16>().prop_map(Message::Port),
            any::<u32>().prop_map(|p| Message::SuggestPiece(PieceIndex(p))),
            Just(Message::HaveAll),
            Just(Message::HaveNone),
            arb_block().prop_map(Message::RejectRequest),
            any::<u32>().prop_map(|p| Message::AllowedFast(PieceIndex(p))),
            (any::<u8>(), bytes.clone())
                .prop_map(|(id, payload)| Message::Extended { id, payload }),
            (
                any::<u8>().prop_filter("known id", |i| {
                    !(0..=9).contains(i) && !(0x0D..=0x11).contains(i) && !(20..=23).contains(i)
                }),
                bytes
            )
                .prop_map(|(id, payload)| Message::Unknown { id, payload }),
        ]
    }

    proptest! {
        #[test]
        fn bitfield_cap_rounds_up_to_full_bytes(pieces in 0u32..4096) {
            let dec = Decoder::for_pieces(pieces);
            let cap = pieces.div_ceil(8) as usize;
            for len in [cap.saturating_sub(1), cap, cap + 1] {
                let msg = Message::Bitfield(Bytes::from(vec![0; len]));
                let mut buf = BytesMut::from(enc(&msg).as_slice());
                prop_assert_eq!(dec.decode(&mut buf).is_ok(), len <= cap);
            }
        }

        #[test]
        fn roundtrip(msgs in proptest::collection::vec(arb_msg(), 0..8), chunk in 1usize..64) {
            let mut wire = BytesMut::new();
            for m in &msgs {
                encode(m, &mut wire);
            }
            let d = Decoder::default();
            let mut buf = BytesMut::new();
            let mut out = Vec::new();
            for c in wire.chunks(chunk) {
                buf.put_slice(c);
                while let Some(m) = d.decode(&mut buf).unwrap() {
                    out.push(m);
                }
            }
            prop_assert_eq!(out, msgs);
            prop_assert!(buf.is_empty());
        }

        #[test]
        fn arbitrary_bytes_never_panic(data in proptest::collection::vec(any::<u8>(), 0..512)) {
            let d = Decoder::default();
            let mut buf = BytesMut::from(&data[..]);
            while let Ok(Some(_)) = d.decode(&mut buf) {}
        }
    }
}
