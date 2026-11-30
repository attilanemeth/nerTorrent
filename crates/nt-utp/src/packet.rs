//! BEP 29 wire format and wrapping sequence arithmetic.

use std::ops::Range;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use thiserror::Error;

use crate::config::MAX_DATAGRAM;

/// Size of the fixed uTP version 1 header in bytes.
pub const HEADER_LEN: usize = 20;
const VERSION: u8 = 1;
const SELECTIVE_ACK: u8 = 1;
const EXTENSION_BITS: u8 = 2;
const EXTENSION_BITS_LEN: u8 = 8;
// BEP 29 peers skip unknown extensions, leaving the stream payload intact.
const PROBE_PADDING: u8 = 0xfe;
pub(crate) const MIN_PROBE_PADDING: usize = 2 + EXTENSION_BITS_LEN as usize + 2;

/// uTP version 1 packet type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PacketType {
    /// Stream data.
    Data = 0,
    /// End of stream.
    Fin = 1,
    /// Acknowledgment or handshake response.
    State = 2,
    /// Immediate connection termination.
    Reset = 3,
    /// Connection initiation.
    Syn = 4,
}

impl TryFrom<u8> for PacketType {
    type Error = PacketError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Data),
            1 => Ok(Self::Fin),
            2 => Ok(Self::State),
            3 => Ok(Self::Reset),
            4 => Ok(Self::Syn),
            _ => Err(PacketError::PacketType(value)),
        }
    }
}

/// Fixed fields of a version 1 packet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header {
    /// Packet type.
    pub packet_type: PacketType,
    /// Connection identifier on the wire.
    pub connection_id: u16,
    /// Sender's wrapping microsecond clock.
    pub timestamp_microseconds: u32,
    /// Latest one-way delay fed back to the peer, or zero when unavailable.
    pub timestamp_difference_microseconds: u32,
    /// Free receive space in bytes.
    pub wnd_size: u32,
    /// Packet sequence number.
    pub seq_nr: u16,
    /// Last in-order sequence number received.
    pub ack_nr: u16,
}

/// A borrowed selective ACK bitmask.
///
/// Masks built with [`SelectiveAck::new`] for sending are 4 through 252 bytes, in multiples
/// of four, as BEP 29 describes. Decoded masks may be any length from 1 through 255 bytes:
/// libtorrent sends `ceil(span / 8)` bytes, and rejecting such a packet would drop the
/// cumulative ACK, window and payload it carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SelectiveAck<'a>(&'a [u8]);

impl<'a> SelectiveAck<'a> {
    /// Validates a mask of 4 through 252 bytes, in multiples of four.
    pub fn new(mask: &'a [u8]) -> Result<Self, PacketError> {
        if mask.is_empty() || mask.len() > 252 || !mask.len().is_multiple_of(4) {
            return Err(PacketError::SelectiveAckLength(mask.len()));
        }
        Ok(Self(mask))
    }

    /// Returns the bitmask in wire order.
    pub fn as_bytes(self) -> &'a [u8] {
        self.0
    }

    /// Iterates over the acknowledged sequence numbers relative to the cumulative ACK.
    pub fn sequences(self, ack_nr: u16) -> impl Iterator<Item = u16> + 'a {
        self.0.iter().enumerate().flat_map(move |(index, &byte)| {
            (0..8)
                .filter(move |&bit| byte & (1 << bit) != 0)
                .map(move |bit| ack_nr.wrapping_add(2 + (8 * index + bit) as u16))
        })
    }
}

/// A decoded packet borrowing its mask and payload from the input datagram.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Packet<'a> {
    /// Fixed header fields.
    pub header: Header,
    /// Selective ACK, if present. Unknown extensions are skipped.
    pub selective_ack: Option<SelectiveAck<'a>>,
    /// DATA payload.
    pub payload: &'a [u8],
}

impl<'a> Packet<'a> {
    /// Parses a complete UDP datagram without allocating.
    pub fn decode(datagram: &'a [u8]) -> Result<Self, PacketError> {
        Ok(PacketLayout::decode(datagram)?.borrow(datagram))
    }

    /// Encodes the fixed header, optional selective ACK, and payload into one datagram.
    pub fn encode(self) -> Result<Bytes, PacketError> {
        validate_payload(self.header.packet_type, self.payload)?;
        Ok(self
            .header
            .encode_datagram(self.selective_ack, self.payload))
    }
}

#[derive(Debug)]
struct PacketLayout {
    header: Header,
    selective_ack: Option<Range<usize>>,
    payload_start: usize,
}

impl PacketLayout {
    fn decode(mut datagram: &[u8]) -> Result<Self, PacketError> {
        if datagram.len() < HEADER_LEN {
            return Err(PacketError::TruncatedHeader);
        }
        let total_len = datagram.len();
        let type_version = datagram.get_u8();
        let version = type_version & 0x0f;
        if version != VERSION {
            return Err(PacketError::Version(version));
        }
        let packet_type = PacketType::try_from(type_version >> 4)?;
        let mut extension = datagram.get_u8();
        let header = Header {
            packet_type,
            connection_id: datagram.get_u16(),
            timestamp_microseconds: datagram.get_u32(),
            timestamp_difference_microseconds: datagram.get_u32(),
            wnd_size: datagram.get_u32(),
            seq_nr: datagram.get_u16(),
            ack_nr: datagram.get_u16(),
        };
        let mut selective_ack = None;
        let mut seen_selective_ack = false;
        while extension != 0 {
            let &[next, len, ref body @ ..] = datagram else {
                return Err(PacketError::TruncatedExtension);
            };
            let Some((value, remaining)) = body.split_at_checked(usize::from(len)) else {
                return Err(PacketError::TruncatedExtension);
            };
            if extension == SELECTIVE_ACK {
                if seen_selective_ack {
                    return Err(PacketError::DuplicateSelectiveAck);
                }
                seen_selective_ack = true;
                // Any nonzero length is accepted (see `SelectiveAck`); an empty mask
                // acknowledges nothing, as in libtorrent.
                if !value.is_empty() {
                    selective_ack = Some(total_len - body.len()..total_len - remaining.len());
                }
            }
            extension = next;
            datagram = remaining;
        }
        validate_payload(packet_type, datagram)?;
        Ok(Self {
            header,
            selective_ack,
            payload_start: total_len - datagram.len(),
        })
    }

    fn borrow<'a>(&self, wire: &'a [u8]) -> Packet<'a> {
        Packet {
            header: self.header,
            selective_ack: self
                .selective_ack
                .as_ref()
                .map(|range| SelectiveAck(&wire[range.clone()])),
            payload: &wire[self.payload_start..],
        }
    }
}

/// Validated offsets paired with their wire buffer, which may be owned or borrowed.
#[derive(Debug)]
pub(crate) struct Datagram<D> {
    wire: D,
    layout: PacketLayout,
}

impl<D: AsRef<[u8]>> Datagram<D> {
    pub(crate) fn decode(wire: D) -> Result<Self, PacketError> {
        let bytes = wire.as_ref();
        if bytes.len() > MAX_DATAGRAM {
            return Err(PacketError::DatagramTooLarge(bytes.len()));
        }
        let layout = PacketLayout::decode(bytes)?;
        Ok(Self { wire, layout })
    }

    pub(crate) fn header(&self) -> Header {
        self.layout.header
    }

    pub(crate) fn as_packet(&self) -> Packet<'_> {
        self.layout.borrow(self.wire.as_ref())
    }
}

impl Datagram<Bytes> {
    pub(crate) fn into_payload(mut self) -> Bytes {
        // A small stream prefix must not pin a large padded datagram in the
        // receive queue. Ordinary DATA and SACK still retain a zero-copy slice.
        if self.layout.payload_start > HEADER_LEN + 254 {
            return Bytes::copy_from_slice(&self.wire[self.layout.payload_start..]);
        }
        self.wire.advance(self.layout.payload_start);
        self.wire
    }
}

impl Header {
    pub(crate) fn encode_datagram(self, sack: Option<SelectiveAck<'_>>, payload: &[u8]) -> Bytes {
        self.encode_padded_datagram(sack, payload, 0)
    }

    pub(crate) fn encode_padded_datagram(
        self,
        sack: Option<SelectiveAck<'_>>,
        payload: &[u8],
        padding: usize,
    ) -> Bytes {
        let extension_len = sack.map_or(0, |mask| 2 + mask.0.len());
        let mut datagram =
            BytesMut::with_capacity(HEADER_LEN + extension_len + payload.len() + padding);
        self.write_datagram(&mut datagram, sack, payload, padding);
        datagram.freeze()
    }

    pub(crate) fn write_datagram(
        self,
        datagram: &mut impl BufMut,
        sack: Option<SelectiveAck<'_>>,
        payload: &[u8],
        mut padding: usize,
    ) {
        let padding_extension = if padding == 0 { 0 } else { EXTENSION_BITS };
        let mut fixed = [0; HEADER_LEN];
        fixed[0] = (self.packet_type as u8) << 4 | VERSION;
        fixed[1] = if sack.is_some() {
            SELECTIVE_ACK
        } else {
            padding_extension
        };
        fixed[2..4].copy_from_slice(&self.connection_id.to_be_bytes());
        fixed[4..8].copy_from_slice(&self.timestamp_microseconds.to_be_bytes());
        fixed[8..12].copy_from_slice(&self.timestamp_difference_microseconds.to_be_bytes());
        fixed[12..16].copy_from_slice(&self.wnd_size.to_be_bytes());
        fixed[16..18].copy_from_slice(&self.seq_nr.to_be_bytes());
        fixed[18..20].copy_from_slice(&self.ack_nr.to_be_bytes());
        datagram.put_slice(&fixed);
        if let Some(mask) = sack {
            datagram.put_u8(padding_extension);
            datagram.put_u8(mask.0.len() as u8);
            datagram.put_slice(mask.0);
        }
        if padding != 0 {
            // libutp accepts only known types in the fixed header. Advertise
            // our empty legacy capability bits before the padding extension.
            datagram.put_u8(PROBE_PADDING);
            datagram.put_u8(EXTENSION_BITS_LEN);
            datagram.put_bytes(0, usize::from(EXTENSION_BITS_LEN));
            padding -= 2 + usize::from(EXTENSION_BITS_LEN);
        }
        while padding >= 2 {
            // A chain element needs a 2-byte header. Leave at least two
            // bytes for the last element when the remaining span is 258.
            let span = if padding == 258 {
                256
            } else {
                padding.min(257)
            };
            padding -= span;
            datagram.put_u8(if padding == 0 { 0 } else { PROBE_PADDING });
            datagram.put_u8((span - 2) as u8);
            datagram.put_bytes(0, span - 2);
        }
        // The send queue and retries share Bytes slices. This is the only
        // payload copy when writing a contiguous UDP datagram.
        datagram.put_slice(payload);
    }
}

fn validate_payload(packet_type: PacketType, payload: &[u8]) -> Result<(), PacketError> {
    match (packet_type, payload.is_empty()) {
        (PacketType::Data, true) => Err(PacketError::EmptyData),
        (PacketType::Data, false) | (_, true) => Ok(()),
        _ => Err(PacketError::UnexpectedPayload(packet_type)),
    }
}

/// Wire-format validation failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum PacketError {
    /// The datagram is shorter than the fixed header.
    #[error("truncated uTP header")]
    TruncatedHeader,
    /// The version is unsupported.
    #[error("unsupported uTP version {0}")]
    Version(u8),
    /// The type nibble does not identify a uTP packet type.
    #[error("unknown uTP packet type {0}")]
    PacketType(u8),
    /// An extension goes beyond the end of the datagram.
    #[error("truncated uTP extension")]
    TruncatedExtension,
    /// A selective ACK built for sending must be a nonzero multiple of four up to 252 bytes.
    #[error("invalid uTP selective ACK length {0}")]
    SelectiveAckLength(usize),
    /// The datagram contains more than one selective ACK.
    #[error("duplicate uTP selective ACK extension")]
    DuplicateSelectiveAck,
    /// DATA must carry at least one byte.
    #[error("empty uTP DATA packet")]
    EmptyData,
    /// A control packet carries unexpected trailing bytes.
    #[error("unexpected payload in uTP {0:?} packet")]
    UnexpectedPayload(PacketType),
    /// The datagram exceeds the transport's input limit.
    #[error("uTP datagram too large ({0} bytes)")]
    DatagramTooLarge(usize),
}

/// Returns the forward packet distance from `from` to `to`, modulo 65536.
pub const fn seq_distance(from: u16, to: u16) -> u16 {
    to.wrapping_sub(from)
}

/// Tests whether `seq` is strictly ahead of `base` by less than half the sequence space.
pub const fn seq_after(seq: u16, base: u16) -> bool {
    let distance = seq_distance(base, seq);
    distance != 0 && distance < 0x8000
}
