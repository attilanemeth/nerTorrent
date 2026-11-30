use bytes::{Buf, BufMut, BytesMut};
use nt_core::{Id20, InfoHash, PeerId, SwarmKind};

use crate::WireError;

/// The protocol string of BEP 3.
pub const PROTOCOL_STRING: &[u8; 19] = b"BitTorrent protocol";

/// The 8 reserved handshake bytes (feature bits).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default, Debug)]
pub struct Reserved(pub [u8; 8]);

impl Reserved {
    /// No features.
    pub const NONE: Self = Self([0; 8]);

    /// BEP 10 extension protocol: byte 5, mask 0x10.
    #[must_use]
    pub const fn extension_protocol(&self) -> bool {
        self.0[5] & 0x10 != 0
    }

    /// BEP 6 fast extension: byte 7, mask 0x04.
    #[must_use]
    pub const fn fast_extension(&self) -> bool {
        self.0[7] & 0x04 != 0
    }

    /// BEP 5 DHT (PORT messages): byte 7, mask 0x01.
    #[must_use]
    pub const fn dht(&self) -> bool {
        self.0[7] & 0x01 != 0
    }

    /// BEP 52 hybrid handshake upgrade: byte 7, mask 0x10.
    #[must_use]
    pub const fn supports_v2(&self) -> bool {
        self.0[7] & 0x10 != 0
    }

    /// Sets or clears the BEP 10 bit.
    #[must_use]
    pub const fn with_extension_protocol(mut self, on: bool) -> Self {
        self.0[5] = (self.0[5] & !0x10) | if on { 0x10 } else { 0 };
        self
    }

    /// Sets or clears the BEP 6 bit.
    #[must_use]
    pub const fn with_fast_extension(mut self, on: bool) -> Self {
        self.0[7] = (self.0[7] & !0x04) | if on { 0x04 } else { 0 };
        self
    }

    /// Sets or clears the DHT bit.
    #[must_use]
    pub const fn with_dht(mut self, on: bool) -> Self {
        self.0[7] = (self.0[7] & !0x01) | if on { 0x01 } else { 0 };
        self
    }

    /// Sets or clears the BEP 52 upgrade bit.
    #[must_use]
    pub const fn with_v2(mut self, on: bool) -> Self {
        self.0[7] = (self.0[7] & !0x10) | if on { 0x10 } else { 0 };
        self
    }
}

/// A BEP 3 handshake: `<19>"BitTorrent protocol"<reserved:8><info_hash:20><peer_id:20>`.
///
/// For an outgoing handshake, use [`InfoHash::v1_swarm_id`] on the v1 swarm and
/// [`InfoHash::v2_swarm_id`] on the v2 swarm. When initiating on the v1 swarm of a hybrid
/// torrent, set [`Reserved::with_v2`] to advertise support for upgrading the connection.
/// A responder that accepts the upgrade replies with the v2 swarm ID.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Handshake {
    /// Feature bits.
    pub reserved: Reserved,
    /// Info hash the connection is for.
    pub info_hash: Id20,
    /// Sender's peer id.
    pub peer_id: PeerId,
}

/// The swarm named in an incoming handshake and its BEP 52 upgrade eligibility.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct HandshakeMatch {
    /// The swarm identified by the received hash.
    pub swarm: SwarmKind,
    /// The responder can switch from v1 to v2 by replying with the v2 swarm ID.
    pub upgrade_to_v2: bool,
}

impl Handshake {
    /// Encoded length in bytes.
    pub const LEN: usize = 68;

    /// Matches this incoming handshake against the local torrent's swarm IDs.
    ///
    /// A v1 match can upgrade when the local torrent is hybrid and the peer advertises
    /// upgrade support. A v2 match already uses the v2 swarm, regardless of the bit.
    #[must_use]
    pub fn match_swarm(&self, local: &InfoHash) -> Option<HandshakeMatch> {
        let swarm = local.matches_swarm_id(&self.info_hash)?;
        let upgrade_to_v2 = swarm == SwarmKind::V1
            && matches!(local, InfoHash::Hybrid { .. })
            && self.reserved.supports_v2();
        Some(HandshakeMatch {
            swarm,
            upgrade_to_v2,
        })
    }

    /// Encodes into a fixed array.
    #[must_use]
    pub fn to_bytes(&self) -> [u8; Self::LEN] {
        let mut out = [0u8; Self::LEN];
        out[0] = 19;
        out[1..20].copy_from_slice(PROTOCOL_STRING);
        out[20..28].copy_from_slice(&self.reserved.0);
        out[28..48].copy_from_slice(&self.info_hash.0);
        out[48..68].copy_from_slice(&self.peer_id.0);
        out
    }

    /// Appends the encoding to `out`.
    pub fn encode(&self, out: &mut BytesMut) {
        out.put_slice(&self.to_bytes());
    }

    /// Parses a handshake from the front of `buf`, consuming 68 bytes on success.
    ///
    /// Returns `Ok(None)` when more bytes are needed. A mismatch in the protocol prefix is
    /// reported as soon as the offending byte is available, so a non-BitTorrent peer is
    /// rejected without waiting for 68 bytes.
    pub fn decode(buf: &mut BytesMut) -> Result<Option<Self>, WireError> {
        let avail = buf.len();
        if avail >= 1 && buf[0] != 19 {
            return Err(WireError::BadHandshake);
        }
        let prefix = avail.saturating_sub(1).min(PROTOCOL_STRING.len());
        if prefix > 0 && buf[1..=prefix] != PROTOCOL_STRING[..prefix] {
            return Err(WireError::BadHandshake);
        }
        if avail < Self::LEN {
            return Ok(None);
        }
        let (Some(reserved), Some(info_hash), Some(peer_id)) = (
            <[u8; 8]>::try_from(&buf[20..28]).ok(),
            Id20::from_slice(&buf[28..48]),
            Id20::from_slice(&buf[48..68]),
        ) else {
            return Err(WireError::BadHandshake);
        };
        buf.advance(Self::LEN);
        Ok(Some(Self {
            reserved: Reserved(reserved),
            info_hash,
            peer_id,
        }))
    }

    /// Bytes still missing for a full handshake given `have` buffered bytes.
    #[must_use]
    pub const fn bytes_needed(have: usize) -> usize {
        Self::LEN.saturating_sub(have)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Handshake {
        Handshake {
            reserved: Reserved::NONE
                .with_extension_protocol(true)
                .with_fast_extension(true)
                .with_dht(true),
            info_hash: Id20([0xAA; 20]),
            peer_id: Id20(*b"-NT0001-abcdefghijkl"),
        }
    }

    #[test]
    fn known_vector() {
        let bytes = sample().to_bytes();
        let mut expect = vec![19u8];
        expect.extend_from_slice(b"BitTorrent protocol");
        expect.extend_from_slice(&[0, 0, 0, 0, 0, 0x10, 0, 0x05]);
        expect.extend_from_slice(&[0xAA; 20]);
        expect.extend_from_slice(b"-NT0001-abcdefghijkl");
        assert_eq!(bytes.as_slice(), expect.as_slice());
    }

    #[test]
    fn reserved_bits() {
        let r = Reserved([0, 0, 0, 0, 0, 0x10, 0, 0x05]);
        assert!(r.extension_protocol() && r.fast_extension() && r.dht());
        assert_eq!(r.with_fast_extension(false).0[7], 0x01);
        assert!(!Reserved::NONE.extension_protocol());
    }

    #[test]
    fn v2_reserved_bit_round_trip() {
        let mut handshake = sample();
        let original = handshake.reserved;
        assert!(!original.supports_v2());

        handshake.reserved = original.with_v2(true);
        let bytes = handshake.to_bytes();
        assert_eq!(&bytes[20..28], &[0, 0, 0, 0, 0, 0x10, 0, 0x15]);

        let mut buf = BytesMut::from(bytes.as_slice());
        let decoded = Handshake::decode(&mut buf).unwrap().unwrap();
        assert_eq!(decoded, handshake);
        assert!(decoded.reserved.supports_v2());
        assert_eq!(decoded.reserved.with_v2(false), original);
    }

    #[test]
    fn incoming_swarm_upgrade_decisions() {
        use nt_core::Id32;

        let v1 = Id20([1; 20]);
        let v2 = Id32([2; 32]);
        let v2_id = Id20([2; 20]);
        let v1_only = InfoHash::V1(v1);
        let v2_only = InfoHash::V2(v2);
        let hybrid = InfoHash::Hybrid { v1, v2 };
        let v1_match = HandshakeMatch {
            swarm: SwarmKind::V1,
            upgrade_to_v2: false,
        };
        let v2_match = HandshakeMatch {
            swarm: SwarmKind::V2,
            upgrade_to_v2: false,
        };
        let upgrade = HandshakeMatch {
            upgrade_to_v2: true,
            ..v1_match
        };

        for (local, received, bit, expected) in [
            (v1_only, v1, false, Some(v1_match)),
            (v1_only, v1, true, Some(v1_match)),
            (hybrid, v1, false, Some(v1_match)),
            (hybrid, v1, true, Some(upgrade)),
            (hybrid, v2_id, false, Some(v2_match)),
            (hybrid, v2_id, true, Some(v2_match)),
            (v2_only, v2_id, false, Some(v2_match)),
            (v2_only, v2_id, true, Some(v2_match)),
            (v1_only, v2_id, true, None),
            (v2_only, v1, true, None),
            (hybrid, Id20([3; 20]), true, None),
        ] {
            let handshake = Handshake {
                info_hash: received,
                reserved: Reserved::NONE.with_v2(bit),
                ..sample()
            };
            assert_eq!(
                handshake.match_swarm(&local),
                expected,
                "{local:?}, {received:?}, {bit}"
            );
        }
    }

    #[test]
    fn incremental_one_byte_at_a_time() {
        let bytes = sample().to_bytes();
        let mut buf = BytesMut::new();
        for (i, b) in bytes.iter().enumerate() {
            assert_eq!(Handshake::decode(&mut buf), Ok(None));
            buf.put_u8(*b);
            if i + 1 < bytes.len() {
                assert_eq!(Handshake::decode(&mut buf), Ok(None));
            }
        }
        assert_eq!(Handshake::decode(&mut buf), Ok(Some(sample())));
        assert!(buf.is_empty());
    }

    #[test]
    fn leaves_trailing_bytes() {
        let mut buf = BytesMut::from(&sample().to_bytes()[..]);
        buf.put_slice(&[0, 0, 0, 0]);
        assert!(Handshake::decode(&mut buf).unwrap().is_some());
        assert_eq!(&buf[..], &[0, 0, 0, 0]);
    }

    #[test]
    fn rejects_early() {
        let mut buf = BytesMut::from(&b"\x13BitTorrenX"[..]);
        assert_eq!(Handshake::decode(&mut buf), Err(WireError::BadHandshake));
        let mut buf = BytesMut::from(&b"GET / HTTP/1.1"[..]);
        assert_eq!(Handshake::decode(&mut buf), Err(WireError::BadHandshake));
        let mut buf = BytesMut::from(&[18u8][..]);
        assert_eq!(Handshake::decode(&mut buf), Err(WireError::BadHandshake));
    }

    #[test]
    fn needed() {
        assert_eq!(Handshake::bytes_needed(0), 68);
        assert_eq!(Handshake::bytes_needed(100), 0);
    }
}
