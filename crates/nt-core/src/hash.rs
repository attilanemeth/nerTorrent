use std::fmt;
use std::str::FromStr;

/// Error parsing a hex-encoded identifier.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HexError {
    /// Input had the wrong number of characters.
    #[error("expected {expected} hex characters, got {got}")]
    Length {
        /// Expected number of characters.
        expected: usize,
        /// Actual number of characters.
        got: usize,
    },
    /// Input contained a non-hex character.
    #[error("invalid hex character")]
    Char,
}

fn hex_val(c: u8) -> Result<u8, HexError> {
    match c {
        b'0'..=b'9' => Ok(c - b'0'),
        b'a'..=b'f' => Ok(c - b'a' + 10),
        b'A'..=b'F' => Ok(c - b'A' + 10),
        _ => Err(HexError::Char),
    }
}

fn decode_hex<const N: usize>(s: &str) -> Result<[u8; N], HexError> {
    let b = s.as_bytes();
    if b.len() != N * 2 {
        return Err(HexError::Length {
            expected: N * 2,
            got: b.len(),
        });
    }
    let mut out = [0u8; N];
    for (i, pair) in b.as_chunks::<2>().0.iter().enumerate() {
        out[i] = (hex_val(pair[0])? << 4) | hex_val(pair[1])?;
    }
    Ok(out)
}

fn write_hex(f: &mut fmt::Formatter<'_>, bytes: &[u8]) -> fmt::Result {
    for b in bytes {
        write!(f, "{b:02x}")?;
    }
    Ok(())
}

macro_rules! fixed_id {
    ($(#[$m:meta])* $name:ident, $n:expr) => {
        $(#[$m])*
        #[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
        pub struct $name(pub [u8; $n]);

        impl $name {
            /// Length in bytes.
            pub const LEN: usize = $n;

            /// Builds from a slice; `None` if the length is wrong.
            #[must_use]
            pub fn from_slice(s: &[u8]) -> Option<Self> {
                s.try_into().ok().map(Self)
            }

            /// Raw bytes.
            #[must_use]
            pub const fn as_bytes(&self) -> &[u8; $n] {
                &self.0
            }

            /// Lowercase hex string.
            #[must_use]
            pub fn to_hex(&self) -> String {
                self.to_string()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write_hex(f, &self.0)
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}(", stringify!($name))?;
                write_hex(f, &self.0)?;
                f.write_str(")")
            }
        }

        impl FromStr for $name {
            type Err = HexError;
            fn from_str(s: &str) -> Result<Self, HexError> {
                decode_hex::<$n>(s).map(Self)
            }
        }

        impl From<[u8; $n]> for $name {
            fn from(b: [u8; $n]) -> Self {
                Self(b)
            }
        }

        impl AsRef<[u8]> for $name {
            fn as_ref(&self) -> &[u8] {
                &self.0
            }
        }
    };
}

fixed_id!(
    /// A 20-byte identifier (SHA-1 digest, DHT node id, peer id).
    Id20,
    20
);
fixed_id!(
    /// A 32-byte identifier (SHA-256 digest).
    Id32,
    32
);

/// BitTorrent v1 info hash: SHA-1 of the bencoded info dictionary.
pub type InfoHashV1 = Id20;
/// BitTorrent v2 info hash (BEP 52): SHA-256 of the bencoded info dictionary.
pub type InfoHashV2 = Id32;

/// The protocol version of a torrent swarm.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum SwarmKind {
    /// The swarm identified by the SHA-1 info hash.
    V1,
    /// The swarm identified by the first 20 bytes of the SHA-256 info hash.
    V2,
}

/// The identity of a torrent: v1, v2, or hybrid (both).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum InfoHash {
    /// v1-only torrent.
    V1(InfoHashV1),
    /// v2-only torrent.
    V2(InfoHashV2),
    /// Hybrid torrent with both hashes.
    Hybrid {
        /// SHA-1 info hash.
        v1: InfoHashV1,
        /// SHA-256 info hash.
        v2: InfoHashV2,
    },
}

impl InfoHash {
    /// The v1 hash, if any.
    #[must_use]
    pub const fn v1(&self) -> Option<InfoHashV1> {
        match *self {
            Self::V1(h) | Self::Hybrid { v1: h, .. } => Some(h),
            Self::V2(_) => None,
        }
    }

    /// The v2 hash, if any.
    #[must_use]
    pub const fn v2(&self) -> Option<InfoHashV2> {
        match *self {
            Self::V2(h) | Self::Hybrid { v2: h, .. } => Some(h),
            Self::V1(_) => None,
        }
    }

    /// The v1 swarm identifier, if this torrent has a SHA-1 info hash.
    #[must_use]
    pub const fn v1_swarm_id(&self) -> Option<Id20> {
        self.v1()
    }

    /// The v2 swarm identifier, consisting of the first 20 bytes of the SHA-256 info hash.
    #[must_use]
    pub fn v2_swarm_id(&self) -> Option<Id20> {
        self.v2().map(truncate_v2)
    }

    /// All swarm identifiers for this torrent, with v1 first for hybrids.
    pub fn swarm_ids(&self) -> impl Iterator<Item = (SwarmKind, Id20)> {
        [
            self.v1_swarm_id().map(|id| (SwarmKind::V1, id)),
            self.v2_swarm_id().map(|id| (SwarmKind::V2, id)),
        ]
        .into_iter()
        .flatten()
    }

    /// Identifies the swarm for a received 20-byte ID, preferring v1 if both IDs match.
    #[must_use]
    pub fn matches_swarm_id(&self, id: &Id20) -> Option<SwarmKind> {
        self.swarm_ids()
            .find(|(_, swarm_id)| swarm_id == id)
            .map(|(kind, _)| kind)
    }

    /// The default 20-byte identifier for handshakes, trackers and DHT.
    ///
    /// For v1 and hybrid torrents this is the v1 swarm ID. For v2-only torrents it is the
    /// v2 swarm ID. Use [`Self::swarm_ids`] to address both swarms of a hybrid torrent.
    #[must_use]
    pub fn wire_id(&self) -> Id20 {
        match *self {
            Self::V1(h) | Self::Hybrid { v1: h, .. } => h,
            Self::V2(h) => truncate_v2(h),
        }
    }
}

fn truncate_v2(hash: InfoHashV2) -> Id20 {
    let mut out = [0; Id20::LEN];
    out.copy_from_slice(&hash.0[..Id20::LEN]);
    Id20(out)
}

impl fmt::Display for InfoHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::V1(h) => write!(f, "{h}"),
            Self::V2(h) => write!(f, "{h}"),
            Self::Hybrid { v1, v2 } => write!(f, "{v1}/{v2}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn hex_round_trip() {
        let s = "0123456789abcdef0123456789abcdef01234567";
        let id: Id20 = s.parse().unwrap();
        assert_eq!(id.to_hex(), s);
        assert_eq!(
            "0123456789ABCDEF0123456789abcdef01234567".parse::<Id20>(),
            Ok(id)
        );
    }

    #[test]
    fn hex_errors() {
        assert_eq!(
            "00".parse::<Id20>(),
            Err(HexError::Length {
                expected: 40,
                got: 2
            })
        );
        assert_eq!("zz".repeat(20).parse::<Id20>(), Err(HexError::Char));
    }

    #[test]
    fn swarm_ids_and_default_wire_id() {
        let v1 = Id20(*b"0123456789abcdefghij");
        let v2_id = Id20(*b"ABCDEFGHIJKLMNOPQRST");
        let v2 = Id32(*b"ABCDEFGHIJKLMNOPQRSTUVWXYZ012345");

        let v1_only = InfoHash::V1(v1);
        assert_eq!(v1_only.v1_swarm_id(), Some(v1));
        assert_eq!(v1_only.v2_swarm_id(), None);
        assert!(v1_only.swarm_ids().eq([(SwarmKind::V1, v1)]));
        assert_eq!(v1_only.wire_id(), v1);

        let v2_only = InfoHash::V2(v2);
        assert_eq!(v2_only.v1_swarm_id(), None);
        assert_eq!(v2_only.v2_swarm_id(), Some(v2_id));
        assert!(v2_only.swarm_ids().eq([(SwarmKind::V2, v2_id)]));
        assert_eq!(v2_only.wire_id(), v2_id);

        let hybrid = InfoHash::Hybrid { v1, v2 };
        assert_eq!(hybrid.v1_swarm_id(), Some(v1));
        assert_eq!(hybrid.v2_swarm_id(), Some(v2_id));
        assert!(
            hybrid
                .swarm_ids()
                .eq([(SwarmKind::V1, v1), (SwarmKind::V2, v2_id)])
        );
        assert_eq!(hybrid.wire_id(), v1);
    }

    #[test]
    fn matches_swarm_ids() {
        let v1 = Id20([1; 20]);
        let v2 = Id32([2; 32]);
        let v2_id = Id20([2; 20]);
        let hybrid = InfoHash::Hybrid { v1, v2 };

        assert_eq!(hybrid.matches_swarm_id(&v1), Some(SwarmKind::V1));
        assert_eq!(hybrid.matches_swarm_id(&v2_id), Some(SwarmKind::V2));
        assert_eq!(hybrid.matches_swarm_id(&Id20([3; 20])), None);
        assert_eq!(InfoHash::V1(v1).matches_swarm_id(&v2_id), None);
        assert_eq!(InfoHash::V2(v2).matches_swarm_id(&v1), None);
    }

    #[test]
    fn matching_identical_hybrid_ids_prefers_v1() {
        let v1 = Id20([1; 20]);
        let v2 = Id32([1; 32]);
        let hybrid = InfoHash::Hybrid { v1, v2 };
        assert_eq!(hybrid.matches_swarm_id(&v1), Some(SwarmKind::V1));
    }

    proptest! {
        #[test]
        fn hex_parse_never_panics(s in ".{0,80}") {
            let _ = s.parse::<Id32>();
        }

        #[test]
        fn id32_round_trip(b in proptest::array::uniform32(any::<u8>())) {
            let id = Id32(b);
            prop_assert_eq!(id.to_hex().parse::<Id32>(), Ok(id));
        }
    }
}
