use std::collections::BTreeMap;

/// Appends `i<v>e`.
pub fn encode_int(out: &mut Vec<u8>, v: i64) {
    out.push(b'i');
    out.extend_from_slice(v.to_string().as_bytes());
    out.push(b'e');
}

/// Appends `<len>:<bytes>`.
pub fn encode_bytes(out: &mut Vec<u8>, b: &[u8]) {
    out.extend_from_slice(b.len().to_string().as_bytes());
    out.push(b':');
    out.extend_from_slice(b);
}

/// An owned bencode value for building messages. Dict keys are kept sorted, so the
/// encoding is always canonical.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OwnedValue {
    /// Integer.
    Int(i64),
    /// Byte string.
    Bytes(Vec<u8>),
    /// List.
    List(Vec<OwnedValue>),
    /// Dictionary.
    Dict(BTreeMap<Vec<u8>, OwnedValue>),
}

impl OwnedValue {
    /// Empty dictionary.
    #[must_use]
    pub fn dict() -> Self {
        Self::Dict(BTreeMap::new())
    }

    /// Inserts into a dictionary (builder style). No-op on non-dicts.
    #[must_use]
    pub fn with(mut self, key: impl Into<Vec<u8>>, v: impl Into<Self>) -> Self {
        if let Self::Dict(m) = &mut self {
            m.insert(key.into(), v.into());
        }
        self
    }

    /// Appends the encoding to `out`.
    pub fn encode_into(&self, out: &mut Vec<u8>) {
        match self {
            Self::Int(i) => encode_int(out, *i),
            Self::Bytes(b) => encode_bytes(out, b),
            Self::List(l) => {
                out.push(b'l');
                for v in l {
                    v.encode_into(out);
                }
                out.push(b'e');
            }
            Self::Dict(m) => {
                out.push(b'd');
                for (k, v) in m {
                    encode_bytes(out, k);
                    v.encode_into(out);
                }
                out.push(b'e');
            }
        }
    }

    /// Encodes to a new vector.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode_into(&mut out);
        out
    }
}

impl From<i64> for OwnedValue {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}

impl From<&str> for OwnedValue {
    fn from(v: &str) -> Self {
        Self::Bytes(v.as_bytes().to_vec())
    }
}

impl From<&[u8]> for OwnedValue {
    fn from(v: &[u8]) -> Self {
        Self::Bytes(v.to_vec())
    }
}

impl From<Vec<u8>> for OwnedValue {
    fn from(v: Vec<u8>) -> Self {
        Self::Bytes(v)
    }
}

impl From<Vec<OwnedValue>> for OwnedValue {
    fn from(v: Vec<OwnedValue>) -> Self {
        Self::List(v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Decoder, decode};
    use proptest::prelude::*;

    #[test]
    fn builder_sorts() {
        let v = OwnedValue::dict().with("z", 1).with("a", "x");
        assert_eq!(v.to_bytes(), b"d1:a1:x1:zi1ee");
    }

    fn arb_value() -> impl Strategy<Value = OwnedValue> {
        let leaf = prop_oneof![
            any::<i64>().prop_map(OwnedValue::Int),
            proptest::collection::vec(any::<u8>(), 0..16).prop_map(OwnedValue::Bytes),
        ];
        leaf.prop_recursive(6, 64, 8, |inner| {
            prop_oneof![
                proptest::collection::vec(inner.clone(), 0..8).prop_map(OwnedValue::List),
                proptest::collection::btree_map(
                    proptest::collection::vec(any::<u8>(), 0..8),
                    inner,
                    0..8
                )
                .prop_map(OwnedValue::Dict),
            ]
        })
    }

    proptest! {
        #[test]
        fn round_trip(v in arb_value()) {
            let bytes = v.to_bytes();
            let decoded = decode(&bytes).unwrap();
            prop_assert_eq!(decoded.to_owned_value(), v);
        }

        #[test]
        fn strict_round_trip(v in arb_value()) {
            // Canonical input re-encodes byte-identically.
            let bytes = v.to_bytes();
            let decoded = Decoder::default().decode_strict(&bytes).unwrap().to_owned_value();
            prop_assert_eq!(decoded.to_bytes(), bytes);
            prop_assert_eq!(decoded, v);
        }

        #[test]
        fn never_panics(bytes in proptest::collection::vec(any::<u8>(), 0..256)) {
            let _ = decode(&bytes);
            let _ = Decoder::default().decode_strict(&bytes);
        }
    }
}
