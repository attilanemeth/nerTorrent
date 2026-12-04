use serde::{Deserialize, Serialize};

macro_rules! id {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(#[serde(with = "decimal")] pub u64);
    };
}

id!(
    /// Engine-assigned torrent identity, stable for its lifetime in a session.
    TorrentId
);
id!(
    /// Engine-assigned connection identity, scoped to its torrent.
    PeerId
);
id!(
    /// Zero-based metainfo file index, scoped to its torrent.
    FileIndex
);
id!(
    /// Opaque version of a torrent's configured tracker list, scoped to one engine run.
    TrackerRevision
);

impl TrackerRevision {
    /// Successor used when the configured list changes.
    #[must_use]
    pub const fn next(self) -> Self {
        Self(self.0.wrapping_add(1))
    }
}

// JSON numbers cannot represent every u64 in a JavaScript client. String IDs also work
// as JSON object keys, so keys and standalone IDs share a wire representation.
pub(crate) mod decimal {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub fn serialize<S: Serializer>(value: &u64, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(value)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
        let value = String::deserialize(deserializer)?;
        if value.starts_with('+') || (value.starts_with('0') && value.len() > 1) {
            return Err(D::Error::custom("expected a canonical decimal u64 string"));
        }
        value.parse().map_err(D::Error::custom)
    }
}
