//! BEP 46 mutable-torrent magnet links.

use std::fmt::Write as _;

use nt_core::Id32;

use super::{
    MagnetError, MagnetLimits, PUBLIC_KEY_URN, append_parameter, hex_pair, hex_to_bytes,
    magnet_query, parameters, percent_decode_bytes, push_capped, strip_urn, tracker_url_fits,
};

/// Maximum length of the decoded BEP 44 salt in bytes.
pub const MAX_MAGNET_SALT_BYTES: usize = 64;

/// A parsed BEP 46 link, identified by its public key and optional salt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MutableMagnet {
    /// The 32-byte Ed25519 public key from `xs=urn:btpk:`.
    pub public_key: [u8; 32],
    /// `dn`: suggested display name.
    pub display_name: Option<String>,
    /// `tr`: tracker URLs, in order.
    pub trackers: Vec<String>,
    salt: Option<Vec<u8>>,
}

/// Error parsing or constructing a BEP 46 link.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MutableMagnetError {
    /// Invalid magnet scheme, URI length or percent escape.
    #[error(transparent)]
    Uri(#[from] MagnetError),
    /// A percent-decoded parameter is not valid UTF-8.
    #[error("invalid UTF-8 in magnet parameter")]
    Utf8,
    /// No `xs=urn:btpk:` parameter.
    #[error("no BEP 46 public key in magnet URI")]
    NoPublicKey,
    /// The public key is not exactly 64 hexadecimal digits.
    #[error("invalid BEP 46 public key")]
    BadPublicKey,
    /// The salt is missing its value separator or is not an even number of hexadecimal digits.
    #[error("invalid BEP 46 salt")]
    BadSalt,
    /// The decoded salt exceeds the BEP 44 byte limit.
    #[error("BEP 46 salt exceeds 64 bytes")]
    SaltTooLong,
    /// A public-key source or salt appeared more than once.
    #[error("duplicate BEP 46 magnet parameter `{0}`")]
    Duplicate(&'static str),
    /// An `xt` topic appeared alongside the public-key source.
    #[error("BEP 46 magnet URI also contains an `xt` topic")]
    ExactTopic,
}

impl MutableMagnet {
    /// Constructs a mutable magnet with an optional salt of at most 64 bytes.
    pub fn new(public_key: [u8; 32], salt: Option<Vec<u8>>) -> Result<Self, MutableMagnetError> {
        if salt
            .as_ref()
            .is_some_and(|s| s.len() > MAX_MAGNET_SALT_BYTES)
        {
            return Err(MutableMagnetError::SaltTooLong);
        }
        Ok(Self {
            public_key,
            display_name: None,
            trackers: Vec::new(),
            salt,
        })
    }

    /// Returns the decoded salt. BEP 44 treats an explicit empty salt like an omitted salt.
    #[must_use]
    pub fn salt(&self) -> Option<&[u8]> {
        self.salt.as_deref()
    }

    /// Parses a [BEP 46](https://www.bittorrent.org/beps/bep_0046.html) magnet URI.
    ///
    /// BEP 46 uses the `xs` public-key source in place of `xt`. A link containing both
    /// is rejected, since the two parameters identify torrents by different means.
    /// Retains the first display name and up to 256 trackers within the decoded and
    /// serialised URL byte limits (see [`MagnetLimits::max_trackers`]).
    pub fn parse(uri: &str) -> Result<Self, MutableMagnetError> {
        Self::parse_with_limits(uri, MagnetLimits::default())
    }

    /// Parses with custom URI length and tracker retention limits.
    /// Parameters other than `xs`, `s`, `xt`, `dn` and `tr` are ignored.
    pub fn parse_with_limits(uri: &str, limits: MagnetLimits) -> Result<Self, MutableMagnetError> {
        let query = magnet_query(uri, limits.max_uri_len)?;
        let mut public_key = None;
        let mut salt = None;
        let mut has_exact_topic = false;
        let mut display_name = None;
        let mut trackers = Vec::new();
        for (key, raw_value) in parameters(query) {
            let key = decode_parameter(key)?;
            let value = decode_parameter(raw_value.unwrap_or_default())?;
            match key.as_str() {
                "xs" => {
                    if let Some(hex) = strip_urn(&value, PUBLIC_KEY_URN) {
                        if public_key.is_some() {
                            return Err(MutableMagnetError::Duplicate("xs"));
                        }
                        public_key =
                            Some(hex_to_bytes(hex).ok_or(MutableMagnetError::BadPublicKey)?);
                    }
                }
                "s" => {
                    if salt.is_some() {
                        return Err(MutableMagnetError::Duplicate("s"));
                    }
                    if raw_value.is_none() {
                        return Err(MutableMagnetError::BadSalt);
                    }
                    salt = Some(decode_salt(&value)?);
                }
                "xt" => has_exact_topic = true,
                "dn" => {
                    display_name.get_or_insert(value);
                }
                "tr" if tracker_url_fits(&value) => {
                    push_capped(&mut trackers, value, limits.max_trackers);
                }
                _ => {}
            }
        }
        let public_key = public_key.ok_or(MutableMagnetError::NoPublicKey)?;
        if has_exact_topic {
            return Err(MutableMagnetError::ExactTopic);
        }
        Ok(Self {
            public_key,
            display_name,
            trackers,
            salt,
        })
    }

    /// Serialises back to a magnet URI with lowercase hex and percent-encoded text.
    /// Percent-encoding can expand text beyond the input length limit used by [`Self::parse`].
    #[must_use]
    pub fn to_uri(&self) -> String {
        let mut uri = format!("magnet:?xs={PUBLIC_KEY_URN}{}", Id32(self.public_key));
        if let Some(salt) = &self.salt {
            uri.push_str("&s=");
            for byte in salt {
                let _ = write!(uri, "{byte:02x}");
            }
        }
        if let Some(name) = &self.display_name {
            append_parameter(&mut uri, "dn", name);
        }
        for tracker in &self.trackers {
            append_parameter(&mut uri, "tr", tracker);
        }
        uri
    }
}

fn decode_parameter(raw: &str) -> Result<String, MutableMagnetError> {
    String::from_utf8(percent_decode_bytes(raw)?).map_err(|_| MutableMagnetError::Utf8)
}

fn decode_salt(hex: &str) -> Result<Vec<u8>, MutableMagnetError> {
    if hex.len() > 2 * MAX_MAGNET_SALT_BYTES {
        return Err(MutableMagnetError::SaltTooLong);
    }
    let (pairs, remainder) = hex.as_bytes().as_chunks::<2>();
    if !remainder.is_empty() {
        return Err(MutableMagnetError::BadSalt);
    }
    pairs
        .iter()
        .map(|&pair| hex_pair(pair).ok_or(MutableMagnetError::BadSalt))
        .collect()
}
