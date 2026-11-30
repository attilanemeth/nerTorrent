use bytes::Bytes;
use nt_core::{Id20, Id32};
use sha1::Digest;

/// Hash algorithm selector.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum HashAlgo {
    /// SHA-1 (BitTorrent v1 pieces).
    Sha1,
    /// SHA-256 (BitTorrent v2 merkle leaves and nodes).
    Sha256,
}

/// Result of a hash computation.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum HashOutput {
    /// 20-byte SHA-1 digest.
    Sha1(Id20),
    /// 32-byte SHA-256 digest.
    Sha256(Id32),
}

impl HashOutput {
    /// The digest bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Sha1(h) => h.as_bytes(),
            Self::Sha256(h) => h.as_bytes(),
        }
    }

    /// The SHA-1 digest, if this is one.
    #[must_use]
    pub const fn sha1(&self) -> Option<Id20> {
        match self {
            Self::Sha1(h) => Some(*h),
            Self::Sha256(_) => None,
        }
    }

    /// The SHA-256 digest, if this is one.
    #[must_use]
    pub const fn sha256(&self) -> Option<Id32> {
        match self {
            Self::Sha256(h) => Some(*h),
            Self::Sha1(_) => None,
        }
    }
}

/// A hashing backend. RustCrypto is the default; ring / aws-lc can be added behind features.
pub trait Hasher: Send + Sync {
    /// Hashes the concatenation of `chunks` without concatenating them.
    fn hash_chunks(&self, algo: HashAlgo, chunks: &[Bytes]) -> HashOutput;

    /// Hashes one contiguous buffer.
    fn hash(&self, algo: HashAlgo, data: &[u8]) -> HashOutput;
}

/// The default pure-Rust backend (`sha1` + `sha2` crates).
#[derive(Clone, Copy, Default, Debug)]
pub struct RustCryptoHasher;

impl Hasher for RustCryptoHasher {
    fn hash_chunks(&self, algo: HashAlgo, chunks: &[Bytes]) -> HashOutput {
        match algo {
            HashAlgo::Sha1 => HashOutput::Sha1(sha1_chunks(chunks)),
            HashAlgo::Sha256 => HashOutput::Sha256(sha256_chunks(chunks)),
        }
    }

    fn hash(&self, algo: HashAlgo, data: &[u8]) -> HashOutput {
        match algo {
            HashAlgo::Sha1 => HashOutput::Sha1(sha1(data)),
            HashAlgo::Sha256 => HashOutput::Sha256(sha256(data)),
        }
    }
}

/// SHA-1 of a buffer.
#[must_use]
pub fn sha1(data: &[u8]) -> Id20 {
    let mut h = sha1::Sha1::new();
    h.update(data);
    Id20(h.finalize().into())
}

/// SHA-1 of the concatenation of `chunks` (e.g. the blocks of a piece), without copying.
#[must_use]
pub fn sha1_chunks(chunks: &[Bytes]) -> Id20 {
    let mut h = sha1::Sha1::new();
    for c in chunks {
        h.update(c);
    }
    Id20(h.finalize().into())
}

/// SHA-256 of a buffer.
#[must_use]
pub fn sha256(data: &[u8]) -> Id32 {
    let mut h = sha2::Sha256::new();
    h.update(data);
    Id32(h.finalize().into())
}

/// SHA-256 of the concatenation of `chunks`, without copying.
#[must_use]
pub fn sha256_chunks(chunks: &[Bytes]) -> Id32 {
    let mut h = sha2::Sha256::new();
    for c in chunks {
        h.update(c);
    }
    Id32(h.finalize().into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha1_vectors() {
        assert_eq!(
            sha1(b"").to_hex(),
            "da39a3ee5e6b4b0d3255bfef95601890afd80709"
        );
        assert_eq!(
            sha1(b"abc").to_hex(),
            "a9993e364706816aba3e25717850c26c9cd0d89d"
        );
    }

    #[test]
    fn sha256_vectors() {
        assert_eq!(
            sha256(b"").to_hex(),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256(b"abc").to_hex(),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn chunks_equal_concat() {
        let chunks = vec![
            Bytes::from_static(b"a"),
            Bytes::new(),
            Bytes::from_static(b"bc"),
        ];
        assert_eq!(sha1_chunks(&chunks), sha1(b"abc"));
        assert_eq!(sha256_chunks(&chunks), sha256(b"abc"));
        let h = RustCryptoHasher;
        assert_eq!(
            h.hash_chunks(HashAlgo::Sha1, &chunks),
            HashOutput::Sha1(sha1(b"abc"))
        );
        assert_eq!(
            h.hash(HashAlgo::Sha256, b"abc"),
            HashOutput::Sha256(sha256(b"abc"))
        );
    }
}
