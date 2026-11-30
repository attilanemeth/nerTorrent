use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};

use nt_core::PeerId;

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// Non-cryptographic random `u64` (std's randomly keyed SipHash over a counter and the time).
/// Good enough for peer ids, tracker keys and shuffling; nothing security-relevant uses it.
pub(crate) fn random_u64() -> u64 {
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u64(COUNTER.fetch_add(1, Ordering::Relaxed));
    if let Ok(d) = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        h.write_u128(d.as_nanos());
    }
    h.finish()
}

/// A fresh Azureus-style peer id: `-NT0001-` followed by 12 random alphanumerics.
#[must_use]
pub fn generate_peer_id() -> PeerId {
    const ALPHABET: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    let mut id = [0u8; 20];
    id[..8].copy_from_slice(b"-NT0001-");
    for b in &mut id[8..] {
        *b = ALPHABET[(random_u64() % ALPHABET.len() as u64) as usize];
    }
    PeerId::from(id)
}

/// In-place Fisher–Yates shuffle.
pub(crate) fn shuffle<T>(v: &mut [T]) {
    for i in (1..v.len()).rev() {
        let j = (random_u64() % (i as u64 + 1)) as usize;
        v.swap(i, j);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peer_id_shape() {
        let a = generate_peer_id();
        let b = generate_peer_id();
        assert_eq!(&a.0[..8], b"-NT0001-");
        assert!(a.0[8..].iter().all(u8::is_ascii_alphanumeric));
        assert_ne!(a, b);
    }
}
