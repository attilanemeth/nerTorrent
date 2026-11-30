use std::{fmt, sync::LazyLock};

use nt_core::Id20;
use num_bigint::BigUint;
use sha1::{Digest, Sha1};

use super::{MseError, PUBLIC_KEY_LEN};

const PRIME_BYTES: &[u8; PUBLIC_KEY_LEN] = b"\
    \xff\xff\xff\xff\xff\xff\xff\xff\xc9\x0f\xda\xa2\x21\x68\xc2\x34\
    \xc4\xc6\x62\x8b\x80\xdc\x1c\xd1\x29\x02\x4e\x08\x8a\x67\xcc\x74\
    \x02\x0b\xbe\xa6\x3b\x13\x9b\x22\x51\x4a\x08\x79\x8e\x34\x04\xdd\
    \xef\x95\x19\xb3\xcd\x3a\x43\x1b\x30\x2b\x0a\x6d\xf2\x5f\x14\x37\
    \x4f\xe1\x35\x6d\x6d\x51\xc2\x45\xe4\x85\xb5\x76\x62\x5e\x7e\xc6\
    \xf4\x4c\x42\xe9\xa6\x3a\x36\x21\x00\x00\x00\x00\x00\x09\x05\x63";

static PRIME: LazyLock<BigUint> = LazyLock::new(|| BigUint::from_bytes_be(PRIME_BYTES));
static MAX_PUBLIC_KEY: LazyLock<BigUint> = LazyLock::new(|| &*PRIME - 2u8);

pub(super) fn check_private_key(private: &[u8; 20]) -> Result<(), MseError> {
    if *private == [0; 20] {
        return Err(MseError::InvalidPrivateKey);
    }
    Ok(())
}

pub(super) fn public_key(private: &BigUint) -> [u8; PUBLIC_KEY_LEN] {
    modpow(&BigUint::from(2u8), private)
}

pub(super) fn shared_secret(
    private: &BigUint,
    peer: &[u8; PUBLIC_KEY_LEN],
) -> Result<[u8; PUBLIC_KEY_LEN], MseError> {
    let peer = BigUint::from_bytes_be(peer);
    if peer.bits() < 2 || peer > *MAX_PUBLIC_KEY {
        return Err(MseError::InvalidPublicKey);
    }
    Ok(modpow(&peer, private))
}

fn modpow(base: &BigUint, private: &BigUint) -> [u8; PUBLIC_KEY_LEN] {
    let bytes = base.modpow(private, &PRIME).to_bytes_be();
    // The residue is strictly smaller than the 96-byte modulus.
    let mut padded = [0; PUBLIC_KEY_LEN];
    padded[PUBLIC_KEY_LEN - bytes.len()..].copy_from_slice(&bytes);
    padded
}

fn sha1(parts: &[&[u8]]) -> [u8; Id20::LEN] {
    let mut hash = Sha1::new();
    for part in parts {
        hash.update(part);
    }
    hash.finalize().into()
}

pub(super) fn req1(secret: &[u8; PUBLIC_KEY_LEN]) -> [u8; Id20::LEN] {
    sha1(&[b"req1", secret])
}

/// Hashes an info hash for lookup by the responder (`SHA1("req2" || info_hash)`).
#[must_use]
pub fn skey_digest(info_hash: Id20) -> Id20 {
    Id20(sha1(&[b"req2", info_hash.as_ref()]))
}

pub(super) fn xor_req3(digest: Id20, secret: &[u8; PUBLIC_KEY_LEN]) -> Id20 {
    let mut result = digest;
    for (byte, mask) in result.0.iter_mut().zip(sha1(&[b"req3", secret])) {
        *byte ^= mask;
    }
    result
}

/// The independent outgoing and incoming RC4 streams after negotiation.
#[derive(Debug)]
pub struct Rc4Pair {
    /// Apply to plaintext before sending it.
    pub encrypt: Cipher,
    /// Apply once to each received ciphertext byte, in wire order.
    pub decrypt: Cipher,
}

impl Rc4Pair {
    pub(super) fn for_initiator(secret: &[u8; PUBLIC_KEY_LEN], info_hash: Id20) -> Self {
        let (key_a, key_b) = stream_keys(secret, info_hash);
        Self {
            encrypt: Cipher::with_drop(&key_a),
            decrypt: Cipher::with_drop(&key_b),
        }
    }

    pub(super) fn for_responder(secret: &[u8; PUBLIC_KEY_LEN], info_hash: Id20) -> Self {
        let (key_a, key_b) = stream_keys(secret, info_hash);
        Self {
            encrypt: Cipher::with_drop(&key_b),
            decrypt: Cipher::with_drop(&key_a),
        }
    }
}

fn stream_keys(
    secret: &[u8; PUBLIC_KEY_LEN],
    info_hash: Id20,
) -> ([u8; Id20::LEN], [u8; Id20::LEN]) {
    let key_a = sha1(&[b"keyA", secret, info_hash.as_ref()]);
    let key_b = sha1(&[b"keyB", secret, info_hash.as_ref()]);
    (key_a, key_b)
}

/// Stateful RC4 keystream for one direction of an MSE connection.
pub struct Cipher {
    permutation: [u8; 256],
    i: u8,
    j: u8,
}

impl fmt::Debug for Cipher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Cipher").finish_non_exhaustive()
    }
}

impl Cipher {
    // All internal callers use nonempty SHA-1 keys or nonempty RFC test keys.
    fn new(key: &[u8]) -> Self {
        let mut permutation = std::array::from_fn(|i| i as u8);
        let mut j = 0u8;
        for (i, byte) in key.iter().cycle().take(256).enumerate() {
            j = j.wrapping_add(permutation[i]).wrapping_add(*byte);
            permutation.swap(i, usize::from(j));
        }
        Self {
            permutation,
            i: 0,
            j: 0,
        }
    }

    pub(super) fn with_drop(key: &[u8]) -> Self {
        let mut cipher = Self::new(key);
        for _ in 0..1024 {
            cipher.next_byte();
        }
        cipher
    }

    #[inline]
    fn next_byte(&mut self) -> u8 {
        self.i = self.i.wrapping_add(1);
        let i = usize::from(self.i);
        let si = self.permutation[i];
        self.j = self.j.wrapping_add(si);
        let j = usize::from(self.j);
        let sj = self.permutation[j];
        self.permutation[i] = sj;
        self.permutation[j] = si;
        // The sum is invariant under the swap. The lookup uses the updated permutation.
        self.permutation[usize::from(si.wrapping_add(sj))]
    }

    /// Encrypts or decrypts the bytes in place, advancing this direction's keystream.
    pub fn apply(&mut self, data: &mut [u8]) {
        // Fixed-size blocks let the compiler unroll the loop while keeping the XOR in place.
        let (blocks, tail) = data.as_chunks_mut::<16>();
        for block in blocks {
            for byte in block {
                *byte ^= self.next_byte();
            }
        }
        for byte in tail {
            *byte ^= self.next_byte();
        }
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn apply_bytewise(cipher: &mut Cipher, data: &mut [u8]) {
        for byte in data {
            cipher.i = cipher.i.wrapping_add(1);
            let i = usize::from(cipher.i);
            cipher.j = cipher.j.wrapping_add(cipher.permutation[i]);
            let j = usize::from(cipher.j);
            cipher.permutation.swap(i, j);
            let index = cipher.permutation[i].wrapping_add(cipher.permutation[j]);
            *byte ^= cipher.permutation[usize::from(index)];
        }
    }

    proptest! {
        #[test]
        fn rc4_matches_bytewise_across_splits(
            key in prop::collection::vec(any::<u8>(), 1..=256),
            (mut data, a, b) in prop_oneof![0usize..=32, 33usize..=32 * 1024]
                .prop_flat_map(|len| (prop::collection::vec(any::<u8>(), len), 0..=len, 0..=len)),
            drop_prefix in any::<bool>(),
        ) {
            let mut reference = Cipher::new(&key);
            let mut cipher = if drop_prefix {
                apply_bytewise(&mut reference, &mut [0; 1024]);
                Cipher::with_drop(&key)
            } else {
                Cipher::new(&key)
            };
            let mut expected = data.clone();
            apply_bytewise(&mut reference, &mut expected);

            let [first, second] = [a.min(b), a.max(b)];
            cipher.apply(&mut data[..first]);
            cipher.apply(&mut data[first..second]);
            cipher.apply(&mut data[second..]);
            cipher.apply(&mut []);
            prop_assert_eq!(data, expected);

            let mut continuation = [0; 32];
            let mut expected = continuation;
            cipher.apply(&mut continuation);
            apply_bytewise(&mut reference, &mut expected);
            prop_assert_eq!(continuation, expected);
        }
    }

    #[test]
    fn rc4_rfc6229_at_zero_and_after_drop() {
        let key = [1, 2, 3, 4, 5];
        let mut stream = [0; 16];
        Cipher::new(&key).apply(&mut stream);
        assert_eq!(
            stream,
            *b"\xb2\x39\x63\x05\xf0\x3d\xc0\x27\xcc\xc3\x52\x4a\x0a\x11\x18\xa8"
        );
        stream.fill(0);
        let mut cipher = Cipher::with_drop(&key);
        cipher.apply(&mut stream[..7]);
        cipher.apply(&mut stream[7..]);
        assert_eq!(
            stream,
            *b"\x30\xab\xbc\xc7\xc2\x0b\x01\x60\x9f\x23\xee\x2d\x5f\x6b\xb7\xdf"
        );
    }

    #[test]
    fn dh_key_agreement_and_padding() -> Result<(), MseError> {
        let alice = BigUint::from_bytes_be(&[0x13; 20]);
        let bob = BigUint::from_bytes_be(&[0x42; 20]);
        let secret = shared_secret(&alice, &public_key(&bob))?;
        assert_eq!(secret, shared_secret(&bob, &public_key(&alice))?);
        // Independent fixed vector from Python's modular pow using the MSE prime.
        assert_eq!(
            secret,
            *b"\
            \x47\x12\xf9\x74\xb8\x76\x97\x04\x73\x3b\x08\x4f\x00\xa4\xa6\x96\
            \x3c\x22\xc9\xc3\x26\x07\x7b\x6a\xed\x43\x4c\x96\xc5\x17\x26\xce\
            \xc6\x42\xeb\x96\xb3\x3e\x56\x09\xc6\x31\x42\xb8\x0a\xd7\xb9\xc1\
            \xb3\xdd\xdf\x13\x3f\x67\x30\xb7\xd5\x25\x80\xa7\xfb\xac\x1e\x37\
            \xd3\x45\x90\x8e\xe6\x8a\x34\x9e\x4c\xaa\xba\xc7\x20\x93\xfc\xa1\
            \x65\xa9\xbb\x3a\x8e\x49\x63\x1e\x4a\x4c\xc0\x23\xfd\x76\xfd\x81"
        );
        let mut key = [0; PUBLIC_KEY_LEN];
        key[PUBLIC_KEY_LEN - 1] = 8;
        assert_eq!(public_key(&BigUint::from(3u8)), key);
        Ok(())
    }

    #[test]
    fn rejects_degenerate_public_keys() {
        let exponent = BigUint::from(5u8);
        let mut one = [0; PUBLIC_KEY_LEN];
        one[PUBLIC_KEY_LEN - 1] = 1;
        let mut p_minus_one = *PRIME_BYTES;
        p_minus_one[PUBLIC_KEY_LEN - 1] -= 1;
        for bad in [
            [0; PUBLIC_KEY_LEN],
            one,
            p_minus_one,
            *PRIME_BYTES,
            [255; PUBLIC_KEY_LEN],
        ] {
            assert_eq!(
                shared_secret(&exponent, &bad),
                Err(MseError::InvalidPublicKey)
            );
        }
    }

    #[test]
    fn request_hashes_and_stream_keys() {
        let secret = [0x42; PUBLIC_KEY_LEN];
        let info_hash = Id20([0x41; Id20::LEN]);
        let digest = skey_digest(info_hash);
        assert_eq!(
            Id20(req1(&secret)).to_hex(),
            "4f8690f4e198c23c1224a3ff2b5224f39374c34a"
        );
        assert_eq!(digest.to_hex(), "0e5d6e55ef78080cd2808cbad62c8494bed1e6e0");
        assert_eq!(
            xor_req3(Id20::default(), &secret).to_hex(),
            "7fb61bcc4cb46245d55937fad0dd882b08d1c890"
        );
        assert_eq!(xor_req3(xor_req3(digest, &secret), &secret), digest);
        let (key_a, key_b) = stream_keys(&secret, info_hash);
        assert_eq!(
            Id20(key_a).to_hex(),
            "2459d881de6c4d9bdaf67261fd8d9e06dc47c2f7"
        );
        assert_eq!(
            Id20(key_b).to_hex(),
            "386268b7cc33284e3bd9c7f680c32591b1370348"
        );
    }
}
