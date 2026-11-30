use std::error::Error;

use ring::signature::{Ed25519KeyPair, KeyPair};

use super::*;

const VALUE: &[u8] = b"12:Hello World!";
type TestResult = Result<(), Box<dyn Error>>;

fn hex<const N: usize>(literal: &str) -> Result<[u8; N], Box<dyn Error>> {
    if literal.len() != 2 * N {
        return Err("invalid hex vector length".into());
    }
    let mut output = [0; N];
    for (i, byte) in output.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&literal[2 * i..2 * i + 2], 16)?;
    }
    Ok(output)
}

pub(crate) fn signed_item(seq: i64, salt: &[u8], value: &[u8]) -> Result<Item, Box<dyn Error>> {
    let signer = Ed25519KeyPair::from_seed_unchecked(&[48; 32])
        .map_err(|_| "could not construct test signer")?;
    let signature = signer.sign(&signing_buffer(salt, seq, value)?);
    Ok(Item::Mutable(MutableItem {
        key: signer.public_key().as_ref().try_into()?,
        signature: signature.as_ref().try_into()?,
        salt: salt.to_vec(),
        seq,
        value: value.to_vec(),
    }))
}

#[test]
fn verifies_bep44_mutable_vectors() -> TestResult {
    let key = hex("77ff84905a91936367c01360803104f92432fcd904a43511876df5cdf3e7e548")?;
    for (salt, buffer, target, signature) in [
        (
            &b""[..],
            &b"3:seqi1e1:v12:Hello World!"[..],
            "4a533d47ec9c7d95b1ad75f576cffc641853b750",
            concat!(
                "305ac8aeb6c9c151fa120f120ea2cfb923564e11552d06a5d856091e5e853cff",
                "1260d3f39e4999684aa92eb73ffd136e6f4f3ecbfda0ce53a1608ecd7ae21f01"
            ),
        ),
        (
            &b"foobar"[..],
            &b"4:salt6:foobar3:seqi1e1:v12:Hello World!"[..],
            "411eba73b6f087ca51a3795d9c8c938d365e32c1",
            concat!(
                "6834284b6b24c3204eb2fea824d82f88883a3d95e8b4a21b8c0ded553d17d17d",
                "df9a8a7104b1258f30bed3787e6cb896fca78c58f8e03b5f18f14951a87d9a08"
            ),
        ),
    ] {
        let signature = hex(signature)?;
        assert_eq!(signing_buffer(salt, 1, VALUE)?, buffer);
        assert_eq!(mutable_target(&key, salt), NodeId(hex(target)?));
        assert_eq!(verify(&key, &signature, salt, 1, VALUE), Ok(()));
        assert_eq!(
            verify(&key, &signature, salt, 2, VALUE),
            Err(ItemError::InvalidSignature)
        );
    }
    Ok(())
}

#[test]
fn hashes_bep44_immutable_vector() -> TestResult {
    assert_eq!(
        immutable_target(VALUE),
        NodeId(hex("e5f96f6f38320f0f33959cb4d3d656452117aadb")?)
    );
    Ok(())
}

#[test]
fn validates_bounds_and_canonical_bencode() -> TestResult {
    let mut value = b"996:".to_vec();
    value.extend([b'x'; 996]);
    assert!(signing_buffer(&[1; 64], i64::MAX, &value).is_ok());
    assert_eq!(
        signing_buffer(&[1; 65], 0, &value),
        Err(ItemError::SaltTooLarge)
    );
    assert_eq!(
        signing_buffer(&[], -1, &value),
        Err(ItemError::InvalidSequence)
    );
    value.push(b'x');
    assert_eq!(
        signing_buffer(&[], 0, &value),
        Err(ItemError::ValueTooLarge)
    );
    for invalid in [b"ld1:zi0e1:ai0eee".as_slice(), b"01:x", b"i01e", b"i1ei2e"] {
        assert_eq!(
            signing_buffer(&[], 0, invalid),
            Err(ItemError::InvalidValue)
        );
    }
    assert_eq!(
        signing_buffer(b"\0", 0, b"d1:ai1ee")?,
        b"4:salt1:\x003:seqi0e1:vd1:ai1ee"
    );
    Ok(())
}

#[test]
fn rejects_a_small_order_public_key() {
    let mut identity = [0; 32];
    identity[0] = 1;
    assert_eq!(
        verify(&identity, &[0; 64], &[], 0, VALUE),
        Err(ItemError::InvalidSignature)
    );
    assert!(!key::valid_public_key(&identity));
    identity[31] |= 0x80;
    assert!(!key::valid_public_key(&identity));
}
