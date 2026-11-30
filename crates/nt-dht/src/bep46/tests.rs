use nt_bencode::{Decoder, encode_bytes};
use proptest::prelude::*;

use super::*;

proptest! {
    #[test]
    fn codec_round_trips_canonical_v1_and_v2(v1: [u8; 20], v2: [u8; 32]) {
        for (hash, raw) in [(TorrentInfoHash::V1(v1), &v1[..]), (TorrentInfoHash::V2(v2), &v2[..])] {
            let mut expected = b"d2:ih".to_vec();
            encode_bytes(&mut expected, raw);
            expected.push(b'e');
            let encoded = encode_ih(hash);
            prop_assert_eq!(&encoded, &expected);
            prop_assert!(Decoder::default().decode_strict(&encoded).is_ok());
            prop_assert_eq!(decode_ih(&encoded), Ok(hash));
        }
    }
}

#[test]
fn codec_rejects_malformed_and_unexpected_values() {
    let raw = b"01234567890123456789";
    let valid = encode_ih(TorrentInfoHash::V1(*raw));
    for value in [
        b"".as_slice(),
        b"de",
        b"20:01234567890123456789",
        b"d2:ihi20ee",
        b"d2:ihli20eee",
        b"d2:ih19:0123456789012345678e",
        b"d2:ih20:0123456789012345678e",
        b"d2:ih32:01234567890123456789e",
        b"d2:ih020:01234567890123456789e",
        b"d02:ih20:01234567890123456789e",
        b"d2:xx20:01234567890123456789e",
        b"d2:ih20:012345678901234567892:ih20:01234567890123456789e",
        b"d2:ih20:012345678901234567892:xxi1ee",
        &valid[..valid.len() - 1],
        &[valid.as_slice(), b"junk"].concat(),
        &[b'd'; item::MAX_VALUE_BYTES + 1],
    ] {
        assert_eq!(decode_ih(value), Err(ItemError::InvalidValue), "{value:?}");
    }
}

#[test]
fn signs_publishable_items_and_checks_bep44_limits() {
    let signer = Ed25519KeyPair::from_seed_unchecked(&[55; 32]).expect("test signer");
    let hash = TorrentInfoHash::V2([9; 32]);
    let salt = [0xff; item::MAX_SALT_BYTES];
    for (salt, seq) in [(&[][..], 0), (&salt[..], i64::MAX)] {
        let item = sign_item(hash, seq, salt, &signer).expect("valid item");
        assert_eq!(item.validate(), Ok(()));
        assert_eq!(item.sequence(), Some(seq));
        assert_eq!(decode_ih(item.value()), Ok(hash));
    }
    assert_eq!(
        sign_item(hash, -1, &salt, &signer),
        Err(ItemError::InvalidSequence)
    );
    assert_eq!(
        sign_item(hash, 0, &[0; item::MAX_SALT_BYTES + 1], &signer),
        Err(ItemError::SaltTooLarge)
    );
}

#[test]
fn history_preserves_sequence_when_full_and_can_release_an_idle_target() {
    let now = Instant::now();
    let mut history = ResolveHistory::default();
    let target = |i: usize| {
        let mut bytes = [0; 20];
        bytes[..size_of::<usize>()].copy_from_slice(&i.to_be_bytes());
        NodeId(bytes)
    };
    for i in 0..MAX_MUTABLE_TARGETS {
        let target = target(i);
        assert_eq!(history.sequence_for_start(target), Ok(None));
        history.started(target, None, now);
        assert!(!history.forget(target));
        let update = MutableUpdate {
            target,
            info_hash: TorrentInfoHash::V1([4; 20]),
            seq: 0,
        };
        assert_eq!(
            history.finished(&ResolveResult {
                target,
                update: Some(update)
            }),
            Some(update)
        );
    }
    assert_eq!(
        history.sequence_for_start(target(MAX_MUTABLE_TARGETS)),
        Err(StartError::Busy)
    );
    assert_eq!(history.sequence_for_start(target(0)), Ok(Some(0)));
    assert!(history.forget(target(0)));
    assert_eq!(
        history.sequence_for_start(target(MAX_MUTABLE_TARGETS)),
        Ok(None)
    );
}
