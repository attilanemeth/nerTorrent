#![no_main]
#![forbid(unsafe_code)]

use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use nt_core::{Id20, Id32, InfoHash, PieceIndex};
use nt_metainfo::{Metainfo, MetainfoError};

fn check_v1_piece_hashes(meta: &Metainfo, buffer: &[u8]) {
    let decoded = nt_bencode::decode(buffer).expect("accepted info must decode");
    let info = decoded.as_dict().expect("info dictionary");
    let pieces = info.get_bytes(b"pieces");
    let view = meta.piece_hashes_v1().map(|hashes| hashes.as_flattened());
    assert_eq!(view, pieces);

    let (hashes, tail) = pieces.unwrap_or_default().as_chunks::<{ Id20::LEN }>();
    assert!(tail.is_empty());
    let count = u32::try_from(hashes.len()).expect("validated piece count");
    if let Some(last) = hashes.last() {
        assert_eq!(meta.piece_hash_v1(PieceIndex(count - 1)), Some(last));
    }
    assert_eq!(meta.piece_hash_v1(PieceIndex(count)), None);
}

fuzz_target!(|data: &[u8]| {
    let expected = Metainfo::from_info_bytes(data).ok();
    let buffer = Bytes::copy_from_slice(data);
    let v1 = Id20([1; 20]);
    let v2 = Id32([2; 32]);
    for candidate in [
        InfoHash::V1(v1),
        InfoHash::V2(v2),
        InfoHash::Hybrid { v1, v2 },
    ] {
        let matching = expected.as_ref().filter(|meta| {
            meta.info_hash.v1().is_some() == candidate.v1().is_some()
                && meta.info_hash.v2().is_some() == candidate.v2().is_some()
        });
        let actual = Metainfo::from_verified_info_buffer(&buffer, candidate);
        if let Some(meta) = matching {
            // Distinct fixture digests verify that this entry point retains caller-supplied hashes.
            let verified = actual.expect("matching hash variant must parse");
            assert_eq!(verified.info_hash, candidate);
            assert_eq!(verified.raw_info(), meta.raw_info());
            assert_eq!(verified.raw_info().as_ptr(), buffer.as_ptr());
            check_v1_piece_hashes(&verified, &buffer);
            assert_eq!(verified.num_pieces(), meta.num_pieces());
        } else if expected.is_some() {
            assert!(matches!(actual, Err(MetainfoError::InfoHashVersion)));
        } else {
            assert!(actual.is_err());
        }
    }
});
