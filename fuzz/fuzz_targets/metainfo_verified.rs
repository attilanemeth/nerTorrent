#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;
use nt_core::{Id20, Id32, InfoHash};
use nt_metainfo::{Metainfo, MetainfoError};

fuzz_target!(|data: &[u8]| {
    let expected = Metainfo::from_info_bytes(data).ok();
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
        let actual = Metainfo::from_verified_info_bytes(data, candidate);
        if let Some(meta) = matching {
            // Distinct fixture digests verify that this entry point retains caller-supplied hashes.
            let verified = actual.expect("matching hash variant must parse");
            assert_eq!(verified.info_hash, candidate);
            assert_eq!(verified.raw_info(), meta.raw_info());
            assert_eq!(verified.num_pieces(), meta.num_pieces());
        } else if expected.is_some() {
            assert!(matches!(actual, Err(MetainfoError::InfoHashVersion)));
        } else {
            assert!(actual.is_err());
        }
    }
});
