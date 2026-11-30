#![no_main]

use libfuzzer_sys::fuzz_target;
use nt_bencode::{Decoder, decode, decode_prefix};

fuzz_target!(|data: &[u8]| {
    let decoder = Decoder::default();
    let strict = decoder.decode_strict(data);
    if let Ok((value, rest)) = decode_prefix(data) {
        let prefix = &data[..data.len() - rest.len()];
        assert_eq!(
            decode(prefix).expect("complete prefix").to_owned_value(),
            value.to_owned_value()
        );
    }
    if let Ok(v) = decode(data) {
        // Anything we accept must survive an owned round trip.
        let owned = v.to_owned_value();
        let re = owned.to_bytes();
        assert_eq!(strict.is_ok(), data == re);
        let v2 = decoder
            .decode_strict(&re)
            .expect("re-encoded value must decode in strict mode");
        assert_eq!(v2.to_owned_value(), owned);
    } else {
        assert!(strict.is_err());
    }
});
