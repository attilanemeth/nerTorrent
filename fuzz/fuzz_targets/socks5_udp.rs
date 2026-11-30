#![no_main]

use libfuzzer_sys::fuzz_target;
use nt_net::socks5::codec::{decode_udp_datagram, encode_udp_datagram};

fuzz_target!(|data: &[u8]| {
    // Relay-supplied datagram: must never panic, and any accepted header must
    // re-encode to the same bytes (FRAG = 0, RSV = 0, canonical form).
    if let Ok((target, payload)) = decode_udp_datagram(data) {
        assert!(payload.len() <= data.len());
        assert!(std::ptr::eq(
            payload.as_ptr_range().end,
            data.as_ptr_range().end
        ));
        let mut encoded = Vec::new();
        encode_udp_datagram(&target, payload, &mut encoded);
        assert_eq!(encoded, data);
    }
});
