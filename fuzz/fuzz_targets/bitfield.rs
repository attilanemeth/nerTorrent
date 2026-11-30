#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;
use nt_core::Bitfield;

fuzz_target!(|data: &[u8]| {
    let Some((length, bytes)) = data.split_first_chunk::<4>() else {
        return;
    };
    let len = u32::from_be_bytes(*length);
    if let Some(field) = Bitfield::from_bytes(bytes, len) {
        assert_eq!(field.len(), len);
        assert_eq!(field.as_bytes(), bytes);
        assert_eq!(
            Bitfield::from_bytes(field.as_bytes(), field.len()),
            Some(field)
        );
    }
});
