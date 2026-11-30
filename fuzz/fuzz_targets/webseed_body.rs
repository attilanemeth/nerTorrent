#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;
use nt_webseed::planner::FileRange;
use nt_webseed::response::{self, ResponseHead, validate_head};

// Exercise the buffer shared by the BEP 17 and BEP 19 fetchers without HTTP I/O.
#[path = "../../crates/nt-webseed/src/fetch/body.rs"]
mod body;

fuzz_target!(|data: &[u8]| {
    // The first two bytes encode the expected length and fragment size, each minus one.
    let Some(([length, fragment_size], payload)) = data.split_first_chunk::<2>() else {
        return;
    };
    let expected_len = u32::from(*length) + 1;
    let fragment_size = usize::from(*fragment_size) + 1;
    let range = FileRange::new(0, expected_len, u64::from(expected_len)).unwrap();
    let head = ResponseHead {
        status: 200,
        content_range: None,
        content_length: None,
        content_encoding: None,
    };
    let validator = validate_head(range, head, 1024).unwrap();
    let mut buffer = body::BodyBuffer::new(expected_len, validator);
    let result = payload
        .chunks(fragment_size)
        .try_for_each(|chunk| buffer.push(chunk))
        .and_then(|()| buffer.finish());
    assert_eq!(result.is_ok(), payload.len() == expected_len as usize);
    if let Ok(bytes) = result {
        assert_eq!(&bytes[..], payload);
    }
});
