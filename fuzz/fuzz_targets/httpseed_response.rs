#![no_main]
#![forbid(unsafe_code)]

use std::time::Duration;

use libfuzzer_sys::fuzz_target;
use nt_webseed::httpseed::{Outcome, validate_response};
use nt_webseed::response::ResponseError;

fuzz_target!(|data: &[u8]| {
    if let Ok(Outcome::RetryAfter(delay)) = validate_response(503, 1, data, 1024) {
        assert!((Duration::from_secs(1)..=Duration::from_secs(3600)).contains(&delay));
        assert!((1..=20).contains(&data.len()));
        assert!(data.iter().all(u8::is_ascii_digit));
    }
    let Some((head, body)) = data.split_first_chunk::<4>() else {
        return;
    };
    let expected_len = u32::from(head[0]);
    let limit = u64::from(head[1]);
    let status = u16::from_le_bytes([head[2], head[3]]);
    let length = body.len() as u64;
    let expected = u64::from(expected_len);
    let data_result = if length.max(expected) > limit {
        Err(ResponseError::BodyTooLarge)
    } else if length != expected {
        Err(ResponseError::WrongLength {
            expected,
            actual: length,
        })
    } else {
        Ok(Outcome::Data(body))
    };
    assert_eq!(
        validate_response(200, expected_len, body, limit),
        data_result
    );

    if length > limit.min(20) {
        assert_eq!(
            validate_response(503, expected_len, body, limit),
            Err(ResponseError::BodyTooLarge)
        );
    }
    if !matches!(status, 200 | 503) {
        assert_eq!(
            validate_response(status, expected_len, body, limit),
            Err(ResponseError::Status(status))
        );
    }
});
