#![no_main]
#![forbid(unsafe_code)]

use std::time::{Duration, UNIX_EPOCH};

use libfuzzer_sys::fuzz_target;
use nt_webseed::planner::FileRange;
use nt_webseed::response::{
    ResponseHead, parse_content_range, parse_retry_after, resolve_redirect, validate_head,
};
use nt_webseed::url::SeedUrl;

// Web seed response handling on attacker-controlled HTTP heads: Content-Range parsing,
// Retry-After parsing, head validation, and redirect resolution must never panic.
fuzz_target!(|data: &[u8]| {
    let _ = parse_content_range(data);
    let min = Duration::from_secs(1);
    let max = Duration::from_secs(3600);
    if let Some(delay) = parse_retry_after(data, UNIX_EPOCH, min, max) {
        assert!((min..=max).contains(&delay));
    }
    if let Ok(input) = std::str::from_utf8(data) {
        let _ = SeedUrl::parse(input);
    }
    if data.len() < 24 {
        return;
    }
    let (head, rest) = data.split_at(24);
    let start = u64::from_le_bytes(head[0..8].try_into().unwrap_or_default());
    let len = u32::from_le_bytes(head[8..12].try_into().unwrap_or_default());
    let file_len = u64::from_le_bytes(head[12..20].try_into().unwrap_or_default());
    let status = u16::from_le_bytes(head[20..22].try_into().unwrap_or_default());
    let split = usize::from(head[22]) % (rest.len() + 1);
    let (range_bytes, location) = rest.split_at(split);
    if let Some(requested) = FileRange::new(start, len, file_len) {
        let response = ResponseHead {
            status,
            content_range: (status != 200 || head[23] & 2 != 0).then_some(range_bytes),
            content_length: (head[23] & 1 == 1).then_some(u64::from(len)),
            content_encoding: (head[23] & 4 != 0).then_some(location),
        };
        if let Ok(mut body) = validate_head(requested, response, 1 << 20)
            && body.push(location.len() as u64).is_ok()
        {
            assert_eq!(
                body.finish().is_ok(),
                location.len() as u64 == u64::from(len)
            );
        }
    }
    if let Ok(base) = url::Url::parse("http://seed.example/files/a%20b/") {
        let _ = resolve_redirect(&base, location, usize::from(head[23] % 8), 5);
    }
});
