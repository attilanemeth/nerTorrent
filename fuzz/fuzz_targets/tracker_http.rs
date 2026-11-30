#![no_main]

use libfuzzer_sys::fuzz_target;
use nt_tracker::http::{parse_announce_response, parse_scrape_response, scrape_url};

fuzz_target!(|data: &[u8]| {
    let _ = parse_announce_response(data);
    let _ = parse_scrape_response(data);
    for key in ["failure reason", "failure_reason"] {
        let mut body = format!("d14:{key}{}:", data.len()).into_bytes();
        body.extend_from_slice(data);
        body.push(b'e');
        let _ = parse_scrape_response(&body);
    }
    if let Ok(s) = std::str::from_utf8(data) {
        let _ = scrape_url(s);
    }
});
