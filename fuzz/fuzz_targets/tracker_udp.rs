#![no_main]

use libfuzzer_sys::fuzz_target;
use nt_core::Id20;
use nt_tracker::AnnounceRequest;
use nt_tracker::udp::{
    UdpResponse, decode_request, decode_response, encode_announce_request_with_url_data,
    encode_scrape_request_for_family, scrape_batch_size,
};

fuzz_target!(|data: &[u8]| {
    let _ = decode_request(data);
    let request = AnnounceRequest::new(Id20([1; 20]), Id20([2; 20]), 6881);
    let url_data = String::from_utf8_lossy(data);
    let expected = data.last().copied().map_or(0, usize::from);
    for ipv6 in [false, true] {
        if let Ok(response @ UdpResponse::Scrape { .. }) = decode_response(data, ipv6) {
            let _ = response.into_scrape_entries(expected);
        }
        if let Ok(packet) = encode_announce_request_with_url_data(1, 2, &request, ipv6, &url_data) {
            assert!(decode_request(&packet).is_ok());
        }
        let hashes: Vec<_> = data
            .as_chunks::<20>()
            .0
            .iter()
            .take(scrape_batch_size(ipv6) + 1)
            .map(|bytes| Id20(*bytes))
            .collect();
        if let Ok(packet) = encode_scrape_request_for_family(1, 2, &hashes, ipv6) {
            assert!(decode_request(&packet).is_ok());
        }
    }
});
