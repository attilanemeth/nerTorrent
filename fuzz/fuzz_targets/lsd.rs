#![no_main]

use libfuzzer_sys::fuzz_target;
use nt_net::lsd::parse_announce;

fuzz_target!(|data: &[u8]| {
    let _ = parse_announce(data);
});
