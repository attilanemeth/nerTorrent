#![no_main]

use libfuzzer_sys::fuzz_target;
use nt_net::binding::dns::parse_dns_answer;

fuzz_target!(|data: &[u8]| {
    let Some(header) = data.first_chunk::<4>() else {
        return;
    };
    let id = u16::from_be_bytes([header[0], header[1]]);
    let name = b"\x07tracker\x07example\x00";
    let _ = parse_dns_answer(data, id, name, 1);
    let _ = parse_dns_answer(data, id, name, 28);
});
