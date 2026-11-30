#![no_main]
#![forbid(unsafe_code)]

#[path = "../../crates/nt-net/src/udp/classify.rs"]
mod classify;

use classify::{Protocol, classify};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    match classify(data) {
        Some(Protocol::Utp) => {
            assert!(data.len() >= 20 && data[0] & 0x0f == 1 && data[0] >> 4 <= 4);
        }
        Some(Protocol::Dht) => assert_eq!(data[0], b'd'),
        Some(Protocol::Tracker(id)) => {
            assert_eq!(&data[..3], &[0, 0, 0]);
            let minimum = [16, 20, 8, 8][usize::from(data[3])];
            assert!(data.len() >= minimum);
            assert_eq!(&data[4..8], &id.to_be_bytes());
        }
        None => {}
    }
});
