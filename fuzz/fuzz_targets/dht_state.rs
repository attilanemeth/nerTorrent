#![no_main]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "../../crates/nt-session/src/dht_state.rs"]
mod dht_state;

use libfuzzer_sys::fuzz_target;
use nt_bencode::OwnedValue;

fuzz_target!(|data: &[u8]| {
    if data.len() > 64 * 1024 {
        return;
    }
    check_state(data);
    // Keep the bencode envelope valid while mutating the compact contacts.
    let (v4, v6) = data.split_at(data.len().min(26));
    let bytes = OwnedValue::dict()
        .with("nodes", v4)
        .with("nodes6", v6)
        .with("version", 1)
        .to_bytes();
    check_state(&bytes);
});

fn check_state(data: &[u8]) {
    if let Some(nodes) = dht_state::decode(data) {
        assert_eq!(dht_state::decode(&dht_state::encode(&nodes)), Some(nodes));
    }
}
