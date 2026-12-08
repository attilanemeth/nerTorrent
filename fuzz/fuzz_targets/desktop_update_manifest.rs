#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;

#[path = "../../apps/nertorrent-desktop/src/updates/manifest.rs"]
mod manifest;

fuzz_target!(|bytes: &[u8]| {
    if bytes.len() <= manifest::LIMIT {
        let _ = manifest::parse(bytes);
    }
});
