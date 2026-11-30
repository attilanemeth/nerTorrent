#![no_main]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "../../apps/nt-cli/src/manifest.rs"]
mod manifest;

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(entries) = manifest::parse(data) {
        assert!(entries.len() <= manifest::MAX_TORRENTS);
        for entry in &entries {
            assert!(!entry.id.is_empty());
            assert!(!entry.torrent.as_os_str().is_empty());
            assert!(entry.peers.len() <= manifest::MAX_PEERS);
        }
    }
});
