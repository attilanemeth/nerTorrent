#![no_main]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "../../crates/nt-session/src/queue_state.rs"]
mod queue_state;

// The included module also compiles its filesystem cleanup. This target only
// calls the in-memory codec, so it does not need the session's resume module.
mod resume {
    pub(super) fn is_unique_tmp(_name: &str, _base: &str) -> bool {
        unreachable!("queue state codec does not clean up staging files");
    }
}

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(text) = std::str::from_utf8(data) {
        let entries = queue_state::decode(text);
        assert_eq!(queue_state::decode(&queue_state::encode(&entries)), entries);
    }
});
