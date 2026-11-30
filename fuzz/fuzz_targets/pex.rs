#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;
use nt_wire::pex::{PexMessage, PexState};

fuzz_target!(|data: &[u8]| {
    let state = PexState::new(([127, 0, 0, 1], 6881).into());
    let _ = state.on_message(data);
    if let Ok(message) = PexMessage::decode(data) {
        let encoded = message.encode();
        assert!(PexMessage::decode(&encoded).is_ok());
    }
});
