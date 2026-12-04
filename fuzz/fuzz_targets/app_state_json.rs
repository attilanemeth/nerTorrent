#![no_main]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "../../apps/nertorrent-desktop/src/settings.rs"]
mod settings;
#[allow(dead_code)]
#[path = "../../crates/nt-engine/src/store.rs"]
mod store;

// `store.rs` names this type as `crate::SavePathScope`, the engine's crate-root re-export.
use nt_engine::SavePathScope;

use std::fmt::Debug;

use libfuzzer_sys::fuzz_target;
use serde::{Serialize, de::DeserializeOwned};

fuzz_target!(|data: &[u8]| {
    round_trip::<store::StoredState>(data);
    round_trip::<settings::SavedSettings>(data);
});

fn round_trip<T: DeserializeOwned + Serialize + Debug + Eq>(data: &[u8]) {
    if let Ok(value) = serde_json::from_slice::<T>(data) {
        let encoded = serde_json::to_vec(&value).expect("decoded state must serialize");
        let reparsed: T = serde_json::from_slice(&encoded).expect("own output must decode");
        assert_eq!(reparsed, value);
    }
}
