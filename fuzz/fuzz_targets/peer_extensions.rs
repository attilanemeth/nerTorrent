#![no_main]
#![forbid(unsafe_code)]

use std::{hint::black_box, sync::LazyLock};

use libfuzzer_sys::fuzz_target;
use nt_wire::{EXT_HANDSHAKE_ID, ExtendedHandshake, ExtensionIds, holepunch::UT_HOLEPUNCH};

// The defaults plus ut_holepunch, so every `decode_incoming` arm is reachable.
static IDS: LazyLock<ExtensionIds> = LazyLock::new(|| {
    let mut ids = ExtensionIds::with_defaults();
    ids.register_local(UT_HOLEPUNCH, 5);
    ids
});

fuzz_target!(|data: &[u8]| {
    let Some((&id, payload)) = data.split_first() else {
        return;
    };
    if id == EXT_HANDSHAKE_ID {
        let _ = black_box(ExtendedHandshake::decode(payload));
    } else {
        // Exercise both the two-piece fixture's bounds and the pre-metadata path.
        let _ = black_box(IDS.decode_incoming(id, payload, Some(2)));
        let _ = black_box(IDS.decode_incoming(id, payload, None));
    }
});
