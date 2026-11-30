#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;
use ntdaemon::update::inspect_release_response;

fuzz_target!(|body: &[u8]| {
    let _ = inspect_release_response("0.0.1", body);
    let _ = inspect_release_response("0.1.0-rc.1", body);
});
