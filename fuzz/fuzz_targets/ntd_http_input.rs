#![no_main]
#![forbid(unsafe_code)]

//! Request-controlled input of the `ntd` HTTP layer: the `Authorization` and `Host` header
//! values, the `ids` selector (a single hash or id string) and other torrent-method arguments
//! of the RPC methods. None of them may panic.

use libfuzzer_sys::fuzz_target;
use ntdaemon::http::{Credentials, host_allowed, parse_basic};
use ntdaemon::rpc::{self, ids};

fuzz_target!(|data: &[u8]| {
    let Some((&selector, rest)) = data.split_first() else {
        return;
    };
    match selector % 4 {
        0 => {
            if let Ok(text) = std::str::from_utf8(rest) {
                let _ = parse_basic(text);
                let _ = Credentials::new("user", "pass").verify(Some(text));
            }
        }
        1 => {
            if let Ok(text) = std::str::from_utf8(rest) {
                let whitelist = ["nas.lan".to_owned(), "[::1]:9091".to_owned()];
                let _ = host_allowed(Some(text), &whitelist);
            }
        }
        2 => {
            if let Ok(text) = std::str::from_utf8(rest) {
                let _ = ids::parse(&serde_json::json!({ "ids": text }));
            }
        }
        3 => {
            if let Ok(value) = serde_json::from_slice::<serde_json::Value>(rest) {
                rpc::parse_untrusted_arguments(&value);
            }
        }
        _ => {
            if let Ok(value) = serde_json::from_slice::<serde_json::Value>(rest) {
                let _ = ids::parse(&value);
                let _ = ids::parse(&serde_json::json!({ "ids": value }));
            }
        }
    }
});
