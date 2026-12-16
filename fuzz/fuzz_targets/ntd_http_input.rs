#![no_main]
#![forbid(unsafe_code)]

//! Request-controlled input of the `ntd` HTTP layer: the `Authorization` and `Host` header
//! values, the `ids` selector (a single hash or id string) and other torrent-method arguments
//! of the RPC methods, including alternative speed settings. None may panic.

use libfuzzer_sys::fuzz_target;
use ntdaemon::http::{Credentials, host_allowed, parse_basic};
use ntdaemon::rpc::{self, ids};

fuzz_target!(|data: &[u8]| {
    let Some((&selector, rest)) = data.split_first() else {
        return;
    };
    match selector % 5 {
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
                let key = [
                    "alt-speed-enabled",
                    "alt-speed-down",
                    "alt-speed-up",
                    "alt-speed-time-enabled",
                    "alt-speed-time-begin",
                    "alt-speed-time-end",
                    "alt-speed-time-day",
                ][usize::from(selector / 5) % 7];
                let mut patch = serde_json::Map::new();
                patch.insert(key.to_owned(), value);
                rpc::parse_untrusted_arguments(&serde_json::Value::Object(patch));
            }
            if let Ok(settings) = serde_json::from_slice::<ntdaemon::state::LiveSettings>(rest) {
                let _ = ntops::validate_label_definitions(&settings.label_definitions);
            }
        }
    }
});
