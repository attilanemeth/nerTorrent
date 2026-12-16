#![no_main]
#![forbid(unsafe_code)]

use std::net::{IpAddr, Ipv4Addr};

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::header::{self, HeaderValue};
use hyper::{Method, Request};
use libfuzzer_sys::fuzz_target;
use ntweb::auth::Credentials;
use ntweb::{Web, WebConfig};
use tokio::runtime::{Builder, Runtime};

thread_local! {
    static RUNTIME: Runtime = Builder::new_current_thread().enable_time().build().unwrap();
}

fuzz_target!(|input: &[u8]| {
    let Some((&selector, data)) = input.split_first() else {
        return;
    };
    // A proxy update arrives in a `set_session_settings` body: parse, merge and validate it.
    if let Ok(update) = serde_json::from_slice::<ntops::ProxyUpdate>(data) {
        let saved = nt_engine::ProxySettings {
            password: Some("saved".into()),
            ..nt_engine::ProxySettings::default()
        };
        let _ = ntops::apply_proxy_update(&saved, update, &nt_engine::NetworkInterface::Any);
    }
    // Session edits validate individual fields and the merged schedule separately.
    if let Ok(update) = serde_json::from_slice::<ntops::SessionSettings>(data) {
        if let Some(definitions) = &update.label_definitions {
            let _ = ntops::validate_label_definitions(definitions);
        }
        let _ = update.validate_speed_fields();
        let _ = update
            .merge_speed_schedule(ntops::speed::SpeedSchedule {
                enabled: selector & 1 != 0,
                ..Default::default()
            })
            .validate();
    }
    let mut config = WebConfig::default();
    let mut request = Request::builder().header("x-nt-request", "1");
    let mut body = Bytes::new();
    match selector % 7 {
        0 => {
            config.credentials = Some(Credentials::new("user", "pass"));
            request = request.method(Method::POST).uri("/api/v1/login");
            body = Bytes::copy_from_slice(data);
        }
        6 => {
            let Ok(query) = std::str::from_utf8(data) else {
                return;
            };
            let Ok(uri) = format!("/api/v1/torrents/preview?{query}").parse::<hyper::Uri>() else {
                return;
            };
            request = request
                .method(Method::POST)
                .uri(uri)
                .header(header::HOST, "localhost")
                .header(header::CONTENT_TYPE, "application/x-bittorrent");
        }
        mode => {
            let Ok(value) = HeaderValue::from_bytes(data) else {
                return;
            };
            request = match mode {
                1 => {
                    config.credentials = Some(Credentials::new("user", "pass"));
                    request.uri("/api/v1/info").header(header::COOKIE, value)
                }
                2 => request.uri("/api/v1/info").header(header::HOST, value),
                3 => request.uri("/").header(header::IF_NONE_MATCH, value),
                4 => request
                    .uri("/api/v1/info")
                    .header(header::HOST, "localhost")
                    .header(header::ORIGIN, value),
                _ => request
                    .method(Method::POST)
                    .uri("/api/v1/login")
                    .header(header::CONTENT_LENGTH, value),
            };
        }
    }
    let request = request.body(Full::new(body)).unwrap();
    let web = Web::new(config);
    RUNTIME.with(|runtime| {
        let _ = runtime.block_on(web.handle(IpAddr::V4(Ipv4Addr::LOCALHOST), request));
    });
});
