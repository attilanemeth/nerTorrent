#![no_main]

#[path = "../../apps/nertorrent-desktop/src/playback/request.rs"]
mod request;

use hyper::header::{HeaderName, HeaderValue};
use hyper::{HeaderMap, Method, Uri};
use libfuzzer_sys::fuzz_target;

const HOST: &str = "127.0.0.1:49152";
const PATH: &str = "/stream/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA/media.mp4";

fuzz_target!(|input: &[u8]| {
    let Some((prefix, rest)) = input.split_first_chunk::<9>() else {
        return;
    };
    let length = u64::from_le_bytes(prefix[..8].try_into().expect("eight bytes"));
    let flags = prefix[8];
    let mut fields = rest.split(|&byte| byte == b'\n');
    let raw_uri = fields.next().unwrap_or_default();
    let raw_range = fields.next().unwrap_or_default();
    let mut headers = HeaderMap::new();
    if flags & 1 != 0 {
        headers.append("host", HeaderValue::from_static(HOST));
    }
    if flags & 2 != 0
        && let Ok(value) = HeaderValue::from_bytes(raw_range)
    {
        headers.append("range", value);
    }
    for field in fields.take(16) {
        let mut parts = field.splitn(2, |&byte| byte == b':');
        if let (Some(name), Some(value)) = (parts.next(), parts.next())
            && let (Ok(name), Ok(value)) =
                (HeaderName::from_bytes(name), HeaderValue::from_bytes(value))
        {
            headers.append(name, value);
        }
    }
    let uri = match flags & 12 {
        0 => Uri::try_from(raw_uri),
        4 => Ok(Uri::from_static(PATH)),
        8 => Ok(Uri::from_static(concat!(
            "http://127.0.0.1:49152",
            "/stream/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA/media.mp4"
        ))),
        _ => Ok(Uri::from_static(
            "http://example.test/stream/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA/media.mp4",
        )),
    };
    if let Ok(uri) = uri {
        let method = match flags & 48 {
            0 => Method::GET,
            16 => Method::HEAD,
            _ => Method::POST,
        };
        let _ = request::route(flags & 64 == 0, HOST, &method, &uri, &headers);
    }
    for parsed in [
        request::range(&headers, length),
        request::resolve_range(raw_range, length),
    ] {
        if let Ok(request::Range::Partial { offset, len }) = parsed {
            assert!(len > 0 && offset.checked_add(len).is_some_and(|end| end <= length));
        }
    }
});
