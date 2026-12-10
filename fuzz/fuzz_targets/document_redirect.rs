#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;
use nt_metainfo::Magnet;
use nt_webseed::response::{self, ResponseError};
use url::Url;

#[path = "../../crates/nt-webseed/src/fetch/document/body.rs"]
mod body;

fuzz_target!(|data: &[u8]| {
    let Some(([limit, fragment_size, declared, location_len], rest)) =
        data.split_first_chunk::<4>()
    else {
        return;
    };
    let (location, payload) = rest.split_at(usize::from(*location_len).min(rest.len()));
    let current = Url::parse("https://seed.test/path/document").unwrap();
    let mut magnet_location =
        b"magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=".to_vec();
    magnet_location.extend_from_slice(location);
    for location in [location, &magnet_location] {
        match response::magnet_redirect(location) {
            Ok(Some(magnet)) => {
                assert!(Magnet::parse(magnet).is_ok());
                assert_eq!(
                    response::resolve_redirect(&current, location, 0, 5),
                    Err(ResponseError::InvalidLocation)
                );
            }
            Ok(None) => {
                if let Ok(url) = response::resolve_redirect(&current, location, 0, 5) {
                    assert!(matches!(url.scheme(), "http" | "https"));
                    assert!(url.username().is_empty() && url.password().is_none());
                }
            }
            Err(error) => assert_eq!(error, ResponseError::InvalidLocation),
        }
    }

    let cap = usize::from(*limit);
    let declared = (*declared != 0).then_some(u64::from(*declared));
    let result = body::CappedBody::new(cap, declared).and_then(|mut body| {
        for chunk in payload.chunks(usize::from(*fragment_size) + 1) {
            body.push(chunk)?;
        }
        Ok(body.finish())
    });
    if declared.is_some_and(|len| len > cap as u64) || payload.len() > cap {
        assert_eq!(result, Err(ResponseError::BodyTooLarge));
    } else {
        assert_eq!(&result.unwrap()[..], payload);
    }
});
