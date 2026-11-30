#![no_main]

use libfuzzer_sys::fuzz_target;
use nt_metainfo::{MAX_URI_LEN, Magnet, MagnetLimits, MutableMagnet};

const PUBLIC_KEY: &str = "8543d3e6115f0f98c944077a4493dcd543e49c739fd998550a1f614ab36ed63e";

fuzz_target!(|data: &[u8]| {
    let Ok(s) = std::str::from_utf8(data) else {
        return;
    };
    if let Ok(m) = Magnet::parse(s) {
        let uri = m.to_uri();
        let again = Magnet::parse_with_limits(&uri, round_trip_limits(&uri))
            .expect("own output must parse");
        assert_eq!(again, m);
    }
    // Keep an identity in place while mutating the salt and the remaining parameters.
    let seeded = if s.len() <= MAX_URI_LEN {
        format!("magnet:?xs=urn:btpk:{PUBLIC_KEY}&s={s}")
    } else {
        String::new()
    };
    for input in [s, &seeded] {
        if let Ok(m) = MutableMagnet::parse(input) {
            let uri = m.to_uri();
            let again = MutableMagnet::parse_with_limits(&uri, round_trip_limits(&uri))
                .expect("own output must parse");
            assert_eq!(again, m);
        }
    }
});

fn round_trip_limits(uri: &str) -> MagnetLimits {
    // Percent-encoding can make the canonical URI longer than the input.
    MagnetLimits {
        max_uri_len: MAX_URI_LEN.max(uri.len()),
        ..MagnetLimits::default()
    }
}
