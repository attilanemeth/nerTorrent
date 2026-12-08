use nt_metainfo::{
    MAX_MAGNET_SALT_BYTES, MAX_URI_LEN, Magnet, MagnetError, MagnetLimits, MutableMagnet,
    MutableMagnetError,
};

const KEY: &str = "8543d3e6115f0f98c944077a4493dcd543e49c739fd998550a1f614ab36ed63e";
const HASH: &str = "0123456789abcdef0123456789abcdef01234567";

#[test]
fn parses_bep46_examples_and_formats_canonically() {
    let uri = format!("magnet:?xs=urn:btpk:{KEY}");
    let magnet = MutableMagnet::parse(&uri).unwrap();
    assert_eq!(magnet.public_key, KEY.parse::<nt_core::Id32>().unwrap().0);
    assert_eq!(magnet.salt(), None);
    assert_eq!(magnet.to_uri(), uri);
    assert_eq!(Magnet::parse(&uri), Err(MagnetError::NoInfoHash));

    let input = format!(
        "MAGNET:?dn=a+b%2B&%78s=URN%3ABTPK%3A{}&s=6E&tr=udp://a&tr=https://b&dn=ignored",
        KEY.to_ascii_uppercase()
    );
    let magnet = MutableMagnet::parse(&input).unwrap();
    assert_eq!(magnet.salt(), Some(b"n".as_slice()));
    assert_eq!(magnet.display_name.as_deref(), Some("a b+"));
    assert_eq!(magnet.trackers, ["udp://a", "https://b"]);
    assert_eq!(
        magnet.to_uri(),
        format!("{uri}&s=6e&dn=a%20b%2B&tr=udp%3A%2F%2Fa&tr=https%3A%2F%2Fb")
    );
    assert_eq!(MutableMagnet::parse(&magnet.to_uri()).unwrap(), magnet);
}

#[test]
fn validates_key_salt_and_percent_encoding() {
    use MutableMagnetError as Error;

    for key in [&KEY[..62], &format!("{KEY}00"), &KEY.replacen('8', "g", 1)] {
        assert_eq!(
            MutableMagnet::parse(&format!("magnet:?xs=urn:btpk:{key}")),
            Err(Error::BadPublicKey)
        );
    }
    let uri = format!("magnet:?xs=urn:btpk:{KEY}");
    for (params, error) in [
        ("s", Error::BadSalt),
        ("s=6", Error::BadSalt),
        ("s=0g", Error::BadSalt),
        ("s=6e&s=", Error::Duplicate("s")),
        ("dn=%", Error::Uri(MagnetError::Percent)),
        ("tr=%FF", Error::Utf8),
    ] {
        assert_eq!(MutableMagnet::parse(&format!("{uri}&{params}")), Err(error));
    }
    assert_eq!(
        MutableMagnet::parse(&format!("{uri}&xs=urn:btpk:{KEY}")),
        Err(Error::Duplicate("xs"))
    );
    assert_eq!(
        MutableMagnet::parse("magnet:?xs=https://source.example/torrent"),
        Err(Error::NoPublicKey)
    );
}

#[test]
fn enforces_the_bep44_salt_limit() {
    let uri = format!("magnet:?xs=urn:btpk:{KEY}&s=");
    for len in [0, MAX_MAGNET_SALT_BYTES - 1, MAX_MAGNET_SALT_BYTES] {
        let input = format!("{uri}{}", "ff".repeat(len));
        let magnet = MutableMagnet::parse(&input).unwrap();
        assert_eq!(magnet.salt(), Some(vec![0xff; len].as_slice()));
        assert_eq!(magnet.to_uri(), input);
    }
    let len = MAX_MAGNET_SALT_BYTES + 1;
    assert_eq!(
        MutableMagnet::parse(&format!("{uri}{}", "ff".repeat(len))),
        Err(MutableMagnetError::SaltTooLong)
    );
    assert_eq!(
        MutableMagnet::new([0xff; 32], Some(vec![0xff; len])),
        Err(MutableMagnetError::SaltTooLong)
    );
}

#[test]
fn rejects_mixed_identities_but_keeps_ordinary_exact_sources_ignorable() {
    for uri in [
        format!("magnet:?xt=urn:btih:{HASH}&xs=urn:btpk:{KEY}"),
        format!("magnet:?xs=URN%3Abtpk%3A{KEY}&%78t=urn:btmh:1220{KEY}"),
    ] {
        assert_eq!(
            MutableMagnet::parse(&uri),
            Err(MutableMagnetError::ExactTopic)
        );
        assert_eq!(Magnet::parse(&uri), Err(MagnetError::Conflict));
    }
    assert_eq!(
        MutableMagnet::parse(&format!("magnet:?xs=urn:btpk:{KEY}&xt=unknown")),
        Err(MutableMagnetError::ExactTopic)
    );
    assert!(
        Magnet::parse(&format!(
            "magnet:?xt=urn:btih:{HASH}&xs=https://example.test/torrent"
        ))
        .is_ok()
    );
}

#[test]
fn bounds_uri_length_and_retained_trackers() {
    let uri = format!("magnet:?xs=urn:btpk:{KEY}&tr=first&tr=second");
    let limits = MagnetLimits {
        max_trackers: 1,
        max_uri_len: uri.len(),
        ..MagnetLimits::default()
    };
    let magnet = MutableMagnet::parse_with_limits(&uri, limits).unwrap();
    assert_eq!(magnet.trackers, ["first"]);
    assert_eq!(
        MutableMagnet::parse_with_limits(&format!("{uri}&"), limits),
        Err(MutableMagnetError::Uri(MagnetError::TooLong))
    );
    let prefix = format!("{uri}&dn=");
    assert_eq!(
        MutableMagnet::parse(&format!(
            "{prefix}{}",
            "x".repeat(MAX_URI_LEN + 1 - prefix.len())
        )),
        Err(MutableMagnetError::Uri(MagnetError::TooLong))
    );
}

#[test]
fn oversized_tracker_does_not_consume_the_count_limit() {
    use nt_core::MAX_TRACKER_URL_BYTES;

    let prefix = "https://tracker.example/";
    let path = "x".repeat(MAX_TRACKER_URL_BYTES - prefix.len() - 1);
    let uri = format!("magnet:?xs=urn:btpk:{KEY}&tr={prefix}{path}%78");
    let limits = MagnetLimits {
        max_trackers: 1,
        ..MagnetLimits::default()
    };
    let short = "https://backup.example/announce";
    let over_limit = format!("{uri}%78&tr={short}");
    assert_eq!(
        MutableMagnet::parse_with_limits(&over_limit, limits)
            .unwrap()
            .trackers,
        [short]
    );
    let at_limit = format!("{uri}&tr={short}");
    assert_eq!(
        MutableMagnet::parse_with_limits(&at_limit, limits)
            .unwrap()
            .trackers,
        [format!("{prefix}{path}x")]
    );
}

#[test]
fn oversized_serialized_tracker_does_not_consume_the_count_limit() {
    let short = "https://backup.example/announce";
    let uri = format!(
        "magnet:?xs=urn:btpk:{KEY}&tr=https://t.example/{}&tr={short}",
        "%C3%A9".repeat(1_000),
    );
    let limits = MagnetLimits {
        max_trackers: 1,
        ..MagnetLimits::default()
    };

    let magnet = MutableMagnet::parse_with_limits(&uri, limits).unwrap();
    assert_eq!(magnet.trackers, [short]);
}
