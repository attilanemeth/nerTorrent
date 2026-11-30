use std::collections::BTreeSet;

use proptest::prelude::*;

use super::*;

const PORT: NonZeroU16 = NonZeroU16::new(6881).expect("nonzero port");
const HASH_A: [u8; 20] = [0xab; 20];
const HASH_B: [u8; 20] = [0xcd; 20];
const COOKIE: u64 = 0x0123_4567_89ab_cdef;
const V4_SAMPLE: &[u8] = b"BT-SEARCH * HTTP/1.1\r\n\
    Host: 239.192.152.143:6771\r\n\
    Port: 6881\r\n\
    Infohash: abababababababababababababababababababab\r\n\
    cookie: 0123456789abcdef\r\n\r\n\r\n";
const LIBTORRENT_V6: &[u8] = b"BT-SEARCH * HTTP/1.1\r\n\
    Host: [ff15::efc0:988f]:6771\r\n\
    Port: 51413\r\n\
    Infohash: cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd\r\n\
    cookie: f17c\r\n\r\n\r\n";

#[test]
fn wire_format_and_libtorrent_samples() {
    let v4 = build_announce(Family::V4, PORT, &[HASH_A], COOKIE).expect("valid announce");
    assert_eq!(v4.as_ref(), V4_SAMPLE);
    assert_eq!(
        parse_announce(&v4),
        Some(Announce {
            port: 6881,
            infohashes: vec![HASH_A],
            cookie: Some(b"0123456789abcdef"),
        })
    );
    assert_eq!(
        parse_announce(LIBTORRENT_V6),
        Some(Announce {
            port: 51413,
            infohashes: vec![HASH_B],
            cookie: Some(b"f17c"),
        })
    );
    let v6 = build_announce(
        Family::V6,
        NonZeroU16::new(51413).expect("nonzero port"),
        &[HASH_B],
        0xf17c,
    )
    .expect("valid announce");
    assert_eq!(
        v6.as_ref(),
        b"BT-SEARCH * HTTP/1.1\r\n\
          Host: [ff15::efc0:988f]:6771\r\n\
          Port: 51413\r\n\
          Infohash: cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd\r\n\
          cookie: 000000000000f17c\r\n\r\n\r\n"
    );
}

#[test]
fn tolerates_case_lf_unknown_headers_and_multiple_infohashes() {
    let packet = b"BT-SEARCH * HTTP/1.1\n\
        poRT: \t65535 \n\
        X-Extra_Header: ignored\n\
        INFOHASH: ABABABABABABABABABABABABABABABABABABABAB\n\
        infohash: invalid\n\
        Infohash:\tcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd \t\n\n";
    assert_eq!(
        parse_announce(packet),
        Some(Announce {
            port: u16::MAX,
            infohashes: vec![HASH_A, HASH_B],
            cookie: None,
        })
    );
}

#[test]
fn rejects_malformed_or_incomplete_announces() {
    let valid = str::from_utf8(V4_SAMPLE).expect("ASCII");
    for (old, new) in [
        ("BT-SEARCH", "GET"),
        ("Port: 6881\r\n", ""),
        ("Port: 6881", "Port: 0"),
        ("Port: 6881", "Port: +1"),
        ("Port: 6881", "Port: 1x"),
        ("Port: 6881", "Port: 65536"),
        ("Port: 6881", "Port: 6881\r\nport: 6882"),
        ("Host:", "Host\0:"),
        ("Host:", "Host"),
        ("cookie:", "cookie: other\r\nCookie:"),
        (
            "abababababababababababababababababababab",
            "gbababababababababababababababababababab",
        ),
        ("\r\n\r\n\r\n", "\r\n"),
        ("\r\n\r\n\r\n", "\r\n\r\nunexpected body"),
    ] {
        let malformed = valid.replace(old, new);
        assert!(
            parse_announce(malformed.as_bytes()).is_none(),
            "{malformed:?}"
        );
    }
}

#[test]
fn enforces_payload_header_and_hash_limits() {
    let prefix =
        "BT-SEARCH * HTTP/1.1\nPort: 6881\nInfohash: abababababababababababababababababababab\n";
    let header = "x: y\n";
    for count in [MAX_HEADERS - 2, MAX_HEADERS - 1] {
        let packet = format!("{prefix}{}\n", header.repeat(count));
        assert_eq!(
            parse_announce(packet.as_bytes()).is_some(),
            count == MAX_HEADERS - 2
        );
    }
    let padding = "x".repeat(MAX_DATAGRAM_SIZE - prefix.len() - "X: \n\n".len());
    let packet = format!("{prefix}X: {padding}\n\n");
    assert_eq!(packet.len(), MAX_DATAGRAM_SIZE);
    assert!(parse_announce(packet.as_bytes()).is_some());
    assert!(parse_announce(format!("{packet}\n").as_bytes()).is_none());

    // Invalid infohash fields still count towards the cap.
    let invalid = "Infohash: z\n";
    for count in [MAX_INFOHASHES - 1, MAX_INFOHASHES] {
        let packet = format!("{prefix}{}\n", invalid.repeat(count));
        assert_eq!(
            parse_announce(packet.as_bytes()).is_some(),
            count == MAX_INFOHASHES - 1
        );
    }
    assert!(build_announce(Family::V4, PORT, &[], COOKIE).is_none());
    assert!(build_announce(Family::V6, PORT, &[HASH_A; MAX_INFOHASHES + 1], COOKIE).is_none());
    for family in Family::ALL {
        let packet = build_announce(family, NonZeroU16::MAX, &[HASH_A; MAX_INFOHASHES], u64::MAX)
            .expect("largest batch");
        assert!(packet.len() <= MAX_DATAGRAM_SIZE);
        assert_eq!(
            parse_announce(&packet)
                .expect("valid packet")
                .infohashes
                .len(),
            MAX_INFOHASHES
        );
    }
}

#[test]
fn receives_matching_hashes_once_and_filters_own_cookie() {
    let now = Instant::now();
    let mut lsd = Lsd::new(Config::new(PORT), COOKIE);
    lsd.add_torrent(HASH_A);
    lsd.add_torrent(HASH_B);
    let source = "192.168.1.2:6771".parse().expect("source");
    assert!(lsd.handle_datagram(source, V4_SAMPLE, now).is_empty());
    let packet = build_announce(
        Family::V4,
        PORT,
        &[HASH_B, [1; 20], HASH_A, HASH_B],
        COOKIE + 1,
    )
    .expect("valid batch");
    let peer = "192.168.1.2:6881".parse().expect("peer");
    assert_eq!(
        lsd.handle_datagram(source, &packet, now),
        [
            Discovered {
                info_hash: HASH_B,
                peer
            },
            Discovered {
                info_hash: HASH_A,
                peer
            },
        ]
    );
    lsd.remove_torrent(HASH_B);
    assert_eq!(
        lsd.handle_datagram(source, &packet, now),
        [Discovered {
            info_hash: HASH_A,
            peer
        }]
    );
    let ipv6 = "[fe80::2%7]:6771".parse().expect("scoped source");
    lsd.add_torrent(HASH_B);
    assert_eq!(
        lsd.handle_datagram(ipv6, LIBTORRENT_V6, now),
        [Discovered {
            info_hash: HASH_B,
            peer: "[fe80::2%7]:51413".parse().expect("scoped peer"),
        }]
    );
}

#[test]
fn accepts_only_local_unicast_sources_and_enabled_families() {
    let now = Instant::now();
    let mut lsd = Lsd::new(Config::new(PORT), COOKIE + 1);
    lsd.add_torrent(HASH_A);
    for source in [
        "127.0.0.1:1",
        "10.0.0.1:1",
        "172.31.1.1:1",
        "192.168.1.1:1",
        "169.254.0.1:1",
        "[::ffff:192.168.1.1]:1",
        "[::1]:1",
        "[fd00::1]:1",
        "[fe80::1%1]:1",
    ] {
        assert_eq!(
            lsd.handle_datagram(source.parse().expect("source"), V4_SAMPLE, now)
                .len(),
            1,
            "{source}"
        );
    }
    for source in [
        "0.0.0.0:1",
        "1.1.1.1:1",
        "100.64.0.1:1",
        "239.192.152.143:1",
        "255.255.255.255:1",
        "[::]:1",
        "[::ffff:1.1.1.1]:1",
        "[2001:db8::1]:1",
        "[ff15::efc0:988f]:1",
    ] {
        assert!(
            lsd.handle_datagram(source.parse().expect("source"), V4_SAMPLE, now)
                .is_empty()
        );
    }

    let mut config = Config::new(PORT);
    config.ipv4 = false;
    let mut lsd = Lsd::new(config, COOKIE + 1);
    lsd.add_torrent(HASH_A);
    let (destination, _) = lsd.poll_transmit(now).expect("enabled family");
    assert_eq!(
        destination,
        "[ff15::efc0:988f]:6771".parse().expect("group")
    );
    assert!(lsd.poll_transmit(now).is_none());
    assert!(
        lsd.handle_datagram("127.0.0.1:1".parse().expect("source"), V4_SAMPLE, now)
            .is_empty()
    );
}

#[test]
fn announces_each_family_on_its_own_clock_and_keeps_cooldown_on_readd() {
    let start = Instant::now();
    let later = start + Duration::from_secs(2);
    let mut lsd = Lsd::new(Config::new(PORT), COOKIE);
    assert!(lsd.poll_transmit(start).is_none());
    assert!(lsd.poll_timeout().is_none());
    lsd.add_torrent(HASH_A);
    assert_eq!(lsd.poll_timeout(), Some(start));
    let (destination, first) = lsd.poll_transmit(start).expect("IPv4 announce");
    assert_eq!(destination, "239.192.152.143:6771".parse().expect("group"));
    assert_eq!(first.as_ref(), V4_SAMPLE);
    let (destination, second) = lsd.poll_transmit(later).expect("IPv6 announce");
    assert_eq!(
        destination,
        "[ff15::efc0:988f]:6771".parse().expect("group")
    );
    assert_eq!(
        parse_announce(&second).expect("IPv6 announce").infohashes,
        [HASH_A]
    );

    lsd.remove_torrent(HASH_A);
    assert!(lsd.poll_timeout().is_none());
    lsd.add_torrent(HASH_A);
    let deadline = start + ANNOUNCE_INTERVAL;
    assert_eq!(lsd.poll_timeout(), Some(deadline));
    assert!(lsd.poll_transmit(start + Duration::from_secs(59)).is_none());
    assert!(
        lsd.poll_transmit(deadline - Duration::from_nanos(1))
            .is_none()
    );
    assert_eq!(
        lsd.poll_transmit(deadline).map(|(addr, _)| addr),
        Some(Family::V4.group())
    );
    assert!(lsd.poll_transmit(deadline).is_none());
    assert_eq!(lsd.poll_timeout(), Some(later + ANNOUNCE_INTERVAL));
    assert_eq!(
        lsd.poll_transmit(later + ANNOUNCE_INTERVAL)
            .map(|(addr, _)| addr),
        Some(Family::V6.group())
    );
}

#[test]
fn global_limit_delays_both_families_and_sends_every_hash() {
    let mut lsd = Lsd::new(Config::new(PORT), COOKIE);
    let hashes: BTreeSet<_> = (0..MAX_INFOHASHES * 2 + 1)
        .map(|n| [u8::try_from(n).expect("test hash fits"); 20])
        .collect();
    for &hash in &hashes {
        lsd.add_torrent(hash);
    }
    let start = Instant::now();
    let mut seen = [BTreeSet::new(), BTreeSet::new()];
    let mut count = 0;
    for time in [start, start + WINDOW] {
        while let Some((addr, packet)) = lsd.poll_transmit(time) {
            assert_eq!(addr.is_ipv6(), count % 2 == 1);
            count += 1;
            for hash in parse_announce(&packet).expect("valid batch").infohashes {
                assert!(seen[usize::from(addr.is_ipv6())].insert(hash));
            }
        }
        if time == start {
            assert_eq!(count, MAX_OUTGOING_PER_SECOND);
            assert_eq!(lsd.poll_timeout(), Some(start + WINDOW));
            assert!(
                lsd.poll_transmit(start + WINDOW - Duration::from_nanos(1))
                    .is_none()
            );
        }
    }
    assert_eq!(count, 6);
    assert_eq!(seen, [hashes.clone(), hashes]);
    assert_eq!(lsd.poll_timeout(), Some(start + ANNOUNCE_INTERVAL));
}

#[test]
fn incoming_limit_is_per_ip_and_uses_a_rolling_window() {
    let mut lsd = Lsd::new(Config::new(PORT), COOKIE + 1);
    lsd.add_torrent(HASH_A);
    let now = Instant::now();
    let ip = Ipv4Addr::new(127, 0, 0, 1);
    for port in 0..MAX_INCOMING_PER_SOURCE {
        let addr = SocketAddr::new(ip.into(), u16::try_from(port).expect("test port fits"));
        assert_eq!(lsd.handle_datagram(addr, V4_SAMPLE, now).len(), 1);
    }
    let mapped = "[::ffff:127.0.0.1]:6771".parse().expect("mapped IP");
    assert!(
        lsd.handle_datagram(mapped, V4_SAMPLE, now + WINDOW - Duration::from_nanos(1))
            .is_empty()
    );
    let other = "127.0.0.2:1".parse().expect("other IP");
    assert_eq!(
        lsd.handle_datagram(other, V4_SAMPLE, now + WINDOW - Duration::from_nanos(1))
            .len(),
        1
    );
    assert_eq!(
        lsd.handle_datagram(mapped, V4_SAMPLE, now + WINDOW).len(),
        1
    );
}

#[test]
fn source_table_refuses_new_ips_until_an_admission_expires() {
    let mut lsd = Lsd::new(Config::new(PORT), COOKIE + 1);
    lsd.add_torrent(HASH_A);
    let now = Instant::now();
    for index in 1..=MAX_INCOMING_SOURCES {
        let ip = Ipv4Addr::from(0x0a00_0000 + u32::try_from(index).expect("test IP fits"));
        assert_eq!(
            lsd.handle_datagram(SocketAddr::new(ip.into(), 1), V4_SAMPLE, now)
                .len(),
            1
        );
    }
    let extra = "10.1.1.1:1".parse().expect("extra source");
    assert!(lsd.handle_datagram(extra, V4_SAMPLE, now).is_empty());
    assert_eq!(lsd.handle_datagram(extra, V4_SAMPLE, now + WINDOW).len(), 1);
}

proptest! {
    #[test]
    fn parser_never_panics(bytes in prop::collection::vec(any::<u8>(), 0..2 * MAX_DATAGRAM_SIZE)) {
        let _ = parse_announce(&bytes);
    }

    #[test]
    fn build_parse_round_trip(
        ipv6 in any::<bool>(),
        port in 1..=u16::MAX,
        cookie in any::<u64>(),
        hashes in prop::collection::vec(any::<[u8; 20]>(), 1..=MAX_INFOHASHES),
    ) {
        let family = if ipv6 { Family::V6 } else { Family::V4 };
        let packet = build_announce(family, NonZeroU16::new(port).expect("nonzero port"), &hashes, cookie)
            .expect("batch fits");
        prop_assert!(packet.len() <= MAX_DATAGRAM_SIZE);
        let announce = parse_announce(&packet).expect("built packet parses");
        let expected_cookie = format!("{cookie:016x}");
        prop_assert_eq!(announce.port, port);
        prop_assert_eq!(announce.infohashes, hashes);
        prop_assert_eq!(announce.cookie, Some(expected_cookie.as_bytes()));
    }
}
