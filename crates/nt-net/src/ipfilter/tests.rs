#![allow(clippy::unwrap_used)]

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use proptest::prelude::*;

use super::*;

fn ip(address: &str) -> IpAddr {
    address.parse().unwrap()
}

#[test]
fn dat_whitespace_levels_and_opaque_descriptions() {
    let (filter, report) = IpFilter::parse(
        b"\xef\xbb\xbf \t# header\r\n  // another comment\n\n\
          001.002.003.004 - 001.002.003.006 , 126 , description, \xff\r\n\
          1.2.3.6 - 1.2.3.7, 127, ignored\n\
          1.2.3.8 - 1.2.3.9, 128, ignored\n\
          1.2.3.10 - 1.2.3.10, 999999999999, ignored\n\
          2001:db8::1 - 2001:db8::3, 0, IPv6",
    );
    assert_eq!(
        report,
        ParseReport {
            lines: 8,
            ranges: 2,
            skipped: 6,
            first_errors: vec![]
        }
    );
    assert_eq!(filter.len(), 2);
    for address in ["1.2.3.4", "1.2.3.6", "2001:db8::1", "2001:db8::3"] {
        assert!(filter.is_blocked(ip(address)), "{address}");
    }
    for address in ["1.2.3.3", "1.2.3.7", "1.2.3.8", "1.2.3.10", "2001:db8::4"] {
        assert!(!filter.is_blocked(ip(address)), "{address}");
    }
}

#[test]
fn peer_guardian_names_and_mixed_formats() {
    let (filter, report) = IpFilter::parse(
        b"name, part-a:\xff: 010.000.000.001-10.0.0.3\n\
          name:::ffff:10.0.0.2-10.0.0.2\n\
          office:EU:2001:db8::1-2001:db8::3\n\
          office:abcd:[2001:db8::8]-[2001:db8::9]\n\
          office:  ::1 - ::2\n\
          10.0.0.4/32\n\
          10.0.0.5-10.0.0.6,0,desc",
    );
    assert_eq!(
        report,
        ParseReport {
            lines: 7,
            ranges: 7,
            skipped: 0,
            first_errors: vec![]
        }
    );
    assert_eq!(filter.len(), 4);
    for address in ["10.0.0.1", "10.0.0.6", "2001:db8::2", "2001:db8::8", "::2"] {
        assert!(filter.is_blocked(ip(address)), "{address}");
    }
    for address in [
        "10.0.0.0",
        "10.0.0.7",
        "2001:db8::4",
        "abcd:2001:db8::8",
        "::3",
    ] {
        assert!(!filter.is_blocked(ip(address)), "{address}");
    }
}

#[test]
fn cidr_prefix_boundaries_and_bare_addresses() {
    let (all_v4, _) = IpFilter::parse(b"1.2.3.4/0");
    let (all_v6, _) = IpFilter::parse(b"2001:db8::1/0");
    assert_eq!(all_v4.len(), 1);
    assert_eq!(all_v6.len(), 1);
    assert!(all_v4.is_blocked(ip("0.0.0.0")));
    assert!(all_v4.is_blocked(ip("255.255.255.255")));
    assert!(all_v4.is_blocked(ip("::ffff:255.255.255.255")));
    assert!(!all_v4.is_blocked(ip("::")));
    assert!(all_v6.is_blocked(ip("::")));
    assert!(all_v6.is_blocked(Ipv6Addr::from_bits(u128::MAX).into()));
    assert!(!all_v6.is_blocked(ip("0.0.0.0")));
    assert!(!all_v6.is_blocked(ip("::ffff:1.2.3.4")));

    let (filter, report) = IpFilter::parse(
        b"192.0.2.45/28\n192.0.2.50/32\n192.0.2.52\n2001:db8::3/126\n2001:db8::5/128\n2001:db8::7",
    );
    assert_eq!(report.ranges, 6);
    for address in [
        "192.0.2.32",
        "192.0.2.47",
        "192.0.2.50",
        "192.0.2.52",
        "2001:db8::",
        "2001:db8::3",
        "2001:db8::5",
        "2001:db8::7",
    ] {
        assert!(filter.is_blocked(ip(address)), "{address}");
    }
    for address in [
        "192.0.2.31",
        "192.0.2.48",
        "192.0.2.51",
        "2001:db8::4",
        "2001:db8::6",
    ] {
        assert!(!filter.is_blocked(ip(address)), "{address}");
    }
}

#[test]
fn mapped_ranges_merge_with_v4() {
    let (filter, report) = IpFilter::parse(
        b"192.0.2.1\n::ffff:192.0.2.2/127\n::ffff:c000:0204 - ::ffff:c000:0205,0,mapped\n\
          label:::ffff:192.0.2.6-::ffff:192.0.2.7\n::ffff:192.0.2.8",
    );
    assert_eq!(report.ranges, 5);
    assert_eq!(filter.len(), 1);
    for last in 1..=8 {
        let address = Ipv4Addr::new(192, 0, 2, last);
        assert!(filter.is_blocked(address.into()));
        assert!(filter.is_blocked(address.to_ipv6_mapped().into()));
        assert!(!filter.is_blocked(address.to_ipv6_compatible().into()));
    }
    assert!(!filter.is_blocked(ip("192.0.2.9")));
}

#[test]
fn invalid_lines_are_diagnosed_and_later_rules_survive() {
    let (filter, report) = IpFilter::parse(
        b"# comment\n\
          1.2.3.4-1.2.3.1,0,inverted\n\
          name:1.2.3.4-2001:db8::1\n\
          1.2.3.4-1.2.3.5,nope,bad access\n\
          1.2.3.4-1.2.3.5,0\n\
          1.2.3.4-1.2.3.256,0,bad end\n\
          1.2.3.4/33\n\
          2001:db8::1/129\n\
          1.2.3.4/-1\n\
          1.2.3.4/24/24\n\
          1.2.3.4-1.2.3.5\n\
          1.2.3.\xff\n\
          1.2.3.10",
    );
    assert_eq!((report.lines, report.ranges, report.skipped), (13, 1, 12));
    assert_eq!(report.first_errors.len(), 11);
    assert_eq!(
        report.first_errors[0],
        (2, ParseError::Range(RangeError::Inverted))
    );
    assert_eq!(
        report.first_errors[1],
        (3, ParseError::Range(RangeError::MixedFamilies))
    );
    assert_eq!(report.first_errors[2], (4, ParseError::InvalidAccess));
    assert_eq!(report.first_errors[5], (7, ParseError::InvalidPrefix));
    assert!(filter.is_blocked(ip("1.2.3.10")));
    assert!(!filter.is_blocked(ip("1.2.3.4")));
}

#[test]
fn line_range_and_error_limits() {
    let mut input = b"#".to_vec();
    input.resize(MAX_LINE_BYTES, b' ');
    input.extend_from_slice(b"\r\n#");
    input.resize(input.len() + MAX_LINE_BYTES, b' ');
    input.extend_from_slice(b"\n1.2.3.4\n1.2.3.4\n1.2.3.8\n1.2.3.8-1.2.3.9,127,allowed\n");
    for _ in 0..MAX_REPORTED_ERRORS {
        input.extend_from_slice(b"bad\n");
    }
    let (filter, report) = parse::parse(&input, 2);
    assert_eq!(report.lines, 6 + MAX_REPORTED_ERRORS);
    assert_eq!(report.skipped, 4 + MAX_REPORTED_ERRORS);
    assert_eq!(report.ranges, 2);
    assert_eq!(report.first_errors.len(), MAX_REPORTED_ERRORS);
    assert_eq!(report.first_errors[0], (2, ParseError::LineTooLong));
    assert_eq!(
        report.first_errors[1],
        (5, ParseError::Range(RangeError::TooManyRanges))
    );
    assert_eq!(report.first_errors[2], (7, ParseError::InvalidAddress));
    assert_eq!(filter.len(), 1);
    assert!(!filter.is_blocked(ip("1.2.3.8")));
    assert_eq!(IpFilter::parse(b"\xef\xbb\xbf").1.lines, 1);
    assert_eq!(IpFilter::parse(b"").1, ParseReport::default());
}

#[test]
fn typed_ranges_validate_and_merge_at_numeric_boundaries() {
    let v4_last = IpAddr::from(Ipv4Addr::from_bits(u32::MAX));
    let v6_last = IpAddr::from(Ipv6Addr::from_bits(u128::MAX));
    let filter = IpFilter::from_ranges([
        (v4_last, v4_last),
        (v6_last, v6_last),
        (ip("255.255.255.253"), ip("255.255.255.254")),
        (ip("255.255.255.252"), ip("255.255.255.253")),
        (v6_last, v6_last),
        (Ipv6Addr::from_bits(u128::MAX - 1).into(), v6_last),
    ])
    .unwrap();
    assert_eq!(filter.len(), 2);
    assert!(filter.is_blocked(v4_last));
    assert!(filter.is_blocked(v6_last));
    assert!(filter.is_blocked(ip("255.255.255.252")));
    assert!(!filter.is_blocked(ip("255.255.255.251")));
    assert_eq!(
        IpFilter::from_ranges([(v6_last, v4_last)]).unwrap_err(),
        RangeError::MixedFamilies
    );
    assert_eq!(
        IpFilter::from_ranges([(v4_last, ip("1.2.3.4"))]).unwrap_err(),
        RangeError::Inverted
    );
    assert!(IpFilter::from_ranges([]).unwrap().is_empty());
}

proptest! {
    #[test]
    fn merged_lookup_equals_linear_scan(
        ranges in prop::collection::vec((any::<bool>(), any::<bool>(), any::<u8>(), 0_u8..32), 0..96),
        v4_prefix in any::<u32>(),
        v6_prefix in any::<u128>(),
    ) {
        // A dense window generates adjacent intervals, overlaps, and gaps. Keep a random
        // high prefix per family so conversion exercises all bits of the addresses.
        let v4 = |low| Ipv4Addr::from_bits((v4_prefix & !255) | u32::from(low));
        let v6 = |low| Ipv6Addr::from_bits(((v6_prefix & !255) | u128::from(low)) | (1 << 127));
        let ranges: Vec<(IpAddr, IpAddr)> = ranges.into_iter().map(|(ipv6, mapped, start, length)| {
            let end = start.saturating_add(length);
            if ipv6 {
                (v6(start).into(), v6(end).into())
            } else if mapped {
                (v4(start).to_ipv6_mapped().into(), v4(end).to_ipv6_mapped().into())
            } else {
                (v4(start).into(), v4(end).into())
            }
        }).collect();
        let filter = IpFilter::from_ranges(ranges.iter().copied()).unwrap();
        for low in 0..=255 {
            for probe in [IpAddr::from(v4(low)), v4(low).to_ipv6_mapped().into(), v6(low).into()] {
                let normalized = probe.to_canonical();
                let expected = ranges.iter().any(|&(first, last)| {
                    let first = first.to_canonical();
                    let last = last.to_canonical();
                    first.is_ipv4() == normalized.is_ipv4() && first <= normalized && normalized <= last
                });
                prop_assert_eq!(filter.is_blocked(probe), expected, "{}", probe);
            }
        }
    }
}
