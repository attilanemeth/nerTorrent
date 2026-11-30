#![no_main]

use std::fmt::Write as _;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use libfuzzer_sys::fuzz_target;
use nt_net::ipfilter::{IpFilter, MAX_REPORTED_ERRORS};

fuzz_target!(|bytes: &[u8]| {
    let (filter, report) = IpFilter::parse(bytes);
    assert_eq!(report.lines, report.ranges + report.skipped);
    assert!(report.first_errors.len() <= MAX_REPORTED_ERRORS);
    assert!(filter.len() <= report.ranges);

    if bytes.len() <= 16 * 1024 {
        // Compare the combined filter with a linear scan of the unmerged rules.
        // Parsing a physical line in isolation yields at most one range.
        let probes = raw_probes(bytes);
        let mut expected = [false; 5];
        for (index, line) in bytes.split_inclusive(|&byte| byte == b'\n').enumerate() {
            let (rule, _) = if index > 0 && line.starts_with(b"\xef\xbb\xbf") {
                // Preserve the non-initial BOM as part of the line.
                IpFilter::parse(&[b"\n".as_slice(), line].concat())
            } else {
                IpFilter::parse(line)
            };
            for (hit, probe) in expected.iter_mut().zip(probes) {
                *hit |= rule.is_blocked(probe);
            }
        }
        for (probe, hit) in probes.into_iter().zip(expected) {
            assert_eq!(filter.is_blocked(probe), hit);
        }
    }

    // Byte-derived valid rules exercise hits, gaps and overlap even with an empty corpus.
    let mut input = String::new();
    let mut ranges = Vec::new();
    for &[mode, start, length] in bytes.as_chunks::<3>().0.iter().take(32) {
        let end = start.saturating_add(length & 15);
        let ipv4 = |low| Ipv4Addr::new(192, 0, 2, low);
        let ipv6 = |low: u8| Ipv6Addr::from_bits((0x2001_0db8 << 96) | u128::from(low));
        let (first, last): (IpAddr, IpAddr) = match mode % 4 {
            0 => (ipv4(start).into(), ipv4(end).into()),
            1 => (ipv6(start).into(), ipv6(end).into()),
            2 => (ipv4(start).into(), ipv4(start).into()),
            _ => (ipv6(start).into(), ipv6(start).into()),
        };
        match mode % 4 {
            0 => writeln!(input, "{first}-{last},126,dat").unwrap(),
            1 => writeln!(input, "name:part:{first}-{last}").unwrap(),
            2 => writeln!(input, "{first}/32").unwrap(),
            _ => writeln!(input, "{first}").unwrap(),
        }
        ranges.push((first, last));
    }
    let (filter, report) = IpFilter::parse(input.as_bytes());
    assert_eq!(report.ranges, ranges.len());
    for &(first, last) in ranges.iter().take(4) {
        for probe in [before(first), first, last] {
            let expected = ranges
                .iter()
                .any(|&(start, end)| start <= probe && probe <= end);
            assert_eq!(filter.is_blocked(probe), expected);
            if let IpAddr::V4(probe) = probe {
                assert_eq!(filter.is_blocked(probe.to_ipv6_mapped().into()), expected);
            }
        }
    }
});

fn raw_probes(bytes: &[u8]) -> [IpAddr; 5] {
    let mut bits = [0; 16];
    for (slot, &byte) in bits.iter_mut().zip(bytes) {
        *slot = byte;
    }
    let ipv4 = Ipv4Addr::new(bits[0], bits[1], bits[2], bits[3]);
    [
        ipv4.into(),
        ipv4.to_ipv6_mapped().into(),
        Ipv6Addr::from(bits).into(),
        Ipv4Addr::UNSPECIFIED.into(),
        Ipv6Addr::LOCALHOST.into(),
    ]
}

fn before(address: IpAddr) -> IpAddr {
    match address {
        IpAddr::V4(address) => Ipv4Addr::from_bits(address.to_bits().saturating_sub(1)).into(),
        IpAddr::V6(address) => Ipv6Addr::from_bits(address.to_bits().saturating_sub(1)).into(),
    }
}
