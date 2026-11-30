//! Run with `cargo bench -p nt-bench --bench ipfilter`.

#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used)]

use std::fmt::Write as _;
use std::hint::black_box;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use nt_net::ipfilter::IpFilter;

const RULES: u32 = 1_000_000;
const PROBES: u32 = 4096;
const V6_PREFIX: u128 = 0x2001_0db8 << 96;

fn ipfilter(c: &mut Criterion) {
    let mut input = String::new();
    // Coprime multiplier gives a reproducible permutation that requires sorting.
    for index in 0..RULES {
        let rule = (u64::from(index) * 499_979 % u64::from(RULES)) as u32;
        let first = rule * 4;
        let v4 = Ipv4Addr::from_bits(first);
        let last_v4 = Ipv4Addr::from_bits(first + 1);
        match rule % 4 {
            0 | 1 => writeln!(input, "{v4} - {last_v4}, 000, example").unwrap(),
            2 => writeln!(input, "label:example:{v4}-{last_v4}").unwrap(),
            _ => writeln!(
                input,
                "{}/127",
                Ipv6Addr::from_bits(V6_PREFIX | u128::from(first))
            )
            .unwrap(),
        }
    }
    let (filter, report) = IpFilter::parse(input.as_bytes());
    assert_eq!(report.ranges, RULES as usize);
    assert_eq!(filter.len(), RULES as usize);

    let mut parse = c.benchmark_group("ipfilter/parse");
    parse.throughput(Throughput::Bytes(input.len() as u64));
    parse.bench_function("1m_mixed_rules", |b| {
        b.iter(|| IpFilter::parse(black_box(input.as_bytes())))
    });
    parse.finish();

    let mut lookup = c.benchmark_group("ipfilter/lookup");
    lookup.throughput(Throughput::Elements(u64::from(PROBES)));
    for (name, family) in [("ipv4", 0), ("ipv4_mapped", 1), ("ipv6", 3)] {
        let probes: Vec<IpAddr> = (0..PROBES)
            .map(|index| {
                let rule = (index * 39_913 % (RULES / 4)) * 4 + family;
                let address = rule * 4 + (index % 2) * 2;
                let v4 = Ipv4Addr::from_bits(address);
                match family {
                    0 => v4.into(),
                    1 => v4.to_ipv6_mapped().into(),
                    _ => Ipv6Addr::from_bits(V6_PREFIX | u128::from(address)).into(),
                }
            })
            .collect();
        assert_eq!(
            probes
                .iter()
                .filter(|&&address| filter.is_blocked(address))
                .count(),
            PROBES as usize / 2
        );
        lookup.bench_function(name, |b| {
            b.iter(|| {
                black_box(&probes)
                    .iter()
                    .filter(|&&address| filter.is_blocked(address))
                    .count()
            });
        });
    }
    lookup.finish();
}

criterion_group!(benches, ipfilter);
criterion_main!(benches);
