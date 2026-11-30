use std::net::IpAddr;

use sha1::{Digest, Sha1};

use crate::krpc::BLOOM_BYTES;

const BLOOM_BITS: usize = BLOOM_BYTES * 8;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BloomFilter([u8; BLOOM_BYTES]);

impl Default for BloomFilter {
    fn default() -> Self {
        Self([0; BLOOM_BYTES])
    }
}

impl BloomFilter {
    pub(crate) fn insert(&mut self, ip: IpAddr) {
        let hash = match ip {
            IpAddr::V4(ip) => Sha1::digest(ip.octets()),
            IpAddr::V6(ip) => Sha1::digest(ip.octets()),
        };
        for bytes in [[hash[0], hash[1]], [hash[2], hash[3]]] {
            let index = usize::from(u16::from_le_bytes(bytes)) % BLOOM_BITS;
            self.0[index / 8] |= 1 << (index % 8);
        }
    }

    pub(crate) fn bytes(&self) -> &[u8; BLOOM_BYTES] {
        &self.0
    }

    pub(crate) fn merge(&mut self, other: &[u8; BLOOM_BYTES]) {
        for (byte, other) in self.0.iter_mut().zip(other) {
            *byte |= other;
        }
    }

    pub(crate) fn estimate(&self) -> Option<f64> {
        let zeros: u32 = self.0.iter().map(|byte| byte.count_zeros()).sum();
        if zeros == 0 {
            return None;
        }
        let m = BLOOM_BITS as f64;
        Some((f64::from(zeros) / m).ln() / (2.0 * (-1.0 / m).ln_1p()))
    }
}

/// Rounded BEP 33 estimates of unique IP addresses.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ScrapeEstimates {
    /// Seed IPs, or `None` if the filter was missing or saturated.
    pub seeds: Option<u32>,
    /// Non-seed IPs, or `None` if the filter was missing or saturated.
    pub peers: Option<u32>,
}

/// The union of BEP 33 filters used to estimate a swarm's seed and non-seed counts.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScrapeFilters(Option<Box<Filters>>);

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Filters {
    seeds: Option<BloomFilter>,
    peers: Option<BloomFilter>,
}

impl ScrapeFilters {
    /// The combined `BFsd` bits, if a seed filter was available.
    pub fn seeds(&self) -> Option<&[u8; BLOOM_BYTES]> {
        Some(self.0.as_ref()?.seeds.as_ref()?.bytes())
    }

    /// The combined `BFpe` bits, if a non-seed filter was available.
    pub fn peers(&self) -> Option<&[u8; BLOOM_BYTES]> {
        Some(self.0.as_ref()?.peers.as_ref()?.bytes())
    }

    /// Estimates counts from the union, preserving the distinction between
    /// a missing filter and a received, empty filter.
    pub fn estimates(&self) -> ScrapeEstimates {
        let Some(filters) = &self.0 else {
            return ScrapeEstimates::default();
        };
        let estimate = |filter: &Option<BloomFilter>| {
            filter
                .as_ref()
                .and_then(BloomFilter::estimate)
                .map(|count| count.round() as u32)
        };
        ScrapeEstimates {
            seeds: estimate(&filters.seeds),
            peers: estimate(&filters.peers),
        }
    }

    pub(crate) fn merge(
        &mut self,
        seeds: Option<&[u8; BLOOM_BYTES]>,
        peers: Option<&[u8; BLOOM_BYTES]>,
    ) {
        if seeds.is_none() && peers.is_none() {
            return;
        }
        let filters = self.0.get_or_insert_with(Box::default);
        if let Some(seeds) = seeds {
            filters
                .seeds
                .get_or_insert_with(BloomFilter::default)
                .merge(seeds);
        }
        if let Some(peers) = peers {
            filters
                .peers
                .get_or_insert_with(BloomFilter::default)
                .merge(peers);
        }
    }

    pub(crate) fn union(mut self, other: Self) -> Self {
        if self.0.is_none() {
            return other;
        }
        self.merge(other.seeds(), other.peers());
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr};

    #[test]
    fn bep33_published_vector() {
        let mut filter = BloomFilter::default();
        for host in 0..=255 {
            filter.insert(Ipv4Addr::new(192, 0, 2, host).into());
        }
        for host in 0..=0x3e7 {
            filter.insert(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, host).into());
        }

        // BEP 33, Test Vectors (public domain).
        let published = "
            F6C3F5EA A07FFD91 BDE89F77 7F26FB2B FF37BDB8 FB2BBAA2 FD3DDDE7 BACFFF75 EE7CCBAE
            FE5EEDB1 FBFAFF67 F6ABFF5E 43DDBCA3 FD9B9FFD F4FFD3E9 DFF12D1B DF59DB53 DBE9FA5B
            7FF3B8FD FCDE1AFB 8BEDD7BE 2F3EE71E BBBFE93B CDEEFE14 8246C2BC 5DBFF7E7 EFDCF24F
            D8DC7ADF FD8FFFDF DDFFF7A4 BBEEDF5C B95CE81F C7FCFF1F F4FFFFDF E5F7FDCB B7FD79B3
            FA1FC77B FE07FFF9 05B7B7FF C7FEFEFF E0B8370B B0CD3F5B 7F2BD93F EB4386CF DD6F7FD5
            BFAF2E9E BFFFFEEC D67ADBF7 C67F17EF D5D75EBA 6FFEBA7F FF47A91E B1BFBB53 E8ABFB57
            62ABE8FF 237279BF EFBFEEF5 FFC5FEBF DFE5ADFF ADFEE1FB 737FFFFB FD9F6AEF FEEE76B6
            FD8F72EF";
        let expected: Vec<_> = published
            .split_whitespace()
            .flat_map(|word| {
                (0..8)
                    .step_by(2)
                    .map(move |i| u8::from_str_radix(&word[i..i + 2], 16).unwrap())
            })
            .collect();
        assert_eq!(filter.bytes().as_slice(), expected);
        // The published decimal is truncated; the formula gives 1224.930889…
        let estimate = filter.estimate().expect("unsaturated vector");
        assert!((estimate - 1224.9308).abs() < 0.0001, "{estimate}");
    }

    #[test]
    fn empty_and_saturated_filters() {
        let mut filter = BloomFilter::default();
        assert_eq!(filter.estimate(), Some(0.0));
        filter.merge(&[0xff; BLOOM_BYTES]);
        assert_eq!(filter.estimate(), None);
    }

    #[test]
    fn union_ors_filters_without_double_counting() {
        let mut a = ScrapeFilters::default();
        a.merge(Some(&[0b0000_1111; BLOOM_BYTES]), None);
        let mut b = ScrapeFilters::default();
        b.merge(Some(&[0b0011_1100; BLOOM_BYTES]), Some(&[1; BLOOM_BYTES]));

        let union = a.clone().union(b.clone());
        assert_eq!(union.seeds(), Some(&[0b0011_1111; BLOOM_BYTES]));
        assert_eq!(union.peers(), Some(&[1; BLOOM_BYTES]));
        // The same filter seen through both families counts once.
        assert_eq!(a.clone().union(a.clone()), a);
        // A missing family contributes nothing in either order.
        assert_eq!(ScrapeFilters::default().union(b.clone()), b);
        assert_eq!(b.clone().union(ScrapeFilters::default()), b);
        assert_eq!(
            ScrapeFilters::default()
                .union(ScrapeFilters::default())
                .estimates(),
            ScrapeEstimates::default()
        );
    }
}
