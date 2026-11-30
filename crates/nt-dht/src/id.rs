//! The 160-bit DHT address space and BEP 42 node ID rules.

use std::{cmp::Ordering, net::IpAddr};

/// A big-endian 160-bit node identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct NodeId(
    /// The identifier bytes in network order.
    pub [u8; 20],
);

impl From<[u8; 20]> for NodeId {
    fn from(bytes: [u8; 20]) -> Self {
        Self(bytes)
    }
}

/// A 160-bit torrent key in the same address space as node IDs.
pub type InfoHash = NodeId;

impl NodeId {
    /// Builds a BEP 42 ID from the external IP and 20 caller-supplied random bytes.
    /// The last byte supplies the BEP 42 salt and remains intact.
    pub fn for_ip(ip: IpAddr, mut random: [u8; 20]) -> Self {
        let prefix = ip_prefix(ip, random[19]);
        random[..2].copy_from_slice(&prefix[..2]);
        random[2] = (prefix[2] & 0xf8) | (random[2] & 7);
        Self(random)
    }

    /// Checks the 21-bit BEP 42 prefix, allowing private, link-local and loopback IPs.
    pub fn is_valid_for_ip(self, ip: IpAddr) -> bool {
        let exempt = match ip.to_canonical() {
            IpAddr::V4(ip) => ip.is_private() || ip.is_link_local() || ip.is_loopback(),
            IpAddr::V6(ip) => {
                ip.is_unique_local() || ip.is_unicast_link_local() || ip.is_loopback()
            }
        };
        if exempt {
            return true;
        }
        let prefix = ip_prefix(ip, self.0[19]);
        self.0[..2] == prefix[..2] && (self.0[2] ^ prefix[2]) & 0xf8 == 0
    }

    /// Returns the XOR distance, in lexicographically sortable big-endian order.
    pub fn distance(self, other: Self) -> [u8; 20] {
        std::array::from_fn(|i| self.0[i] ^ other.0[i])
    }

    /// Counts common high-order bits (160 for identical IDs).
    pub fn common_prefix_len(self, other: Self) -> usize {
        for (index, (a, b)) in self.0.into_iter().zip(other.0).enumerate() {
            if a != b {
                return index * 8 + (a ^ b).leading_zeros() as usize;
            }
        }
        160
    }

    /// Returns the first differing bit index, with 0 denoting the furthest bucket.
    pub fn bucket_index(self, other: Self) -> Option<usize> {
        let prefix = self.common_prefix_len(other);
        (prefix < 160).then_some(prefix)
    }

    /// Compares two IDs by their XOR distance to this target.
    pub fn compare_distance(self, a: Self, b: Self) -> Ordering {
        self.distance(a).cmp(&self.distance(b))
    }
}

fn ip_prefix(ip: IpAddr, salt: u8) -> [u8; 4] {
    let salt = salt & 7;
    let crc = match ip.to_canonical() {
        IpAddr::V4(ip) => {
            crc32c(&((u32::from(ip) & 0x030f_3fff) | (u32::from(salt) << 29)).to_be_bytes())
        }
        IpAddr::V6(ip) => crc32c(
            &(((u128::from(ip) >> 64) as u64 & 0x0103_070f_1f3f_7fff) | (u64::from(salt) << 61))
                .to_be_bytes(),
        ),
    };
    crc.to_be_bytes()
}

fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = 0u32.wrapping_sub(crc & 1);
            crc = (crc >> 1) ^ (0x82f6_3b78 & mask);
        }
    }
    !crc
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::net::Ipv4Addr;

    #[test]
    fn bep42_vectors() {
        for (ip, salt, prefix) in [
            ([124, 31, 75, 21], 1, [0x5f, 0xbf, 0xbf]),
            ([21, 75, 31, 124], 86, [0x5a, 0x3c, 0xe9]),
            ([65, 23, 51, 170], 22, [0xa5, 0xd4, 0x32]),
            ([84, 124, 73, 14], 65, [0x1b, 0x03, 0x21]),
            ([43, 213, 53, 83], 90, [0xe5, 0x6f, 0x6c]),
        ] {
            let ip = Ipv4Addr::from(ip).into();
            let mut entropy = [0; 20];
            entropy[2] = prefix[2] & 7;
            entropy[19] = salt;
            let mut id = NodeId::for_ip(ip, entropy);
            assert_eq!(id.0[..3], prefix);
            assert_eq!(id.0[19], salt);
            assert!(id.is_valid_for_ip(ip));
            id.0[2] ^= 8;
            assert!(!id.is_valid_for_ip(ip));
        }
    }

    #[test]
    fn ipv6_uses_only_the_network_prefix() -> Result<(), std::net::AddrParseError> {
        let ip = "2001:4860:1234:5678::1".parse()?;
        let mut entropy = [0; 20];
        entropy[19] = 3;
        let id = NodeId::for_ip(ip, entropy);
        assert_eq!(crc32c(b"123456789"), 0xe306_9283);
        assert!(id.is_valid_for_ip("2001:4860:1234:5678::2".parse()?));
        assert!(!id.is_valid_for_ip("2001:4860:1234:5679::2".parse()?));
        for ip in [
            "127.1.2.3",
            "10.0.0.1",
            "172.16.0.1",
            "192.168.0.1",
            "169.254.0.1",
            "::1",
            "fd00::1",
            "fe80::1",
            "::ffff:192.168.0.1",
        ] {
            assert!(NodeId::default().is_valid_for_ip(ip.parse()?));
        }
        Ok(())
    }

    proptest! {
        #[test]
        fn xor_metric(a: [u8; 20], b: [u8; 20], c: [u8; 20]) {
            let (a, b, c) = (NodeId(a), NodeId(b), NodeId(c));
            let (ab, ac, bc) = (a.distance(b), a.distance(c), b.distance(c));
            prop_assert_eq!(ab, b.distance(a));
            prop_assert_eq!(a.distance(a), [0; 20]);
            prop_assert_eq!(ab == [0; 20], a == b);
            prop_assert_eq!(a.compare_distance(b, c), ab.cmp(&ac));
            let mut sum = [0; 20];
            let mut carry = 0u16;
            for i in (0..20).rev() {
                carry += u16::from(ac[i]) + u16::from(bc[i]);
                sum[i] = carry as u8;
                carry >>= 8;
            }
            prop_assert!(carry != 0 || ab <= sum);
            prop_assert!(a.common_prefix_len(b) >= a.common_prefix_len(c).min(b.common_prefix_len(c)));
            prop_assert_eq!(a.bucket_index(b), b.bucket_index(a));
        }
    }
}
