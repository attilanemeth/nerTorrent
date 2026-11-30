use std::net::{IpAddr, SocketAddr};

/// Computes the [BEP 40](https://www.bittorrent.org/beps/bep_0040.html) canonical
/// peer priority. Larger hashes rank higher. Returns None for different address
/// families. IPv4-mapped IPv6 addresses are treated as IPv4.
pub fn bep40_priority(local: SocketAddr, peer: SocketAddr) -> Option<u32> {
    let a = local.ip().to_canonical();
    let b = peer.ip().to_canonical();
    if a == b {
        return Some(hash_pair(
            local.port().to_be_bytes(),
            peer.port().to_be_bytes(),
        ));
    }
    match (a, b) {
        (IpAddr::V4(a), IpAddr::V4(b)) => Some(masked_priority(a.octets(), b.octets(), 2)),
        (IpAddr::V6(a), IpAddr::V6(b)) => Some(masked_priority(a.octets(), b.octets(), 6)),
        _ => None,
    }
}

pub(super) fn normalize(addr: SocketAddr) -> SocketAddr {
    match addr {
        SocketAddr::V4(_) => addr,
        SocketAddr::V6(mut addr) => match addr.ip().to_ipv4_mapped() {
            Some(ip) => SocketAddr::new(ip.into(), addr.port()),
            None => {
                addr.set_flowinfo(0);
                SocketAddr::V6(addr)
            }
        },
    }
}

pub(super) fn valid_endpoint(addr: SocketAddr) -> bool {
    let ip = addr.ip();
    addr.port() != 0
        && !ip.is_unspecified()
        && !ip.is_multicast()
        && !matches!(ip, IpAddr::V4(ip) if ip.is_broadcast())
}

fn masked_priority<const N: usize>(mut a: [u8; N], mut b: [u8; N], minimum: usize) -> u32 {
    let shared = a.iter().zip(&b).take_while(|(a, b)| a == b).count();
    // Keep the whole common prefix and the first octet where the addresses differ.
    for (a, b) in a.iter_mut().zip(&mut b).skip(minimum.max(shared + 1)) {
        *a &= 0x55;
        *b &= 0x55;
    }
    hash_pair(a, b)
}

fn hash_pair<const N: usize>(mut a: [u8; N], mut b: [u8; N]) -> u32 {
    if a > b {
        std::mem::swap(&mut a, &mut b);
    }
    let mut crc = !0u32;
    for byte in a.into_iter().chain(b) {
        crc = (crc >> 8) ^ CRC32C_TABLE[((crc as u8) ^ byte) as usize];
    }
    !crc
}

// Reflected Castagnoli polynomial. Precompute the table at compile time.
const CRC32C_TABLE: [u32; 256] = {
    let mut table = [0; 256];
    let mut index = 0;
    while index < table.len() {
        let mut crc = index as u32;
        let mut bit = 0;
        while bit < 8 {
            let mask = 0u32.wrapping_sub(crc & 1);
            crc = (crc >> 1) ^ (0x82f6_3b78 & mask);
            bit += 1;
        }
        table[index] = crc;
        index += 1;
    }
    table
};
