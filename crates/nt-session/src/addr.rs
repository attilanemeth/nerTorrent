//! Which addresses are worth talking to when they come from a public source.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// Whether `ip` is a globally routable unicast address: not private, loopback, link-local,
/// multicast, unspecified, broadcast, documentation, shared (CGNAT), benchmarking or
/// reserved. IPv4-mapped IPv6 addresses are judged as the IPv4 address they carry.
pub(crate) fn is_public(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(ip) => is_public_v4(ip),
        IpAddr::V6(ip) => is_public_v6(ip),
    }
}

/// The key under which addresses count as the same host for bans and per-IP limits: the
/// canonical address for IPv4 (and IPv4-mapped IPv6), the /64 prefix for IPv6 (a host or a
/// subscriber normally holds a whole /64 and can pick any address in it, privacy extensions
/// included). Loopback is left as is.
pub(crate) fn host_key(ip: IpAddr) -> IpAddr {
    let ip = ip.to_canonical();
    if ip.is_loopback() {
        ip
    } else {
        nt_core::net::host_key(ip)
    }
}

/// `addr` with a canonical (not IPv4-mapped) IP.
pub(crate) fn canonical(addr: std::net::SocketAddr) -> std::net::SocketAddr {
    std::net::SocketAddr::new(addr.ip().to_canonical(), addr.port())
}

fn is_public_v4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    !(ip.is_private()
        || ip.is_loopback()
        || ip.is_link_local()
        || ip.is_unspecified()
        || ip.is_broadcast()
        || ip.is_documentation()
        || ip.is_multicast()
        || a == 0
        // Shared address space (carrier-grade NAT), 100.64.0.0/10.
        || (a == 100 && (b & 0xc0) == 0x40)
        // IETF protocol assignments, 192.0.0.0/24.
        || (a == 192 && b == 0 && c == 0)
        // Benchmarking, 198.18.0.0/15.
        || (a == 198 && (b & 0xfe) == 18)
        // Reserved, 240.0.0.0/4.
        || a >= 240)
}

fn is_public_v6(ip: Ipv6Addr) -> bool {
    let s = ip.segments();
    // Only global unicast, 2000::/3, can be a peer on the internet; this leaves out
    // loopback, unspecified, multicast, unique-local, link-local, site-local, NAT64
    // (64:ff9b::/96) and everything reserved.
    if (s[0] & 0xe000) != 0x2000 {
        return false;
    }
    // IETF protocol assignments, 2001::/23 (Teredo, benchmarking, ORCHID, ...).
    if s[0] == 0x2001 && s[1] < 0x0200 {
        return false;
    }
    // Documentation: 2001:db8::/32 and 3fff::/20.
    if (s[0] == 0x2001 && s[1] == 0x0db8) || (s[0] == 0x3fff && s[1] < 0x1000) {
        return false;
    }
    // 6to4 (2002::/16) carries an IPv4 address: it must be public itself.
    if s[0] == 0x2002 {
        let v4 = Ipv4Addr::new((s[1] >> 8) as u8, s[1] as u8, (s[2] >> 8) as u8, s[2] as u8);
        return is_public_v4(v4);
    }
    true
}

/// Whether a tracker URL points at a machine on the local network: an IP literal that is
/// not public, `localhost`, or a conventional local-network name. Peers such a tracker
/// returns may be private addresses too.
pub(crate) fn url_is_local(url: &str) -> bool {
    let Some(host) = url_host(url) else {
        return false;
    };
    if let Ok(ip) = host.parse::<IpAddr>() {
        return !is_public(ip);
    }
    let host = host.to_ascii_lowercase();
    let host = host.trim_end_matches('.');
    // A single-label name (a container or NAS host name) is resolved on the local network.
    !host.contains('.')
        || host == "localhost"
        || [".localhost", ".local", ".lan", ".internal", ".home.arpa"]
            .iter()
            .any(|s| host.ends_with(s))
}

/// The host part of `scheme://[user@]host[:port]/...`, without brackets of an IPv6 literal.
fn url_host(url: &str) -> Option<&str> {
    let rest = url.split_once("://")?.1;
    let authority = rest.split(['/', '?', '#']).next()?;
    let authority = authority.rsplit('@').next()?;
    if let Some(v6) = authority.strip_prefix('[') {
        return v6.split_once(']').map(|(h, _)| h);
    }
    Some(authority.split(':').next()?).filter(|h| !h.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(s: &str) -> bool {
        is_public(s.parse().unwrap())
    }

    #[test]
    fn host_key_groups_v6_by_64_and_unmaps_v4() {
        let k = |s: &str| host_key(s.parse().unwrap());
        assert_eq!(k("2001:db8:1:2::1"), k("2001:db8:1:2:aaaa:bbbb:cccc:dddd"));
        assert_ne!(k("2001:db8:1:2::1"), k("2001:db8:1:3::1"));
        assert_eq!(k("::ffff:1.2.3.4"), k("1.2.3.4"));
        assert_eq!(k("::1"), k("::1"));
        assert_ne!(k("::1"), k("::2"), "loopback keeps its own address");
    }

    #[test]
    fn public_addresses_pass() {
        assert!(p("93.184.216.34"));
        assert!(p("8.8.8.8"));
        assert!(p("2606:2800:220:1:248:1893:25c8:1946"));
        assert!(p("::ffff:93.184.216.34"));
        assert!(p("2002:5db8:d822::1"), "6to4 of a public address");
        assert!(p("2001:200::1") && p("2a00:1450:4001::1") && p("2400:cb00::1"));
    }

    #[test]
    fn every_non_public_v4_range_is_refused() {
        for a in [
            "10.1.2.3",
            "172.16.0.1",
            "172.31.255.255",
            "192.168.1.1",
            "127.0.0.1",
            "127.9.9.9",
            "169.254.169.254",
            "224.0.0.1",
            "239.255.255.250",
            "0.0.0.0",
            "0.1.2.3",
            "255.255.255.255",
            "192.0.2.1",
            "198.51.100.7",
            "203.0.113.9",
            "100.64.0.1",
            "100.127.255.255",
            "192.0.0.8",
            "198.18.0.1",
            "198.19.255.255",
            "240.0.0.1",
        ] {
            assert!(!p(a), "{a} must not be public");
        }
        // Neighbours of the shared and benchmarking ranges stay public.
        assert!(p("100.63.255.255") && p("100.128.0.1") && p("198.17.0.1") && p("198.20.0.1"));
        assert!(p("172.32.0.1") && p("172.15.0.1"));
    }

    #[test]
    fn every_non_public_v6_range_is_refused() {
        for a in [
            "::1",
            "::",
            "ff02::1",
            "fc00::1",
            "fd12:3456::1",
            "fe80::1",
            "fec0::1",
            "2001:db8::1",
            "2001:db8:ffff::2",
            "2001:0:4136:e378:8000:63bf:3fff:fdd2",
            "2001:2::1",
            "64:ff9b::a00:1",
            "2002:0a00:0001::1",
            "2002:c0a8:0101::1",
            "2002:7f00:1::1",
            "3fff::1",
            "8000::1",
        ] {
            assert!(!p(a), "{a} must not be public");
        }
    }

    #[test]
    fn v4_mapped_addresses_are_judged_as_v4() {
        for a in [
            "::ffff:127.0.0.1",
            "::ffff:10.0.0.1",
            "::ffff:192.168.0.9",
            "::ffff:169.254.1.1",
            "::ffff:0.0.0.0",
            "::ffff:224.0.0.1",
            "::ffff:203.0.113.1",
        ] {
            assert!(!p(a), "{a} must not be public");
        }
    }

    #[test]
    fn local_tracker_urls() {
        for u in [
            "http://127.0.0.1:8080/announce",
            "http://10.0.0.5/announce",
            "udp://192.168.1.2:6969/announce",
            "http://[::1]:80/announce",
            "http://localhost:6969/announce",
            "http://tracker.lan/announce",
            "http://tracker/announce",
            "http://user:pw@127.0.0.1/announce",
        ] {
            assert!(url_is_local(u), "{u}");
        }
        for u in [
            "http://tracker.example.org/announce",
            "udp://93.184.216.34:6969/announce",
            "http://[2606:2800::1]/announce",
            "http://127.0.0.1.evil.example/announce",
            "garbage",
            "http:///announce",
        ] {
            assert!(!url_is_local(u), "{u}");
        }
    }
}
