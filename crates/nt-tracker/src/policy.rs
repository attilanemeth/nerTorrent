//! Tracker destination policy and peer address filtering.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use url::Url;

/// Policy shared by HTTP and UDP tracker clients. The default restricts non-public destinations.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TrackerPolicy {
    /// Allow non-public tracker destinations, including LAN trackers with custom paths or queries.
    ///
    /// With this disabled, the libtorrent-inspired exception permits exactly `/announce`
    /// with no query in the supplied URL. Client-generated announce parameters are still sent.
    /// A local HTTP scrape requires opt-in. Public-to-local redirects are always blocked.
    pub allow_local_trackers: bool,
}

impl TrackerPolicy {
    pub(crate) fn allows_local(self, url: &Url, previously_public: bool) -> bool {
        !previously_public && (self.allow_local_trackers || is_bare_announce(url))
    }
}

pub(crate) fn is_bare_announce(url: &Url) -> bool {
    url.path() == "/announce" && url.query().is_none()
}

/// Whether an endpoint from a public discovery source is eligible for a peer connection.
///
/// Use this on tracker, DHT and PEX results from public sources. IPv4-mapped IPv6
/// addresses and IPv4 addresses under the well-known NAT64 prefix are evaluated as IPv4.
/// LAN discovery and explicitly configured peers should apply their own policy.
#[must_use]
pub fn is_public_peer_addr(addr: SocketAddr) -> bool {
    addr.port() != 0 && is_public_ip(addr.ip())
}

pub(crate) fn is_public_ip(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(ip) => is_public_ipv4(ip),
        IpAddr::V6(ip) => match ip.segments() {
            // RFC 6052 embeds IPv4 in the low 32 bits of 64:ff9b::/96.
            [0x0064, 0xff9b, 0, 0, 0, 0, high, low] => {
                is_public_ipv4(Ipv4Addr::from((u32::from(high) << 16) | u32::from(low)))
            }
            [0x2001, 0..=0x01ff | 0x0db8, ..] | [0x2002, ..] | [0x3fff, 0..=0x0fff, ..] => false,
            [0x2000..=0x3fff, ..] => true,
            _ => false,
        },
    }
}

fn is_public_ipv4(ip: Ipv4Addr) -> bool {
    !matches!(
        ip.octets(),
        [0 | 10 | 127 | 224..=255, ..]
            | [100, 64..=127, ..]
            | [169, 254, ..]
            | [172, 16..=31, ..]
            | [192, 0, 0 | 2, _]
            | [192, 88, 99, _]
            | [192, 168, ..]
            | [198, 18 | 19, ..]
            | [198, 51, 100, _]
            | [203, 0, 113, _]
    )
}

/// Returns a tracker label for logs containing only the scheme, host and effective port.
/// Unparseable URLs and unsupported schemes return `None`.
#[must_use]
pub fn tracker_log_origin(raw: &str) -> Option<String> {
    log_origin(&Url::parse(raw).ok()?)
}

pub(crate) fn log_origin(url: &Url) -> Option<String> {
    if !matches!(url.scheme(), "http" | "https" | "udp") {
        return None;
    }
    Some(format!(
        "{}://{}:{}",
        url.scheme(),
        url.host_str()?,
        url.port_or_known_default()?
    ))
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn public_sources_reject_local_special_use_and_zero_port_endpoints() {
        for addr in [
            "0.0.0.0:80",
            "10.0.0.1:80",
            "100.64.0.1:80",
            "127.0.0.1:80",
            "169.254.169.254:80",
            "172.16.0.1:80",
            "192.168.0.1:80",
            "224.0.0.1:80",
            "8.8.8.8:0",
            "[::]:80",
            "[::1]:80",
            "[fc00::1]:80",
            "[fe80::1]:80",
            "[ff02::1]:80",
            "[::ffff:127.0.0.1]:80",
            "[64:ff9b::a00:1]:80",
            "[64:ff9b:1::808:808]:80",
        ] {
            assert!(!is_public_peer_addr(addr.parse().unwrap()), "{addr}");
        }
        for addr in [
            "8.8.8.8:80",
            "[2606:4700::1111]:80",
            "[::ffff:8.8.8.8]:80",
            "[64:ff9b::808:808]:80",
        ] {
            assert!(is_public_peer_addr(addr.parse().unwrap()), "{addr}");
        }
    }

    #[test]
    fn bare_announce_uses_the_normalized_path() {
        let mut url = Url::parse("https://tracker.example").unwrap();
        url.set_path("announce");
        assert!(TrackerPolicy::default().allows_local(&url, false));
    }

    proptest! {
        #[test]
        fn mapped_ipv4_has_the_same_peer_policy(octets in any::<[u8; 4]>(), port in any::<u16>()) {
            let ip = std::net::Ipv4Addr::from(octets);
            prop_assert_eq!(
                is_public_peer_addr((ip, port).into()),
                is_public_peer_addr((ip.to_ipv6_mapped(), port).into())
            );
        }

        #[test]
        fn only_opt_in_or_bare_announce_can_allow_local_addresses(
            path in prop_oneof![
                Just("/announce".to_owned()),
                Just("announce".to_owned()),
                "[a-zA-Z0-9/_-]{0,40}",
            ],
            query in prop::option::of("[a-zA-Z0-9_=&]{0,40}"),
            opt_in in any::<bool>(),
            previously_public in any::<bool>(),
        ) {
            let mut url = Url::parse("https://tracker.example").unwrap();
            url.set_path(&path);
            url.set_query(query.as_deref());
            let policy = TrackerPolicy { allow_local_trackers: opt_in };
            let expected = !previously_public
                && (opt_in || (matches!(path.as_str(), "/announce" | "announce") && query.is_none()));
            prop_assert_eq!(policy.allows_local(&url, previously_public), expected);
        }
    }
}
