//! Address policy shared by peer discovery protocols.

use std::net::{IpAddr, Ipv6Addr};

/// The canonical IPv4 address or IPv6 /64 used to limit contacts from a single host.
#[must_use]
pub fn host_key(ip: IpAddr) -> IpAddr {
    match ip.to_canonical() {
        IpAddr::V6(v6) => Ipv6Addr::from_bits(v6.to_bits() & (u128::MAX << 64)).into(),
        ipv4 => ipv4,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scope {
    Unrestricted,
    Private,
    Shared,
    LinkLocal,
    Loopback,
    Unusable,
}

fn scope(ip: IpAddr) -> Scope {
    if ip.is_loopback() {
        return Scope::Loopback;
    }
    if ip.is_unspecified() || ip.is_multicast() {
        return Scope::Unusable;
    }
    match ip {
        IpAddr::V4(ip) if ip.is_broadcast() => Scope::Unusable,
        IpAddr::V4(ip) if ip.is_link_local() => Scope::LinkLocal,
        IpAddr::V4(ip) if ip.is_private() => Scope::Private,
        IpAddr::V4(ip) if matches!(ip.octets(), [100, 64..=127, ..]) => Scope::Shared,
        IpAddr::V6(ip) if ip.is_unicast_link_local() => Scope::LinkLocal,
        IpAddr::V6(ip) if ip.is_unique_local() || ip.segments()[0] & 0xffc0 == 0xfec0 => {
            Scope::Private
        }
        _ => Scope::Unrestricted,
    }
}

/// Whether a discovery reply may share `contact` with `requester`. Private, carrier-grade
/// NAT, link-local and loopback contacts require a requester in the same address scope.
#[must_use]
pub fn can_share_contact(contact: IpAddr, requester: IpAddr) -> bool {
    match scope(contact.to_canonical()) {
        Scope::Unrestricted => true,
        Scope::Unusable => false,
        contact_scope => contact_scope == scope(requester.to_canonical()),
    }
}
