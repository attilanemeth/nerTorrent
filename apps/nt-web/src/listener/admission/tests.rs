use std::net::Ipv4Addr;

use super::*;

fn remote(host: u8) -> Peer {
    Peer::from(IpAddr::V4(Ipv4Addr::new(192, 0, 2, host)))
}

fn admit_authenticated(admission: &mut Admission, peer: Peer, free: usize) {
    assert!(admission.admit(peer, free));
    if let Peer::Remote(key) = peer {
        admission.authenticate(key);
    }
}

#[test]
fn unauthenticated_connections_cannot_fill_the_server() {
    let mut admission = Admission::default();
    let mut admitted = 0;
    for host in 1..=3 {
        for _ in 0..16 {
            admitted += usize::from(admission.admit(remote(host), 64 - admitted));
        }
    }
    assert_eq!(admitted, 24, "three keys can hold eight slots each");
    assert!(!admission.admit(remote(7), 64 - admitted));
    assert!(admission.admit(Peer::Loopback, 64 - admitted));

    let Peer::Remote(key) = remote(1) else {
        unreachable!("remote fixture");
    };
    admission.authenticate(key);
    assert!(admission.admit(remote(7), 64 - admitted - 1));
    admission.disconnect(key, true);
    assert!(!admission.admit(remote(8), 64 - admitted));
    admission.disconnect(key, false);
    assert!(admission.admit(remote(8), 64 - admitted + 1));
}

#[test]
fn authenticated_connections_keep_the_per_key_limit_and_loopback_reserve() {
    let mut admission = Admission::default();
    let mut free = 64;
    for (host, limit) in [(1, 16), (2, 16), (3, 16), (4, 8)] {
        for _ in 0..limit {
            admit_authenticated(&mut admission, remote(host), free);
            free -= 1;
        }
        assert!(!admission.admit(remote(host), free));
    }
    assert!(!admission.admit(remote(5), free));
    assert_eq!(free, 8);
    while free > 0 {
        assert!(admission.admit(Peer::Loopback, free));
        free -= 1;
    }
    assert!(!admission.admit(Peer::Loopback, free));
}

#[test]
fn authentication_releases_the_key_quota_and_disconnect_removes_the_key() {
    let mut admission = Admission::default();
    let peer = remote(1);
    let Peer::Remote(key) = peer else {
        unreachable!("remote fixture");
    };
    for free in (57..=64).rev() {
        assert!(admission.admit(peer, free));
    }
    assert!(!admission.admit(peer, 56));
    admission.authenticate(key);
    assert!(admission.admit(peer, 56));
    assert!(!admission.admit(peer, 55));
    for _ in 0..8 {
        admission.disconnect(key, false);
    }
    admission.disconnect(key, true);
    assert!(admission.keys.is_empty());
    assert!(admission.admit(peer, 64));
}

#[test]
fn ipv6_peers_share_slots_per_64_prefix() {
    let mut admission = Admission::default();
    let peer = |ip: &str| Peer::from(ip.parse::<IpAddr>().expect("address"));
    let first = peer("2001:db8:1:2::1");
    let same_prefix = peer("2001:db8:1:2:ffff::9");
    let other_prefix = peer("2001:db8:1:3::1");
    for free in (57..=64).rev() {
        assert!(admission.admit(first, free));
    }
    assert!(!admission.admit(same_prefix, 56));
    assert!(admission.admit(other_prefix, 56));

    let mut admission = Admission::default();
    for free in (49..=64).rev() {
        admit_authenticated(&mut admission, first, free);
    }
    assert!(!admission.admit(same_prefix, 48));
    assert!(admission.admit(other_prefix, 48));
    assert!(admission.admit(peer("::ffff:127.0.0.1"), 47));
}
