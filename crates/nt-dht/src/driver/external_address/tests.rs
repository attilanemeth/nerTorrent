#![allow(clippy::unwrap_used)]

use std::net::{Ipv4Addr, SocketAddr};

use super::*;

const A: IpAddr = IpAddr::V4(Ipv4Addr::new(84, 124, 73, 14));
const B: IpAddr = IpAddr::V4(Ipv4Addr::new(65, 23, 51, 170));

fn hint(reporter: &str, address: IpAddr, received_at: Instant) -> AddressHint {
    AddressHint {
        reporter: reporter.parse().unwrap(),
        address: SocketAddr::new(address, 0),
        received_at,
    }
}

#[test]
fn uses_distinct_ipv4_networks_and_only_emits_a_change_once() {
    let now = Instant::now();
    let mut votes = ExternalAddressVotes::new(ExternalAddressVoteConfig::default());
    assert_eq!(votes.poll(now, [hint("44.1.0.1:1", A, now)]), None);
    assert_eq!(
        votes.poll(
            now,
            [hint("44.1.0.1:2", A, now), hint("44.1.2.1:1", A, now),],
        ),
        None
    );
    assert_eq!(votes.poll(now, [hint("44.2.0.1:1", A, now)]), Some(A));
    assert_eq!(votes.poll(now, [hint("44.3.0.1:1", A, now)]), None);
    let now = now + VOTE_TTL;
    assert_eq!(
        votes.poll(
            now,
            [hint("44.1.0.1:1", A, now), hint("44.2.0.1:1", A, now)],
        ),
        None
    );
}

#[test]
fn uses_distinct_ipv6_networks() {
    let now = Instant::now();
    let mut votes = ExternalAddressVotes::new(ExternalAddressVoteConfig::default());
    let ip = "2001:4860:1000::1".parse().unwrap();
    assert_eq!(
        votes.poll(
            now,
            [
                hint("[2001:4860:1234::1]:1", ip, now),
                hint("[2001:4860:1234:5678::1]:1", ip, now),
            ],
        ),
        None
    );
    assert_eq!(
        votes.poll(now, [hint("[2001:4860:5678::1]:1", ip, now)]),
        Some(ip)
    );
}

#[test]
fn only_counts_public_unicast_reports_about_public_unicast_addresses() {
    let now = Instant::now();
    let mut votes = ExternalAddressVotes::new(ExternalAddressVoteConfig::default());
    let local = [10, 0, 0, 1].into();
    assert_eq!(
        votes.poll(
            now,
            [
                hint("10.0.0.1:1", A, now),
                hint("127.0.0.1:1", A, now),
                hint("100.64.0.1:1", A, now),
                hint("44.1.0.1:1", local, now),
                hint("44.1.0.1:1", A, now),
            ],
        ),
        None
    );
    assert_eq!(votes.ballots.len(), 1);
    assert_eq!(votes.poll(now, [hint("44.2.0.1:1", A, now)]), Some(A));

    let mut votes = ExternalAddressVotes::new(ExternalAddressVoteConfig::default());
    let v6 = "2001:4860:1000::1".parse().unwrap();
    assert_eq!(
        votes.poll(
            now,
            [
                hint("[::1]:1", v6, now),
                hint("[fd00::1]:1", v6, now),
                hint("[fe80::1]:1", v6, now),
            ],
        ),
        None
    );
    assert!(votes.ballots.is_empty());
}

#[test]
fn keeps_the_last_confirmation_through_ties_and_conflicting_repeats() {
    let now = Instant::now();
    let mut votes = ExternalAddressVotes::new(ExternalAddressVoteConfig::default());
    assert_eq!(
        votes.poll(
            now,
            [hint("44.1.0.1:1", A, now), hint("44.2.0.1:1", A, now)],
        ),
        Some(A)
    );
    assert_eq!(
        votes.poll(
            now,
            [
                hint("44.1.0.1:1", B, now),
                hint("44.2.0.1:1", B, now),
                hint("44.3.0.1:1", B, now),
                hint("44.4.0.1:1", B, now),
            ],
        ),
        None
    );
    assert_eq!(votes.poll(now, [hint("44.5.0.1:1", B, now)]), Some(B));
    assert_eq!(votes.poll(now, [hint("44.6.0.1:1", A, now)]), None);
    assert_eq!(votes.poll(now, [hint("44.7.0.1:1", A, now)]), Some(A));
    assert_eq!(votes.poll(now, []), None);
}

#[test]
fn an_initial_tie_has_no_winner() {
    let now = Instant::now();
    let mut votes = ExternalAddressVotes::new(ExternalAddressVoteConfig::default());
    assert_eq!(
        votes.poll(
            now,
            [
                hint("44.1.0.1:1", A, now),
                hint("44.2.0.1:1", A, now),
                hint("44.3.0.1:1", B, now),
                hint("44.4.0.1:1", B, now),
            ],
        ),
        None
    );
    assert_eq!(votes.poll(now, [hint("44.5.0.1:1", B, now)]), Some(B));
}

#[test]
fn expires_at_thirty_minutes_from_reception() {
    let received_at = Instant::now();
    let almost_expired = received_at + VOTE_TTL - Duration::from_secs(1);
    let expired = received_at + VOTE_TTL;
    let mut votes = ExternalAddressVotes::new(ExternalAddressVoteConfig::default());
    assert_eq!(
        votes.poll(almost_expired, [hint("44.1.0.1:1", A, received_at)]),
        None
    );
    assert_eq!(
        votes.poll(almost_expired, [hint("44.1.0.1:1", A, almost_expired)]),
        None
    );
    assert_eq!(
        votes.poll(
            expired,
            [
                hint("44.2.0.1:1", A, received_at),
                hint("44.3.0.1:1", A, expired),
            ],
        ),
        None
    );
    assert_eq!(
        votes.poll(expired, [hint("44.1.0.1:1", A, expired)]),
        Some(A)
    );
}

#[test]
fn full_table_preserves_admitted_ballots_until_expiry() {
    let first = Instant::now();
    let later = first + Duration::from_secs(1);
    let mut votes = ExternalAddressVotes::new(ExternalAddressVoteConfig {
        threshold: MAX_REPORTERS,
        ..ExternalAddressVoteConfig::default()
    });
    assert_eq!(votes.poll(first, [hint("44.0.0.1:1", A, first)]), None);
    let fillers = (1..MAX_REPORTERS as u8).map(|n| AddressHint {
        reporter: ([44, n, 0, 1], 1).into(),
        address: SocketAddr::new(A, 0),
        received_at: later,
    });
    assert_eq!(votes.poll(later, fillers), Some(A));
    assert_eq!(votes.poll(later, [hint("44.64.0.1:1", B, later)]), None);
    assert_eq!(votes.ballots.len(), MAX_REPORTERS);
    assert_eq!(votes.ballots.front().unwrap().received_at, first);
    assert_eq!(votes.ballots.back().unwrap().address, A);

    let expires = first + VOTE_TTL;
    assert_eq!(votes.poll(expires, [hint("44.64.0.1:1", B, expires)]), None);
    assert_eq!(votes.ballots.len(), MAX_REPORTERS);
    assert_eq!(votes.ballots.front().unwrap().received_at, later);
    assert_eq!(votes.ballots.back().unwrap().address, B);
}
