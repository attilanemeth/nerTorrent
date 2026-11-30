use std::{
    collections::{BTreeMap, VecDeque},
    net::IpAddr,
    time::{Duration, Instant},
};

use crate::node::AddressHint;

const MAX_REPORTERS: usize = 64;
const VOTE_TTL: Duration = Duration::from_mins(30);

/// BEP 42 external-address voting policy for a DHT driver.
#[derive(Debug, Clone, Copy)]
pub struct ExternalAddressVoteConfig {
    /// Number of agreeing public reporter networks required for a quorum.
    /// Defaults to two and is clamped to 1..=64.
    pub threshold: usize,
    /// Apply a newly confirmed IP through the driver's in-place rekey.
    /// Defaults to false so the caller can decide how to apply the vote.
    pub auto_rekey: bool,
}

impl Default for ExternalAddressVoteConfig {
    fn default() -> Self {
        Self {
            threshold: 2,
            auto_rekey: false,
        }
    }
}

#[derive(Debug)]
pub(super) struct ExternalAddressVotes {
    config: ExternalAddressVoteConfig,
    ballots: VecDeque<Ballot>,
    confirmed_ip: Option<IpAddr>,
}

#[derive(Debug)]
struct Ballot {
    network: ReporterNetwork,
    address: IpAddr,
    received_at: Instant,
}

#[derive(Debug, PartialEq, Eq)]
enum ReporterNetwork {
    V4([u8; 2]),
    V6([u16; 3]),
}

impl ReporterNetwork {
    fn of(ip: IpAddr) -> Self {
        match ip {
            IpAddr::V4(ip) => {
                let [a, b, ..] = ip.octets();
                Self::V4([a, b])
            }
            IpAddr::V6(ip) => {
                let [a, b, c, ..] = ip.segments();
                Self::V6([a, b, c])
            }
        }
    }
}

impl ExternalAddressVotes {
    pub(super) fn new(mut config: ExternalAddressVoteConfig) -> Self {
        config.threshold = config.threshold.clamp(1, MAX_REPORTERS);
        Self {
            config,
            ballots: VecDeque::new(),
            confirmed_ip: None,
        }
    }

    pub(super) fn auto_rekey(&self) -> bool {
        self.config.auto_rekey
    }

    pub(super) fn poll(
        &mut self,
        now: Instant,
        hints: impl IntoIterator<Item = AddressHint>,
    ) -> Option<IpAddr> {
        let mut changed = false;
        while self
            .ballots
            .front()
            .is_some_and(|ballot| now.duration_since(ballot.received_at) >= VOTE_TTL)
        {
            self.ballots.pop_front();
            changed = true;
        }
        for hint in hints {
            changed |= self.admit(hint, now);
        }
        if !changed || self.ballots.len() < self.config.threshold {
            return None;
        }

        let mut counts = BTreeMap::<IpAddr, usize>::new();
        for ballot in &self.ballots {
            *counts.entry(ballot.address).or_default() += 1;
        }
        let (&ip, &support) = counts.iter().max_by_key(|(_, count)| *count)?;
        if Some(ip) == self.confirmed_ip
            || support < self.config.threshold
            || counts.values().filter(|&&count| count == support).count() > 1
        {
            return None;
        }
        self.confirmed_ip = Some(ip);
        Some(ip)
    }

    fn admit(&mut self, hint: AddressHint, now: Instant) -> bool {
        let reporter = hint.reporter.ip();
        let address = hint.address.ip();
        if self.ballots.len() == MAX_REPORTERS
            || now.duration_since(hint.received_at) >= VOTE_TTL
            || !is_public_unicast(reporter)
            || !is_public_unicast(address)
        {
            return false;
        }
        let network = ReporterNetwork::of(reporter);
        if self.ballots.iter().any(|ballot| ballot.network == network) {
            return false;
        }
        // Keep the first vote until its expiry, including when the table is
        // full. A stream of reports cannot evict a ballot or extend its life.
        self.ballots.push_back(Ballot {
            network,
            address,
            received_at: hint.received_at,
        });
        true
    }
}

fn is_public_unicast(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            !(ip.is_private()
                || ip.is_loopback()
                || ip.is_link_local()
                || ip.is_documentation()
                || matches!(
                    ip.octets(),
                    [0 | 224..=255, ..] | [100, 64..=127, ..] | [192, 0, 0, _] | [198, 18 | 19, ..]
                ))
        }
        IpAddr::V6(ip) => {
            // Global unicast allocation, excluding the documentation ranges.
            matches!(ip.segments(), [0x2000..=0x3fff, ..])
                && !matches!(
                    ip.segments(),
                    [0x2001, 0x0db8, ..] | [0x3fff, 0..=0x0fff, ..]
                )
        }
    }
}

#[cfg(test)]
mod tests;
