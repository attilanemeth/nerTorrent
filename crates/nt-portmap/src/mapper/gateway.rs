use std::net::SocketAddr;
use std::time::Instant;

use crate::{natpmp, pcp};

use super::{ADDRESS_REFRESH, Failure, Mapper, Retry, Via, usable_ip};

#[derive(Debug, Clone, Copy)]
pub(super) struct Epoch {
    value: u32,
    seen: Instant,
}

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct EpochRecovery {
    last: Option<Instant>,
    pending: Option<Instant>,
}

impl EpochRecovery {
    pub(super) fn deadline(&self) -> Option<Instant> {
        self.pending
    }
}

impl Epoch {
    fn reset_since(self, old: Self, via: Via) -> bool {
        let elapsed = self.seen.duration_since(old.seen).as_secs();
        match via {
            // RFC 6886 §3.6 allows for gateway clock drift and whole-second quantization.
            Via::NatPmp => {
                let drift = self.seen.duration_since(old.seen).as_millis() * 7 / 8;
                (u128::from(self.value) + 2) * 1000 < u128::from(old.value) * 1000 + drift
            }
            Via::Pcp => {
                // RFC 6887 §8.5 also checks for a gateway clock that advanced too far.
                let server = u64::from(self.value.saturating_sub(old.value));
                self.value.saturating_add(1) < old.value
                    || elapsed + 2 < server - server / 16
                    || server + 2 < elapsed - elapsed / 16
            }
            Via::Upnp => false,
        }
    }
}

impl Mapper {
    pub(super) fn handle_natpmp(&mut self, bytes: &[u8]) {
        let Ok(reply) = natpmp::decode_response(bytes) else {
            return;
        };
        use natpmp::{Payload, ResultCode};
        match reply.payload {
            Payload::VersionError if self.client_addr.is_ipv4() => {
                for entry in &mut self.entries {
                    if entry.sent_pcp() {
                        entry.fallback_pcp(Failure::Pcp(pcp::ResultCode::UnsupportedVersion));
                    }
                }
            }
            Payload::ExternalAddress(addr) if self.client_addr.is_ipv4() => {
                if reply.result == ResultCode::Success && usable_ip(addr.into()) {
                    self.observe_epoch(Via::NatPmp, reply.epoch, None);
                    self.nat_retry = None;
                    self.nat_failure = None;
                    self.nat_refresh = self.now.checked_add(ADDRESS_REFRESH);
                    self.update_shared_addr(Via::NatPmp, addr.into());
                } else if self.nat_retry.is_some_and(Retry::sent)
                    && reply.result != ResultCode::Success
                {
                    self.nat_retry = None;
                    self.nat_failure = Some(Failure::NatPmp(reply.result));
                    if self.nat_addr.current.is_some() {
                        self.nat_refresh = self.now.checked_add(ADDRESS_REFRESH);
                    }
                }
            }
            Payload::Mapping {
                proto,
                internal_port,
                external_port,
                lifetime,
            } => {
                let Some(index) = self.entries.iter().position(|entry| {
                    entry.mapping.proto == proto
                        && entry.mapping.internal_port == internal_port
                        && entry.sent_natpmp()
                }) else {
                    return;
                };
                if reply.result != ResultCode::Success {
                    self.observe_epoch(Via::NatPmp, reply.epoch, None);
                    self.entries[index].fallback_nat(Failure::NatPmp(reply.result));
                } else if let Some(addr) = self.nat_addr.current
                    && external_port != 0
                    && lifetime != 0
                {
                    self.observe_epoch(Via::NatPmp, reply.epoch, Some(index));
                    self.entries[index].mapped(
                        Via::NatPmp,
                        SocketAddr::new(addr, external_port),
                        lifetime,
                        self.now,
                    );
                }
            }
            _ => {}
        }
    }

    pub(super) fn handle_pcp(&mut self, bytes: &[u8]) {
        let Ok(reply) = pcp::decode_response(bytes) else {
            return;
        };
        if let Some(mapping) = reply.mapping {
            let Some(index) = self.entries.iter().position(|entry| {
                entry.sent_pcp()
                    && entry.mapping.nonce == mapping.nonce
                    && entry.mapping.proto.ip_number() == mapping.protocol_number
                    && entry.mapping.internal_port == mapping.internal_port
            }) else {
                return;
            };
            if reply.result != pcp::ResultCode::Success {
                if reply.result != pcp::ResultCode::UnsupportedVersion {
                    self.observe_epoch(Via::Pcp, reply.epoch, None);
                }
                self.entries[index].fallback_pcp(Failure::Pcp(reply.result));
            } else if mapping.external_port != 0
                && reply.lifetime != 0
                && usable_ip(mapping.external_addr)
            {
                self.observe_epoch(Via::Pcp, reply.epoch, Some(index));
                self.entries[index].mapped(
                    Via::Pcp,
                    SocketAddr::new(mapping.external_addr, mapping.external_port),
                    reply.lifetime,
                    self.now,
                );
            }
        } else if matches!(
            reply.result,
            pcp::ResultCode::UnsupportedVersion | pcp::ResultCode::UnsupportedOpcode
        ) {
            for entry in &mut self.entries {
                if entry.sent_pcp() {
                    entry.fallback_pcp(Failure::Pcp(reply.result));
                }
            }
        }
    }

    fn observe_epoch(&mut self, via: Via, value: u32, confirmed: Option<usize>) {
        let (previous, recovery) = match via {
            Via::Pcp => (&mut self.pcp_epoch, &mut self.epoch_recovery[0]),
            Via::NatPmp => (&mut self.nat_epoch, &mut self.epoch_recovery[1]),
            Via::Upnp => return,
        };
        let epoch = Epoch {
            value,
            seen: self.now,
        };
        if !previous
            .replace(epoch)
            .is_some_and(|old| epoch.reset_since(old, via))
        {
            return;
        }
        if let Some(last) = recovery.last
            && self.now.duration_since(last) < self.limits.epoch_recovery_interval
        {
            recovery.pending = last.checked_add(self.limits.epoch_recovery_interval);
            return;
        }
        recovery.last = Some(self.now);
        recovery.pending = None;
        self.recreate_mappings(via, confirmed);
    }

    pub(super) fn advance_epoch_recovery(&mut self) {
        for (index, via) in [Via::Pcp, Via::NatPmp].into_iter().enumerate() {
            let recovery = &mut self.epoch_recovery[index];
            if recovery.pending.is_some_and(|at| self.now >= at) {
                recovery.pending = None;
                recovery.last = Some(self.now);
                self.recreate_mappings(via, None);
            }
        }
    }

    fn recreate_mappings(&mut self, via: Via, confirmed: Option<usize>) {
        for (index, entry) in self.entries.iter_mut().enumerate() {
            if Some(index) != confirmed {
                entry.recreate(via, self.now);
            }
        }
    }

    pub(super) fn advance_nat_discovery(&mut self) {
        if self
            .nat_retry
            .is_some_and(|retry| retry.exhausted(self.now, self.limits.udp_attempts))
        {
            self.nat_retry = None;
            self.nat_failure = Some(Failure::Timeout(Via::NatPmp));
        }
        if self.nat_addr.current.is_none() {
            return;
        }
        if !self
            .entries
            .iter()
            .any(|entry| entry.has_lease(Via::NatPmp))
        {
            self.nat_retry = None;
            self.nat_refresh = None;
        } else if self.nat_refresh.is_some_and(|at| self.now >= at) {
            self.nat_refresh = None;
            self.nat_retry = Some(Retry::default());
        } else if self.nat_refresh.is_none() && self.nat_retry.is_none() {
            self.nat_refresh = self.now.checked_add(ADDRESS_REFRESH);
        }
    }
}

#[cfg(test)]
mod limit_tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn epoch_reset_recovery_is_paced_per_protocol() {
        let now = Instant::now();
        let mut mapper = Mapper::new(
            ([192, 0, 2, 1], 5351).into(),
            [192, 0, 2, 2].into(),
            [],
            now,
        )
        .unwrap();
        let cooldown = mapper.limits.epoch_recovery_interval;
        mapper.observe_epoch(Via::NatPmp, 100, None);
        mapper.observe_epoch(Via::NatPmp, 1, None);
        assert_eq!(mapper.epoch_recovery[1].last, Some(now));
        mapper.set_time(now + cooldown - Duration::from_millis(1));
        mapper.observe_epoch(Via::NatPmp, 100, None);
        mapper.observe_epoch(Via::NatPmp, 1, None);
        assert_eq!(mapper.epoch_recovery[1].last, Some(now));
        assert_eq!(mapper.poll_timeout(), Some(now + cooldown));
        mapper.handle_timeout(now + cooldown);
        assert_eq!(mapper.epoch_recovery[1].last, Some(now + cooldown));
        assert!(mapper.epoch_recovery[1].pending.is_none());
        assert!(mapper.epoch_recovery[0].last.is_none());
    }
}
