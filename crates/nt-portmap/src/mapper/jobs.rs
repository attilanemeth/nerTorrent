use std::net::{IpAddr, SocketAddr};
use std::time::{Duration, Instant};

use crate::{natpmp, pcp, upnp};

use super::igd::{Igd, Pending};
use super::{Action, Event, Failure, Mapping, PREFERENCE_WINDOW, RequestId, Via, ip_event};

pub(super) const UDP_ATTEMPTS: u8 = 9;
const INITIAL_BACKOFF: Duration = Duration::from_millis(250);
/// After a failed renewal, the next attempt follows after this long, or after half the time
/// left on the lease if that is sooner, so a live lease gets more tries before it expires.
const RENEWAL_RETRY: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Retry {
    attempts: u8,
    next: Option<Instant>,
    preference: Option<Instant>,
}

impl Retry {
    pub(super) fn send(&mut self, now: Instant, max_attempts: u8) -> bool {
        if self.attempts >= max_attempts
            || self.next.is_some_and(|next| now < next)
            || (self.attempts != 0 && self.next.is_none())
        {
            return false;
        }
        if self.attempts == 0 {
            self.preference = now.checked_add(PREFERENCE_WINDOW);
        }
        self.next = now.checked_add(INITIAL_BACKOFF * (1 << self.attempts));
        self.attempts += 1;
        true
    }

    pub(super) fn sent(self) -> bool {
        self.attempts != 0
    }

    pub(super) fn deadline(self) -> Option<Instant> {
        self.next
    }

    pub(super) fn exhausted(self, now: Instant, max_attempts: u8) -> bool {
        self.attempts >= max_attempts && due(self.next, now)
    }

    fn give_way(self, now: Instant, fallback_ready: bool, max_attempts: u8) -> bool {
        self.exhausted(now, max_attempts) || (fallback_ready && due(self.preference, now))
    }

    fn deadline_with_fallback(self, fallback_ready: bool) -> Option<Instant> {
        if fallback_ready {
            earliest(self.next, self.preference)
        } else {
            self.next
        }
    }
}

fn due(at: Option<Instant>, now: Instant) -> bool {
    at.is_some_and(|at| now >= at)
}

fn earliest(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    a.into_iter().chain(b).min()
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Lease {
    via: Via,
    external: SocketAddr,
    renew: Option<Instant>,
    expires: Option<Instant>,
}

#[derive(Debug, Clone, Copy)]
pub(super) enum Job {
    Pcp(Retry),
    WaitNat,
    NatPmp(Retry),
    WaitIgd,
    IgdAdd {
        lifetime: u32,
        pending: Option<Pending>,
    },
    Idle,
    Delete(Lease),
}

#[derive(Debug)]
pub(super) struct Entry {
    pub(super) mapping: Mapping,
    pub(super) job: Job,
    pub(super) event: Option<Event>,
    pub(super) ip_event: Option<Event>,
    lease: Option<Lease>,
    last_failure: Option<Failure>,
    pcp_addr: Option<IpAddr>,
}

impl Entry {
    pub(super) fn new(mapping: Mapping) -> Self {
        Self {
            mapping,
            job: Job::Pcp(Retry::default()),
            event: None,
            ip_event: None,
            lease: None,
            last_failure: None,
            pcp_addr: None,
        }
    }

    pub(super) fn sent_pcp(&self) -> bool {
        matches!(self.job, Job::Pcp(retry) if retry.sent())
    }

    pub(super) fn sent_natpmp(&self) -> bool {
        matches!(self.job, Job::NatPmp(retry) if retry.sent())
    }

    pub(super) fn has_lease(&self, via: Via) -> bool {
        self.lease.is_some_and(|lease| lease.via == via)
    }

    pub(super) fn recreate(&mut self, via: Via, now: Instant) {
        if let Some(lease) = &mut self.lease
            && lease.via == via
            && matches!(self.job, Job::Idle)
        {
            // Spread PCP recreation across five seconds using the caller's random nonce.
            let [a, b, ..] = self.mapping.nonce;
            let delay = if via == Via::Pcp {
                u16::from_be_bytes([a, b]) % 5001
            } else {
                0
            };
            let at = now
                .checked_add(Duration::from_millis(u64::from(delay)))
                .unwrap_or(now);
            lease.renew = earliest(lease.renew, Some(at));
        }
    }

    pub(super) fn has_request(&self, id: RequestId) -> bool {
        matches!(self.job, Job::IgdAdd { pending: Some(pending), .. } if pending.id == id)
    }

    pub(super) fn fallback_pcp(&mut self, failure: Failure) {
        self.last_failure = Some(failure);
        self.job = Job::WaitNat;
    }

    pub(super) fn fallback_nat(&mut self, failure: Failure) {
        self.last_failure = Some(failure);
        self.job = Job::WaitIgd;
    }

    pub(super) fn mapped(&mut self, via: Via, addr: SocketAddr, lifetime: u32, now: Instant) {
        if via == Via::Pcp {
            let previous = self.pcp_addr.replace(addr.ip());
            if previous != Some(addr.ip()) {
                let mapping = Some((self.mapping.proto, self.mapping.internal_port));
                self.ip_event = Some(ip_event(via, mapping, previous, addr.ip()));
            }
        }
        if self
            .lease
            .is_none_or(|lease| lease.via != via || lease.external != addr)
        {
            self.mapped_event(via, addr);
        }
        let duration = Duration::from_secs(u64::from(lifetime));
        self.lease = Some(Lease {
            via,
            external: addr,
            renew: (lifetime != 0)
                .then(|| now.checked_add(duration / 2))
                .flatten(),
            expires: (lifetime != 0).then(|| now.checked_add(duration)).flatten(),
        });
        self.last_failure = None;
        self.job = Job::Idle;
    }

    fn mapped_event(&mut self, via: Via, external_addr: SocketAddr) {
        self.event = Some(Event::Mapped {
            proto: self.mapping.proto,
            internal_port: self.mapping.internal_port,
            external_addr,
            via,
        });
    }

    pub(super) fn update_shared_addr(&mut self, via: Via, addr: IpAddr) {
        if let Some(lease) = &mut self.lease
            && lease.via == via
            && lease.external.ip() != addr
        {
            lease.external.set_ip(addr);
            let external = lease.external;
            self.mapped_event(via, external);
        }
    }

    fn report_failure(&mut self, failure: Failure) {
        self.event = Some(Event::Failed {
            proto: self.mapping.proto,
            internal_port: self.mapping.internal_port,
            reason: failure,
        });
    }

    fn fail(&mut self, failure: Failure, now: Instant) {
        self.last_failure = Some(failure);
        self.job = Job::Idle;
        match &mut self.lease {
            None => self.report_failure(failure),
            // A failed renewal must not end the lease's maintenance: try again before it
            // expires. Without this the entry stays idle and the mapping is lost for good.
            Some(lease) => {
                if let Some(expires) = lease.expires {
                    let left = expires.saturating_duration_since(now);
                    lease.renew = now.checked_add(RENEWAL_RETRY.min(left / 2));
                }
            }
        }
    }

    pub(super) fn deadline(&self, fallback_ready: bool, igd_ready: bool) -> Option<Instant> {
        let request = match self.job {
            Job::Pcp(retry) => retry.deadline_with_fallback(fallback_ready),
            Job::NatPmp(retry) => retry.deadline_with_fallback(igd_ready),
            _ => self.http_deadline(),
        };
        let lease = self
            .lease
            .and_then(|lease| earliest(lease.renew, lease.expires));
        earliest(request, lease)
    }

    pub(super) fn http_deadline(&self) -> Option<Instant> {
        match self.job {
            Job::IgdAdd {
                pending: Some(pending),
                ..
            } => pending.deadline,
            _ => None,
        }
    }

    pub(super) fn advance(
        &mut self,
        now: Instant,
        nat_ready: bool,
        nat_pending: bool,
        nat_failure: Option<Failure>,
        igd: &Igd,
        stopped: bool,
    ) {
        if stopped {
            if matches!(self.job, Job::IgdAdd { pending: Some(pending), .. } if pending.expired(now))
            {
                self.schedule_delete();
            }
            return;
        }

        if let Some(lease) = &mut self.lease {
            if due(lease.expires, now) {
                let failure = self.last_failure.unwrap_or(Failure::Timeout(lease.via));
                // A delayed timer may cross both renewal and expiry. Still attempt renewal.
                if due(lease.renew, now) {
                    self.job = renewal(lease.via, self.mapping.lifetime);
                }
                self.lease = None;
                self.report_failure(failure);
            } else if due(lease.renew, now) {
                lease.renew = None;
                self.job = renewal(lease.via, self.mapping.lifetime);
            }
        }

        loop {
            match self.job {
                Job::Pcp(retry)
                    if retry.give_way(now, nat_ready || igd.ready(), igd.limits.udp_attempts) =>
                {
                    self.fallback_pcp(Failure::Timeout(Via::Pcp));
                }
                Job::WaitNat if nat_ready => self.job = Job::NatPmp(Retry::default()),
                Job::WaitNat if !nat_pending || igd.ready() => {
                    self.job = Job::WaitIgd;
                    self.last_failure = nat_failure.or(self.last_failure);
                }
                Job::NatPmp(retry) if retry.give_way(now, igd.ready(), igd.limits.udp_attempts) => {
                    self.fallback_nat(Failure::Timeout(Via::NatPmp));
                }
                Job::WaitIgd if igd.ready() => {
                    self.job = Job::IgdAdd {
                        lifetime: self.mapping.lifetime,
                        pending: None,
                    };
                }
                Job::WaitIgd if igd.finished() => {
                    let failure = match igd.failure() {
                        Failure::Timeout(_) => self.last_failure.unwrap_or_else(|| igd.failure()),
                        other => other,
                    };
                    self.fail(failure, now);
                }
                Job::IgdAdd {
                    pending: Some(pending),
                    ..
                } if pending.expired(now) => {
                    self.fail(Failure::Timeout(Via::Upnp), now);
                }
                _ => break,
            }
        }
    }

    pub(super) fn poll(
        &mut self,
        now: Instant,
        gateway: SocketAddr,
        client: IpAddr,
        igd: &Igd,
        next_id: &mut RequestId,
    ) -> Option<Action> {
        match &mut self.job {
            Job::Pcp(retry) => {
                if !retry.send(now, igd.limits.udp_attempts) {
                    return None;
                }
                let external = self
                    .lease
                    .filter(|lease| lease.via == Via::Pcp)
                    .map(|lease| lease.external);
                let port = external.map_or(self.mapping.external_port, |addr| addr.port());
                Some(self.pcp(
                    gateway,
                    client,
                    port,
                    external.map(|addr| addr.ip()),
                    self.mapping.lifetime,
                ))
            }
            Job::NatPmp(retry) => {
                if !retry.send(now, igd.limits.udp_attempts) {
                    return None;
                }
                let port = self
                    .lease
                    .filter(|lease| lease.via == Via::NatPmp)
                    .map_or(self.mapping.external_port, |lease| lease.external.port());
                Some(self.natpmp(gateway, port, self.mapping.lifetime))
            }
            Job::IgdAdd { lifetime, pending } if pending.is_none() => {
                let IpAddr::V4(client) = client else {
                    return None;
                };
                let command = upnp::SoapCommand::AddPortMapping {
                    proto: self.mapping.proto,
                    internal_port: self.mapping.internal_port,
                    external_port: self.mapping.igd_port(),
                    client,
                    lifetime: *lifetime,
                };
                let (request, action) = igd.service_request(command, now, next_id)?;
                *pending = Some(request);
                Some(action)
            }
            Job::Delete(lease) => {
                let lease = *lease;
                self.job = Job::Idle;
                let port = lease.external.port();
                match lease.via {
                    Via::Pcp => Some(self.pcp(gateway, client, port, Some(lease.external.ip()), 0)),
                    Via::NatPmp => Some(self.natpmp(gateway, 0, 0)),
                    Via::Upnp => {
                        let command = upnp::SoapCommand::DeletePortMapping {
                            proto: self.mapping.proto,
                            external_port: port,
                        };
                        igd.service_request(command, now, next_id)
                            .map(|(_, action)| action)
                    }
                }
            }
            _ => None,
        }
    }

    pub(super) fn handle_http(
        &mut self,
        result: Result<(u16, &[u8]), upnp::Error>,
        addr: Option<IpAddr>,
        igd: &Igd,
        now: Instant,
        stopped: bool,
    ) {
        let Job::IgdAdd { lifetime, .. } = self.job else {
            return;
        };
        let result = result.and_then(|(status, body)| {
            upnp::parse_soap_body_with_limits(
                status,
                body,
                upnp::SoapAction::AddPortMapping,
                igd.limits.xml,
            )
        });
        match result {
            Ok(upnp::SoapResponse::Acknowledged) => {
                if let Some(addr) = addr {
                    let addr = SocketAddr::new(addr, self.mapping.igd_port());
                    self.mapped(Via::Upnp, addr, igd.lease_duration(lifetime), now);
                }
            }
            Err(upnp::Error::Fault(upnp::ErrorCode::OnlyPermanentLeasesSupported))
                if lifetime != 0 && !stopped =>
            {
                self.job = Job::IgdAdd {
                    lifetime: 0,
                    pending: None,
                };
            }
            Err(err) => self.fail(Failure::Upnp(err), now),
            Ok(upnp::SoapResponse::ExternalAddress(_)) => {
                self.fail(Failure::Upnp(upnp::Error::Soap), now)
            }
        }
        if stopped {
            self.event = None;
            self.schedule_delete();
        }
    }

    pub(super) fn stop(&mut self) {
        self.event = None;
        self.ip_event = None;
        if !matches!(
            self.job,
            Job::IgdAdd {
                pending: Some(_),
                ..
            }
        ) {
            self.schedule_delete();
        }
    }

    fn schedule_delete(&mut self) {
        self.job = self.lease.take().map_or(Job::Idle, Job::Delete);
    }

    fn pcp(
        &self,
        dest: SocketAddr,
        client: IpAddr,
        port: u16,
        addr: Option<IpAddr>,
        lifetime: u32,
    ) -> Action {
        let request = pcp::MapRequest {
            client_addr: client,
            nonce: self.mapping.nonce,
            proto: self.mapping.proto,
            internal_port: self.mapping.internal_port,
            external_port: port,
            external_addr: addr,
            lifetime,
        };
        Action::SendUdp {
            dest,
            bytes: request.to_bytes().into(),
        }
    }

    fn natpmp(&self, dest: SocketAddr, port: u16, lifetime: u32) -> Action {
        let bytes = natpmp::map_request(
            self.mapping.proto,
            self.mapping.internal_port,
            port,
            lifetime,
        );
        Action::SendUdp {
            dest,
            bytes: bytes.into(),
        }
    }
}

fn renewal(via: Via, lifetime: u32) -> Job {
    match via {
        Via::Pcp => Job::Pcp(Retry::default()),
        Via::NatPmp => Job::NatPmp(Retry::default()),
        Via::Upnp => Job::IgdAdd {
            lifetime,
            pending: None,
        },
    }
}

#[cfg(test)]
mod limit_tests {
    use super::*;

    #[test]
    fn retry_budget_caps_sends_and_enforces_backoff() {
        let start = Instant::now();
        let mut retry = Retry::default();
        let max_attempts = 3;
        assert!(retry.send(start, max_attempts));
        let second = start + Duration::from_millis(250);
        assert!(!retry.send(second - Duration::from_millis(1), max_attempts));
        assert!(retry.send(second, max_attempts));
        let third = second + Duration::from_millis(500);
        assert!(retry.send(third, max_attempts));
        let deadline = third + Duration::from_secs(1);
        assert!(!retry.exhausted(deadline - Duration::from_millis(1), max_attempts));
        assert!(retry.exhausted(deadline, max_attempts));
        assert!(!retry.send(deadline, max_attempts));
    }
}
