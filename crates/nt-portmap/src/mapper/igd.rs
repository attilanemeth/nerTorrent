use std::collections::VecDeque;
use std::net::IpAddr;
use std::time::{Duration, Instant};

use url::{Host, Url};

use crate::upnp::{self, Service, SoapAction, SoapCommand, SoapResponse};

use super::{ADDRESS_REFRESH, Action, Failure, MapperLimits, RequestId, Via, usable_ip};

const SEARCH_ATTEMPTS: u8 = 3;
const SEARCH_WINDOW: Duration = Duration::from_secs(2);

#[derive(Debug)]
pub(super) struct Igd {
    search: Option<Search>,
    pub(super) limits: MapperLimits,
    inspected: usize,
    candidates: VecDeque<Endpoint>,
    seen: Vec<Url>,
    pending: Option<(Pending, Query)>,
    service: Option<PinnedService>,
    unverified: Option<PinnedService>,
    refresh: Option<Instant>,
    failure: Option<Failure>,
}

#[derive(Debug)]
struct Search {
    target: usize,
    rounds: u8,
    next: Instant,
}

#[derive(Debug)]
struct Endpoint {
    url: Url,
    peer: IpAddr,
}

#[derive(Debug, Clone)]
struct PinnedService {
    service: Service,
    peer: IpAddr,
}

#[derive(Debug)]
enum Query {
    Description(Endpoint),
    Address(PinnedService),
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Pending {
    pub(super) id: RequestId,
    pub(super) deadline: Option<Instant>,
}

impl Pending {
    fn new(next_id: &mut RequestId, now: Instant) -> Self {
        let id = *next_id;
        *next_id = next_id.wrapping_add(1);
        Self {
            id,
            deadline: now.checked_add(super::HTTP_TIMEOUT),
        }
    }

    pub(super) fn expired(self, now: Instant) -> bool {
        self.deadline.is_some_and(|at| now >= at)
    }
}

fn request(
    url: &Url,
    peer: IpAddr,
    bytes: Vec<u8>,
    now: Instant,
    next_id: &mut RequestId,
) -> (Pending, Action) {
    let pending = Pending::new(next_id, now);
    let action = Action::HttpRequest {
        request_id: pending.id,
        url: url.clone(),
        peer,
        bytes,
    };
    (pending, action)
}

fn pinned(url: &Url, peer: IpAddr) -> bool {
    match url.host() {
        Some(Host::Ipv4(ip)) => peer == IpAddr::V4(ip),
        Some(Host::Ipv6(ip)) => peer == IpAddr::V6(ip),
        Some(Host::Domain(_)) => true,
        None => false,
    }
}

pub(super) fn discoverable(peer: IpAddr, client: IpAddr) -> bool {
    peer.is_ipv4() && usable_ip(peer) && peer != client
}

impl Igd {
    pub(super) fn new(enabled: bool, now: Instant, limits: MapperLimits) -> Self {
        Self {
            limits,
            inspected: 0,
            search: enabled.then_some(Search {
                target: 0,
                rounds: 0,
                next: now,
            }),
            candidates: VecDeque::new(),
            seen: Vec::new(),
            pending: None,
            service: None,
            unverified: None,
            refresh: None,
            failure: None,
        }
    }

    pub(super) fn ready(&self) -> bool {
        self.service.is_some()
    }

    pub(super) fn lease_duration(&self, lifetime: u32) -> u32 {
        self.service.as_ref().map_or(lifetime, |pinned| {
            pinned.service.kind.lease_duration(lifetime)
        })
    }

    pub(super) fn finished(&self) -> bool {
        self.search.is_none()
            && self.candidates.is_empty()
            && self.pending.is_none()
            && self.unverified.is_none()
    }

    pub(super) fn failure(&self) -> Failure {
        self.failure.unwrap_or(Failure::Timeout(Via::Upnp))
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        [
            self.search.as_ref().map(|search| search.next),
            self.pending
                .as_ref()
                .and_then(|(pending, _)| pending.deadline),
            self.refresh,
        ]
        .into_iter()
        .flatten()
        .min()
    }

    pub(super) fn has_request(&self, id: RequestId) -> bool {
        self.pending
            .as_ref()
            .is_some_and(|(pending, _)| pending.id == id)
    }

    pub(super) fn stop(&mut self) {
        self.search = None;
        self.candidates.clear();
        self.seen.clear();
        self.pending = None;
        self.unverified = None;
        self.refresh = None;
    }

    pub(super) fn handle_udp(&mut self, peer: IpAddr, bytes: &[u8], now: Instant) {
        if !self.search.as_ref().is_some_and(|search| {
            (search.rounds != 0 || search.target != 0)
                && (search.rounds < SEARCH_ATTEMPTS || now < search.next)
        }) || self.seen.len() >= self.limits.ssdp_locations
            || self.inspected >= self.limits.ssdp_responses
        {
            return;
        }
        self.inspected += 1;
        let Ok(response) = upnp::parse_ssdp_response(bytes) else {
            return;
        };
        if !upnp::SearchTarget::ALL
            .iter()
            .any(|target| target.as_str() == response.st)
            || !pinned(&response.location, peer)
            || self.seen.contains(&response.location)
        {
            return;
        }
        self.seen.push(response.location.clone());
        self.candidates.push_back(Endpoint {
            url: response.location,
            peer,
        });
    }

    pub(super) fn poll(&mut self, now: Instant, next_id: &mut RequestId) -> Option<Action> {
        if let Some(search) = &mut self.search
            && now >= search.next
            && search.rounds < SEARCH_ATTEMPTS
        {
            let target = upnp::SearchTarget::ALL[search.target];
            search.target += 1;
            if search.target == upnp::SearchTarget::ALL.len() {
                search.target = 0;
                search.rounds += 1;
                if let Some(next) = now.checked_add(SEARCH_WINDOW) {
                    search.next = next;
                } else {
                    self.search = None;
                }
            }
            return Some(Action::SendUdp {
                dest: upnp::SSDP_DEST.into(),
                bytes: upnp::search_request(target),
            });
        }
        if self.pending.is_some() {
            return None;
        }
        if let Some(action) = self.poll_followup(now, next_id) {
            return Some(action);
        }
        while let Some(endpoint) = self.candidates.pop_front() {
            if let Ok(bytes) = upnp::get(&endpoint.url) {
                let (pending, action) = request(&endpoint.url, endpoint.peer, bytes, now, next_id);
                self.pending = Some((pending, Query::Description(endpoint)));
                return Some(action);
            }
        }
        None
    }

    pub(super) fn service_request(
        &self,
        command: SoapCommand,
        now: Instant,
        next_id: &mut RequestId,
    ) -> Option<(Pending, Action)> {
        let service = self.service.as_ref()?;
        soap(service, command, now, next_id)
    }

    pub(super) fn advance(&mut self, now: Instant, in_use: bool) {
        if self
            .search
            .as_ref()
            .is_some_and(|search| search.rounds == SEARCH_ATTEMPTS && now >= search.next)
        {
            self.search = None;
        }
        if self
            .pending
            .as_ref()
            .is_some_and(|(pending, _)| pending.expired(now))
        {
            self.pending = None;
            self.failure = Some(Failure::Timeout(Via::Upnp));
            if self.ready() {
                self.refresh = now.checked_add(ADDRESS_REFRESH);
            }
        }
        if !self.ready() {
            return;
        }
        if !in_use {
            self.refresh = None;
            self.pending = None;
        } else if self.refresh.is_none() && self.pending.is_none() {
            self.refresh = now.checked_add(ADDRESS_REFRESH);
        }
    }

    fn poll_followup(&mut self, now: Instant, next_id: &mut RequestId) -> Option<Action> {
        if self.pending.is_some() {
            return None;
        }
        let service = if let Some(service) = self.unverified.take() {
            service
        } else if self.refresh.is_some_and(|at| now >= at) {
            self.refresh = None;
            self.service.clone()?
        } else {
            return None;
        };
        let (pending, action) = soap(&service, SoapCommand::GetExternalIPAddress, now, next_id)?;
        self.pending = Some((pending, Query::Address(service)));
        Some(action)
    }

    pub(super) fn handle_http(
        &mut self,
        response: Result<(u16, &[u8]), upnp::Error>,
        now: Instant,
    ) -> Option<IpAddr> {
        let (_, query) = self.pending.take()?;
        let result = response.and_then(|(status, body)| match query {
            Query::Description(endpoint) => {
                if !(200..300).contains(&status) {
                    return Err(upnp::Error::HttpStatus(status));
                }
                let service =
                    upnp::parse_description_with_limits(body, &endpoint.url, self.limits.xml)?;
                if !pinned(&service.control_url, endpoint.peer) {
                    return Err(upnp::Error::Url);
                }
                self.unverified = Some(PinnedService {
                    service,
                    peer: endpoint.peer,
                });
                Ok(None)
            }
            Query::Address(service) => {
                let SoapResponse::ExternalAddress(addr) = upnp::parse_soap_body_with_limits(
                    status,
                    body,
                    SoapAction::GetExternalIPAddress,
                    self.limits.xml,
                )?
                else {
                    return Err(upnp::Error::Soap);
                };
                if !usable_ip(addr) {
                    return Err(upnp::Error::Soap);
                }
                self.service = Some(service);
                self.stop();
                Ok(Some(addr))
            }
        });
        if self.ready() {
            self.refresh = now.checked_add(ADDRESS_REFRESH);
        }
        match result {
            Ok(addr) => {
                self.failure = None;
                addr
            }
            Err(err) => {
                self.failure = Some(Failure::Upnp(err));
                None
            }
        }
    }
}

fn soap(
    service: &PinnedService,
    command: SoapCommand,
    now: Instant,
    next_id: &mut RequestId,
) -> Option<(Pending, Action)> {
    let bytes = upnp::soap_request(&service.service, command).ok()?;
    Some(request(
        &service.service.control_url,
        service.peer,
        bytes,
        now,
        next_id,
    ))
}

#[cfg(test)]
mod limit_tests {
    use super::*;

    #[test]
    fn ssdp_caps_valid_locations_and_all_examined_responses() {
        let now = Instant::now();
        let peer = "192.168.0.1".parse().unwrap();
        for (response_limit, location_limit, expected) in [(3, 8, 2), (8, 2, 2), (8, 3, 3)] {
            let limits = MapperLimits {
                ssdp_responses: response_limit,
                ssdp_locations: location_limit,
                ..MapperLimits::default()
            };
            let mut igd = Igd::new(true, now, limits);
            let mut id = 0;
            assert!(igd.poll(now, &mut id).is_some());
            igd.handle_udp(peer, b"malformed", now);
            for index in 0..3 {
                let response = format!(
                    "HTTP/1.1 200 OK\r\nLOCATION: http://{peer}/igd{index}.xml\r\nST: {}\r\nUSN: uuid:router\r\n\r\n",
                    upnp::SearchTarget::ALL[0].as_str()
                );
                igd.handle_udp(peer, response.as_bytes(), now);
            }
            assert_eq!(igd.seen.len(), expected);
            assert_eq!(igd.candidates.len(), expected);
            assert!(igd.inspected <= response_limit);
        }
    }
}
