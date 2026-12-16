//! Thin async layer over the sans-IO codecs: an HTTP client (reqwest), a UDP client (one
//! socket per request for now) and a scheme dispatcher.
//!
//! The UDP connection-id cache ([`ConnectionCache`]) is shared and keyed by tracker address,
//! so the later tracker scheduler can hand one cache to every torrent; and the packet
//! building/parsing lives in [`crate::udp`], so a shared UDP mux socket can drive the same
//! codecs without this module.

use std::collections::HashMap;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use nt_core::Id20;
use nt_net::http_client::Response;
use tokio::net::UdpSocket;
use tokio_util::sync::CancellationToken;
use url::{Host, Url};

use crate::ResponseLimits;
use nt_net::binding::Binding;

use crate::dns::Resolver;
use crate::http::{
    build_announce_url_with_ips, build_scrape_url, parse_announce_response_with_limits,
    parse_scrape_response_with_metadata, scrape_url,
};
use crate::policy::{TrackerPolicy, is_public_ip, is_public_peer_addr, tracker_log_origin};
use crate::types::{
    AnnounceRequest, AnnounceResponse, HttpTrackerSource, ScrapeEntry, ScrapeResponse, TrackerError,
};
use crate::udp::{
    ConnectionId, MAX_RETRANSMIT_N, RESPONSE_HEADER_BYTES, RetransmitSchedule, UdpResponse,
    announce_packet_len, announce_request_string, decode_response_with_limits,
    encode_announce_request_with_url_data, encode_connect_request,
    encode_scrape_request_for_family, response_transaction, scrape_batch_size,
};

mod dual;
mod http_transport;
pub use dual::{DualAnnounce, DualAnnounceOptions, UdpAnnounceEndpoints};
use http_transport::{HttpTransport, body_error, check_http_target, http_err};

/// Settings for [`TrackerClient`] and [`HttpTracker`].
#[derive(Clone, Debug)]
pub struct ClientConfig {
    /// Total timeout of one HTTP tracker exchange, including redirects and the response body.
    pub http_timeout: Duration,
    /// Largest accepted HTTP response body.
    pub max_response_len: usize,
    /// `User-Agent` header.
    pub user_agent: String,
    /// Must be false. Client construction rejects system proxies because they can resolve
    /// and connect to destinations independently of the tracker's address validation.
    pub system_proxy: bool,
    /// UDP retransmit schedule.
    pub udp_schedule: RetransmitSchedule,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            http_timeout: Duration::from_secs(30),
            max_response_len: 1024 * 1024,
            user_agent: concat!("nertorrent/", env!("CARGO_PKG_VERSION")).to_owned(),
            system_proxy: false,
            udp_schedule: RetransmitSchedule::BEP15,
        }
    }
}

/// Additional resource limits for the standalone tracker clients.
#[derive(Clone, Copy, Debug)]
pub struct ClientLimits {
    /// Reply limits. HTTP body size also obeys [ClientConfig::max_response_len].
    pub responses: ResponseLimits,
    /// Maximum redirects followed per HTTP request. Default: 10.
    pub http_redirects: usize,
    /// Maximum time allowed for UDP endpoint resolution. Default: five seconds.
    pub udp_dns_timeout: Duration,
    /// Maximum queued or running system DNS lookups per client. Default: 128.
    /// A lookup keeps its slot until the system resolver returns.
    pub dns_lookups: usize,
    /// Maximum UDP endpoints cached across requests. Default: 256.
    pub udp_cached_endpoints: usize,
}

impl ClientLimits {
    fn for_config(config: &ClientConfig) -> Self {
        Self {
            responses: ResponseLimits {
                http_body_bytes: config.max_response_len,
                ..ResponseLimits::default()
            },
            ..Self::default()
        }
    }
}

impl Default for ClientLimits {
    fn default() -> Self {
        Self {
            responses: ResponseLimits::default(),
            http_redirects: 10,
            udp_dns_timeout: Duration::from_secs(5),
            dns_lookups: 128,
            udp_cached_endpoints: 256,
        }
    }
}

fn net_err(e: impl std::fmt::Display) -> TrackerError {
    TrackerError::Network(e.to_string())
}

fn parse_url(url: &str) -> Result<Url, TrackerError> {
    Url::parse(url).map_err(|e| TrackerError::BadUrl(e.to_string()))
}

/// Client for one HTTP(S) tracker announce URL.
#[derive(Clone)]
pub struct HttpTracker {
    transport: HttpTrackerTransport,
    url: String,
    limits: ResponseLimits,
    timeout: Duration,
    policy: TrackerPolicy,
}

#[derive(Clone)]
enum HttpTrackerTransport {
    Checked(HttpTransport),
    CallerManaged(reqwest::Client),
}

impl fmt::Debug for HttpTracker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpTracker")
            .field("origin", &tracker_log_origin(&self.url))
            .finish_non_exhaustive()
    }
}

impl HttpTracker {
    /// Creates a tracker handle (and its own HTTP client) for `announce_url`.
    pub fn new(announce_url: &str, cfg: &ClientConfig) -> Result<Self, TrackerError> {
        Self::new_with_limits(announce_url, cfg, ClientLimits::for_config(cfg))
    }

    /// Creates a tracker with explicit limits.
    pub fn new_with_limits(
        announce_url: &str,
        cfg: &ClientConfig,
        limits: ClientLimits,
    ) -> Result<Self, TrackerError> {
        Self::new_with_limits_and_policy(announce_url, cfg, limits, TrackerPolicy::default())
    }

    /// Creates a tracker with explicit destination policy and default resource limits.
    pub fn new_with_policy(
        announce_url: &str,
        cfg: &ClientConfig,
        policy: TrackerPolicy,
    ) -> Result<Self, TrackerError> {
        Self::new_with_limits_and_policy(announce_url, cfg, ClientLimits::for_config(cfg), policy)
    }

    /// Creates a tracker with explicit resource limits and destination policy.
    pub fn new_with_limits_and_policy(
        announce_url: &str,
        cfg: &ClientConfig,
        limits: ClientLimits,
        policy: TrackerPolicy,
    ) -> Result<Self, TrackerError> {
        Ok(Self::configured(
            HttpTrackerTransport::Checked(HttpTransport::new(
                cfg,
                limits,
                &Resolver::new(limits.dns_lookups),
                None,
                None,
            )?),
            announce_url,
            cfg,
            limits,
            policy,
        ))
    }

    /// Reuses the caller's HTTP client and its TLS settings with a 30-second tracker deadline.
    ///
    /// Use this only for trusted tracker URLs. The handle checks the initial URL and any
    /// literal address it contains. The supplied client controls DNS, proxies and redirects
    /// and is responsible for validating the actual destinations. For untrusted URLs, use
    /// [TrackerClient::http_tracker] or [HttpTracker::new].
    #[must_use]
    pub fn with_client(
        client: reqwest::Client,
        announce_url: &str,
        max_response_len: usize,
    ) -> Self {
        let cfg = ClientConfig {
            max_response_len,
            ..ClientConfig::default()
        };
        let limits = ClientLimits::for_config(&cfg);
        Self::configured(
            HttpTrackerTransport::CallerManaged(client),
            announce_url,
            &cfg,
            limits,
            TrackerPolicy::default(),
        )
    }

    fn configured(
        transport: HttpTrackerTransport,
        announce_url: &str,
        cfg: &ClientConfig,
        limits: ClientLimits,
        policy: TrackerPolicy,
    ) -> Self {
        Self {
            transport,
            url: announce_url.to_owned(),
            limits: ResponseLimits {
                http_body_bytes: cfg.max_response_len.min(limits.responses.http_body_bytes),
                ..limits.responses
            },
            timeout: cfg.http_timeout,
            policy,
        }
    }

    async fn get(
        &self,
        url: Url,
        allow_local: bool,
        ipv6: Option<bool>,
    ) -> Result<HttpReply, TrackerError> {
        tokio::time::timeout(self.timeout, self.read_response(url, allow_local, ipv6))
            .await
            .map_err(|_| TrackerError::Timeout)?
    }

    async fn read_response(
        &self,
        url: Url,
        allow_local: bool,
        ipv6: Option<bool>,
    ) -> Result<HttpReply, TrackerError> {
        let (mut resp, source) = match &self.transport {
            HttpTrackerTransport::Checked(transport) => {
                transport.get(url, allow_local, self.policy, ipv6).await?
            }
            HttpTrackerTransport::CallerManaged(client) => {
                check_http_target(&url, allow_local)?;
                let resp = client.get(url).send().await.map_err(http_err)?;
                // The remote address could belong to a proxy instead of the tracker.
                (Response::Reqwest(resp), HttpTrackerSource::Unknown)
            }
        };
        let status = resp.status();
        if resp
            .content_length()
            .is_some_and(|l| l > self.limits.http_body_bytes as u64)
        {
            return Err(status_error(status, TrackerError::ResponseTooLarge));
        }
        let mut body = Vec::new();
        while let Some(chunk) = resp
            .chunk()
            .await
            .map_err(|e| status_error(status, body_error(e)))?
        {
            if chunk.len() > self.limits.http_body_bytes - body.len() {
                return Err(status_error(status, TrackerError::ResponseTooLarge));
            }
            body.extend_from_slice(&chunk);
        }
        Ok(HttpReply {
            status,
            body,
            source,
        })
    }

    /// Sends an announce and parses the response.
    pub async fn announce(&self, req: &AnnounceRequest) -> Result<AnnounceResponse, TrackerError> {
        self.announce_with_source(req)
            .await
            .map(|(response, _)| response)
    }

    /// Sends an announce and returns the parsed response with the final tracker source.
    ///
    /// Callers accepting peers from public or unknown sources should filter them with
    /// [crate::is_public_peer_addr]. Handles built with [Self::with_client] report
    /// [HttpTrackerSource::Unknown] because the caller manages the transport.
    pub async fn announce_with_source(
        &self,
        req: &AnnounceRequest,
    ) -> Result<(AnnounceResponse, HttpTrackerSource), TrackerError> {
        self.announce_with_ips(req, None, None, None).await
    }

    /// Like [Self::announce_with_source], but connects to the tracker only over IPv6
    /// (`ipv6 == true`) or only over IPv4, so that the tracker sees our address in that family
    /// and answers with peers of it. A dual-stack client announces once per family, as
    /// libtorrent does per listen socket. Fails when the tracker has no permitted address in
    /// that family. Handles built with [Self::with_client] and proxied clients ignore the
    /// restriction (the transport picks the family).
    pub async fn announce_with_source_over(
        &self,
        req: &AnnounceRequest,
        ipv6: bool,
    ) -> Result<(AnnounceResponse, HttpTrackerSource), TrackerError> {
        self.announce_with_ips(req, None, None, Some(ipv6)).await
    }

    async fn announce_with_ips(
        &self,
        req: &AnnounceRequest,
        ipv4: Option<Ipv4Addr>,
        ipv6: Option<Ipv6Addr>,
        family_v6: Option<bool>,
    ) -> Result<(AnnounceResponse, HttpTrackerSource), TrackerError> {
        let base = parse_url(&self.url)?;
        let allow_local = self.policy.allows_local(&base, false);
        let url = parse_url(&build_announce_url_with_ips(base.as_str(), req, ipv4, ipv6))?;
        let reply = self.get(url, allow_local, family_v6).await?;
        let response = check_status(
            reply.status,
            parse_announce_response_with_limits(&reply.body, self.limits),
        )?;
        Ok((response, reply.source))
    }

    /// Scrapes `hashes` (the tracker URL must support scrape, see [`scrape_url`]).
    pub async fn scrape(&self, hashes: &[Id20]) -> Result<Vec<(Id20, ScrapeEntry)>, TrackerError> {
        Ok(self.scrape_with_metadata(hashes).await?.entries)
    }

    /// Scrapes `hashes` and returns any minimum scrape interval alongside the entries.
    pub async fn scrape_with_metadata(
        &self,
        hashes: &[Id20],
    ) -> Result<ScrapeResponse, TrackerError> {
        if hashes.len() > self.limits.http_scrape_entries {
            return Err(TrackerError::TooManyHashes);
        }
        let announce = parse_url(&self.url)?;
        let base = scrape_url(announce.as_str())
            .ok_or_else(|| TrackerError::BadUrl("announce url has no scrape form".into()))?;
        let url = parse_url(&build_scrape_url(&base, hashes))?;
        let reply = self
            .get(url, self.policy.allow_local_trackers, None)
            .await?;
        check_status(
            reply.status,
            parse_scrape_response_with_metadata(&reply.body, self.limits),
        )
    }
}

struct HttpReply {
    status: reqwest::StatusCode,
    body: Vec<u8>,
    source: HttpTrackerSource,
}

fn check_status<T>(
    status: reqwest::StatusCode,
    result: Result<T, TrackerError>,
) -> Result<T, TrackerError> {
    if status.is_success() {
        result
    } else {
        Err(TrackerError::HttpStatus {
            status: status.as_u16(),
            failure_reason: result.err().and_then(|error| match error {
                TrackerError::Failure(reason) => Some(reason),
                _ => None,
            }),
        })
    }
}

fn status_error(status: reqwest::StatusCode, error: TrackerError) -> TrackerError {
    if status.is_success() || error == TrackerError::NetworkClosed {
        return error;
    }
    TrackerError::HttpStatus {
        status: status.as_u16(),
        failure_reason: None,
    }
}

/// Connection ids by tracker address, shareable between trackers and torrents.
#[derive(Clone, Debug)]
pub struct ConnectionCache(Arc<Mutex<HashMap<SocketAddr, ConnectionId>>>, usize);

impl Default for ConnectionCache {
    fn default() -> Self {
        Self::with_capacity_limit(ClientLimits::default().udp_cached_endpoints)
    }
}

impl ConnectionCache {
    /// Empty cache.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates an empty cache with a maximum number of retained endpoints.
    #[must_use]
    pub fn with_capacity_limit(max_endpoints: usize) -> Self {
        Self(Arc::default(), max_endpoints)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<SocketAddr, ConnectionId>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A still-valid connection id for `addr`.
    #[must_use]
    pub fn get(&self, addr: SocketAddr, now: Instant) -> Option<ConnectionId> {
        self.lock().get(&addr).copied().filter(|c| c.is_valid(now))
    }

    /// Stores a connection id.
    pub fn insert(&self, addr: SocketAddr, id: ConnectionId) {
        if self.1 == 0 {
            return;
        }
        let mut cache = self.lock();
        if cache.len() >= self.1
            && !cache.contains_key(&addr)
            && let Some(oldest) = cache
                .iter()
                .min_by_key(|(_, id)| id.obtained)
                .map(|(&addr, _)| addr)
        {
            cache.remove(&oldest);
        }
        cache.insert(addr, id);
    }

    /// Forgets the id for `addr`.
    pub fn remove(&self, addr: SocketAddr) {
        self.lock().remove(&addr);
    }
}

/// Client for one UDP tracker (`udp://host:port[/announce]`).
#[derive(Clone)]
pub struct UdpTracker {
    host: Host<String>,
    port: u16,
    request_string: Result<Box<str>, TrackerError>,
    schedule: RetransmitSchedule,
    cache: ConnectionCache,
    resolver: Resolver,
    limits: ClientLimits,
    allow_local: bool,
}

impl fmt::Debug for UdpTracker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UdpTracker")
            .field("host", &self.host)
            .field("port", &self.port)
            .finish_non_exhaustive()
    }
}

fn literal_host(host: Host<&str>) -> Host<String> {
    // URL parsing treats dotted IPv4 as an opaque host for the non-special UDP scheme.
    match host {
        Host::Domain(domain) => match domain.parse::<Ipv4Addr>() {
            Ok(ip) => Host::Ipv4(ip),
            Err(_) => Host::Domain(domain.to_owned()),
        },
        literal => literal.to_owned(),
    }
}

impl UdpTracker {
    /// Parses a `udp://` URL. Uses the BEP 15 schedule and a private connection cache.
    pub fn new(url: &str) -> Result<Self, TrackerError> {
        Self::new_with_limits(url, ClientLimits::default())
    }

    /// Parses a UDP tracker URL and applies explicit reply, DNS and cache limits.
    pub fn new_with_limits(url: &str, limits: ClientLimits) -> Result<Self, TrackerError> {
        Self::new_with_limits_and_policy(url, limits, TrackerPolicy::default())
    }

    /// Parses a UDP tracker URL and uses the explicit destination policy.
    pub fn new_with_policy(url: &str, policy: TrackerPolicy) -> Result<Self, TrackerError> {
        Self::new_with_limits_and_policy(url, ClientLimits::default(), policy)
    }

    /// Parses a UDP tracker URL with explicit resource limits and destination policy.
    pub fn new_with_limits_and_policy(
        url: &str,
        limits: ClientLimits,
        policy: TrackerPolicy,
    ) -> Result<Self, TrackerError> {
        let u = parse_url(url)?;
        Self::from_url(
            &u,
            RetransmitSchedule::BEP15,
            ConnectionCache::with_capacity_limit(limits.udp_cached_endpoints),
            Resolver::new(limits.dns_lookups),
            limits,
            policy,
        )
    }

    fn from_url(
        u: &Url,
        schedule: RetransmitSchedule,
        cache: ConnectionCache,
        resolver: Resolver,
        limits: ClientLimits,
        policy: TrackerPolicy,
    ) -> Result<Self, TrackerError> {
        if u.scheme() != "udp" {
            return Err(TrackerError::UnsupportedScheme(u.scheme().to_owned()));
        }
        let host = u
            .host()
            .map(literal_host)
            .ok_or_else(|| TrackerError::BadUrl("missing host".into()))?;
        let port = u
            .port()
            .filter(|&port| port != 0)
            .ok_or_else(|| TrackerError::BadUrl("UDP tracker needs a nonzero port".into()))?;
        Ok(Self {
            host,
            port,
            // Keep scrape and endpoint resolution usable even if URLData is too large.
            request_string: announce_request_string(u).map(Into::into),
            schedule,
            cache,
            resolver,
            limits,
            allow_local: policy.allows_local(u, false),
        })
    }

    /// Replaces the retransmit schedule. The wire exchange allows attempts 0–8.
    #[must_use]
    pub const fn with_schedule(mut self, schedule: RetransmitSchedule) -> Self {
        self.schedule = schedule;
        self
    }

    /// Uses a shared connection-id cache.
    #[must_use]
    pub fn with_cache(mut self, cache: ConnectionCache) -> Self {
        self.cache = cache;
        self
    }

    async fn resolve_addresses(&self) -> Result<Vec<SocketAddr>, TrackerError> {
        match &self.host {
            Host::Ipv4(a) => Ok(vec![SocketAddr::new(IpAddr::V4(*a), self.port)]),
            Host::Ipv6(a) => Ok(vec![SocketAddr::new(IpAddr::V6(*a), self.port)]),
            Host::Domain(d) => tokio::time::timeout(
                self.limits.udp_dns_timeout,
                self.resolver.lookup(d.clone(), self.port),
            )
            .await
            .map_err(|_| TrackerError::Timeout)?
            .map_err(|_| TrackerError::Network("UDP tracker DNS lookup failed".into())),
        }
    }

    async fn resolve(&self, ipv6: Option<bool>) -> Result<Option<SocketAddr>, TrackerError> {
        let mut allowed = self
            .resolve_addresses()
            .await?
            .into_iter()
            .filter(|addr| self.allow_local || is_public_ip(addr.ip()))
            .filter(|addr| {
                self.resolver
                    .binding()
                    .is_none_or(|binding| binding.supports(addr.ip()))
            })
            .peekable();
        if allowed.peek().is_none() {
            return Err(TrackerError::Network(
                "no permitted UDP tracker address".into(),
            ));
        }
        Ok(allowed.find(|addr| ipv6.is_none_or(|v6| addr.is_ipv6() == v6)))
    }

    async fn resolve_address(&self) -> Result<SocketAddr, TrackerError> {
        self.resolve(None)
            .await?
            .ok_or_else(|| TrackerError::Network("no UDP tracker address".into()))
    }

    /// Sends an announce with the URL's path and query as BEP 41 URLData. Returns
    /// [`TrackerError::RequestTooLarge`] if the destination's datagram budget is exceeded.
    pub async fn announce(&self, req: &AnnounceRequest) -> Result<AnnounceResponse, TrackerError> {
        // Reject URLData that cannot fit either address family before DNS resolution.
        if let Err(error) = &self.request_string {
            return Err(error.clone());
        }
        self.announce_to(self.resolve_address().await?, req).await
    }

    async fn announce_to(
        &self,
        addr: SocketAddr,
        req: &AnnounceRequest,
    ) -> Result<AnnounceResponse, TrackerError> {
        let request_string = self.request_string.as_deref().map_err(Clone::clone)?;
        let ipv6 = addr.is_ipv6();
        announce_packet_len(request_string.len(), ipv6)?;
        let socket = connect_udp_socket(addr, self.resolver.binding()).await?;
        self.exchange(
            &socket,
            addr,
            |conn, txid| {
                encode_announce_request_with_url_data(conn, txid, req, ipv6, request_string)
            },
            |r| match r {
                UdpResponse::Announce { response, .. } => Some(response),
                _ => None,
            },
        )
        .await
    }

    async fn announce_to_checked(
        &self,
        addr: SocketAddr,
        url: &Url,
        req: &AnnounceRequest,
    ) -> Result<AnnounceResponse, TrackerError> {
        if addr.port() == 0 {
            return Err(TrackerError::Network(
                "UDP tracker address needs a nonzero port".into(),
            ));
        }
        let public_responder = is_public_ip(addr.ip());
        if !public_responder && !self.allow_local {
            let origin = tracker_log_origin(url.as_str()).unwrap_or_default();
            return Err(TrackerError::Network(format!(
                "no permitted UDP tracker address for {origin}"
            )));
        }
        let mut response = self.announce_to(addr, req).await?;
        if public_responder {
            response.peers.retain(|&peer| is_public_peer_addr(peer));
        }
        Ok(response)
    }

    /// Scrapes in MTU-sized batches and returns entries in request order. A count mismatch
    /// in any batch fails the operation. An empty slice returns immediately.
    pub async fn scrape(&self, hashes: &[Id20]) -> Result<Vec<(Id20, ScrapeEntry)>, TrackerError> {
        if hashes.is_empty() {
            return Ok(Vec::new());
        }
        let addr = self.resolve_address().await?;
        let socket = connect_udp_socket(addr, self.resolver.binding()).await?;
        let ipv6 = addr.is_ipv6();
        let mut result = Vec::with_capacity(hashes.len());
        for batch in hashes.chunks(scrape_batch_size(ipv6)) {
            let response = self
                .exchange(
                    &socket,
                    addr,
                    |conn, txid| encode_scrape_request_for_family(conn, txid, batch, ipv6),
                    |r| matches!(r, UdpResponse::Scrape { .. }).then_some(r),
                )
                .await?;
            result.extend(
                batch
                    .iter()
                    .copied()
                    .zip(response.into_scrape_entries(batch.len())?),
            );
        }
        Ok(result)
    }

    /// Runs one request/response exchange with the retransmit schedule.
    async fn exchange<T>(
        &self,
        socket: &UdpSocket,
        addr: SocketAddr,
        build: impl Fn(u64, u32) -> Result<Vec<u8>, TrackerError>,
        pick: impl Fn(UdpResponse) -> Option<T>,
    ) -> Result<T, TrackerError> {
        let mut n = 0;
        while n <= MAX_RETRANSMIT_N
            && let Some(wait) = self.schedule.timeout(n)
        {
            let attempt = self.attempt(socket, addr, &build, &pick);
            if let Ok(result) = tokio::time::timeout(wait, attempt).await {
                return result;
            }
            n += 1;
        }
        Err(TrackerError::Timeout)
    }

    /// One attempt: make sure we have a connection id, send the request, wait for the reply.
    async fn attempt<T>(
        &self,
        socket: &UdpSocket,
        addr: SocketAddr,
        build: &impl Fn(u64, u32) -> Result<Vec<u8>, TrackerError>,
        pick: &impl Fn(UdpResponse) -> Option<T>,
    ) -> Result<T, TrackerError> {
        let v6 = addr.is_ipv6();
        let conn = match self.cache.get(addr, Instant::now()) {
            Some(c) => c.id,
            None => {
                let txid = rand::random::<u32>();
                socket
                    .send(&encode_connect_request(txid))
                    .await
                    .map_err(net_err)?;
                let id = recv_matching(socket, txid, v6, self.limits.responses, |r| match r {
                    UdpResponse::Connect { connection_id, .. } => Some(connection_id),
                    _ => None,
                })
                .await?;
                self.cache
                    .insert(addr, ConnectionId::new(id, Instant::now()));
                id
            }
        };
        let txid = rand::random::<u32>();
        socket.send(&build(conn, txid)?).await.map_err(net_err)?;
        let result = recv_matching(socket, txid, v6, self.limits.responses, pick).await;
        if matches!(result, Err(TrackerError::Failure(_))) {
            // The id may have expired on the tracker side; reconnect next time.
            self.cache.remove(addr);
        }
        result
    }
}

async fn connect_udp_socket(
    addr: SocketAddr,
    binding: Option<&Binding>,
) -> Result<UdpSocket, TrackerError> {
    let local: SocketAddr = if addr.is_ipv4() {
        (std::net::Ipv4Addr::UNSPECIFIED, 0).into()
    } else {
        (std::net::Ipv6Addr::UNSPECIFIED, 0).into()
    };
    let socket = match binding {
        Some(binding) if !binding.supports(addr.ip()) => {
            return Err(TrackerError::NoAddressForFamily);
        }
        Some(binding) => binding.udp(addr.is_ipv6()),
        None => UdpSocket::bind(local).await,
    }
    .map_err(net_err)?;
    socket.connect(addr).await.map_err(net_err)?;
    Ok(socket)
}

/// Receives datagrams until one decodes, matches `txid` and is accepted by `pick`. Datagrams
/// with another transaction id or malformed payload are ignored. Matching error or oversized
/// packets terminate the exchange.
async fn recv_matching<T>(
    socket: &UdpSocket,
    txid: u32,
    peers_v6: bool,
    limits: ResponseLimits,
    pick: impl Fn(UdpResponse) -> Option<T>,
) -> Result<T, TrackerError> {
    let capacity = if cfg!(windows) {
        // Winsock reports truncation as an error, so receive the full datagram to read its ID.
        usize::from(u16::MAX)
    } else {
        // Keep the transaction header even with limits smaller than the smallest reply.
        (limits.udp_reply_bytes() + 1).max(RESPONSE_HEADER_BYTES)
    };
    let mut buf = vec![0u8; capacity];
    loop {
        let n = socket.recv(&mut buf).await.map_err(net_err)?;
        if response_transaction(&buf[..n]) != Some(txid) {
            continue;
        }
        let resp = match decode_response_with_limits(&buf[..n], peers_v6, limits) {
            Ok(resp) => resp,
            Err(TrackerError::ResponseTooLarge) => return Err(TrackerError::ResponseTooLarge),
            Err(_) => continue,
        };
        if let UdpResponse::Error { message, .. } = resp {
            return Err(TrackerError::Failure(message));
        }
        if let Some(v) = pick(resp) {
            return Ok(v);
        }
    }
}

/// Scheme dispatcher over HTTP(S) and UDP trackers with a shared HTTP client and UDP
/// connection-id cache. HTTPS uses platform trust when available and bundled Mozilla roots
/// when the system store cannot be loaded.
#[derive(Clone, Debug)]
pub struct TrackerClient {
    http: HttpTransport,
    cfg: ClientConfig,
    cache: ConnectionCache,
    resolver: Resolver,
    limits: ClientLimits,
    policy: TrackerPolicy,
}

impl TrackerClient {
    /// Builds a client.
    pub fn new(cfg: ClientConfig) -> Result<Self, TrackerError> {
        let limits = ClientLimits::for_config(&cfg);
        Self::new_with_limits(cfg, limits)
    }

    /// Builds a client with explicit resource limits.
    pub fn new_with_limits(cfg: ClientConfig, limits: ClientLimits) -> Result<Self, TrackerError> {
        Self::new_with_limits_and_policy(cfg, limits, TrackerPolicy::default())
    }

    /// Builds a client with explicit destination policy and default resource limits.
    pub fn new_with_policy(cfg: ClientConfig, policy: TrackerPolicy) -> Result<Self, TrackerError> {
        let limits = ClientLimits::for_config(&cfg);
        Self::new_with_limits_and_policy(cfg, limits, policy)
    }

    /// Builds a client with explicit resource limits and destination policy.
    pub fn new_with_limits_and_policy(
        cfg: ClientConfig,
        limits: ClientLimits,
        policy: TrackerPolicy,
    ) -> Result<Self, TrackerError> {
        Self::build(cfg, limits, policy, None, None)
    }

    /// Builds a client whose HTTP(S) requests all go through `proxy` (a SOCKS5 or HTTP proxy
    /// given as an address, so that no lookup of the proxy name runs through the tracker
    /// resolver). Destination policy: literal IP targets are checked as without a proxy, and
    /// the DNS answers cannot be (the proxy resolves host names), so domain targets pass
    /// the address check; redirects never inherit local permissions from the connection,
    /// whose peer is the proxy. UDP trackers are unaffected and still go direct, so
    /// callers that must not leak should not use them.
    pub fn new_with_proxy(
        cfg: ClientConfig,
        policy: TrackerPolicy,
        proxy: reqwest::Proxy,
    ) -> Result<Self, TrackerError> {
        let limits = ClientLimits::for_config(&cfg);
        Self::build(cfg, limits, policy, Some(&proxy), None)
    }

    /// Builds a client whose DNS, HTTP(S), and one-off UDP exchanges use the resolved binding.
    pub fn new_with_binding(
        cfg: ClientConfig,
        policy: TrackerPolicy,
        binding: Binding,
    ) -> Result<Self, TrackerError> {
        Self::new_with_binding_generation(cfg, policy, binding, CancellationToken::new())
    }

    /// Builds a bound client whose HTTP exchanges close when the generation retires.
    pub fn new_with_binding_generation(
        cfg: ClientConfig,
        policy: TrackerPolicy,
        binding: Binding,
        cancel: CancellationToken,
    ) -> Result<Self, TrackerError> {
        let limits = ClientLimits::for_config(&cfg);
        Self::build(cfg, limits, policy, None, Some((binding, cancel)))
    }

    fn build(
        cfg: ClientConfig,
        limits: ClientLimits,
        policy: TrackerPolicy,
        proxy: Option<&reqwest::Proxy>,
        bound: Option<(Binding, CancellationToken)>,
    ) -> Result<Self, TrackerError> {
        let (binding, cancel) = bound.unzip();
        let resolver = Resolver::with_binding(limits.dns_lookups, binding);
        Ok(Self {
            http: HttpTransport::new(&cfg, limits, &resolver, proxy, cancel)?,
            cfg,
            cache: ConnectionCache::with_capacity_limit(limits.udp_cached_endpoints),
            resolver,
            limits,
            policy,
        })
    }

    /// Creates an HTTP handle sharing this client's destination policy, transport and DNS budget.
    #[must_use]
    pub fn http_tracker(&self, url: &str) -> HttpTracker {
        HttpTracker::configured(
            HttpTrackerTransport::Checked(self.http.clone()),
            url,
            &self.cfg,
            self.limits,
            self.policy,
        )
    }

    fn udp_tracker(&self, u: &Url) -> Result<UdpTracker, TrackerError> {
        UdpTracker::from_url(
            u,
            self.cfg.udp_schedule,
            self.cache.clone(),
            self.resolver.clone(),
            self.limits,
            self.policy,
        )
    }

    /// Resolves a UDP URL for a caller-owned UDP socket or mux.
    ///
    /// Pass `Some(true)` for an IPv6 socket, `Some(false)` for IPv4, or `None` for either.
    /// `Ok(None)` means a permitted endpoint exists in another address family. Pass the
    /// returned address directly to the mux or to [Self::announce_to] to use the checked DNS result.
    pub async fn resolve_udp_endpoint(
        &self,
        url: &str,
        ipv6: Option<bool>,
    ) -> Result<Option<SocketAddr>, TrackerError> {
        self.udp_tracker(&parse_url(url)?)?.resolve(ipv6).await
    }

    /// Announces to a resolved UDP tracker address using a one-off socket in its address family.
    ///
    /// The caller supplies the endpoint, for example from [Self::resolve_udp_endpoint].
    /// The UDP tracker `url` supplies the BEP 41 URLData, local-destination policy context and
    /// origin used in policy errors. This method accepts replies only from `addr` and skips DNS.
    ///
    /// A public `addr` admits only peers accepted by [is_public_peer_addr]. An allowed non-public
    /// `addr` retains all peers accepted by the UDP decoder. The responder's IP determines which
    /// rule applies.
    pub async fn announce_to(
        &self,
        addr: SocketAddr,
        url: &Url,
        req: &AnnounceRequest,
    ) -> Result<AnnounceResponse, TrackerError> {
        self.udp_tracker(url)?
            .announce_to_checked(addr, url, req)
            .await
    }

    /// Announces to `url`, picking the protocol by scheme (`http`, `https`, `udp`).
    pub async fn announce(
        &self,
        url: &str,
        req: &AnnounceRequest,
    ) -> Result<AnnounceResponse, TrackerError> {
        let u = parse_url(url)?;
        match u.scheme() {
            "http" | "https" => self.http_tracker(url).announce(req).await,
            "udp" => self.udp_tracker(&u)?.announce(req).await,
            other => Err(TrackerError::UnsupportedScheme(other.to_owned())),
        }
    }

    /// Scrapes `hashes` from the tracker announcing at `url`.
    pub async fn scrape(
        &self,
        url: &str,
        hashes: &[Id20],
    ) -> Result<Vec<(Id20, ScrapeEntry)>, TrackerError> {
        Ok(self.scrape_with_metadata(url, hashes).await?.entries)
    }

    /// Scrapes `hashes` by scheme, retaining the minimum request interval from HTTP replies.
    pub async fn scrape_with_metadata(
        &self,
        url: &str,
        hashes: &[Id20],
    ) -> Result<ScrapeResponse, TrackerError> {
        let u = parse_url(url)?;
        match u.scheme() {
            "http" | "https" => self.http_tracker(url).scrape_with_metadata(hashes).await,
            "udp" => Ok(ScrapeResponse {
                entries: self.udp_tracker(&u)?.scrape(hashes).await?,
                min_request_interval: None,
            }),
            other => Err(TrackerError::UnsupportedScheme(other.to_owned())),
        }
    }
}

/// One-shot announce with default settings: builds a [`TrackerClient`] and dispatches by
/// scheme. Prefer a long-lived [`TrackerClient`] for repeated use.
pub async fn announce(url: &str, req: &AnnounceRequest) -> Result<AnnounceResponse, TrackerError> {
    TrackerClient::new(ClientConfig::default())?
        .announce(url, req)
        .await
}

#[cfg(test)]
mod limit_tests;
#[cfg(test)]
mod security_tests;

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;
    use crate::types::Event;
    use crate::udp::{
        UdpRequest, decode_request, encode_announce_response_v4, encode_connect_response,
        encode_error_response,
    };

    #[test]
    fn ip_literal_tracker_hosts_use_strict_ipv4_syntax() {
        let ipv4 = UdpTracker::new("udp://93.184.216.34:6969/announce").unwrap();
        assert_eq!(
            ipv4.host,
            Host::<String>::Ipv4(Ipv4Addr::new(93, 184, 216, 34))
        );
        let ipv6 = UdpTracker::new("udp://[2001:db8::1]:6969/announce").unwrap();
        assert_eq!(
            ipv6.host,
            Host::<String>::Ipv6("2001:db8::1".parse().unwrap())
        );
        for host in [
            "tracker.example",
            "0177.0.0.1",
            "0x7f.0.0.1",
            "127.1",
            "127.0.0.1.",
        ] {
            let tracker = UdpTracker::new(&format!("udp://{host}:6969/announce")).unwrap();
            assert_eq!(tracker.host, Host::Domain(host.to_owned()));
        }
    }

    fn tracker_with_failing_dns(
        url: &str,
        policy: TrackerPolicy,
        lookups: Arc<AtomicUsize>,
    ) -> UdpTracker {
        let resolver = Resolver::with_lookup(
            1,
            Arc::new(move |_| {
                lookups.fetch_add(1, Ordering::Relaxed);
                Err(std::io::ErrorKind::NotFound.into())
            }),
        );
        UdpTracker::from_url(
            &Url::parse(url).unwrap(),
            RetransmitSchedule::BEP15,
            ConnectionCache::default(),
            resolver,
            ClientLimits::default(),
            policy,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn ip_literal_udp_tracker_resolves_without_dns() {
        let lookups = Arc::new(AtomicUsize::new(0));
        let tracker = tracker_with_failing_dns(
            "udp://93.184.216.34:6969/announce",
            TrackerPolicy::default(),
            Arc::clone(&lookups),
        );
        let addr = tracker.resolve(Some(false)).await;
        assert_eq!(lookups.load(Ordering::Relaxed), 0);
        assert_eq!(
            addr.unwrap(),
            Some(SocketAddr::from(([93, 184, 216, 34], 6969)))
        );
        assert_eq!(tracker.resolve(Some(true)).await.unwrap(), None);
    }

    #[tokio::test]
    async fn ip_literal_udp_tracker_with_query_requires_local_opt_in() {
        let url = "udp://127.0.0.1:6969/announce?x=1";
        let lookups = Arc::new(AtomicUsize::new(0));
        let tracker = tracker_with_failing_dns(url, TrackerPolicy::default(), Arc::clone(&lookups));
        assert!(matches!(
            tracker.resolve_address().await,
            Err(TrackerError::Network(message)) if message == "no permitted UDP tracker address"
        ));

        let opt_in = TrackerPolicy {
            allow_local_trackers: true,
        };
        let tracker = tracker_with_failing_dns(url, opt_in, Arc::clone(&lookups));
        assert_eq!(
            tracker.resolve_address().await.unwrap(),
            SocketAddr::from(([127, 0, 0, 1], 6969))
        );
        assert_eq!(lookups.load(Ordering::Relaxed), 0);
    }

    pub(super) fn req() -> AnnounceRequest {
        let mut r = AnnounceRequest::new(Id20([0xAB; 20]), Id20(*b"-NT0001-abcdefghijkl"), 6881);
        r.event = Some(Event::Started);
        r.left = 5;
        r
    }

    pub(super) fn test_cfg() -> ClientConfig {
        ClientConfig {
            system_proxy: false,
            http_timeout: Duration::from_secs(5),
            udp_schedule: RetransmitSchedule::new(Duration::from_millis(100), 3),
            ..ClientConfig::default()
        }
    }

    pub(super) const LAN_POLICY: TrackerPolicy = TrackerPolicy {
        allow_local_trackers: true,
    };

    /// Serves one HTTP response; returns the port and a handle yielding the request head.
    pub(super) async fn fake_http(
        status_line: &'static str,
        body: Vec<u8>,
    ) -> (u16, tokio::task::JoinHandle<String>) {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        let h = tokio::spawn(async move {
            let (mut s, _) = l.accept().await.unwrap();
            let mut head = Vec::new();
            let mut b = [0u8; 1024];
            while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = s.read(&mut b).await.unwrap();
                if n == 0 {
                    break;
                }
                head.extend_from_slice(&b[..n]);
            }
            let resp = format!(
                "HTTP/1.1 {status_line}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            s.write_all(resp.as_bytes()).await.unwrap();
            s.write_all(&body).await.unwrap();
            s.shutdown().await.ok();
            String::from_utf8_lossy(&head).into_owned()
        });
        (port, h)
    }

    #[tokio::test]
    async fn http_announce_loopback() {
        let mut body = b"d8:intervali600e5:peers6:".to_vec();
        body.extend_from_slice(&[127, 0, 0, 1, 0x1A, 0xE1]);
        body.push(b'e');
        let (port, head) = fake_http("200 OK", body).await;
        let t = HttpTracker::new_with_policy(
            &format!("http://127.0.0.1:{port}/announce?pk=1#ignored?pk=2"),
            &test_cfg(),
            LAN_POLICY,
        )
        .unwrap();
        let r = t.announce(&req()).await.unwrap();
        assert_eq!(r.interval, 600);
        assert_eq!(
            r.peers,
            vec!["127.0.0.1:6881".parse::<SocketAddr>().unwrap()]
        );
        let head = head.await.unwrap();
        let line = head.lines().next().unwrap();
        assert!(
            line.starts_with("GET /announce?pk=1&info_hash=%AB%AB"),
            "{line}"
        );
        assert!(line.contains("&event=started"));
        assert!(line.contains("&left=5"));
    }

    #[tokio::test]
    async fn http_failure_reason_and_status() {
        let (port, _h) = fake_http("200 OK", b"d14:failure reason3:bade".to_vec()).await;
        let t =
            HttpTracker::new(&format!("http://127.0.0.1:{port}/announce"), &test_cfg()).unwrap();
        assert_eq!(
            t.announce(&req()).await,
            Err(TrackerError::Failure("bad".into()))
        );
        let (port, _h) = fake_http("503 Service Unavailable", b"<html>".to_vec()).await;
        let t =
            HttpTracker::new(&format!("http://127.0.0.1:{port}/announce"), &test_cfg()).unwrap();
        assert!(matches!(
            t.announce(&req()).await,
            Err(TrackerError::HttpStatus { status: 503, .. })
        ));
    }

    #[test]
    fn http_error_status_rejects_success_bodies_and_preserves_failure_reasons() {
        let status = reqwest::StatusCode::FORBIDDEN;
        assert_eq!(
            check_status(
                status,
                parse_announce_response_with_limits(b"d8:intervali42ee", ResponseLimits::default())
            ),
            Err(TrackerError::HttpStatus {
                status: 403,
                failure_reason: None
            })
        );
        let result = parse_scrape_response_with_metadata(
            b"d14:failure reason14:Not authorizede",
            ResponseLimits::default(),
        );
        let error = check_status(status, result).unwrap_err();
        assert_eq!(error.failure_reason(), Some("Not authorized"));
        assert_eq!(error.to_string(), "HTTP status 403");
    }

    #[tokio::test]
    async fn http_response_cap() {
        let (port, _h) = fake_http("200 OK", vec![b'x'; 5000]).await;
        let cfg = ClientConfig {
            max_response_len: 1000,
            ..test_cfg()
        };
        let t = HttpTracker::new(&format!("http://127.0.0.1:{port}/announce"), &cfg).unwrap();
        assert_eq!(
            t.announce(&req()).await,
            Err(TrackerError::ResponseTooLarge)
        );
    }

    #[tokio::test]
    async fn http_scrape_loopback() {
        let mut body = b"d5:filesd20:".to_vec();
        body.extend_from_slice(&[0xAB; 20]);
        body.extend_from_slice(b"d8:completei1e10:downloadedi2e10:incompletei3eeee");
        let (port, head) = fake_http("200 OK", body).await;
        let t = HttpTracker::new_with_policy(
            &format!("http://127.0.0.1:{port}/announce#ignored?pk=2"),
            &test_cfg(),
            LAN_POLICY,
        )
        .unwrap();
        let r = t.scrape(&[Id20([0xAB; 20])]).await.unwrap();
        assert_eq!(r[0].1.complete, Some(1));
        assert!(head.await.unwrap().starts_with("GET /scrape?info_hash=%AB"));
    }

    /// A fake UDP tracker. `drop_first` swallows that many datagrams before answering.
    async fn fake_udp(
        drop_first: usize,
        error_on_announce: bool,
    ) -> (u16, tokio::task::JoinHandle<Vec<UdpRequest>>) {
        let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = sock.local_addr().unwrap().port();
        let h = tokio::spawn(async move {
            let mut seen = Vec::new();
            let mut dropped = 0;
            let mut buf = [0u8; 2048];
            loop {
                let Ok(Ok((n, from))) =
                    tokio::time::timeout(Duration::from_millis(700), sock.recv_from(&mut buf))
                        .await
                else {
                    return seen;
                };
                if dropped < drop_first {
                    dropped += 1;
                    continue;
                }
                let Ok(req) = decode_request(&buf[..n]) else {
                    continue;
                };
                let reply = match &req {
                    UdpRequest::Connect { transaction_id } => {
                        encode_connect_response(*transaction_id, 0xC0FFEE)
                    }
                    UdpRequest::Announce {
                        connection_id,
                        transaction_id,
                        ..
                    } => {
                        assert_eq!(*connection_id, 0xC0FFEE);
                        if error_on_announce {
                            encode_error_response(*transaction_id, "torrent not registered")
                        } else {
                            encode_announce_response_v4(
                                *transaction_id,
                                1200,
                                1,
                                2,
                                &["9.8.7.6:51413".parse().unwrap()],
                            )
                        }
                    }
                    UdpRequest::Scrape {
                        transaction_id,
                        hashes,
                        ..
                    } => {
                        let mut p = vec![0, 0, 0, 2];
                        p.extend_from_slice(&transaction_id.to_be_bytes());
                        for _ in hashes {
                            for v in [7u32, 8, 9] {
                                p.extend_from_slice(&v.to_be_bytes());
                            }
                        }
                        p
                    }
                };
                seen.push(req);
                sock.send_to(&reply, from).await.unwrap();
            }
        });
        (port, h)
    }

    #[tokio::test]
    async fn udp_announce_loopback() {
        let (port, h) = fake_udp(0, false).await;
        let t = UdpTracker::new(&format!("udp://127.0.0.1:{port}/announce"))
            .unwrap()
            .with_schedule(RetransmitSchedule::new(Duration::from_millis(200), 2));
        let r = t.announce(&req()).await.unwrap();
        assert_eq!(r.interval, 1200);
        assert_eq!(r.incomplete, Some(1));
        assert_eq!(r.complete, Some(2));
        assert_eq!(
            r.peers,
            vec!["9.8.7.6:51413".parse::<SocketAddr>().unwrap()]
        );
        h.abort();
    }

    #[tokio::test]
    async fn udp_connection_id_cached_across_announces() {
        let (port, h) = fake_udp(0, false).await;
        let t = UdpTracker::new(&format!("udp://127.0.0.1:{port}/announce")).unwrap();
        t.announce(&req()).await.unwrap();
        t.announce(&req()).await.unwrap();
        let seen = h.await.unwrap();
        let connects = seen
            .iter()
            .filter(|r| matches!(r, UdpRequest::Connect { .. }))
            .count();
        assert_eq!(connects, 1);
        assert_eq!(seen.len(), 3);
    }

    #[tokio::test]
    async fn udp_retransmits_after_loss() {
        let (port, h) = fake_udp(2, false).await;
        let t = UdpTracker::new(&format!("udp://127.0.0.1:{port}/announce"))
            .unwrap()
            .with_schedule(RetransmitSchedule::new(Duration::from_millis(50), 4));
        let r = t.announce(&req()).await.unwrap();
        assert_eq!(r.interval, 1200);
        h.abort();
    }

    #[tokio::test]
    async fn udp_times_out() {
        let (port, h) = fake_udp(usize::MAX, false).await;
        let t = UdpTracker::new(&format!("udp://127.0.0.1:{port}/announce"))
            .unwrap()
            .with_schedule(RetransmitSchedule::new(Duration::from_millis(20), 2));
        assert_eq!(t.announce(&req()).await, Err(TrackerError::Timeout));
        h.abort();
    }

    #[tokio::test]
    async fn udp_error_packet() {
        let (port, h) = fake_udp(0, true).await;
        let t = UdpTracker::new(&format!("udp://127.0.0.1:{port}/announce")).unwrap();
        assert_eq!(
            t.announce(&req()).await,
            Err(TrackerError::Failure("torrent not registered".into()))
        );
        h.abort();
    }

    #[tokio::test]
    async fn udp_scrape_loopback() {
        let (port, h) = fake_udp(0, false).await;
        let t =
            UdpTracker::new_with_policy(&format!("udp://127.0.0.1:{port}"), LAN_POLICY).unwrap();
        let hashes = [Id20([1; 20]), Id20([2; 20])];
        let r = t.scrape(&hashes).await.unwrap();
        assert_eq!(r.len(), 2);
        assert_eq!(r[1].0, hashes[1]);
        assert_eq!(r[0].1.complete, Some(7));
        h.abort();
    }

    #[tokio::test]
    async fn dispatcher_scrape_preserves_http_request_interval() {
        let (port, head) = fake_http(
            "200 OK",
            b"d5:filesde5:flagsd20:min_request_intervali3600eee".to_vec(),
        )
        .await;
        let client = TrackerClient::new_with_policy(test_cfg(), LAN_POLICY).unwrap();
        let response = client
            .scrape_with_metadata(
                &format!("http://127.0.0.1:{port}/announce"),
                &[Id20([0xAB; 20])],
            )
            .await
            .unwrap();
        assert_eq!(response.min_request_interval, Some(3600));
        assert!(response.entries.is_empty());
        assert!(head.await.unwrap().starts_with("GET /scrape?info_hash=%AB"));
    }

    #[tokio::test]
    async fn dispatcher() {
        let client = TrackerClient::new(test_cfg()).unwrap();
        let (port, h) = fake_udp(0, false).await;
        let r = client
            .announce(&format!("udp://127.0.0.1:{port}/announce"), &req())
            .await
            .unwrap();
        assert_eq!(r.interval, 1200);
        h.abort();

        let (port, _h) = fake_http("200 OK", b"d8:intervali42ee".to_vec()).await;
        let r = client
            .announce(&format!("http://127.0.0.1:{port}/announce"), &req())
            .await
            .unwrap();
        assert_eq!(r.interval, 42);

        assert!(matches!(
            client.announce("ftp://x/announce", &req()).await,
            Err(TrackerError::UnsupportedScheme(_))
        ));
        assert!(matches!(
            client.announce("not a url", &req()).await,
            Err(TrackerError::BadUrl(_))
        ));
        assert!(matches!(
            client.announce("udp://127.0.0.1/announce", &req()).await,
            Err(TrackerError::BadUrl(_))
        ));
    }
}
