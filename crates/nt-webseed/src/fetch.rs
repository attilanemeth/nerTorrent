//! Async web seed driver. Reuse a fetcher across torrents to share its connection pool
//! and byte budget. Keep a `Seed` for each BEP 19 URL to retain its redirect cache.

use std::error::Error as _;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use bytes::Bytes;
use nt_net::bandwidth::BLOCK_GRANT;
use nt_net::http_client::{BodyError, BoundClient, BoundError, Response};
use reqwest::Client;
use reqwest::dns::Resolve;
use reqwest::header::{self, HeaderMap, HeaderName, HeaderValue};
use thiserror::Error;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::planner::{BlockSpan, FileRange, RangeRequest};
use crate::response::{self, ResponseError, ResponseHead};
use crate::url::{SeedUrl, TorrentPaths, UrlError};

mod address;
mod body;
mod document;
mod httpseed;
mod rate;
mod redirect_cache;

use nt_net::binding::Binding;

pub use address::AddressFilter;
pub use document::{Document, DocumentRequest};
pub use rate::RangeThrottle;

use address::{FilteredResolver, NoPermittedAddress};
use body::BodyBuffer;
use httpseed::HttpseedRedirectCache;
use redirect_cache::RedirectCache;

const MAX_CACHED_REDIRECTS: usize = 256;

/// Limits for a shared fetcher.
#[derive(Debug, Clone, Copy)]
pub struct FetchConfig {
    /// Sum of reserved response body bytes allowed in simultaneous fetches.
    pub max_in_flight_bytes: usize,
    /// Maximum accepted HTTP response body size.
    pub max_body_bytes: u64,
    /// Maximum redirects followed per request.
    pub max_redirects: usize,
    /// Addresses eligible for direct connections, including at the first request.
    pub address_filter: AddressFilter,
    /// Deadline for one HTTP range, piece or document, including redirects and the body.
    /// Downloads under quota exclude the time spent waiting for bandwidth.
    pub request_timeout: Duration,
    /// How long an idle connection remains eligible for reuse. Defaults to 30 seconds.
    pub pool_idle_timeout: Duration,
    /// Delay after the first retryable failure.
    pub initial_backoff: Duration,
    /// Upper bound on the exponentially increasing retry delay.
    pub max_backoff: Duration,
    /// Lower bound on an HTTP 503 retry delay (Retry-After header or BEP 17 body).
    /// Defaults to one second.
    pub min_retry_after: Duration,
    /// Upper bound on an HTTP 503 retry delay (Retry-After header or BEP 17 body).
    /// Defaults to one hour.
    pub max_retry_after: Duration,
}

impl Default for FetchConfig {
    fn default() -> Self {
        Self {
            max_in_flight_bytes: 8 * 1024 * 1024,
            max_body_bytes: 4 * 1024 * 1024,
            max_redirects: 5,
            address_filter: AddressFilter::default(),
            request_timeout: Duration::from_secs(30),
            pool_idle_timeout: Duration::from_secs(30),
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(60),
            min_retry_after: Duration::from_secs(1),
            max_retry_after: Duration::from_hours(1),
        }
    }
}

/// A web seed's URL, retry state and in-memory permanent redirects.
pub struct Seed {
    url: SeedUrl,
    backoff: Option<Backoff>,
    redirects: Mutex<RangeRedirectCache>,
}

type RangeRedirectCache = RedirectCache<Arc<CachedRedirect>, MAX_CACHED_REDIRECTS>;

struct CachedRedirect {
    // The skipped hops were only checked under this initial policy.
    initial_filter: AddressFilter,
    target: RedirectTarget,
}

#[derive(Clone)]
struct RedirectTarget {
    url: Url,
    filter: AddressFilter,
}

impl fmt::Debug for Seed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Seed")
            .field("url", &self.url)
            .field("backoff", &self.backoff)
            .field("redirect_cache_len", &self.redirect_cache_len())
            .finish()
    }
}

#[derive(Debug)]
struct Backoff {
    failed_at: Instant,
    delay: Duration,
    exponential_delay: Duration,
}

impl Seed {
    /// Creates a handle from one parsed `url-list` entry.
    #[must_use]
    pub const fn new(url: SeedUrl) -> Self {
        Self {
            url,
            backoff: None,
            redirects: Mutex::new(RedirectCache::new()),
        }
    }

    /// Number of file URLs with a cached permanent redirect (at most 256 per seed).
    #[must_use]
    pub fn redirect_cache_len(&self) -> usize {
        self.lock_redirects().len()
    }

    fn lock_redirects(&self) -> MutexGuard<'_, RangeRedirectCache> {
        self.redirects
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Remaining retry delay as of a caller-supplied monotonic instant.
    #[must_use]
    pub fn retry_in(&self, now: Instant) -> Duration {
        self.backoff.as_ref().map_or(Duration::ZERO, |backoff| {
            backoff
                .delay
                .saturating_sub(now.saturating_duration_since(backoff.failed_at))
        })
    }

    fn record_failure(&mut self, now: Instant, config: FetchConfig, retry_after: Option<Duration>) {
        let exponential_delay = self
            .backoff
            .as_ref()
            .map_or(config.initial_backoff, |backoff| {
                backoff.exponential_delay.saturating_mul(2)
            })
            .min(config.max_backoff);
        self.backoff = Some(Backoff {
            failed_at: now,
            delay: retry_after.unwrap_or(exponential_delay),
            exponential_delay,
        });
    }
}

/// A contiguous block fragment backed by the assembled HTTP response body. One block
/// can have several fragments when it crosses a file or range boundary.
#[derive(Debug)]
pub struct BlockChunk {
    /// Destination within the original block.
    pub span: BlockSpan,
    /// Payload with exactly `span.len` bytes.
    pub bytes: Bytes,
}

/// An HTTP fetch could not be completed.
#[derive(Debug, Error)]
pub enum FetchError {
    #[error("invalid fetcher configuration")]
    InvalidConfig,
    #[error("could not construct web seed HTTP client")]
    Client(#[source] reqwest::Error),
    #[error(transparent)]
    Url(#[from] UrlError),
    #[error(transparent)]
    Response(#[from] ResponseError),
    #[error("invalid HTTP(S) document URL")]
    InvalidDocumentUrl,
    #[error("invalid document Cookie header")]
    InvalidCookie,
    #[error("web seed request timed out")]
    Timeout,
    #[error("web seed HTTP transport failed")]
    Transport(#[source] reqwest::Error),
    #[error("bound web seed HTTP transport failed")]
    BoundTransport(#[source] BoundError),
    #[error("web seed network closed")]
    NetworkClosed,
    /// The literal IP or all resolved addresses were rejected by the destination policy.
    #[error("web seed destination blocked by address policy")]
    AddressBlocked,
    #[error("web seed is in backoff for another {0:?}")]
    Backoff(Duration),
    #[error("request exceeds the fetcher's in-flight byte budget")]
    ByteBudget,
    #[error("fetcher's byte semaphore is closed")]
    BudgetClosed,
    #[error("range payload does not match its block mapping")]
    BlockMapping,
    #[error("web seed download quota is unavailable")]
    QuotaUnavailable,
    /// HTTP 503 with a valid, bounded Retry-After delay, measured from the response.
    #[error("web seed returned HTTP 503 (retry after {retry_after:?})")]
    Unavailable { retry_after: Duration },
}

impl FetchError {
    /// Whether the caller can retry this error, subject to the seed's backoff.
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        match self {
            Self::Timeout
            | Self::Transport(_)
            | Self::BoundTransport(_)
            | Self::Backoff(_)
            | Self::Unavailable { .. }
            | Self::QuotaUnavailable => true,
            Self::Response(error) => error.is_retryable(),
            _ => false,
        }
    }

    const fn invalidates_redirect(&self) -> bool {
        !matches!(self, Self::NetworkClosed)
            && (!self.is_retryable() || self.is_transport() || matches!(self, Self::Timeout))
    }

    const fn is_transport(&self) -> bool {
        matches!(self, Self::Transport(_) | Self::BoundTransport(_))
    }
}

/// Direct HTTP(S) client with a shared in-flight byte budget and optional connection reuse.
/// System and environment proxies are ignored; use [`Fetcher::with_proxy`] for an explicit one.
#[derive(Debug)]
pub struct Fetcher {
    public_clients: Clients,
    local_clients: Option<Clients>,
    bytes: Semaphore,
    config: FetchConfig,
    httpseed_redirects: Mutex<HttpseedRedirectCache>,
    /// Requests go through a proxy, so a response's peer address is the proxy's.
    proxied: bool,
}

enum Clients {
    Reqwest([Client; 2]),
    Bound(BoundClient, Arc<dyn Resolve>),
}

#[derive(Default)]
struct GetHeaders<'a> {
    range: Option<&'a str>,
    cookie: Option<HeaderValue>,
}

impl fmt::Debug for Clients {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Reqwest(_) => f.write_str("Reqwest"),
            Self::Bound(client, _) => f.debug_tuple("Bound").field(client).finish(),
        }
    }
}

impl Clients {
    async fn get(
        &self,
        url: &Url,
        headers: &GetHeaders<'_>,
        fresh: bool,
    ) -> Result<Response, FetchError> {
        match self {
            Self::Reqwest(clients) => {
                let mut request = clients[usize::from(fresh)]
                    .get(url.clone())
                    .header(header::ACCEPT_ENCODING, "identity");
                if let Some(value) = headers.range {
                    request = request.header(header::RANGE, value);
                }
                if let Some(value) = &headers.cookie {
                    request = request.header(header::COOKIE, value.clone());
                }
                request
                    .send()
                    .await
                    .map(Response::Reqwest)
                    .map_err(transport)
            }
            Self::Bound(client, resolver) => {
                let mut request_headers = HeaderMap::new();
                request_headers.insert(
                    header::ACCEPT_ENCODING,
                    header::HeaderValue::from_static("identity"),
                );
                if let Some(value) = headers.range {
                    request_headers.insert(
                        header::RANGE,
                        value
                            .parse()
                            .map_err(|_| bound_error(BoundError::Request))?,
                    );
                }
                if let Some(value) = &headers.cookie {
                    request_headers.insert(header::COOKIE, value.clone());
                }
                client
                    .get(url, request_headers, resolver.as_ref(), None)
                    .await
                    .map(Response::Bound)
                    .map_err(bound_error)
            }
        }
    }
}

#[derive(Default)]
struct GetState {
    followed: usize,
    retried: bool,
    body_bytes: usize,
    /// Network time remaining when the caller can wait for quota between reads.
    timeout: Option<Duration>,
}

impl GetState {
    // The retry fires on any `FetchError::Transport` from send (refused, TLS, malformed
    // response), at most once per fetch and only before the first body byte. It runs on a
    // fresh client. `AddressBlocked` and `Timeout` are never retried.
    fn retry_transport(&mut self, error: &FetchError) -> bool {
        if self.retried || self.body_bytes != 0 || !error.is_transport() {
            return false;
        }
        self.retried = true;
        true
    }

    fn recover_cached(&mut self, error: FetchError) -> Result<(), FetchError> {
        if self.body_bytes != 0 {
            return Err(error);
        }
        // For a stale target, returning to the original URL is the transport retry.
        self.retried = error.is_transport();
        Ok(())
    }

    async fn network<T>(
        &mut self,
        work: impl Future<Output = Result<T, FetchError>>,
    ) -> Result<T, FetchError> {
        let Some(remaining) = &mut self.timeout else {
            return work.await;
        };
        let start = tokio::time::Instant::now();
        let result = tokio::time::timeout(*remaining, work).await;
        *remaining = remaining.saturating_sub(start.elapsed());
        result.unwrap_or(Err(FetchError::Timeout))
    }

    async fn chunk(&mut self, response: &mut Response) -> Result<Option<Bytes>, FetchError> {
        let chunk = self
            .network(async {
                response.chunk().await.map_err(|error| match error {
                    BodyError::Reqwest(error) => transport(error),
                    BodyError::Bound(error) => bound_error(error),
                })
            })
            .await?;
        if let Some(bytes) = &chunk {
            self.body_bytes = self.body_bytes.saturating_add(bytes.len());
        }
        Ok(chunk)
    }

    async fn read_validated_body(
        &mut self,
        mut response: Response,
        expected_len: u32,
        validator: response::BodyValidator,
    ) -> Result<Bytes, FetchError> {
        let mut body = BodyBuffer::new(expected_len, validator);
        while let Some(chunk) = self.chunk(&mut response).await? {
            body.push(&chunk)?;
        }
        Ok(body.finish()?)
    }
}

trait ReadBody {
    type Output;

    fn redirect_limit(&self, configured: usize) -> usize {
        configured
    }

    fn redirect_output(&self, _location: &[u8]) -> Result<Option<Self::Output>, ResponseError> {
        Ok(None)
    }

    fn read_body(
        &mut self,
        fetcher: &Fetcher,
        response: Response,
        state: &mut GetState,
    ) -> impl Future<Output = Result<Self::Output, FetchError>> + Send;
}

impl Fetcher {
    /// Creates a rustls-backed fetcher.
    pub fn new(config: FetchConfig) -> Result<Self, FetchError> {
        let resolver = FilteredResolver::public();
        Self::with_reqwest(config, None, |filter| {
            Arc::new(resolver.with_filter(filter))
        })
    }

    /// Like [`Self::new`], with every request sent through `proxy` (SOCKS5 or HTTP, given
    /// as an address so no name lookup of the proxy runs through the address filter).
    ///
    /// The address filter checks literal IP hosts as usual; the DNS answers for host names
    /// cannot be checked because the proxy resolves them. A redirect never keeps a local
    /// permission earned from the connection's peer, which is the proxy.
    pub fn with_proxy(config: FetchConfig, proxy: reqwest::Proxy) -> Result<Self, FetchError> {
        let resolver = FilteredResolver::public();
        Self::with_reqwest(config, Some(proxy), |filter| {
            Arc::new(resolver.with_filter(filter))
        })
    }

    /// Creates a fetcher with HTTP(S) connections and DNS pinned to a resolved device.
    pub fn with_binding(config: FetchConfig, binding: Binding) -> Result<Self, FetchError> {
        Self::with_binding_generation(config, binding, CancellationToken::new())
    }

    /// Creates an unpooled fetcher that closes exchanges when its network generation retires.
    pub fn with_binding_generation(
        config: FetchConfig,
        binding: Binding,
        cancel: CancellationToken,
    ) -> Result<Self, FetchError> {
        let resolver = FilteredResolver::public().with_binding(binding.clone());
        let client = BoundClient::new(binding, cancel);
        Self::build(config, false, |filter| {
            Ok(Clients::Bound(
                client.clone(),
                Arc::new(resolver.with_filter(filter)),
            ))
        })
    }

    #[cfg(test)]
    fn with_resolver(
        config: FetchConfig,
        resolver: impl Fn(AddressFilter) -> Arc<dyn Resolve>,
    ) -> Result<Self, FetchError> {
        Self::with_reqwest(config, None, resolver)
    }

    fn with_reqwest(
        config: FetchConfig,
        proxy: Option<reqwest::Proxy>,
        resolver: impl Fn(AddressFilter) -> Arc<dyn Resolve>,
    ) -> Result<Self, FetchError> {
        // Pool growth is bounded per origin (2 idle sockets, `pool_idle_timeout` = 30 s by
        // default) and redirect chains are capped at `max_redirects` (5) hops. There is no
        // global cap on the number of origins.
        let build = |resolver: Arc<dyn Resolve>, idle_connections| {
            let builder = || {
                let builder = Client::builder()
                    .no_proxy()
                    .dns_resolver(Arc::clone(&resolver))
                    .redirect(reqwest::redirect::Policy::none())
                    .retry(reqwest::retry::never())
                    .pool_max_idle_per_host(idle_connections)
                    .pool_idle_timeout(config.pool_idle_timeout)
                    .no_gzip()
                    .no_brotli()
                    .no_zstd()
                    .no_deflate();
                match &proxy {
                    Some(proxy) => builder.proxy(proxy.clone()),
                    None => builder,
                }
            };
            nt_net::http_client::build(builder)
                .map_err(|error| FetchError::Client(error.without_url()))
        };
        Self::build(config, proxy.is_some(), |filter| {
            let resolver = resolver(filter);
            Ok(Clients::Reqwest([
                // Two idle sockets per origin cover the session's two sequential lanes.
                build(Arc::clone(&resolver), 2)?,
                // A cached hostname must be resolved and filtered on every reuse.
                build(resolver, 0)?,
            ]))
        })
    }

    fn build(
        config: FetchConfig,
        proxied: bool,
        clients: impl Fn(AddressFilter) -> Result<Clients, FetchError>,
    ) -> Result<Self, FetchError> {
        if config.max_in_flight_bytes == 0
            || config.max_in_flight_bytes > Semaphore::MAX_PERMITS
            || config.max_body_bytes == 0
            || config.request_timeout.is_zero()
            || config.pool_idle_timeout.is_zero()
            || config.initial_backoff.is_zero()
            || config.max_backoff < config.initial_backoff
            || config.min_retry_after.is_zero()
            || config.max_retry_after < config.min_retry_after
        {
            return Err(FetchError::InvalidConfig);
        }
        // Hyper keys each pool by scheme and authority. Use separate pools so a
        // public-only redirect cannot check out a connection admitted by opt-in.
        let local_clients = (config.address_filter != AddressFilter::PublicOnly)
            .then(|| clients(config.address_filter))
            .transpose()?;
        let public_clients = clients(AddressFilter::PublicOnly)?;
        Ok(Self {
            public_clients,
            local_clients,
            bytes: Semaphore::new(config.max_in_flight_bytes),
            config,
            httpseed_redirects: Mutex::new(RedirectCache::new()),
            proxied,
        })
    }

    /// The client set for a target's address policy: only a non-public-only target may use
    /// the local-allowing pool, so a public-only hop never checks out a connection admitted
    /// under the local policy.
    fn clients_for(&self, filter: AddressFilter) -> &Clients {
        self.local_clients
            .as_ref()
            .filter(|_| filter != AddressFilter::PublicOnly)
            .unwrap_or(&self.public_clients)
    }

    async fn while_open<T>(
        &self,
        work: impl Future<Output = Result<T, FetchError>>,
    ) -> Result<T, FetchError> {
        let Clients::Bound(client, _) = &self.public_clients else {
            return work.await;
        };
        tokio::select! {
            biased;
            () = client.cancellation().cancelled() => Err(FetchError::NetworkClosed),
            result = work => result,
        }
    }

    /// Fetches one planned range. Use paths and a request from the same metainfo.
    ///
    /// Dropping this future cancels the work and releases its byte reservation without
    /// changing retry state. Retryable HTTP or transport failures update the seed's delay.
    /// HTTP 503 with a valid `Retry-After` uses its bounded delay, also returned in
    /// [`FetchError::Unavailable`]. A missing, invalid or repeated field uses exponential
    /// backoff, as do other 5xx responses. HTTP 429 is a permanent response for this fetcher.
    /// Permanent HTTP errors are returned to the caller, which can skip the affected
    /// file or seed. On success the caller takes ownership of the validated chunks and
    /// manages their downstream byte budget.
    ///
    /// Successful chains of permanent redirects are cached by original file URL.
    /// A stale target is evicted. If no body bytes were received, the original URL is
    /// tried again. Both attempts share the redirect limit, timeout and byte reservation.
    pub async fn fetch(
        &self,
        seed: &mut Seed,
        paths: &TorrentPaths,
        request: &RangeRequest,
    ) -> Result<Vec<BlockChunk>, FetchError> {
        if matches!(&self.public_clients, Clients::Bound(client, _) if client.cancellation().is_cancelled())
        {
            return Err(FetchError::NetworkClosed);
        }
        let remaining = seed.retry_in(Instant::now());
        if !remaining.is_zero() {
            return Err(FetchError::Backoff(remaining));
        }

        let result = self.fetch_range(seed, paths, request).await;
        match &result {
            Ok(_) => seed.backoff = None,
            Err(FetchError::Unavailable { retry_after }) => {
                seed.record_failure(Instant::now(), self.config, Some(*retry_after));
            }
            Err(error) if error.is_retryable() => {
                seed.record_failure(Instant::now(), self.config, None);
            }
            Err(_) => {}
        }
        result
    }

    /// Fetches a BEP 19 range with a shared seed. Concurrent lanes share its redirect
    /// cache and use the fetcher's byte budget. A transport failure before body bytes
    /// may trigger one retry within the request deadline. The caller manages seed backoff.
    pub async fn fetch_range(
        &self,
        seed: &Seed,
        paths: &TorrentPaths,
        request: &RangeRequest,
    ) -> Result<Vec<BlockChunk>, FetchError> {
        self.fetch_range_throttled(seed, paths, request, ()).await
    }

    /// Streams one planned range, waiting for quota before each body read when limited.
    /// Quota waits are excluded from the request deadline. Body chunks are reported to
    /// the throttle as soon as they are read, even if the request later fails or is cancelled.
    pub async fn fetch_range_throttled(
        &self,
        seed: &Seed,
        paths: &TorrentPaths,
        request: &RangeRequest,
        throttle: impl RangeThrottle,
    ) -> Result<Vec<BlockChunk>, FetchError> {
        self.while_open(self.fetch_range_inner(seed, paths, request, throttle))
            .await
    }

    async fn fetch_range_inner(
        &self,
        seed: &Seed,
        paths: &TorrentPaths,
        request: &RangeRequest,
        throttle: impl RangeThrottle,
    ) -> Result<Vec<BlockChunk>, FetchError> {
        let range = request.range();
        let len = range.byte_len();
        self.check_request_size(len)?;
        let url = paths.file_url(&seed.url, request.file_index())?;
        let _permit = self.reserve_bytes(len).await?;
        let mut body = RangeResponse {
            range,
            throttle,
            credit: 0,
        };
        let mut state = GetState::default();
        let bytes = if body.throttle.limited() {
            // Check quota before even sending the GET. The first body read uses this grant.
            body.acquire(len).await?;
            state.timeout = Some(self.config.request_timeout);
            self.receive_with_cache(seed, &url, &mut body, &mut state)
                .await?
        } else {
            tokio::time::timeout(
                self.config.request_timeout,
                self.receive_with_cache(seed, &url, &mut body, &mut state),
            )
            .await
            .unwrap_or(Err(FetchError::Timeout))?
        };
        split_body(bytes, request.spans())
    }

    fn check_request_size(&self, len: u32) -> Result<(), FetchError> {
        if u64::from(len) > self.config.max_body_bytes {
            return Err(ResponseError::BodyTooLarge.into());
        }
        if len as usize > self.config.max_in_flight_bytes {
            return Err(FetchError::ByteBudget);
        }
        Ok(())
    }

    async fn reserve_bytes(&self, len: u32) -> Result<SemaphorePermit<'_>, FetchError> {
        self.bytes
            .acquire_many(len)
            .await
            .map_err(|_| FetchError::BudgetClosed)
    }

    async fn receive_with_cache(
        &self,
        seed: &Seed,
        original: &Url,
        body: &mut RangeResponse<impl RangeThrottle>,
        state: &mut GetState,
    ) -> Result<Bytes, FetchError> {
        let initial_filter = self.config.address_filter;
        let cached = seed.lock_redirects().get_mut(original).cloned();
        if let Some(entry) = cached {
            // A cached chain learned through a direct connection can retain local
            // permission. The peer of a proxied hop cannot establish that permission.
            if entry.initial_filter == initial_filter
                && self.config.max_redirects > 0
                && (!self.proxied || entry.target.filter == AddressFilter::PublicOnly)
            {
                match self.receive(entry.target.clone(), body, state, true).await {
                    Ok((bytes, redirect)) => {
                        if let Some(target) = redirect
                            && let Some(current) = seed.lock_redirects().get_mut(original)
                            && Arc::ptr_eq(current, &entry)
                        {
                            *current = Arc::new(CachedRedirect {
                                initial_filter,
                                target,
                            });
                        }
                        return Ok(bytes);
                    }
                    Err(error) if !error.invalidates_redirect() => return Err(error),
                    Err(error) => {
                        seed.lock_redirects()
                            .remove_if(original, |current| Arc::ptr_eq(current, &entry));
                        state.recover_cached(error)?;
                    }
                }
            } else {
                seed.lock_redirects()
                    .remove_if(original, |current| Arc::ptr_eq(current, &entry));
            }
        }

        let start = RedirectTarget {
            url: original.clone(),
            filter: initial_filter,
        };
        let (bytes, redirect) = self.receive(start, body, state, false).await?;
        if let Some(target) = redirect {
            seed.lock_redirects().insert(
                original.clone(),
                Arc::new(CachedRedirect {
                    initial_filter,
                    target,
                }),
            );
        }
        Ok(bytes)
    }

    async fn receive(
        &self,
        target: RedirectTarget,
        body: &mut RangeResponse<impl RangeThrottle>,
        state: &mut GetState,
        cached: bool,
    ) -> Result<(Bytes, Option<RedirectTarget>), FetchError> {
        let range = body.range.header_value();
        let headers = GetHeaders {
            range: Some(&range),
            ..GetHeaders::default()
        };
        self.get(target, headers, state, cached, body).await
    }

    async fn get<B: ReadBody + Send>(
        &self,
        mut target: RedirectTarget,
        mut headers: GetHeaders<'_>,
        state: &mut GetState,
        cached: bool,
        body_reader: &mut B,
    ) -> Result<(B::Output, Option<RedirectTarget>), FetchError> {
        let start_hops = state.followed;
        let redirect_limit = body_reader.redirect_limit(self.config.max_redirects);
        let mut fresh_dns = cached && target.url.domain().is_some();
        let mut permanent = true;
        loop {
            target.filter.check_literal(&target.url)?;
            let clients = self.clients_for(target.filter);
            // A cached hostname is re-resolved on every reuse, and the single transport
            // retry must not check out another stale idle socket: both dial anew.
            let request = clients.get(&target.url, &headers, fresh_dns || state.retried);
            let response = match state.network(request).await {
                Err(error) if !cached && state.retry_transport(&error) => continue,
                result => result?,
            };
            let status = response.status().as_u16();
            if !response::is_redirect(status) {
                let body = match body_reader.read_body(self, response, state).await {
                    Err(error) if !cached && state.retry_transport(&error) => continue,
                    result => result?,
                };
                return Ok((
                    body,
                    (permanent && state.followed > start_hops).then_some(target),
                ));
            }

            let location = single_header(response.headers(), header::LOCATION)?.unwrap_or_default();
            if state.followed >= redirect_limit {
                return Err(ResponseError::TooManyRedirects.into());
            }
            if let Some(result) = body_reader.redirect_output(location)? {
                return Ok((result, None));
            }
            let next =
                response::resolve_redirect(&target.url, location, state.followed, redirect_limit)?;
            if headers.cookie.is_some() && target.url.origin() != next.origin() {
                headers.cookie = None;
            }
            target.url = next;
            // Through a proxy the peer is the proxy: unknown, so the filter falls back to
            // public-only for the rest of the chain.
            target.filter = target.filter.after_redirect(if self.proxied {
                None
            } else {
                response.remote_addr()
            });
            // Jumping straight to the final URL would also skip any temporary hop.
            permanent &= matches!(status, 301 | 308);
            fresh_dns = false;
            state.followed += 1;
        }
    }
}

struct RangeResponse<T: RangeThrottle> {
    range: FileRange,
    throttle: T,
    credit: u32,
}

impl<T: RangeThrottle> RangeResponse<T> {
    async fn acquire(&mut self, remaining: u32) -> Result<(), FetchError> {
        if self.credit == 0 {
            let wanted = remaining.clamp(1, BLOCK_GRANT);
            let credit = self.throttle.acquire(wanted).await?;
            if credit == 0 || credit > wanted {
                return Err(FetchError::QuotaUnavailable);
            }
            self.credit = credit;
        }
        Ok(())
    }
}

impl<T: RangeThrottle> Drop for RangeResponse<T> {
    fn drop(&mut self) {
        if self.credit != 0 {
            self.throttle.refund(self.credit);
        }
    }
}

impl<T: RangeThrottle> ReadBody for RangeResponse<T> {
    type Output = Bytes;

    async fn read_body(
        &mut self,
        fetcher: &Fetcher,
        mut response: Response,
        state: &mut GetState,
    ) -> Result<Bytes, FetchError> {
        let status = response.status().as_u16();
        if !matches!(status, 200 | 206) {
            return Err(response_error(
                status,
                response.headers(),
                SystemTime::now(),
                fetcher.config,
            ));
        }
        let head = ResponseHead {
            status,
            content_range: single_header(response.headers(), header::CONTENT_RANGE)?,
            content_length: response.content_length(),
            content_encoding: single_header(response.headers(), header::CONTENT_ENCODING)?,
        };
        let len = self.range.byte_len();
        let validator = response::validate_head(self.range, head, fetcher.config.max_body_bytes)?;
        let mut body = BodyBuffer::new(len, validator);
        if state.timeout.is_some() {
            let fixed_http1_body = head.content_length.is_some()
                && matches!(
                    response.version(),
                    reqwest::Version::HTTP_10 | reqwest::Version::HTTP_11
                );
            let mut remaining = len;
            loop {
                // A fixed-length HTTP/1 body can only return EOF once its expected bytes
                // have been read. Other framings can still produce data or a framing error.
                if remaining > 0 || !fixed_http1_body {
                    self.acquire(remaining).await?;
                }
                let Some(chunk) = state.chunk(&mut response).await? else {
                    break;
                };
                self.throttle
                    .received(std::mem::take(&mut self.credit), chunk.len());
                body.push(&chunk)?;
                remaining -= chunk.len() as u32;
            }
        } else {
            while let Some(chunk) = state.chunk(&mut response).await? {
                self.throttle.received(0, chunk.len());
                body.push(&chunk)?;
            }
        }
        Ok(body.finish()?)
    }
}

fn split_body(mut body: Bytes, spans: &[BlockSpan]) -> Result<Vec<BlockChunk>, FetchError> {
    let mut chunks = Vec::with_capacity(spans.len());
    for &span in spans {
        let len = span.len as usize;
        if len > body.len() {
            return Err(FetchError::BlockMapping);
        }
        chunks.push(BlockChunk {
            span,
            bytes: body.split_to(len),
        });
    }
    if !body.is_empty() {
        return Err(FetchError::BlockMapping);
    }
    Ok(chunks)
}

fn response_error(
    status: u16,
    headers: &HeaderMap,
    now: SystemTime,
    config: FetchConfig,
) -> FetchError {
    if status == 503
        && let Ok(Some(raw)) = single_header(headers, header::RETRY_AFTER)
        && let Some(retry_after) =
            response::parse_retry_after(raw, now, config.min_retry_after, config.max_retry_after)
    {
        return FetchError::Unavailable { retry_after };
    }
    ResponseError::Status(status).into()
}

fn single_header(headers: &HeaderMap, name: HeaderName) -> Result<Option<&[u8]>, ResponseError> {
    let header = headers.get_all(&name);
    let mut values = header.iter();
    let first = values.next().map(header::HeaderValue::as_bytes);
    if values.next().is_some() {
        let name = match name {
            header::CONTENT_RANGE => "Content-Range",
            header::CONTENT_ENCODING => "Content-Encoding",
            header::RETRY_AFTER => "Retry-After",
            _ => "Location",
        };
        return Err(ResponseError::MultipleHeaders(name));
    }
    Ok(first)
}

fn transport(error: reqwest::Error) -> FetchError {
    let mut source = error.source();
    while let Some(cause) = source {
        if cause.is::<NoPermittedAddress>() {
            return FetchError::AddressBlocked;
        }
        source = cause.source();
    }
    if error.is_timeout() {
        FetchError::Timeout
    } else {
        FetchError::Transport(error.without_url())
    }
}

fn bound_error(error: BoundError) -> FetchError {
    match error {
        BoundError::Closed => FetchError::NetworkClosed,
        BoundError::NoAddressForFamily => FetchError::AddressBlocked,
        BoundError::Dns(ref source) if source.is::<NoPermittedAddress>() => {
            FetchError::AddressBlocked
        }
        error => FetchError::BoundTransport(error),
    }
}

#[cfg(test)]
mod tests;
