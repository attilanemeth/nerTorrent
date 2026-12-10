//! Owns the socket generations of a session, independent of torrent and storage state.

use std::{
    fmt, io,
    net::SocketAddr,
    num::NonZeroU16,
    sync::{Arc, OnceLock},
    time::Duration,
};

use nt_net::binding::Binding;
use nt_webseed::fetch::{
    AddressFilter, Document, DocumentRequest, FetchConfig, FetchError, Fetcher,
};
use nt_webseed::response::ResponseError;
use reqwest::header::HeaderValue;
use tokio::{sync::Notify, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use url::Url;

use super::*;

mod tasks;
pub(crate) use tasks::{GenerationTasks, TaskGuard};

const METAINFO_MAX_BODY: u64 = 32 * 1024 * 1024;
const METAINFO_IN_FLIGHT_BYTES: usize = 64 * 1024 * 1024;

/// A metainfo URL fetch failure. Error messages omit URLs, cookies and transport details.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum MetainfoFetchError {
    /// The URL is malformed or is not an allowed HTTP(S) URL.
    #[error("invalid HTTP(S) metainfo URL")]
    InvalidUrl,
    /// The cookie exceeds 4 KiB or contains characters disallowed in a Cookie header.
    #[error("invalid metainfo Cookie header")]
    InvalidCookie,
    /// The destination is disallowed by the fetcher's address policy.
    #[error("metainfo destination blocked by address policy")]
    AddressBlocked,
    /// The HTTP exchange exceeded its deadline, including any wait for body capacity.
    #[error("metainfo request timed out")]
    Timeout,
    /// The session has no available network generation or the generation has retired.
    #[error("metainfo network unavailable")]
    NetworkClosed,
    /// An HTTP 200 response exceeded the body cap.
    #[error("metainfo response exceeds 32 MiB")]
    BodyTooLarge,
    /// The server returned an unsuccessful HTTP status.
    #[error("metainfo server returned HTTP {0}")]
    HttpStatus(u16),
    /// The HTTP client could not be initialized or the exchange failed.
    #[error("metainfo HTTP request failed")]
    Http,
}

impl From<FetchError> for MetainfoFetchError {
    fn from(error: FetchError) -> Self {
        match error {
            FetchError::InvalidDocumentUrl => Self::InvalidUrl,
            FetchError::InvalidCookie => Self::InvalidCookie,
            FetchError::AddressBlocked => Self::AddressBlocked,
            FetchError::Timeout => Self::Timeout,
            FetchError::NetworkClosed => Self::NetworkClosed,
            FetchError::Response(ResponseError::BodyTooLarge) => Self::BodyTooLarge,
            FetchError::Response(ResponseError::Status(status)) => Self::HttpStatus(status),
            _ => Self::Http,
        }
    }
}

/// Shared HTTP(S) metainfo fetcher for one session network generation.
pub struct MetainfoFetcher {
    http: Fetcher,
    cancel: CancellationToken,
    http_tasks: Option<Arc<GenerationTasks>>,
}

impl fmt::Debug for MetainfoFetcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetainfoFetcher").finish_non_exhaustive()
    }
}

impl MetainfoFetcher {
    /// Fetches a document or a validated magnet redirect. The caller validates torrent bodies.
    /// The returned future owns its inputs and stops if this network generation retires.
    ///
    /// # Errors
    /// The URL or cookie is invalid, the destination is blocked, or the HTTP exchange fails.
    pub fn fetch(
        self: &Arc<Self>,
        url: String,
        cookie: Option<String>,
    ) -> impl Future<Output = Result<Document, MetainfoFetchError>> + Send + 'static {
        let fetcher = Arc::clone(self);
        async move {
            let url = Url::parse(&url).map_err(|_| MetainfoFetchError::InvalidUrl)?;
            let mut request = DocumentRequest::new(METAINFO_MAX_BODY);
            request.cookie = cookie
                .map(|value| {
                    HeaderValue::try_from(value).map_err(|_| MetainfoFetchError::InvalidCookie)
                })
                .transpose()?;
            let task = GenerationTasks::admit(fetcher.http_tasks.as_ref())
                .map_err(|()| MetainfoFetchError::NetworkClosed)?;
            task.run(async {
                tokio::select! {
                    biased;
                    () = fetcher.cancel.cancelled() => Err(MetainfoFetchError::NetworkClosed),
                    result = fetcher.http.fetch_document(&url, request) => result.map_err(Into::into),
                }
            })
            .await
        }
    }
}

pub(crate) struct Network {
    pub(super) local_addr: Option<SocketAddr>,
    pub(super) local_addr_v6: Option<SocketAddr>,
    pub(super) udp_addr: Option<SocketAddr>,
    pub(super) udp_addr_v6: Option<SocketAddr>,
    pub(super) udp_stats: [Option<udp::Stats>; 2],
    pub(super) utps: [Option<UtpHandle>; 2],
    pub(crate) dhts: [Option<DhtHandle>; 2],
    pub(crate) lsd: Option<LsdHandle>,
    pub(crate) trackers: Option<Trackers>,
    pub(crate) binding: Option<Binding>,
    pub(crate) cancel: CancellationToken,
    http_tasks: Option<Arc<GenerationTasks>>,
    recheck: Option<Arc<Notify>>,
    webseed: OnceLock<Option<Arc<crate::webseed::Fetcher>>>,
    metainfo: OnceLock<Result<Arc<MetainfoFetcher>, MetainfoFetchError>>,
}

impl Network {
    pub(crate) fn admit_http(&self) -> Result<TaskGuard, ()> {
        GenerationTasks::admit(self.http_tasks.as_ref())
    }

    pub(super) fn retire(&self) {
        if let Some(tasks) = &self.http_tasks {
            tasks.close();
        }
        self.cancel.cancel();
    }

    pub(crate) fn has_utp(&self) -> bool {
        self.utps.iter().any(Option::is_some)
    }

    pub(crate) fn utp_for(&self, addr: SocketAddr) -> Option<&UtpHandle> {
        self.utps
            .iter()
            .flatten()
            .find(|utp| utp.is_v6() == addr.is_ipv6())
    }

    pub(crate) fn dhts(&self) -> impl Iterator<Item = &DhtHandle> {
        self.dhts.iter().flatten()
    }

    pub(crate) fn dht_for(&self, addr: SocketAddr) -> Option<&DhtHandle> {
        self.dhts().find(|dht| dht.is_v6() == addr.is_ipv6())
    }

    pub(super) fn recheck_binding(&self) {
        if let Some(recheck) = &self.recheck {
            recheck.notify_one();
        }
    }

    pub(crate) async fn connect(&self, addr: SocketAddr) -> io::Result<tokio::net::TcpStream> {
        match &self.binding {
            None => tokio::net::TcpStream::connect(addr).await,
            Some(binding) => {
                let result = binding.connect(addr).await;
                if let Err(error) = &result
                    && matches!(
                        error.kind(),
                        io::ErrorKind::AddrNotAvailable
                            | io::ErrorKind::NetworkDown
                            | io::ErrorKind::NotFound
                    )
                {
                    self.recheck_binding();
                }
                result
            }
        }
    }

    /// The shared web seed fetcher, built on first use. Returns `None` if HTTP client
    /// construction fails.
    pub(crate) fn webseed_fetcher(&self, shared: &Shared) -> Option<Arc<crate::webseed::Fetcher>> {
        self.webseed
            .get_or_init(|| {
                let allow_local = shared.cfg.webseed_allow_local || shared.cfg.local_only();
                let config = crate::webseed::FetchConfig {
                    // Store or staging reservations bound session web seed groups. Keep
                    // the fetcher's own budget out of their admission paths.
                    max_in_flight_bytes: 1 << 30,
                    address_filter: if allow_local {
                        nt_webseed::fetch::AddressFilter::AllowLocal
                    } else {
                        nt_webseed::fetch::AddressFilter::PublicOnly
                    },
                    request_timeout: shared.cfg.webseed_request_timeout,
                    ..crate::webseed::FetchConfig::default()
                };
                let fetcher = if let Some(binding) = &self.binding {
                    crate::webseed::Fetcher::with_binding_generation(
                        config,
                        binding.clone(),
                        self.cancel.clone(),
                    )
                } else if let Some(proxy) = shared.proxy.as_ref().filter(|p| p.web_seeds) {
                    crate::webseed::Fetcher::with_proxy(config, proxy.reqwest())
                } else {
                    crate::webseed::Fetcher::new(config)
                };
                match fetcher {
                    Ok(f) => Some(Arc::new(f)),
                    Err(e) => {
                        tracing::warn!(error = %e, "web seeds disabled: no HTTP client");
                        None
                    }
                }
            })
            .clone()
    }

    fn metainfo_fetcher(
        &self,
        shared: &Shared,
    ) -> Result<Arc<MetainfoFetcher>, MetainfoFetchError> {
        if self.cancel.is_cancelled() {
            return Err(MetainfoFetchError::NetworkClosed);
        }
        self.metainfo
            .get_or_init(|| {
                let config = FetchConfig {
                    max_body_bytes: METAINFO_MAX_BODY,
                    max_in_flight_bytes: METAINFO_IN_FLIGHT_BYTES,
                    request_timeout: Duration::from_secs(30),
                    max_redirects: 5,
                    address_filter: if shared.cfg.metainfo_url_allow_local
                        || shared.cfg.local_only()
                    {
                        AddressFilter::AllowLocal
                    } else {
                        AddressFilter::PublicOnly
                    },
                    ..FetchConfig::default()
                };
                let http = if let Some(binding) = &self.binding {
                    Fetcher::with_binding_generation(config, binding.clone(), self.cancel.clone())
                } else if let Some(proxy) =
                    shared.proxy.as_ref().filter(|p| p.trackers || p.web_seeds)
                {
                    Fetcher::with_proxy(config, proxy.reqwest())
                } else {
                    Fetcher::new(config)
                }?;
                Ok(Arc::new(MetainfoFetcher {
                    http,
                    cancel: self.cancel.clone(),
                    http_tasks: self.http_tasks.clone(),
                }))
            })
            .clone()
    }
}

impl Session {
    /// Gets the shared metainfo fetcher for the current network generation.
    ///
    /// # Errors
    /// The network is unavailable, or the HTTP client could not be initialized.
    pub fn metainfo_fetcher(&self) -> Result<Arc<MetainfoFetcher>, MetainfoFetchError> {
        self.shared
            .network()
            .ok_or(MetainfoFetchError::NetworkClosed)?
            .metainfo_fetcher(&self.shared)
    }
}

async fn wrap<F: Future<Output = ()>>(cancel: CancellationToken, work: F) {
    tokio::select! {
        biased;
        () = cancel.cancelled() => {}
        () = work => {}
    }
}

pub(super) async fn start(
    shared: &Arc<Shared>,
    binding: Option<Binding>,
    recheck: Option<Arc<Notify>>,
) -> io::Result<(Arc<Network>, Option<Portmap>, Vec<JoinHandle<()>>)> {
    let cfg = &shared.cfg;
    let announce_port = &shared.announce_port;
    let cancel = CancellationToken::new();
    let http_tasks = binding
        .as_ref()
        .map(|_| Arc::new(GenerationTasks::default()));
    let tracker_proxy = shared.proxy.as_ref().filter(|p| p.trackers);
    let tracker_client = if cfg.enable_trackers {
        let policy = TrackerPolicy {
            allow_local_trackers: cfg.allow_local_trackers,
        };
        let client = if let Some(binding) = &binding {
            TrackerClient::new_with_binding_generation(
                ClientConfig::default(),
                policy,
                binding.clone(),
                cancel.clone(),
            )
        } else if let Some(proxy) = tracker_proxy {
            TrackerClient::new_with_proxy(ClientConfig::default(), policy, proxy.reqwest())
        } else {
            TrackerClient::new_with_policy(ClientConfig::default(), policy)
        };
        Some(client.map_err(io::Error::other)?)
    } else {
        None
    };
    let (listener, listener6, udp, udp6) = if let Some(binding) = &binding {
        let addresses = restricted_addresses(cfg, binding);
        let ([listener, listener6], port) = bind_restricted_listeners(cfg, binding, addresses)?;
        let udp = bind_restricted_udp(cfg, binding, addresses[0], port)?;
        let udp6 = bind_restricted_udp(cfg, binding, addresses[1], port)?;
        (listener, listener6, udp, udp6)
    } else {
        let (listener, listener6) = bind_listeners(cfg).await?;
        let udp = bind_udp(cfg, listener.as_ref().and_then(|l| l.local_addr().ok()));
        let udp6 = listener6
            .as_ref()
            .and_then(|l| bind_udp_v6(cfg, l.local_addr().ok()?.port()));
        (listener, listener6, udp, udp6)
    };
    let local_addr = listener.as_ref().and_then(|l| l.local_addr().ok());
    let local_addr_v6 = listener6.as_ref().and_then(|l| l.local_addr().ok());
    let udp_stats = [udp.as_ref(), udp6.as_ref()].map(|u| u.map(|u| u.mux.stats()));
    let udp_addr = udp.as_ref().map(|u| u.local_addr);
    let udp_addr_v6 = udp6.as_ref().map(|u| u.local_addr);
    announce_port.send_replace(
        cfg.announce_port
            .or(local_addr.or(local_addr_v6).map(|a| a.port()))
            .unwrap_or(6881),
    );
    // Nothing to forward for a loopback listener; an explicit announce port wins over the
    // router's external one.
    let portmap = match local_addr {
        Some(addr) if binding.is_none() && cfg.enable_portmap && !addr.ip().is_loopback() => {
            Some(Portmap::start(PortmapParams {
                tcp_port: addr.port(),
                udp_port: (cfg.portmap_udp && cfg.utp != UtpPolicy::Disabled)
                    .then(|| udp.as_ref().map(|u| u.local_addr.port()))
                    .flatten(),
                lease_secs: cfg.portmap_lease_secs,
                gateway: cfg.portmap_gateway,
                announce: cfg
                    .announce_port
                    .is_none()
                    .then(|| Arc::clone(announce_port)),
                announce_default: *announce_port.borrow(),
            }))
        }
        _ => None,
    };

    let mut tasks = Vec::new();
    let mut utps = [None, None];
    let mut dhts = [None, None];
    let mut udp_trackers = Vec::new();
    let mut accepts = Vec::new();
    for (i, udp) in [udp, udp6].into_iter().enumerate() {
        let Some(udp) = udp else { continue };
        let services =
            spawn_udp_services(udp, cfg, announce_port, binding.as_ref(), recheck.clone());
        if let Some((handle, accept)) = services.utp {
            utps[i] = Some(handle);
            accepts.push(accept);
        }
        if let Some((handle, task)) = services.dht {
            tasks.push(task);
            dhts[i] = Some(handle);
        }
        udp_trackers.extend(services.tracker);
        tasks.push(services.mux);
    }
    // LSD announces the TCP listen port, so it needs a listener; a loopback listener is
    // unreachable from the LAN (the test knobs lift that).
    let test_lsd = cfg.lsd_bind_addr.is_some() || !cfg.lsd_extra_dests.is_empty();
    let lsd_handle = match local_addr {
        Some(addr)
            if binding.is_none()
                && cfg.enable_lsd
                && (test_lsd || !addr.ip().is_loopback())
                && NonZeroU16::new(addr.port()).is_some() =>
        {
            let listen_port = NonZeroU16::new(addr.port()).unwrap_or(NonZeroU16::MIN);
            match lsd::spawn(lsd::Params {
                listen_port,
                bind: cfg.lsd_bind_addr,
                extra_dests: cfg.lsd_extra_dests.clone(),
            }) {
                Ok((h, task)) => {
                    tasks.push(task);
                    Some(h)
                }
                Err(e) => {
                    tracing::warn!(error = %e, "LSD not started");
                    None
                }
            }
        }
        _ => None,
    };

    let trackers = tracker_client.map(|client| {
        Trackers::spawn(TrackerParams {
            client,
            cancel: cancel.clone(),
            shared_udp_only: binding.is_some(),
            http_tasks: http_tasks.clone(),
            udp: udp_trackers,
            // Under `force_proxy` neither announces nor scrapes may use UDP.
            block_udp: cfg.proxy.force_proxy,
            // A dual-stack session announces over both families, so that the tracker
            // knows both of our addresses and returns peers of both.
            http_dual: tracker_proxy.is_none()
                && local_addr.is_some_and(|a| !a.ip().is_loopback())
                && local_addr_v6.is_some_and(|a| !a.ip().is_loopback()),
            min_interval: cfg.tracker_min_interval,
            scrape_interval: cfg.tracker_scrape_interval,
            announce_policy: shared.tracker_announce_policy.subscribe(),
            port: announce_port.subscribe(),
        })
    });
    let network = Arc::new(Network {
        local_addr,
        local_addr_v6,
        udp_addr,
        udp_addr_v6,
        udp_stats,
        utps,
        dhts,
        lsd: lsd_handle,
        trackers,
        binding,
        cancel: cancel.clone(),
        http_tasks,
        recheck,
        webseed: OnceLock::new(),
        metainfo: OnceLock::new(),
    });
    for listener in [listener, listener6].into_iter().flatten() {
        tasks.push(tokio::spawn(wrap(
            cancel.clone(),
            accept_loop(listener, Arc::clone(shared), Arc::clone(&network)),
        )));
    }
    for rx in accepts {
        tasks.push(tokio::spawn(wrap(
            cancel.clone(),
            utp_accept_loop(rx, Arc::clone(shared), Arc::clone(&network)),
        )));
    }
    Ok((network, portmap, tasks))
}

// Keep explicit listen addresses exact, including loopback. A disabled secondary
// IPv6 listener also disables its UDP services.
fn restricted_addresses(cfg: &SessionConfig, binding: &Binding) -> [Option<SocketAddr>; 2] {
    match cfg.listen_addr {
        Some(addr) if !addr.ip().is_unspecified() => {
            let mut addresses = [None; 2];
            addresses[usize::from(addr.is_ipv6())] = binding.listener_addr(addr);
            addresses
        }
        Some(addr) if addr.is_ipv6() => [None, binding.local_addr(true, addr.port())],
        addr => {
            let port = addr.map_or(0, |addr| addr.port());
            [
                binding.local_addr(false, port),
                cfg.listen_ipv6
                    .then(|| binding.local_addr(true, port))
                    .flatten(),
            ]
        }
    }
}

fn bind_restricted_listeners(
    cfg: &SessionConfig,
    binding: &Binding,
    addresses: [Option<SocketAddr>; 2],
) -> io::Result<([Option<TcpListener>; 2], u16)> {
    let Some(listen) = cfg.listen_addr else {
        return Ok(([None, None], 0));
    };
    let mut listeners = [None, None];
    let mut port = listen.port();
    for (listener, address) in listeners.iter_mut().zip(addresses) {
        if let Some(mut address) = address {
            address.set_port(port);
            let opened = binding.listen(address)?;
            port = opened.local_addr()?.port();
            *listener = Some(opened);
        }
    }
    Ok((listeners, port))
}

fn bind_restricted_udp(
    cfg: &SessionConfig,
    binding: &Binding,
    addr: Option<SocketAddr>,
    port: u16,
) -> io::Result<Option<Udp>> {
    if cfg.utp == UtpPolicy::Disabled && !cfg.enable_trackers && !cfg.enable_dht {
        return Ok(None);
    }
    let Some(mut addr) = addr else {
        return Ok(None);
    };
    addr.set_port(port);
    let (mux, receivers) = UdpMux::bind_with(addr, udp::Config::default(), |socket| {
        binding.pin(socket, addr.is_ipv6())
    })?;
    let local_addr = mux.local_addr();
    Ok(Some(Udp {
        mux,
        receivers,
        local_addr,
    }))
}

const RECHECK_EVERY: Duration = Duration::from_secs(3);

pub(super) trait Resolver: Send + Sync + 'static {
    fn resolve(&self, selection: &crate::NetworkInterface) -> io::Result<Binding>;
    #[cfg(test)]
    fn starting(&self, _: &Binding) {}
}

pub(super) struct SystemResolver;

impl Resolver for SystemResolver {
    fn resolve(&self, selection: &crate::NetworkInterface) -> io::Result<Binding> {
        Binding::resolve(selection)
    }
}

/// All sockets and tasks that must be retired before rebinding. Drop also covers session
/// cancellation, including cancellation while joining a retired generation.
struct Running {
    network: Arc<Network>,
    tasks: Vec<JoinHandle<()>>,
}

impl Running {
    async fn stop(mut self, shared: &Shared) {
        self.network.retire();
        self.abort_sockets();
        for task in self.tasks.drain(..) {
            let _ = task.await;
        }
        // Tracker edits still need the old driver until it has drained its announces.
        if let Some(trackers) = &self.network.trackers {
            let _ = trackers.wait_drained().await;
        }
        shared.network.send_replace(None);
        if let Some(tasks) = &self.network.http_tasks {
            tasks.wait().await;
        }
    }

    fn abort_sockets(&self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.network.retire();
        self.abort_sockets();
    }
}

struct Monitor<R> {
    shared: Arc<Shared>,
    resolver: Arc<R>,
    errors: Arc<Notify>,
    running: Option<Running>,
    unavailable: bool,
}

impl<R: Resolver> Monitor<R> {
    async fn refresh(&mut self) {
        let resolver = Arc::clone(&self.resolver);
        let selection = self.shared.cfg.network_interface.clone();
        let resolved = tokio::task::spawn_blocking(move || resolver.resolve(&selection))
            .await
            .map_err(io::Error::other)
            .and_then(|result| result);
        if matches!((&self.running, &resolved), (Some(running), Ok(binding))
            if running.network.binding.as_ref() == Some(binding)
                && !running.tasks.iter().any(JoinHandle::is_finished))
        {
            return;
        }

        if let Some(running) = self.running.take() {
            running.stop(&self.shared).await;
        }
        if self.shared.closed.load(Ordering::Acquire) {
            return;
        }
        let started = match resolved {
            Ok(binding) => {
                #[cfg(test)]
                self.resolver.starting(&binding);
                start(&self.shared, Some(binding), Some(Arc::clone(&self.errors))).await
            }
            Err(error) => Err(error),
        };
        match started {
            Ok((network, _, tasks)) => {
                self.shared.network.send_replace(Some(Arc::clone(&network)));
                self.running = Some(Running { network, tasks });
                self.unavailable = false;
            }
            Err(error) => {
                if !self.unavailable {
                    self.shared.network_outages.fetch_add(1, Ordering::Release);
                    tracing::warn!(%error, "network interface unavailable");
                    self.unavailable = true;
                }
            }
        }
    }

    async fn run(mut self) {
        loop {
            let open = !self.shared.closed.load(Ordering::Acquire);
            tokio::select! {
                biased;
                () = self.shared.network_stop.cancelled() => break,
                () = tokio::time::sleep(RECHECK_EVERY), if open => {}
                () = self.errors.notified(), if open => {}
            }
            if !self.shared.closed.load(Ordering::Acquire) {
                self.refresh().await;
            }
        }
        if let Some(running) = self.running.take() {
            running.stop(&self.shared).await;
        }
    }
}

pub(super) async fn monitor(shared: Arc<Shared>, resolver: impl Resolver) -> JoinHandle<()> {
    let mut monitor = Monitor {
        shared,
        resolver: Arc::new(resolver),
        errors: Arc::new(Notify::new()),
        running: None,
        unavailable: false,
    };
    monitor.refresh().await;
    let drained = monitor.shared.network_drained.clone();
    tokio::spawn(async move {
        monitor.run().await;
        drained.cancel();
    })
}

#[cfg(test)]
mod tests;
